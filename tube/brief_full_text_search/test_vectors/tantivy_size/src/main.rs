// tantivy_size INPUT DIR: index the documents in INPUT (JSON lines
// {"id": ..., "src": {"title", "url", "path", "body"}}, what brief
// indexes from a directory of files) into a tantivy index at DIR, with a
// schema like brief's files mapping (FilesMappings): title and body
// english (stemmed, without stop words), path standard, all three with
// word positions; title, path and url keywords with fast fields; only
// _id stored. Merged into one segment. Prints "key value" lines: the
// segment's bytes by component, and its text fields' terms and
// positions.
//
// A line may also hold "tok": {"title": [[term, position], ...], "path":
// ..., "body": ...}, the tokens brief's analyzers made: then the text
// fields take those (pre-tokenized), for a comparison of the encodings
// alone.
use std::io::{BufRead, BufReader};
use tantivy::postings::Postings;
use tantivy::schema::*;
use tantivy::tokenizer::*;
use tantivy::{doc, DocSet, Index, IndexWriter};

fn main() -> tantivy::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (input, dir) = (&args[1], &args[2]);
    let text = |tokenizer: &str| {
        TextOptions::default().set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer(tokenizer)
                .set_index_option(IndexRecordOption::WithFreqsAndPositions),
        )
    };
    let mut sb = Schema::builder();
    let id = sb.add_text_field("_id", STRING | STORED);
    let title = sb.add_text_field("title", text("english"));
    let title_kw = sb.add_text_field("title.keyword", STRING | FAST);
    let url = sb.add_text_field("url", STRING | FAST);
    let path = sb.add_text_field("path", text("default"));
    let path_kw = sb.add_text_field("path.keyword", STRING | FAST);
    let body = sb.add_text_field("body", text("english"));
    std::fs::create_dir_all(dir)?;
    let index = Index::create_in_dir(dir, sb.build())?;
    index.tokenizers().register(
        "english",
        TextAnalyzer::builder(SimpleTokenizer::default())
            .filter(RemoveLongFilter::limit(256))
            .filter(LowerCaser)
            .filter(StopWordFilter::new(Language::English).unwrap())
            .filter(Stemmer::new(Language::English))
            .build(),
    );
    let mut w: IndexWriter = index.writer_with_num_threads(1, 500_000_000)?;
    let mut docs = 0u64;
    for line in BufReader::new(std::fs::File::open(input)?).lines() {
        let v: serde_json::Value = serde_json::from_str(&line?).expect("a JSON line");
        let s = &v["src"];
        let g = |k: &str| s[k].as_str().unwrap_or("").to_string();
        let (t, p) = (g("title"), g("path"));
        let mut d = doc!(
            id => v["id"].as_str().unwrap_or(""),
            url => g("url"),
        );
        let tok = &v["tok"];
        for (name, f) in [("title", title), ("path", path), ("body", body)] {
            if tok.is_object() {
                let tokens = tok[name]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .map(|tp| Token {
                                text: tp[0].as_str().unwrap_or("").to_string(),
                                position: tp[1].as_u64().unwrap_or(1).saturating_sub(1) as usize,
                                ..Default::default()
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                d.add_pre_tokenized_text(f, PreTokenizedString { text: String::new(), tokens });
            } else {
                d.add_text(f, g(name));
            }
        }
        // the keywords' ignore_above
        if t.len() <= 256 {
            d.add_text(title_kw, &t);
        }
        if p.len() <= 1024 {
            d.add_text(path_kw, &p);
        }
        w.add_document(d)?;
        docs += 1;
    }
    w.commit()?;
    let ids = index.searchable_segment_ids()?;
    if ids.len() > 1 {
        w.merge(&ids).wait()?;
    }
    w.garbage_collect_files().wait()?;
    w.wait_merging_threads()?;
    let searcher = index.reader()?.searcher();
    println!("docs {}", docs);
    println!("segments {}", searcher.segment_readers().len());
    let (mut total, mut termdict, mut postings, mut positions) = (0, 0, 0, 0);
    let (mut fast, mut norms, mut store) = (0, 0, 0);
    let (mut terms, mut npos) = (0u64, 0u64);
    let (mut all_terms, mut all_postings) = (0u64, 0u64);
    for sr in searcher.segment_readers() {
        let sp = sr.space_usage()?;
        total += sp.total().get_bytes();
        termdict += sp.termdict().total().get_bytes();
        postings += sp.postings().total().get_bytes();
        positions += sp.positions().total().get_bytes();
        fast += sp.fast_fields().total().get_bytes();
        norms += sp.fieldnorms().total().get_bytes();
        store += sp.store().total().get_bytes();
        for f in [id, title, title_kw, url, path, path_kw, body] {
            let inv = sr.inverted_index(f)?;
            let mut st = inv.terms().stream()?;
            while st.advance() {
                all_terms += 1;
                all_postings += st.value().doc_freq as u64;
            }
        }
        for f in [body, title, path] {
            let inv = sr.inverted_index(f)?;
            let mut st = inv.terms().stream()?;
            while st.advance() {
                terms += 1;
                let mut pl = inv.read_postings_from_terminfo(st.value(), IndexRecordOption::WithFreqs)?;
                while pl.doc() != tantivy::TERMINATED {
                    npos += pl.term_freq() as u64;
                    pl.advance();
                }
            }
        }
    }
    println!("total {}", total);
    println!("termdict {}", termdict);
    println!("postings {}", postings);
    println!("positions {}", positions);
    println!("fast {}", fast);
    println!("fieldnorms {}", norms);
    println!("store {}", store);
    println!("text_terms {}", terms);
    println!("text_positions {}", npos);
    println!("all_terms {}", all_terms);
    println!("all_postings {}", all_postings);
    Ok(())
}
