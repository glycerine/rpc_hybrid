package brief

import (
	"sort"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/blevesearch/go-porterstemmer"
	"github.com/glycerine/bleve/v2/analysis"
	"github.com/glycerine/bleve/v2/registry"
)

// esAnalyzer is one of ES's built-in analyzers, the ones a text field's
// mapping may name ("analyzer", "search_analyzer"). One implementation
// serves bleve's index (bleve), the query engine's terms (terms) and the
// highlighter (spans), so they cannot disagree.
type esAnalyzer struct {
	name       string
	split      byte // 's' standard tokenizer, 'l' letter, 'w' whitespace, 'k' keyword
	lower      bool // letters lowercased ('s' and 'l' always are)
	possessive bool // english_possessive_stemmer: a trailing 's dropped
	stop       bool // the _english_ stop words removed
	stem       bool // porter_stem
	ana        analysis.Analyzer
}

// esStopGap stands, in the engine's tokens of a document or a phrase,
// where a stop word was: it keeps positions (a phrase does not match
// across it unless the query has one there too), and matches no term.
const esStopGap = "\x01"

// esEnglishStop is Lucene's EnglishAnalyzer.ENGLISH_STOP_WORDS_SET,
// ES's _english_ stop words.
var esEnglishStop = func() map[string]bool {
	m := map[string]bool{}
	for _, w := range strings.Fields(`a an and are as at be but by for if in into is it no not of on or
		such that the their then there these they this to was will with`) {
		m[w] = true
	}
	return m
}()

var esAnalyzers = func() map[string]*esAnalyzer {
	m := map[string]*esAnalyzer{}
	for _, a := range []*esAnalyzer{
		{name: "standard", split: 's', lower: true},
		{name: "simple", split: 'l', lower: true},
		{name: "whitespace", split: 'w'},
		{name: "keyword", split: 'k'},
		{name: "stop", split: 'l', lower: true, stop: true},
		{name: "english", split: 's', lower: true, possessive: true, stop: true, stem: true},
	} {
		if a.split == 'k' {
			a.ana = &analysis.DefaultAnalyzer{Tokenizer: esKeywordTokenizer{a}}
		} else {
			a.ana = &analysis.DefaultAnalyzer{Tokenizer: esAnalyzerTokenizer{a}}
		}
		m[a.name] = a
	}
	m["standard"].ana = esStdAnalyzer // the same terms, already tuned
	return m
}()

// esStandard is the analyzer of a text field that names none.
var esStandard = esAnalyzers["standard"]

// esAnalyzerNames lists the analyzers a mapping may name.
func esAnalyzerNames() string {
	var n []string
	for k := range esAnalyzers {
		n = append(n, k)
	}
	sort.Strings(n)
	return strings.Join(n, ", ")
}

// indexAnalyzer is the analyzer f's values are indexed with.
func (f *esField) indexAnalyzer() *esAnalyzer {
	if f != nil && f.Analyzer != nil {
		return f.Analyzer
	}
	return esStandard
}

// searchAnalyzer is the analyzer a query of f analyzes its text with.
func (f *esField) searchAnalyzer() *esAnalyzer {
	if f != nil && f.SearchAnalyzer != nil {
		return f.SearchAnalyzer
	}
	return f.indexAnalyzer()
}

// checkAnalyzers refuses a mapping naming an analyzer Brief does not
// have, as ES refuses one not configured (custom analyzers from
// index.analysis settings are not supported).
func checkAnalyzers(mappings map[string]any) *esError {
	paths := make([]string, 0)
	fields := esFieldTable(mappings)
	for p := range fields {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		raw := fields[p].Raw
		for _, k := range []string{"analyzer", "search_analyzer", "search_quote_analyzer"} {
			v, ok := raw[k]
			if !ok {
				continue
			}
			name, _ := v.(string)
			if esAnalyzers[name] == nil {
				return esErr(400, "mapper_parsing_exception", "Failed to parse mapping [_doc]: analyzer [%s] has not been configured in mappings (Brief has %s)", scalarString(v), esAnalyzerNames())
			}
		}
		if _, ok := raw["search_analyzer"]; ok {
			if _, ok := raw["analyzer"]; !ok {
				return esErr(400, "mapper_parsing_exception", "Failed to parse mapping [_doc]: analyzer on field [%s] must be set when search_analyzer is set", p)
			}
		}
	}
	return nil
}

// esAnaScratch: buffers for one analysis, kept for the next.
type esAnaScratch struct {
	buf, out []byte
	bounds   []int32
	runes    []rune
	// stems: each word's Porter stem, once stemmed (words repeat: text,
	// and code most of all, uses few distinct words), up to esStemMemo
	stems map[string]string
}

// esStemMemo bounds a scratch's stems.
const esStemMemo = 1 << 16

var esAnaScratchPool = sync.Pool{New: func() any { return new(esAnaScratch) }}

// analyzeInto appends each token of s, as a analyzes it, to buf and its
// start and end in buf to bounds; a stop word is an empty token there.
func analyzeInto[T string | []byte](a *esAnalyzer, s T, sc *esAnaScratch, buf []byte, bounds []int32) ([]byte, []int32) {
	switch a.split {
	case 's':
		buf, bounds = esTokens(s, buf, bounds)
	case 'l':
		buf, bounds = esRunTokens(s, buf, bounds, unicode.IsLetter, a.lower)
	case 'w':
		buf, bounds = esRunTokens(s, buf, bounds, func(r rune) bool { return !javaWhitespace(r) }, a.lower)
	case 'k':
		if len(s) > 0 {
			start := len(buf)
			buf = append(buf, s...)
			bounds = append(bounds, int32(start), int32(len(buf)))
		}
	}
	if !a.possessive && !a.stop && !a.stem {
		return buf, bounds
	}
	// the filters, each token into sc.out, then back into buf
	out := sc.out[:0]
	for k := 0; k < len(bounds); k += 2 {
		t := buf[bounds[k]:bounds[k+1]]
		if a.possessive {
			t = dropPossessive(t)
		}
		start := len(out)
		if a.stop && esEnglishStop[string(t)] {
			bounds[k], bounds[k+1] = int32(start), int32(start)
			continue
		}
		if a.stem && utf8.RuneCount(t) > 2 {
			if st, ok := sc.stems[string(t)]; ok {
				out = append(out, st...)
			} else {
				sc.runes = sc.runes[:0]
				for _, r := range string(t) {
					sc.runes = append(sc.runes, r)
				}
				for _, r := range porterstemmer.StemWithoutLowerCasing(sc.runes) {
					out = utf8.AppendRune(out, r)
				}
				if sc.stems == nil {
					sc.stems = map[string]string{}
				}
				if len(sc.stems) < esStemMemo {
					sc.stems[string(t)] = string(out[start:])
				}
			}
		} else {
			out = append(out, t...)
		}
		bounds[k], bounds[k+1] = int32(start), int32(len(out))
	}
	sc.out = out
	// the caller's buf starts empty (bounds count from 0): out replaces it
	buf = append(buf[:0], out...)
	return buf, bounds
}

// dropPossessive is Lucene's EnglishPossessiveFilter: a trailing 's
// (with any of its apostrophes) removed.
func dropPossessive(t []byte) []byte {
	n := len(t)
	if n < 2 || t[n-1] != 's' && t[n-1] != 'S' {
		return t
	}
	r, w := utf8.DecodeLastRune(t[:n-1])
	if r == '\'' || r == '’' || r == '＇' {
		return t[:n-1-w]
	}
	return t
}

// javaWhitespace is Java's Character.isWhitespace, which the whitespace
// tokenizer splits at: no-break spaces are not whitespace.
func javaWhitespace(r rune) bool {
	return unicode.IsSpace(r) && r != ' ' && r != ' ' && r != ' '
}

// esRunTokens appends each maximal run of runes in of s as a token.
func esRunTokens[T string | []byte](s T, buf []byte, bounds []int32, in func(rune) bool, lower bool) ([]byte, []int32) {
	start, runes := len(buf), 0
	for i := 0; i < len(s); {
		r, w := esDecodeRune(s, i)
		i += w
		if !in(r) {
			if runes > 0 {
				bounds = append(bounds, int32(start), int32(len(buf)))
			}
			start, runes = len(buf), 0
			continue
		}
		if runes == maxTokenLength {
			bounds = append(bounds, int32(start), int32(len(buf)))
			start, runes = len(buf), 0
		}
		if lower {
			r = unicode.ToLower(r)
		}
		buf = utf8.AppendRune(buf, r)
		runes++
	}
	if runes > 0 {
		bounds = append(bounds, int32(start), int32(len(buf)))
	}
	return buf, bounds
}

// terms is s's tokens as a analyzes it, esStopGap for each stop word.
func (a *esAnalyzer) terms(s string) []string {
	sc := esAnaScratchPool.Get().(*esAnaScratch)
	defer esAnaScratchPool.Put(sc)
	var buf []byte
	buf, sc.bounds = analyzeInto(a, s, sc, sc.buf[:0], sc.bounds[:0])
	sc.buf = buf
	out := make([]string, 0, len(sc.bounds)/2)
	for k := 0; k < len(sc.bounds); k += 2 {
		if sc.bounds[k] == sc.bounds[k+1] {
			out = append(out, esStopGap)
			continue
		}
		out = append(out, string(buf[sc.bounds[k]:sc.bounds[k+1]]))
	}
	return out
}

// queryTerms is the terms a query's text analyzes to (a match's terms):
// no stop words.
func (a *esAnalyzer) queryTerms(s string) []string {
	t := a.terms(s)
	out := t[:0]
	for _, x := range t {
		if x != esStopGap {
			out = append(out, x)
		}
	}
	return out
}

// phraseTerms is a phrase's terms: a stop word inside it is esStopGap,
// which a document's token at that position matches whatever it is
// (phraseFreq), as ES's positions keep the place a stop word had.
func (a *esAnalyzer) phraseTerms(s string) []string {
	t := a.terms(s)
	for len(t) > 0 && t[0] == esStopGap {
		t = t[1:]
	}
	for len(t) > 0 && t[len(t)-1] == esStopGap {
		t = t[:len(t)-1]
	}
	return t
}

// esGap: a token of the engine's that is no term (a stop word's place,
// or the gap between two values).
func esGap(t string) bool { return t == esStopGap || t == "\x00" }

// spans are rs's tokens as a analyzes them, with where each is in rs
// (in runes), for the highlighter; a stop word's Term is esStopGap.
func (a *esAnalyzer) spans(rs []rune) []hlTok {
	var toks []hlTok
	switch a.split {
	case 's':
		toks = analyzeSpans(rs)
	case 'k':
		if len(rs) > 0 {
			toks = []hlTok{{string(rs), 0, len(rs)}}
		}
	default:
		in := unicode.IsLetter
		if a.split == 'w' {
			in = func(r rune) bool { return !javaWhitespace(r) }
		}
		start := -1
		for i := 0; i <= len(rs); i++ {
			if i < len(rs) && in(rs[i]) {
				if start < 0 {
					start = i
				}
				continue
			}
			if start >= 0 {
				t := string(rs[start:i])
				if a.lower {
					t = strings.ToLower(t)
				}
				toks = append(toks, hlTok{t, start, i})
				start = -1
			}
		}
	}
	if a.split == 's' && !a.possessive && !a.stop && !a.stem {
		return toks
	}
	for i := range toks {
		if t := a.terms(toks[i].Term); len(t) == 1 {
			toks[i].Term = t[0]
		}
	}
	return toks
}

// esAnalyzerTokenizer is a's analysis as a bleve tokenizer: its tokens
// are a's terms, stop words left out. A token never spans ASCII
// whitespace, so input may be split there (WhitespaceSplittable). It
// records no offsets: ES fields are indexed without locations.
type esAnalyzerTokenizer struct{ a *esAnalyzer }

func (esAnalyzerTokenizer) WhitespaceSplittable() {}

func (t esAnalyzerTokenizer) Tokenize(input []byte) analysis.TokenStream {
	_, ts := t.TokenizeInto(input, nil, nil)
	return ts
}

func (t esAnalyzerTokenizer) TokenizeInto(input []byte, slab []analysis.Token, ts analysis.TokenStream) ([]analysis.Token, analysis.TokenStream) {
	return esTokenizeInto(t.a, input, slab, ts)
}

// esKeywordTokenizer is the keyword analyzer's: the whole value one
// token, so it may not be split.
type esKeywordTokenizer struct{ a *esAnalyzer }

func (t esKeywordTokenizer) Tokenize(input []byte) analysis.TokenStream {
	_, ts := esTokenizeInto(t.a, input, nil, nil)
	return ts
}

func esTokenizeInto(a *esAnalyzer, input []byte, slab []analysis.Token, ts analysis.TokenStream) ([]analysis.Token, analysis.TokenStream) {
	sc := esAnaScratchPool.Get().(*esAnaScratch)
	sc.buf, sc.bounds = analyzeInto(a, input, sc, sc.buf[:0], sc.bounds[:0])
	n := 0
	for k := 0; k < len(sc.bounds); k += 2 {
		if sc.bounds[k] != sc.bounds[k+1] {
			n++
		}
	}
	if cap(slab) < n {
		slab = append(slab[:cap(slab)], make([]analysis.Token, n-cap(slab))...)
	}
	slab = slab[:n]
	ts = ts[:0]
	i := 0
	for k := 0; k < len(sc.bounds); k += 2 {
		if sc.bounds[k] == sc.bounds[k+1] {
			continue // a stop word: no term, but its position is kept
		}
		term := sc.buf[sc.bounds[k]:sc.bounds[k+1]]
		// positions count stop words, as the engine's tokens (esStopGap)
		// and ES's do: a phrase check reads them (esFieldIx.positions)
		slab[i] = analysis.Token{Term: append(slab[i].Term[:0], term...), Position: k/2 + 1, Type: analysis.AlphaNumeric}
		ts = append(ts, &slab[i])
		i++
	}
	if cap(sc.buf) <= 1<<20 && cap(sc.out) <= 1<<20 {
		esAnaScratchPool.Put(sc)
	}
	return slab, ts
}

// esStdAnalyzerName names the ES standard analyzer in bleve's registry,
// for the bleve mapping every index has (defaultBleveMapping).
const esStdAnalyzerName = "es_standard"

func init() {
	registry.RegisterAnalyzer(esStdAnalyzerName, func(map[string]interface{}, *registry.Cache) (analysis.Analyzer, error) {
		return esStdAnalyzer, nil
	})
}
