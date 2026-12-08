package brief

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"

	index "github.com/blevesearch/bleve_index_api"
	"github.com/glycerine/bleve/v2"
)

// The bleve document of an ES document (esBleveDoc) indexes each mapped
// field as the ES engine's own field index has it: a text field's
// tokens by the standard analyzer, any other field's distinct values
// (as the mapping converts them); bleve's postings of each term are the
// engine's, and its field statistics (documents with the field, their
// total length) the engine's BM25 statistics.
func TestESBleveDocMatchesEngineIndex(t *testing.T) {
	mappingsJSON := `{"properties":{
		"title":{"type":"text","fields":{"raw":{"type":"keyword","ignore_above":20}}},
		"tag":{"type":"keyword"},
		"lc":{"type":"keyword","normalizer":"lowercase"},
		"n":{"type":"long"},
		"when":{"type":"date"},
		"ok":{"type":"boolean"},
		"obj":{"properties":{"inner":{"type":"text"}}}
	}}`
	var mappings map[string]any
	if err := decodeJSONNumber([]byte(mappingsJSON), &mappings); err != nil {
		t.Fatal(err)
	}
	srcs := []string{
		`{"title":"The Quick brown fox, don't stop","tag":"a","lc":"MiXed","n":3,"when":"2024-01-02","ok":true,"obj":{"inner":"deep words here"}}`,
		`{"title":["fox one","fox two two"],"tag":["a","b","a"],"n":"7","ok":"false"}`,
		`{"title":"a title longer than twenty characters","tag":"` + strings.Repeat("z", 300) + `","when":1700000000000}`,
		`{"other":"unmapped","obj":{"inner":["x","y y"]}}`,
		// a text value analyzed in many chunks
		`{"title":"` + strings.Repeat("Don't stop, 1,000.5 Word\u4e2d\u6587 caf\u00e9's \\t\\nnext\u0301 ", 20000) + `"}`,
		`{}`,
	}
	fields := esFieldTable(mappings)
	env := &esEnv{fields: fields}
	dir := t.TempDir()
	idx, err := bleve.New(dir+"/b", bleve.NewIndexMapping())
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	b := idx.NewBatch()
	var docs []*esDoc
	for i, s := range srcs {
		var src map[string]any
		if err := decodeJSONNumber([]byte(s), &src); err != nil {
			t.Fatal(err)
		}
		id := fmt.Sprintf("d%d", i)
		docs = append(docs, &esDoc{rec: &DocRec{ID: id}, src: src})
		if err := b.IndexAdvanced(esBleveDoc(id, src, fields)); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.Batch(b); err != nil {
		t.Fatal(err)
	}
	ix, err := idx.Advanced()
	if err != nil {
		t.Fatal(err)
	}
	r, err := ix.Reader()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	paths := make([]string, 0, len(fields))
	for p := range fields {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		f := fields[p]
		if f.Type == "object" || f.Type == "nested" {
			continue
		}
		// the engine's index of the field (esCorpusView.shared's)
		want := map[string][]string{}
		docCount, total := 0, 0
		for _, d := range docs {
			seen := map[string]bool{}
			l := 0
			for _, v := range env.docValues(d, p) {
				var terms []string
				if isText(f) {
					terms = analyze(scalarString(v))
					l += len(terms)
				} else {
					s := scalarString(v)
					if seen[s] {
						continue
					}
					seen[s] = true
					l++
					if len(s) > esKeywordMax {
						s = esLongValue
					}
					terms = []string{s}
				}
				for _, t := range terms {
					if ds := want[t]; len(ds) == 0 || ds[len(ds)-1] != d.rec.ID {
						want[t] = append(ds, d.rec.ID)
					}
				}
			}
			if l > 0 {
				docCount++
				total += l
			}
		}
		got := map[string][]string{}
		fd, err := r.FieldDict(p)
		if err != nil {
			t.Fatal(err)
		}
		for e, err := fd.Next(); e != nil && err == nil; e, err = fd.Next() {
			tfr, err := r.TermFieldReader(nil, []byte(e.Term), p, false, false, false)
			if err != nil {
				t.Fatal(err)
			}
			var ids []string
			for tf, err := tfr.Next(nil); tf != nil && err == nil; tf, err = tfr.Next(nil) {
				ext, _ := r.ExternalID(tf.ID)
				ids = append(ids, ext)
			}
			tfr.Close()
			sort.Strings(ids)
			got[e.Term] = ids
		}
		fd.Close()
		wb, _ := json.Marshal(want)
		gb, _ := json.Marshal(got)
		if string(wb) != string(gb) {
			t.Errorf("%s: bleve postings %s, the engine's %s", p, gb, wb)
		}
		fl, ok := r.(interface {
			FieldLengthStats(field string) (docs, total uint64, err error)
		})
		if !ok {
			t.Fatalf("%T has no FieldLengthStats", r)
		}
		gd, gt, _ := fl.FieldLengthStats(p)
		if int(gd) != docCount || int(gt) != total {
			t.Errorf("%s: bleve %d docs, total %d; the engine's %d, %d", p, gd, gt, docCount, total)
		}
	}
	var _ index.IndexReader = r
}
