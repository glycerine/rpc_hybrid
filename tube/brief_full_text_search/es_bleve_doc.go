package brief

import (
	"sort"

	index "github.com/blevesearch/bleve_index_api"
	"github.com/glycerine/bleve/v2/analysis"
	"github.com/glycerine/bleve/v2/document"
)

// esKeywordMax: a non-text value longer than this many bytes is indexed
// as esLongValue, a term every such value shares: the documents with
// such a value stay among a term query's candidates, which the engine
// then checks exactly.
const esKeywordMax = 256

// esLongValue is the term of every long non-text value.
const esLongValue = "\x00long"

// esNumericSuffix names a numeric or date field's numeric view (for
// ranges), apart from its terms, which a numeric field's prefix-coded
// terms could collide with.
const esNumericSuffix = "\x00n"

// esStdAnalyzer analyzes as the ES engine does (analyze): its tokens,
// in order.
type esStdAnalyzer struct{}

func (esStdAnalyzer) Analyze(input []byte) analysis.TokenStream {
	toks := analyze(string(input))
	ts := make(analysis.TokenStream, len(toks))
	slab := make([]analysis.Token, len(toks))
	for i, t := range toks {
		slab[i] = analysis.Token{Term: []byte(t), Position: i + 1, Type: analysis.AlphaNumeric}
		ts[i] = &slab[i]
	}
	return ts
}

// esBleveDoc is the bleve document of an ES document under fields (the
// index's mapping), each mapped field indexed as the ES engine's own
// index of it would be: a text field's values by the standard analyzer
// (one field a value, so its length is their tokens), any other
// field's distinct values as the mapping converts them, a term each;
// numbers and dates also as numbers (esNumericSuffix), for ranges.
// Only postings: no locations, stored values or doc values.
func esBleveDoc(id string, src map[string]any, fields map[string]*esField) *document.Document {
	doc := document.NewDocument(id)
	env := &esEnv{fields: fields}
	d := &esDoc{rec: &DocRec{ID: id}, src: src}
	paths := make([]string, 0, len(fields))
	for p, f := range fields {
		if f.Type != "object" && f.Type != "nested" {
			paths = append(paths, p)
		}
	}
	sort.Strings(paths)
	for _, p := range paths {
		f := fields[p]
		vals := env.docValues(d, p)
		if len(vals) == 0 {
			continue
		}
		if isText(f) {
			for _, v := range vals {
				doc.AddField(document.NewTextFieldCustom(p, nil, []byte(scalarString(v)), index.IndexField, esStdAnalyzer{}))
			}
			continue
		}
		seen := map[string]bool{}
		for _, v := range vals {
			s := scalarString(v)
			if seen[s] {
				continue
			}
			seen[s] = true
			if len(s) > esKeywordMax {
				s = esLongValue
			}
			doc.AddField(document.NewTextFieldCustom(p, nil, []byte(s), index.IndexField, nil))
			if fv, ok := v.(float64); ok && isNumeric(f) {
				doc.AddField(document.NewNumericFieldWithIndexingOptions(p+esNumericSuffix, nil, fv, index.IndexField))
			}
		}
	}
	return doc
}

// esShardMap is an ES index's mappings, as a shard indexes under them.
type esShardMap struct {
	mappings map[string]any
	fields   map[string]*esField
}

// SetESDef gives the shard its index's Elasticsearch definition
// (esIndexDef JSON; empty: none, documents indexed natively). Documents
// indexed after are indexed under its mappings.
func (s *Shard) SetESDef(es []byte) {
	if len(es) == 0 {
		s.esMap.Store(nil)
		return
	}
	var def esIndexDef
	if decodeJSONNumber(es, &def) != nil {
		return
	}
	if def.Mappings == nil {
		def.Mappings = map[string]any{}
	}
	s.esMap.Store(&esShardMap{mappings: def.Mappings, fields: esFieldTable(def.Mappings)})
}

// fieldsFor is the field table a document is indexed under: the
// mappings', with what dynamic mapping adds for src (as its write did)
// when src has a path they lack.
func (m *esShardMap) fieldsFor(src map[string]any) map[string]*esField {
	if !esNeedsDynamic(src, m.fields, "") {
		return m.fields
	}
	nm, changed, err := applyDynamic(m.mappings, src)
	if err != nil || !changed {
		return m.fields
	}
	return esFieldTable(nm)
}

// esNeedsDynamic reports whether obj (at prefix) has a path fields
// lacks.
func esNeedsDynamic(obj map[string]any, fields map[string]*esField, prefix string) bool {
	for k, v := range obj {
		p := k
		if prefix != "" {
			p = prefix + "." + k
		}
		if fields[p] == nil {
			return true
		}
		if esValueNeedsDynamic(v, fields, p) {
			return true
		}
	}
	return false
}

func esValueNeedsDynamic(v any, fields map[string]*esField, p string) bool {
	switch x := v.(type) {
	case map[string]any:
		return esNeedsDynamic(x, fields, p)
	case []any:
		for _, e := range x {
			if esValueNeedsDynamic(e, fields, p) {
				return true
			}
		}
	}
	return false
}
