package brief

import (
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"sort"
	"sync"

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

// esStdAnalyzer analyzes as the ES engine does (analyze): a
// DefaultAnalyzer of esStdTokenizer alone, which bleve analyzes a chunk
// at a time into packed terms (analysis.Chunkable), reusing its tokens.
var esStdAnalyzer = &analysis.DefaultAnalyzer{Tokenizer: esStdTokenizer{}}

// esStdTokenizer is analyze's tokenizer (esTokens) as a bleve
// tokenizer. A token never spans ASCII whitespace, so input may be
// split there (WhitespaceSplittable). It records no offsets: ES fields
// are indexed without locations.
type esStdTokenizer struct{}

func (esStdTokenizer) WhitespaceSplittable() {}

func (t esStdTokenizer) Tokenize(input []byte) analysis.TokenStream {
	_, ts := t.TokenizeInto(input, nil, nil)
	return ts
}

// esTokScratch: esTokens' buffers, kept for the next call.
type esTokScratch struct {
	buf    []byte
	bounds []int32
}

var esTokScratchPool = sync.Pool{New: func() any { return new(esTokScratch) }}

func (esStdTokenizer) TokenizeInto(input []byte, slab []analysis.Token, ts analysis.TokenStream) ([]analysis.Token, analysis.TokenStream) {
	sc := esTokScratchPool.Get().(*esTokScratch)
	sc.buf, sc.bounds = esTokens(input, sc.buf[:0], sc.bounds[:0])
	n := len(sc.bounds) / 2
	if cap(slab) < n {
		slab = append(slab[:cap(slab)], make([]analysis.Token, n-cap(slab))...)
	}
	slab = slab[:n]
	ts = ts[:0]
	for i := range slab {
		term := sc.buf[sc.bounds[2*i]:sc.bounds[2*i+1]]
		slab[i] = analysis.Token{Term: append(slab[i].Term[:0], term...), Position: i + 1, Type: analysis.AlphaNumeric}
		ts = append(ts, &slab[i])
	}
	if cap(sc.buf) <= 1<<20 {
		esTokScratchPool.Put(sc)
	}
	return slab, ts
}

// esBleveDoc is the bleve document of an ES document under fields (the
// index's mapping), each mapped field indexed as the ES engine's own
// index of it would be: a text field's values by the standard analyzer
// (one field a value, so its length is their tokens), any other
// field's distinct values as the mapping converts them, a term each;
// numbers and dates also as numbers (esNumericSuffix), for ranges;
// and a keyword, number, date or boolean field's values as a doc value
// (es_doc_values.go). No locations or stored values.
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
			// with term vectors: each term's positions, for phrases
			// (esFieldIx.positions). The values of a field of several
			// take array positions, which a phrase cannot span.
			for i, v := range vals {
				var ap []uint64
				if len(vals) > 1 {
					ap = []uint64{uint64(i)}
				}
				tf := document.NewTextFieldCustom(p, ap, []byte(scalarString(v)), index.IndexField|index.IncludeTermVectors, f.indexAnalyzer().ana)
				tf.PackLocations()
				doc.AddField(tf)
			}
			continue
		}
		if esHasDocValues(f) {
			doc.AddField(&esDVField{name: p + esDocValueSuffix, dv: esEncodeDV(vals)})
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
	doc.AddField(&esDVField{name: esDVMarker, dv: []byte{'1'}})
	return doc
}

// esShardMap is an ES index's mappings, as a shard indexes under them.
type esShardMap struct {
	mappings map[string]any
	fields   map[string]*esField
}

// SetESDef gives the shard its index's Elasticsearch definition
// (esIndexDef JSON; empty: no mappings, every field dynamic). Documents
// indexed after are indexed under its mappings.
//
// As in OpenSearch, a change applies to documents indexed after it:
// those already indexed are not re-indexed (_update_by_query does that).
func (s *Shard) SetESDef(es []byte) {
	var def esIndexDef
	if len(es) > 0 && decodeJSONNumber(es, &def) != nil {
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

// sourceOpts decode as encoding/json does (v1 semantics), numbers in an
// interface value as json.Number of their text (as Decoder.UseNumber).
var sourceOpts = jsonv2.JoinOptions(json.DefaultOptionsV1(), jsonv2.WithUnmarshalers(
	jsonv2.UnmarshalFromFunc(func(dec *jsontext.Decoder, v *any) error {
		if dec.PeekKind() != '0' {
			return errors.ErrUnsupported
		}
		val, err := dec.ReadValue()
		if err != nil {
			return err
		}
		*v = json.Number(val)
		return nil
	})))

// decodeSource decodes a stored _source as decodeJSONNumber does, from
// the bytes as they are (json.Decoder reads them into a buffer of its
// own first).
func decodeSource(b []byte) (map[string]any, error) {
	var m map[string]any
	if err := jsonv2.Unmarshal(b, &m, sourceOpts); err != nil {
		// what v1 tolerates and v2 does not (data after the value)
		m = nil
		if err := decodeJSONNumber(b, &m); err != nil {
			return nil, err
		}
	}
	return m, nil
}
