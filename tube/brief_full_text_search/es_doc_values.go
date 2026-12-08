package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"bytes"
	"strconv"

	index "github.com/blevesearch/bleve_index_api"
	"github.com/glycerine/bleve/v2/size"
)

// Doc values: what aggregations read of a document, without its source.
//
// A shard indexes, for each keyword, number, date and boolean field of a
// document, the field's values as the engine converts them
// (esEnv.docValues: in order, duplicates kept, a keyword's whole) as one
// doc value of its own field, path+esDocValueSuffix: a field that gives
// its doc value (zapx DocValueField) and has no terms, so the values
// cost no dictionary entry. Every document also gets esDVMarker, so a
// document without a field's doc value is known to lack the field,
// rather than to be indexed before doc values were (whose values are
// then read from its source).

// esDocValueSuffix names a field's doc-value field.
const esDocValueSuffix = "\x00v"

// esDVMarker is the doc-value field every document indexed with doc
// values has.
const esDVMarker = "\x00dv"

// esDVSep separates the values of one doc value: a byte UTF-8 never
// holds, nor bleve's doc-value term separator (0xff).
const esDVSep = 0xfe

// esHasDocValues: a field whose values are kept as doc values.
func esHasDocValues(f *esField) bool {
	if f == nil || f.Raw["doc_values"] == false {
		return false
	}
	switch f.Type {
	case "keyword", "constant_keyword", "wildcard", "version", "ip", "boolean",
		"long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float", "unsigned_long",
		"date", "date_nanos":
		return true
	}
	return false
}

// esEncodeDV encodes converted values: each a tag ('s' string, 'n'
// number, 't' true, 'f' false) and its text, esDVSep between them; "x"
// when one cannot be (the source then gives them).
func esEncodeDV(vals []any) []byte {
	var b []byte
	for i, v := range vals {
		if i > 0 {
			b = append(b, esDVSep)
		}
		switch x := v.(type) {
		case string:
			if bytes.IndexByte([]byte(x), esDVSep) >= 0 || bytes.IndexByte([]byte(x), index.DocValueTermSeparator) >= 0 {
				return []byte{'x'}
			}
			b = append(append(b, 's'), x...)
		case float64:
			b = strconv.AppendFloat(append(b, 'n'), x, 'g', -1, 64)
		case bool:
			if x {
				b = append(b, 't')
			} else {
				b = append(b, 'f')
			}
		default:
			return []byte{'x'}
		}
	}
	return b
}

// esDecodeDV decodes esEncodeDV's values, appending them to out; false
// for "x".
func esDecodeDV(b []byte, out []any) ([]any, bool) {
	if len(b) == 1 && b[0] == 'x' {
		return out, false
	}
	for len(b) > 0 {
		v := b
		if i := bytes.IndexByte(b, esDVSep); i >= 0 {
			v, b = b[:i], b[i+1:]
		} else {
			b = nil
		}
		switch v[0] {
		case 's':
			out = append(out, string(v[1:]))
		case 'n':
			x, err := strconv.ParseFloat(string(v[1:]), 64)
			if err != nil {
				return out, false
			}
			out = append(out, x)
		case 't':
			out = append(out, true)
		case 'f':
			out = append(out, false)
		default:
			return out, false
		}
	}
	return out, true
}

// esDVField is a doc-value field: no terms, its doc value given
// (zapx DocValueField).
type esDVField struct {
	name string
	dv   []byte
}

func (f *esDVField) Name() string                                     { return f.name }
func (f *esDVField) ArrayPositions() []uint64                         { return nil }
func (f *esDVField) Options() index.FieldIndexingOptions              { return index.DocValues }
func (f *esDVField) Analyze()                                         {}
func (f *esDVField) Value() []byte                                    { return nil }
func (f *esDVField) NumPlainTextBytes() uint64                        { return 0 }
func (f *esDVField) Size() int                                        { return size.SizeOfPtr + len(f.name) + len(f.dv) }
func (f *esDVField) EncodedFieldType() byte                           { return 'v' }
func (f *esDVField) AnalyzedLength() int                              { return 0 }
func (f *esDVField) AnalyzedTokenFrequencies() index.TokenFrequencies { return nil }
func (f *esDVField) DocValue() []byte                                 { return f.dv }

// esDVReader reads a view's doc values of some fields, a document at a
// time.
type esDVReader struct {
	dvr   index.DocValueReader
	slot  map[string]int // doc-value field name: the field's position
	raw   [][]byte       // the document's doc value of each field
	have  []bool
	mark  bool // the document has esDVMarker
	id    index.IndexInternalID
	err   error
	visit index.DocValueVisitor
}

// dvReader reads the doc values of the fields at paths.
func (v *esIxView) dvReader(paths []string) (*esDVReader, error) {
	names := make([]string, 0, len(paths)+1)
	r := &esDVReader{slot: map[string]int{}, raw: make([][]byte, len(paths)), have: make([]bool, len(paths))}
	for i, p := range paths {
		r.slot[p+esDocValueSuffix] = i
		names = append(names, p+esDocValueSuffix)
	}
	names = append(names, esDVMarker)
	dvr, err := v.r.DocValueReader(names)
	if err != nil {
		return nil, err
	}
	r.dvr = dvr
	r.visit = func(field string, term []byte) {
		if field == esDVMarker {
			r.mark = true
			return
		}
		if i, ok := r.slot[field]; ok {
			r.raw[i] = term
			r.have[i] = true
		}
	}
	return r, nil
}

// load reads document num's doc values; false if it was indexed without
// them (its source has its values).
func (r *esDVReader) load(num int32) bool {
	r.mark = false
	clear(r.have)
	r.id = index.NewIndexInternalID(r.id[:0], uint64(num))
	if err := r.dvr.VisitDocValues(r.id, r.visit); err != nil {
		r.err = err
		return false
	}
	return r.mark
}

// values appends the loaded document's values of field i to out (none:
// it lacks the field); false if they must come from the source.
func (r *esDVReader) values(i int, out []any) ([]any, bool) {
	if !r.have[i] {
		return out, true
	}
	return esDecodeDV(r.raw[i], out)
}
