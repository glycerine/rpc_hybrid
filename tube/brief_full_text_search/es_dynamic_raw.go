package brief

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// applyDynamicRaw is applyDynamic (es_meta.go) over a document's JSON
// bytes rather than a decoded map: the same errors, mapping changes and
// "changed", for a fraction of the allocation. It reads field names and
// the kind of each value from the bytes in place, and decodes a value
// only where applyDynamic's answer depends on it: a field new to the
// mapping (inferMapping), or a string in a field whose type reads
// strings (checkReadsStrings). A 4 KB text field already mapped is
// never copied.
//
// It never changes mappings. When the document adds a field, it walks a
// copy, and returns that; otherwise it returns mappings itself.
//
// A document the byte walk does not take as applyDynamic's map decode
// would (not one JSON object; invalid UTF-8; duplicate names; bytes after
// the object) is decoded into a map and given to applyDynamic, so its
// answer is applyDynamic's by construction (dynRawFallbacks counts them).
func applyDynamicRaw(mappings map[string]any, raw []byte) (map[string]any, bool, error) {
	raw = bytes.TrimSpace(raw)
	if !rawJSONObject(raw) {
		return applyDynamicDecoded(mappings, raw)
	}
	doc := jval{raw: raw}
	w := &dynWalk{}
	err := w.walk(doc, mappings, "", dynamicOf(mappings, "true"))
	switch {
	case errors.Is(err, errDynNeedsChange):
		// a field to add: walk again on a copy, adding it
		out := deepCopyMap(mappings)
		w = &dynWalk{mutate: true}
		if err := w.walk(doc, out, "", dynamicOf(out, "true")); err != nil {
			return nil, false, err
		}
		return out, w.changed, nil
	case err != nil:
		return nil, false, err
	}
	return mappings, false, nil
}

// rawJSONObject reports whether raw is one JSON object that the byte walk
// reads as a map decode would: valid, valid UTF-8, no duplicate names,
// nothing after it.
func rawJSONObject(raw []byte) bool {
	return len(raw) > 0 && raw[0] == '{' && jsontext.Value(raw).IsValid()
}

// applyDynamicDecoded is the fallback: decode, then applyDynamic.
func applyDynamicDecoded(mappings map[string]any, raw []byte) (map[string]any, bool, error) {
	dynRawFallbacks.Add(1)
	var src map[string]any
	if err := decodeJSONNumber(raw, &src); err != nil || src == nil {
		return nil, false, esErr(400, "document_parsing_exception", "[1:1] failed to parse: %v", err)
	}
	return applyDynamic(mappings, src)
}

// dynRawFallbacks counts documents applyDynamicRaw decoded into a map.
var dynRawFallbacks atomic.Int64

// errDynNeedsChange stops a read-only walk at the first field it would
// add to the mapping.
var errDynNeedsChange = errors.New("dynamic mapping adds a field")

// jval is a JSON value: its bytes, or, for a dotted name ("a.b": v read
// as "a": {"b": v}), a one-member object made up of syn.
type jval struct {
	raw []byte
	syn *jmember
}

type jmember struct {
	k string
	v jval
}

// kind is the value's first byte: '{', '[', '"', 't', 'f', 'n', or a
// number's first byte.
func (v jval) kind() byte {
	if v.syn != nil {
		return '{'
	}
	return v.raw[0]
}

// members are an object's members in key order (sortedKeys).
func (v jval) members() ([]jmember, error) {
	if v.syn != nil {
		return []jmember{*v.syn}, nil
	}
	var out []jmember
	err := scanJSON(v.raw, func(dec *jsontext.Decoder) error {
		if _, err := dec.ReadToken(); err != nil { // {
			return err
		}
		for dec.PeekKind() != '}' {
			name, err := dec.ReadToken()
			if err != nil {
				return err
			}
			k := name.String() // before the next read voids the token
			val, err := dec.ReadValue()
			if err != nil {
				return err
			}
			end := int(dec.InputOffset())
			out = append(out, jmember{k: k, v: jval{raw: v.raw[end-len(val) : end]}})
		}
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].k < out[j].k })
	return out, err
}

// list is asList: an array's elements, or the value alone.
func (v jval) list() ([]jval, error) {
	if v.kind() != '[' {
		return []jval{v}, nil
	}
	var out []jval
	err := scanJSON(v.raw, func(dec *jsontext.Decoder) error {
		if _, err := dec.ReadToken(); err != nil { // [
			return err
		}
		for dec.PeekKind() != ']' {
			val, err := dec.ReadValue()
			if err != nil {
				return err
			}
			end := int(dec.InputOffset())
			out = append(out, jval{raw: v.raw[end-len(val) : end]})
		}
		return nil
	})
	return out, err
}

// decoded is the value as a map decode gives it.
func (v jval) decoded() any {
	if v.syn != nil {
		return map[string]any{v.syn.k: v.syn.v.decoded()}
	}
	var x any
	decodeJSONNumber(v.raw, &x)
	return x
}

// forCheck is the value checkValue(path, typ, ...) is given: what decides
// its answer and nothing more. An object's members never do, nor a
// string's text unless typ reads strings.
func (v jval) forCheck(typ string) any {
	switch v.kind() {
	case '{':
		return map[string]any{}
	case 'n':
		return nil
	case 't':
		return true
	case 'f':
		return false
	case '"':
		if !checkReadsStrings(typ) {
			return ""
		}
	}
	return v.decoded()
}

// inferMappingJ is inferMapping(v.decoded()), decoding only scalars.
func inferMappingJ(v jval) (map[string]any, error) {
	switch v.kind() {
	case 'n':
		return nil, nil
	case '{':
		return map[string]any{"properties": map[string]any{}}, nil
	case '[':
		es, err := v.list()
		if err != nil {
			return nil, err
		}
		for _, e := range es {
			m, err := inferMappingJ(e)
			if m != nil || err != nil {
				return m, err
			}
		}
		return nil, nil
	}
	return inferMapping(v.decoded()), nil
}

var jsonDecoders = sync.Pool{New: func() any { return jsontext.NewDecoder(bytes.NewBuffer(nil)) }}

// scanJSON runs f with a decoder reading raw in place (no copy).
func scanJSON(raw []byte, f func(*jsontext.Decoder) error) error {
	dec := jsonDecoders.Get().(*jsontext.Decoder)
	dec.Reset(bytes.NewBuffer(raw))
	err := f(dec)
	dec.Reset(bytes.NewBuffer(nil))
	jsonDecoders.Put(dec)
	return err
}

// dynWalk is applyDynamic's walk over jvals. Read-only (mutate false), it
// stops with errDynNeedsChange where applyDynamic would add a field.
type dynWalk struct {
	mutate  bool
	changed bool
}

// walk is applyDynamic's walk, line for line; keep the two alike.
func (w *dynWalk) walk(obj jval, mobj map[string]any, path string, dyn string) error {
	ms, err := obj.members()
	if err != nil {
		return err
	}
	props, _ := mobj["properties"].(map[string]any)
	for _, m := range ms {
		k, v := m.k, m.v
		if strings.HasPrefix(k, "_") && path == "" && (k == "_id" || k == "_index" || k == "_source" || k == "_seq_no") {
			return esErr(400, "document_parsing_exception", "[1:2] Field [%s] is a metadata field and cannot be added inside a document. Use the index API request parameters.", k)
		}
		full := k
		if path != "" {
			full = path + "." + k
		}
		fm, _ := props[k].(map[string]any)
		if fm == nil {
			// dotted names map into objects ("a.b": 1 is a.b)
			if strings.Contains(k, ".") {
				parts := strings.SplitN(k, ".", 2)
				syn := jval{syn: &jmember{k: parts[0], v: jval{syn: &jmember{k: parts[1], v: v}}}}
				if err := w.walk(syn, mobj, path, dyn); err != nil {
					return err
				}
				props, _ = mobj["properties"].(map[string]any)
				continue
			}
			switch dyn {
			case "strict":
				within := path
				if within == "" {
					within = "_doc"
				}
				return esErr(400, "strict_dynamic_mapping_exception",
					"[1:%d] mapping set to strict, dynamic introduction of [%s] within [%s] is not allowed", len(k)+4, k, within)
			case "false":
				continue
			}
			nm, err := inferMappingJ(v)
			if err != nil {
				return err
			}
			if nm == nil {
				continue // null or empty array: no mapping yet
			}
			if !w.mutate {
				return errDynNeedsChange
			}
			if props == nil {
				props = map[string]any{}
				mobj["properties"] = props
			}
			props[k] = nm
			fm = nm
			w.changed = true
		}
		if fm["enabled"] == false {
			continue
		}
		typ, _ := fm["type"].(string)
		es, err := v.list()
		if err != nil {
			return err
		}
		if typ == "" || typ == "object" || typ == "nested" {
			for _, e := range es {
				switch e.kind() {
				case '{':
					if err := w.walk(e, fm, full, dynamicOf(fm, dyn)); err != nil {
						return err
					}
				case 'n':
				default:
					if typ != "" || fm["properties"] != nil {
						return esErr(400, "document_parsing_exception",
							"[1:2] object mapping for [%s] tried to parse field [%s] as object, but found a concrete value", full, k)
					}
				}
			}
			continue
		}
		for _, e := range es {
			if err := checkValue(full, typ, fm, e.forCheck(typ)); err != nil {
				return err
			}
		}
	}
	return nil
}
