package brief

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"path/filepath"
	"unicode/utf8"
	"unsafe"
)

// decodeForIndex decodes a stored source for the indexer, in one pass:
// what decodeSource gives (numbers json.Number). A
// string without escapes aliases raw rather than being copied, and one
// with escapes is unquoted once, so raw must not change while the map
// is in use: the indexer's sources are its own (a fresh copy from the
// store, a file it read, or a body a replica was sent), and bleve copies
// what it keeps.
//
// A source the one-pass walk does not read as they would (not one JSON
// object; invalid UTF-8; duplicate names; anything after it; a number
// float64 cannot hold) is given to them instead.
func decodeForIndex(raw []byte) (map[string]any, error) {
	if rawJSONObject(raw) {
		var m map[string]any
		err := scanJSON(raw, func(dec *jsontext.Decoder) error {
			v, err := decodeIndexValue(dec, raw)
			m, _ = v.(map[string]any)
			return err
		})
		if err == nil {
			return m, nil
		}
	}
	return decodeSource(raw)
}

// errIndexDecode: the one-pass walk leaves this source to the standard
// decoders.
type errIndexDecode struct{}

func (errIndexDecode) Error() string { return "brief: decodeForIndex: not in one pass" }

// aliasString is b as a string, sharing b's bytes.
func aliasString(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b))
}

// indexString is a JSON string value v (quoted, a slice of raw) decoded.
func indexString(v []byte) (string, error) {
	if bytes.IndexByte(v, '\\') < 0 {
		return aliasString(v[1 : len(v)-1]), nil
	}
	u, err := jsontext.AppendUnquote(nil, v)
	if err != nil {
		return "", errIndexDecode{}
	}
	return aliasString(u), nil
}

func decodeIndexValue(dec *jsontext.Decoder, raw []byte) (any, error) {
	switch dec.PeekKind() {
	case '{':
		if _, err := dec.ReadToken(); err != nil {
			return nil, err
		}
		m := map[string]any{}
		for dec.PeekKind() != '}' {
			kv, err := dec.ReadValue()
			if err != nil {
				return nil, err
			}
			end := int(dec.InputOffset())
			k, err := indexString(raw[end-len(kv) : end])
			if err != nil {
				return nil, err
			}
			v, err := decodeIndexValue(dec, raw)
			if err != nil {
				return nil, err
			}
			m[k] = v
		}
		_, err := dec.ReadToken()
		return m, err
	case '[':
		if _, err := dec.ReadToken(); err != nil {
			return nil, err
		}
		a := []any{}
		for dec.PeekKind() != ']' {
			v, err := decodeIndexValue(dec, raw)
			if err != nil {
				return nil, err
			}
			a = append(a, v)
		}
		_, err := dec.ReadToken()
		return a, err
	}
	v, err := dec.ReadValue()
	if err != nil {
		return nil, err
	}
	end := int(dec.InputOffset())
	v = raw[end-len(v) : end]
	switch v[0] {
	case '"':
		return indexString(v)
	case 't':
		return true, nil
	case 'f':
		return false, nil
	case 'n':
		return nil, nil
	}
	return json.Number(aliasString(v)), nil
}

// fileFields is the document of the file at absolute path p, shown as
// rel, with content body, as decoding its fileSource gives it, made
// without that JSON: body aliased, not copied. A name or body that is
// not valid UTF-8 (which JSON encoding replaces) goes through the JSON.
func fileFields(p, rel string, body []byte) map[string]any {
	if !utf8.Valid(body) || !utf8.ValidString(p) || !utf8.ValidString(rel) {
		var m map[string]any
		json.Unmarshal(fileSource(p, rel, body), &m)
		return m
	}
	return map[string]any{"title": filepath.Base(p), "url": "file://" + p, "path": rel, "body": aliasString(body)}
}
