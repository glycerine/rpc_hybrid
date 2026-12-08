package brief

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// decodeForIndex decodes a stored source for the indexer in one pass,
// its strings aliasing the source's bytes where they have no escapes. It
// must give exactly what the decoders it replaces give: json.Unmarshal
// for a native index (numbers float64), decodeSource for an ES index
// (numbers json.Number), and fail where they fail.

func checkDecodeForIndex(t testing.TB, name string, raw []byte) {
	t.Helper()
	var want map[string]any
	werr := json.Unmarshal(raw, &want)
	got, gerr := decodeForIndex(raw, true)
	if (werr != nil) != (gerr != nil) || werr == nil && !reflect.DeepEqual(got, want) {
		t.Fatalf("%s native: %s\ngot %#v (%v)\nwant %#v (%v)", name, raw, got, gerr, want, werr)
	}
	wantES, werr := decodeSource(raw)
	got, gerr = decodeForIndex(raw, false)
	if (werr != nil) != (gerr != nil) || werr == nil && !reflect.DeepEqual(got, wantES) {
		t.Fatalf("%s es: %s\ngot %#v (%v)\nwant %#v (%v)", name, raw, got, gerr, wantES, werr)
	}
}

var decodeForIndexCases = []string{
	`{}`,
	`{"a":"plain","b":"esc\"aped\n\ttexté ","c":1,"d":-2.5e3,"e":true,"f":false,"g":null}`,
	`{"big":12345678901234567890,"tiny":1e-400,"neg0":-0,"exp":1E+2}`,
	`{"over":1e400}`,
	`{"o":{"p":{"q":[1,"x",[2,[3]],{"r":null}]}},"empty":[],"eo":{}}`,
	`{"dup":1,"dup":"last"}`,
	"{\"bad\":\"\xff\xfe\"}",
	"{\"k\xff\":1}",
	`{"a":1} {"b":2}`,
	`{"a":1}   `,
	`[1,2]`,
	`"str"`,
	`null`,
	`{"a":}`,
	`{"Aé":"key escapes","sur":"😀","lone":"\ud800"}`,
	`{"html":"<a href=\"x\">&amp;</a>","slash":"a\/b"}`,
	`{"body":"` + strings.Repeat("line of text\\n", 1000) + `"}`,
}

func TestDecodeForIndexEqualsStandard(t *testing.T) {
	for i, c := range decodeForIndexCases {
		checkDecodeForIndex(t, fmt.Sprintf("case %d", i), []byte(c))
	}
	docs, _ := goldenDynamicInputs(t)
	for i, d := range docs {
		checkDecodeForIndex(t, fmt.Sprintf("golden %d", i), []byte(d))
	}
}

func FuzzDecodeForIndex(f *testing.F) {
	for _, c := range decodeForIndexCases {
		f.Add(c)
	}
	f.Fuzz(func(t *testing.T, s string) {
		checkDecodeForIndex(t, "fuzz", []byte(s))
	})
}

// A file kept by path is indexed from its bytes, without making its JSON
// source and decoding it: the document is what that decode gives, for a
// native index and an ES index alike.
func TestFileFieldsEqualDecodedFileSource(t *testing.T) {
	dir := t.TempDir()
	for i, body := range []string{
		"plain text\nwith lines\tand tabs",
		"html <b>&amp;</b> \"quotes\" and \\ backslashes   \U0001F600",
		"",
		strings.Repeat("words ", 10000),
		"invalid \xff utf-8",
	} {
		p := filepath.Join(dir, fmt.Sprintf("f%d.txt", i))
		os.WriteFile(p, []byte(body), 0o644)
		src := fileSource(p, "rel/"+filepath.Base(p), []byte(body))
		var native map[string]any
		json.Unmarshal(src, &native)
		es, _ := decodeSource(src)
		if got := fileFields(p, "rel/"+filepath.Base(p), []byte(body)); !reflect.DeepEqual(got, native) || !reflect.DeepEqual(got, es) {
			t.Fatalf("file %d: fileFields %#v\nnative decode %#v", i, got, native)
		}
	}
}
