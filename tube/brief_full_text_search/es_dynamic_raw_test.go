package brief

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// applyDynamicRaw is applyDynamic over a document's JSON bytes, without
// decoding it into a map: the same errors, the same mapping changes, the
// same "changed", and it never changes the mappings it is given. These
// tests hold it to applyDynamic, the reference, on every document and
// mapping recorded from OpenSearch in test_vectors, on documents made to
// reach each rule, and under fuzzing.

// dynCase is one document checked against one mapping.
type dynCase struct {
	name    string
	mapping string // JSON
	doc     string // JSON
}

// checkDynamicRaw runs both on c and fails t if they differ.
func checkDynamicRaw(t testing.TB, c dynCase) {
	t.Helper()
	if err := diffDynamicRaw(c); err != nil {
		t.Fatal(err)
	}
}

// diffDynamicRaw runs both on c and says how they differ, if they do.
func diffDynamicRaw(c dynCase) error {
	var m1, m2 map[string]any
	if err := decodeJSONNumber([]byte(c.mapping), &m1); err != nil {
		return fmt.Errorf("%s: mapping: %v", c.name, err)
	}
	decodeJSONNumber([]byte(c.mapping), &m2)
	var src map[string]any
	if err := decodeJSONNumber([]byte(c.doc), &src); err != nil || src == nil {
		return nil // not a document applyDynamic is given
	}
	want, wantCh, wantErr := applyDynamic(m1, src)
	before, _ := json.Marshal(m2)
	got, gotCh, gotErr := applyDynamicRaw(m2, []byte(c.doc))
	after, _ := json.Marshal(m2)
	if !bytes.Equal(before, after) {
		return fmt.Errorf("%s: applyDynamicRaw changed the mappings it was given:\n%s\nto\n%s", c.name, before, after)
	}
	es := func(err error) string {
		if err == nil {
			return "<nil>"
		}
		e := toESError(err)
		return fmt.Sprintf("%d %s %s", e.Status, e.Type, e.Reason)
	}
	if es(wantErr) != es(gotErr) {
		return fmt.Errorf("%s: doc %s\nmapping %s\nerror %s, want %s", c.name, c.doc, c.mapping, es(gotErr), es(wantErr))
	}
	if wantErr != nil {
		return nil
	}
	if gotCh != wantCh {
		return fmt.Errorf("%s: doc %s\nmapping %s\nchanged %v, want %v", c.name, c.doc, c.mapping, gotCh, wantCh)
	}
	wb, _ := json.Marshal(want)
	gb, _ := json.Marshal(got)
	if !bytes.Equal(wb, gb) {
		return fmt.Errorf("%s: doc %s\nmapping %s\nmappings\n%s\nwant\n%s", c.name, c.doc, c.mapping, gb, wb)
	}
	return nil
}

// goldenDynamicInputs harvests every _source document and every mappings
// object recorded in test_vectors.
func goldenDynamicInputs(t testing.TB) (docs, mappings []string) {
	seenD, seenM := map[string]bool{}, map[string]bool{}
	var walk func(x any)
	walk = func(x any) {
		switch v := x.(type) {
		case map[string]any:
			for k, e := range v {
				if m, ok := e.(map[string]any); ok {
					b, _ := json.Marshal(m)
					switch k {
					case "_source":
						if !seenD[string(b)] {
							seenD[string(b)] = true
							docs = append(docs, string(b))
						}
					case "mappings":
						if !seenM[string(b)] {
							seenM[string(b)] = true
							mappings = append(mappings, string(b))
						}
					}
				}
				walk(e)
			}
		case []any:
			for _, e := range v {
				walk(e)
			}
		}
	}
	filepath.Walk("test_vectors", func(p string, fi os.FileInfo, err error) error {
		if err != nil || fi.IsDir() {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return nil
		}
		switch {
		case strings.HasSuffix(p, ".ndjson"):
			sc := bufio.NewScanner(bytes.NewReader(b))
			sc.Buffer(nil, 1<<26)
			for sc.Scan() {
				var m map[string]any
				if decodeJSONNumber(sc.Bytes(), &m) != nil || m == nil {
					continue
				}
				if len(m) == 1 && (m["index"] != nil || m["create"] != nil || m["update"] != nil || m["delete"] != nil) {
					continue
				}
				if !seenD[sc.Text()] {
					seenD[sc.Text()] = true
					docs = append(docs, sc.Text())
				}
			}
		case strings.HasSuffix(p, ".json"):
			var x any
			if decodeJSONNumber(b, &x) == nil {
				walk(x)
			}
		}
		return nil
	})
	sort.Strings(docs)
	sort.Strings(mappings)
	if len(docs) < 1000 || len(mappings) < 50 {
		t.Fatalf("harvested %d documents and %d mappings from test_vectors; expected more", len(docs), len(mappings))
	}
	return docs, mappings
}

// withDynamic sets the root's dynamic setting of a mapping.
func withDynamic(mapping, dyn string) string {
	var m map[string]any
	decodeJSONNumber([]byte(mapping), &m)
	if m == nil {
		m = map[string]any{}
	}
	m["dynamic"] = dyn
	b, _ := json.Marshal(m)
	return string(b)
}

func TestApplyDynamicRawEqualsApplyDynamic_Golden(t *testing.T) {
	docs, mappings := goldenDynamicInputs(t)
	fb0 := dynRawFallbacks.Load()
	var cases []dynCase
	for i, d := range docs {
		ms := []string{`{}`, `{"dynamic":"strict"}`, `{"dynamic":"false"}`}
		for j := 0; j < 4; j++ {
			mp := mappings[(i*7+j*13)%len(mappings)]
			ms = append(ms, mp, withDynamic(mp, "strict"), withDynamic(mp, "false"))
		}
		for k, mp := range ms {
			cases = append(cases, dynCase{name: fmt.Sprintf("doc %d mapping %d", i, k), mapping: mp, doc: d})
		}
	}
	// the reference copies each mapping per document: check in parallel
	errs := make(chan error, 1)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= len(cases) {
					return
				}
				if err := diffDynamicRaw(cases[i]); err != nil {
					select {
					case errs <- err:
					default:
					}
					next.Store(int64(len(cases)))
					return
				}
			}
		}()
	}
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	n := len(cases)
	// documents in sequence against a growing mapping, as _bulk applies them
	cur := `{}`
	for i, d := range docs {
		checkDynamicRaw(t, dynCase{name: fmt.Sprintf("sequence doc %d", i), mapping: cur, doc: d})
		var m map[string]any
		decodeJSONNumber([]byte(cur), &m)
		var src map[string]any
		decodeJSONNumber([]byte(d), &src)
		if nm, _, err := applyDynamic(m, src); err == nil {
			b, _ := json.Marshal(nm)
			cur = string(b)
		}
		n++
	}
	if fb := dynRawFallbacks.Load() - fb0; fb != 0 {
		t.Fatalf("%d of %d well-formed recorded documents fell back to decoding a map", fb, n)
	}
	t.Logf("%d documents, %d mappings: %d checks agree", len(docs), len(mappings), n)
}

// dynRawCases reach each rule of applyDynamic, and the inputs the byte
// scan must treat as a map decode does.
var dynRawCases = []dynCase{
	{"new text and keyword", `{}`, `{"title":"hello","n":1,"f":1.5,"b":true,"z":null}`},
	{"date detection", `{}`, `{"t":"2026-12-08T10:00:00Z","d":"2026/12/08","nd":"2026-1x-08","s":"10 chars!!"}`},
	{"key order and spacing", `{}`, "{ \"z\" : 1 ,\n \"a\" : { \"y\" : \"x\", \"b\" : [ 1 , 2 ] } }"},
	{"escapes in keys and values", `{}`, `{"aé\"b":"x\ny ","_id":1}`},
	{"metadata field at root", `{}`, `{"_id":"x"}`},
	{"metadata field _source", `{}`, `{"a":1,"_source":{}}`},
	{"metadata name nested is fine", `{}`, `{"o":{"_id":"x"}}`},
	{"underscore field", `{}`, `{"_other":1}`},
	{"dotted names", `{}`, `{"a.b.c":1,"a.d":"x"}`},
	{"dotted into mapped object", `{"properties":{"a":{"properties":{"b":{"type":"long"}}}}}`, `{"a.b":"x"}`},
	{"dotted into mapped long ok", `{"properties":{"a":{"properties":{"b":{"type":"long"}}}}}`, `{"a.b":"12"}`},
	{"strict root", `{"dynamic":"strict"}`, `{"a":1}`},
	{"strict nested", `{"properties":{"o":{"properties":{},"dynamic":"strict"}}}`, `{"o":{"x":1}}`},
	{"strict root, true below", `{"dynamic":"strict","properties":{"o":{"properties":{},"dynamic":true}}}`, `{"o":{"x":1}}`},
	{"false root", `{"dynamic":false}`, `{"a":1,"b":{"c":2}}`},
	{"false string", `{"dynamic":"false"}`, `{"a":1}`},
	{"enabled false", `{"properties":{"o":{"type":"object","enabled":false}}}`, `{"o":{"x":[1,{"y":2}]},"o2":1}`},
	{"object gets scalar", `{"properties":{"o":{"properties":{"x":{"type":"long"}}}}}`, `{"o":5}`},
	{"object gets array of scalars", `{"properties":{"o":{"type":"object"}}}`, `{"o":[1]}`},
	{"object gets null", `{"properties":{"o":{"type":"object"}}}`, `{"o":null}`},
	{"object gets array of objects", `{"properties":{"o":{"type":"object","properties":{}}}}`, `{"o":[{"a":1},{"b":"x"},null]}`},
	{"untyped no properties gets scalar", `{"properties":{"o":{}}}`, `{"o":5}`},
	{"nested", `{"properties":{"n":{"type":"nested"}}}`, `{"n":[{"a":1},{"a":"x"}]}`},
	{"long gets numbers", `{"properties":{"l":{"type":"long"}}}`, `{"l":[1,2.5,-3e2]}`},
	{"long gets numeric string", `{"properties":{"l":{"type":"long"}}}`, `{"l":" 12 "}`},
	{"long gets empty string", `{"properties":{"l":{"type":"long"}}}`, `{"l":""}`},
	{"long gets word", `{"properties":{"l":{"type":"long"}}}`, `{"l":"twelve"}`},
	{"long gets bool", `{"properties":{"l":{"type":"long"}}}`, `{"l":true}`},
	{"long gets object", `{"properties":{"l":{"type":"long"}}}`, `{"l":{"a":1}}`},
	{"long gets nested array", `{"properties":{"l":{"type":"long"}}}`, `{"l":[[1,2]]}`},
	{"long ignore_malformed", `{"properties":{"l":{"type":"long","ignore_malformed":true}}}`, `{"l":"twelve"}`},
	{"boolean", `{"properties":{"b":{"type":"boolean"}}}`, `{"b":"true"}`},
	{"boolean bad string", `{"properties":{"b":{"type":"boolean"}}}`, `{"b":"yes"}`},
	{"boolean number", `{"properties":{"b":{"type":"boolean"}}}`, `{"b":1}`},
	{"boolean nested array", `{"properties":{"b":{"type":"boolean"}}}`, `{"b":[[true]]}`},
	{"date ok", `{"properties":{"d":{"type":"date"}}}`, `{"d":"2026-12-08"}`},
	{"date millis", `{"properties":{"d":{"type":"date"}}}`, `{"d":1765000000000}`},
	{"date bad", `{"properties":{"d":{"type":"date"}}}`, `{"d":"yesterday"}`},
	{"date format", `{"properties":{"d":{"type":"date","format":"yyyy/MM/dd"}}}`, `{"d":"2026/12/08"}`},
	{"date nested array", `{"properties":{"d":{"type":"date"}}}`, `{"d":[["2026-12-08"]]}`},
	{"date_nanos", `{"properties":{"d":{"type":"date_nanos"}}}`, `{"d":"2026-12-08T00:00:00.123456789Z"}`},
	{"keyword gets anything", `{"properties":{"k":{"type":"keyword"}}}`, `{"k":["a",1,true,null]}`},
	{"keyword gets object", `{"properties":{"k":{"type":"keyword"}}}`, `{"k":{"a":1}}`},
	{"text gets big string", `{"properties":{"t":{"type":"text"}}}`, `{"t":"` + strings.Repeat("word ", 1000) + `"}`},
	{"geo_point object", `{"properties":{"g":{"type":"geo_point"}}}`, `{"g":{"lat":1,"lon":2}}`},
	{"flattened object", `{"properties":{"f":{"type":"flattened"}}}`, `{"f":{"a":{"b":1}}}`},
	{"empty array new field", `{}`, `{"e":[],"n":[null,null],"m":[null,"2026-12-08"],"x":[[],[1]]}`},
	{"array of objects new field", `{}`, `{"a":[{"x":1},{"y":"s"}]}`},
	{"new field then typed in same doc", `{}`, `{"a":{"b":"2026-12-08","c":{"d":[1,"x"]}}}`},
	{"first error in key order", `{"properties":{"a":{"type":"long"},"b":{"type":"boolean"}}}`, `{"b":"no","a":"no"}`},
	{"duplicate keys, last wins", `{"properties":{"a":{"type":"long"}}}`, `{"a":"x","a":1}`},
	{"duplicate keys, last bad", `{"properties":{"a":{"type":"long"}}}`, `{"a":1,"a":"x"}`},
	{"invalid utf-8", `{}`, "{\"a\xff\":\"b\xfe\"}"},
	{"trailing bytes", `{}`, `{"a":1} {"b":2}`},
	{"empty object", `{}`, `{}`},
	{"deep", `{}`, `{"a":{"b":{"c":{"d":{"e":{"f":[{"g":1}]}}}}}}`},
	{"properties absent below", `{"properties":{"o":{"type":"object"}}}`, `{"o":{"x":1}}`},
	{"unknown type", `{"properties":{"w":{"type":"wildcard"}}}`, `{"w":{"a":1}}`},
	{"numbers keep their text", `{}`, `{"big":12345678901234567890,"neg":-0,"exp":1E400}`},
}

func TestApplyDynamicRawEqualsApplyDynamic_Rules(t *testing.T) {
	for _, c := range dynRawCases {
		checkDynamicRaw(t, c)
	}
}

func FuzzApplyDynamicRaw(f *testing.F) {
	for _, c := range dynRawCases {
		f.Add(c.mapping, c.doc)
	}
	f.Fuzz(func(t *testing.T, mapping, doc string) {
		var m map[string]any
		if decodeJSONNumber([]byte(mapping), &m) != nil || m == nil {
			return
		}
		checkDynamicRaw(t, dynCase{name: "fuzz", mapping: mapping, doc: doc})
	})
}
