package brief

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// TestOS_PPLDifferential runs PPL queries (the opensearch-sql plugin's
// /_plugins/_ppl, OPENSEARCH_DASH_SPEC §6) against Brief and requires the
// answers real OpenSearch 3.10.1 gave on the same documents.
//
// Two corpora: ppl-t (test_vectors/os_ppl/t*.json: every numeric width,
// float and half_float, date and date-only, ip, an object, missing
// values) and ppl-logs (OSD's sample web logs slice of
// test_vectors/os_aggs/), both single-shard so that unsorted rows come in
// insertion order on both servers.
//
// The cases are test_vectors/os_ppl/cases.json:
//   - q: the PPL text; fmt, params, body, path, method, raw: request shape;
//   - loose: compare only status, error.type and error.reason (ANTLR's
//     syntax-error details list grammar alternatives);
//   - explain: send to /_explain and compare the first logical line;
//   - unordered: datarows compare as a multiset.
//
// Bodies compare as JSON with number literals kept as text, so Java's
// number formatting (2.0, 1.0E10, float32 digits) is checked; CSV and raw
// bodies compare byte for byte. To re-record the goldens against a real
// OpenSearch (it creates and deletes ppl-t and ppl-logs there):
//
//	OS_PPL_RECORD=http://127.0.0.1:9278 go test -count=1 -run TestOS_PPLDifferential .
func TestOS_PPLDifferential(t *testing.T) {
	var cases []osPPLCase
	readJSON(t, "test_vectors/os_ppl/cases.json", &cases)
	if rec := os.Getenv("OS_PPL_RECORD"); rec != "" {
		osPPLRecord(t, rec, cases)
	}
	var golden map[string]osPPLGolden
	readJSON(t, "test_vectors/os_ppl/golden.json", &golden)

	e := newOS(t)
	for _, ix := range osPPLIndices {
		e.must(200, "PUT", "/"+ix.name, osPPLFile(t, ix.mapping))
		r := e.must(200, "POST", "/_bulk?refresh=true", osPPLBulk(t, ix.name, ix.docs))
		if r["errors"] == true {
			t.Fatalf("bulk %s: %s", ix.name, trunc(js(r), 2000))
		}
	}
	for _, c := range cases {
		t.Run(c.key(), func(t *testing.T) {
			want, ok := golden[c.key()]
			if !ok {
				t.Skip("no golden: record with OS_PPL_RECORD")
			}
			// the cluster's name (describe's TABLE_CAT)
			want.Body = strings.ReplaceAll(want.Body, `"docker-cluster"`, `"brief"`)
			method, path, ctype, body := c.request()
			req, _ := http.NewRequest(method, e.base+path, strings.NewReader(body))
			req.Header.Set("Content-Type", ctype)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			got := osPPLGolden{Status: resp.StatusCode, ContentType: resp.Header.Get("Content-Type"), Body: string(raw)}
			if diffs := osPPLCompare(c, got, want); len(diffs) > 0 {
				if len(diffs) > 15 {
					diffs = append(diffs[:15], fmt.Sprintf("... %d more", len(diffs)-15))
				}
				t.Fatalf("differs from OpenSearch:\n  %s\n got: %d %s\nwant: %d %s", strings.Join(diffs, "\n  "),
					got.Status, trunc(got.Body, 3000), want.Status, trunc(want.Body, 3000))
			}
		})
	}
}

type osPPLCase struct {
	Q         string         `json:"q"`
	Fmt       string         `json:"fmt"`
	Params    string         `json:"params"`
	Body      map[string]any `json:"body"`
	Raw       *string        `json:"raw"`
	Path      string         `json:"path"`
	Method    string         `json:"method"`
	Loose     bool           `json:"loose"`
	Explain   bool           `json:"explain"`
	Unordered bool           `json:"unordered"`
}

func (c osPPLCase) key() string {
	k := c.Q
	if c.Raw != nil {
		k = "raw " + *c.Raw
	}
	var pre []string
	for _, s := range []string{c.Method, c.Path, c.Fmt, c.Params} {
		if s != "" {
			pre = append(pre, s)
		}
	}
	if c.Body != nil {
		pre = append(pre, js(c.Body))
	}
	if c.Explain {
		pre = append(pre, "explain")
	}
	if len(pre) > 0 {
		k = "[" + strings.Join(pre, " ") + "] " + k
	}
	return k
}

func (c osPPLCase) request() (method, path, ctype, body string) {
	method = "POST"
	if c.Method != "" {
		method = c.Method
	}
	path = "/_plugins/_ppl"
	if c.Path != "" {
		path = c.Path
	}
	if c.Explain {
		path += "/_explain"
	}
	var ps []string
	if c.Fmt != "" {
		ps = append(ps, "format="+c.Fmt)
	}
	if c.Params != "" {
		ps = append(ps, c.Params)
	}
	if len(ps) > 0 {
		path += "?" + strings.Join(ps, "&")
	}
	if c.Raw != nil {
		return method, path, "application/json", *c.Raw
	}
	m := map[string]any{"query": c.Q}
	for k, v := range c.Body {
		m[k] = v
	}
	b, _ := json.Marshal(m)
	return method, path, "application/json", string(b)
}

type osPPLGolden struct {
	Status      int    `json:"status"`
	ContentType string `json:"content_type"`
	Body        string `json:"body"`
}

type osPPLIndex struct{ name, mapping, docs string }

var osPPLIndices = []osPPLIndex{
	{"ppl-t", "os_ppl/t_index.json", "os_ppl/t.ndjson"},
	{"ppl-logs", "os_aggs/logs_index.json", "os_aggs/logs.ndjson"},
	{"ppl-h", "os_ppl/h_index.json", "os_ppl/h.ndjson"},
}

func osPPLFile(t *testing.T, name string) string {
	b, err := os.ReadFile("test_vectors/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// osPPLBulk loads one document per line, with ids 1, 2, ...
func osPPLBulk(t *testing.T, ix, docs string) string {
	var b strings.Builder
	sc := bufio.NewScanner(strings.NewReader(osPPLFile(t, docs)))
	sc.Buffer(nil, 1<<20)
	for n := 1; sc.Scan(); n++ {
		fmt.Fprintf(&b, `{"index":{"_index":"%s","_id":"%d"}}`+"\n%s\n", ix, n, sc.Text())
	}
	return b.String()
}

// osPPLRecord loads the corpora into a real OpenSearch at base and writes
// its answers to test_vectors/os_ppl/golden.json.
func osPPLRecord(t *testing.T, base string, cases []osPPLCase) {
	call := func(method, path, ctype, body string) osPPLGolden {
		req, err := http.NewRequest(method, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if body != "" {
			req.Header.Set("Content-Type", ctype)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return osPPLGolden{Status: resp.StatusCode, ContentType: resp.Header.Get("Content-Type"), Body: string(raw)}
	}
	for _, ix := range osPPLIndices {
		call("DELETE", "/"+ix.name, "", "")
		if g := call("PUT", "/"+ix.name, "application/json", osPPLFile(t, ix.mapping)); g.Status != 200 {
			t.Fatalf("create %s: %d %s", ix.name, g.Status, g.Body)
		}
		if g := call("POST", "/_bulk?refresh=true", "application/x-ndjson", osPPLBulk(t, ix.name, ix.docs)); g.Status != 200 || strings.Contains(g.Body, `"errors":true`) {
			t.Fatalf("bulk %s: %d %s", ix.name, g.Status, trunc(g.Body, 2000))
		}
	}
	golden := map[string]osPPLGolden{}
	for _, c := range cases {
		golden[c.key()] = call(c.request())
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", " ")
	if err := enc.Encode(golden); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("test_vectors/os_ppl/golden.json", buf.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}
	for _, ix := range osPPLIndices {
		call("DELETE", "/"+ix.name, "", "")
	}
}

func osPPLDecode(s string) (any, bool) {
	d := json.NewDecoder(strings.NewReader(s))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, false
	}
	return v, true
}

func osPPLCompare(c osPPLCase, got, want osPPLGolden) []string {
	var out []string
	if got.Status != want.Status {
		out = append(out, fmt.Sprintf("status %d, want %d", got.Status, want.Status))
	}
	if !strings.EqualFold(got.ContentType, want.ContentType) {
		out = append(out, fmt.Sprintf("content-type %q, want %q", got.ContentType, want.ContentType))
	}
	wv, wjson := osPPLDecode(want.Body)
	if !wjson {
		if got.Body != want.Body {
			out = append(out, "body differs")
		}
		return out
	}
	gv, ok := osPPLDecode(got.Body)
	if !ok {
		return append(out, "body is not JSON")
	}
	switch {
	case c.Loose:
		for _, p := range []string{"status", "error.type", "error.reason"} {
			if g, w := js(get(gv, p)), js(get(wv, p)); g != w {
				out = append(out, fmt.Sprintf("%s: got %s, want %s", p, g, w))
			}
		}
		return out
	case c.Explain:
		first := func(v any) string {
			s, _ := get(v, "calcite.logical").(string)
			return strings.SplitN(s, "\n", 2)[0]
		}
		if g, w := first(gv), first(wv); g != w {
			out = append(out, fmt.Sprintf("calcite.logical: got %q, want %q", g, w))
		}
		if s, _ := get(gv, "calcite.physical").(string); s == "" {
			out = append(out, "calcite.physical missing")
		}
		return out
	}
	if c.Unordered {
		for _, v := range []any{gv, wv} {
			if rows, ok := get(v, "datarows").([]any); ok {
				sort.Slice(rows, func(i, j int) bool { return js(rows[i]) < js(rows[j]) })
			}
		}
	}
	return append(out, osPPLDiff("", gv, wv)...)
}

// osPPLDiff compares decoded JSON with json.Number leaves: the literal
// must match, except that two decimals may differ in their last digits
// (summation order).
func osPPLDiff(path string, got, want any) []string {
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			return []string{fmt.Sprintf("%s: got %s, want an object", path, trunc(js(got), 120))}
		}
		var out []string
		keys := make([]string, 0, len(w))
		for k := range w {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if _, ok := g[k]; !ok {
				out = append(out, fmt.Sprintf("%s.%s: missing (want %s)", path, k, trunc(js(w[k]), 120)))
				continue
			}
			out = append(out, osPPLDiff(path+"."+k, g[k], w[k])...)
		}
		for k := range g {
			if _, ok := w[k]; !ok {
				out = append(out, fmt.Sprintf("%s.%s: unexpected (%s)", path, k, trunc(js(g[k]), 120)))
			}
		}
		return out
	case []any:
		g, ok := got.([]any)
		if !ok {
			return []string{fmt.Sprintf("%s: got %s, want an array", path, trunc(js(got), 120))}
		}
		if len(g) != len(w) {
			return []string{fmt.Sprintf("%s: %d elements, want %d: got %s", path, len(g), len(w), trunc(js(g), 300))}
		}
		var out []string
		for i := range w {
			out = append(out, osPPLDiff(fmt.Sprintf("%s.%d", path, i), g[i], w[i])...)
		}
		return out
	case json.Number:
		g, ok := got.(json.Number)
		if ok && g == w {
			return nil
		}
		if ok && strings.ContainsAny(string(g), ".E") && strings.ContainsAny(string(w), ".E") && len(w) > 12 {
			gf, _ := strconv.ParseFloat(string(g), 64)
			wf, _ := strconv.ParseFloat(string(w), 64)
			if math.Abs(gf-wf) <= 1e-12*math.Max(math.Abs(gf), math.Abs(wf)) {
				return nil
			}
		}
		return []string{fmt.Sprintf("%s: got %s, want %s", path, js(got), w)}
	}
	if js(got) != js(want) {
		return []string{fmt.Sprintf("%s: got %s, want %s", path, trunc(js(got), 120), trunc(js(want), 120))}
	}
	return nil
}
