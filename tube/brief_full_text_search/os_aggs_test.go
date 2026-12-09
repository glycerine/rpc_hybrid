package brief

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"sort"
	"strings"
	"testing"
	"time"
)

// TestOS_AggsDifferential runs the aggregations OpenSearch-Dashboards
// generates for the flights and logs sample data (OPENSEARCH_DASH_SPEC
// §4.4, §4.5, §4.3, §4.9) against Brief, and requires the aggregations real
// OpenSearch 3.10.1 gave on the same documents.
//
// The corpus is a slice of OSD's sample data (every 26th flight, every
// 28th log line) under test_vectors/os_aggs/, with OSD's own field mappings.
// The search bodies in cases.json follow the data plugin's agg types
// (src/plugins/data/common/search/aggs/*: toDsl and the param writers):
// "osd" cases are wrapped the way SearchSource wraps a visualization's aggs
// (size 0, stored_fields, docvalue_fields, a time-range bool filter) and are
// sent with the search strategy's query parameters.
//
// A third index, aggs-card, is generated (osAggsCardCorpus): 6000 documents
// over four shards with thousands of distinct values per field type, for
// cardinality above its precision_threshold (HyperLogLog++,
// os_aggs_hll.go).
//
// Goldens: test_vectors/os_aggs/golden.json. To re-record them against a real
// OpenSearch (it creates and deletes aggs-flights, aggs-logs and aggs-card
// there, or <OS_AGGS_RECORD_PREFIX>flights and so on):
//
//	OS_AGGS_RECORD=http://127.0.0.1:9278 go test -count=1 -run TestOS_AggsDifferential .
//
// Floats compare within a relative 1e-5 (OpenSearch reads float fields as
// float32), or within the case's "approx" where OpenSearch is approximate
// (t-digest percentiles).
func TestOS_AggsDifferential(t *testing.T) {
	cases := osAggsCases(t)
	if rec := os.Getenv("OS_AGGS_RECORD"); rec != "" {
		osAggsRecord(t, rec, cases)
	}
	var golden map[string]osAggsGolden
	readJSON(t, "test_vectors/os_aggs/golden.json", &golden)

	e := newOS(t)
	for _, ix := range osAggsIndices {
		e.must(200, "PUT", "/aggs-"+ix, osAggsFile(t, ix+"_index.json"))
		r := e.must(200, "POST", "/_bulk?refresh=true", osAggsBulk(t, ix))
		if r["errors"] == true {
			t.Fatalf("bulk %s: %s", ix, trunc(js(r), 2000))
		}
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			want, ok := golden[c.Name]
			if !ok {
				t.Skip("no golden: record with OS_AGGS_RECORD")
			}
			path, body := c.request()
			r := e.do("POST", path, body)
			if r.status != want.Status {
				t.Fatalf("status %d, want %d: %s\nwant: %s", r.status, want.Status, trunc(string(r.raw), 3000), trunc(js(want.Error), 3000))
			}
			if want.Status != 200 {
				if g, w := get(r.body, "error.type"), get(want.Error, "type"); g != w {
					t.Fatalf("error type %v, want %v: %s", g, w, trunc(string(r.raw), 2000))
				}
				return
			}
			if g := get(r.body, "hits.total.value"); fmt.Sprint(g) != fmt.Sprint(want.Total) {
				t.Errorf("hits.total.value %v, want %v", g, want.Total)
			}
			tol := 1e-5
			if c.Approx > 0 {
				tol = c.Approx
			}
			got := r.body["aggregations"]
			if diffs := osAggsDiff("aggregations", got, want.Aggregations, tol); len(diffs) > 0 {
				if len(diffs) > 15 {
					diffs = append(diffs[:15], fmt.Sprintf("... %d more", len(diffs)-15))
				}
				t.Fatalf("differs from OpenSearch:\n  %s\n got: %s\nwant: %s", strings.Join(diffs, "\n  "), trunc(js(got), 3000), trunc(js(want.Aggregations), 3000))
			}
		})
	}
}

type osAggsCase struct {
	Name   string         `json:"name"`
	Index  string         `json:"index"`
	OSD    bool           `json:"osd"`   // wrap like SearchSource does
	Plain  bool           `json:"plain"` // send Body as is
	Aggs   map[string]any `json:"aggs"`
	Query  map[string]any `json:"query"` // an extra filter for osd cases
	Range  []string       `json:"range"` // the time filter for osd cases
	Body   map[string]any `json:"body"`
	Approx float64        `json:"approx"`
}

type osAggsGolden struct {
	Status       int `json:"status"`
	Total        any `json:"total,omitempty"`
	Aggregations any `json:"aggregations,omitempty"`
	Error        any `json:"error,omitempty"`
}

// request is the path and body OSD's search strategy would send.
func (c osAggsCase) request() (string, string) {
	if c.Plain {
		b, _ := json.Marshal(c.Body)
		return "/" + c.Index + "/_search", string(b)
	}
	rng := c.Range
	if len(rng) != 2 {
		rng = []string{"2017-12-01T00:00:00.000Z", "2018-12-31T23:59:59.999Z"}
	}
	filter := []any{map[string]any{"match_all": map[string]any{}}}
	if c.Query != nil {
		filter = append(filter, c.Query)
	}
	filter = append(filter, map[string]any{"range": map[string]any{"timestamp": map[string]any{
		"gte": rng[0], "lte": rng[1], "format": "strict_date_optional_time"}}})
	body := map[string]any{
		"aggs":            c.Aggs,
		"size":            0,
		"stored_fields":   []any{"*"},
		"script_fields":   map[string]any{},
		"docvalue_fields": []any{map[string]any{"field": "timestamp", "format": "date_time"}},
		"_source":         map[string]any{"excludes": []any{}},
		"query": map[string]any{"bool": map[string]any{
			"must": []any{}, "filter": filter, "should": []any{}, "must_not": []any{}}},
	}
	b, _ := json.Marshal(body)
	return "/" + c.Index + "/_search?ignore_unavailable=true&track_total_hits=true&timeout=30000ms&preference=1765000000000", string(b)
}

func osAggsCases(t *testing.T) []osAggsCase {
	var cases []osAggsCase
	readJSON(t, "test_vectors/os_aggs/cases.json", &cases)
	return cases
}

func osAggsFile(t *testing.T, name string) string {
	b, err := os.ReadFile("test_vectors/os_aggs/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// osAggsIndices are the corpora, loaded into aggs-<name>.
var osAggsIndices = []string{"flights", "logs", "card"}

// osAggsBulk is the _bulk body loading test_vectors/os_aggs/<ix>.ndjson (or
// the generated card corpus) into aggs-<ix> with ids <ix>-<line>.
func osAggsBulk(t *testing.T, ix string) string {
	var b strings.Builder
	var src string
	if ix == "card" {
		src = osAggsCardCorpus()
	} else {
		src = osAggsFile(t, ix+".ndjson")
	}
	sc := bufio.NewScanner(strings.NewReader(src))
	sc.Buffer(nil, 1<<20)
	for n := 0; sc.Scan(); n++ {
		fmt.Fprintf(&b, `{"index":{"_index":"aggs-%s","_id":"%s-%d"}}`+"\n%s\n", ix, ix, n, sc.Text())
	}
	return b.String()
}

// osAggsCardCorpus is the aggs-card documents, one per line: a fixed PCG
// stream, so every run (and the recording) sees the same ones. Each field
// type cardinality hashes its own way has more distinct values than the
// small precision_thresholds of the card_* cases, and kw, n, d, ts and ip
// more than the default threshold (3000).
func osAggsCardCorpus() string {
	r := rand.New(rand.NewPCG(20261207, 3101))
	t0 := int64(1704067200000) // 2024-01-01
	var b strings.Builder
	for i := 0; i < 6000; i++ {
		d := map[string]any{
			"kw":  fmt.Sprintf("k%05d", r.IntN(9000)),
			"grp": fmt.Sprintf("g%d", r.IntN(5)),
			"n":   r.Int64N(1<<52) - 1<<51,
			"i":   r.IntN(5000),
			"d":   math.Round(r.Float64()*1e6) / 1e3,
			"f":   math.Round(r.Float64()*1e4) / 1e2,
			"hf":  math.Round(r.Float64()*1e4) / 1e3,
			"sf":  math.Round(r.Float64()*5e6) / 1e4,
			"ul":  r.Int64N(1000000),
			"b":   r.IntN(2) == 1,
		}
		kws := []any{}
		for j := r.IntN(3); j >= 0; j-- {
			kws = append(kws, fmt.Sprintf("m%d", r.IntN(2000)))
		}
		d["kws"] = kws
		if r.IntN(10) < 3 {
			d["sparse"] = fmt.Sprintf("s%d", r.IntN(400))
		}
		ms := t0 + r.Int64N(1e10)
		d["ts"] = time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z")
		d["tn"] = time.UnixMilli(t0 + r.Int64N(1e10)).UTC().Format("2006-01-02T15:04:05.000Z")
		if r.IntN(10) == 0 {
			d["ip"] = fmt.Sprintf("2001:db8::%x", r.IntN(1<<16))
		} else {
			d["ip"] = fmt.Sprintf("10.%d.%d.%d", r.IntN(4), r.IntN(256), r.IntN(256))
		}
		line, _ := json.Marshal(d)
		b.Write(line)
		b.WriteByte('\n')
	}
	return b.String()
}

// osAggsRecord loads the corpus into a real OpenSearch at base and writes
// its answers to test_vectors/os_aggs/golden.json.
func osAggsRecord(t *testing.T, base string, cases []osAggsCase) {
	// the indices' names there, mapped back in the answers
	prefix := os.Getenv("OS_AGGS_RECORD_PREFIX")
	if prefix == "" {
		prefix = "aggs-"
	}
	call := func(method, path, ctype, body string) (int, map[string]any) {
		path = strings.ReplaceAll(path, "aggs-", prefix)
		body = strings.ReplaceAll(body, `"_index":"aggs-`, `"_index":"`+prefix)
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
		raw = bytes.ReplaceAll(raw, []byte(prefix), []byte("aggs-"))
		var m map[string]any
		json.Unmarshal(raw, &m)
		return resp.StatusCode, m
	}
	for _, ix := range osAggsIndices {
		call("DELETE", "/aggs-"+ix, "", "")
		if st, m := call("PUT", "/aggs-"+ix, "application/json", osAggsFile(t, ix+"_index.json")); st != 200 {
			t.Fatalf("create aggs-%s: %d %v", ix, st, m)
		}
		if st, m := call("POST", "/_bulk?refresh=true", "application/x-ndjson", osAggsBulk(t, ix)); st != 200 || m["errors"] == true {
			t.Fatalf("bulk aggs-%s: %d %s", ix, st, trunc(js(m), 2000))
		}
	}
	golden := map[string]osAggsGolden{}
	for _, c := range cases {
		path, body := c.request()
		st, m := call("POST", path, "application/json", body)
		g := osAggsGolden{Status: st}
		if st == 200 {
			g.Total = get(m, "hits.total.value")
			g.Aggregations = m["aggregations"]
		} else {
			g.Error = m["error"]
		}
		golden[c.Name] = g
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", " ")
	if err := enc.Encode(golden); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("test_vectors/os_aggs/golden.json", buf.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}
	for _, ix := range osAggsIndices {
		call("DELETE", "/aggs-"+ix, "", "")
	}
}

// osAggsDiff lists the differences between got and want, floats within a
// relative tol.
func osAggsDiff(path string, got, want any, tol float64) []string {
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
			out = append(out, osAggsDiff(path+"."+k, g[k], w[k], tol)...)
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
			return []string{fmt.Sprintf("%s: %d elements, want %d", path, len(g), len(w))}
		}
		var out []string
		for i := range w {
			out = append(out, osAggsDiff(fmt.Sprintf("%s.%d", path, i), g[i], w[i], tol)...)
		}
		return out
	case float64:
		g, ok := got.(float64)
		if !ok || math.Abs(g-w) > tol*math.Max(math.Abs(g), math.Abs(w)) && math.Abs(g-w) > 1e-9 {
			return []string{fmt.Sprintf("%s: got %s, want %v", path, js(got), w)}
		}
		return nil
	}
	if js(got) != js(want) {
		return []string{fmt.Sprintf("%s: got %s, want %s", path, trunc(js(got), 120), trunc(js(want), 120))}
	}
	return nil
}

// TestOS_AggsLuceneRegexp pins the translation of terms include/exclude
// patterns (value suggestions escape the user's prefix the Lucene way).
func TestOS_AggsLuceneRegexp(t *testing.T) {
	for _, c := range []struct {
		re, s string
		want  bool
	}{
		{`Fr.*`, "Frankfurt am Main", true},
		{`OpenSearch\ Dash.*`, "OpenSearch Dashboards Airlines", true},
		{`OpenSearch\ Dash.*`, "OpenSearch-Air", false},
		{`win\ .*`, "win 8", true},
		{`https://www\.opensearch\.org/.*`, "https://www.opensearch.org/x", true},
		{`https://www\.opensearch\.org/.*`, "https://wwwXopensearch.org/x", false},
		{`a\#b\@c\&d\~e\<f\>`, "a#b@c&d~e<f>", true},
		{`"a.b"c`, "a.bc", true},
		{`"a.b"c`, "axbc", false},
		{`@`, "anything\nat all", true},
		{`#`, "", false},
		{`[a-c\]]+`, "ab]c", true},
		{`(gz|css)`, "css", true},
	} {
		got := termFilter(c.re)
		if got == nil {
			t.Fatalf("%q: no matcher", c.re)
		}
		if got(c.s) != c.want {
			t.Errorf("%q on %q: %v, want %v (go: %s)", c.re, c.s, !c.want, c.want, luceneRegexp(c.re))
		}
	}
}

// TestOS_AggsScript covers the expression subset bucket_script,
// bucket_selector and OSD's one-line scripted fields use.
func TestOS_AggsScript(t *testing.T) {
	params := map[string]any{"x": 7.0, "n": 2.0, "k": json.Number("3"), "s": "ab"}
	for _, c := range []struct {
		src  string
		want any
	}{
		{"params.x / params.n", 3.5},
		{"params.k / 2", int64(1)},
		{"params.k / 2.0", 1.5},
		{"return params.x > 5 && params.n < 3;", true},
		{"params.n > 0 ? params.x * params.n : 0", 14.0},
		{"Math.max(params.x, 10)", 10.0},
		{"(long) (params.x / params.n)", int64(3)},
		{"-params.x % 4", -3.0},
		{"params['s'] + params.k", "ab3"},
		{"!(params.x == 7)", false},
	} {
		e, _, err := compileAggScript(c.src)
		if err != nil {
			t.Fatalf("%s: %v", c.src, err)
		}
		got, err := e(&aggScriptEnv{params: params})
		if err != nil || fmt.Sprint(got) != fmt.Sprint(c.want) || fmt.Sprintf("%T", got) != fmt.Sprintf("%T", c.want) {
			t.Errorf("%s = %v (%T) %v, want %v (%T)", c.src, got, got, err, c.want, c.want)
		}
	}
	for _, bad := range []string{"params.x +", "foo(1)", "params.x = 1", "1 ++ 2"} {
		if _, _, err := compileAggScript(bad); err == nil {
			t.Errorf("%q compiled", bad)
		}
	}
}

// TestOS_AggsScriptExpression: in lang expression (Lucene's), a script
// names its variables bare, as OSD's TSVB math sends them, e.g. a
// bucket_script with buckets_path {"count": "_count"} and source
// "count * 1"; and its functions are bare too (abs, sqrt, max, ln, ...).
func TestOS_AggsScriptExpression(t *testing.T) {
	params := map[string]any{"count": 6.0, "n": 4.0}
	for _, c := range []struct {
		src  string
		want any
	}{
		{"count * 1", 6.0},
		{"count / n", 1.5},
		{"max(count, 10) + abs(-n)", 14.0},
		{"sqrt(n) + ln(1)", 2.0},
		{"n > 3 ? count : 0", 6.0},
	} {
		e, _, err := compileAggScript(map[string]any{"source": c.src, "lang": "expression"})
		if err != nil {
			t.Fatalf("%s: %v", c.src, err)
		}
		got, err := e(&aggScriptEnv{params: params})
		if err != nil || fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("%s = %v %v, want %v", c.src, got, err, c.want)
		}
	}
	// bare names stay unknown in painless
	if _, _, err := compileAggScript(map[string]any{"source": "count * 1"}); err == nil {
		t.Error("painless compiled a bare variable")
	}
}
