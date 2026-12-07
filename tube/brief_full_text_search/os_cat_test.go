package brief

import (
	"bufio"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
)

// OPENSEARCH_DASH_SPEC §2.3, §2.5, §3.4, §1.1: the _cat calls of the OSD
// boot, pinned to OpenSearch 3.10.1.

type osCapRow struct {
	Method   string          `json:"method"`
	Path     string          `json:"path"`
	Query    string          `json:"query"`
	ReqBody  json.RawMessage `json:"reqBody"`
	Status   int             `json:"status"`
	RespBody json.RawMessage `json:"respBody"`
}

func loadOSCapture(t *testing.T, name string) []osCapRow {
	t.Helper()
	f, err := os.Open("test_vectors/capture/os3.10.1/" + name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var rows []osCapRow
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 64<<20)
	for sc.Scan() {
		var r osCapRow
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, r)
	}
	return rows
}

func osCapFind(t *testing.T, rows []osCapRow, method, path string) osCapRow {
	t.Helper()
	for _, r := range rows {
		if r.Method == method && r.Path == path {
			return r
		}
	}
	t.Fatalf("no %s %s in the capture", method, path)
	return osCapRow{}
}

func (r osCapRow) url() string {
	if r.Query != "" {
		return r.Path + "?" + r.Query
	}
	return r.Path
}

// osCatJSON does the request and decodes a JSON array response.
func osCatJSON(t *testing.T, e *esClient, path string) []any {
	t.Helper()
	r := e.do("GET", path, "")
	if r.status != 200 {
		t.Fatalf("GET %s: %d %s", path, r.status, r.raw)
	}
	if ct := r.hdr.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("GET %s: Content-Type %q", path, ct)
	}
	var v []any
	if err := json.Unmarshal(r.raw, &v); err != nil || v == nil {
		t.Fatalf("GET %s: not a JSON array: %s", path, r.raw)
	}
	return v
}

func osCatText(t *testing.T, e *esClient, path string) string {
	t.Helper()
	r := e.do("GET", path, "")
	if r.status != 200 {
		t.Fatalf("GET %s: %d %s", path, r.status, r.raw)
	}
	if ct := r.hdr.Get("Content-Type"); ct != "text/plain; charset=UTF-8" {
		t.Fatalf("GET %s: Content-Type %q", path, ct)
	}
	return string(r.raw)
}

// TestOSBootCatCalls replays the core boot rows 4, 8 and 9 (§3.1), with
// rows 5 and 7 that create .kibana_1 and its alias.
func TestOSBootCatCalls(t *testing.T) {
	e := newOS(t)
	rows := loadOSCapture(t, "osd_core_boot.jsonl")

	// row 4: GET /_cat/templates/opensearch_dashboards_index_template*?format=json
	r4 := osCapFind(t, rows, "GET", "/_cat/templates/opensearch_dashboards_index_template*")
	got := e.do("GET", r4.url(), "")
	if got.status != r4.Status || strings.TrimSpace(string(got.raw)) != string(r4.RespBody) {
		t.Fatalf("row 4: %d %s, want %d %s", got.status, got.raw, r4.Status, r4.RespBody)
	}

	// rows 5 and 7
	r5 := osCapFind(t, rows, "PUT", "/.kibana_1")
	e.must(200, "PUT", r5.url(), string(r5.ReqBody))
	r7 := osCapFind(t, rows, "POST", "/_aliases")
	e.must(200, "POST", r7.url(), string(r7.ReqBody))

	// row 8: GET /.kibana_1/_refresh (GET, not POST)
	r8 := osCapFind(t, rows, "GET", "/.kibana_1/_refresh")
	got = e.do("GET", r8.url(), "")
	var a, b any
	json.Unmarshal(got.raw, &a)
	json.Unmarshal(r8.RespBody, &b)
	if got.status != r8.Status || !reflect.DeepEqual(a, b) {
		t.Fatalf("row 8: %d %s, want %d %s", got.status, got.raw, r8.Status, r8.RespBody)
	}

	// row 9: GET /_cat/plugins?format=JSON, captured with no plugin
	// engines registered
	osNoPlugins(t)
	r9 := osCapFind(t, rows, "GET", "/_cat/plugins")
	if r9.Query != "format=JSON" {
		t.Fatalf("row 9 query %q", r9.Query)
	}
	got = e.do("GET", r9.url(), "")
	if got.status != r9.Status || strings.TrimSpace(string(got.raw)) != "[]" || !strings.HasPrefix(got.hdr.Get("Content-Type"), "application/json") {
		t.Fatalf("row 9: %d %s %v", got.status, got.raw, got.hdr)
	}
}

// osNoPlugins hides the registered plugin engines for the rest of the
// test, for tests that pin _cat/plugins as captured with none.
func osNoPlugins(t *testing.T) {
	saved := osPlugins
	osPlugins = nil
	t.Cleanup(func() { osPlugins = saved })
}

func TestOSCatPlugins(t *testing.T) {
	saved := osPlugins
	t.Cleanup(func() { osPlugins = saved })
	osPlugins = nil
	e := newOS(t)
	if v := osCatJSON(t, e, "/_cat/plugins?format=json"); len(v) != 0 {
		t.Fatalf("%v", v)
	}
	if s := osCatText(t, e, "/_cat/plugins"); s != "" {
		t.Fatalf("%q", s)
	}
	if s := osCatText(t, e, "/_cat/plugins?v"); s != "name component version\n" {
		t.Fatalf("%q", s)
	}
	if s := osCatText(t, e, "/_cat/plugins?v&h=c,v&s=component"); s != "c v\n" {
		t.Fatalf("%q", s)
	}
	// OpenSearch: 500 unsupported_operation_exception
	e.mustErr(500, "unsupported_operation_exception", "GET", "/_cat/plugins?s=bogus", "")
	// the ES dialect too (ES 9 has the same columns)
	k := newES(t)
	r := k.do("GET", "/_cat/plugins?format=json", "")
	if r.status != 200 || strings.TrimSpace(string(r.raw)) != "[]" {
		t.Fatalf("ES: %d %s", r.status, r.raw)
	}

	// registered engines: one row per live node and engine, sorted by
	// component, with OpenSearch's version as plugins print it (3.10.1.0)
	osPlugins = []osPlugin{{Component: "opensearch-zz", Description: "z"}, {Component: "opensearch-aa", Description: "a"}}
	v := osCatJSON(t, e, "/_cat/plugins?format=json&h=component,version")
	if len(v) != 6 { // 3 nodes
		t.Fatalf("%v", v)
	}
	for i, x := range v {
		row := x.(map[string]any)
		want := "opensearch-aa"
		if i%2 == 1 {
			want = "opensearch-zz"
		}
		if row["component"] != want || row["version"] != OSVersion+".0" {
			t.Fatalf("row %d: %v", i, v)
		}
	}
}

// osCatTemplates creates the templates the OpenSearch goldens below were
// recorded from (cat-* on OpenSearch 3.10.1).
func osCatTemplates(e *esClient) {
	e.must(200, "PUT", "/_template/cat-legacy1", `{"index_patterns":["cat-l1*","cat-l2*"],"order":3,"version":7}`)
	e.must(200, "PUT", "/_template/cat-legacy2", `{"index_patterns":["cat-l3*"]}`)
	e.must(200, "PUT", "/_component_template/cat-comp1", `{"template":{"settings":{"number_of_shards":1}}}`)
	e.must(200, "PUT", "/_index_template/cat-comp-it", `{"index_patterns":["cat-c1*","cat-c2*"],"priority":5,"version":2,"composed_of":["cat-comp1"]}`)
	e.must(200, "PUT", "/_index_template/cat-comp-it2", `{"index_patterns":["cat-c3*"]}`)
}

func TestOSCatTemplates(t *testing.T) {
	e := newOS(t)
	osCatTemplates(e)

	raw := func(path string) string {
		t.Helper()
		r := e.do("GET", path, "")
		if r.status != 200 {
			t.Fatalf("GET %s: %d %s", path, r.status, r.raw)
		}
		return strings.TrimSpace(string(r.raw)) // Brief ends JSON with a newline
	}
	// golden: GET /_cat/templates/cat-*?format=json&s=name on OpenSearch 3.10.1
	want := `[{"name":"cat-comp-it","index_patterns":"[cat-c1*, cat-c2*]","order":"5","version":"2","composed_of":"[cat-comp1]"},` +
		`{"name":"cat-comp-it2","index_patterns":"[cat-c3*]","order":"0","version":null,"composed_of":"[]"},` +
		`{"name":"cat-legacy1","index_patterns":"[cat-l1*, cat-l2*]","order":"3","version":"7","composed_of":""},` +
		`{"name":"cat-legacy2","index_patterns":"[cat-l3*]","order":"0","version":null,"composed_of":""}]`
	if got := raw("/_cat/templates/cat-*?format=json&s=name"); got != want {
		t.Fatalf("json\n got %s\nwant %s", got, want)
	}
	// no name: everything, legacy first
	if v := osCatJSON(t, e, "/_cat/templates?format=json"); len(v) != 4 || get(v[0], "name") != "cat-legacy1" || get(v[2], "name") != "cat-comp-it" {
		t.Fatalf("%v", v)
	}
	// golden: ?v&s=name; the last column is not padded
	wantText := "name         index_patterns     order version composed_of\n" +
		"cat-comp-it  [cat-c1*, cat-c2*] 5     2       [cat-comp1]\n" +
		"cat-comp-it2 [cat-c3*]          0             []\n" +
		"cat-legacy1  [cat-l1*, cat-l2*] 3     7       \n" +
		"cat-legacy2  [cat-l3*]          0             \n"
	if got := osCatText(t, e, "/_cat/templates/cat-*?v&s=name"); got != wantText {
		t.Fatalf("text\n got %q\nwant %q", got, wantText)
	}
	// golden: ?s=order:desc,name&h=n,o,c (numeric sort, aliases)
	wantText = "cat-comp-it  5 [cat-comp1]\n" +
		"cat-legacy1  3 \n" +
		"cat-comp-it2 0 []\n" +
		"cat-legacy2  0 \n"
	if got := osCatText(t, e, "/_cat/templates/cat-*?s=order:desc,name&h=n,o,c"); got != wantText {
		t.Fatalf("text\n got %q\nwant %q", got, wantText)
	}
	// golden: h aliases are the JSON keys
	want = `[{"n":"cat-comp-it","t":"[cat-c1*, cat-c2*]","p":"5","v":"2","c":"[cat-comp1]"},{"n":"cat-comp-it2","t":"[cat-c3*]","p":"0","v":null,"c":"[]"}]`
	if got := raw("/_cat/templates/cat-comp*?format=json&s=name&h=n,t,p,v,c"); got != want {
		t.Fatalf("aliases\n got %s\nwant %s", got, want)
	}
	// golden: one exact name
	want = `[{"name":"cat-legacy1","index_patterns":"[cat-l1*, cat-l2*]","order":"3","version":"7","composed_of":""}]`
	if got := raw("/_cat/templates/cat-legacy1?format=json"); got != want {
		t.Fatalf("exact\n got %s\nwant %s", got, want)
	}
	// golden: no match is 200 [] (a comma is literal, not a list)
	for _, p := range []string{"cat-nomatch*", "cat-nomatch", "cat-legacy1,cat-legacy2"} {
		if got := raw("/_cat/templates/" + p + "?format=json"); got != "[]" {
			t.Fatalf("%s: %s", p, got)
		}
	}
	if got := osCatText(t, e, "/_cat/templates/cat-nomatch"); got != "" {
		t.Fatalf("%q", got)
	}
}

func TestOSCatClusterManager(t *testing.T) {
	e := newOS(t)
	for _, p := range []string{"/_cat/cluster_manager?format=json", "/_cat/master?format=json"} {
		v := osCatJSON(t, e, p)
		if len(v) != 1 {
			t.Fatalf("%s: %v", p, v)
		}
		row := v[0].(map[string]any)
		if len(row) != 4 || len(row["id"].(string)) != 22 || row["host"] == "" || row["ip"] == "" || row["node"] == "" {
			t.Fatalf("%s: %v", p, row)
		}
	}
	s := osCatText(t, e, "/_cat/cluster_manager?v")
	lines := strings.Split(strings.TrimSuffix(s, "\n"), "\n")
	if len(lines) != 2 || strings.Join(strings.Fields(lines[0]), " ") != "id host ip node" || len(strings.Fields(lines[1])) != 4 {
		t.Fatalf("%q", s)
	}
}

// TestOSRefreshFlushGET: OpenSearch routes GET for refresh and flush (§1.1).
func TestOSRefreshFlushGET(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/cat-idx1", `{"settings":{"number_of_shards":2}}`)
	for _, c := range []struct{ m, p string }{
		{"GET", "/cat-idx1/_refresh"}, {"POST", "/cat-idx1/_refresh"},
		{"GET", "/cat-idx1/_flush"}, {"POST", "/cat-idx1/_flush"},
	} {
		b := e.must(200, c.m, c.p, "")
		if get(b, "_shards.total") != 2.0 || get(b, "_shards.successful") != 2.0 || get(b, "_shards.failed") != 0.0 {
			t.Fatalf("%s %s: %v", c.m, c.p, b)
		}
	}
	for _, m := range []string{"GET", "POST"} {
		if b := e.must(200, m, "/_flush", ""); get(b, "_shards.failed") != 0.0 {
			t.Fatalf("%s /_flush: %v", m, b)
		}
	}
	e.mustErr(404, "index_not_found_exception", "GET", "/cat-nope/_flush", "")
	e.mustErr(404, "index_not_found_exception", "GET", "/cat-nope/_refresh", "")
}
