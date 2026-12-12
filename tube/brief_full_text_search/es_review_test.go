package brief

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// esSeed makes index ix with n docs {"k":"t<i>","n":i}, searchable.
func esSeed(t *testing.T, do func(method, path, body string) (int, []byte), ix string, n int) {
	t.Helper()
	var b strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, `{"index":{"_index":%q,"_id":"d%d"}}`+"\n"+`{"k":"t%d","n":%d}`+"\n", ix, i, i, i)
	}
	if code, out := do("POST", "/_bulk?refresh=true", b.String()); code != 200 || strings.Contains(string(out), `"errors":true`) {
		t.Fatalf("bulk: %d %s", code, out)
	}
}

// TestSearch_ResultWindowOverflow: from + size is checked against the
// result window, but the sum of two huge values wrapped negative and
// passed, and a negative size reached the shards, which take it to mean
// every hit: one request could pull a whole index into memory.
func TestSearch_ResultWindowOverflow(t *testing.T) {
	do := esTestServer(t)
	esSeed(t, do, "rw", 30)
	for _, r := range []struct{ method, path, body string }{
		{"GET", "/rw/_search?from=1&size=9223372036854775807", ""},
		{"GET", "/rw/_search?from=9223372036854775807&size=1", ""},
		{"POST", "/rw/_search", `{"from":1,"size":9223372036854775807}`},
		{"POST", "/rw/_search", `{"from":4611686018427387904,"size":4611686018427387904}`},
	} {
		code, out := do(r.method, r.path, r.body)
		if code != 400 || !strings.Contains(string(out), "Result window is too large") {
			t.Errorf("%s %s %s: %d %.300s; want 400 result window too large", r.method, r.path, r.body, code, out)
		}
	}
}

// TestTermsEnum_NegativeSize: a negative size sliced the terms with it
// and the handler panicked (the client saw the connection drop).
func TestTermsEnum_NegativeSize(t *testing.T) {
	do := esTestServer(t)
	esSeed(t, do, "te", 5)
	code, out := do("POST", "/te/_terms_enum", `{"field":"k.keyword","size":-1}`)
	if code != 400 {
		t.Fatalf("_terms_enum size -1: %d %s; want 400", code, out)
	}
	if code, out := do("POST", "/te/_terms_enum", `{"field":"k.keyword","size":2}`); code != 200 || !strings.Contains(string(out), `"terms":["t0","t1"]`) {
		t.Fatalf("_terms_enum size 2: %d %s", code, out)
	}
}

// TestAlias_WriteIndexMoves: every index an add action names got the same
// properties map, so making one of them the write index deleted
// is_write_index from all of them: an add of two indices with
// is_write_index left the alias with none, and writes through it failed.
// Elasticsearch refuses such an add (two write indices); moving the write
// index with a later add leaves exactly the new one.
func TestAlias_WriteIndexMoves(t *testing.T) {
	do := esTestServer(t)
	for _, ix := range []string{"w1", "w2"} {
		if code, out := do("PUT", "/"+ix, ""); code != 200 {
			t.Fatalf("create %s: %d %s", ix, code, out)
		}
	}
	code, out := do("POST", "/_aliases", `{"actions":[{"add":{"indices":["w1","w2"],"alias":"wa","is_write_index":true}}]}`)
	if code != 400 || !strings.Contains(string(out), "more than one write index") {
		t.Fatalf("add two write indices: %d %s; want 400", code, out)
	}
	for _, ix := range []string{"w1", "w2"} {
		if code, out := do("POST", "/_aliases", `{"actions":[{"add":{"index":"`+ix+`","alias":"wb","is_write_index":true}}]}`); code != 200 {
			t.Fatalf("add %s as write index: %d %s", ix, code, out)
		}
	}
	if code, out := do("PUT", "/wb/_doc/1?refresh=true", `{"x":1}`); code/100 != 2 || !strings.Contains(string(out), `"_index":"w2"`) {
		t.Fatalf("write through wb: %d %s; want it in w2, the write index", code, out)
	}
	code, out = do("GET", "/_alias/wb", "")
	if code != 200 || strings.Count(string(out), `"is_write_index":true`) != 1 {
		t.Fatalf("GET /_alias/wb: %d %s; want exactly one write index", code, out)
	}
	if !strings.Contains(string(out), `"w1":{"aliases":{"wb":{"is_write_index":false}}}`) && !strings.Contains(string(out), `"w1":{"aliases":{"wb":{}}}`) {
		t.Fatalf("GET /_alias/wb: %s; want w1 not the write index", out)
	}
}

// TestMget_DocumentAndFieldSecurity: GET _doc applies the caller's
// document-level security (a doc its query hides is not found) and its
// field-level security and masking (secDoc); _mget read the same documents
// with neither, so a role allowed mget saw hidden documents and fields.
func TestMget_DocumentAndFieldSecurity(t *testing.T) {
	_, base := newOSSec(t)
	cl := &http.Client{}
	do := func(user, method, path, body string) osSecHTTPResp {
		t.Helper()
		return osSecDo(t, cl, base, osSecCase{User: user, Method: method, Path: path, Body: body})
	}
	api := "/_plugins/_security/api/"
	do("admin", "PUT", "/mg-1", `{"mappings":{"properties":{"dept":{"type":"keyword"},"ssn":{"type":"keyword"}}}}`)
	if r := do("admin", "POST", "/mg-1/_bulk?refresh=true", `{"index":{"_id":"1"}}`+"\n"+`{"dept":"eng","ssn":"111"}`+"\n"+`{"index":{"_id":"2"}}`+"\n"+`{"dept":"ops","ssn":"222"}`+"\n"); r.status != 200 {
		t.Fatalf("bulk: %d %s", r.status, r.raw)
	}
	do("admin", "PUT", api+"roles/r_mg", `{"cluster_permissions":["indices:data/read/mget"],"index_permissions":[{"index_patterns":["mg-1"],"allowed_actions":["read"],"dls":"{\"term\":{\"dept\":\"eng\"}}","fls":["~ssn"]}]}`)
	do("admin", "PUT", api+"internalusers/mgu", `{"password":"Mg-User-Pass-1!","opendistro_security_roles":["r_mg"]}`)
	user := "mgu:Mg-User-Pass-1!"
	if r := do(user, "GET", "/mg-1/_doc/2", ""); r.status != 404 {
		t.Fatalf("GET a doc the role hides: %d %s; want 404", r.status, r.raw)
	}
	r := do(user, "POST", "/mg-1/_mget", `{"ids":["1","2"]}`)
	if r.status != 200 {
		t.Fatalf("mget: %d %s", r.status, r.raw)
	}
	out := string(r.raw)
	if strings.Contains(out, "222") || strings.Contains(out, "ops") {
		t.Errorf("mget returned the document the role hides: %s", out)
	}
	if strings.Contains(out, "111") {
		t.Errorf("mget returned the field the role hides (ssn): %s", out)
	}
	if !strings.Contains(out, `"eng"`) {
		t.Errorf("mget did not return the visible document: %s", out)
	}
}

// TestDataStream_WriteIndexGone: a data stream's writes go to its last
// backing index, which writeTarget returned without checking that the
// index exists; prepare then read its definition through a nil pointer
// and the request's handler panicked. Deleting the write index (which
// Elasticsearch refuses) made every later write to the stream do so.
func TestDataStream_WriteIndexGone(t *testing.T) {
	st := &esState{indices: map[string]*IndexMeta{}, defs: map[string]*esIndexDef{}, aliases: aliasSet{},
		streams: map[string]*esDataStream{"logs": {Name: "logs", Indices: []string{".ds-logs-000001"}}}}
	if target, _, err := st.writeTarget("logs", false); err == nil && target != "" {
		t.Fatalf("writeTarget of a stream whose write index is gone: %q, nil error; want an error or no target", target)
	}

	do := esTestServer(t)
	if code, out := do("PUT", "/_index_template/ds", `{"index_patterns":["logs-*"],"data_stream":{},"template":{"mappings":{"properties":{"@timestamp":{"type":"date"}}}}}`); code != 200 {
		t.Fatalf("template: %d %s", code, out)
	}
	if code, out := do("PUT", "/_data_stream/logs-a", ""); code != 200 {
		t.Fatalf("create stream: %d %s", code, out)
	}
	code, out := do("GET", "/_data_stream/logs-a", "")
	i := strings.Index(string(out), `.ds-logs-a-`)
	if code != 200 || i < 0 {
		t.Fatalf("get stream: %d %s", code, out)
	}
	backing := string(out[i : i+strings.IndexByte(string(out[i:]), '"')])
	if code, out := do("DELETE", "/"+backing, ""); code != 400 || !strings.Contains(string(out), "write index") {
		t.Fatalf("DELETE the stream's write index %s: %d %s; want 400 (it is the write index)", backing, code, out)
	}
	if code, out := do("POST", "/logs-a/_doc", `{"@timestamp":"2026-12-12T00:00:00Z"}`); code != 201 {
		t.Fatalf("write to the stream: %d %s", code, out)
	}
}

// TestBulk_ViewThenFreshState: a bulk request's items are resolved with
// the node's view; an item the view does not have makes prepare re-read
// the control plane and replace the state, and the items already batched
// were then written with the new state. If an index of theirs is being
// deleted (in the control plane, not yet in the view), its definition was
// missing there and the batch's goroutine dereferenced nil: the node
// crashed. Each batch keeps the state its items were prepared with, and a
// missing definition is an item error.
func TestBulk_ViewThenFreshState(t *testing.T) {
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	h := NewHTTPHandlerES(lc.Nodes[0], ESConfig{})
	do := func(method, path, body string) (int, string) {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}
	if code, out := do("PUT", "/a", ""); code != 200 {
		t.Fatalf("create a: %d %s", code, out)
	}
	if code, out := do("PUT", "/a/_doc/1", `{"x":1}`); code/100 != 2 {
		t.Fatalf("write a: %d %s", code, out)
	}
	// another node has begun deleting a: the control plane says so, and
	// this node's view does not know yet (no version bump)
	ctx := context.Background()
	if _, err := UpdateRecord(ctx, lc.CP, TableCatalog, "a", func(old *IndexMeta) (*IndexMeta, error) {
		m := *old
		m.State = IndexDeleting
		return &m, nil
	}); err != nil {
		t.Fatal(err)
	}
	code, out := do("POST", "/_bulk", `{"index":{"_index":"a","_id":"2"}}`+"\n"+`{"x":2}`+"\n"+`{"index":{"_index":"b","_id":"1"}}`+"\n"+`{"x":3}`+"\n")
	if code != 200 {
		t.Fatalf("bulk: %d %s", code, out)
	}
	if !strings.Contains(out, `"_index":"b"`) {
		t.Fatalf("bulk: %s; want the write to b", out)
	}
}

// TestES_ExternalVersioning: version and version_type were ignored, so a
// write meant to apply only if newer than the stored copy (external
// versioning, as synchronizing from another store does) overwrote a newer
// one, and the document's _version was Brief's count, not the client's.
func TestES_ExternalVersioning(t *testing.T) {
	do := esTestServer(t)
	type step struct {
		method, path, body string
		code               int
		has                string
	}
	for i, s := range []step{
		{"PUT", "/v/_doc/1?version=5&version_type=external", `{"n":1}`, 201, `"_version":5`},
		{"PUT", "/v/_doc/1?version=5&version_type=external", `{"n":2}`, 409, `version_conflict_engine_exception`},
		{"PUT", "/v/_doc/1?version=4&version_type=external", `{"n":2}`, 409, `version_conflict_engine_exception`},
		{"PUT", "/v/_doc/1?version=7&version_type=external", `{"n":3}`, 200, `"_version":7`},
		{"PUT", "/v/_doc/1?version=7&version_type=external_gte", `{"n":4}`, 200, `"_version":7`},
		{"PUT", "/v/_doc/1?version=6&version_type=external_gte", `{"n":5}`, 409, `version_conflict_engine_exception`},
		{"GET", "/v/_doc/1", "", 200, `"n":4`},
		{"PUT", "/v/_doc/1?version=8", `{"n":6}`, 400, `action_request_validation_exception`},
		{"PUT", "/v/_doc/1?version=x&version_type=external", `{"n":6}`, 400, `illegal_argument_exception`},
		{"POST", "/v/_update/1?version=9&version_type=external", `{"doc":{"n":7}}`, 400, `contains unrecognized parameters: [version], [version_type]`},
		{"POST", "/_bulk", `{"index":{"_index":"v","_id":"1","version":9,"version_type":"external"}}` + "\n" + `{"n":8}` + "\n" +
			`{"index":{"_index":"v","_id":"1","version":3,"version_type":"external"}}` + "\n" + `{"n":9}` + "\n", 200, `"_version":9`},
		{"GET", "/v/_doc/1", "", 200, `"_version":9`},
		{"DELETE", "/v/_doc/1?version=8&version_type=external", "", 409, `version_conflict_engine_exception`},
		{"DELETE", "/v/_doc/1?version=10&version_type=external", "", 200, `"_version":10`},
	} {
		code, out := do(s.method, s.path, s.body)
		if code != s.code || !strings.Contains(string(out), s.has) {
			t.Fatalf("step %d %s %s: %d %s; want %d with %s", i, s.method, s.path, code, out, s.code, s.has)
		}
		if s.path == "/_bulk" && !strings.Contains(string(out), `"status":409`) {
			t.Fatalf("bulk: %s; want the older external version's item refused (409)", out)
		}
	}
}

// TestAlias_FilterApplied: an alias's filter was stored and shown but not
// applied: a search or count through a filtered alias saw every document
// of its indices. As in OpenSearch, a filtered alias limits the search to
// the documents matching its filter; several filtered aliases of one
// index give the union; and an index named directly, or through an alias
// without a filter, is not filtered.
func TestAlias_FilterApplied(t *testing.T) {
	do := esTestServer(t)
	if code, out := do("PUT", "/af", `{"mappings":{"properties":{"k":{"type":"keyword"}}}}`); code != 200 {
		t.Fatalf("create: %d %s", code, out)
	}
	if code, out := do("POST", "/_bulk?refresh=true", `{"index":{"_index":"af","_id":"1"}}`+"\n"+`{"k":"a"}`+"\n"+
		`{"index":{"_index":"af","_id":"2"}}`+"\n"+`{"k":"b"}`+"\n"+`{"index":{"_index":"af","_id":"3"}}`+"\n"+`{"k":"c"}`+"\n"); code != 200 {
		t.Fatalf("bulk: %d %s", code, out)
	}
	if code, out := do("POST", "/_aliases", `{"actions":[
		{"add":{"index":"af","alias":"only-a","filter":{"term":{"k":"a"}}}},
		{"add":{"index":"af","alias":"only-b","filter":{"term":{"k":"b"}}}},
		{"add":{"index":"af","alias":"all-af"}}]}`); code != 200 {
		t.Fatalf("aliases: %d %s", code, out)
	}
	for _, c := range []struct {
		path string
		want int
	}{
		{"/only-a/_search", 1},
		{"/only-a/_count", 1},
		{"/only-a,only-b/_search", 2},
		{"/only-a,af/_search", 3},
		{"/only-a,all-af/_search", 3},
		{"/only-*/_search", 2},
		{"/af/_search", 3},
	} {
		code, out := do("POST", c.path, `{"query":{"match_all":{}}}`)
		want1 := fmt.Sprintf(`"total":{"relation":"eq","value":%d}`, c.want)
		want2 := fmt.Sprintf(`"count":%d`, c.want)
		if code != 200 || !strings.Contains(string(out), want1) && !strings.Contains(string(out), want2) {
			t.Errorf("%s: %d %s; want %d documents", c.path, code, out, c.want)
		}
	}
}

// TestMapping_ConflictsRefused: a mapping update merged every parameter
// into the field: a text field's analyzer, or a multi-field's type, was
// changed in place, with the documents already indexed the old way. As
// OpenSearch does, a field's type and its fixed parameters cannot change;
// new fields, new multi-fields and the updatable parameters can.
func TestMapping_ConflictsRefused(t *testing.T) {
	do := esTestServer(t)
	if code, out := do("PUT", "/mm", `{"mappings":{"properties":{"t":{"type":"text","analyzer":"standard","fields":{"raw":{"type":"keyword"}}},"n":{"type":"long"}}}}`); code != 200 {
		t.Fatalf("create: %d %s", code, out)
	}
	for i, c := range []struct {
		body string
		code int
		has  string
	}{
		{`{"properties":{"t":{"type":"text","analyzer":"english"}}}`, 400, `Cannot update parameter [analyzer] from [standard] to [english]`},
		{`{"properties":{"t":{"type":"text","fields":{"raw":{"type":"text"}}}}}`, 400, `cannot be changed from type [keyword] to [text]`},
		{`{"properties":{"n":{"type":"long","doc_values":false}}}`, 400, `Cannot update parameter [doc_values]`},
		{`{"properties":{"t":{"type":"text","analyzer":"standard","fields":{"raw":{"type":"keyword"}}}}}`, 200, `"acknowledged":true`},
		{`{"properties":{"t":{"type":"text","fields":{"en":{"type":"text","analyzer":"english"}}}}}`, 200, `"acknowledged":true`},
		{`{"properties":{"t":{"type":"text","fields":{"raw":{"type":"keyword","ignore_above":100}}}}}`, 200, `"acknowledged":true`},
		{`{"properties":{"n":{"type":"long","index":true}}}`, 200, `"acknowledged":true`},
	} {
		code, out := do("PUT", "/mm/_mapping", c.body)
		if code != c.code || !strings.Contains(string(out), c.has) {
			t.Fatalf("update %d %s: %d %s; want %d with %s", i, c.body, code, out, c.code, c.has)
		}
	}
	// creating an index, the request's mappings override its template's
	if code, out := do("PUT", "/_index_template/mmt", `{"index_patterns":["mmt-*"],"template":{"mappings":{"properties":{"t":{"type":"text","analyzer":"standard"}}}}}`); code != 200 {
		t.Fatalf("template: %d %s", code, out)
	}
	if code, out := do("PUT", "/mmt-1", `{"mappings":{"properties":{"t":{"type":"text","analyzer":"english"}}}}`); code != 200 {
		t.Fatalf("create over a template, overriding its analyzer: %d %s", code, out)
	}
	code, out := do("GET", "/mm/_mapping", "")
	for _, want := range []string{`"analyzer":"standard"`, `"raw":{"ignore_above":100,"type":"keyword"}`, `"en":{"analyzer":"english","type":"text"}`} {
		if code != 200 || !strings.Contains(string(out), want) {
			t.Fatalf("mapping after updates: %d %s; want %s", code, out, want)
		}
	}
}

// TestScroll_ExpiredSweptWithoutContinue: expired scrolls (and the hits a
// small scroll holds in memory) were let go only when some client
// continued a scroll: a client that opened scrolls and never continued
// them kept every one. Opening a scroll also sweeps the expired.
func TestScroll_ExpiredSweptWithoutContinue(t *testing.T) {
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	a := NewESHandler(lc.Nodes[0], ESConfig{}).(*esAPI)
	do := func(method, path, body string) (int, string) {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		a.ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}
	if code, out := do("POST", "/_bulk?refresh=true", `{"index":{"_index":"sc","_id":"1"}}`+"\n"+`{"x":1}`+"\n"); code != 200 {
		t.Fatalf("bulk: %d %s", code, out)
	}
	for i := 0; i < 3; i++ {
		if code, out := do("POST", "/sc/_search?scroll=50ms", `{"size":1}`); code != 200 {
			t.Fatalf("scroll: %d %s", code, out)
		}
	}
	time.Sleep(120 * time.Millisecond)
	if code, out := do("POST", "/sc/_search?scroll=1m", `{"size":1}`); code != 200 {
		t.Fatalf("scroll: %d %s", code, out)
	}
	a.scroll.mu.Lock()
	n := len(a.scroll.m)
	a.scroll.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d scrolls kept; want 1 (the three expired ones let go)", n)
	}
}

// TestParams_UnrecognizedReportedInOrder: the router checked a request's
// parameters in Go map order, so a request with two it does not know got
// a different error each time. It names every unrecognized parameter, in
// the order the request gives them, as OpenSearch does.
func TestParams_UnrecognizedReportedInOrder(t *testing.T) {
	do := esTestServer(t)
	if code, out := do("PUT", "/pr/_doc/1", `{"x":1}`); code/100 != 2 {
		t.Fatalf("index: %d %s", code, out)
	}
	for i := 0; i < 30; i++ {
		code, out := do("GET", "/pr/_doc/1?zzz=1&pretty=true&aaa=2&mmm=3", "")
		want := "request [/pr/_doc/1] contains unrecognized parameters: [zzz], [aaa], [mmm]"
		if code != 400 || !strings.Contains(string(out), want) {
			t.Fatalf("try %d: %d %s; want %s", i, code, out, want)
		}
		code, out = do("GET", "/pr/_doc/1?qqq=1", "")
		if want := "request [/pr/_doc/1] contains unrecognized parameter: [qqq]"; code != 400 || !strings.Contains(string(out), want) {
			t.Fatalf("one unrecognized: %d %s; want %s", code, out, want)
		}
	}
}
