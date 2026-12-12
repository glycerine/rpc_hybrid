package brief

import (
	"context"
	"fmt"
	"net/http/httptest"
	"net/http"
	"strings"
	"testing"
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
