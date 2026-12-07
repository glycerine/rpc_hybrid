package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

type apiClient struct {
	t    *testing.T
	base string
}

func newAPI(t *testing.T, c *testCluster) *apiClient {
	srv := httptest.NewServer(NewNativeHandler(c.any()))
	t.Cleanup(srv.Close)
	return &apiClient{t: t, base: srv.URL}
}

// do sends a request and decodes the JSON reply into a generic map.
func (a *apiClient) do(method, path, body string) (int, map[string]any) {
	a.t.Helper()
	req, err := http.NewRequest(method, a.base+path, strings.NewReader(body))
	if err != nil {
		a.t.Fatal(err)
	}
	if strings.Contains(path, "_bulk") {
		req.Header.Set("Content-Type", "application/x-ndjson")
	} else if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		a.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var m map[string]any
	if len(raw) > 0 && raw[0] == '{' {
		if err := json.Unmarshal(raw, &m); err != nil {
			a.t.Fatalf("%s %s: bad json %q", method, path, raw)
		}
	} else {
		m = map[string]any{"_raw": string(raw)}
	}
	return resp.StatusCode, m
}

func (a *apiClient) must(code int, method, path, body string) map[string]any {
	a.t.Helper()
	got, m := a.do(method, path, body)
	if got != code {
		a.t.Fatalf("%s %s: status %d want %d: %v", method, path, got, code, m)
	}
	return m
}

func num(v any) int { f, _ := v.(float64); return int(f) }

func TestHTTP_IndexLifecycle(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	m := api.must(200, "PUT", "/books", `{"settings":{"shards":2}}`)
	if m["acknowledged"] != true || m["index"] != "books" {
		t.Fatalf("%v", m)
	}
	m = api.must(400, "PUT", "/books", `{}`)
	if typ := m["error"].(map[string]any)["type"]; typ != "resource_already_exists_exception" {
		t.Fatalf("type %v", typ)
	}
	api.must(400, "PUT", "/Bad_Name", `{}`)
	api.must(400, "PUT", "/x3", `{"settings":{"shards":3}}`)
	api.must(400, "PUT", "/x4", `{not json`)
	_, m = api.do("GET", "/_cat/indices", "")
	if !strings.Contains(m["_raw"].(string), "books") {
		t.Fatalf("cat indices: %v", m)
	}
	api.must(200, "DELETE", "/books", "")
	api.must(404, "DELETE", "/books", "")
	api.must(404, "GET", "/books/_doc/1", "")
}

func TestHTTP_DocCRUD(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	api.must(200, "PUT", "/k", `{"settings":{"shards":2}}`)

	m := api.must(201, "PUT", "/k/_doc/1", `{"title":"hello world"}`)
	if m["result"] != "created" || num(m["_version"]) != 1 || m["_id"] != "1" || m["_index"] != "k" {
		t.Fatalf("%v", m)
	}
	seq, term := num(m["_seq_no"]), num(m["_primary_term"])
	m = api.must(200, "PUT", "/k/_doc/1", `{"title":"hello again"}`)
	if m["result"] != "updated" || num(m["_version"]) != 2 {
		t.Fatalf("%v", m)
	}
	// optimistic concurrency with a stale seq_no fails
	api.must(409, "PUT", "/k/_doc/1?if_seq_no="+itoa(seq)+"&if_primary_term="+itoa(term), `{"title":"x"}`)

	m = api.must(200, "GET", "/k/_doc/1", "")
	if m["found"] != true || m["_source"].(map[string]any)["title"] != "hello again" {
		t.Fatalf("%v", m)
	}
	api.must(409, "PUT", "/k/_create/1", `{"title":"dup"}`)
	api.must(201, "PUT", "/k/_create/2", `{"title":"two"}`)

	m = api.must(200, "POST", "/k/_update/1", `{"doc":{"tags":["a"]}}`)
	if m["result"] != "updated" {
		t.Fatalf("%v", m)
	}
	m = api.must(200, "GET", "/k/_doc/1", "")
	src := m["_source"].(map[string]any)
	if src["title"] != "hello again" || src["tags"] == nil {
		t.Fatalf("partial update lost fields: %v", src)
	}
	api.must(404, "POST", "/k/_update/nope", `{"doc":{"a":1}}`)
	api.must(201, "POST", "/k/_update/nope", `{"doc":{"a":1},"doc_as_upsert":true}`)

	// auto id
	m = api.must(201, "POST", "/k/_doc", `{"title":"auto"}`)
	if id, _ := m["_id"].(string); id == "" {
		t.Fatalf("no generated id: %v", m)
	}
	api.must(400, "PUT", "/k/_doc/3", `[1,2]`)

	m = api.must(200, "DELETE", "/k/_doc/1", "")
	if m["result"] != "deleted" {
		t.Fatalf("%v", m)
	}
	m = api.must(404, "DELETE", "/k/_doc/1", "")
	if m["result"] != "not_found" {
		t.Fatalf("%v", m)
	}
	m = api.must(404, "GET", "/k/_doc/1", "")
	if m["found"] != false {
		t.Fatalf("%v", m)
	}
	api.must(404, "GET", "/nosuch/_doc/1", "")
}

func itoa(i int) string { b, _ := json.Marshal(i); return string(b) }

func TestHTTP_BulkNDJSON(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	api.must(200, "PUT", "/a1", `{"settings":{"shards":2}}`)
	api.must(200, "PUT", "/a2", `{}`)
	body := strings.Join([]string{
		`{"index":{"_index":"a1","_id":"1"}}`,
		`{"t":"one"}`,
		`{"create":{"_index":"a2","_id":"x"}}`,
		`{"t":"ex"}`,
		`{"index":{"_id":"2"}}`, // default index from the URL is absent here: error item
		`{"t":"two"}`,
		`{"update":{"_index":"a1","_id":"1"}}`,
		`{"doc":{"u":true}}`,
		`{"delete":{"_index":"a1","_id":"zzz"}}`,
		`{"create":{"_index":"a2","_id":"x"}}`,
		`{"t":"dup"}`,
		``,
	}, "\n")
	m := api.must(200, "POST", "/_bulk", body)
	items := m["items"].([]any)
	if len(items) != 6 || m["errors"] != true {
		t.Fatalf("%v", m)
	}
	want := []struct {
		op     string
		status int
	}{{"index", 201}, {"create", 201}, {"index", 400}, {"update", 200}, {"delete", 404}, {"create", 409}}
	for i, w := range want {
		it := items[i].(map[string]any)[w.op].(map[string]any)
		if num(it["status"]) != w.status {
			t.Fatalf("item %d %s: %v", i, w.op, it)
		}
	}
	// URL default index
	m = api.must(200, "POST", "/a1/_bulk", `{"index":{"_id":"3"}}`+"\n"+`{"t":"three"}`+"\n")
	if m["errors"] != false {
		t.Fatalf("%v", m)
	}
	api.must(400, "POST", "/_bulk", `{"index":{"_index":"a1"}}`+"\n") // action without source
	api.must(400, "POST", "/_bulk", `{"bogus":{}}`+"\n{}\n")
}

func TestHTTP_Search(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	api.must(200, "PUT", "/s", `{"settings":{"shards":4}}`)
	var b strings.Builder
	for i := 0; i < 30; i++ {
		b.WriteString(`{"index":{"_id":"d` + itoa(i) + `"}}` + "\n")
		src, _ := json.Marshal(map[string]any{"title": "doc " + itoa(i), "body": "alpha " + map[bool]string{true: "beta", false: "gamma"}[i%3 == 0], "n": i})
		b.Write(src)
		b.WriteString("\n")
	}
	api.must(200, "POST", "/s/_bulk?refresh=wait_for", b.String())

	m := api.must(200, "GET", "/s/_search?q="+url.QueryEscape("body:beta")+"&size=5&refresh=wait_for", "")
	hits := m["hits"].(map[string]any)
	if num(hits["total"]) != 10 || len(hits["hits"].([]any)) != 5 {
		t.Fatalf("%v", hits)
	}
	h0 := hits["hits"].([]any)[0].(map[string]any)
	if h0["_source"] == nil || h0["_id"] == nil {
		t.Fatalf("hit lacks _source: %v", h0)
	}
	m = api.must(200, "POST", "/s/_search", `{"query":{"match":"alpha"},"size":3,"from":3,"sort":["-n"]}`)
	hs := m["hits"].(map[string]any)["hits"].([]any)
	if num(m["hits"].(map[string]any)["total"]) != 30 || hs[0].(map[string]any)["_id"] != "d26" {
		t.Fatalf("sorted page: %v", m)
	}
	m = api.must(200, "POST", "/s/_search", `{"query":{"match_all":{}},"size":0,"facets":{"b":{"field":"body","size":3}}}`)
	if m["facets"].(map[string]any)["b"] == nil {
		t.Fatalf("facets: %v", m)
	}
	api.must(400, "POST", "/s/_search", `{"query":{"nonsense":1}}`)
	api.must(404, "GET", "/nope/_search?q=x", "")
}

func TestHTTP_ClusterEndpoints(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	api.must(200, "PUT", "/h", `{"settings":{"shards":2}}`)
	m := api.must(200, "GET", "/_cluster/health", "")
	if m["status"] != "green" || num(m["number_of_nodes"]) != 3 || num(m["copysets"]) != 1 {
		t.Fatalf("%v", m)
	}
	_, m = api.do("GET", "/_cat/nodes", "")
	for _, id := range []string{"a", "b", "c"} {
		if !strings.Contains(m["_raw"].(string), `"`+id+`"`) {
			t.Fatalf("cat nodes missing %s: %v", id, m)
		}
	}
	eventually(t, "six shard replicas listed", func() bool {
		_, m := api.do("GET", "/_cat/shards", "")
		var shards []ReplicaStatus
		return json.Unmarshal([]byte(m["_raw"].(string)), &shards) == nil && len(shards) == 6
	})
	_, m = api.do("GET", "/_cat/copysets", "")
	if !strings.Contains(m["_raw"].(string), "h/0") {
		t.Fatalf("cat copysets: %v", m)
	}
	c.kill("c")
	eventually(t, "health turns yellow", func() bool {
		_, m := api.do("GET", "/_cluster/health", "")
		return m["status"] == "yellow"
	})
	api.must(404, "GET", "/_nothing_here", "")
	api.must(405, "PATCH", "/h", "")
}

func TestHTTP_ErrorBodyShape(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	m := api.must(404, "GET", "/missing/_doc/1", "")
	e, ok := m["error"].(map[string]any)
	if !ok || e["type"] == nil || e["reason"] == nil || num(m["status"]) != 404 {
		t.Fatalf("%v", m)
	}
	_ = bytes.MinRead
}

// POST /_brief/drain/{node} starts a drain, DELETE cancels it (§19.4).
func TestHTTP_Drain(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	api.must(400, "POST", "/_brief/drain/zz", "") // not a known node
	api.must(200, "POST", "/_brief/drain/a", "")
	if v, _ := loadView(context.Background(), c.cp); !v.drain["a"] {
		t.Fatal("drain record not written")
	}
	api.must(200, "DELETE", "/_brief/drain/a", "")
	if v, _ := loadView(context.Background(), c.cp); v.drain["a"] {
		t.Fatal("drain record not removed")
	}
}
