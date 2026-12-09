package brief

import (
	"context"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

// Every index is an ES index: one made by Node.CreateIndex (as
// LocalCluster.LoadDocs makes them) has an ES definition, so its fields
// are mapped dynamically as they arrive and ES queries search its bleve
// index rather than scanning every document.
func TestESOnly_CreateIndexMakesAnESIndex(t *testing.T) {
	ctx := context.Background()
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	if err := lc.LoadDocs(ctx, "x", 1, []WriteReq{{Op: OpIndex, ID: "a", Source: []byte(`{"t":"one two"}`)}}); err != nil {
		t.Fatal(err)
	}
	var m IndexMeta
	if _, err := GetRecord(ctx, lc.Nodes[0].cfg.CP, TableCatalog, "x", &m); err != nil {
		t.Fatal(err)
	}
	if len(m.ES) == 0 {
		t.Fatal("an index made by Node.CreateIndex has no ES definition")
	}
	resp, err := http.Get(lc.URLs[0] + "/x/_mapping")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(b), `"t":{"fields":{"keyword"`) && !strings.Contains(string(b), `"type":"text"`) {
		t.Fatalf("field t not mapped dynamically: %s", b)
	}
	before := docTokenizations.Load()
	req, _ := http.NewRequest("POST", lc.URLs[0]+"/x/_search", strings.NewReader(`{"query":{"match":{"t":"two"}}}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(b), `"_id":"a"`) {
		t.Fatalf("search: %s", b)
	}
	if n := docTokenizations.Load() - before; n != 0 {
		t.Fatalf("the search analyzed %d documents: it scanned them", n)
	}
}

// Brief's own API (/_brief) has no indexes, documents or searches: those
// are the OpenSearch API's at the root, and a request for one says so.
// What stays is what that API has no place for: the node's data_dir,
// copysets and drain.
func TestESOnly_NativeAPIHasNoIndexes(t *testing.T) {
	ctx := context.Background()
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	do := func(method, path, body string) (int, string) {
		req, _ := http.NewRequest(method, lc.URLs[0]+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp.StatusCode, string(b)
	}
	for _, c := range []struct{ method, path, body string }{
		{"PUT", "/_brief/x", `{}`},
		{"GET", "/_brief/x", ``},
		{"DELETE", "/_brief/x", ``},
		{"PUT", "/_brief/x/_doc/1", `{"a":1}`},
		{"GET", "/_brief/x/_doc/1", ``},
		{"POST", "/_brief/x/_bulk", "{\"index\":{}}\n{\"a\":1}\n"},
		{"POST", "/_brief/_bulk", "{\"index\":{\"_index\":\"x\"}}\n{\"a\":1}\n"},
		{"GET", "/_brief/x/_search?q=a", ``},
	} {
		code, body := do(c.method, c.path, c.body)
		if code != 404 || !strings.Contains(body, "OpenSearch API") {
			t.Errorf("%s %s: %d %s", c.method, c.path, code, body)
		}
	}
	if code, _ := do("GET", "/x", ""); code != 404 {
		t.Fatalf("an index was made through /_brief: GET /x %d", code)
	}
	for _, p := range []string{"/_brief/", "/_brief/_cat/copysets"} {
		if code, body := do("GET", p, ""); code != 200 {
			t.Errorf("GET %s: %d %s", p, code, body)
		}
	}
}

// A node has one way to write documents and one to search them: WriteDocs
// writes as the ES API does (fields mapped first), and searches are the
// ES API's. Node.Bulk (a write that skips mapping) and Node.Search (bleve
// queries, a second query language) are not part of its API.
func TestESOnly_NodeHasOneWriteAndNoBleveSearch(t *testing.T) {
	nt := reflect.TypeOf(&Node{})
	for _, m := range []string{"Bulk", "Search"} {
		if _, ok := nt.MethodByName(m); ok {
			t.Errorf("Node.%s is exported", m)
		}
	}
	if _, ok := nt.MethodByName("WriteDocs"); !ok {
		t.Error("no Node.WriteDocs")
	}
	if _, ok := reflect.TypeOf(&Shard{}).MethodByName("Search"); ok {
		t.Error("Shard.Search (bleve queries) is exported")
	}
}
