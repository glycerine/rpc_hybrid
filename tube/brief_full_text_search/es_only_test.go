package brief

import (
	"context"
	"io"
	"net/http"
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
