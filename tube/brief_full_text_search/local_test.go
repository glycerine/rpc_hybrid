package brief

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/bleve/v2"
)

func TestSampleDocs_SplitsDesignDocsIntoSections(t *testing.T) {
	docs := SampleDocs()
	if len(docs) < 20 {
		t.Fatalf("only %d sample docs", len(docs))
	}
	ids := map[string]bool{}
	for _, d := range docs {
		var m map[string]string
		if err := json.Unmarshal(d.Source, &m); err != nil {
			t.Fatal(err)
		}
		if m["title"] == "" || m["body"] == "" || !strings.HasPrefix(m["url"], "brief://docs/") {
			t.Fatalf("bad sample doc %s: %v", d.ID, m)
		}
		if ids[d.ID] {
			t.Fatalf("duplicate id %s", d.ID)
		}
		ids[d.ID] = true
	}
}

func TestDocsFromDir_FiltersByExtensionAndSkipsHidden(t *testing.T) {
	dir := t.TempDir()
	write := func(p, s string) {
		os.MkdirAll(filepath.Dir(filepath.Join(dir, p)), 0o755)
		os.WriteFile(filepath.Join(dir, p), []byte(s), 0o644)
	}
	write("a.md", "# Alpha\nalpha body")
	write("sub/b.txt", "beta body")
	write("c.bin", "\x00\x01")
	write(".git/x.md", "hidden")
	docs, err := DocsFromDir(dir, []string{".md", ".txt"})
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 2 {
		t.Fatalf("got %d docs", len(docs))
	}
	var m map[string]string
	json.Unmarshal(docs[0].Source, &m)
	if m["title"] != "a.md" || !strings.Contains(m["body"], "alpha body") || !strings.HasPrefix(m["url"], "file://") {
		t.Fatalf("%v", m)
	}
	if docs[0].ID == docs[1].ID {
		t.Fatal("ids must differ")
	}
	if _, err := DocsFromDir(filepath.Join(dir, "missing"), nil); err == nil {
		t.Fatal("missing dir accepted")
	}
}

func TestLocalCluster_ServesHTTPAndSearchesSample(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 3, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	if len(lc.URLs) != 3 {
		t.Fatalf("urls %v", lc.URLs)
	}
	if err := lc.LoadSample(ctx, "docs", 2); err != nil {
		t.Fatal(err)
	}
	resp, err := http.Get(lc.URLs[2] + "/docs/_search?track_total_hits=true&q=" + url.QueryEscape("copyset"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var sr struct {
		Hits struct {
			Total struct {
				Value int `json:"value"`
			} `json:"total"`
		} `json:"hits"`
	}
	json.NewDecoder(resp.Body).Decode(&sr)
	if resp.StatusCode != 200 || sr.Hits.Total.Value == 0 {
		t.Fatalf("status %d total %d", resp.StatusCode, sr.Hits.Total.Value)
	}
	// a single-node local cluster works too (R=1)
	lc1, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc1.Close()
	if err := lc1.LoadSample(ctx, "docs", 1); err != nil {
		t.Fatal(err)
	}
}

func TestLocalCluster_OnDiskSurvivesRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dir := t.TempDir()
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 1, DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := lc.Nodes[0].CreateIndex(ctx, IndexSpec{Name: "keep", Shards: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := lc.Nodes[0].WriteDocs(ctx, "keep", []WriteReq{{Op: OpIndex, ID: "x", Source: []byte(`{"t":"persisted words"}`)}}); err != nil {
		t.Fatal(err)
	}
	lc.Close()
	lc2, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 1, DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer lc2.Close()
	d, err := lc2.Nodes[0].Get(ctx, "keep", "x")
	if err != nil || d == nil {
		t.Fatalf("doc lost across restart: %v", err)
	}
	sr, err := lc2.Nodes[0].Search(ctx, "keep", newMatch("t", "persisted"), SearchOptions{WaitIndexed: true})
	if err != nil || sr.Total != 1 {
		t.Fatalf("index lost across restart: %v %+v", err, sr)
	}
}

// newMatch is a search of field for s (an ES index has no _all field
// unless asked for).
func newMatch(field, s string) *bleve.SearchRequest {
	q := bleve.NewMatchQuery(s)
	q.SetField(field)
	return bleve.NewSearchRequest(q)
}
