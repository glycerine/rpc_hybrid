package brief

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestWebDemo_DocViewHighlightsWithIndexAnalyzer: new native indices
// stem (DefaultNativeMapping, the en analyzer), so a search for "fox"
// finds "foxes"; the doc view must then mark "foxes" too, analyzing with
// the index's own analyzer rather than bleve's standard one.
func TestWebDemo_DocViewHighlightsWithIndexAnalyzer(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := httptest.NewServer(NewHTTPHandler(c.any()))
	defer api.Close()
	c.createIndex("stem", 1)
	src, _ := json.Marshal(map[string]any{"title": "t", "body": "Two foxes jumped; a fox ran. Running runs."})
	c.bulk("stem", WriteReq{Op: OpIndex, ID: "d1", Source: src})
	demo := httptest.NewServer(NewWebDemoHandler(api.URL, "stem"))
	defer demo.Close()
	page := func(q string) string {
		resp, err := http.Get(demo.URL + "/doc?index=stem&id=d1&q=" + q)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != 200 {
			t.Fatalf("%d %s", resp.StatusCode, b)
		}
		return string(b)
	}
	h := page("fox")
	for _, want := range []string{`id="m0">foxes</mark>`, `id="m1">fox</mark>`} {
		if !strings.Contains(h, want) {
			t.Fatalf("missing %s in %s", want, h)
		}
	}
	h = page("run")
	for _, want := range []string{`>Running</mark>`, `>runs</mark>`} {
		if !strings.Contains(h, want) {
			t.Fatalf("missing %s in %s", want, h)
		}
	}
}
