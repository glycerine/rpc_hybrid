package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

// _source comes back as the client sent it, byte for byte, as OpenSearch
// returns it: key order, spacing and number text kept, whether written
// by _bulk, _doc or _create, and read by _source, _doc or a search.
func TestES_SourceVerbatim(t *testing.T) {
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	do := func(method, path, body string) []byte {
		t.Helper()
		req, _ := http.NewRequest(method, lc.URLs[0]+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			t.Fatalf("%s %s: %d %s", method, path, resp.StatusCode, b)
		}
		return b
	}
	const src = `{"z": 1, "a": 2.50, "m": {"y": "x",  "b": [3, 1e2]}}`
	do("POST", "/v/_bulk?refresh=true", "{\"index\":{\"_id\":\"bulk\"}}\n"+src+"\n")
	do("PUT", "/v/_doc/doc?refresh=true", src)
	do("PUT", "/v/_create/create?refresh=true", src)
	for _, id := range []string{"bulk", "doc", "create"} {
		if got := do("GET", "/v/_source/"+id, ""); string(got) != src {
			t.Errorf("GET _source/%s: %s\nwant %s", id, got, src)
		}
		var d struct{ Source json.RawMessage `json:"_source"` }
		json.Unmarshal(do("GET", "/v/_doc/"+id, ""), &d)
		if !bytes.Equal(d.Source, []byte(src)) {
			t.Errorf("GET _doc/%s _source: %s\nwant %s", id, d.Source, src)
		}
	}
	var sr struct {
		Hits struct {
			Hits []struct {
				ID     string          `json:"_id"`
				Source json.RawMessage `json:"_source"`
			}
		}
	}
	json.Unmarshal(do("POST", "/v/_search", `{"query":{"match_all":{}}}`), &sr)
	if len(sr.Hits.Hits) != 3 {
		t.Fatalf("search: %d hits, want 3", len(sr.Hits.Hits))
	}
	for _, h := range sr.Hits.Hits {
		if !bytes.Equal(h.Source, []byte(src)) {
			t.Errorf("search hit %s _source: %s\nwant %s", h.ID, h.Source, src)
		}
	}
}
