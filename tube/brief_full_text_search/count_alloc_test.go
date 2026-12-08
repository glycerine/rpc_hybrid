package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime/metrics"
	"strings"
	"testing"
	"time"
)

// A _count of every document (no query, or match_all), and a search of
// size 0 for one, counts the shard's documents in its store: it does
// not build (and keep) the in-memory corpus a scan evaluates over, a
// decoded copy of every source. Before: the first such count of 4 MB of
// documents allocated about 30 MB, and the corpus stayed. A count with
// a query, or after a delete, is still the documents that match.
func TestCountEverythingAllocs(t *testing.T) {
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, DataDir: t.TempDir(), HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	do := func(method, path string, body []byte) []byte {
		req, _ := http.NewRequest(method, lc.URLs[0]+path, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			t.Fatalf("%s %s: %d %s", method, path, resp.StatusCode, b[:min(len(b), 500)])
		}
		return b
	}
	do("PUT", "/c", []byte(`{"settings":{"number_of_shards":1},"mappings":{"properties":{"body":{"type":"text"},"n":{"type":"long"}}}}`))
	const ndocs = 2000
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	words := strings.Repeat("lorem ipsum dolor sit amet consectetur ", 50)
	for i := range ndocs {
		fmt.Fprintf(&body, `{"index":{"_id":"%d"}}`+"\n", i)
		enc.Encode(map[string]any{"n": i, "body": fmt.Sprintf("w%d %s", i%10, words)})
	}
	corpus := body.Len()
	do("POST", "/c/_bulk?refresh=true", body.Bytes())

	allocs := func() uint64 {
		s := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
		metrics.Read(s)
		return s[0].Value.Uint64()
	}
	// background indexing done: allocation quiet
	for last := allocs(); ; {
		time.Sleep(300 * time.Millisecond)
		a := allocs()
		if a-last < 1<<20 {
			break
		}
		last = a
	}
	count := func(path string, q []byte) int {
		var r struct {
			Count int
			Hits  struct{ Total struct{ Value int } }
		}
		json.Unmarshal(do("POST", path, q), &r)
		if strings.Contains(path, "_search") {
			return r.Hits.Total.Value
		}
		return r.Count
	}
	a0 := allocs()
	n1 := count("/c/_count", nil)
	n2 := count("/c/_count", []byte(`{"query":{"match_all":{}}}`))
	n3 := count("/c/_search", []byte(`{"size":0,"track_total_hits":true}`))
	used := allocs() - a0
	t.Logf("%d docs, %d bytes: three counts of everything allocated %d bytes (%.2fx)", ndocs, corpus, used, float64(used)/float64(corpus))
	if n1 != ndocs || n2 != ndocs || n3 != ndocs {
		t.Fatalf("counts %d %d %d, want %d", n1, n2, n3, ndocs)
	}
	if used > uint64(corpus)/2 {
		t.Fatalf("counting everything allocated %d bytes for %d of documents: want at most half", used, corpus)
	}
	if n := count("/c/_count", []byte(`{"query":{"term":{"body":"w3"}}}`)); n != ndocs/10 {
		t.Fatalf("count of w3: %d, want %d", n, ndocs/10)
	}
	do("DELETE", "/c/_doc/7?refresh=true", nil)
	if n := count("/c/_count", nil); n != ndocs-1 {
		t.Fatalf("count after a delete: %d, want %d", n, ndocs-1)
	}
}
