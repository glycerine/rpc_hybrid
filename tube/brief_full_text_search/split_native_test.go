package brief

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// nativeDo sends one request to Brief's own API (/_brief/...) on srv.
func nativeDo(t *testing.T, srv *httptest.Server, method, path, body string) (int, map[string]any) {
	req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var m map[string]any
	json.Unmarshal(b, &m)
	return resp.StatusCode, m
}

// TestSplit_NativeWritesRefusedDuringCopy: a split target is write-blocked
// in its catalog definition while the seeders copy into it (its shard
// configs cannot be, or the seeders could not write). Brief's own API must
// honour that block too: a native write accepted mid-copy would make the
// seeder's create of the same id a 409, which counts as copied, so the
// target would keep the intruder instead of the source's document. Native
// writes to an index blocked through _settings or _block are refused as
// well (there the primary refuses them).
func TestSplit_NativeWritesRefusedDuringCopy(t *testing.T) {
	old := splitPageBytes
	splitPageBytes = 200
	t.Cleanup(func() { splitPageBytes = old; splitSeedHook = nil })
	e := newOS(t)
	docs := splitFixture(e, "nsplit-src", 2, 60)
	e.must(200, "PUT", "/nsplit-src/_block/write", "")
	srv := httptest.NewServer(NewHTTPHandler(e.c.any()))
	defer srv.Close()
	if s, _ := nativeDo(t, srv, "PUT", "/_brief/nsplit-src/_doc/x", `{"tag":"x"}`); s != 403 {
		t.Fatalf("native write to a blocked index: %d, want 403", s)
	}
	var id string
	for k := range docs {
		id = k
		break
	}
	var during, bulk atomic.Int64
	var once sync.Once
	splitSeedHook = func(n *Node, k ShardKey, page int) {
		once.Do(func() {
			s, _ := nativeDo(t, srv, "PUT", "/_brief/nsplit-t/_doc/"+id, `{"tag":"intruder"}`)
			during.Store(int64(s))
			_, r := nativeDo(t, srv, "POST", "/_brief/_bulk", "{\"index\":{\"_index\":\"nsplit-t\",\"_id\":\""+id+"\"}}\n{\"tag\":\"intruder\"}\n")
			st, _ := numVal(get(r, "items.0.index.status"))
			bulk.Store(int64(st))
		})
	}
	e.must(200, "POST", "/nsplit-src/_split/nsplit-t", `{"settings":{"index.number_of_shards":4,"index.blocks.write":null}}`)
	splitSeedHook = nil
	if s := during.Load(); s != 403 {
		t.Fatalf("a native write during the split got %d, want 403", s)
	}
	if s := bulk.Load(); s != 403 {
		t.Fatalf("a native bulk item during the split got %d, want 403", s)
	}
	splitCheck(t, e, e.c, "nsplit-src", "nsplit-t", docs)
}
