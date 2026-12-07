package brief

import (
	"fmt"
	"net/http/httptest"
	"testing"
	"time"
)

// primaryShard returns the primary replica's shard of k in e's cluster.
func (e *esClient) primaryShard(k ShardKey) *Shard {
	e.t.Helper()
	var sh *Shard
	eventuallyFor(e.t, 10*time.Second, "a primary of "+k.String(), func() bool {
		e.c.mu.Lock()
		defer e.c.mu.Unlock()
		for _, n := range e.c.nodes {
			for _, st := range n.LocalStatus() {
				if st.Shard == k.String() && st.Role == "primary" {
					sh = n.local(k).sh
					return true
				}
			}
		}
		return false
	})
	return sh
}

// TestOS_TranslogDurability: index.translog.durability (OpenSearch's
// "request", the default, or "async") and index.translog.sync_interval
// (default 5s, at least 100ms) set when a replica syncs its store to
// disk. "request": every commit is synced before it is acked. "async":
// commits are not synced; the store is synced every sync_interval while
// it has unsynced commits (an acked write then survives R-1 process
// crashes, but not R-1 simultaneous power losses). Both are dynamic.
// Bad values get OpenSearch 3.10.1's errors.
func TestOS_TranslogDurability(t *testing.T) {
	e := newOS(t)
	e.mustErr(400, "illegal_argument_exception", "PUT", "/dur-bad", `{"settings":{"index.translog.durability":"bogus"}}`)
	r := e.do("PUT", "/dur-bad", `{"settings":{"index.translog.durability":"bogus"}}`)
	if get(r.body, "error.reason") != "No enum constant org.opensearch.index.translog.Translog.Durability.BOGUS" {
		t.Fatalf("bad durability: %v", r.body)
	}
	r = e.do("PUT", "/dur-bad", `{"settings":{"index.translog.sync_interval":"10ms"}}`)
	if r.status != 400 || get(r.body, "error.reason") != "failed to parse value [10ms] for setting [index.translog.sync_interval], must be >= [100ms]" {
		t.Fatalf("short sync_interval: %d %v", r.status, r.body)
	}

	e.must(200, "PUT", "/dur", `{"settings":{"index.number_of_shards":1,"index.translog.durability":"async","index.translog.sync_interval":"1s"}}`)
	s := e.must(200, "GET", "/dur/_settings", "")
	if get(s, "dur.settings.index.translog.durability") != "async" || get(s, "dur.settings.index.translog.sync_interval") != "1s" {
		t.Fatalf("settings: %v", s)
	}
	sh := e.primaryShard(ShardKey{"dur", 0})
	write := func(from, to int) {
		for i := from; i < to; i++ {
			e.must(201, "PUT", fmt.Sprintf("/dur/_doc/d%d", i), `{"v":1}`)
		}
	}
	time.Sleep(1200 * time.Millisecond) // let the create's own commits settle and sync
	s0 := sh.Syncs()
	write(0, 20)
	if d := sh.Syncs() - s0; d > 3 {
		t.Fatalf("async: %d syncs for 20 commits, want at most a few (one per sync_interval)", d)
	}
	s1 := sh.Syncs()
	eventuallyFor(t, 5*time.Second, "the unsynced commits synced within the interval", func() bool { return sh.Syncs() > s1 })

	e.must(200, "PUT", "/dur/_settings", `{"index.translog.durability":"request"}`)
	r = e.do("PUT", "/dur/_settings", `{"index.translog.durability":"nope"}`)
	if r.status != 400 || get(r.body, "error.reason") != "No enum constant org.opensearch.index.translog.Translog.Durability.NOPE" {
		t.Fatalf("bad durability update: %d %v", r.status, r.body)
	}
	time.Sleep(300 * time.Millisecond) // the nodes see the new setting
	s2 := sh.Syncs()
	write(20, 40)
	if d := sh.Syncs() - s2; d < 20 {
		t.Fatalf("request: %d syncs for 20 commits, want one each", d)
	}

	// Brief's own API: settings.durability "durable" (default) or "async"
	srv := httptest.NewServer(NewHTTPHandler(e.c.any()))
	defer srv.Close()
	if st, r := nativeDo(t, srv, "PUT", "/_brief/ndur", `{"settings":{"shards":1,"durability":"async"}}`); st != 200 {
		t.Fatalf("native async create: %d %v", st, r)
	}
	nsh := e.primaryShard(ShardKey{"ndur", 0})
	time.Sleep(1200 * time.Millisecond)
	n0 := nsh.Syncs()
	for i := 0; i < 10; i++ {
		if st, r := nativeDo(t, srv, "PUT", fmt.Sprintf("/_brief/ndur/_doc/x%d", i), `{"v":1}`); st != 201 {
			t.Fatalf("native write: %d %v", st, r)
		}
	}
	if d := nsh.Syncs() - n0; d > 3 {
		t.Fatalf("native async: %d syncs for 10 commits", d)
	}
	if st, _ := nativeDo(t, srv, "PUT", "/_brief/ndur2", `{"settings":{"durability":"sometimes"}}`); st != 400 {
		t.Fatalf("native bad durability: %d, want 400", st)
	}
}
