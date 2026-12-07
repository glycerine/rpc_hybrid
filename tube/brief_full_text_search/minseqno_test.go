package brief

import (
	"fmt"
	"net/http/httptest"
	"testing"
	"time"
)

// TestNative_MinSeqNoReadsYourWrites (ARCHITECTURE §8): a write's response
// names its shard and seqno; a search passing min_seqno=<shard>:<seqno>
// waits (bounded by the request) until that shard's index has passed it,
// even with refresh=false. Here the search asks for the seqno after the
// first write's, so it must wait for the second write, made 300 ms later,
// and then see both documents.
func TestNative_MinSeqNoReadsYourWrites(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	srv := httptest.NewServer(NewHTTPHandler(c.any()))
	defer srv.Close()
	if s, r := nativeDo(t, srv, "PUT", "/_brief/ryw", `{"settings":{"shards":1}}`); s != 200 {
		t.Fatalf("create: %d %v", s, r)
	}
	s, r := nativeDo(t, srv, "PUT", "/_brief/ryw/_doc/one", `{"t":"alpha"}`)
	if s != 201 {
		t.Fatalf("write: %d %v", s, r)
	}
	shard, ok1 := numVal(r["_shard"])
	seq, ok2 := numVal(r["_seq_no"])
	if !ok1 || !ok2 || shard != 0 || seq < 1 {
		t.Fatalf("write response lacks _shard/_seq_no: %v", r)
	}
	type res struct {
		s int
		r map[string]any
	}
	got := make(chan res, 1)
	go func() {
		s, r := nativeDo(t, srv, "GET", fmt.Sprintf("/_brief/ryw/_search?refresh=false&min_seqno=0:%d", int(seq)+1), `{"query":{"match_all":{}}}`)
		got <- res{s, r}
	}()
	select {
	case g := <-got:
		t.Fatalf("search with min_seqno above the shard's LCP did not wait: %d %v", g.s, g.r)
	case <-time.After(300 * time.Millisecond):
	}
	if s, r := nativeDo(t, srv, "PUT", "/_brief/ryw/_doc/two", `{"t":"beta"}`); s != 201 {
		t.Fatalf("second write: %d %v", s, r)
	}
	select {
	case g := <-got:
		if g.s != 200 || get(g.r, "hits.total") != float64(2) {
			t.Fatalf("search after the second write: %d %v", g.s, g.r)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("search never returned")
	}
	// a malformed min_seqno is a 400
	if s, _ := nativeDo(t, srv, "GET", "/_brief/ryw/_search?min_seqno=zero", `{"query":{"match_all":{}}}`); s != 400 {
		t.Fatalf("bad min_seqno: %d", s)
	}
}
