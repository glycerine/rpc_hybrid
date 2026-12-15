package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"context"
	"fmt"
	"slices"
	"testing"
)

// TestES_PitSeesEveryAckedWrite: a point in time opened after a write is
// acknowledged contains it. A PIT taken at the primary's GCP could miss
// it: the GCP may lag acked ops (it trails the replicas' acks, and after a
// failover the new primary's GCP lags ops the old one acked). BriefSnapshot
// config OpenAtGCP shows the same loss for snapshots; a PIT opens at the
// LCP instead.
func TestES_PitSeesEveryAckedWrite(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/p", `{"settings":{"number_of_shards":2}}`)
	for i := 0; i < 40; i++ {
		e.must(201, "PUT", fmt.Sprintf("/p/_doc/d%d", i), `{"n":1}`)
		id := get(e.must(200, "POST", "/p/_pit?keep_alive=1m", ""), "id").(string)
		r := e.must(200, "POST", "/_search", `{"size":0,"track_total_hits":true,"pit":{"id":"`+id+`"}}`)
		if got := get(r, "hits.total.value"); got != float64(i+1) {
			t.Fatalf("PIT after %d acked writes sees %v", i+1, got)
		}
		e.must(200, "DELETE", "/_pit", `{"id":"`+id+`"}`)
	}
}

// TestES_PitAfterFailoverSeesAckedWrite: right after a failover the new
// primary's GCP can lag the last write the old primary acknowledged
// (backups learn the GCP from the next frame). A PIT opened on the new
// primary must still contain that write.
func TestES_PitAfterFailoverSeesAckedWrite(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("first"))
	h.mustWrite("a", idx("last"))
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	eventually(t, "b is primary, with read authority", func() bool {
		_, p := h.reps["b"].currentTerm()
		return p && h.reps["b"].ServesReads()
	})
	n := &Node{}
	lr := &localReplica{rep: h.reps["b"], sh: h.shards["b"], uuid: "u1"}
	r, err := esPitShard(context.Background(), n, lr, &ESPitRPC{Shard: h.key, Open: true, TTLms: 60000})
	if err != nil {
		t.Fatal(err)
	}
	docs, err := pitDocs(sess, n, lr, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, d := range docs {
		ids = append(ids, d.ID)
	}
	if !slices.Contains(ids, "last") || !slices.Contains(ids, "first") {
		m := h.shards["b"].Meta()
		t.Fatalf("PIT on the new primary has %v (GCP %d, LCP %d): an acked write is missing", ids, m.GCP, m.LCP)
	}
}
