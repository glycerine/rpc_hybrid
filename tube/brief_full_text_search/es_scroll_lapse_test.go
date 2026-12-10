package brief

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// lapsingMembership is a node's membership whose lease a test can end
// for a while, the node staying in the live set: what a node sees when
// it is starved of CPU between two renewals.
type lapsingMembership struct {
	Membership
	lapsed *atomic.Bool
}

func (m *lapsingMembership) LeaseValid() bool {
	return !m.lapsed.Load() && m.Membership.LeaseValid()
}

// A scroll's cursors and a point in time are on the nodes that opened
// them, and a page is asked of those nodes and no other. A node that
// does not serve reads at that moment (a primary without read authority
// between two heartbeats) answered "replica needs resync for this term",
// and the page failed with 503, though the node serves reads again a
// heartbeat later and its cursor is as it was. TestES_ScrollPaged failed
// so under the race detector on a loaded machine. A read of any copy
// waits such a moment out (readCall); so does a read of one node.
func TestES_PinnedReadOutlastsAMomentWithoutReadAuthority(t *testing.T) {
	ids := []string{"a", "b", "c"}
	lapsed := map[NodeID]*atomic.Bool{}
	for _, id := range ids {
		lapsed[id] = &atomic.Bool{}
	}
	c := newTestCluster(t)
	c.tweak = func(cfg *NodeConfig) {
		cfg.Membership = &lapsingMembership{Membership: cfg.Membership, lapsed: lapsed[cfg.Info.ID]}
		cfg.Timing.ReadWait = time.Minute
	}
	for i, id := range ids {
		c.add(NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i)})
	}
	srv := httptest.NewServer(NewESHandler(c.any(), ESConfig{}))
	t.Cleanup(srv.Close)
	e := &esClient{t: t, base: srv.URL, c: c, os: true}
	// lapse ends every node's lease for a moment
	lapse := func() {
		for _, b := range lapsed {
			b.Store(true)
		}
		time.AfterFunc(300*time.Millisecond, func() {
			for _, b := range lapsed {
				b.Store(false)
			}
		})
	}

	e.must(200, "PUT", "/lapse", `{"settings":{"number_of_shards":2},"mappings":{"properties":{"n":{"type":"integer"}}}}`)
	var bulk strings.Builder
	for i := 0; i < 200; i++ {
		fmt.Fprintf(&bulk, "{\"index\":{\"_index\":\"lapse\",\"_id\":\"d%03d\"}}\n{\"n\":%d}\n", i, i)
	}
	e.must(200, "POST", "/_bulk?refresh=true", bulk.String())
	hits := func(r map[string]any) int { return len(r["hits"].(map[string]any)["hits"].([]any)) }

	r := e.must(200, "POST", "/lapse/_search?scroll=1m", `{"size":50,"sort":["n"]}`)
	if hits(r) != 50 {
		t.Fatalf("first page: %d hits", hits(r))
	}
	lapse()
	r = e.must(200, "POST", "/_search/scroll", fmt.Sprintf(`{"scroll":"1m","scroll_id":%q}`, r["_scroll_id"]))
	if hits(r) != 50 {
		t.Fatalf("the page asked for while no node had read authority: %d hits, want 50", hits(r))
	}

	pit, _ := e.must(200, "POST", "/lapse/_search/point_in_time?keep_alive=1m", "")["pit_id"].(string)
	if pit == "" {
		t.Fatal("no pit_id")
	}
	lapse()
	r = e.must(200, "POST", "/_search", fmt.Sprintf(`{"size":10,"sort":["n"],"pit":{"id":%q,"keep_alive":"1m"}}`, pit))
	if hits(r) != 10 {
		t.Fatalf("the search of a point in time while no node had read authority: %d hits, want 10", hits(r))
	}
}
