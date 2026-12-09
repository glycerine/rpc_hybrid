package brief

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glycerine/bleve/v2"
	bsearch "github.com/glycerine/bleve/v2/search"
)

// testCluster: N in-process nodes sharing a MemNetwork, a MemControlPlane
// and a MemMembership.
type testCluster struct {
	t     *testing.T
	net   *MemNetwork
	cp    *MemControlPlane
	mem   *MemMembership
	mu    sync.Mutex
	nodes map[NodeID]*Node
	infos map[NodeID]NodeInfo
	tweak func(*NodeConfig) // per-test config changes, applied in add
}

func clusterNodeConfig(info NodeInfo, c *testCluster) NodeConfig {
	return NodeConfig{
		Info:       info,
		CP:         c.cp,
		Transport:  c.net.Endpoint(info.ID),
		Membership: c.mem.ForNode(info.ID),
		Timing:     fastTiming(),
		Planner:    PlannerConfig{R: 3, MinSpares: 0, DelayedReplacement: 300 * time.Millisecond},
		Poll:       20 * time.Millisecond,
		CtlEvery:   20 * time.Millisecond,
		LeaseDur:   200 * time.Millisecond,
	}
}

func newTestCluster(t *testing.T, ids ...string) *testCluster {
	c := &testCluster{t: t, net: NewMemNetwork(), cp: NewMemControlPlane(), mem: NewMemMembership(),
		nodes: map[NodeID]*Node{}, infos: map[NodeID]NodeInfo{}}
	for i, id := range ids {
		c.add(NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i%3)})
	}
	t.Cleanup(c.close)
	return c
}

func (c *testCluster) add(info NodeInfo) *Node {
	c.mem.SetLive(info.ID, true)
	cfg := clusterNodeConfig(info, c)
	if c.tweak != nil {
		c.tweak(&cfg)
	}
	n, err := StartNode(context.Background(), cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[info.ID], c.infos[info.ID] = n, info
	c.mu.Unlock()
	return n
}

func (c *testCluster) node(id NodeID) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// kill: the node's lease lapses, membership drops it, and it is cut off.
func (c *testCluster) kill(id NodeID) {
	c.mem.SetLive(id, false)
	c.net.Down(id)
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	n.Close()
}

func (c *testCluster) close() {
	c.mu.Lock()
	ns := c.nodes
	c.nodes = map[NodeID]*Node{}
	c.mu.Unlock()
	for _, n := range ns {
		n.Close()
	}
}

func (c *testCluster) any() *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := make([]string, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return c.nodes[ids[0]]
}

func ctx5() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 10*time.Second)
}

func (c *testCluster) createIndex(name string, shards int) {
	c.t.Helper()
	ctx, cancel := ctx5()
	defer cancel()
	if err := c.any().CreateIndex(ctx, IndexSpec{Name: name, Shards: shards}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *testCluster) bulk(index string, reqs ...WriteReq) []WriteResult {
	c.t.Helper()
	ctx, cancel := ctx5()
	defer cancel()
	// as the ES API writes them (fields mapped), unless an op only
	// Node.Bulk does is among them
	write := c.any().WriteDocs
	for _, r := range reqs {
		if r.Op != OpIndex && r.Op != OpCreate && r.Op != OpDelete {
			write = c.any().Bulk
		}
	}
	res, err := write(ctx, index, reqs)
	if err != nil {
		c.t.Fatal(err)
	}
	for i, r := range res {
		if r.Status >= 300 {
			c.t.Fatalf("item %d: %+v", i, r)
		}
	}
	return res
}

func (c *testCluster) search(index string, req *bleve.SearchRequest) *SearchResponse {
	c.t.Helper()
	ctx, cancel := ctx5()
	defer cancel()
	res, err := c.any().Search(ctx, index, req, SearchOptions{WaitIndexed: true})
	if err != nil {
		c.t.Fatal(err)
	}
	return res
}

func docSrc(i int) []byte {
	b, _ := json.Marshal(map[string]any{"title": fmt.Sprintf("doc %d", i), "body": fmt.Sprintf("common w%d", i%7), "n": i})
	return b
}

func TestCluster_CreateIndexBulkSearchGet(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("books", 4)
	var reqs []WriteReq
	for i := 0; i < 100; i++ {
		reqs = append(reqs, WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%03d", i), Source: docSrc(i)})
	}
	res := c.bulk("books", reqs...)
	if len(res) != 100 || res[0].ID != "d000" || res[99].ID != "d099" {
		t.Fatalf("results out of order: %v ... %v", res[0], res[99])
	}
	// every node can coordinate a get
	for _, id := range []string{"a", "b", "c"} {
		ctx, cancel := ctx5()
		d, err := c.node(id).Get(ctx, "books", "d042")
		cancel()
		if err != nil || d == nil || !strings.Contains(string(d.Source), "doc 42") {
			t.Fatalf("get via %s: %+v %v", id, d, err)
		}
	}
	sr := c.search("books", bleve.NewSearchRequest(bleve.NewMatchQuery("common")))
	if sr.Total != 100 || len(sr.Hits) != 10 {
		t.Fatalf("total %d hits %d", sr.Total, len(sr.Hits))
	}
	if sr.Hits[0].Source == nil {
		t.Fatal("fetch phase did not attach _source")
	}
	if sr.Shards.Total != 4 || sr.Shards.Successful != 4 {
		t.Fatalf("shards %+v", sr.Shards)
	}
	// every shard has three replicas, one per copyset member
	st := c.any().Status(context.Background())
	if len(st.Copysets) != 1 || len(st.Copysets[0].Members) != 3 {
		t.Fatalf("copysets %+v", st.Copysets)
	}
}

func TestCluster_IndexLifecycleErrors(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	ctx, cancel := ctx5()
	defer cancel()
	n := c.any()
	if err := n.CreateIndex(ctx, IndexSpec{Name: "Bad"}); err == nil {
		t.Fatal("bad name accepted")
	}
	if err := n.CreateIndex(ctx, IndexSpec{Name: "x", Shards: 3}); err == nil {
		t.Fatal("non power of two accepted")
	}
	c.createIndex("x", 2)
	if err := n.CreateIndex(ctx, IndexSpec{Name: "x", Shards: 2}); err == nil {
		t.Fatal("duplicate accepted")
	}
	if _, err := n.Bulk(ctx, "nope", []WriteReq{idx("a")}); err == nil {
		t.Fatal("write to missing index accepted")
	}
	if err := n.DeleteIndex(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	if len(n.Indexes()) != 0 {
		t.Fatal("index still listed")
	}
	// name can be reused after delete
	c.createIndex("x", 1)
	c.bulk("x", idx("one", "t", "v"))
}

// Kill a primary: the controller fails over; no acknowledged write is lost.
func TestCluster_NodeFailureFailoverNoAckedLoss(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("logs", 2)
	var acked []string
	for i := 0; i < 30; i++ {
		id := fmt.Sprintf("pre%d", i)
		c.bulk("logs", WriteReq{Op: OpIndex, ID: id, Source: docSrc(i)})
		acked = append(acked, id)
	}
	c.kill("a")
	for i := 0; i < 30; i++ {
		id := fmt.Sprintf("post%d", i)
		c.bulk("logs", WriteReq{Op: OpIndex, ID: id, Source: docSrc(i)})
		acked = append(acked, id)
	}
	for _, id := range acked {
		ctx, cancel := ctx5()
		d, err := c.any().Get(ctx, "logs", id)
		cancel()
		if err != nil || d == nil {
			t.Fatalf("acked %s lost: %v", id, err)
		}
	}
	sr := c.search("logs", bleve.NewSearchRequest(bleve.NewMatchAllQuery()))
	if sr.Total != 60 {
		t.Fatalf("search total %d", sr.Total)
	}
}

// With a spare available, a dead member is replaced after the delay and
// the copyset returns to three in-sync replicas.
func TestCluster_ReplacementRestoresThreeReplicas(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("logs", 2)
	for i := 0; i < 20; i++ {
		c.bulk("logs", WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%d", i), Source: docSrc(i)})
	}
	c.add(NodeInfo{ID: "d", Domain: "rack0"}) // same domain as a
	c.kill("a")
	eventually(t, "d replaces a and is in sync for both shards", func() bool {
		st := c.any().Status(context.Background())
		if len(st.Copysets) != 1 {
			return false
		}
		cs := st.Copysets[0]
		if !cs.HasMember("d") || cs.HasMember("a") {
			return false
		}
		for _, cfg := range cs.Shards {
			if len(cfg.InSync) != 3 {
				return false
			}
		}
		return cs.State == CopysetHealthy
	})
	ctx, cancel := ctx5()
	defer cancel()
	d, err := c.node("d").getLocal("logs", "d7")
	if err != nil || d == nil {
		t.Fatalf("replacement lacks data: %v", err)
	}
	_ = ctx
}

// Three new nodes form a second copyset; new indexes use it.
func TestCluster_NewNodesFormNewCopyset(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("one", 1)
	c.add(NodeInfo{ID: "d", Domain: "rack0"})
	c.add(NodeInfo{ID: "e", Domain: "rack1"})
	c.add(NodeInfo{ID: "f", Domain: "rack2"})
	eventually(t, "second copyset", func() bool { return len(c.any().Status(context.Background()).Copysets) == 2 })
	c.createIndex("two", 1)
	st := c.any().Status(context.Background())
	byIdx := map[string]string{}
	for _, cs := range st.Copysets {
		for k := range cs.Shards {
			byIdx[k] = cs.ID
		}
	}
	if byIdx["one/0"] == byIdx["two/0"] {
		t.Fatalf("new index not placed on the empty copyset: %v", byIdx)
	}
	c.bulk("two", idx("x", "t", "v"))
}

// Ingest must not write to the control plane (Tube) at all.
func TestCluster_ControlPlaneQuietUnderIngest(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("logs", 4)
	time.Sleep(100 * time.Millisecond) // let placement settle
	before := c.cp.Writes() - c.leaseWrites()
	var reqs []WriteReq
	for i := 0; i < 2000; i++ {
		reqs = append(reqs, WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%d", i), Source: docSrc(i)})
	}
	for i := 0; i < len(reqs); i += 500 {
		c.bulk("logs", reqs[i:i+500]...)
	}
	after := c.cp.Writes() - c.leaseWrites()
	if after != before {
		t.Fatalf("ingest wrote to the control plane: %d non-lease writes", after-before)
	}
}

func (c *testCluster) leaseWrites() int64 { return c.cp.KeyWrites(TableCtl, KeyLeader) }

// Distributed search results (pagination, sort, facets) equal those of one
// local bleve index holding the same documents.
func TestCluster_SearchMatchesSingleIndexOracle(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("o", 8)
	oracle, err := bleve.NewUsing("", mustMapping(t), "scorch", "scorch", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer oracle.Close()
	var reqs []WriteReq
	for i := 0; i < 200; i++ {
		src := docSrc(i)
		reqs = append(reqs, WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%03d", i), Source: src})
		var m map[string]any
		json.Unmarshal(src, &m)
		oracle.Index(fmt.Sprintf("d%03d", i), m)
	}
	c.bulk("o", reqs...)
	check := func(name string, mk func() *bleve.SearchRequest) {
		got := c.search("o", mk())
		want, err := oracle.Search(mk())
		if err != nil {
			t.Fatal(err)
		}
		if got.Total != want.Total {
			t.Fatalf("%s: total %d want %d", name, got.Total, want.Total)
		}
		var g, w []string
		for _, h := range got.Hits {
			g = append(g, h.ID)
		}
		for _, h := range want.Hits {
			w = append(w, h.ID)
		}
		if fmt.Sprint(g) != fmt.Sprint(w) {
			t.Fatalf("%s:\n got %v\nwant %v", name, g, w)
		}
		for fname, wf := range want.Facets {
			gf := got.Facets[fname]
			if gf == nil || gf.Total != wf.Total || facetTerms(gf) != facetTerms(wf) {
				t.Fatalf("%s facet %s: got %+v want %+v", name, fname, gf, wf)
			}
		}
	}
	check("sort by n desc, page 3", func() *bleve.SearchRequest {
		r := bleve.NewSearchRequestOptions(bleve.NewMatchQuery("common"), 7, 14, false)
		r.SortBy([]string{"-n"})
		return r
	})
	check("sort by id, facets", func() *bleve.SearchRequest {
		r := bleve.NewSearchRequestOptions(bleve.NewMatchAllQuery(), 20, 0, false)
		r.SortBy([]string{"_id"})
		r.AddFacet("words", bleve.NewFacetRequest("body", 5))
		return r
	})
	check("query string, sort title", func() *bleve.SearchRequest {
		r := bleve.NewSearchRequestOptions(bleve.NewQueryStringQuery("body:w3 body:w4"), 50, 0, false)
		r.SortBy([]string{"title", "_id"})
		return r
	})
}

func mustMapping(t *testing.T) *bleveMapping {
	m, err := buildMapping(nil)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestCluster_DeleteDocAndRealtimeGet(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("k", 2)
	c.bulk("k", idx("x", "t", "v1"))
	c.bulk("k", WriteReq{Op: OpUpdate, ID: "x", Source: []byte(`{"u":1}`)})
	ctx, cancel := ctx5()
	defer cancel()
	d, _ := c.any().Get(ctx, "k", "x")
	if d == nil || !strings.Contains(string(d.Source), `"u":1`) || d.Version != 2 {
		t.Fatalf("%+v", d)
	}
	c.bulk("k", del("x"))
	if d, _ := c.any().Get(ctx, "k", "x"); d != nil {
		t.Fatal("deleted doc still visible")
	}
}

// Read-your-writes: a search with the write's seqnos sees the write.
func TestCluster_SearchSeesOwnWrites(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("r", 2)
	for i := 0; i < 20; i++ {
		c.bulk("r", WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%d", i), Source: []byte(fmt.Sprintf(`{"t":"fresh%d"}`, i))})
		sr := c.search("r", bleve.NewSearchRequest(bleve.NewMatchQuery(fmt.Sprintf("fresh%d", i))))
		if sr.Total != 1 {
			t.Fatalf("write %d not visible to a following search", i)
		}
	}
}

func facetTerms(f *bsearch.FacetResult) string {
	var b strings.Builder
	for _, t := range f.Terms.Terms() {
		fmt.Fprintf(&b, "%s:%d ", t.Term, t.Count)
	}
	return b.String()
}
