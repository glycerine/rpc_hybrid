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
	// bulk does (an update) is among them
	write := c.any().WriteDocs
	for _, r := range reqs {
		if r.Op != OpIndex && r.Op != OpCreate && r.Op != OpDelete {
			write = c.any().bulk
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
	sr := c.search("books", `{"query":{"match":{"body":"common"}}}`)
	if sr.Total != 100 || len(sr.Hits) != 10 {
		t.Fatalf("total %d hits %d", sr.Total, len(sr.Hits))
	}
	if sr.Hits[0]["_source"] == nil {
		t.Fatal("fetch phase did not attach _source")
	}
	if num(m2(sr.Raw, "_shards", "total")) != 4 || num(m2(sr.Raw, "_shards", "successful")) != 4 {
		t.Fatalf("shards %v", sr.Raw["_shards"])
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
	if _, err := n.WriteDocs(ctx, "nope", []WriteReq{idx("a")}); err == nil {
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
	sr := c.search("logs", `{"query":{"match_all":{}},"size":0}`)
	if sr.Total != 60 {
		t.Fatalf("search total %d", sr.Total)
	}
}

// With a spare available, a dead member is replaced after the delay and
// the copyset returns to three in-sync replicas.
func TestCluster_ReplacementRestoresThreeReplicas(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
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
	d, err := c.node("d").getLocal(sess, "logs", "d7")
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

// Ingest must not write to the control plane (Tube) at all, once its
// fields are mapped.
func TestCluster_ControlPlaneQuietUnderIngest(t *testing.T) {
	// Ingest is quiet while no backup is dropped. With the 150ms the
	// failover tests give a backup to answer (fastTiming), a machine
	// loaded enough has backups dropped, and each drop is a write to the
	// control plane: under the race detector, with twenty copies of
	// this test at once, every run failed so. This test is not about
	// failure, so its backups get a served cluster's time to answer.
	c := newTestCluster(t)
	c.tweak = func(cfg *NodeConfig) { cfg.Timing.ReplicaTimeout = DefaultTiming().ReplicaTimeout }
	for i, id := range []string{"a", "b", "c"} {
		c.add(NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i)})
	}
	c.createIndex("logs", 4)
	// the first document maps the fields (an ES mapping update, once)
	c.bulk("logs", WriteReq{Op: OpIndex, ID: "first", Source: docSrc(0)})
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

// Distributed search results (pagination, sort, aggregations) equal
// those of one shard holding the same documents.
func TestCluster_SearchMatchesSingleIndexOracle(t *testing.T) {
	e := newOS(t, "a", "b", "c")
	e.must(200, "PUT", "/o", `{"settings":{"number_of_shards":8}}`)
	e.must(200, "PUT", "/oracle", `{"settings":{"number_of_shards":1}}`)
	var b strings.Builder
	for i := 0; i < 200; i++ {
		fmt.Fprintf(&b, "{\"index\":{\"_id\":\"d%03d\"}}\n%s\n", i, docSrc(i))
	}
	for _, ix := range []string{"o", "oracle"} {
		e.must(200, "POST", "/"+ix+"/_bulk?refresh=true", b.String())
	}
	check := func(name, body string) {
		t.Helper()
		got := e.must(200, "POST", "/o/_search", body)
		want := e.must(200, "POST", "/oracle/_search", body)
		ids := func(m map[string]any) string {
			var out []string
			for _, h := range m["hits"].(map[string]any)["hits"].([]any) {
				out = append(out, h.(map[string]any)["_id"].(string))
			}
			return strings.Join(out, ",")
		}
		if g, w := fmt.Sprint(m2(got, "hits", "total")), fmt.Sprint(m2(want, "hits", "total")); g != w {
			t.Fatalf("%s: total %s want %s", name, g, w)
		}
		if g, w := ids(got), ids(want); g != w {
			t.Fatalf("%s:\n got %v\nwant %v", name, g, w)
		}
		if g, w := fmt.Sprint(got["aggregations"]), fmt.Sprint(want["aggregations"]); g != w {
			t.Fatalf("%s aggregations:\n got %s\nwant %s", name, g, w)
		}
	}
	check("sort by n desc, page 3", `{"query":{"match":{"body":"common"}},"from":14,"size":7,"sort":[{"n":"desc"}]}`)
	check("sort by id, aggregations", `{"query":{"match_all":{}},"size":20,"sort":["_id"],"aggs":{"words":{"terms":{"field":"body.keyword","size":5}},"n":{"stats":{"field":"n"}}}}`)
	check("query string, sort title", `{"query":{"query_string":{"query":"body:w3 body:w4"}},"size":50,"sort":[{"title.keyword":"asc"},"_id"]}`)
}

// m2 is m[a][b].
func m2(m map[string]any, a, b string) any {
	x, _ := m[a].(map[string]any)
	return x[b]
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

// Read-your-writes: a search after a write sees it.
func TestCluster_SearchSeesOwnWrites(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("r", 2)
	for i := 0; i < 20; i++ {
		c.bulk("r", WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%d", i), Source: []byte(fmt.Sprintf(`{"t":"fresh%d"}`, i))})
		sr := c.search("r", fmt.Sprintf(`{"query":{"match":{"t":"fresh%d"}}}`, i))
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
