package brief

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/blevesearch/bleve/v2"
)

// Cluster chaos test drive (DETAILED_DESIGN §13.8).
//
// Five on-disk nodes, R=3, continuous ingest from several writers through
// random coordinators, while a nemesis kills and restarts nodes, cuts
// links, isolates nodes, makes zombies (cut off from Tube and the data
// plane but still running) and drops calls. After the nemesis stops and
// everything heals, the checker requires:
//   - every acknowledged write is readable (no acked loss);
//   - each hot key holds a value at least as new as its last acked write;
//   - every in-sync replica of a shard holds identical documents;
//   - search over the index sees exactly the documents the primaries hold.
//
// BRIEF_CHAOS_SEED replays a run; BRIEF_CHAOS_SECS lengthens it.

type chaosCluster struct {
	*testCluster
	root string
	down map[NodeID]bool
	// each node's loopback jsync server: on-disk shards are copied as
	// files. File pushes do not cross the in-memory network, so its
	// faults reach a copy through the copy's begin, status and end calls.
	files map[NodeID]*RPCTransport
}

func newChaosCluster(t *testing.T, ids ...string) *chaosCluster {
	c := &chaosCluster{testCluster: &testCluster{t: t, net: NewMemNetwork(), cp: NewMemControlPlane(),
		mem: NewMemMembership(), nodes: map[NodeID]*Node{}, infos: map[NodeID]NodeInfo{}},
		root: t.TempDir(), down: map[NodeID]bool{}, files: map[NodeID]*RPCTransport{}}
	t.Cleanup(func() {
		c.close()
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, tr := range c.files {
			tr.Close()
		}
	})
	for i, id := range ids {
		c.infos[id] = NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i%3)}
		c.start(id)
	}
	return c
}

func (c *chaosCluster) start(id NodeID) {
	c.net.Up(id)
	c.mem.SetLive(id, true)
	cfg := clusterNodeConfig(c.infos[id], c.testCluster)
	cfg.DataDir = filepath.Join(c.root, id)
	cfg.Planner.DelayedReplacement = 400 * time.Millisecond
	tr, addr, err := ListenRPCTransport(id, "127.0.0.1:0", testRPCConfig())
	if err != nil {
		c.t.Fatal(err)
	}
	if cfg.Files, err = NewRPCFileSync(tr); err != nil {
		c.t.Fatal(err)
	}
	cfg.Info.Addr = addr.String()
	n, err := StartNode(context.Background(), cfg)
	if err != nil {
		tr.Close()
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.files[id] = tr
	c.nodes[id] = n
	delete(c.down, id)
	c.mu.Unlock()
}

func (c *chaosCluster) stop(id NodeID) {
	c.mem.SetLive(id, false)
	c.net.Down(id)
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.down[id] = true
	tr := c.files[id]
	delete(c.files, id)
	c.mu.Unlock()
	n.Close()
	tr.Close()
}

func (c *chaosCluster) running() []NodeID {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []NodeID
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

type chaosLedger struct {
	mu        sync.Mutex
	acked     map[string]bool // unique ids acked
	hotAcked  map[string]int  // hot key -> last acked value
	hotTried  map[string]int  // hot key -> highest value attempted
	ackCount  int
	failCount int
}

func chaosSecs() time.Duration {
	if s, err := strconv.Atoi(os.Getenv("BRIEF_CHAOS_SECS")); err == nil && s > 0 {
		return time.Duration(s) * time.Second
	}
	return 4 * time.Second
}

func TestChaos_NoAckedWriteLost(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test drive; skipped with -short")
	}
	seed := time.Now().UnixNano()
	if s, err := strconv.ParseInt(os.Getenv("BRIEF_CHAOS_SEED"), 10, 64); err == nil {
		seed = s
	}
	t.Logf("BRIEF_CHAOS_SEED=%d", seed)
	ids := []string{"a", "b", "c", "d", "e"}
	c := newChaosCluster(t, ids...)
	{
		ctx, cancel := ctx5()
		if err := c.node("a").CreateIndex(ctx, IndexSpec{Name: "chaos", Shards: 4}); err != nil {
			t.Fatal(err)
		}
		cancel()
	}
	L := &chaosLedger{acked: map[string]bool{}, hotAcked: map[string]int{}, hotTried: map[string]int{}}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed + int64(w) + 1))
			hotVal := 0
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				run := c.running()
				if len(run) == 0 {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				n := c.node(run[rng.Intn(len(run))])
				if n == nil {
					continue
				}
				var reqs []WriteReq
				var hot string
				for k := 0; k < 1+rng.Intn(4); k++ {
					id := fmt.Sprintf("u-%d-%06d-%d", w, i, k)
					reqs = append(reqs, WriteReq{Op: OpIndex, ID: id, Source: []byte(fmt.Sprintf(`{"w":%d,"body":"chaos doc %s"}`, w, id))})
				}
				if rng.Intn(3) == 0 {
					hotVal++
					hot = fmt.Sprintf("h-%d-%d", w, rng.Intn(3))
					reqs = append(reqs, WriteReq{Op: OpIndex, ID: hot, Source: []byte(fmt.Sprintf(`{"w":%d,"v":%d,"body":"hot"}`, w, hotVal))})
					L.mu.Lock()
					L.hotTried[hot] = max(L.hotTried[hot], hotVal)
					L.mu.Unlock()
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				res, err := n.Bulk(ctx, "chaos", reqs)
				cancel()
				L.mu.Lock()
				for j, r := range res {
					if err == nil && r.Status >= 200 && r.Status < 300 {
						L.ackCount++
						if reqs[j].ID == hot {
							L.hotAcked[hot] = max(L.hotAcked[hot], hotVal)
						} else {
							L.acked[reqs[j].ID] = true
						}
					} else {
						L.failCount++
					}
				}
				if err != nil || len(res) == 0 {
					L.failCount += len(reqs)
				}
				L.mu.Unlock()
			}
		}(w)
	}

	// the nemesis
	rng := rand.New(rand.NewSource(seed))
	deadline := time.Now().Add(chaosSecs())
	var log []string
	note := func(f string, a ...any) {
		log = append(log, fmt.Sprintf("%6dms "+f, append([]any{time.Until(deadline).Milliseconds()}, a...)...))
	}
	for time.Now().Before(deadline) {
		time.Sleep(time.Duration(80+rng.Intn(150)) * time.Millisecond)
		c.mu.Lock()
		nDown := len(c.down)
		var downIDs []NodeID
		for id := range c.down {
			downIDs = append(downIDs, id)
		}
		c.mu.Unlock()
		sort.Strings(downIDs)
		run := c.running()
		victim := ids[rng.Intn(len(ids))]
		switch op := rng.Intn(10); {
		case op < 2 && nDown < 2 && len(run) > 3:
			v := run[rng.Intn(len(run))]
			note("kill %s", v)
			c.stop(v)
		case op < 4 && nDown > 0:
			v := downIDs[rng.Intn(len(downIDs))]
			note("restart %s", v)
			c.start(v)
		case op < 5:
			a, b := ids[rng.Intn(len(ids))], ids[rng.Intn(len(ids))]
			if a != b {
				note("cut %s-%s", a, b)
				c.net.Partition(a, b)
			}
		case op < 6:
			note("isolate %s (data plane only)", victim)
			c.net.Isolate(victim)
		case op < 7 && !c.down[victim]:
			note("zombie %s (cut from Tube and data plane, still running)", victim)
			c.mem.SetLive(victim, false)
			c.net.Isolate(victim)
		case op < 8:
			a, b := ids[rng.Intn(len(ids))], ids[rng.Intn(len(ids))]
			if a != b {
				note("drop 30%% %s-%s", a, b)
				c.net.SetDrop(a, b, 0.3)
			}
		default:
			note("heal")
			c.net.Heal()
			for _, id := range c.running() {
				c.mem.SetLive(id, true)
			}
		}
	}
	close(stop)
	wg.Wait()
	note("final heal")
	c.net.Heal()
	c.mu.Lock()
	var downIDs []NodeID
	for id := range c.down {
		downIDs = append(downIDs, id)
	}
	c.mu.Unlock()
	for _, id := range downIDs {
		c.start(id)
	}
	for _, id := range c.running() {
		c.mem.SetLive(id, true)
	}
	defer func() {
		if t.Failed() {
			for _, l := range log {
				t.Log(l)
			}
		}
	}()
	t.Logf("%d writes acked, %d failed or unknown; %d nemesis actions", L.ackCount, L.failCount, len(log))
	if L.ackCount == 0 {
		t.Fatal("nothing was acknowledged")
	}

	// convergence: every shard fully in sync
	eventuallyFor(t, 30*time.Second, "all shards fully in sync", func() bool {
		h := c.node("a").Health(context.Background())
		return h.Status == "green" && h.UnderReplicas == 0 && h.ActiveShards == 4
	})

	// 1. no acked loss
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	coord := c.node("a")
	for id := range L.acked {
		d, err := coord.Get(ctx, "chaos", id)
		if err != nil || d == nil {
			t.Fatalf("acked write %s lost: %v", id, err)
		}
	}
	// 2. hot keys at least as new as the last ack, never newer than tried
	for k, v := range L.hotAcked {
		d, err := coord.Get(ctx, "chaos", k)
		if err != nil || d == nil {
			t.Fatalf("hot key %s lost: %v", k, err)
		}
		var src struct{ V int }
		json.Unmarshal(d.Source, &src)
		if src.V < v || src.V > L.hotTried[k] {
			t.Fatalf("hot key %s = %d; last acked %d, highest tried %d", k, src.V, v, L.hotTried[k])
		}
	}
	// 3. in-sync replicas agree
	st := coord.Status(ctx)
	total := 0
	for _, cs := range st.Copysets {
		for key, cfg := range cs.Shards {
			var sk ShardKey
			fmt.Sscanf(key, "chaos/%d", &sk.Shard)
			sk.Index = "chaos"
			// the config is re-read on every check: while replicas
			// converge, a lagging member can be dropped and copied back,
			// or the primary move, and the snapshot taken above would
			// then name members that can never agree
			converged := func() bool {
				cur := coord.Status(ctx)
				for _, cs2 := range cur.Copysets {
					if c2 := cs2.Shards[key]; c2 != nil {
						cfg = c2
					}
				}
				lcp := uint64(0)
				for i, m := range cfg.InSync {
					n := c.node(m)
					if n == nil || n.local(sk) == nil {
						return false
					}
					l := n.local(sk).sh.Meta().LCP
					if i > 0 && l != lcp {
						return false
					}
					lcp = l
				}
				return true
			}
			deadline := time.Now().Add(30 * time.Second)
			for !converged() {
				if time.Now().After(deadline) {
					t.Logf("%s config: primary %s term %d in-sync %v", key, cfg.Primary, cfg.Term, cfg.InSync)
					for _, id := range ids {
						if n := c.node(id); n != nil {
							for _, rs := range n.LocalStatus() {
								if rs.Shard == key {
									t.Logf("  %s: %+v", id, rs)
								}
							}
						}
					}
					t.Fatalf("timed out after 30s waiting for: replicas of %s converge", key)
				}
				time.Sleep(20 * time.Millisecond)
			}
			want := docRecs(t, c.node(cfg.Primary).local(sk).sh)
			for _, m := range cfg.InSync {
				if m == cfg.Primary {
					continue
				}
				got := docRecs(t, c.node(m).local(sk).sh)
				if len(got) != len(want) {
					t.Fatalf("%s: replica %s has %d docs, primary %s %d", key, m, len(got), cfg.Primary, len(want))
				}
				for id, w := range want {
					if g, ok := got[id]; !ok || g.Seq != w.Seq || string(g.Source) != string(w.Source) {
						t.Fatalf("%s: replica %s differs from the primary on %s", key, m, id)
					}
				}
			}
			total += len(want)
		}
	}
	// 4. search sees exactly the primaries' documents
	req := bleve.NewSearchRequest(bleve.NewMatchAllQuery())
	req.Size = 0
	res, err := coord.Search(ctx, "chaos", req, SearchOptions{WaitIndexed: true})
	if err != nil {
		t.Fatal(err)
	}
	if int(res.Total) != total {
		t.Fatalf("search total %d, primaries hold %d", res.Total, total)
	}
	if total < len(L.acked) {
		t.Fatalf("primaries hold %d docs, fewer than %d acked unique ids", total, len(L.acked))
	}
}
