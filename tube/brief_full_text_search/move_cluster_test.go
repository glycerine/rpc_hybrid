package brief

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blevesearch/bleve/v2"
)

// Cluster-level shard moves (DETAILED_DESIGN §19.6, tests 6-8): real
// nodes on the in-memory network, with a writer that keeps acking writes
// while placement changes underneath it.

// ackingWriter indexes docs until stopped, remembering what was acked.
type ackingWriter struct {
	c     *testCluster
	index string
	stop  chan struct{}
	once  sync.Once
	wg    sync.WaitGroup
	mu    sync.Mutex
	acked []string
	fails atomic.Int64
}

func startWriter(c *testCluster, index string) *ackingWriter {
	w := &ackingWriter{c: c, index: index, stop: make(chan struct{})}
	c.t.Cleanup(func() { w.once.Do(func() { close(w.stop) }); w.wg.Wait() }) // before the cluster closes
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		for i := 0; ; i++ {
			select {
			case <-w.stop:
				return
			default:
			}
			id := fmt.Sprintf("w%d", i)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			res, err := w.c.any().Bulk(ctx, index, []WriteReq{{Op: OpIndex, ID: id, Source: docSrc(i)}})
			cancel()
			if err == nil && len(res) == 1 && res[0].Status < 300 {
				w.mu.Lock()
				w.acked = append(w.acked, id)
				w.mu.Unlock()
			} else {
				w.fails.Add(1)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	return w
}

func (w *ackingWriter) finish() []string {
	w.once.Do(func() { close(w.stop) })
	w.wg.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.acked...)
}

// requireAllAcked: every acked doc is readable and search counts them all.
// A failed write may still have been applied (ErrOutcomeUnknown: the
// primary applied it, then lost primaryship to a move before its backups
// acked), so search may count up to maybe more than were acked.
func (c *testCluster) requireAllAcked(index string, acked []string, maybe int64) {
	c.t.Helper()
	for _, id := range acked {
		ctx, cancel := ctx5()
		d, err := c.any().Get(ctx, index, id)
		cancel()
		if err != nil || d == nil {
			c.t.Fatalf("acked %s lost: %v", id, err)
		}
	}
	sr := c.search(index, bleve.NewSearchRequest(bleve.NewMatchAllQuery()))
	if int(sr.Total) < len(acked) || int64(sr.Total) > int64(len(acked))+maybe {
		c.t.Fatalf("search total %d, acked %d, failed %d", sr.Total, len(acked), maybe)
	}
}

// settled: no move in progress, every config fully in sync and healthy.
func settled(st *ClusterStatus) bool {
	for _, cs := range st.Copysets {
		if cs.State == CopysetRetired {
			continue
		}
		if cs.State != CopysetHealthy {
			return false
		}
		for _, cfg := range cs.Shards {
			if cfg.Moving != nil || len(cfg.InSync) != len(cs.Members) {
				return false
			}
		}
	}
	return true
}

func hosts(n *Node) map[string]bool {
	r := map[string]bool{}
	for _, s := range n.LocalStatus() {
		r[s.Shard] = true
	}
	return r
}

func TestCluster_MoveUnderLoad(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("logs", 4)
	w := startWriter(c, "logs")
	time.Sleep(100 * time.Millisecond)
	c.add(NodeInfo{ID: "d", Domain: "rack0"})
	c.add(NodeInfo{ID: "e", Domain: "rack1"})
	c.add(NodeInfo{ID: "f", Domain: "rack2"})
	eventuallyFor(t, 30*time.Second, "two shards moved to the new copyset", func() bool {
		st := c.any().Status(context.Background())
		if len(st.Copysets) != 2 || !settled(st) {
			return false
		}
		for _, cs := range st.Copysets {
			if len(cs.Shards) != 2 {
				return false
			}
		}
		return true
	})
	time.Sleep(100 * time.Millisecond) // writes after the moves, too
	acked := w.finish()
	if len(acked) < 10 { // a sanity floor: -race slows writes more than moves
		t.Fatalf("only %d writes acked (%d failed)", len(acked), w.fails.Load())
	}
	c.requireAllAcked("logs", acked, w.fails.Load())
	st := c.any().Status(context.Background())
	for _, cs := range st.Copysets {
		for _, m := range cs.Members {
			eventuallyFor(t, 10*time.Second, fmt.Sprintf("%s hosts exactly its copyset's shards", m), func() bool {
				h := hosts(c.node(m))
				if len(h) != len(cs.Shards) {
					return false
				}
				for k := range cs.Shards {
					if !h[k] {
						return false
					}
				}
				return true
			})
		}
	}
}

func TestCluster_DrainNode(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("logs", 2)
	w := startWriter(c, "logs")
	c.add(NodeInfo{ID: "d", Domain: "rack0"})
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := ctx5()
	if err := c.node("b").Drain(ctx, "a", true); err != nil {
		t.Fatal(err)
	}
	cancel()
	eventuallyFor(t, 30*time.Second, "d replaces the drained a", func() bool {
		st := c.any().Status(context.Background())
		return len(st.Copysets) == 1 && st.Copysets[0].HasMember("d") && !st.Copysets[0].HasMember("a") && settled(st)
	})
	acked := w.finish()
	c.requireAllAcked("logs", acked, w.fails.Load())
	eventuallyFor(t, 10*time.Second, "a hosts nothing", func() bool { return len(hosts(c.node("a"))) == 0 })
}

func TestCluster_ShrinkWhenNoSpare(t *testing.T) {
	c := newTestCluster(t)
	c.tweak = func(cfg *NodeConfig) { cfg.Planner.NoSpare = NoSpareShrink }
	for i, id := range []string{"a", "b", "c", "d", "e", "f"} {
		c.add(NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i%3)})
	}
	eventually(t, "two copysets", func() bool { return len(c.any().Status(context.Background()).Copysets) == 2 })
	c.createIndex("logs", 4)
	for i := 0; i < 40; i++ {
		c.bulk("logs", WriteReq{Op: OpIndex, ID: fmt.Sprintf("pre%d", i), Source: docSrc(i)})
	}
	var victim string
	for _, cs := range c.any().Status(context.Background()).Copysets {
		victim = cs.Members[0]
	}
	w := startWriter(c, "logs")
	c.kill(victim)
	eventuallyFor(t, 30*time.Second, "the degraded copyset retires, its shards on the other", func() bool {
		st := c.any().Status(context.Background()) // lists only copysets not retired
		return len(st.Copysets) == 1 && len(st.Copysets[0].Shards) == 4 && !st.Copysets[0].HasMember(victim) && settled(st)
	})
	acked := w.finish()
	for i := 0; i < 40; i++ {
		acked = append(acked, fmt.Sprintf("pre%d", i))
	}
	c.requireAllAcked("logs", acked, w.fails.Load())
}
