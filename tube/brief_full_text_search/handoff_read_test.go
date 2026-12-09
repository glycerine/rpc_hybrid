package brief

import (
	"context"
	"testing"
	"time"
)

// Reads across a change of primary (proof/, tla/BriefHandoffLease.tla): a
// replica that answers a read holds every acknowledged write.

// get is a realtime get of id on n's replica, as Node.handle serves it:
// the doc (nil if n has none), or the error n refuses the read with.
func (h *replHarness) get(n NodeID, id string) (*DocRec, error) {
	h.mu.Lock()
	r, sh := h.reps[n], h.shards[n]
	h.mu.Unlock()
	if err := r.ServesPrimaryReads(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(bg, time.Second)
	defer cancel()
	var d *DocRec
	var gerr error
	if err := r.ReadCommitted(ctx, func() { d, gerr = sh.Get(id) }); err != nil {
		return nil, err
	}
	return d, gerr
}

// mustNotReadWithout fails the test if a replica that lacks the
// acknowledged write id answers a search or a realtime get.
func (h *replHarness) mustNotReadWithout(id string) {
	h.t.Helper()
	for _, n := range h.nodes {
		if h.has(n, id) {
			continue
		}
		if h.reps[n].ServesReads() {
			h.t.Errorf("%s serves searches without the acknowledged write %q", n, id)
		}
		if d, err := h.get(n, id); err == nil {
			h.t.Errorf("%s answered a realtime get of the acknowledged write %q with %v", n, id, d)
		}
	}
}

// The controller deposes a primary that is alive and holds its membership
// lease (a drain's failover, planner.go planDrain). The old primary does
// not hear of it and the new one does not reach it. Once the new primary
// acknowledges a write, the old one must not answer reads: it lacks it.
func TestHandoff_DeposedLivePrimaryStopsServingReads(t *testing.T) {
	h := newReplHarness(t, fastTiming())
	h.mustWrite("a", idx("before"))
	h.setStale("a", true) // a never hears that it was deposed
	h.net.Partition("a", "b")
	h.net.Partition("a", "c")
	h.setCfg(func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	h.mustWrite("b", idx("after"))
	h.mustNotReadWithout("after")
}

// A move's flip (records.go WithMoveFlipped) names a destination node
// primary and leaves the source's backups out of the shard's members:
// the new primary never streams to them. A source backup that has not
// heard of the flip still holds the read lease the old primary gave it.
// The new primary must not acknowledge a write before that lease has
// run out.
func TestHandoff_MoveFlipWaitsOutSourceBackupLeases(t *testing.T) {
	h := newReplHarness(t, fastTiming())
	h.mustWrite("a", idx("before"))
	eventually(t, "c holds a read lease", func() bool { return h.reps["c"].ServesReads() })
	h.setStale("c", true) // c never hears of the flip
	// the flip: b is the destination, a and c are not members any more
	if _, err := UpdateRecord(bg, h.cp, TableCopysets, "cs1", func(old *CopysetRec) (*CopysetRec, error) {
		cs := old.Clone()
		cfg := cs.Shards[h.key.String()]
		cs.Members = []NodeID{"b"}
		cs.Shards[h.key.String()] = &ShardCfg{Term: cfg.Term + 1, Primary: "b", InSync: []NodeID{"b"}}
		return cs, nil
	}); err != nil {
		t.Fatal(err)
	}
	h.propagate()
	h.mustWrite("b", idx("after"))
	h.mustNotReadWithout("after")
}

// A primary that takes a frame of a newer term has been deposed, and its
// own unacknowledged writes may have been replaced by the new primary's.
// It must not go on as a primary on its old view: here it is made
// primary again later, never having loaded the configs in between, and
// the write it was waiting on must not then be acknowledged, since the
// log no longer holds it.
func TestHandoff_PrimaryStepsDownOnNewerTermFrame(t *testing.T) {
	timing := fastTiming()
	timing.ReplicaTimeout = 20 * time.Second // nobody is shrunk for silence here
	timing.ReadLease = 40 * time.Millisecond
	h := newReplHarness(t, timing)
	h.mustWrite("a", idx("base"))
	h.setStale("a", true) // a loads no config until the end
	h.net.Partition("a", "b")
	h.net.Partition("a", "c")
	// a applies "lost" at seq 2 and waits for its backups
	var lostErr error
	lost := make(chan struct{})
	go func() {
		defer close(lost)
		_, lostErr = h.write("a", 15*time.Second, idx("lost"))
	}()
	eventually(t, "a applied the write", func() bool { return h.has("a", "lost") })
	// b takes over and writes another op at seq 2
	h.setCfg(func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	h.mustWrite("b", idx("other"))
	// a, still a primary on its old view, is resynced by b and joined
	h.net.Heal()
	eventually(t, "b joined a", func() bool { return h.cfg().IsInSync("a") })
	if h.has("a", "lost") {
		t.Fatal("a was not resynced")
	}
	// and a is made primary again: only now does it load a config
	h.setCfg(func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("a"); return n })
	h.setStale("a", false)
	h.push("a")
	h.mustWrite("a", idx("later"))
	select {
	case <-lost:
	case <-time.After(10 * time.Second):
		t.Fatal("the write of the old term never ended")
	}
	if lostErr == nil {
		t.Fatal("a acknowledged a write that its log no longer holds")
	}
}
