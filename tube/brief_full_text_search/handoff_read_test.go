package brief

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// Reads across a change of primary (proof/, tla/BriefHandoffLease.tla): a
// replica that answers a read holds every acknowledged write.

// get is a realtime get of id on n's replica, as Node.handle serves it:
// the doc (nil if n has none), or the error n refuses the read with.
func (h *replHarness) get(sess *Session, n NodeID, id string) (*DocRec, error) {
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
	if err := r.ReadCommitted(ctx, func(sess *Session) { d, gerr = sh.Get(sess, id) }); err != nil {
		return nil, err
	}
	return d, gerr
}

// mustNotReadWithout fails the test if a replica that lacks the
// acknowledged write id answers a search or a realtime get.
func (h *replHarness) mustNotReadWithout(sess *Session, id string) {
	h.t.Helper()
	for _, n := range h.nodes {
		if h.has(sess, n, id) {
			continue
		}
		if h.reps[n].ServesReads() {
			h.t.Errorf("%s serves searches without the acknowledged write %q", n, id)
		}
		if d, err := h.get(sess, n, id); err == nil {
			h.t.Errorf("%s answered a realtime get of the acknowledged write %q with %v", n, id, d)
		}
	}
}

// The controller deposes a primary that is alive and holds its membership
// lease (a drain's failover, planner.go planDrain). The old primary does
// not hear of it and the new one does not reach it. Once the new primary
// acknowledges a write, the old one must not answer reads: it lacks it.
func TestHandoff_DeposedLivePrimaryStopsServingReads(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("before"))
	h.setStale("a", true) // a never hears that it was deposed
	h.net.Partition("a", "b")
	h.net.Partition("a", "c")
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	h.mustWrite("b", idx("after"))
	h.mustNotReadWithout(sess, "after")
}

// A move's flip (records.go WithMoveFlipped) names a destination node
// primary and leaves the source's backups out of the shard's members:
// the new primary never streams to them. A source backup that has not
// heard of the flip still holds the read lease the old primary gave it.
// The new primary must not acknowledge a write before that lease has
// run out.
func TestHandoff_MoveFlipWaitsOutSourceBackupLeases(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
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
	h.propagate(sess)
	h.mustWrite("b", idx("after"))
	h.mustNotReadWithout(sess, "after")
}

// A primary that takes a frame of a newer term has been deposed, and its
// own unacknowledged writes may have been replaced by the new primary's.
// It must not go on as a primary on its old view: here it is made
// primary again later, never having loaded the configs in between, and
// the write it was waiting on must not then be acknowledged, since the
// log no longer holds it.
func TestHandoff_PrimaryStepsDownOnNewerTermFrame(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	timing := fastTiming()
	timing.ReplicaTimeout = 20 * time.Second // nobody is shrunk for silence here
	timing.ReadLease = 40 * time.Millisecond
	h := newReplHarness(sess, t, timing)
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
	eventually(t, "a applied the write", func() bool { return h.has(sess, "a", "lost") })
	// b takes over and writes another op at seq 2
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	h.mustWrite("b", idx("other"))
	// a, still a primary on its old view, is resynced by b and joined
	h.net.Heal()
	eventually(t, "b joined a", func() bool { return h.cfg().IsInSync("a") })
	if h.has(sess, "a", "lost") {
		t.Fatal("a was not resynced")
	}
	// and a is made primary again: only now does it load a config
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("a"); return n })
	h.setStale("a", false)
	h.push(sess, "a")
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

// A write that changes nothing (a create of a document that exists, a
// delete of one that does not, a failed if_seq_no) is answered from the
// primary's own documents: it is a read, and needs what a read needs. A
// deposed primary that has not heard of it must not answer "already
// exists" for a document the new primary has deleted.
func TestHandoff_DeposedPrimaryDoesNotAnswerNoOpWrites(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("k"))
	h.setStale("a", true) // a never hears that it was deposed
	h.net.Partition("a", "b")
	h.net.Partition("a", "c")
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	if res := h.mustWrite("b", del("k")); res[0].Result != ResultDeleted {
		t.Fatalf("delete on the new primary: %+v", res[0])
	}
	// k is gone, and the delete acknowledged: a create must not be told
	// that k exists
	res, err := h.write("a", time.Second, WriteReq{Op: OpCreate, ID: "k", Source: src("v", "2")})
	if err == nil {
		t.Fatalf("the deposed primary answered a create of a deleted document: %+v", res[0])
	}
	// nor a delete of a document the new primary has created that it is missing
	h.mustWrite("b", idx("n"))
	res, err = h.write("a", time.Second, del("n"))
	if err == nil {
		t.Fatalf("the deposed primary answered a delete of an existing document: %+v", res[0])
	}
}

// The same on a primary in good standing: a no-op write is answered
// once what it saw is committed. Here a write fails with its outcome
// unknown (the primary's membership lease lapsed for a moment while it
// waited for its backups) and stays applied on the primary alone. A
// create of the same document must not be told "already exists" while a
// failover could still lose that write.
func TestHandoff_NoOpWriteWaitsForCommit(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("base"))
	h.net.Partition("a", "b")
	h.net.Partition("a", "c")
	done := make(chan error, 1)
	go func() {
		_, err := h.write("a", 15*time.Second, idx("k"))
		done <- err
	}()
	eventually(t, "a applied the write", func() bool { return h.has(sess, "a", "k") })
	// the lease is found lapsed when a goes to shrink its silent
	// backups, and is back afterwards: the primary carries on, with k
	// applied and on no backup
	h.envs["a"].leaseOK.Store(false)
	err := <-done
	h.envs["a"].leaseOK.Store(true)
	if err == nil {
		t.Fatal("the write committed without its backups")
	}
	res, err := h.write("a", 5*time.Second, WriteReq{Op: OpCreate, ID: "k", Source: src("v", "2")})
	if err != nil {
		return // refused: fine
	}
	for _, n := range h.cfg().InSync {
		if !h.has(sess, n, "k") {
			t.Fatalf("a create was answered %q from a write that in-sync replica %s lacks", res[0].Error, n)
		}
	}
}

// A point in time is opened on the primary and holds every write
// acknowledged before the open. A deposed primary that has not heard of
// it must not open one: the new primary's writes are not in it.
func TestHandoff_DeposedPrimaryOpensNoPit(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("before"))
	h.setStale("a", true) // a never hears that it was deposed
	h.net.Partition("a", "b")
	h.net.Partition("a", "c")
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	h.mustWrite("b", idx("after"))
	n := &Node{}
	lr := &localReplica{rep: h.reps["a"], sh: h.shards["a"], uuid: "u1"}
	r, err := esPitShard(context.Background(), n, lr, &ESPitRPC{Shard: h.key, Open: true, TTLms: 60000})
	if err != nil {
		return // refused
	}
	docs, err := pitDocs(sess, n, lr, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range docs {
		if d.ID == "after" {
			return
		}
	}
	t.Fatalf("the deposed primary opened a point in time of %d docs without the acknowledged write", len(docs))
}

// A primary's CAS that joins a backup can take effect without the primary
// learning it: the answer is lost, and the primary acts on its old view
// until it reloads the record. Every in-sync replica of the record may
// be made primary, so the primary must not acknowledge a write without
// the backup it asked to join.
func TestHandoff_JoinCASAnswerLost(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("x"))
	h.net.Partition("a", "c")
	h.mustWrite("a", idx("y")) // c is shrunk out
	if h.cfg().IsInSync("c") {
		t.Fatal("c should have been shrunk")
	}
	// c catches up and a joins it: the CAS lands, its answer is lost,
	// and neither a nor b reloads the record
	h.setStale("a", true)
	h.setStale("b", true)
	h.envs["a"].loseReply.Store(true)
	h.net.Heal()
	eventually(t, "c is in sync in the record", func() bool { return h.cfg().IsInSync("c") })
	h.net.Partition("a", "c")
	if _, err := h.write("a", time.Second, idx("w")); err != nil {
		return // not acknowledged
	}
	for _, n := range h.cfg().InSync {
		if !h.has(sess, n, "w") {
			t.Fatalf("a acknowledged a write that in-sync replica %s lacks: a failover to it loses the write", n)
		}
	}
}

// A copy by pages empties the taker's store first. The primary takes the
// peer out of the in-sync set before it copies to it, but the peer may
// not have heard, and the read lease it was last granted has not run
// out: it must give the lease up before it empties its store, or it
// answers searches from a store that misses acknowledged writes.
func TestHandoff_BackupDropsLeaseBeforePageCopy(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("before"))
	eventually(t, "c holds a read lease", func() bool { return h.reps["c"].ServesReads() })
	h.setStale("c", true) // c does not hear that it was taken out for the copy
	h.net.Partition("a", "c")
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithInSyncRemoved("c"); return n })
	// the frames that begin the copy (syncPeer, fullCopy), as c takes them
	hello, err := h.reps["c"].HandleReplicate(sess, bg, &ReplicateReq{Shard: h.key, Primary: "a", Term: h.cfg().Term, Kind: KindHello})
	if err != nil {
		t.Fatal(err)
	}
	req := &ReplicateReq{Shard: h.key, Primary: "a", Term: h.cfg().Term, Kind: KindCopyBegin, CopyLCP: 1, CopyID: hello.Copy}
	if _, err := h.reps["c"].HandleReplicate(sess, bg, req); err != nil {
		t.Fatal(err)
	}
	if h.has(sess, "c", "before") {
		t.Fatal("the copy did not empty c's store")
	}
	if h.reps["c"].ServesReads() {
		t.Fatal("c serves reads from the store it emptied for a copy")
	}
}

// A snapshot reads a shard as of a point on its primary, and holds every
// write acknowledged before it began. A deposed primary that has not
// heard of it must not open that point.
func TestHandoff_DeposedPrimaryOpensNoSnapshot(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("before"))
	h.setStale("a", true) // a never hears that it was deposed
	h.net.Partition("a", "b")
	h.net.Partition("a", "c")
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	h.mustWrite("b", idx("after"))
	n := &Node{reps: map[ShardKey]*localReplica{h.key: {rep: h.reps["a"], sh: h.shards["a"], uuid: "u1"}}}
	req, err := encode(&SnapShardRPC{Shard: h.key, Op: SnapOpen})
	if err != nil {
		t.Fatal(err)
	}
	out, err := handleSnapShard(bg, sess, n, "x", req)
	if err != nil {
		return // refused
	}
	var open SnapShardResp
	if err := decode(out, &open); err != nil {
		t.Fatal(err)
	}
	t.Fatalf("the deposed primary opened a snapshot at seq %d; the new primary has acknowledged through %d",
		open.Seq, h.shards["b"].Meta().LCP)
}

// A copy by pages reads the giver's store while the giver goes on
// writing, so a page can hold a document as a write above the copy's
// point left it. When that write is never committed (the giver dies with
// it), the taker must not keep it: once it has joined the next primary,
// it holds that primary's documents.
func TestHandoff_PageCopyKeepsNoUncommittedWrite(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	timing := fastTiming()
	timing.MaxRetainOps = 5
	h := newReplHarness(sess, t, timing)
	h.mustWrite("a", idx("d", "v", "1"))
	h.net.Partition("a", "c")
	for i := 0; i < 40; i++ {
		h.mustWrite("a", idx(fmt.Sprintf("f%d", i)))
	}
	eventually(t, "primary truncates its op log", func() bool { return h.shards["a"].Meta().OplogLow >= 10 })
	// as the copy to c begins, a applies a write that b never gets
	var wrote atomic.Bool
	pageCopyHook.Set(func(giver, taker NodeID, page int) {
		sess := NewSession() // the copier's goroutine's
		defer sess.Close()
		if giver != "a" || page != 0 || wrote.Load() {
			return
		}
		h.envs["a"].leaseOK.Store(false) // a changes no config from here on
		h.net.Partition("a", "b")
		if _, _, err := h.shards["a"].ApplyPrimary(sess, h.cfg().Term, []WriteReq{idx("d", "v", "2")}); err != nil {
			t.Error(err)
		}
		wrote.Store(true)
	})
	t.Cleanup(pageCopyHook.Clear)
	h.net.Heal()
	eventually(t, "c has taken the copy and a's last write", func() bool {
		return wrote.Load() && h.shards["c"].Meta().LCP == h.shards["a"].Meta().LCP
	})
	// a dies with the write; b takes over and brings c in
	h.net.Isolate("a")
	h.setStale("a", true)
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	eventually(t, "c is in sync under b", func() bool { c := h.cfg(); return c.Primary == "b" && c.IsInSync("c") })
	want, err := h.shards["b"].Get(sess, "d")
	if err != nil || want == nil {
		t.Fatal(want, err)
	}
	got, err := h.shards["c"].Get(sess, "d")
	if err != nil || got == nil || string(got.Source) != string(want.Source) || got.Seq != want.Seq {
		t.Fatalf("c, in sync under b, does not hold b's document d (%s, seq %d): it kept a write that was never committed: %+v, %v",
			want.Source, want.Seq, got, err)
	}
}

// A copy by pages that stops half way leaves the taker with documents of
// no log, some of them writes the giver never committed. A resync from
// the first op, by a next primary that still holds its whole log, must
// not build on them.
func TestHandoff_PageCopyStoppedHalfWayLeavesNothing(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	timing := fastTiming()
	timing.MaxRetainOps, timing.CopyPageBytes = 1, 1 // one document a page
	h := newReplHarness(sess, t, timing)
	h.shards["b"].PinOps("test", 0) // b keeps its whole op log, as under an open point in time
	h.mustWrite("a", idx("d1"))
	h.net.Partition("a", "c")
	for i := 2; i <= 5; i++ {
		h.mustWrite("a", idx(fmt.Sprintf("d%d", i)))
	}
	eventually(t, "a truncates its op log", func() bool { return h.shards["a"].Meta().OplogLow > 2 })
	var wrote, cut atomic.Bool
	pageCopyHook.Set(func(giver, taker NodeID, page int) {
		sess := NewSession() // the copier's goroutine's
		defer sess.Close()
		switch {
		case giver != "a":
		case page == 0 && !wrote.Swap(true):
			// a write that a applies and b never gets
			h.envs["a"].leaseOK.Store(false) // a changes no config from here on
			h.net.Partition("a", "b")
			if _, _, err := h.shards["a"].ApplyPrimary(sess, h.cfg().Term, []WriteReq{idx("a0")}); err != nil {
				t.Error(err)
			}
		case page == 1 && !cut.Swap(true):
			h.net.Isolate("a") // a dies after its first page, the one with a0
		}
	})
	t.Cleanup(pageCopyHook.Clear)
	h.net.Heal()
	eventually(t, "the copy stops after its first page", cut.Load)
	if !h.has(sess, "c", "a0") {
		t.Fatal("test premise: c took the page with a0")
	}
	h.setStale("a", true)
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	eventually(t, "c is in sync under b", func() bool { c := h.cfg(); return c.Primary == "b" && c.IsInSync("c") })
	if n := h.reps["b"].Status().PageCopies; n != 0 {
		t.Fatalf("test premise: b brings c in by resync, not by %d copies", n)
	}
	for i := 1; i <= 5; i++ {
		if id := fmt.Sprintf("d%d", i); !h.has(sess, "c", id) {
			t.Fatalf("c lacks %s", id)
		}
	}
	if h.has(sess, "c", "a0") {
		t.Fatal("c, in sync under b, holds a0: a write that was never committed, and that b does not have")
	}
}

// A frame can arrive long after its sender gave up on it. The frame that
// began an earlier try at a copy by pages, arriving during a later try,
// must not leave the taker without the pages it had taken by then.
func TestHandoff_PageCopySurvivesStaleBegin(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	timing := fastTiming()
	timing.MaxRetainOps, timing.CopyPageBytes = 5, 1 // one document a page
	h := newReplHarness(sess, t, timing)
	h.mustWrite("a", idx("old"))
	h.net.Partition("a", "c")
	for i := 0; i < 40; i++ {
		h.mustWrite("a", idx(fmt.Sprintf("d%02d", i)))
	}
	eventually(t, "a truncates its op log", func() bool { return h.shards["a"].Meta().OplogLow >= 10 })
	var late atomic.Bool
	pageCopyHook.Set(func(giver, taker NodeID, page int) {
		sess := NewSession() // the copier's goroutine's
		defer sess.Close()
		if giver != "a" || page != 3 || late.Swap(true) {
			return
		}
		// taken or refused, it must not cost c the pages it holds
		m := h.shards["a"].Meta()
		h.reps["c"].HandleReplicate(sess, bg, &ReplicateReq{Shard: h.key, Primary: "a", Term: h.cfg().Term, GCP: m.GCP,
			Kind: KindCopyBegin, CopyLCP: m.LCP, CopyID: 7})
	})
	t.Cleanup(pageCopyHook.Clear)
	h.net.Heal()
	eventually(t, "c rejoins after the copy", func() bool { return late.Load() && h.cfg().IsInSync("c") })
	for i := 0; i < 40; i++ {
		if id := fmt.Sprintf("d%02d", i); !h.has(sess, "c", id) {
			t.Fatalf("c, in sync, lacks %s: a late copy-begin frame emptied its store during the copy", id)
		}
	}
}

// With async durability a replica acknowledges a write before its store
// is synced, and a crash loses what was not. A primary that is back
// within the time its failure would take to be seen is still the primary
// of the record, in the same term, without writes it acknowledged and
// its backups hold. It must not go on as their primary: every
// acknowledged write stays on every in-sync replica.
func TestHandoff_PrimaryRestartsWithoutItsLastWrites(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("x"))
	h.mustWrite("a", idx("y"))
	h.crashLosing(sess, "a", 1) // a is back without y
	h.ackedEverywhere(sess, "x", "y")
}

// The same for a backup: back without a write it acknowledged, it is
// still in sync in the record, and may be made primary when the primary
// fails next. The third replica holds the write.
func TestHandoff_BackupRestartsWithoutItsLastWrites(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("x"))
	h.mustWrite("a", idx("y"))
	h.net.Isolate("a") // a fails
	h.setStale("a", true)
	h.crashLosing(sess, "b", 1) // b is back without y
	// the controller makes an in-sync replica of the record the primary
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg {
		to := NodeID("c")
		if c.IsInSync("b") {
			to = "b"
		}
		n, _ := c.WithPrimary(to)
		return n
	})
	h.ackedEverywhere(sess, "x", "y")
}

// ackedEverywhere waits for the shard's primary to acknowledge one more
// write, then checks that every in-sync replica of the record holds it
// and the writes acknowledged before.
func (h *replHarness) ackedEverywhere(sess *Session, before ...string) {
	h.t.Helper()
	eventually(h.t, "a primary acknowledges a write", func() bool {
		_, err := h.write(h.cfg().Primary, 300*time.Millisecond, idx("last"))
		return err == nil
	})
	c := h.cfg()
	for _, n := range c.InSync {
		for _, id := range append(before, "last") {
			if !h.has(sess, n, id) {
				h.t.Fatalf("in-sync replica %s lacks acknowledged write %s (term %d, primary %s, in sync %v)", n, id, c.Term, c.Primary, c.InSync)
			}
		}
	}
}

// A split's seeder copies a write-blocked shard's documents into the
// children, from the shard's primary. A deposed primary that has not
// heard of it, and that last saw the shard blocked, must not answer:
// writes acknowledged since, while the block was off, are not in its
// store, and the children would be seeded without them.
func TestHandoff_DeposedPrimarySeedsNoSplit(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithBlocked(true); return n })
	eventually(t, "a sees the block", func() bool {
		_, err := h.reps["a"].WaitBlocked(bg, h.cfg().Term, false)
		return err == nil
	})
	h.setStale("a", true) // a hears of nothing from here on
	h.net.Partition("a", "b")
	h.net.Partition("a", "c")
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithBlocked(false); return n })
	h.mustWrite("b", idx("after"))
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithBlocked(true); return n }) // a new split begins
	n := &Node{reps: map[ShardKey]*localReplica{h.key: {rep: h.reps["a"], sh: h.shards["a"], uuid: "u1"}}}
	ctx, cancel := context.WithTimeout(bg, 2*time.Second)
	defer cancel()
	resp, err := n.splitSeedShard(sess, ctx, &SplitSeedRPC{Index: h.key.Index, Shard: h.key.Shard, SourceUUID: "u1",
		Target: "t", SourceShards: 1, TargetShards: 2})
	if err == nil {
		t.Fatalf("the deposed primary answered the seed (%d docs at LCP %d); the shard's primary holds %d ops",
			resp.Docs, resp.LCP, h.shards["b"].Meta().LCP)
	}
}
