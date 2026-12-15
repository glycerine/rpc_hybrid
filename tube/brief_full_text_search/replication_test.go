package brief

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// replHarness runs one shard replicated on three in-process nodes over a
// MemNetwork, with the copyset record in a MemControlPlane. Placement
// changes are pushed to every node's replica (as the node poll loop would)
// unless the node is held back to model a stale view.
type replHarness struct {
	t      *testing.T
	net    *MemNetwork
	cp     *MemControlPlane
	key    ShardKey
	nodes  []NodeID
	mu     sync.Mutex
	reps   map[NodeID]*Replica
	shards map[NodeID]*Shard
	envs   map[NodeID]*testEnv
	stale  map[NodeID]bool // do not propagate config to these
	timing Timing
}

type testEnv struct {
	h       *replHarness
	self    NodeID
	leaseOK atomic.Bool
	// loseReply: a config CAS of this node takes effect, but its answer
	// is lost
	loseReply atomic.Bool
}

func (e *testEnv) Node(id NodeID) (NodeInfo, bool) { return NodeInfo{ID: id}, true }
func (e *testEnv) LeaseValid() bool                { return e.leaseOK.Load() }
func (e *testEnv) RequestRefresh() {
	go func() {
		sess := NewSession() // this goroutine's
		defer sess.Close()
		e.h.push(sess, e.self)
	}()
}
func (e *testEnv) UpdateShardCfg(ctx context.Context, key ShardKey, mutate func(*ShardCfg) (*ShardCfg, error)) (*ShardCfg, error) {
	rec, err := e.h.updateCfg(ctx, mutate)
	if err != nil {
		return nil, err
	}
	go func() {
		sess := NewSession() // this goroutine's
		defer sess.Close()
		e.h.propagate(sess)
	}()
	if e.loseReply.Load() {
		return nil, context.DeadlineExceeded
	}
	return rec, nil
}

func fastTiming() Timing {
	return Timing{ReplicaTimeout: 150 * time.Millisecond, Heartbeat: 20 * time.Millisecond, Retry: 5 * time.Millisecond,
		MaxBatchOps: 500, MaxFrameOps: 100, MaxFrameBytes: 1 << 20, MaxRetainOps: 1 << 30, CopyPageBytes: 1 << 16}
}

func newReplHarness(sess *Session, t *testing.T, timing Timing) *replHarness {
	h := &replHarness{t: t, net: NewMemNetwork(), cp: NewMemControlPlane(), key: ShardKey{"idx", 0},
		nodes: []NodeID{"a", "b", "c"}, reps: map[NodeID]*Replica{}, shards: map[NodeID]*Shard{},
		envs: map[NodeID]*testEnv{}, stale: map[NodeID]bool{}, timing: timing}
	cs := &CopysetRec{ID: "cs1", Members: h.nodes, State: CopysetHealthy,
		Shards: map[string]*ShardCfg{h.key.String(): {Term: 1, Primary: "a", InSync: []NodeID{"a", "b", "c"}}}}
	if _, err := UpdateRecord(bg, h.cp, TableCopysets, "cs1", func(*CopysetRec) (*CopysetRec, error) { return cs, nil }); err != nil {
		t.Fatal(err)
	}
	for _, n := range h.nodes {
		h.start(sess, n)
	}
	h.propagate(sess)
	t.Cleanup(h.close)
	return h
}

func (h *replHarness) start(sess *Session, n NodeID) {
	sh, err := OpenShard(ShardConfig{Key: h.key, UUID: "u", KeepOps: 2})
	if err != nil {
		h.t.Fatal(err)
	}
	h.startWith(sess, n, sh)
}

// crashLosing restarts n as after a crash, under async durability, that
// lost its store's commits above keep: with a store that holds the ops
// through keep, and that was not closed cleanly.
func (h *replHarness) crashLosing(sess *Session, n NodeID, keep uint64) {
	h.t.Helper()
	h.mu.Lock()
	r, old := h.reps[n], h.shards[n]
	h.mu.Unlock()
	m := old.Meta()
	ops, err := old.OpsFrom(sess, 1, int(keep), 1<<62)
	if err != nil || uint64(len(ops)) != keep {
		h.t.Fatalf("crashLosing: %d ops, %v", len(ops), err)
	}
	r.Close()
	old.Close()
	sh, err := OpenShard(ShardConfig{Key: h.key, UUID: "u", KeepOps: 2})
	if err != nil {
		h.t.Fatal(err)
	}
	if err := sh.Resync(sess, m.KnownTerm, 1, ops, keep); err != nil {
		h.t.Fatal(err)
	}
	sh.lostOps.Store(true)
	h.startWith(sess, n, sh)
	h.push(sess, n)
}

func (h *replHarness) startWith(sess *Session, n NodeID, sh *Shard) {
	env := &testEnv{h: h, self: n}
	env.leaseOK.Store(true)
	tr := h.net.Endpoint(n)
	r := NewReplica(ReplicaConfig{Key: h.key, Self: n, Shard: sh, Transport: tr, Env: env, Timing: h.timing})
	tr.Serve(func(ctx context.Context, from NodeID, method string, req []byte) ([]byte, error) {
		sess := NewSession() // the serving goroutine's
		defer sess.Close()
		var q ReplicateReq
		if err := decode(req, &q); err != nil {
			return nil, err
		}
		resp, err := r.HandleReplicate(sess, ctx, &q)
		if err != nil {
			return nil, err
		}
		return encode(resp)
	})
	h.mu.Lock()
	h.reps[n], h.shards[n], h.envs[n] = r, sh, env
	h.mu.Unlock()
}

func (h *replHarness) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for n, r := range h.reps {
		r.Close()
		h.shards[n].Close()
	}
}

func (h *replHarness) record() (*CopysetRec, int64) {
	var cs CopysetRec
	v, err := GetRecord(bg, h.cp, TableCopysets, "cs1", &cs)
	if err != nil {
		h.t.Fatal(err)
	}
	return &cs, v
}

func (h *replHarness) cfg() *ShardCfg {
	cs, _ := h.record()
	return cs.Shards[h.key.String()]
}

func (h *replHarness) updateCfg(ctx context.Context, mutate func(*ShardCfg) (*ShardCfg, error)) (*ShardCfg, error) {
	var out *ShardCfg
	_, err := UpdateRecord(ctx, h.cp, TableCopysets, "cs1", func(old *CopysetRec) (*CopysetRec, error) {
		nw, err := mutate(old.Shards[h.key.String()])
		if err != nil {
			return nil, err
		}
		r := old.Clone()
		r.Shards[h.key.String()] = nw
		out = nw
		return r, nil
	})
	return out, err
}

// controller-style config change, applied directly to the record.
func (h *replHarness) setCfg(sess *Session, f func(c *ShardCfg) *ShardCfg) {
	if _, err := h.updateCfg(bg, func(c *ShardCfg) (*ShardCfg, error) { return f(c), nil }); err != nil {
		h.t.Fatal(err)
	}
	h.propagate(sess)
}

func (h *replHarness) push(sess *Session, n NodeID) {
	cs, err := func() (*CopysetRec, error) {
		var cs CopysetRec
		_, err := GetRecord(bg, h.cp, TableCopysets, "cs1", &cs)
		return &cs, err
	}()
	if err != nil {
		return
	}
	h.mu.Lock()
	r, stale := h.reps[n], h.stale[n]
	h.mu.Unlock()
	if r != nil && !stale {
		r.SetConfig(sess, cs.Shards[h.key.String()], cs.Members)
	}
}

func (h *replHarness) propagate(sess *Session) {
	for _, n := range h.nodes {
		h.push(sess, n)
	}
}

func (h *replHarness) setStale(n NodeID, v bool) {
	h.mu.Lock()
	h.stale[n] = v
	h.mu.Unlock()
}

// crash fences a node: it loses its lease and the network.
func (h *replHarness) crash(n NodeID) {
	h.envs[n].leaseOK.Store(false)
	h.net.Down(n)
}

func (h *replHarness) write(n NodeID, timeout time.Duration, reqs ...WriteReq) ([]WriteResult, error) {
	ctx, cancel := context.WithTimeout(bg, timeout)
	defer cancel()
	h.mu.Lock()
	r := h.reps[n]
	h.mu.Unlock()
	return r.Write(ctx, reqs)
}

func (h *replHarness) mustWrite(n NodeID, reqs ...WriteReq) []WriteResult {
	h.t.Helper()
	res, err := h.write(n, 5*time.Second, reqs...)
	if err != nil {
		h.t.Fatalf("write via %s: %v", n, err)
	}
	return res
}

func (h *replHarness) has(sess *Session, n NodeID, id string) bool {
	d, err := h.shards[n].Get(sess, id)
	return err == nil && d != nil
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if f() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// An acknowledged write is on every in-sync replica when the ack arrives.
func TestReplication_AckedWriteIsOnAllInSync(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	for i := 0; i < 10; i++ {
		res := h.mustWrite("a", idx(fmt.Sprintf("d%d", i), "w", "x"))
		if res[0].Status != 201 {
			t.Fatalf("%+v", res)
		}
		for _, n := range h.nodes {
			if !h.has(sess, n, fmt.Sprintf("d%d", i)) {
				t.Fatalf("acked d%d missing on %s", i, n)
			}
		}
	}
	// GCP advances on the primary and reaches the backups
	eventually(t, "gcp on backups", func() bool {
		return h.shards["b"].Meta().GCP == 10 && h.shards["c"].Meta().GCP == 10
	})
}

func TestReplication_BackupsAreNotPrimaries(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	_, err := h.write("b", time.Second, idx("x"))
	var np ErrNotPrimary
	if !errors.As(err, &np) || np.Primary != "a" {
		t.Fatalf("want not-primary hint a, got %v", err)
	}
}

// A silent backup is dropped from the in-sync set (by CAS, term+1) and
// writes continue on the rest.
func TestReplication_SlowBackupIsShrunkThenWritesContinue(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("before"))
	h.net.Partition("a", "c")
	t0 := time.Now()
	h.mustWrite("a", idx("during"))
	if time.Since(t0) < h.timing.ReplicaTimeout {
		t.Fatal("acked before the replica timeout without c")
	}
	cfg := h.cfg()
	if cfg.Term != 2 || strings.Join(cfg.InSync, ",") != "a,b" {
		t.Fatalf("cfg %+v", cfg)
	}
	if !h.has(sess, "b", "during") || h.has(sess, "c", "during") {
		t.Fatal("placement of the write")
	}
	// later writes are fast
	t0 = time.Now()
	h.mustWrite("a", idx("after"))
	if time.Since(t0) > h.timing.ReplicaTimeout {
		t.Fatal("still waiting for c")
	}
}

// The PacificA rule: without a successful CAS removing the silent backup,
// nothing is acknowledged.
func TestReplication_ShrinkCASMustSucceedBeforeAck(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("before"))
	h.net.Partition("a", "c")
	h.cp.SetDown(true)
	if _, err := h.write("a", 600*time.Millisecond, idx("blocked")); err == nil {
		t.Fatal("acked without being able to shrink the in-sync set")
	}
	h.cp.SetDown(false)
	h.mustWrite("a", idx("unblocked"))
	if cfg := h.cfg(); cfg.IsInSync("c") {
		t.Fatal("c should have been removed")
	}
}

// A deposed primary (stale view) cannot get a write acknowledged: the
// backups know the newer term and reject its frames.
func TestReplication_StalePrimaryIsFenced(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("x"))
	h.setStale("a", true) // a never hears about the failover
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	eventually(t, "b,c know term 2", func() bool {
		return h.shards["b"].Meta().KnownTerm == 2 && h.shards["c"].Meta().KnownTerm == 2
	})
	if _, err := h.write("a", 500*time.Millisecond, idx("from-stale")); err == nil {
		t.Fatal("stale primary got an ack")
	}
	if h.has(sess, "b", "from-stale") || h.has(sess, "c", "from-stale") {
		t.Fatal("stale write reached a backup")
	}
	h.mustWrite("b", idx("from-new"))
	// a learns the new config and steps down
	h.setStale("a", false)
	h.push(sess, "a")
	_, err := h.write("a", time.Second, idx("again"))
	var np ErrNotPrimary
	if !errors.As(err, &np) {
		t.Fatalf("want not primary, got %v", err)
	}
	eventually(t, "a gets the new primary's write", func() bool { return h.has(sess, "a", "from-new") })
}

// Replays the TLA+ counterexample of the naive resync: write acked by all,
// primary shrinks (new term), the remaining backup resyncs, the primary
// dies, the backup is promoted: the acked write survives.
func TestReplication_FailoverKeepsAckedWrites(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("acked1"), idx("acked2"))
	h.net.Partition("a", "c")
	h.mustWrite("a", idx("acked3")) // shrinks c out: term 2, b resyncs
	h.crash("a")
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	h.mustWrite("b", idx("acked4"))
	for _, id := range []string{"acked1", "acked2", "acked3", "acked4"} {
		if !h.has(sess, "b", id) {
			t.Fatalf("lost %s on new primary", id)
		}
	}
	// c rejoins (it was partitioned only from a) and catches up
	eventually(t, "c catches up and joins", func() bool { return h.cfg().IsInSync("c") && h.has(sess, "c", "acked4") })
}

// An unacknowledged suffix on a backup is rolled back when a new primary
// that lacks it takes over.
func TestReplication_BackupWithUnackedSuffixIsRolledBack(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	timing := fastTiming()
	timing.ReplicaTimeout = 2 * time.Second // never shrink in this test
	h := newReplHarness(sess, t, timing)
	h.mustWrite("a", idx("base"))
	h.net.Partition("a", "b")
	if _, err := h.write("a", 100*time.Millisecond, idx("unacked", "w", "ghost")); err == nil {
		t.Fatal("should not be acked without b")
	}
	eventually(t, "c got the unacked op", func() bool { return h.has(sess, "c", "unacked") })
	h.crash("a")
	h.net.Heal()
	h.net.Down("a")
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("b"); return n })
	h.mustWrite("b", idx("new"))
	eventually(t, "c rolled back and caught up", func() bool { return !h.has(sess, "c", "unacked") && h.has(sess, "c", "new") })
	if h.shards["c"].Meta().LCP != h.shards["b"].Meta().LCP {
		t.Fatal("c and b differ")
	}
}

// A backup that was cut off catches up from the op log and is re-admitted
// to the in-sync set.
func TestReplication_LaggingBackupCatchesUpFromOplogAndJoins(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.net.Partition("a", "c")
	for i := 0; i < 20; i++ {
		h.mustWrite("a", idx(fmt.Sprintf("d%d", i)))
	}
	if h.cfg().IsInSync("c") {
		t.Fatal("c should be out")
	}
	h.net.Heal()
	eventually(t, "c rejoins", func() bool { return h.cfg().IsInSync("c") })
	if !h.has(sess, "c", "d19") {
		t.Fatal("c joined without the data")
	}
	if h.shards["c"].Meta().OplogLow != 1 {
		t.Fatal("expected op-log catch-up, not a full copy")
	}
}

// A backup too far behind the retained op log gets a full copy, then joins.
func TestReplication_FarBehindBackupDoesFullCopyThenJoins(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	timing := fastTiming()
	timing.MaxRetainOps = 5
	h := newReplHarness(sess, t, timing)
	h.mustWrite("a", idx("old"))
	h.net.Partition("a", "c")
	for i := 0; i < 40; i++ {
		h.mustWrite("a", idx(fmt.Sprintf("d%d", i)), del("old"))
	}
	// truncation runs on the writer loop's heartbeat tick, not per write:
	// the 40 writes can all land between two ticks
	eventually(t, "primary truncates its op log", func() bool { return h.shards["a"].Meta().OplogLow >= 10 })
	h.net.Heal()
	eventually(t, "c rejoins after full copy", func() bool { return h.cfg().IsInSync("c") })
	m := h.shards["c"].Meta()
	if m.OplogLow <= 1 || !h.has(sess, "c", "d39") || h.has(sess, "c", "old") {
		t.Fatalf("full copy result wrong: %+v", m)
	}
	// and it keeps up afterwards
	h.mustWrite("a", idx("post"))
	if !h.has(sess, "c", "post") {
		t.Fatal("c not receiving after join")
	}
}

// A primary whose membership lease lapsed stops acknowledging.
func TestReplication_LeaseExpiredPrimaryStopsAcking(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("x"))
	h.envs["a"].leaseOK.Store(false)
	_, err := h.write("a", time.Second, idx("y"))
	var np ErrNotPrimary
	if !errors.As(err, &np) {
		t.Fatalf("want not primary, got %v", err)
	}
	if h.has(sess, "a", "y") {
		t.Fatal("fenced primary applied a write")
	}
	h.envs["a"].leaseOK.Store(true)
	h.mustWrite("a", idx("z"))
}

// Group commit: concurrent writers share batches.
func TestReplication_ConcurrentWritersAllAcked(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	var wg sync.WaitGroup
	errs := make(chan error, 50)
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := h.write("a", 5*time.Second, idx(fmt.Sprintf("c%d", i))); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for _, n := range h.nodes {
		if h.shards[n].Meta().LCP != 50 {
			t.Fatalf("%s lcp %d", n, h.shards[n].Meta().LCP)
		}
	}
}

func TestReplication_StatusReportsRoleAndMatches(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("x"))
	st := h.reps["a"].Status()
	if st.Role != "primary" || st.Term != 1 || st.LCP != 1 || !slices.Contains(st.InSync, "c") {
		t.Fatalf("%+v", st)
	}
	if st.Matches["b"] != 1 {
		t.Fatalf("%+v", st.Matches)
	}
	if h.reps["b"].Status().Role != "backup" {
		t.Fatal("role")
	}
}
