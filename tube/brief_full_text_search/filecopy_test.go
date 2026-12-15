package brief

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func diskShard(t *testing.T, dir, uuid string) *Shard {
	t.Helper()
	sh, err := OpenShard(ShardConfig{Key: ShardKey{"fc", 0}, UUID: uuid, Dir: dir, KeepOps: 50})
	if err != nil {
		t.Fatal(err)
	}
	return sh
}

// copyTree stands in for jsync in the shard-level tests.
func copyTree(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.Walk(from, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(from, p)
		dst := filepath.Join(to, rel)
		if info.IsDir() {
			return os.MkdirAll(dst, 0o700)
		}
		in, err := os.Open(p)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.Create(dst)
		if err != nil {
			return err
		}
		defer out.Close()
		_, err = io.Copy(out, in)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func docRecs(sess *Session, t *testing.T, sh *Shard) map[string]DocRec {
	t.Helper()
	out := map[string]DocRec{}
	after := ""
	for {
		docs, more, err := sh.DocPage(sess, after, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range docs {
			out[d.ID] = d
		}
		if len(docs) > 0 {
			after = docs[len(docs)-1].ID
		}
		if !more {
			return out
		}
	}
}

// A snapshot image installed on a taker holds exactly the giver's docs as
// of the image LCP, even while the giver keeps writing; the taker's index
// is rebuilt and its meta says it is synced to the copy's term.
func TestFileCopy_ShardImageInstallsExactly(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	t.Parallel()
	root := t.TempDir()
	g := diskShard(t, filepath.Join(root, "giver"), "u1")
	defer g.Close()
	for i := 0; i < 200; i++ {
		mustApply(sess, t, g, 3, WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%03d", i), Source: []byte(fmt.Sprintf(`{"w":"word%d"}`, i))})
	}
	mustApply(sess, t, g, 3, del("d007"))
	view := filepath.Join(root, "view")
	img, err := g.SnapshotDocs(sess, view)
	if err != nil {
		t.Fatal(err)
	}
	want := docRecs(sess, t, g)
	// writes during the snapshot are not in the image
	mustApply(sess, t, g, 3, WriteReq{Op: OpIndex, ID: "late", Source: []byte(`{"w":"late"}`)})

	tk := diskShard(t, filepath.Join(root, "taker"), "u1")
	defer tk.Close()
	mustApply(sess, t, tk, 1, WriteReq{Op: OpIndex, ID: "stale", Source: []byte(`{"w":"stale"}`)})
	staging, err := tk.StageDocStore()
	if err != nil {
		t.Fatal(err)
	}
	copyTree(t, view, staging)
	if err := img.End(sess); err != nil {
		t.Fatal(err)
	}
	lcp, err := tk.InstallDocStore(sess, staging, 3, img.LCP, img.LCP)
	if err != nil {
		t.Fatal(err)
	}
	if lcp != img.LCP || img.LCP != 201 {
		t.Fatalf("lcp %d image %d", lcp, img.LCP)
	}
	got := docRecs(sess, t, tk)
	if len(got) != len(want) {
		t.Fatalf("taker has %d docs, giver image %d", len(got), len(want))
	}
	for id, d := range want {
		if g := got[id]; g.Seq != d.Seq || g.Version != d.Version || string(g.Source) != string(d.Source) {
			t.Fatalf("doc %s: %+v vs %+v", id, g, d)
		}
	}
	if _, ok := got["stale"]; ok {
		t.Fatal("taker's own stale doc survived")
	}
	if _, ok := got["late"]; ok {
		t.Fatal("a write after the snapshot leaked into the image")
	}
	m := tk.Meta()
	if m.SyncedTerm != 3 || m.KnownTerm < 3 || m.LCP != 201 || m.UUID != "u1" {
		t.Fatalf("meta %+v", m)
	}
	if n, _ := tk.DocCount(); n != uint64(len(want)) {
		t.Fatalf("index rebuilt with %d docs", n)
	}
	if res := search(t, tk, "word42"); len(res) != 1 {
		t.Fatalf("search after install: %v", res)
	}
	// the taker continues from the image with ordinary replication
	ops, err := g.OpsFrom(sess, lcp+1, 10, 1<<20)
	if err != nil || len(ops) != 1 {
		t.Fatalf("ops after image: %v %v", ops, err)
	}
	if err := tk.ApplyReplica(sess, 3, ops, 0); err != nil {
		t.Fatal(err)
	}
	if d, _ := tk.Get(sess, "late"); d == nil {
		t.Fatal("catch-up after install failed")
	}
	// nothing is left beside the store
	left, _ := filepath.Glob(filepath.Join(root, "taker", "docs.yoga.*"))
	if len(left) != 0 {
		t.Fatalf("leftovers: %v", left)
	}
}

// An image of a different shard incarnation is refused and the taker's
// store is left as it was.
func TestFileCopy_MismatchedImageRejected(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	root := t.TempDir()
	g := diskShard(t, filepath.Join(root, "giver"), "other-uuid")
	defer g.Close()
	mustApply(sess, t, g, 1, idx("g1", "t", "x"))
	view := filepath.Join(root, "view")
	img, err := g.SnapshotDocs(sess, view)
	if err != nil {
		t.Fatal(err)
	}
	defer img.End(sess)
	tk := diskShard(t, filepath.Join(root, "taker"), "u1")
	defer tk.Close()
	mustApply(sess, t, tk, 1, idx("mine", "t", "keep me"))
	staging, err := tk.StageDocStore()
	if err != nil {
		t.Fatal(err)
	}
	copyTree(t, view, staging)
	if _, err := tk.InstallDocStore(sess, staging, 2, img.LCP, img.LCP); err == nil || !strings.Contains(err.Error(), "uuid") {
		t.Fatalf("want uuid mismatch, got %v", err)
	}
	if d, _ := tk.Get(sess, "mine"); d == nil {
		t.Fatal("taker store damaged by a refused install")
	}
	if d, _ := tk.Get(sess, "g1"); d != nil {
		t.Fatal("refused image visible")
	}
	if tk.Meta().UUID != "u1" {
		t.Fatal("meta changed")
	}
	mustApply(sess, t, tk, 1, idx("after", "t", "still writable"))
}

func TestFileCopy_InMemoryShardsCannotFileCopy(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	sh := memShard(t)
	if _, err := sh.SnapshotDocs(sess, t.TempDir()); !errors.Is(err, ErrNoFileCopy) {
		t.Fatalf("snapshot: %v", err)
	}
	if _, err := sh.StageDocStore(); !errors.Is(err, ErrNoFileCopy) {
		t.Fatalf("stage: %v", err)
	}
}

// ---- over the network: rpc_hybrid + jsync ----

type tcpCluster struct {
	t       *testing.T
	cp      *MemControlPlane
	mem     *MemMembership
	root    string
	timing  Timing
	planner PlannerConfig
	mu      sync.Mutex
	nodes   map[NodeID]*Node
	syncs   map[NodeID]*RPCFileSync
}

func newTCPCluster(t *testing.T, timing Timing, planner PlannerConfig, ids ...string) *tcpCluster {
	c := &tcpCluster{t: t, cp: NewMemControlPlane(), mem: NewMemMembership(), root: t.TempDir(),
		timing: timing, planner: planner, nodes: map[NodeID]*Node{}, syncs: map[NodeID]*RPCFileSync{}}
	for i, id := range ids {
		c.start(id, fmt.Sprintf("r%d", i%3))
	}
	t.Cleanup(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, n := range c.nodes {
			n.Close()
		}
	})
	return c
}

func (c *tcpCluster) start(id, domain string) *Node {
	c.t.Helper()
	tr, addr, err := ListenRPCTransport(id, "127.0.0.1:0", testRPCConfig())
	if err != nil {
		c.t.Fatal(err)
	}
	fs, err := NewRPCFileSync(tr)
	if err != nil {
		c.t.Fatal(err)
	}
	c.mem.SetLive(id, true)
	n, err := StartNode(bg, NodeConfig{Info: NodeInfo{ID: id, Addr: addr.String(), Domain: domain}, CP: c.cp,
		Transport: tr, Files: fs, Membership: c.mem.ForNode(id), Timing: c.timing, Planner: c.planner,
		DataDir: filepath.Join(c.root, id), KeepOps: 100,
		Poll: 20 * time.Millisecond, CtlEvery: 20 * time.Millisecond, LeaseDur: 300 * time.Millisecond})
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[id], c.syncs[id] = n, fs
	c.mu.Unlock()
	return n
}

func (c *tcpCluster) stop(id NodeID) {
	c.mem.SetLive(id, false)
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	n.Close()
}

// waitNeedsFullCopy waits until a restarted id can only rejoin by a full
// copy: out of the in-sync set in the control plane's config (which the
// tests' "back in sync" checks read, so they cannot pass at once on a
// config not yet shrunk) and in the primary's own view, with the
// primary's op log truncated past lcp (truncation runs on a timer).
func (c *tcpCluster) waitNeedsFullCopy(id NodeID, lcp uint64) {
	c.t.Helper()
	c.waitFor(30*time.Second, string(id)+" dropped and the log truncated past it", func() bool {
		cfg := c.node("a").Status(bg).Copysets[0].Shards["fc/0"]
		if cfg == nil || cfg.IsInSync(id) {
			return false
		}
		for _, n := range []string{"a", "b"} {
			if st, ok := primaryStatus(c.node(n)); ok {
				return !slices.Contains(st.InSync, id) && st.OplogLow > lcp+1
			}
		}
		return false
	})
}

// logStatus logs every running node's replica statuses.
func (c *tcpCluster) logStatus() {
	c.t.Helper()
	c.mu.Lock()
	var ids []NodeID
	for id := range c.nodes {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	slices.Sort(ids)
	for _, id := range ids {
		if n := c.node(id); n != nil {
			for _, st := range n.LocalStatus() {
				c.t.Logf("node %s: %+v", id, st)
			}
		}
	}
}

func (c *tcpCluster) node(id NodeID) *Node { c.mu.Lock(); defer c.mu.Unlock(); return c.nodes[id] }

func (c *tcpCluster) bulk(n *Node, index string, from, to int, body string) {
	c.t.Helper()
	if err := c.tryBulk(n, index, from, to, body); err != nil {
		c.t.Fatal(err)
	}
}

// tryBulk is bulk for goroutines other than the test's own, which must
// not call t.Fatal: it returns the first failure instead.
func (c *tcpCluster) tryBulk(n *Node, index string, from, to int, body string) error {
	var reqs []WriteReq
	for i := from; i < to; i++ {
		reqs = append(reqs, WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%05d", i),
			Source: []byte(fmt.Sprintf(`{"n":%d,"body":"%s %d"}`, i, body, i))})
	}
	ctx, cancel := context.WithTimeout(bg, 30*time.Second)
	defer cancel()
	for i := 0; i < len(reqs); i += 500 {
		res, err := n.WriteDocs(ctx, index, reqs[i:min(i+500, len(reqs))])
		if err != nil {
			return err
		}
		for _, r := range res {
			if r.Status >= 300 {
				return fmt.Errorf("bulk item failed: %+v", r)
			}
		}
	}
	return nil
}

func primaryStatus(n *Node) (ReplicaStatus, bool) {
	for _, st := range n.LocalStatus() {
		if st.Role == "primary" {
			return st, true
		}
	}
	return ReplicaStatus{}, false
}

func filecopyTiming() Timing {
	t := fastTiming()
	t.ReplicaTimeout = 2 * time.Second
	t.MaxFrameOps = 200
	t.MaxRetainOps = 1000 // a member that misses more needs a full copy
	t.CopyStallTimeout = 3 * time.Second
	return t
}

// A spare that replaces a dead member is filled by a file copy, and ends
// up with exactly the primary's documents and a working index.
func TestFileCopy_ReplacementFilledByFileCopy(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	t.Parallel()
	c := newTCPCluster(t, filecopyTiming(), PlannerConfig{R: 3, DelayedReplacement: 200 * time.Millisecond}, "a", "b", "c")
	ctx, cancel := context.WithTimeout(bg, 60*time.Second)
	defer cancel()
	if err := c.node("a").CreateIndex(ctx, IndexSpec{Name: "fc", Shards: 1}); err != nil {
		t.Fatal(err)
	}
	c.bulk(c.node("a"), "fc", 0, 400, "alpha")
	// d starts empty: it needs a full copy only once the primary's op log
	// no longer starts at 1 (truncation runs on a timer; with fast commits
	// d could otherwise join by replaying the whole log)
	c.waitFor(30*time.Second, "the primary's op log truncated", func() bool {
		for _, id := range []string{"a", "b", "c"} {
			if st, ok := primaryStatus(c.node(id)); ok {
				return st.OplogLow > 1
			}
		}
		return false
	})
	c.start("d", "r2")
	c.stop("c")
	c.waitFor(60*time.Second, "d replaces c and is in sync", func() bool {
		st := c.node("a").Status(bg)
		if len(st.Copysets) != 1 || !st.Copysets[0].HasMember("d") {
			return false
		}
		cfg := st.Copysets[0].Shards["fc/0"]
		return cfg != nil && len(cfg.InSync) == 3
	})
	var prim *Node
	for _, id := range []string{"a", "b"} {
		if _, ok := primaryStatus(c.node(id)); ok {
			prim = c.node(id)
		}
	}
	if prim == nil {
		t.Fatal("no primary")
	}
	// a failover during the test (load) can move the primary: the copy
	// is counted on the node that gave it, so add up every node's count
	var fileCopies uint64
	for _, id := range []string{"a", "b", "d"} {
		for _, st := range c.node(id).LocalStatus() {
			if st.Shard == "fc/0" {
				fileCopies += st.FileCopies
			}
		}
	}
	if fileCopies == 0 {
		pst, _ := primaryStatus(prim)
		t.Fatalf("replacement was not filled by a file copy (no node gave one): %+v", pst)
	}
	pl, dl := prim.local(ShardKey{"fc", 0}), c.node("d").local(ShardKey{"fc", 0})
	want, got := docRecs(sess, t, pl.sh), docRecs(sess, t, dl.sh)
	if len(got) != 400 || len(want) != 400 {
		t.Fatalf("docs: d %d primary %d", len(got), len(want))
	}
	for id, w := range want {
		if g := got[id]; g.Seq != w.Seq || string(g.Source) != string(w.Source) {
			t.Fatalf("%s differs", id)
		}
	}
	if err := dl.sh.WaitIndexed(ctx, dl.sh.Meta().LCP); err != nil {
		t.Fatal(err)
	}
	if res := search(t, dl.sh, "alpha"); len(res) == 0 {
		t.Fatalf("search on d: %d hits", len(res))
	}
}

// A member that restarts too far behind for op catch-up gets a file copy;
// writes acknowledged during the copy are not lost. A second outage of the
// same member is repaired with a delta: jsync sends only the chunks of the
// primary's store that the member's store (a descendant of the first
// image) does not already have.
func TestFileCopy_RestartedMemberGetsDeltaAndKeepsConcurrentWrites(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	if testing.Short() {
		t.Skip("about 20s; skipped with -short")
	}
	c := newTCPCluster(t, filecopyTiming(), PlannerConfig{R: 3, DelayedReplacement: time.Hour}, "a", "b", "c")
	ctx, cancel := context.WithTimeout(bg, 90*time.Second)
	defer cancel()
	if err := c.node("a").CreateIndex(ctx, IndexSpec{Name: "fc", Shards: 1}); err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("lorem ipsum dolor sit amet ", 20)
	c.bulk(c.node("a"), "fc", 0, 3000, pad)
	c.waitFor(30*time.Second, "c caught up", func() bool {
		st := c.node("c").LocalStatus()
		return len(st) == 1 && st[0].LCP >= 3000
	})
	next := 3000
	const maxConcurrent = 1000 // docs written while c restarts and is copied
	outage := func(missed int) (sent int64, last int) {
		c.stop("c")
		stoppedAt := uint64(next)                             // c held every doc so far
		c.bulk(c.node("a"), "fc", next, next+missed, "fresh") // > MaxRetainOps: c needs a full copy
		next += missed
		// only once c is out of the in-sync set and the log is truncated
		// past it: if c restarts while the primary still retains its ops,
		// it catches up by replay and no file copy happens
		c.waitNeedsFullCopy("c", stoppedAt)
		before := c.syncs["a"].BytesSent() + c.syncs["b"].BytesSent()
		// concurrent ingest while c restarts and is copied. The writer
		// only reports: a failure reaches the test goroutine through
		// ingestDone, and cleanup stops and joins the writer if the test
		// ends early (a t.Fatal from it after the test ended panics).
		stopIngest := make(chan struct{})
		var stopOnce sync.Once
		stop := func() { stopOnce.Do(func() { close(stopIngest) }) }
		type ingestResult struct {
			last int
			err  error
		}
		ingestDone := make(chan ingestResult, 1)
		go func() {
			i := next
			var err error
			for err == nil {
				select {
				case <-stopIngest:
					ingestDone <- ingestResult{i, nil}
					return
				default:
				}
				if i >= next+maxConcurrent {
					// enough writes overlap the copy; an unthrottled writer
					// on a loaded machine outruns the copy (tens of
					// thousands of docs), and the churn, not the copy,
					// then decides how much the next copy must send
					<-stopIngest
					ingestDone <- ingestResult{i, nil}
					return
				}
				if err = c.tryBulk(c.node("a"), "fc", i, i+10, "during"); err == nil {
					i += 10
				}
			}
			<-stopIngest
			ingestDone <- ingestResult{i, fmt.Errorf("concurrent ingest at doc %d: %w", i, err)}
		}()
		t.Cleanup(func() {
			stop()
			<-ingestDone
		})
		c.start("c", "r2")
		c.waitFor(60*time.Second, "c back in sync", func() bool {
			cfg := c.node("a").Status(bg).Copysets[0].Shards["fc/0"]
			return cfg != nil && cfg.IsInSync("c")
		})
		stop()
		res := <-ingestDone
		ingestDone <- res // for the cleanup's join
		if res.err != nil {
			t.Fatal(res.err)
		}
		last = res.last
		next = last
		// every acknowledged write reached c
		c.waitFor(30*time.Second, "c has every acked doc", func() bool {
			lr := c.node("c").local(ShardKey{"fc", 0})
			if lr == nil {
				return false
			}
			for i := 0; i < last; i += 37 {
				if d, _ := lr.sh.Get(sess, fmt.Sprintf("d%05d", i)); d == nil {
					return false
				}
			}
			d, _ := lr.sh.Get(sess, fmt.Sprintf("d%05d", last-1))
			return d != nil
		})
		return c.syncs["a"].BytesSent() + c.syncs["b"].BytesSent() - before, last
	}
	storeSize := func() (size int64) {
		lr := c.node("c").local(ShardKey{"fc", 0})
		filepath.Walk(lr.sh.docsDir(), func(p string, info os.FileInfo, err error) error {
			if err == nil && !info.IsDir() {
				size += info.Size()
			}
			return nil
		})
		return
	}
	n0 := next
	first, last1 := outage(1500)
	size1 := storeSize()
	n1 := next
	second, last2 := outage(1500) // past MaxRetainOps by a margin: truncation lags it
	t.Logf("concurrent docs: first %d, second %d", last1-n0-1500, last2-n1-1500)
	size2 := storeSize()
	t.Logf("first file copy sent %d bytes (store %d); second sent %d (store %d); pushes a=%d b=%d, aborted a=%d b=%d",
		first, size1, second, size2, c.syncs["a"].Pushes(), c.syncs["b"].Pushes(), c.syncs["a"].Aborts(), c.syncs["b"].Aborts())
	if first == 0 || second == 0 {
		t.Fatal("no file copy happened")
	}
	if second*2 > size2 {
		t.Fatalf("second copy was not a delta: sent %d of %d bytes", second, size2)
	}
}

// A push that fails midway is discarded by the taker and retried; the
// taker's store is never a mixture.
func TestFileCopy_FailedPushIsRetried(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	t.Parallel()
	c := newTCPCluster(t, filecopyTiming(), PlannerConfig{R: 3, DelayedReplacement: time.Hour}, "a", "b", "c")
	ctx, cancel := context.WithTimeout(bg, 60*time.Second)
	defer cancel()
	if err := c.node("a").CreateIndex(ctx, IndexSpec{Name: "fc", Shards: 1}); err != nil {
		t.Fatal(err)
	}
	c.bulk(c.node("a"), "fc", 0, 300, "x")
	c.stop("c")
	c.bulk(c.node("a"), "fc", 300, 1500, "y")
	c.waitNeedsFullCopy("c", 300)
	for _, fs := range c.syncs {
		fs.FailNextPushes(1)
	}
	c.start("c", "r2")
	// two full copies (the failed push and its retry): on a loaded
	// machine that takes longer than eventually's 5s, as for the other
	// file copies of this file
	c.waitFor(60*time.Second, "c back in sync after a failed push", func() bool {
		cfg := c.node("a").Status(bg).Copysets[0].Shards["fc/0"]
		return cfg != nil && cfg.IsInSync("c")
	})
	aborted := c.syncs["a"].Aborts() + c.syncs["b"].Aborts()
	if aborted == 0 {
		c.logStatus()
		t.Fatal("the injected failure did not happen (see each node's FileCopies, PageCopies, CopyFallback above)")
	}
	lr := c.node("c").local(ShardKey{"fc", 0})
	if n := len(docRecs(sess, t, lr.sh)); n != 1500 {
		t.Fatalf("c has %d docs", n)
	}
	left, _ := filepath.Glob(filepath.Join(c.root, "c", "*", "*", "docs.yoga.*"))
	if len(left) != 0 {
		t.Fatalf("staging left behind: %v", left)
	}
}

// A push that hangs (its circuit died under load: jsync logs "no circuit
// avail" and never finishes or fails) must not stall the copy for the
// push's 6-hour timeout: the giver sees the taker's staging directory
// stop changing, cancels the push and copies again.
func TestFileCopy_HungPushIsAbandonedAndRetried(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	t.Parallel()
	c := newTCPCluster(t, filecopyTiming(), PlannerConfig{R: 3, DelayedReplacement: time.Hour}, "a", "b", "c")
	ctx, cancel := context.WithTimeout(bg, 60*time.Second)
	defer cancel()
	if err := c.node("a").CreateIndex(ctx, IndexSpec{Name: "fc", Shards: 1}); err != nil {
		t.Fatal(err)
	}
	c.bulk(c.node("a"), "fc", 0, 300, "x")
	c.stop("c")
	c.bulk(c.node("a"), "fc", 300, 1500, "y")
	c.waitNeedsFullCopy("c", 300)
	for _, fs := range c.syncs {
		fs.HangNextPushes(1)
	}
	c.start("c", "r2")
	c.waitFor(30*time.Second, "c back in sync after a hung push", func() bool {
		cfg := c.node("a").Status(bg).Copysets[0].Shards["fc/0"]
		return cfg != nil && cfg.IsInSync("c")
	})
	if c.syncs["a"].Aborts()+c.syncs["b"].Aborts() == 0 {
		c.logStatus()
		t.Fatal("the injected hang did not happen (see each node's FileCopies, PageCopies, CopyFallback above)")
	}
	lr := c.node("c").local(ShardKey{"fc", 0})
	if n := len(docRecs(sess, t, lr.sh)); n != 1500 {
		t.Fatalf("c has %d docs", n)
	}
}

// waitFor is eventuallyFor that, on timeout, logs every live node's
// shard state, so a stall can be told from slow progress.
func (c *tcpCluster) waitFor(d time.Duration, what string, f func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if f() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.mu.Lock()
	nodes := make(map[NodeID]*Node, len(c.nodes))
	for id, n := range c.nodes {
		nodes[id] = n
	}
	c.mu.Unlock()
	for id, n := range nodes {
		for _, st := range n.LocalStatus() {
			c.t.Logf("node %s: %+v", id, st)
		}
		if cs := n.Status(bg).Copysets; len(cs) > 0 {
			c.t.Logf("node %s view: %+v", id, cs[0].Shards)
		}
	}
	c.t.Fatalf("timed out after %v waiting for: %s", d, what)
}

func eventuallyFor(t *testing.T, d time.Duration, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if f() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", d, what)
}

// TLC (BriefReplication_ImageRegressBug.cfg) found that a late, older
// image of the same term could replace a newer one the taker had already
// installed and acked, so the primary counted the taker as holding ops it
// no longer had: an acked write lost after failover. The taker refuses an
// image that would take it back within its synced term, and an image that
// is not the one the copy session announced, before touching its store.
func TestFileCopy_RefusesOlderImageOfSameTerm(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	t.Parallel()
	root := t.TempDir()
	g := diskShard(t, filepath.Join(root, "giver"), "u1")
	defer g.Close()
	for i := 0; i < 50; i++ {
		mustApply(sess, t, g, 3, WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%03d", i), Source: []byte(`{"w":"x"}`)})
	}
	oldSnap := filepath.Join(root, "old-snap")
	oldImg, err := g.SnapshotDocs(sess, oldSnap)
	if err != nil {
		t.Fatal(err)
	}
	oldView := filepath.Join(root, "old") // kept: End removes the snapshot
	copyTree(t, oldSnap, oldView)
	if err := oldImg.End(sess); err != nil {
		t.Fatal(err)
	}
	for i := 50; i < 80; i++ {
		mustApply(sess, t, g, 3, WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%03d", i), Source: []byte(`{"w":"x"}`)})
	}
	newSnap := filepath.Join(root, "new-snap")
	newImg, err := g.SnapshotDocs(sess, newSnap)
	if err != nil {
		t.Fatal(err)
	}
	newView := filepath.Join(root, "new") // kept: End removes the snapshot
	copyTree(t, newSnap, newView)
	if err := newImg.End(sess); err != nil {
		t.Fatal(err)
	}
	tk := diskShard(t, filepath.Join(root, "taker"), "u1")
	defer tk.Close()
	install := func(view string, term int64, lcp, want uint64) error {
		staging, err := tk.StageDocStore()
		if err != nil {
			t.Fatal(err)
		}
		copyTree(t, view, staging)
		_, err = tk.InstallDocStore(sess, staging, term, lcp, want)
		return err
	}
	if err := install(newView, 3, newImg.LCP, newImg.LCP); err != nil {
		t.Fatal(err)
	}
	// the late, older image of the same term
	if err := install(oldView, 3, oldImg.LCP, oldImg.LCP); err == nil {
		t.Fatal("an older image of the same term was installed")
	}
	if n := len(docRecs(sess, t, tk)); n != 80 || tk.Meta().LCP != newImg.LCP {
		t.Fatalf("taker regressed: %d docs, LCP %d", n, tk.Meta().LCP)
	}
	// an image other than the one the session announced: refused untouched
	if err := install(newView, 4, newImg.LCP, newImg.LCP+7); err == nil {
		t.Fatal("an image at the wrong LCP was installed")
	}
	if n := len(docRecs(sess, t, tk)); n != 80 || tk.Meta().SyncedTerm != 3 {
		t.Fatalf("refused image changed the taker: %d docs, synced term %d", n, tk.Meta().SyncedTerm)
	}
	// an older image from a newer term is a legitimate resync
	if err := install(oldView, 5, oldImg.LCP, oldImg.LCP); err != nil {
		t.Fatalf("newer term: %v", err)
	}
	if n := len(docRecs(sess, t, tk)); n != 50 {
		t.Fatalf("after the newer-term image: %d docs", n)
	}
}

// gateCopier admits every push and makes none (frame-level tests).
type gateCopier struct{}

func (gateCopier) Expect(string) (func(), error) { return func() {}, nil }
func (gateCopier) Push(context.Context, NodeInfo, string, string, string) (int64, error) {
	return 0, errors.New("gateCopier pushes nothing")
}
func (gateCopier) Self() NodeID { return "gate" }

// A frame can arrive long after its sender gave up on it. The frame that
// ends an earlier try at a copy by files, arriving while a later try's
// files are still on their way, must not end that later copy: it would
// install whatever of the image has arrived.
func TestFileCopy_LateEndOfEarlierTryIsRefused(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	sh := diskShard(t, filepath.Join(t.TempDir(), "taker"), "u1")
	defer sh.Close()
	r := NewReplica(ReplicaConfig{Key: sh.Key(), Self: "c", Shard: sh, Transport: h.net.Endpoint("taker"),
		Env: h.envs["c"], Timing: fastTiming(), Files: gateCopier{}})
	defer r.Close()
	frame := func(req *ReplicateReq) (*ReplicateResp, error) {
		req.Shard, req.Primary, req.Term = sh.Key(), "a", 3
		return r.HandleReplicate(sess, bg, req)
	}
	if _, err := frame(&ReplicateReq{Kind: KindFileBegin, File: "give-1"}); err != nil {
		t.Fatal(err)
	}
	// the giver gives that try up and begins another, whose files are on their way
	second, err := frame(&ReplicateReq{Kind: KindFileBegin, File: "give-2"})
	if err != nil {
		t.Fatal(err)
	}
	// the end frame of the first try arrives only now
	frame(&ReplicateReq{Kind: KindFileEnd, File: "give-1", CopyLCP: 50})
	st, err := frame(&ReplicateReq{Kind: KindFileStatus, File: "give-2"})
	if err != nil {
		t.Fatal(err)
	}
	if st.Activity == -1 {
		t.Fatal("the late end frame of an earlier try ended the copy in progress")
	}
	if _, err := os.Stat(second.Path); err != nil {
		t.Fatalf("the late end frame of an earlier try consumed the staging directory of the copy in progress: %v", err)
	}
}

// A store whose commits are acknowledged before they are synced (async
// durability) says, when it is opened after a stop that was not clean,
// that it may have lost some of them. After a clean close it has not,
// and neither has a store that syncs every commit.
func TestShard_KnowsItMayHaveLostOps(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	root := t.TempDir()
	for _, async := range []bool{true, false} {
		dir := filepath.Join(root, fmt.Sprintf("live-%v", async))
		sh := diskShard(t, dir, "u1")
		sh.SetDurability(sess, async, time.Hour)
		for i := 0; i < 5; i++ {
			mustApply(sess, t, sh, 3, WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%d", i), Source: []byte(`{"w":"x"}`)})
		}
		// the store as a crash now leaves it: its files, never closed
		snap := filepath.Join(root, fmt.Sprintf("snap-%v", async))
		img, err := sh.SnapshotDocs(sess, snap)
		if err != nil {
			t.Fatal(err)
		}
		crashed := filepath.Join(root, fmt.Sprintf("crashed-%v", async))
		copyTree(t, snap, filepath.Join(crashed, filepath.Base(sh.docsDir())))
		if err := img.End(sess); err != nil {
			t.Fatal(err)
		}
		if err := sh.Close(); err != nil {
			t.Fatal(err)
		}
		reopen := func(dir string, want bool, what string) *Shard {
			t.Helper()
			sh := diskShard(t, dir, "u1")
			if got := sh.MayHaveLostOps(); got != want {
				sh.Close()
				t.Fatalf("async %v, %s: MayHaveLostOps = %v, want %v", async, what, got, want)
			}
			return sh
		}
		reopen(dir, false, "after a clean close").Close()
		reopen(dir, false, "after a second clean close").Close()
		reopen(crashed, async, "after a crash").Close()
		if !async {
			continue
		}
		// a clean close does not undo it: the replica has to (FoundOps)
		cr := reopen(crashed, true, "after a crash, then a clean close")
		cr.FoundOps()
		cr.Close()
		cr = reopen(crashed, false, "once its replica has dealt with it")
		// and the store is async still: a crash now loses commits again
		if !cr.Meta().Async {
			t.Fatal("the store forgot that its commits are not synced")
		}
		cr.Close()
	}
}
