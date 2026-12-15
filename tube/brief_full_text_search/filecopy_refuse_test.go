package brief

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glycerine/yogadb"
)

// TestFileCopy_FloorAboveGCPRefusedBeforeSwap: an image whose op-log floor
// is above the GCP it would have is refused, but the check ran after the
// image had replaced the store (and the old store was deleted): the shard
// was left with its old meta over the image's documents and its index
// closed. A refused image leaves the store as it was.
func TestFileCopy_FloorAboveGCPRefusedBeforeSwap(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	root := t.TempDir()
	g := diskShard(t, filepath.Join(root, "giver"), "u1")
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
	// the image's meta claims its op log begins far above its LCP
	m, err := readImageMeta(staging)
	if err != nil {
		t.Fatal(err)
	}
	m.OplogLow = m.LCP + 10
	db, err := yogadb.OpenFlexDB(staging, yogaConfig())
	if err != nil {
		t.Fatal(err)
	}
	db.AllowReads()
	tx := newStoreTx(sess.on(db))
	if err := putMeta(tx, &m); err != nil {
		t.Fatal(err)
	}
	if err := tx.commit(); err != nil {
		t.Fatal(err)
	}
	db.Close()

	before := tk.Meta()
	if _, err := tk.InstallDocStore(sess, staging, 2, m.LCP, m.LCP); err == nil || !strings.Contains(err.Error(), "floor") {
		t.Fatalf("install an image with its floor above its GCP: %v; want refused", err)
	}
	if d, _ := tk.Get(sess, "mine"); d == nil {
		t.Fatal("taker store replaced by a refused image")
	}
	if d, _ := tk.Get(sess, "g1"); d != nil {
		t.Fatal("refused image visible")
	}
	if tk.Meta().LCP != before.LCP {
		t.Fatalf("meta LCP %d; want %d", tk.Meta().LCP, before.LCP)
	}
	ops, _ := mustApply(sess, t, tk, 1, idx("after", "t", "still writable"))
	if err := tk.WaitIndexed(context.Background(), ops[len(ops)-1].Seq); err != nil {
		t.Fatal(err)
	}
	if n, err := tk.DocCount(); err != nil || n != 2 {
		t.Fatalf("index after a refused install: %d docs, %v; want 2", n, err)
	}
	if res := search(t, tk, "writable"); len(res) != 1 {
		t.Fatalf("search after a refused install: %v", res)
	}
}

// heldCopier records whether the gate it admitted a giver through is held.
type heldCopier struct{ held atomic.Bool }

func (c *heldCopier) Expect(string) (func(), error) {
	if !c.held.CompareAndSwap(false, true) {
		return nil, ErrFileCopyBusy
	}
	return func() { c.held.Store(false) }, nil
}
func (*heldCopier) Push(context.Context, NodeInfo, string, string, string) (int64, error) {
	return 0, errors.New("heldCopier pushes nothing")
}
func (*heldCopier) Self() NodeID { return "held" }

// TestFileCopy_GiverGoneReleasesGate: a taker admits one file copy at a
// time per node (the gate), and held it until its giver ended or aborted
// the copy. A giver that went away (crashed, or deposed and silent) left
// the gate shut for good: every later file copy to the node was refused
// as busy, and the staging directory stayed. A copy whose giver sends
// nothing (a live giver asks after it every CopyStallTimeout/10) for
// twice CopyStallTimeout is dropped.
func TestFileCopy_GiverGoneReleasesGate(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	sh := diskShard(t, filepath.Join(t.TempDir(), "taker"), "u1")
	defer sh.Close()
	tm := fastTiming()
	tm.CopyStallTimeout = 100 * time.Millisecond
	files := &heldCopier{}
	r := NewReplica(ReplicaConfig{Key: sh.Key(), Self: "c", Shard: sh, Transport: h.net.Endpoint("taker"),
		Env: h.envs["c"], Timing: tm, Files: files})
	defer r.Close()
	frame := func(req *ReplicateReq) (*ReplicateResp, error) {
		req.Shard, req.Primary, req.Term = sh.Key(), "a", 3
		return r.HandleReplicate(sess, bg, req)
	}
	begin, err := frame(&ReplicateReq{Kind: KindFileBegin, File: "give-1"})
	if err != nil {
		t.Fatal(err)
	}
	// a live giver: asks after its copy, which stays
	for i := 0; i < 5; i++ {
		time.Sleep(60 * time.Millisecond)
		if st, err := frame(&ReplicateReq{Kind: KindFileStatus, File: "give-1"}); err != nil || st.Activity == -1 {
			t.Fatalf("a copy whose giver asks after it was dropped: %+v %v", st, err)
		}
	}
	// the giver goes away
	deadline := time.Now().Add(5 * time.Second)
	for files.held.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the gate stays shut after the giver went away")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(begin.Path); !os.IsNotExist(err) {
		t.Fatalf("the abandoned copy's staging directory: %v; want it removed", err)
	}
	if st, _ := frame(&ReplicateReq{Kind: KindFileStatus, File: "give-1"}); st == nil || st.Activity != -1 {
		t.Fatalf("status of the dropped copy: %+v; want Activity -1 (no longer expected)", st)
	}
}
