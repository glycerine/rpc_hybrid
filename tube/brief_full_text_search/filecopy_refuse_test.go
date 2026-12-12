package brief

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/glycerine/yogadb"
)

// TestFileCopy_FloorAboveGCPRefusedBeforeSwap: an image whose op-log floor
// is above the GCP it would have is refused, but the check ran after the
// image had replaced the store (and the old store was deleted): the shard
// was left with its old meta over the image's documents and its index
// closed. A refused image leaves the store as it was.
func TestFileCopy_FloorAboveGCPRefusedBeforeSwap(t *testing.T) {
	root := t.TempDir()
	g := diskShard(t, filepath.Join(root, "giver"), "u1")
	defer g.Close()
	mustApply(t, g, 1, idx("g1", "t", "x"))
	view := filepath.Join(root, "view")
	img, err := g.SnapshotDocs(view)
	if err != nil {
		t.Fatal(err)
	}
	defer img.End()
	tk := diskShard(t, filepath.Join(root, "taker"), "u1")
	defer tk.Close()
	mustApply(t, tk, 1, idx("mine", "t", "keep me"))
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
	tx := newStoreTx(db)
	if err := putMeta(tx, &m); err != nil {
		t.Fatal(err)
	}
	if err := tx.commit(); err != nil {
		t.Fatal(err)
	}
	db.Close()

	before := tk.Meta()
	if _, err := tk.InstallDocStore(staging, 2, m.LCP, m.LCP); err == nil || !strings.Contains(err.Error(), "floor") {
		t.Fatalf("install an image with its floor above its GCP: %v; want refused", err)
	}
	if d, _ := tk.Get("mine"); d == nil {
		t.Fatal("taker store replaced by a refused image")
	}
	if d, _ := tk.Get("g1"); d != nil {
		t.Fatal("refused image visible")
	}
	if tk.Meta().LCP != before.LCP {
		t.Fatalf("meta LCP %d; want %d", tk.Meta().LCP, before.LCP)
	}
	ops, _ := mustApply(t, tk, 1, idx("after", "t", "still writable"))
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
