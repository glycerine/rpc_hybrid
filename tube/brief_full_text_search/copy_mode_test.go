package brief

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// TestLocalCluster_OnDiskCopyIsFileCopy: a member of an on-disk local
// cluster (brief serve -local -data, the web demo) that falls too far
// behind is refilled by a file copy (jsync), as on a networked node; page
// copies are only for in-memory shards, which have no files.
func TestLocalCluster_OnDiskCopyIsFileCopy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 3, DataDir: t.TempDir(), Timing: filecopyTiming(), KeepOps: 100})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	if err := lc.Nodes[0].CreateIndex(ctx, IndexSpec{Name: "lf", Shards: 1}); err != nil {
		t.Fatal(err)
	}
	load := func(from, to int) {
		t.Helper()
		var reqs []WriteReq
		for i := from; i < to; i++ {
			reqs = append(reqs, idx(fmt.Sprintf("d%05d", i), "body", "local file copy words"))
		}
		for i := 0; i < len(reqs); i += 100 {
			if _, err := lc.Nodes[0].Bulk(ctx, "lf", reqs[i:min(i+100, len(reqs))]); err != nil {
				t.Fatal(err)
			}
		}
	}
	load(0, 100)
	var prim *Node
	var backup NodeID
	eventuallyFor(t, 30*time.Second, "a primary with two in-sync backups", func() bool {
		for _, n := range lc.Nodes {
			if st, ok := primaryStatus(n); ok && len(st.InSync) == 3 {
				prim = n
				for _, m := range st.InSync {
					if m != st.Node {
						backup = m
					}
				}
				return true
			}
		}
		return false
	})
	lc.Net.Isolate(backup)
	load(100, 2000) // more than MaxRetainOps: the backup needs a full copy
	eventuallyFor(t, 30*time.Second, "the isolated backup leaves the in-sync set", func() bool {
		st, _ := primaryStatus(prim)
		return !slices.Contains(st.InSync, backup)
	})
	eventuallyFor(t, 30*time.Second, "the primary's op log truncated past the backup", func() bool {
		st, _ := primaryStatus(prim)
		return st.OplogLow > 101
	})
	lc.Net.Heal()
	eventuallyFor(t, 60*time.Second, "the backup is copied back in", func() bool {
		st, _ := primaryStatus(prim)
		return slices.Contains(st.InSync, backup) && st.LCP == 2000
	})
	st, _ := primaryStatus(prim)
	if st.FileCopies == 0 || st.PageCopies != 0 {
		t.Fatalf("want a file copy and no page copy: %+v", st)
	}
}

// TestFileCopy_BusyIsNotImpossible: a node already taking a file copy
// answers a second with ErrFileCopyBusy, which the giver retries later;
// not ErrNoFileCopy, which means the taker cannot take files at all (an
// in-memory shard) and is the only reason for a page copy.
func TestFileCopy_BusyIsNotImpossible(t *testing.T) {
	tr, _, err := ListenRPCTransport("busy", "127.0.0.1:0", testRPCConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	fs, err := NewRPCFileSync(tr)
	if err != nil {
		t.Fatal(err)
	}
	release, err := fs.Expect("giver-1")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	_, err = fs.Expect("giver-2")
	if !errors.Is(err, ErrFileCopyBusy) || errors.Is(err, ErrNoFileCopy) {
		t.Fatalf("second Expect: %v", err)
	}
	// and the code survives the wire
	if back := toWire(err).toErr(); !errors.Is(back, ErrFileCopyBusy) || errors.Is(back, ErrNoFileCopy) {
		t.Fatalf("over the wire: %v", back)
	}
}
