package brief

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/glycerine/yogadb"
)

// TestNode_ReconcileAfterCloseOpensNothing: Close empties the node's
// replica map before it waits for the poll loop, and a reconcile can also
// run on a request's goroutine (esUpdate's reload). A reconcile then
// found none of the node's shards open and opened each shard's store
// again, while the first was still open: two stores on one directory.
// Once the node is closing, reconcile opens nothing.
func TestNode_ReconcileAfterCloseOpensNothing(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	ctx := context.Background()
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 1, DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := lc.LoadDocs(ctx, "a", 2, []WriteReq{idx("1", "t", "x"), idx("2", "t", "y")}); err != nil {
		t.Fatal(err)
	}
	n := lc.Nodes[0]
	if n.local(ShardKey{"a", 0}) == nil || n.local(ShardKey{"a", 1}) == nil {
		t.Fatal("the shards are not open on the node")
	}
	var opens atomic.Int64
	saved := yogaConfigHook
	defer func() { yogaConfigHook = saved }()
	yogaConfigHook = func(*yogadb.Config) { opens.Add(1) }

	lc.Close()
	n.recMu.Lock()
	n.reconcile(sess, n.curView())
	n.recMu.Unlock()
	if o := opens.Load(); o != 0 {
		t.Fatalf("a reconcile of a closed node opened %d stores", o)
	}
}
