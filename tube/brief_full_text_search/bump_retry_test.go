package brief

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// failBumpCP fails every write of the placement version while fail is set.
type failBumpCP struct {
	ControlPlane
	fail atomic.Bool
}

func (c *failBumpCP) CAS(ctx context.Context, table, key string, old int64, val []byte) (int64, error) {
	if c.fail.Load() && table == TableCtl && key == KeyVersion {
		return 0, errors.New("injected: control plane unavailable")
	}
	return c.ControlPlane.CAS(ctx, table, key, old, val)
}

// TestPlacement_FailedBumpIsRetried: a placement change is followed by a
// version bump, which makes the nodes reload. When the bump failed (it
// was only logged), the change was in the control plane and no node
// reloaded for it until some later, unrelated bump. The bump is owed and
// retried until it is made.
func TestPlacement_FailedBumpIsRetried(t *testing.T) {
	ctx := context.Background()
	cp := &failBumpCP{ControlPlane: NewMemControlPlane()}
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 1, CP: cp})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	if err := lc.LoadDocs(ctx, "a", 1, []WriteReq{idx("1", "t", "x")}); err != nil {
		t.Fatal(err)
	}
	n := lc.Nodes[0]
	v0, err := ReadVersion(ctx, cp)
	if err != nil {
		t.Fatal(err)
	}
	cp.fail.Store(true)
	env := &nodeEnv{n: n}
	if _, err := env.UpdateShardCfg(ctx, ShardKey{"a", 0}, func(cur *ShardCfg) (*ShardCfg, error) { return cur, nil }); err != nil {
		t.Fatal(err)
	}
	cp.fail.Store(false)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if v, _ := ReadVersion(ctx, cp); v > v0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("the placement version stayed %d: the failed bump was never retried", v0)
}
