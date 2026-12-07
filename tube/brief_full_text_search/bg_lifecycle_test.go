package brief

import (
	"context"
	"testing"
	"time"
)

// Background plugin work (alerting, ISM, reports, async search) must end
// when its node closes, and must not hold anything shared with other
// clusters in the process. A run hung for minutes: an earlier test's
// alerting runner, its node gone, sat in CreateIndex under a 5-minute
// context while holding a package-global lock that the next test's
// notifications request then waited on.

// lifeCtx ends when the node closes, long before its timeout.
func TestNode_LifeCtxEndsWhenNodeCloses(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	n := c.node("a")
	ctx, cancel := n.lifeCtx(time.Hour)
	defer cancel()
	c.kill("a")
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("background context outlived its node")
	}
}

// The lock that serializes creating a plugin's system index belongs to one
// API: a create stuck on one cluster does not stop another's.
func TestPlg_EnsureLockIsPerAPI(t *testing.T) {
	c1 := newTestCluster(t, "a", "b", "c")
	c2 := newTestCluster(t, "a", "b", "c")
	a1 := NewESHandler(c1.any(), ESConfig{}).(*esAPI)
	a2 := NewESHandler(c2.any(), ESConfig{}).(*esAPI)
	mu := plgEnsureLock(a1)
	mu.Lock() // as a create stuck on cluster 1
	defer mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a2.plgEnsure(ctx, notifyIdx); err != nil {
		t.Fatalf("cluster 2 blocked by cluster 1's plugin index lock: %v", err)
	}
}
