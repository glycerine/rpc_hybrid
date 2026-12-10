package brief

import (
	"context"
	"sync"
	"testing"
	"time"
)

// cpGate holds back the control-plane calls of chosen nodes: a node that
// is held does not learn of a new index, as one that is slow or starved
// of CPU does not.
type cpGate struct {
	mu   sync.Mutex
	held map[NodeID]chan struct{}
}

func (g *cpGate) hold(id NodeID) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.held == nil {
		g.held = map[NodeID]chan struct{}{}
	}
	if g.held[id] == nil {
		g.held[id] = make(chan struct{})
	}
}

func (g *cpGate) release(id NodeID) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if ch := g.held[id]; ch != nil {
		close(ch)
		delete(g.held, id)
	}
}

func (g *cpGate) wait(ctx context.Context, id NodeID) error {
	g.mu.Lock()
	ch := g.held[id]
	g.mu.Unlock()
	if ch == nil {
		return nil
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type gatedCP struct {
	ControlPlane
	id NodeID
	g  *cpGate
}

func (c *gatedCP) Get(ctx context.Context, table, key string) (Versioned, error) {
	if err := c.g.wait(ctx, c.id); err != nil {
		return Versioned{}, err
	}
	return c.ControlPlane.Get(ctx, table, key)
}

func (c *gatedCP) List(ctx context.Context, table string) ([]Versioned, error) {
	if err := c.g.wait(ctx, c.id); err != nil {
		return nil, err
	}
	return c.ControlPlane.List(ctx, table)
}

// gatedCluster is a cluster of a, b and c whose nodes read the control
// plane through gate. It returns a node to create an index from and
// another, which is not the controller, to hold back.
func gatedCluster(t *testing.T, replicaTimeout time.Duration) (c *testCluster, gate *cpGate, from *Node, slow NodeID) {
	gate = &cpGate{}
	c = newTestCluster(t)
	c.tweak = func(cfg *NodeConfig) {
		cfg.CP = &gatedCP{ControlPlane: cfg.CP, id: cfg.Info.ID, g: gate}
		cfg.Timing.ReplicaTimeout = replicaTimeout
	}
	ids := []string{"a", "b", "c"}
	for i, id := range ids {
		c.add(NodeInfo{ID: id, Domain: "rack" + string(rune('0'+i))})
	}
	t.Cleanup(func() { // before the cluster's close
		for _, id := range ids {
			gate.release(id)
		}
	})
	eventuallyFor(t, 30*time.Second, "a controller", func() bool {
		for _, id := range ids {
			if c.node(id).IsController() {
				from = c.node(id)
				return true
			}
		}
		return false
	})
	for _, id := range ids {
		if id != from.ID() {
			return c, gate, from, id
		}
	}
	return
}

// An index is created with every member of each shard in sync. A member
// that has not opened the shard yet (it learns of it at its next poll of
// the control plane, later on a busy machine) cannot take the first
// write: the primary waits for it, and after ReplicaTimeout drops it,
// with a new term and a full copy to get it back. Under load the
// differential tests saw _primary_term 3 and 5 on a new index. So a
// create returns when the members have opened their shards.
func TestCreateIndex_ReturnsWhenItsReplicasAreOpen(t *testing.T) {
	c, gate, from, slow := gatedCluster(t, 30*time.Second)
	gate.hold(slow)
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		done <- from.CreateIndex(ctx, IndexSpec{Name: "ready", Shards: 4})
	}()
	select {
	case err := <-done:
		t.Fatalf("CreateIndex returned (%v) while node %s could not have opened its replicas", err, slow)
	case <-time.After(300 * time.Millisecond):
	}
	gate.release(slow)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	v := from.curView()
	sm := v.maps["ready"]
	if sm == nil || len(sm.Copysets) != 4 {
		t.Fatalf("shard map of the new index: %+v", sm)
	}
	for i := range sm.Copysets {
		k := ShardKey{"ready", i}
		_, cfg := v.shardCfg(k)
		if cfg == nil || len(cfg.InSync) != 3 {
			t.Fatalf("config of %s: %+v", k, cfg)
		}
		for _, m := range cfg.InSync {
			if lr := c.node(m).local(k); lr == nil || lr.uuid != sm.UUID {
				t.Fatalf("CreateIndex returned, and in-sync member %s has not opened %s", m, k)
			}
		}
	}
	// and the first write finds them all: no member is dropped
	res := c.bulk("ready", WriteReq{Op: OpIndex, ID: "d1", Source: []byte(`{"t":"x"}`)})
	if res[0].Error != "" || res[0].Term != 1 {
		t.Fatalf("first write to the new index: %+v", res[0])
	}
}

// The wait has an end: a member that is live and does not open its
// shards does not keep the index from being created. The primary drops
// it at the first write, as it does any member that lags.
func TestCreateIndex_DoesNotWaitForEverForAMember(t *testing.T) {
	_, gate, from, slow := gatedCluster(t, 150*time.Millisecond)
	gate.hold(slow)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	t0 := time.Now()
	if err := from.CreateIndex(ctx, IndexSpec{Name: "ready", Shards: 2}); err != nil {
		t.Fatalf("CreateIndex with a member that does not open its shards: %v", err)
	}
	if d := time.Since(t0); d > 20*time.Second {
		t.Fatalf("CreateIndex took %v", d)
	}
}
