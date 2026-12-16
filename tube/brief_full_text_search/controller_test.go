package brief

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func readLease(t *testing.T, cp ControlPlane) (LeaseRec, int64) {
	t.Helper()
	var l LeaseRec
	ver, err := GetRecord(context.Background(), cp, TableCtl, KeyLeader, &l)
	if err != nil && err != ErrNotFound {
		t.Fatal(err)
	}
	return l, ver
}

func controllers(c *testCluster) []NodeID {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []NodeID
	for id, n := range c.nodes {
		if n.IsController() {
			out = append(out, id)
		}
	}
	return out
}

// While every node is live, exactly one holds the lease, the holder and
// epoch never change, at most one node believes it leads at any instant,
// and renewal writes about twice per lease period, not every tick.
func TestControllerLease_SingleHolder(t *testing.T) {
	t.Parallel()
	// a 1 s lease, not the test clusters' 200 ms: renewal comes when half
	// is left, and under a loaded parallel suite a 100 ms scheduling stall
	// let a 200 ms lease lapse and move, a failure this test is not about
	c := &testCluster{t: t, net: NewMemNetwork(), cp: NewMemControlPlane(), mem: NewMemMembership(),
		nodes: map[NodeID]*Node{}, infos: map[NodeID]NodeInfo{},
		tweak: func(cfg *NodeConfig) { cfg.LeaseDur = time.Second }}
	t.Cleanup(c.close)
	for i, id := range []NodeID{"a", "b", "c", "d", "e"} {
		c.add(NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i%3)})
	}
	eventually(t, "a controller", func() bool { return len(controllers(c)) == 1 })
	first, _ := readLease(t, c.cp)
	if first.Holder == "" || first.Epoch != 1 {
		t.Fatalf("lease %+v", first)
	}
	w0 := c.leaseWrites()
	const watch = 3 * time.Second
	end := time.Now().Add(watch)
	for time.Now().Before(end) {
		if ids := controllers(c); len(ids) > 1 {
			t.Fatalf("two controllers at once: %v", ids)
		}
		if l, _ := readLease(t, c.cp); l.Holder != first.Holder || l.Epoch != first.Epoch {
			t.Fatalf("lease moved without a failure: %+v -> %+v", first, l)
		}
		time.Sleep(3 * time.Millisecond)
	}
	// LeaseDur 1s: a renewal when less than half remains, so about one
	// write per 500ms, 6 in the watch. Ticks are every 20ms; writing on
	// each would be 150.
	writes := c.leaseWrites() - w0
	if writes < 3 || writes > 30 {
		t.Fatalf("%d lease writes in %v", writes, watch)
	}
}

// A holder that loses its membership lease (cut off from Tube) stops
// leading at once and is replaced without waiting for its lease to
// expire; the epoch advances.
func TestControllerLease_TakeoverWhenHolderNotLive(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, "a", "b", "c")
	eventually(t, "a controller", func() bool { return len(controllers(c)) == 1 })
	old, _ := readLease(t, c.cp)
	holder := c.node(old.Holder)
	c.mem.SetLive(old.Holder, false) // node keeps running: a partition, not a crash
	eventually(t, "old holder steps down", func() bool { return !holder.IsController() })
	eventually(t, "takeover", func() bool {
		l, _ := readLease(t, c.cp)
		return l.Holder != old.Holder && l.Holder != "" && c.node(l.Holder).IsController()
	})
	l, _ := readLease(t, c.cp)
	if l.Epoch != old.Epoch+1 {
		t.Fatalf("epoch %d -> %d", old.Epoch, l.Epoch)
	}
	// it never regains the lease while cut off
	time.Sleep(300 * time.Millisecond)
	if holder.IsController() {
		t.Fatal("cut-off node leads")
	}
}

// A holder that stops (frozen or crashed) but is still listed live is
// replaced only after its lease expires plus the clock-drift bound.
func TestControllerLease_TakeoverAfterExpiry(t *testing.T) {
	t.Parallel()
	// a 1 s lease, as in TestControllerLease_SingleHolder: under a loaded
	// parallel suite a stall let the holder's 200 ms lease lapse and move
	// before it was stopped, and the new holder's fresh lease was then
	// taken for the stopped one's last renewal
	c := &testCluster{t: t, net: NewMemNetwork(), cp: NewMemControlPlane(), mem: NewMemMembership(),
		nodes: map[NodeID]*Node{}, infos: map[NodeID]NodeInfo{},
		tweak: func(cfg *NodeConfig) { cfg.LeaseDur = time.Second }}
	t.Cleanup(c.close)
	for i, id := range []NodeID{"a", "b", "c"} {
		c.add(NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i%3)})
	}
	eventually(t, "a controller", func() bool { return len(controllers(c)) == 1 })
	old, _ := readLease(t, c.cp)
	// stop it without telling membership
	c.mu.Lock()
	n := c.nodes[old.Holder]
	delete(c.nodes, old.Holder)
	c.mu.Unlock()
	n.Close()
	stopped, _ := readLease(t, c.cp) // its last renewal
	if stopped.Holder != old.Holder || stopped.Epoch != old.Epoch {
		t.Fatalf("the lease moved before its holder was stopped (a stall longer than half a lease): %+v -> %+v", old, stopped)
	}
	cfg := clusterNodeConfig(NodeInfo{}, c)
	cfg.fill()
	drift := cfg.ClockDrift
	var took time.Time
	eventuallyFor(t, 3*time.Second, "takeover after expiry", func() bool {
		l, _ := readLease(t, c.cp)
		if l.Holder != old.Holder {
			took = time.Now()
			return true
		}
		return false
	})
	if took.Before(stopped.Until.Add(drift)) {
		t.Fatalf("taken over at %v, before expiry %v + drift %v", took, stopped.Until, drift)
	}
	l, _ := readLease(t, c.cp)
	if l.Epoch != old.Epoch+1 {
		t.Fatalf("epoch %d -> %d", old.Epoch, l.Epoch)
	}
}

// Without a valid membership lease a node never writes the controller
// lease.
func TestControllerLease_NotTakenWithoutMembershipLease(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t)
	c.mem.SetLive("a", false)
	n, err := StartNode(context.Background(), clusterNodeConfig(NodeInfo{ID: "a"}, c))
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	time.Sleep(300 * time.Millisecond)
	if _, ver := readLease(t, c.cp); ver != 0 || n.IsController() {
		t.Fatalf("lease taken without membership: ver %d", ver)
	}
	c.mem.SetLive("a", true)
	eventually(t, "lease once live", n.IsController)
}
