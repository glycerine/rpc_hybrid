package brief

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/glycerine/rpc_hybrid/tube"
)

// controlPlaneConformance is the behavior every ControlPlane must have;
// it runs against MemControlPlane and TubeControlPlane.
func controlPlaneConformance(t *testing.T, cp ControlPlane) {
	controlPlaneSuite(t, cp, t.Run)
}

// controlPlaneFlat runs the suite's cases one after another on t, for a
// test inside a synctest bubble, where t.Run is not allowed.
func controlPlaneFlat(t *testing.T, cp ControlPlane) {
	controlPlaneSuite(t, cp, func(name string, f func(t *testing.T)) bool {
		t.Logf("control plane case %s", name)
		f(t)
		return !t.Failed()
	})
}

func controlPlaneSuite(t *testing.T, cp ControlPlane, run func(name string, f func(t *testing.T)) bool) {
	ctx, cancel := context.WithTimeout(bg, 60*time.Second)
	defer cancel()
	run("GetMissing", func(t *testing.T) {
		if _, err := cp.Get(ctx, "t1", "nokey"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("want not found, got %v", err)
		}
		if _, err := cp.Get(ctx, "no-such-table", "k"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("missing table: want not found, got %v", err)
		}
	})
	// Test drive: concurrent writers. Exactly one concurrent create wins;
	// concurrent read-modify-write through UpdateRecord loses no update;
	// every successful CAS yields a distinct, larger version.
	run("ConcurrentCreatorsOneWinner", func(t *testing.T) {
		const W = 6
		var wg sync.WaitGroup
		wins := make(chan int, W)
		for w := 0; w < W; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				if _, err := cp.CAS(ctx, "race", "k", 0, []byte(fmt.Sprint(w))); err == nil {
					wins <- w
				} else if !errors.Is(err, ErrCASConflict) {
					t.Errorf("create: %v", err)
				}
			}(w)
		}
		wg.Wait()
		close(wins)
		var won []int
		for w := range wins {
			won = append(won, w)
		}
		if len(won) != 1 {
			t.Fatalf("%d concurrent creates won: %v", len(won), won)
		}
		got, err := cp.Get(ctx, "race", "k")
		if err != nil || string(got.Val) != fmt.Sprint(won[0]) {
			t.Fatalf("stored %q, winner %d: %v", got.Val, won[0], err)
		}
	})
	run("ConcurrentUpdatesNoneLost", func(t *testing.T) {
		const W, K = 4, 8
		var wg sync.WaitGroup
		var mu sync.Mutex
		seen := map[int64]bool{}
		for w := 0; w < W; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < K; i++ {
					v, err := UpdateRecord(ctx, cp, "race", "counter", func(old *LeaseRec) (*LeaseRec, error) {
						n := LeaseRec{Holder: "counter"}
						if old != nil {
							n.Epoch = old.Epoch
						}
						n.Epoch++
						return &n, nil
					})
					if err != nil {
						t.Errorf("update: %v", err)
						return
					}
					mu.Lock()
					if seen[v.Epoch] {
						t.Errorf("two updates both wrote %d: one was lost", v.Epoch)
					}
					seen[v.Epoch] = true
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		var final LeaseRec
		if _, err := GetRecord(ctx, cp, "race", "counter", &final); err != nil {
			t.Fatal(err)
		}
		if final.Epoch != W*K {
			t.Fatalf("counter %d after %d increments: updates lost", final.Epoch, W*K)
		}
	})
	run("CreateOnlyIfAbsent", func(t *testing.T) {
		v1, err := cp.CAS(ctx, "t1", "k", 0, []byte("one"))
		if err != nil || v1 <= 0 {
			t.Fatalf("create: %v %v", v1, err)
		}
		if _, err := cp.CAS(ctx, "t1", "k", 0, []byte("x")); !errors.Is(err, ErrCASConflict) {
			t.Fatalf("second create: want conflict, got %v", err)
		}
		got, err := cp.Get(ctx, "t1", "k")
		if err != nil || string(got.Val) != "one" || got.Version != v1 {
			t.Fatalf("got %+v %v", got, err)
		}
	})
	run("VersionCAS", func(t *testing.T) {
		v1, err := cp.CAS(ctx, "t1", "v", 0, []byte("a"))
		if err != nil {
			t.Fatal(err)
		}
		v2, err := cp.CAS(ctx, "t1", "v", v1, []byte("b"))
		if err != nil || v2 <= v1 {
			t.Fatalf("update: %v %v", v2, err)
		}
		if _, err := cp.CAS(ctx, "t1", "v", v1, []byte("c")); !errors.Is(err, ErrCASConflict) {
			t.Fatalf("stale version: want conflict, got %v", err)
		}
		if _, err := cp.CAS(ctx, "t1", "absent", 5, []byte("c")); !errors.Is(err, ErrCASConflict) {
			t.Fatalf("version CAS on absent key: want conflict, got %v", err)
		}
		got, _ := cp.Get(ctx, "t1", "v")
		if string(got.Val) != "b" || got.Version != v2 {
			t.Fatalf("got %+v", got)
		}
	})
	run("DeleteIsVersioned", func(t *testing.T) {
		v1, _ := cp.CAS(ctx, "t2", "d", 0, []byte("a"))
		v2, _ := cp.CAS(ctx, "t2", "d", v1, []byte("b"))
		if err := cp.Delete(ctx, "t2", "d", v1); !errors.Is(err, ErrCASConflict) {
			t.Fatalf("stale delete: %v", err)
		}
		if err := cp.Delete(ctx, "t2", "d", v2); err != nil {
			t.Fatal(err)
		}
		if _, err := cp.Get(ctx, "t2", "d"); !errors.Is(err, ErrNotFound) {
			t.Fatal("deleted key still present")
		}
		if err := cp.Delete(ctx, "t2", "d", v2); !errors.Is(err, ErrNotFound) {
			t.Fatalf("delete of absent key: %v", err)
		}
		// recreate after delete
		if _, err := cp.CAS(ctx, "t2", "d", 0, []byte("again")); err != nil {
			t.Fatalf("recreate: %v", err)
		}
	})
	run("ListSortedPerTable", func(t *testing.T) {
		for _, k := range []string{"c", "a", "b"} {
			if _, err := cp.CAS(ctx, "t3", k, 0, []byte("val-"+k)); err != nil {
				t.Fatal(err)
			}
		}
		cp.CAS(ctx, "t3x", "z", 0, []byte("other table"))
		l, err := cp.List(ctx, "t3")
		if err != nil || len(l) != 3 || l[0].Key != "a" || l[2].Key != "c" || string(l[1].Val) != "val-b" || l[0].Version <= 0 {
			t.Fatalf("%+v %v", l, err)
		}
		if l, err := cp.List(ctx, "never-written"); err != nil || len(l) != 0 {
			t.Fatalf("missing table: %v %v", l, err)
		}
	})
	run("ListPrefix", func(t *testing.T) {
		for _, k := range []string{"ds/b", "ds/a", "ds", "dt/x", "d", "ds0", "ds/\xff\xff"} {
			if _, err := cp.CAS(ctx, "t4", k, 0, []byte("val-"+k)); err != nil {
				t.Fatal(err)
			}
		}
		l, err := cp.ListPrefix(ctx, "t4", "ds/")
		if err != nil || len(l) != 3 || l[0].Key != "ds/a" || l[1].Key != "ds/b" || l[2].Key != "ds/\xff\xff" || string(l[0].Val) != "val-ds/a" {
			t.Fatalf("%+v %v", l, err)
		}
		if l, err := cp.ListPrefix(ctx, "t4", "none/"); err != nil || len(l) != 0 {
			t.Fatalf("no such prefix: %v %v", l, err)
		}
		if l, err := cp.ListPrefix(ctx, "never-written", "ds/"); err != nil || len(l) != 0 {
			t.Fatalf("missing table: %v %v", l, err)
		}
	})
	run("UpdateRecordConcurrent", func(t *testing.T) {
		var wg sync.WaitGroup
		const N = 8
		for i := 0; i < N; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := UpdateRecord(ctx, cp, "t4", "ctr", func(old *VersionRec) (*VersionRec, error) {
					var n int64
					if old != nil {
						n = old.V
					}
					return &VersionRec{V: n + 1}, nil
				})
				if err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		var r VersionRec
		if _, err := GetRecord(ctx, cp, "t4", "ctr", &r); err != nil || r.V != N {
			t.Fatalf("lost updates: %d %v", r.V, err)
		}
	})
}

func TestControlPlaneConformance_Mem(t *testing.T) {
	controlPlaneConformance(t, NewMemControlPlane())
}

func TestControlPlaneConformance_File(t *testing.T) {
	path := t.TempDir() + "/cp.gp"
	cp, err := OpenFileControlPlane(path)
	if err != nil {
		t.Fatal(err)
	}
	controlPlaneConformance(t, cp)
	// everything survives a reopen, versions included
	again, err := OpenFileControlPlane(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"t1", "t2", "t3", "t4"} {
		a, _ := cp.List(bg, table)
		b, _ := again.List(bg, table)
		if fmt.Sprint(a) != fmt.Sprint(b) || len(a) == 0 {
			t.Fatalf("table %s: %v vs %v", table, a, b)
		}
	}
	v, _ := again.CAS(bg, "t9", "new", 0, []byte("x"))
	if old, _ := cp.Get(bg, "t3", "c"); v <= old.Version {
		t.Fatal("version counter not restored")
	}
}

func TestControlPlaneConformance_Tube(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a Tube cluster")
	}
	bubbleOrNot(t, func(t *testing.T) {
		c, _, leadi, _ := tube.SetupTestCluster(t, 3, 0, 8711)
		defer c.Close()
		// talk to a follower, so requests are forwarded to the leader
		n := c.Nodes[(leadi+1)%len(c.Nodes)]
		// a subtest cannot start inside a synctest bubble
		if faketime {
			controlPlaneFlat(t, NewTubeControlPlane(n, "brieftest-"))
		} else {
			controlPlaneConformance(t, NewTubeControlPlane(n, "brieftest-"))
		}
	})
}

func TestTubeMembership_RosterAndLease(t *testing.T) {
	up := make(chan *tube.PingReply, 4)
	grants := make(chan tube.OperatingLeaseRenewal, 4)
	now := time.Unix(1000, 0)
	var mu sync.Mutex
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	m := newTubeMembership(up, grants, 100*time.Millisecond, clock)
	defer m.Close()
	if m.LeaseValid() || len(m.Live()) != 0 {
		t.Fatal("no lease and nobody live before any upcall")
	}
	ch := m.Changed()
	up <- pingReply("a", "b", "c")
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("Changed did not fire")
	}
	if l := m.Live(); len(l) != 3 || !l["a"] || !l["c"] {
		t.Fatalf("live %v", l)
	}
	grants <- tube.OperatingLeaseRenewal{Until: now.Add(time.Second)}
	eventually(t, "lease granted", m.LeaseValid)
	mu.Lock()
	now = now.Add(950 * time.Millisecond) // inside Until but within the drift bound
	mu.Unlock()
	if m.LeaseValid() {
		t.Fatal("lease must be discounted by the drift bound")
	}
	// an older grant never shortens a newer one
	grants <- tube.OperatingLeaseRenewal{Until: now.Add(5 * time.Second)}
	grants <- tube.OperatingLeaseRenewal{Until: now.Add(time.Second)}
	eventually(t, "renewed", m.LeaseValid)
	mu.Lock()
	now = now.Add(2 * time.Second)
	mu.Unlock()
	if !m.LeaseValid() {
		t.Fatal("older grant shortened the lease")
	}
	// a member leaves; a malformed upcall is ignored
	ch = m.Changed()
	up <- &tube.PingReply{}
	up <- pingReply("a", "c")
	<-ch
	eventually(t, "b gone", func() bool { l := m.Live(); return len(l) == 2 && !l["b"] })
}

func pingReply(czar string, peers ...string) *tube.PingReply {
	det := func(name string) *tube.PeerDetailPlus {
		return &tube.PeerDetailPlus{Det: &tube.PeerDetail{Name: name, PeerID: "id-" + name, URL: fmt.Sprintf("tcp://127.0.0.1:%d", 7000+len(name))}}
	}
	ml := &tube.ReliableMembershipList{CzarName: czar, CzarDet: det(czar), PeerNames: tube.NewOmap[string, *tube.PeerDetailPlus]()}
	for _, p := range peers {
		ml.PeerNames.Set(p, det(p))
	}
	return &tube.PingReply{Members: ml, Vers: &tube.RMVersionTuple{CzarLeaseUntilTm: time.Unix(5000, 0)}}
}
