package brief

import (
	"context"
	"testing"
	"time"
)

// Index lifecycle under racing controllers (DETAILED_DESIGN §9.4, TLA+
// BriefPlacement). Each test replays a counterexample TLC found against
// the first appliers: two controllers that both act (a stale one whose
// lease lapsed mid-step, or a slow one), and a controller that stops
// between two of an action's CASes. The checked property is the model's
// ReadyIsServable: a ready index has its own shard map, and every shard
// has a config on the copyset the map names.

type placementFix struct {
	t   *testing.T
	ctx context.Context
	cp  *MemControlPlane
	mem *MemMembership
	ctl *controller
}

func newPlacementFix(t *testing.T) *placementFix {
	f := &placementFix{t: t, ctx: context.Background(), cp: NewMemControlPlane(), mem: NewMemMembership()}
	for _, id := range []NodeID{"a", "b", "c", "d", "e", "f"} {
		f.mem.SetLive(id, true)
	}
	f.put(TableCopysets, "A", &CopysetRec{ID: "A", Members: []NodeID{"a", "b", "c"}, State: CopysetHealthy, Shards: map[string]*ShardCfg{}})
	f.put(TableCopysets, "B", &CopysetRec{ID: "B", Members: []NodeID{"d", "e", "f"}, State: CopysetHealthy, Shards: map[string]*ShardCfg{}})
	f.ctl = &controller{n: &Node{cfg: NodeConfig{CP: f.cp, Membership: f.mem.ForNode("a"), Planner: PlannerConfig{R: 3}}},
		downSince: map[NodeID]time.Time{}}
	return f
}

func (f *placementFix) put(table, key string, rec Msg) {
	f.t.Helper()
	b, err := rec.MarshalMsg(nil)
	if err != nil {
		f.t.Fatal(err)
	}
	ver := int64(0)
	if cur, err := f.cp.Get(f.ctx, table, key); err == nil {
		ver = cur.Version
	}
	if _, err := f.cp.CAS(f.ctx, table, key, ver, b); err != nil {
		f.t.Fatal(err)
	}
}

func (f *placementFix) del(table, key string) {
	if cur, err := f.cp.Get(f.ctx, table, key); err == nil {
		if err := f.cp.Delete(f.ctx, table, key, cur.Version); err != nil {
			f.t.Fatal(err)
		}
	}
}

func (f *placementFix) view() *view {
	f.t.Helper()
	v, err := loadView(f.ctx, f.cp)
	if err != nil {
		f.t.Fatal(err)
	}
	return v
}

func (f *placementFix) input(v *view) *PlanInput {
	return &PlanInput{Live: f.mem.ForNode("a").Live(), Nodes: v.nodes, Catalog: v.catalog, ShardMaps: v.maps,
		Copysets: v.copysets, DownSince: map[NodeID]time.Time{}, Draining: v.drain, Cfg: f.ctl.n.cfg.Planner}
}

// plan returns the actions of one kind a controller planning now would take.
func (f *placementFix) plan(kind ActionKind) []Action {
	var r []Action
	for _, a := range Plan(f.input(f.view())) {
		if a.Kind == kind {
			r = append(r, a)
		}
	}
	return r
}

func (f *placementFix) apply(a Action) {
	f.t.Helper()
	if _, err := f.ctl.apply(f.ctx, f.view(), a); err != nil {
		f.t.Logf("apply %v: %v", a, err)
	}
}

// settle runs whole controller steps (prune, assign, delete) until nothing
// changes, as the leading controller would.
func (f *placementFix) settle() {
	f.t.Helper()
	for i := 0; i < 20; i++ {
		before := f.ctl.applied.Load()
		_ = f.ctl.step(f.ctx)
		if f.ctl.applied.Load() == before {
			return
		}
	}
	f.t.Fatal("controller never settled")
}

func (f *placementFix) create(name, uuid string, shards int) {
	f.put(TableCatalog, name, &IndexMeta{Name: name, UUID: uuid, Shards: shards, Replicas: 3, State: IndexCreating})
}

func (f *placementFix) markDeleting(name string) {
	v := f.view()
	m := *v.catalog[name]
	m.State = IndexDeleting
	f.put(TableCatalog, name, &m)
}

// requireServable is the TLA+ invariant ReadyIsServable over every index.
func (f *placementFix) requireServable() {
	f.t.Helper()
	v := f.view()
	for name, meta := range v.catalog {
		if meta.State != IndexReady {
			continue
		}
		sm := v.maps[name]
		if sm == nil || sm.UUID != meta.UUID {
			f.t.Fatalf("index %s (%s) is ready but its shard map is %+v", name, meta.UUID, sm)
		}
		for i, csid := range sm.Copysets {
			k := ShardKey{name, i}.String()
			cs := v.copysets[csid]
			if cs == nil || cs.Shards[k] == nil {
				f.t.Fatalf("index %s is ready but shard %s has no config on copyset %s (map %v)", name, k, csid, sm.Copysets)
			}
			if !cfgOfIncarnation(cs.Shards[k], meta.UUID) {
				f.t.Fatalf("shard %s on %s holds another incarnation's config", k, csid)
			}
		}
	}
}

// TLC trace 1: two controllers plan the same new index onto different
// copysets. One writes the map (A) and stops; the other finds the map
// already written, writes its own copyset's config (B) and marks the
// index ready: ready, with no config where the map points.
func TestPlacement_RacingAssignsUseTheStoredMap(t *testing.T) {
	f := newPlacementFix(t)
	f.create("idx", "u1", 1)
	toA := Action{Kind: ActAssign, Index: "idx", Map: &ShardMap{Index: "idx", UUID: "u1", Copysets: []string{"A"}}, Primaries: []NodeID{"a"}}
	toB := Action{Kind: ActAssign, Index: "idx", Map: &ShardMap{Index: "idx", UUID: "u1", Copysets: []string{"B"}}, Primaries: []NodeID{"d"}}
	f.put(TableShardMap, "idx", toA.Map) // the first controller's first CAS, then it stops
	f.apply(toB)
	f.requireServable()
	f.settle()
	f.requireServable()
	if v := f.view(); v.catalog["idx"].State != IndexReady {
		t.Fatalf("index never became ready: %v", v.catalog["idx"].State)
	}
}

// TLC trace 2: a delete planned for incarnation u1 is applied late, after
// u1 was deleted and the name re-created as u2. It must not touch u2.
func TestPlacement_StaleDeleteSparesTheNewIncarnation(t *testing.T) {
	f := newPlacementFix(t)
	f.create("idx", "u1", 2)
	f.settle()
	f.markDeleting("idx")
	stale := f.plan(ActDelete) // planned now, applied at the end
	if len(stale) != 1 {
		t.Fatalf("planned deletes: %v", stale)
	}
	f.settle() // u1 is deleted
	f.create("idx", "u2", 2)
	f.settle()
	f.requireServable()
	f.apply(stale[0])
	f.requireServable()
}

// TLC trace 3: an assign planned for u1 is applied after u1 was deleted
// and u2 created and assigned; its map write must not replace u2's map.
func TestPlacement_StaleAssignNeverReplacesALiveMap(t *testing.T) {
	f := newPlacementFix(t)
	f.create("idx", "u1", 1)
	stale := f.plan(ActAssign)
	if len(stale) != 1 {
		t.Fatalf("planned assigns: %v", stale)
	}
	f.markDeleting("idx")
	f.settle()
	f.create("idx", "u2", 1)
	f.settle()
	f.requireServable()
	f.apply(stale[0])
	f.requireServable()
	f.settle()
	f.requireServable()
}

// Leftovers -- a dead incarnation's map and config, and a live
// incarnation's config on a copyset its map does not name -- are never
// routed to, and the controller prunes them without touching the live
// index's own records.
func TestPlacement_LeftoversAreNotServedAndArePruned(t *testing.T) {
	f := newPlacementFix(t)
	f.create("idx", "u1", 1)
	f.settle()
	f.requireServable()
	v := f.view()
	home := v.maps["idx"].Copysets[0]
	other := "A"
	if home == "A" {
		other = "B"
	}
	cs := v.copysets[other].Clone()
	cs.Shards["idx/0"] = &ShardCfg{Term: 3, Primary: cs.Members[0], InSync: cs.Members, UUID: "u1"} // misplaced
	cs.Shards["old/0"] = &ShardCfg{Term: 1, Primary: cs.Members[0], InSync: cs.Members, UUID: "u0"} // dead
	f.put(TableCopysets, other, cs)
	f.put(TableShardMap, "old", &ShardMap{Index: "old", UUID: "u0", Copysets: []string{other}})

	if _, cfg := f.view().shardCfg(ShardKey{"idx", 0}); cfg == nil || cfg.Term != 1 {
		t.Fatalf("routing to %+v, want the home copyset's config", cfg)
	}
	kinds := map[ActionKind]int{}
	for _, a := range Plan(f.input(f.view())) {
		kinds[a.Kind]++
	}
	if kinds[ActPrune] != 2 || kinds[ActPruneMap] != 1 {
		t.Fatalf("planned %v, want 2 prunes and 1 map prune", kinds)
	}
	f.settle()
	v = f.view()
	if len(v.copysets[other].Shards) != 0 || v.maps["old"] != nil {
		t.Fatalf("leftovers remain: %v, map %v", v.copysets[other].Shards, v.maps["old"])
	}
	f.requireServable()
}
