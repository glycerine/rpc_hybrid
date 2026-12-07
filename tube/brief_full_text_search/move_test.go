package brief

import (
	"errors"
	"slices"
	"testing"
)

// Shard moves (DETAILED_DESIGN §19): start, flip, finish, abort, and the
// policies that start them. These run the planner and the CAS appliers
// on the in-memory control plane, like placement_race_test.go.

// moveFix is two copysets, A (a,b,c) and B (d,e,f), and index idx with n
// shards all on A.
func moveFix(t *testing.T, n int) *placementFix {
	f := newPlacementFix(t)
	f.create("idx", "u1", n)
	// steer every shard onto A: B gets formed with no room first
	b := f.view().copysets["B"].Clone()
	f.del(TableCopysets, "B")
	f.settle()
	f.put(TableCopysets, "B", b)
	f.requireServable()
	for i, cs := range f.view().maps["idx"].Copysets {
		if cs != "A" {
			t.Fatalf("shard %d placed on %s, want A", i, cs)
		}
	}
	return f
}

func (f *placementFix) cfgOn(csid string, k ShardKey) *ShardCfg {
	f.t.Helper()
	cs := f.view().copysets[csid]
	if cs == nil {
		return nil
	}
	return cs.Shards[k.String()]
}

// startMove applies the planner's single move start and returns it.
func (f *placementFix) startMove() Action {
	f.t.Helper()
	starts := f.plan(ActMoveStart)
	if len(starts) != 1 {
		f.t.Fatalf("planned move starts: %v", starts)
	}
	f.apply(starts[0])
	return starts[0]
}

// joinAll is what the primary's tryJoin does as the destination members
// catch up: each joins InSync with a term bump.
func (f *placementFix) joinAll(csid string, k ShardKey) {
	f.t.Helper()
	cs := f.view().copysets[csid].Clone()
	cfg := cs.Shards[k.String()]
	if cfg.Moving == nil {
		f.t.Fatalf("%s is not moving", k)
	}
	for _, m := range cfg.Moving.Members {
		cfg, _ = cfg.WithInSyncAdded(m)
	}
	cs.Shards[k.String()] = cfg
	f.put(TableCopysets, csid, cs)
}

func TestMove_PlannerRebalancesOntoNewCopyset(t *testing.T) {
	f := moveFix(t, 4)
	a := f.startMove()
	if a.Copyset != "A" || a.To != "B" {
		t.Fatalf("move %+v, want A -> B", a)
	}
	k, _ := ParseShardKey(a.Shard)
	cfg := f.cfgOn("A", k)
	if cfg.Moving == nil || cfg.Moving.To != "B" || !slices.Equal(cfg.Moving.Members, []NodeID{"d", "e", "f"}) {
		t.Fatalf("config after start: %+v", cfg)
	}
	if got := f.plan(ActMoveStart); len(got) != 0 {
		t.Fatalf("a second move started while one is in progress: %v", got)
	}
	// the move completes (3 vs 1), so settle starts exactly one more
	f.joinAll("A", k)
	f.settle()
	moving := 0
	for _, cfg := range f.view().copysets["A"].Shards {
		if cfg.Moving != nil {
			moving++
		}
	}
	if moving != 1 || f.view().maps["idx"].Copysets[k.Shard] != "B" {
		t.Fatalf("after one move: %d moving, map %v", moving, f.view().maps["idx"].Copysets)
	}
}

func TestMove_FlipFencesOldPrimary(t *testing.T) {
	f := moveFix(t, 2)
	a := f.startMove()
	k, _ := ParseShardKey(a.Shard)
	if got := f.plan(ActMoveFlip); len(got) != 0 {
		t.Fatalf("flip planned before the destination is in sync: %v", got)
	}
	f.joinAll("A", k)
	before := f.cfgOn("A", k)
	flips := f.plan(ActMoveFlip)
	if len(flips) != 1 {
		t.Fatalf("planned flips: %v", flips)
	}
	f.apply(flips[0])
	cfg := f.cfgOn("A", k)
	if cfg.Term != before.Term+1 || !slices.Contains([]NodeID{"d", "e", "f"}, cfg.Primary) ||
		!slices.Equal(cfg.InSync, []NodeID{"d", "e", "f"}) || cfg.Moving == nil || !cfg.Moving.Flipped {
		t.Fatalf("flipped config %+v (before %+v)", cfg, before)
	}
	// frozen: a primary's CAS (shrink, join) is refused
	n := &Node{cfg: NodeConfig{CP: f.cp}, view: f.view(), refresh: make(chan struct{}, 1)}
	env := &nodeEnv{n}
	_, err := env.UpdateShardCfg(f.ctx, k, func(cur *ShardCfg) (*ShardCfg, error) {
		r, _ := cur.WithInSyncRemoved("e")
		return r, nil
	})
	if !errors.Is(err, ErrShardFrozen) {
		t.Fatalf("mutating a flipped config: err %v, want ErrShardFrozen", err)
	}
	// and the planner neither fails it over nor drops from it
	f.mem.SetLive(cfg.Primary, false)
	f.mem.SetLive("e", false)
	for _, a := range Plan(f.input(f.view())) {
		if (a.Kind == ActFailover || a.Kind == ActDrop) && a.Shard == k.String() {
			t.Fatalf("planned %v on a frozen config", a)
		}
	}
}

func TestMove_FinishCopiesThenFlipsMap(t *testing.T) {
	f := moveFix(t, 2)
	a := f.startMove()
	k, _ := ParseShardKey(a.Shard)
	f.joinAll("A", k)
	f.apply(f.plan(ActMoveFlip)[0])
	flipped := f.cfgOn("A", k)
	f.requireServable()
	fin := f.plan(ActMoveFinish)
	if len(fin) != 1 {
		t.Fatalf("planned finishes: %v", fin)
	}
	f.apply(fin[0])
	f.requireServable()
	if got := f.view().maps["idx"].Copysets[k.Shard]; got != "B" {
		t.Fatalf("map slot %d = %s, want B", k.Shard, got)
	}
	onB := f.cfgOn("B", k)
	want := *flipped
	want.Moving = nil
	if onB == nil || onB.Term != want.Term || onB.Primary != want.Primary || !slices.Equal(onB.InSync, want.InSync) || onB.Moving != nil || onB.UUID != "u1" {
		t.Fatalf("config on B %+v, want %+v", onB, want)
	}
	f.settle()
	f.requireServable()
	if c := f.cfgOn("A", k); c != nil {
		t.Fatalf("source config not pruned: %+v", c)
	}
	if _, cfg := f.view().shardCfg(k); cfg == nil || cfg.Primary != want.Primary {
		t.Fatalf("routing finds %+v", cfg)
	}
}

// Before the map flips, D's copy must not be pruned as misplaced; the
// whole move driven by settle alone must converge and stay servable.
func TestMove_SettleDrivesAWholeMove(t *testing.T) {
	f := moveFix(t, 2)
	a := f.startMove()
	k, _ := ParseShardKey(a.Shard)
	f.joinAll("A", k)
	f.apply(f.plan(ActMoveFlip)[0])
	// the controller stops between copying the config and flipping the map
	cs := f.view().copysets["B"].Clone()
	c := f.cfgOn("A", k).clone()
	c.Moving = nil
	cs.Shards[k.String()] = c
	f.put(TableCopysets, "B", cs)
	for _, p := range f.plan(ActPrune) {
		if p.Copyset == "B" && p.Shard == k.String() {
			t.Fatalf("D's copy would be pruned before the map flips: %v", p)
		}
	}
	f.settle()
	f.requireServable()
	if got := f.view().maps["idx"].Copysets[k.Shard]; got != "B" {
		t.Fatalf("map slot = %s, want B", got)
	}
}

// A prune planned for S's config when the shard first left S must not
// delete the config of a later move back to S (the term guard).
func TestMove_StalePruneSparesMovedBackConfig(t *testing.T) {
	f := moveFix(t, 2)
	a := f.startMove()
	k, _ := ParseShardKey(a.Shard)
	f.joinAll("A", k)
	f.apply(f.plan(ActMoveFlip)[0])
	f.apply(f.plan(ActMoveFinish)[0])
	var stale *Action
	for _, p := range f.plan(ActPrune) {
		if p.Copyset == "A" && p.Shard == k.String() {
			stale = &p
		}
	}
	if stale == nil {
		t.Fatal("no prune of the source config planned")
	}
	// another controller prunes it, and later the shard moves back to A
	f.apply(*stale)
	back := f.cfgOn("B", k).clone()
	back.Term += 5
	cs := f.view().copysets["A"].Clone()
	cs.Shards[k.String()] = back
	f.put(TableCopysets, "A", cs)
	sm := *f.view().maps["idx"]
	sm.Copysets = slices.Clone(sm.Copysets)
	sm.Copysets[k.Shard] = "A"
	f.put(TableShardMap, "idx", &sm)
	f.apply(*stale)
	if c := f.cfgOn("A", k); c == nil || c.Term != back.Term {
		t.Fatalf("a stale prune deleted the moved-back config: %+v", c)
	}
	f.requireServable()
}

func TestMove_AbortWhenDestinationDies(t *testing.T) {
	f := moveFix(t, 2)
	a := f.startMove()
	k, _ := ParseShardKey(a.Shard)
	cfg := f.cfgOn("A", k)
	cs := f.view().copysets["A"].Clone()
	cfg, _ = cfg.WithInSyncAdded("d")
	cs.Shards[k.String()] = cfg
	f.put(TableCopysets, "A", cs)
	f.mem.SetLive("e", false)
	ab := f.plan(ActMoveAbort)
	if len(ab) != 1 {
		t.Fatalf("planned aborts: %v", ab)
	}
	f.apply(ab[0])
	c := f.cfgOn("A", k)
	if c.Moving != nil || c.Term != cfg.Term+1 || slices.Contains(c.InSync, "d") {
		t.Fatalf("config after abort %+v", c)
	}
	f.requireServable()
}

func TestMove_DrainReplacesALiveMember(t *testing.T) {
	f := moveFix(t, 2)
	f.mem.SetLive("g", true)
	f.put(TableNodes, "g", &NodeRec{Info: NodeInfo{ID: "g"}})
	f.put(TableDrain, "b", &DrainRec{Node: "b"})
	f.settle()
	v := f.view()
	if v.copysets["A"].HasMember("b") || !v.copysets["A"].HasMember("g") {
		t.Fatalf("copyset A after draining b: %v", v.copysets["A"].Members)
	}
	for sk, cfg := range v.copysets["A"].Shards {
		if cfg.Primary == "b" || cfg.IsInSync("b") {
			t.Fatalf("%s still uses b: %+v", sk, cfg)
		}
	}
	f.requireServable()
}

func TestMove_DrainWaitsForASpare(t *testing.T) {
	f := moveFix(t, 2)
	f.put(TableDrain, "b", &DrainRec{Node: "b"})
	f.settle()
	v := f.view()
	if !v.copysets["A"].HasMember("b") {
		t.Fatal("b was removed with no spare to take its place")
	}
	for _, cfg := range v.copysets["A"].Shards {
		if len(cfg.InSync) != 3 {
			t.Fatalf("redundancy lowered while draining with no spare: %+v", cfg)
		}
	}
}

func TestMove_ShrinkRetiresADegradedCopyset(t *testing.T) {
	f := moveFix(t, 2)
	f.ctl.n.cfg.Planner.NoSpare = NoSpareShrink
	for _, id := range []NodeID{"a", "b", "c", "d", "e", "f"} {
		f.put(TableNodes, id, &NodeRec{Info: NodeInfo{ID: id}}) // the controller tracks DownSince of known nodes
	}
	f.mem.SetLive("c", false)
	// c is down past DelayedReplacement (0 here) and there is no spare
	for i := 0; i < 12; i++ {
		f.settle()
		// stand in for the nodes: destination members catch up
		for sk, cfg := range f.view().copysets["A"].Shards {
			if cfg.Moving != nil && !cfg.Moving.Flipped {
				k, _ := ParseShardKey(sk)
				f.joinAll("A", k)
			}
		}
		f.requireServable()
	}
	v := f.view()
	if v.copysets["A"].State != CopysetRetired || len(v.copysets["A"].Shards) != 0 {
		t.Fatalf("copyset A: state %s, shards %v", v.copysets["A"].State, v.copysets["A"].Shards)
	}
	for i, cs := range v.maps["idx"].Copysets {
		if cs != "B" {
			t.Fatalf("shard %d on %s after shrink", i, cs)
		}
	}
}
