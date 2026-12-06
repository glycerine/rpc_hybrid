package brief

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

// basePlan: six nodes in three domains, one copyset {a,b,c} holding idx/0
// (primary a) and idx/1 (primary b); d,e,f are spares.
func basePlan() *PlanInput {
	nodes := map[NodeID]NodeInfo{}
	for i, id := range []string{"a", "b", "c", "d", "e", "f"} {
		nodes[id] = NodeInfo{ID: id, Domain: fmt.Sprintf("r%d", i%3)}
	}
	cs := &CopysetRec{ID: "cs1", Members: []NodeID{"a", "b", "c"}, State: CopysetHealthy, Shards: map[string]*ShardCfg{
		"idx/0": {Term: 1, Primary: "a", InSync: []NodeID{"a", "b", "c"}},
		"idx/1": {Term: 1, Primary: "b", InSync: []NodeID{"a", "b", "c"}},
	}}
	return &PlanInput{
		Now:       t0,
		Live:      map[NodeID]bool{"a": true, "b": true, "c": true, "d": true, "e": true, "f": true},
		Nodes:     nodes,
		Catalog:   map[string]*IndexMeta{"idx": {Name: "idx", UUID: "u", Shards: 2, Replicas: 3, State: IndexReady}},
		ShardMaps: map[string]*ShardMap{"idx": {Index: "idx", UUID: "u", Copysets: []string{"cs1", "cs1"}}},
		Copysets:  map[string]*CopysetRec{"cs1": cs},
		DownSince: map[NodeID]time.Time{},
		Cfg:       PlannerConfig{R: 3, MinSpares: 3, DelayedReplacement: time.Minute},
	}
}

func kinds(as []Action) string {
	var s []string
	for _, a := range as {
		s = append(s, a.String())
	}
	return strings.Join(s, "; ")
}

func TestPlan_HealthyClusterNeedsNothing(t *testing.T) {
	if as := Plan(basePlan()); len(as) != 0 {
		t.Fatalf("unexpected actions: %s", kinds(as))
	}
}

func TestPlan_FailoverPicksLiveInSyncMember(t *testing.T) {
	in := basePlan()
	in.Live["a"] = false
	as := Plan(in)
	got := kinds(as)
	if !strings.Contains(got, "failover cs1 idx/0 a->b") {
		t.Fatalf("got %s", got)
	}
	// the other shard keeps its primary b but drops dead backup a
	if !strings.Contains(got, "drop cs1 idx/1 a") {
		t.Fatalf("got %s", got)
	}
}

func TestPlan_FailoverSkipsDeadCandidates(t *testing.T) {
	in := basePlan()
	in.Live["a"], in.Live["b"] = false, false
	got := kinds(Plan(in))
	if !strings.Contains(got, "failover cs1 idx/0 a->c") || !strings.Contains(got, "failover cs1 idx/1 b->c") {
		t.Fatalf("got %s", got)
	}
}

func TestPlan_NoLiveInSyncNoFailover(t *testing.T) {
	in := basePlan()
	in.Copysets["cs1"].Shards["idx/0"].InSync = []NodeID{"a"}
	in.Live["a"] = false
	got := kinds(Plan(in))
	if strings.Contains(got, "failover cs1 idx/0") {
		t.Fatalf("promoted a replica that may lack acked writes: %s", got)
	}
}

func TestPlan_DropsDeadBackups(t *testing.T) {
	in := basePlan()
	in.Live["c"] = false
	got := kinds(Plan(in))
	if !strings.Contains(got, "drop cs1 idx/0 c") || !strings.Contains(got, "drop cs1 idx/1 c") {
		t.Fatalf("got %s", got)
	}
	if strings.Contains(got, "replace") {
		t.Fatal("replaced before the delay")
	}
}

func TestPlan_MarksDegradedThenHealthy(t *testing.T) {
	in := basePlan()
	in.Live["c"] = false
	if got := kinds(Plan(in)); !strings.Contains(got, "state cs1 degraded") {
		t.Fatalf("got %s", got)
	}
	in = basePlan()
	in.Copysets["cs1"].State = CopysetRecovering
	if got := kinds(Plan(in)); !strings.Contains(got, "state cs1 healthy") {
		t.Fatalf("got %s", got)
	}
	in.Copysets["cs1"].Shards["idx/0"].InSync = []NodeID{"a", "b"}
	if got := kinds(Plan(in)); strings.Contains(got, "state cs1 healthy") {
		t.Fatalf("healthy while a replica is still recovering: %s", got)
	}
}

func TestPlan_ReplacesAfterDelayOnly(t *testing.T) {
	in := basePlan()
	in.Live["c"] = false
	for _, sh := range in.Copysets["cs1"].Shards {
		sh.InSync = []NodeID{"a", "b"}
	}
	in.DownSince["c"] = t0.Add(-30 * time.Second)
	if got := kinds(Plan(in)); strings.Contains(got, "replace") {
		t.Fatalf("too early: %s", got)
	}
	in.DownSince["c"] = t0.Add(-2 * time.Minute)
	got := kinds(Plan(in))
	// c was in domain r2; spare f is in r2
	if !strings.Contains(got, "replace cs1 c->f") {
		t.Fatalf("got %s", got)
	}
}

func TestPlan_ReplaceWaitsUntilDroppedFromInSync(t *testing.T) {
	in := basePlan()
	in.Live["c"] = false
	in.DownSince["c"] = t0.Add(-time.Hour)
	got := kinds(Plan(in))
	if strings.Contains(got, "replace") {
		t.Fatalf("replace planned while c is still in sync: %s", got)
	}
}

func TestPlan_FormsCopysetsFromSpares(t *testing.T) {
	in := basePlan()
	in.Cfg.MinSpares = 0
	got := kinds(Plan(in))
	if !strings.Contains(got, "form cs-") || !strings.Contains(got, "[d e f]") {
		t.Fatalf("got %s", got)
	}
	in.Cfg.MinSpares = 1
	if got := kinds(Plan(in)); strings.Contains(got, "form") {
		t.Fatalf("formed despite min spares: %s", got)
	}
	// dead spares are not used
	in.Cfg.MinSpares = 0
	in.Live["e"] = false
	if got := kinds(Plan(in)); strings.Contains(got, "form") {
		t.Fatalf("formed with a dead spare: %s", got)
	}
}

func TestPlan_AssignsShardsLeastLoaded(t *testing.T) {
	in := basePlan()
	in.Copysets["cs2"] = &CopysetRec{ID: "cs2", Members: []NodeID{"d", "e", "f"}, State: CopysetHealthy, Shards: map[string]*ShardCfg{}}
	in.Catalog["logs"] = &IndexMeta{Name: "logs", UUID: "u2", Shards: 4, Replicas: 3, State: IndexCreating}
	as := Plan(in)
	var assign *Action
	for i := range as {
		if as[i].Kind == ActAssign {
			assign = &as[i]
		}
	}
	if assign == nil {
		t.Fatalf("no assign: %s", kinds(as))
	}
	// cs2 is empty, cs1 has 2 shards: expect cs2,cs2,cs1/cs2 balance
	count := map[string]int{}
	for _, c := range assign.Map.Copysets {
		count[c]++
	}
	if count["cs1"]+count["cs2"] != 4 || count["cs2"] < 3 {
		t.Fatalf("unbalanced: %v", assign.Map.Copysets)
	}
	// primaries are spread over members
	prim := map[NodeID]int{}
	for _, p := range assign.Primaries {
		prim[p]++
	}
	for n, c := range prim {
		if c > 2 {
			t.Fatalf("member %s is primary for %d of 4 new shards: %v", n, c, assign.Primaries)
		}
	}
}

func TestPlan_NoCopysetNoAssignment(t *testing.T) {
	in := basePlan()
	in.Copysets = map[string]*CopysetRec{}
	in.ShardMaps = map[string]*ShardMap{}
	in.Catalog["idx"].State = IndexCreating
	in.Cfg.MinSpares = 99
	for _, a := range Plan(in) {
		if a.Kind == ActAssign {
			t.Fatal("assigned without copysets")
		}
	}
}

func TestPlan_DeletesIndex(t *testing.T) {
	in := basePlan()
	in.Catalog["idx"].State = IndexDeleting
	got := kinds(Plan(in))
	if !strings.Contains(got, "delete idx") {
		t.Fatalf("got %s", got)
	}
}

// Applying a plan, then planning again, yields no further actions.
func TestPlan_Idempotent(t *testing.T) {
	in := basePlan()
	in.Live["a"] = false
	in.Cfg.MinSpares = 0
	in.Catalog["logs"] = &IndexMeta{Name: "logs", UUID: "u2", Shards: 2, Replicas: 3, State: IndexCreating}
	for round := 0; round < 5; round++ {
		as := Plan(in)
		if len(as) == 0 {
			return
		}
		for _, a := range as {
			ApplyToInput(in, a)
		}
	}
	t.Fatalf("plan did not converge: %s", kinds(Plan(in)))
}

func TestPlan_RetiredCopysetsIgnored(t *testing.T) {
	in := basePlan()
	in.Copysets["cs1"].State = CopysetRetired
	in.Live["a"] = false
	for _, a := range Plan(in) {
		if a.Copyset == "cs1" {
			t.Fatalf("acted on retired copyset: %s", a)
		}
	}
}
