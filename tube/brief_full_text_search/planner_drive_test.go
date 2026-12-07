package brief

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Planner test drive (DETAILED_DESIGN §13.5): random histories of node
// failures, revivals and joins, index creates and deletes. Every round
// checks that Plan is deterministic and pure, that each action is safe
// against the input it was planned from, and, after applying the plan and
// a simulated data plane (live members catch up and join in-sync), that
// the placement invariants hold. When the events stop, the plan must
// converge to empty, and the fixpoint must be the state we want.

func snapshotJSON(t *testing.T, in *PlanInput) string {
	t.Helper()
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

type planDrive struct {
	t      *testing.T
	rng    *rand.Rand
	in     *PlanInput
	nextID int
	nIdx   int
}

func (d *planDrive) addNode() {
	id := fmt.Sprintf("n%02d", d.nextID)
	d.nextID++
	d.in.Nodes[id] = NodeInfo{ID: id, Domain: fmt.Sprintf("dom%d", d.rng.Intn(4))}
	d.in.Live[id] = true
}

func (d *planDrive) event() string {
	in := d.in
	ids := sortedKeys(in.Nodes)
	switch r := d.rng.Intn(10); {
	case r < 3:
		id := ids[d.rng.Intn(len(ids))]
		if in.Live[id] {
			delete(in.Live, id)
			in.DownSince[id] = in.Now
			return "kill " + id
		}
		in.Live[id] = true
		delete(in.DownSince, id)
		return "revive " + id
	case r < 5:
		d.addNode()
		return "add node"
	case r < 7:
		name := fmt.Sprintf("ix%d", d.nIdx)
		d.nIdx++
		in.Catalog[name] = &IndexMeta{Name: name, UUID: "u-" + name, Shards: 1 << d.rng.Intn(3), Replicas: 3, State: IndexCreating}
		return "create " + name
	case r < 8:
		for _, name := range sortedKeys(in.Catalog) {
			if in.Catalog[name].State == IndexReady {
				in.Catalog[name].State = IndexDeleting
				return "delete " + name
			}
		}
	}
	return "nothing"
}

// catchUp is the data plane: a live member of a copyset whose shard has a
// live primary catches up and is joined to in-sync (term+1).
func (d *planDrive) catchUp() {
	for _, cs := range d.in.Copysets {
		if cs.State == CopysetRetired {
			continue
		}
		for _, cfg := range cs.Shards {
			if !d.in.Live[cfg.Primary] {
				continue
			}
			for _, m := range cs.Members {
				if d.in.Live[m] && !cfg.IsInSync(m) {
					cfg.InSync = append(cfg.InSync, m)
					cfg.Term++
				}
			}
		}
	}
}

func (d *planDrive) checkActions(acts []Action) {
	t, in := d.t, d.in
	inCopyset := map[NodeID]string{}
	for csid, cs := range in.Copysets {
		if cs.State != CopysetRetired {
			for _, m := range cs.Members {
				inCopyset[m] = csid
			}
		}
	}
	taken := map[NodeID]bool{}
	take := func(a Action, id NodeID) {
		if taken[id] {
			t.Fatalf("%v: node %s given two roles in one plan", a, id)
		}
		taken[id] = true
	}
	for _, a := range acts {
		switch a.Kind {
		case ActFailover:
			cs := in.Copysets[a.Copyset]
			cfg := cs.Shards[a.Shard]
			if in.Live[a.Old] || !in.Live[a.New] || !cfg.IsInSync(a.New) || !slices.Contains(cs.Members, a.New) || cfg.Term != a.Term {
				t.Fatalf("unsafe failover %v (cfg %+v)", a, cfg)
			}
		case ActDrop:
			cfg := in.Copysets[a.Copyset].Shards[a.Shard]
			if in.Live[a.Old] || a.Old == cfg.Primary || !in.Live[cfg.Primary] || cfg.Term != a.Term {
				t.Fatalf("unsafe drop %v (cfg %+v)", a, cfg)
			}
		case ActReplace:
			cs := in.Copysets[a.Copyset]
			if in.Live[a.Old] || in.Now.Sub(in.DownSince[a.Old]) < in.Cfg.DelayedReplacement {
				t.Fatalf("replace of a live or recently failed member: %v", a)
			}
			for _, cfg := range cs.Shards {
				if cfg.IsInSync(a.Old) {
					t.Fatalf("replace of a member still in sync: %v", a)
				}
			}
			if !in.Live[a.New] || inCopyset[a.New] != "" {
				t.Fatalf("replacement %s is not a live spare", a.New)
			}
			take(a, a.New)
		case ActForm:
			if len(a.Rec.Members) != in.Cfg.R {
				t.Fatalf("formed copyset of %d: %v", len(a.Rec.Members), a.Rec.Members)
			}
			doms := map[string]bool{}
			for _, m := range a.Rec.Members {
				if !in.Live[m] || inCopyset[m] != "" {
					t.Fatalf("formed copyset with a non-spare %s", m)
				}
				take(a, m)
				doms[in.Nodes[m].Domain] = true
			}
			if in.Copysets[a.Rec.ID] != nil {
				t.Fatalf("formed copyset reuses existing id %s", a.Rec.ID)
			}
			if len(doms) != len(a.Rec.Members) {
				t.Fatalf("formed copyset %v shares a failure domain", a.Rec.Members)
			}
		case ActAssign:
			meta := in.Catalog[a.Index]
			if meta == nil || meta.State != IndexCreating || len(a.Map.Copysets) != meta.Shards || len(a.Primaries) != meta.Shards {
				t.Fatalf("bad assign %v for %+v", a, meta)
			}
			for i, csid := range a.Map.Copysets {
				cs := in.Copysets[csid]
				if cs == nil || cs.State == CopysetRetired || len(cs.Members) != in.Cfg.R || !slices.Contains(cs.Members, a.Primaries[i]) {
					t.Fatalf("assign of shard %d to unusable copyset %s / primary %s", i, csid, a.Primaries[i])
				}
			}
		case ActDelete:
			if meta := in.Catalog[a.Index]; meta == nil || meta.State != IndexDeleting {
				t.Fatalf("delete of an index not being deleted: %v", a)
			}
		}
	}
}

func (d *planDrive) checkState() {
	t, in := d.t, d.in
	owner := map[NodeID]string{}
	for csid, cs := range in.Copysets {
		if cs.State == CopysetRetired {
			continue
		}
		if len(cs.Members) != in.Cfg.R {
			t.Fatalf("copyset %s has %d members", csid, len(cs.Members))
		}
		for _, m := range cs.Members {
			if o := owner[m]; o != "" {
				t.Fatalf("node %s in copysets %s and %s", m, o, csid)
			}
			owner[m] = csid
		}
		for k, cfg := range cs.Shards {
			if len(cfg.InSync) == 0 || !cfg.IsInSync(cfg.Primary) {
				t.Fatalf("%s %s: primary %s not in in-sync %v", csid, k, cfg.Primary, cfg.InSync)
			}
			for _, m := range cfg.InSync {
				if !slices.Contains(cs.Members, m) {
					t.Fatalf("%s %s: in-sync %s not a member", csid, k, m)
				}
			}
		}
	}
	for name, meta := range in.Catalog {
		if meta.State != IndexReady {
			continue
		}
		sm := in.ShardMaps[name]
		if sm == nil || len(sm.Copysets) != meta.Shards {
			t.Fatalf("ready index %s without a full shard map", name)
		}
		for i, csid := range sm.Copysets {
			if cs := in.Copysets[csid]; cs == nil || cs.Shards[ShardKey{name, i}.String()] == nil {
				t.Fatalf("ready index %s shard %d has no config in %s", name, i, csid)
			}
		}
	}
}

func (d *planDrive) round() []Action {
	before := snapshotJSON(d.t, d.in)
	acts := Plan(d.in)
	if snapshotJSON(d.t, d.in) != before {
		d.t.Fatal("Plan mutated its input")
	}
	if again := Plan(d.in); kinds(again) != kinds(acts) {
		d.t.Fatalf("Plan is not deterministic:\n%s\n%s", kinds(acts), kinds(again))
	}
	d.checkActions(acts)
	for _, a := range acts {
		ApplyToInput(d.in, a)
	}
	d.catchUp()
	d.checkState()
	d.in.Now = d.in.Now.Add(10 * time.Second)
	return acts
}

func TestPlanDrive_RandomHistories(t *testing.T) {
	seed := time.Now().UnixNano()
	if s, err := strconv.ParseInt(os.Getenv("BRIEF_PLAN_SEED"), 10, 64); err == nil {
		seed = s
	}
	runs := 200
	if testing.Short() {
		runs = 40
	}
	for run := 0; run < runs && !t.Failed(); run++ {
		planDriveRun(t, seed, run)
	}
}

func planDriveRun(t *testing.T, seed int64, run int) {
	{
		rs := seed + int64(run)
		d := &planDrive{t: t, rng: rand.New(rand.NewSource(rs)), in: &PlanInput{
			Now: t0, Live: map[NodeID]bool{}, Nodes: map[NodeID]NodeInfo{}, Catalog: map[string]*IndexMeta{},
			ShardMaps: map[string]*ShardMap{}, Copysets: map[string]*CopysetRec{}, DownSince: map[NodeID]time.Time{},
			Cfg: PlannerConfig{R: 3, MinSpares: run % 3, DelayedReplacement: 30 * time.Second}}}
		var hist []string
		defer func() {
			if t.Failed() {
				t.Logf("BRIEF_PLAN_SEED=%d run %d history:", seed, run)
				for _, h := range hist {
					t.Log("  ", h)
				}
			}
		}()
		fail := func() {}
		_ = func() {
			if t.Failed() {
				t.Logf("BRIEF_PLAN_SEED=%d run %d (seed %d) history:", seed, run, rs)
				for _, h := range hist {
					t.Log("  ", h)
				}
			}
		}
		for i := 0; i < 3+d.rng.Intn(6); i++ {
			d.addNode()
		}
		for step := 0; step < 40; step++ {
			hist = append(hist, d.event())
			acts := d.round()
			if len(acts) > 0 {
				hist = append(hist, "  plan: "+kinds(acts))
			}
			if t.Failed() {
				fail()
				return
			}
		}
		// quiesce: revive nobody, change nothing; the plan must converge
		converged := false
		for r := 0; r < 30; r++ {
			acts := d.round()
			if len(acts) > 0 {
				hist = append(hist, "  quiesce plan: "+kinds(acts))
			}
			if len(acts) == 0 {
				converged = true
				break
			}
		}
		if !converged {
			t.Errorf("run %d: plan did not converge", run)
			fail()
			return
		}
		d.checkFixpoint()
		if t.Failed() {
			fail()
			return
		}
	}
}

// checkFixpoint: what a quiet cluster must look like.
func (d *planDrive) checkFixpoint() {
	t, in := d.t, d.in
	usable := 0
	for csid, cs := range in.Copysets {
		if cs.State == CopysetRetired {
			continue
		}
		anyLive := false
		for _, m := range cs.Members {
			anyLive = anyLive || in.Live[m]
		}
		if anyLive {
			usable++
		}
		allLive := true
		for _, m := range cs.Members {
			allLive = allLive && in.Live[m]
		}
		if allLive && cs.State != CopysetHealthy {
			t.Errorf("copyset %s with all members live is %s", csid, cs.State)
		}
		for k, cfg := range cs.Shards {
			liveInSync := false
			for _, m := range cfg.InSync {
				liveInSync = liveInSync || in.Live[m]
			}
			if liveInSync && !in.Live[cfg.Primary] {
				t.Errorf("%s %s: dead primary %s although an in-sync member is live", csid, k, cfg.Primary)
			}
		}
	}
	for name, meta := range in.Catalog {
		if meta.State == IndexDeleting {
			t.Errorf("index %s still deleting", name)
		}
		if meta.State == IndexCreating && usable > 0 {
			t.Errorf("index %s still creating with %d usable copysets", name, usable)
		}
	}
	spareDoms := map[string]bool{}
	spares := 0
	for id := range in.Nodes {
		if !in.Live[id] {
			continue
		}
		member := false
		for _, cs := range in.Copysets {
			member = member || (cs.State != CopysetRetired && slices.Contains(cs.Members, id))
		}
		if !member {
			spares++
			spareDoms[in.Nodes[id].Domain] = true
		}
	}
	if spares >= in.Cfg.R+in.Cfg.MinSpares && len(spareDoms) >= in.Cfg.R {
		t.Errorf("%d live spares in %d domains left idle (R %d, MinSpares %d): a copyset should have formed", spares, len(spareDoms), in.Cfg.R, in.Cfg.MinSpares)
	}
}

// A controller that wrote the shard map but crashed before assigning:
// the next plan reuses the written map, with each shard's existing
// primary (or a member by position when the shard has no config yet).
func TestPlan_ResumesAssignFromWrittenShardMap(t *testing.T) {
	in := basePlan()
	in.Catalog["new"] = &IndexMeta{Name: "new", UUID: "u2", Shards: 2, Replicas: 3, State: IndexCreating}
	in.ShardMaps["new"] = &ShardMap{Index: "new", UUID: "u2", Copysets: []string{"cs1", "cs1"}}
	in.Copysets["cs1"].Shards["new/0"] = &ShardCfg{Term: 4, Primary: "c", InSync: []NodeID{"a", "b", "c"}}
	acts := Plan(in)
	var as *Action
	for i := range acts {
		if acts[i].Kind == ActAssign {
			as = &acts[i]
		}
	}
	if as == nil || as.Map != in.ShardMaps["new"] {
		t.Fatalf("want an assign reusing the written map: %s", kinds(acts))
	}
	if as.Primaries[0] != "c" || as.Primaries[1] != "b" {
		t.Fatalf("primaries %v, want [c b]", as.Primaries)
	}
	ApplyToInput(in, *as)
	if in.Copysets["cs1"].Shards["new/0"].Term != 4 || in.Copysets["cs1"].Shards["new/1"].Primary != "b" {
		t.Fatalf("assign overwrote an existing shard config or missed a new one")
	}
	if in.Catalog["new"].State != IndexReady {
		t.Fatal("index not ready after assign")
	}
	// A map of another incarnation is not reused.
	in2 := basePlan()
	in2.Catalog["new"] = &IndexMeta{Name: "new", UUID: "u3", Shards: 1, Replicas: 3, State: IndexCreating}
	in2.ShardMaps["new"] = &ShardMap{Index: "new", UUID: "old", Copysets: []string{"zz"}}
	for _, a := range Plan(in2) {
		if a.Kind == ActAssign && a.Map.UUID != "u3" {
			t.Fatalf("reused a stale map: %v", a)
		}
	}
}

// ApplyToInput refuses failover/drop actions planned at an older term.
func TestPlan_ApplyToInputRefusesStaleTerm(t *testing.T) {
	in := basePlan()
	delete(in.Live, "a")
	acts := Plan(in)
	in.Copysets["cs1"].Shards["idx/0"].Term = 9 // moved on since planning
	for _, a := range acts {
		ApplyToInput(in, a)
	}
	if p := in.Copysets["cs1"].Shards["idx/0"].Primary; p != "a" {
		t.Fatalf("stale failover applied: primary %s", p)
	}
	if p := in.Copysets["cs1"].Shards["idx/1"]; slices.Contains(p.InSync, "a") {
		t.Fatalf("drop at current term not applied: %v", p.InSync)
	}
}

// Found by the planner drive (DETAILED_DESIGN §16): a new shard on a
// degraded copyset got a dead member as primary. With a replacement of
// that member in the same plan, the shard ended up with a primary that is
// neither a member nor in sync.
func TestPlan_AssignNeverPicksDeadPrimary(t *testing.T) {
	in := basePlan()
	delete(in.Live, "a")
	delete(in.Live, "b")
	in.DownSince["a"], in.DownSince["b"] = t0.Add(-time.Hour), t0.Add(-time.Hour)
	for _, cfg := range in.Copysets["cs1"].Shards {
		cfg.Primary, cfg.InSync = "c", []NodeID{"c"}
	}
	in.Catalog["new"] = &IndexMeta{Name: "new", UUID: "u2", Shards: 4, Replicas: 3, State: IndexCreating}
	acts := Plan(in)
	for _, a := range acts {
		if a.Kind == ActAssign {
			for i, p := range a.Primaries {
				if !in.Live[p] {
					t.Fatalf("shard %d assigned dead primary %s: %s", i, p, kinds(acts))
				}
			}
		}
	}
	for _, a := range acts {
		ApplyToInput(in, a)
	}
	for k, cfg := range in.Copysets["cs1"].Shards {
		if !cfg.IsInSync(cfg.Primary) || !slices.Contains(in.Copysets["cs1"].Members, cfg.Primary) {
			t.Fatalf("%s: primary %s, in-sync %v, members %v", k, cfg.Primary, cfg.InSync, in.Copysets["cs1"].Members)
		}
		for _, m := range cfg.InSync {
			if strings.HasPrefix(k, "new/") && !in.Live[m] {
				t.Fatalf("%s: new shard lists dead member %s in sync", k, m)
			}
		}
	}
}

// A copyset with no live member takes no new shards.
func TestPlan_AssignSkipsDeadCopysets(t *testing.T) {
	in := basePlan()
	for _, id := range []string{"a", "b", "c"} {
		delete(in.Live, id)
	}
	in.Cfg.MinSpares = 10 // no new copyset either
	in.Catalog["new"] = &IndexMeta{Name: "new", UUID: "u2", Shards: 1, Replicas: 3, State: IndexCreating}
	for _, a := range Plan(in) {
		if a.Kind == ActAssign {
			t.Fatalf("assigned to an all-dead copyset: %v", a)
		}
	}
}

// Found by the planner drive (DETAILED_DESIGN §16): copyset ids hash the
// founding members and do not change on replacement, so when the founders
// later came back as spares and formed a copyset again, its id collided
// with the live one. The create-if-absent CAS then failed on every tick
// and the spares were never used (in the dry-run applier the old copyset
// and its shards were overwritten).
func TestPlan_FormedCopysetIDNeverCollides(t *testing.T) {
	in := basePlan()
	// cs1's founders a,b,c were all replaced; they are back as spares.
	old := in.Copysets["cs1"]
	delete(in.Copysets, "cs1")
	old.ID, old.Members = CopysetID([]NodeID{"a", "b", "c"}), []NodeID{"d", "e", "f"}
	for _, cfg := range old.Shards {
		cfg.Primary, cfg.InSync = "d", []NodeID{"d", "e", "f"}
	}
	in.Copysets[old.ID] = old
	in.ShardMaps["idx"].Copysets = []string{old.ID, old.ID}
	in.Cfg.MinSpares = 0
	acts := Plan(in)
	formed := 0
	for _, a := range acts {
		if a.Kind == ActForm {
			formed++
			if in.Copysets[a.Rec.ID] != nil {
				t.Fatalf("formed copyset reuses live id %s", a.Rec.ID)
			}
		}
	}
	if formed != 1 {
		t.Fatalf("want one copyset of a,b,c: %s", kinds(acts))
	}
}
