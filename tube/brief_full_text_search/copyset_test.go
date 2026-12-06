package brief

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"
)

func nodes(spec ...string) (r []NodeInfo) {
	// spec entries are "id@domain"
	for _, s := range spec {
		var id, dom string
		for i := 0; i < len(s); i++ {
			if s[i] == '@' {
				id, dom = s[:i], s[i+1:]
			}
		}
		if id == "" {
			id = s
		}
		r = append(r, NodeInfo{ID: id, Domain: dom})
	}
	return
}

func counterIDs() func() string {
	i := 0
	return func() string { i++; return fmt.Sprintf("cs%d", i) }
}

func domainsOf(ns []NodeInfo) map[string]string {
	m := map[string]string{}
	for _, n := range ns {
		m[n.ID] = n.Domain
	}
	return m
}

// Given spares in three racks, every copyset formed spans three distinct
// racks.
func TestBuildCopysets_DistinctDomains(t *testing.T) {
	ns := nodes("a@r1", "b@r1", "c@r2", "d@r2", "e@r3", "f@r3")
	made, left := BuildCopysets(ns, 3, 0, counterIDs())
	if len(made) != 2 || len(left) != 0 {
		t.Fatalf("made %d left %d", len(made), len(left))
	}
	dom := domainsOf(ns)
	for _, cs := range made {
		seen := map[string]bool{}
		for _, m := range cs.Members {
			if seen[dom[m]] {
				t.Fatalf("copyset %v repeats domain %s", cs.Members, dom[m])
			}
			seen[dom[m]] = true
		}
	}
}

// Copysets never share a node (scatter width R-1).
func TestBuildCopysets_Disjoint(t *testing.T) {
	var ns []NodeInfo
	for i := 0; i < 30; i++ {
		ns = append(ns, NodeInfo{ID: fmt.Sprintf("n%02d", i), Domain: fmt.Sprintf("r%d", i%5)})
	}
	made, left := BuildCopysets(ns, 3, 0, counterIDs())
	if len(made) != 10 || len(left) != 0 {
		t.Fatalf("made %d left %d", len(made), len(left))
	}
	used := map[string]bool{}
	for _, cs := range made {
		for _, m := range cs.Members {
			if used[m] {
				t.Fatalf("node %s in two copysets", m)
			}
			used[m] = true
		}
	}
}

func TestBuildCopysets_RespectsMinSpares(t *testing.T) {
	ns := nodes("a@1", "b@2", "c@3", "d@1", "e@2", "f@3", "g@1")
	made, left := BuildCopysets(ns, 3, 2, counterIDs())
	if len(made) != 1 || len(left) != 4 {
		t.Fatalf("made %d left %d", len(made), len(left))
	}
	made, left = BuildCopysets(ns, 3, 0, counterIDs())
	if len(made) != 2 || len(left) != 1 {
		t.Fatalf("made %d left %d", len(made), len(left))
	}
}

func TestBuildCopysets_Deterministic(t *testing.T) {
	ns := nodes("a@1", "b@2", "c@3", "d@1", "e@2", "f@3", "g@4", "h@4")
	m1, _ := BuildCopysets(ns, 3, 0, counterIDs())
	rev := append([]NodeInfo(nil), ns...)
	sort.Slice(rev, func(i, j int) bool { return rev[i].ID > rev[j].ID })
	m2, _ := BuildCopysets(rev, 3, 0, counterIDs())
	j1, _ := json.Marshal(m1)
	j2, _ := json.Marshal(m2)
	if string(j1) != string(j2) {
		t.Fatalf("not deterministic:\n%v\n%v", m1, m2)
	}
}

// A cluster without domain labels treats every node as its own domain.
func TestBuildCopysets_NoDomainLabelsMeansPerNodeDomains(t *testing.T) {
	ns := nodes("a", "b", "c", "d")
	made, left := BuildCopysets(ns, 3, 0, counterIDs())
	if len(made) != 1 || len(left) != 1 {
		t.Fatalf("made %d left %d", len(made), len(left))
	}
}

func TestBuildCopysets_TooFewDomainsMakesNone(t *testing.T) {
	ns := nodes("a@1", "b@1", "c@2", "d@2")
	made, left := BuildCopysets(ns, 3, 0, counterIDs())
	if len(made) != 0 || len(left) != 4 {
		t.Fatalf("made %d left %d", len(made), len(left))
	}
}

// New copysets start Healthy with no shards.
func TestBuildCopysets_NewRecordShape(t *testing.T) {
	made, _ := BuildCopysets(nodes("a@1", "b@2", "c@3"), 3, 0, counterIDs())
	cs := made[0]
	if cs.ID != "cs1" || cs.State != CopysetHealthy || len(cs.Shards) != 0 {
		t.Fatalf("bad record %+v", cs)
	}
}

func TestPickReplacement_PrefersFailedDomain(t *testing.T) {
	cs := &CopysetRec{ID: "cs1", Members: []string{"a", "b", "c"}}
	dom := map[string]string{"a": "1", "b": "2", "c": "3"}
	spares := nodes("x@4", "y@3", "z@4")
	got, ok := PickReplacement(cs, "c", spares, dom)
	if !ok || got.ID != "y" {
		t.Fatalf("got %v %v", got, ok)
	}
}

func TestPickReplacement_NeverDuplicatesADomain(t *testing.T) {
	cs := &CopysetRec{ID: "cs1", Members: []string{"a", "b", "c"}}
	dom := map[string]string{"a": "1", "b": "2", "c": "3"}
	got, ok := PickReplacement(cs, "c", nodes("x@1", "y@2"), dom)
	if ok {
		t.Fatalf("picked %v which duplicates a surviving domain", got)
	}
	// most-spares domain wins among acceptable ones
	got, ok = PickReplacement(cs, "c", nodes("x@5", "p@4", "q@4"), dom)
	if !ok || got.ID != "p" {
		t.Fatalf("got %v %v", got, ok)
	}
}

func TestPickReplacement_NoSpareNoReplacement(t *testing.T) {
	cs := &CopysetRec{ID: "cs1", Members: []string{"a", "b", "c"}}
	if _, ok := PickReplacement(cs, "a", nil, map[string]string{}); ok {
		t.Fatal("expected no replacement")
	}
}

func TestPickCopysetForShard_LeastLoaded(t *testing.T) {
	a := &CopysetRec{ID: "a", State: CopysetHealthy, Shards: map[string]*ShardCfg{"x/0": {}, "x/1": {}}}
	b := &CopysetRec{ID: "b", State: CopysetHealthy, Shards: map[string]*ShardCfg{"x/2": {}}}
	c := &CopysetRec{ID: "c", State: CopysetRetired}
	if got := PickCopysetForShard([]*CopysetRec{a, b, c}); got != b {
		t.Fatalf("got %v", got)
	}
	if got := PickCopysetForShard([]*CopysetRec{c}); got != nil {
		t.Fatalf("retired copyset must not get shards")
	}
	// ties break by ID
	d := &CopysetRec{ID: "0", State: CopysetDegraded, Shards: map[string]*ShardCfg{"x/3": {}}}
	if got := PickCopysetForShard([]*CopysetRec{a, b, d}); got != d {
		t.Fatalf("got %v", got.ID)
	}
}

// The table in ARCHITECTURE.md §6.1.
func TestLossProbability_MatchesArchitectureTable(t *testing.T) {
	cases := []struct {
		N, f, sets int
		want       float64
	}{
		{30, 3, 10, 0.0025}, {30, 3, 3000, 0.52},
		{99, 3, 33, 0.00021}, {99, 3, 10000, 0.062},
		{5000, 50, 1666, 0.0016}, {5000, 50, 1000000, 0.61},
	}
	for _, c := range cases {
		got := LossProbability(c.N, 3, c.f, c.sets)
		if math.Abs(got-c.want)/c.want > 0.05 {
			t.Fatalf("N=%d f=%d sets=%d: got %g want ~%g", c.N, c.f, c.sets, got, c.want)
		}
	}
	if LossProbability(10, 3, 2, 5) != 0 {
		t.Fatal("fewer failures than R cannot lose data")
	}
}

// Property: random clusters always yield valid, disjoint copysets, and as
// many as the domains permit.
func TestBuildCopysets_RandomClustersProperty(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for trial := 0; trial < 300; trial++ {
		n := rng.Intn(40)
		D := 1 + rng.Intn(6)
		var ns []NodeInfo
		for i := 0; i < n; i++ {
			ns = append(ns, NodeInfo{ID: fmt.Sprintf("n%d", i), Domain: fmt.Sprintf("d%d", rng.Intn(D))})
		}
		made, left := BuildCopysets(ns, 3, 0, counterIDs())
		if len(made)*3+len(left) != n {
			t.Fatalf("lost nodes")
		}
		dom := domainsOf(ns)
		used := map[string]bool{}
		for _, cs := range made {
			if err := cs.ValidateMembers(3, dom); err != nil {
				t.Fatal(err)
			}
			for _, m := range cs.Members {
				if used[m] {
					t.Fatal("not disjoint")
				}
				used[m] = true
			}
		}
		// maximality: leftover spares cannot form another copyset
		ld := map[string]bool{}
		for _, s := range left {
			ld[s.Domain] = true
		}
		if len(ld) >= 3 {
			t.Fatalf("trial %d: leftovers span %d domains but were not used", trial, len(ld))
		}
	}
}
