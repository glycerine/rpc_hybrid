package brief

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func sampleCopyset() *CopysetRec {
	return &CopysetRec{ID: "cs1", Members: []string{"a", "b", "c"}, State: CopysetHealthy,
		Shards: map[string]*ShardCfg{"x/0": {Term: 1, Primary: "a", InSync: []string{"a", "b", "c"}}}}
}

func TestCopysetValidate_AcceptsWellFormed(t *testing.T) {
	if err := sampleCopyset().Validate(3, map[string]string{"a": "1", "b": "2", "c": "3"}); err != nil {
		t.Fatal(err)
	}
}

func TestCopysetValidate_RejectsMalformed(t *testing.T) {
	dom := map[string]string{"a": "1", "b": "2", "c": "3", "d": "1"}
	cases := map[string]func(cs *CopysetRec){
		"primary not in sync": func(cs *CopysetRec) { cs.Shards["x/0"].InSync = []string{"b", "c"} },
		"in sync not member":  func(cs *CopysetRec) { cs.Shards["x/0"].InSync = []string{"a", "z"} },
		"dup member":          func(cs *CopysetRec) { cs.Members = []string{"a", "a", "c"} },
		"dup in sync":         func(cs *CopysetRec) { cs.Shards["x/0"].InSync = []string{"a", "a"} },
		"term zero":           func(cs *CopysetRec) { cs.Shards["x/0"].Term = 0 },
		"same domain":         func(cs *CopysetRec) { cs.Members = []string{"a", "b", "d"}; cs.Shards["x/0"].InSync = []string{"a"} },
		"wrong size":          func(cs *CopysetRec) { cs.Members = []string{"a", "b"} },
		"bad shard key":       func(cs *CopysetRec) { cs.Shards["nokey"] = &ShardCfg{Term: 1, Primary: "a", InSync: []string{"a"}} },
	}
	for name, mut := range cases {
		cs := sampleCopyset()
		mut(cs)
		if err := cs.Validate(3, dom); err == nil {
			t.Fatalf("%s: expected error", name)
		}
	}
}

// Every configuration change of a shard bumps its term exactly once;
// no-op changes do not.
func TestShardCfgTransitions_BumpTermExactlyWhenConfigChanges(t *testing.T) {
	c := &ShardCfg{Term: 4, Primary: "a", InSync: []string{"a", "b", "c"}}

	r, changed := c.WithInSyncRemoved("b")
	if !changed || r.Term != 5 || strings.Join(r.InSync, ",") != "a,c" || c.Term != 4 {
		t.Fatalf("remove: %+v changed=%v orig=%+v", r, changed, c)
	}
	if _, changed := r.WithInSyncRemoved("b"); changed {
		t.Fatal("removing absent member must be a no-op")
	}
	if _, changed := r.WithInSyncRemoved("a"); changed {
		t.Fatal("cannot remove the primary from in-sync")
	}
	r2, changed := r.WithInSyncAdded("b")
	if !changed || r2.Term != 6 || strings.Join(r2.InSync, ",") != "a,b,c" {
		t.Fatalf("add: %+v", r2)
	}
	if _, changed := r2.WithInSyncAdded("b"); changed {
		t.Fatal("adding present member must be a no-op")
	}
	r3, changed := r2.WithPrimary("c")
	if !changed || r3.Term != 7 || r3.Primary != "c" || strings.Join(r3.InSync, ",") != "b,c" {
		t.Fatalf("failover: %+v", r3)
	}
	if _, changed := r3.WithPrimary("c"); changed {
		t.Fatal("same primary is a no-op")
	}
	if _, changed := r3.WithPrimary("a"); changed {
		t.Fatal("cannot promote a node that is not in sync")
	}
}

func TestCopysetWithMemberReplaced(t *testing.T) {
	cs := sampleCopyset()
	cs.Shards["x/0"].InSync = []string{"a", "b"} // c already dropped
	got, err := cs.WithMemberReplaced("c", "z")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got.Members, ",") != "a,b,z" || got.State != CopysetRecovering {
		t.Fatalf("%+v", got)
	}
	if strings.Join(cs.Members, ",") != "a,b,c" {
		t.Fatal("original mutated")
	}
	// cannot replace a member that is still in some in-sync set
	if _, err := sampleCopyset().WithMemberReplaced("c", "z"); err == nil {
		t.Fatal("expected error replacing an in-sync member")
	}
}

func TestRecords_JSONRoundTrip(t *testing.T) {
	cs := sampleCopyset()
	b, err := json.Marshal(cs)
	if err != nil {
		t.Fatal(err)
	}
	var back CopysetRec
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if back.Shards["x/0"].Primary != "a" || back.State != CopysetHealthy {
		t.Fatalf("%+v", back)
	}
}

func TestIndexMeta_Validate(t *testing.T) {
	good := IndexMeta{Name: "logs", UUID: "u", Shards: 4, Replicas: 3, State: IndexReady}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	bad := []IndexMeta{
		{Name: "Logs", UUID: "u", Shards: 4, Replicas: 3},
		{Name: "logs", UUID: "u", Shards: 3, Replicas: 3},
		{Name: "logs", UUID: "u", Shards: 4, Replicas: 0},
		{Name: "logs", Shards: 4, Replicas: 3},
		{Name: "logs", UUID: "u", Shards: 4, Replicas: 3, Mapping: json.RawMessage(strings.Repeat(" ", MaxMappingBytes+1))},
	}
	for i, m := range bad {
		if m.Validate() == nil {
			t.Fatalf("case %d: expected error", i)
		}
	}
}

func TestReplicasOf(t *testing.T) {
	cs := sampleCopyset()
	if cs.ShardCfgOf(ShardKey{"x", 0}) == nil || cs.ShardCfgOf(ShardKey{"x", 1}) != nil {
		t.Fatal("ShardCfgOf")
	}
	if !cs.HasMember("b") || cs.HasMember("q") {
		t.Fatal("HasMember")
	}
	if !errors.Is(ErrNotFound, ErrNotFound) {
		t.Fatal()
	}
}
