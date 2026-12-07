package brief

import (
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/glycerine/blake3"
)

// PlannerConfig holds the controller's placement policy.
type PlannerConfig struct {
	R                  int           // copyset size (replication factor)
	MinSpares          int           // spares kept out of copysets
	DelayedReplacement time.Duration // how long a member may be down before it is replaced
}

// PlanInput is everything the controller knows; Plan is a pure function of it.
type PlanInput struct {
	Now       time.Time
	Live      map[NodeID]bool
	Nodes     map[NodeID]NodeInfo
	Catalog   map[string]*IndexMeta
	ShardMaps map[string]*ShardMap
	Copysets  map[string]*CopysetRec
	DownSince map[NodeID]time.Time
	Cfg       PlannerConfig
}

// ActionKind names a controller action.
type ActionKind string

const (
	ActFailover ActionKind = "failover"
	ActDrop     ActionKind = "drop"
	ActReplace  ActionKind = "replace"
	ActForm     ActionKind = "form"
	ActAssign   ActionKind = "assign"
	ActDelete   ActionKind = "delete"
	ActState    ActionKind = "state"
)

// Action is one planned change. Term and Old carry the plan's view so the
// applier can refuse to act on a record that has moved on.
type Action struct {
	Kind      ActionKind
	Copyset   string
	Shard     string
	Term      int64
	Old, New  NodeID
	Rec       *CopysetRec
	Index     string
	Map       *ShardMap
	Primaries []NodeID
	State     CopysetState
}

func (a Action) String() string {
	switch a.Kind {
	case ActFailover:
		return fmt.Sprintf("failover %s %s %s->%s", a.Copyset, a.Shard, a.Old, a.New)
	case ActDrop:
		return fmt.Sprintf("drop %s %s %s", a.Copyset, a.Shard, a.Old)
	case ActReplace:
		return fmt.Sprintf("replace %s %s->%s", a.Copyset, a.Old, a.New)
	case ActForm:
		return fmt.Sprintf("form %s %v", a.Rec.ID, a.Rec.Members)
	case ActAssign:
		return fmt.Sprintf("assign %s %v", a.Index, a.Map.Copysets)
	case ActDelete:
		return fmt.Sprintf("delete %s", a.Index)
	case ActState:
		return fmt.Sprintf("state %s %s", a.Copyset, a.State)
	}
	return string(a.Kind)
}

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// CopysetID derives a stable id from the members.
func CopysetID(members []NodeID) string {
	s := slices.Clone(members)
	sort.Strings(s)
	sum := blake3.Sum256([]byte(strings.Join(s, "\x00")))
	return "cs-" + hex.EncodeToString(sum[:5])
}

// Plan computes the actions that move placement toward the desired state,
// in priority order: failover, drop dead backups, copyset state, replace,
// form, assign, delete (DETAILED_DESIGN §9).
func Plan(in *PlanInput) []Action {
	var acts []Action
	R := max(in.Cfg.R, 1)
	inCopyset := map[NodeID]bool{}
	for _, cs := range in.Copysets {
		if cs.State != CopysetRetired {
			for _, m := range cs.Members {
				inCopyset[m] = true
			}
		}
	}
	domains := map[NodeID]string{}
	for id, n := range in.Nodes {
		domains[id] = n.Domain
	}
	used := map[NodeID]bool{}
	spares := func() []NodeInfo {
		var r []NodeInfo
		for _, id := range sortedKeys(in.Nodes) {
			if in.Live[id] && !inCopyset[id] && !used[id] {
				r = append(r, in.Nodes[id])
			}
		}
		return r
	}

	for _, csid := range sortedKeys(in.Copysets) {
		cs := in.Copysets[csid]
		if cs.State == CopysetRetired {
			continue
		}
		for _, sk := range cs.SortedShardKeys() {
			cfg := cs.Shards[sk]
			if !in.Live[cfg.Primary] {
				for _, m := range cs.Members {
					if m != cfg.Primary && in.Live[m] && cfg.IsInSync(m) {
						acts = append(acts, Action{Kind: ActFailover, Copyset: csid, Shard: sk, Term: cfg.Term, Old: cfg.Primary, New: m})
						break
					}
				}
				continue
			}
			for _, m := range cfg.InSync {
				if m != cfg.Primary && !in.Live[m] {
					acts = append(acts, Action{Kind: ActDrop, Copyset: csid, Shard: sk, Term: cfg.Term, Old: m})
				}
			}
		}
		anyDead, full := false, true
		for _, m := range cs.Members {
			if !in.Live[m] {
				anyDead = true
			}
		}
		for _, cfg := range cs.Shards {
			if len(cfg.InSync) != len(cs.Members) {
				full = false
			}
		}
		want := cs.State
		switch {
		case anyDead:
			want = CopysetDegraded
		case full:
			want = CopysetHealthy
		case cs.State == CopysetDegraded || cs.State == CopysetHealthy:
			want = CopysetRecovering
		}
		if want != cs.State {
			acts = append(acts, Action{Kind: ActState, Copyset: csid, State: want})
		}
		for _, m := range cs.Members {
			if in.Live[m] {
				continue
			}
			since, ok := in.DownSince[m]
			if !ok || in.Now.Sub(since) < in.Cfg.DelayedReplacement {
				continue
			}
			stillInSync := false
			for _, cfg := range cs.Shards {
				if cfg.IsInSync(m) {
					stillInSync = true
				}
			}
			if stillInSync {
				continue
			}
			if sp, ok := PickReplacement(cs, m, spares(), domains); ok {
				used[sp.ID] = true
				acts = append(acts, Action{Kind: ActReplace, Copyset: csid, Old: m, New: sp.ID})
			}
		}
	}

	made, _ := BuildCopysets(spares(), R, in.Cfg.MinSpares, func() string { return "" })
	for _, cs := range made {
		// Ids hash the founding members and survive replacements, so
		// founders that return as spares would collide with the copyset
		// they founded: take the next free suffix (deterministically).
		base := CopysetID(cs.Members)
		cs.ID = base
		for g := 2; in.Copysets[cs.ID] != nil; g++ {
			cs.ID = fmt.Sprintf("%s-%d", base, g)
		}
		acts = append(acts, Action{Kind: ActForm, Rec: cs})
	}

	load := map[string]int{}
	primaries := map[string]map[NodeID]int{}
	var usable []string
	for _, csid := range sortedKeys(in.Copysets) {
		cs := in.Copysets[csid]
		load[csid] = len(cs.Shards)
		primaries[csid] = map[NodeID]int{}
		for _, cfg := range cs.Shards {
			primaries[csid][cfg.Primary]++
		}
		anyLive := false
		for _, m := range cs.Members {
			anyLive = anyLive || in.Live[m]
		}
		// New shards go only where a live member can be their primary.
		if cs.State != CopysetRetired && len(cs.Members) == R && anyLive {
			usable = append(usable, csid)
		}
	}
	for _, name := range sortedKeys(in.Catalog) {
		meta := in.Catalog[name]
		switch meta.State {
		case IndexCreating:
			if sm := in.ShardMaps[name]; sm != nil && sm.UUID == meta.UUID && len(sm.Copysets) == meta.Shards {
				acts = append(acts, Action{Kind: ActAssign, Index: name, Map: sm, Primaries: existingPrimaries(in, sm, name)})
				continue
			}
			if len(usable) == 0 {
				continue
			}
			sm := &ShardMap{Index: name, UUID: meta.UUID}
			var prims []NodeID
			for i := 0; i < meta.Shards; i++ {
				best := ""
				for _, csid := range usable {
					if best == "" || load[csid] < load[best] {
						best = csid
					}
				}
				load[best]++
				cs := in.Copysets[best]
				var p NodeID
				for _, m := range cs.Members {
					if in.Live[m] && (p == "" || primaries[best][m] < primaries[best][p]) {
						p = m
					}
				}
				primaries[best][p]++
				sm.Copysets = append(sm.Copysets, best)
				prims = append(prims, p)
			}
			acts = append(acts, Action{Kind: ActAssign, Index: name, Map: sm, Primaries: prims})
		case IndexDeleting:
			acts = append(acts, Action{Kind: ActDelete, Index: name})
		}
	}
	return acts
}

func existingPrimaries(in *PlanInput, sm *ShardMap, name string) []NodeID {
	var r []NodeID
	for i, csid := range sm.Copysets {
		p := NodeID("")
		if cs := in.Copysets[csid]; cs != nil {
			if cfg := cs.Shards[ShardKey{name, i}.String()]; cfg != nil {
				p = cfg.Primary
			} else {
				p = newShardPrimary(cs.Members, cs.Members[i%max(len(cs.Members), 1)], in.Live)
			}
		}
		r = append(r, p)
	}
	return r
}

// ApplyToInput applies an action to an in-memory PlanInput. The controller
// uses the CAS-based applier; this one serves tests and dry runs.
func ApplyToInput(in *PlanInput, a Action) {
	switch a.Kind {
	case ActFailover, ActDrop:
		cs := in.Copysets[a.Copyset]
		cfg := cs.Shards[a.Shard]
		if cfg == nil || cfg.Term != a.Term {
			return
		}
		if a.Kind == ActFailover {
			cs.Shards[a.Shard], _ = cfg.WithPrimary(a.New)
		} else {
			cs.Shards[a.Shard], _ = cfg.WithInSyncRemoved(a.Old)
		}
	case ActReplace:
		if r, err := in.Copysets[a.Copyset].WithMemberReplaced(a.Old, a.New); err == nil {
			in.Copysets[a.Copyset] = r
		}
	case ActForm:
		in.Copysets[a.Rec.ID] = a.Rec.Clone()
	case ActState:
		in.Copysets[a.Copyset].State = a.State
	case ActAssign:
		for i, csid := range a.Map.Copysets {
			cs := in.Copysets[csid]
			k := ShardKey{a.Index, i}.String()
			if cs.Shards[k] == nil {
				cfg := NewShardCfg(cs.Members, a.Primaries[i], in.Live)
				if cfg == nil {
					return // no live member: the index stays creating
				}
				cs.Shards[k] = cfg
			}
		}
		in.ShardMaps[a.Index] = a.Map
		in.Catalog[a.Index].State = IndexReady
	case ActDelete:
		for _, cs := range in.Copysets {
			for k := range cs.Shards {
				if strings.HasPrefix(k, a.Index+"/") {
					delete(cs.Shards, k)
				}
			}
		}
		delete(in.ShardMaps, a.Index)
		delete(in.Catalog, a.Index)
	}
}

// newShardPrimary is want if it is a live member, else the first live
// member, else "".
func newShardPrimary(members []NodeID, want NodeID, live map[NodeID]bool) NodeID {
	if live[want] && slices.Contains(members, want) {
		return want
	}
	for _, m := range members {
		if live[m] {
			return m
		}
	}
	return ""
}

// NewShardCfg is the configuration of a new, empty shard on a copyset with
// the given (current) members: the planned primary if it is still a live
// member, else another live member; in sync are the live members, since
// an empty shard needs no catch-up and a dead member would only delay the
// first write until it is dropped. Nil if no member is live.
func NewShardCfg(members []NodeID, primary NodeID, live map[NodeID]bool) *ShardCfg {
	p := newShardPrimary(members, primary, live)
	if p == "" {
		return nil
	}
	cfg := &ShardCfg{Term: 1, Primary: p}
	for _, m := range members {
		if live[m] {
			cfg.InSync = append(cfg.InSync, m)
		}
	}
	return cfg
}
