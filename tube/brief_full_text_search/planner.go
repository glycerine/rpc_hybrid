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
	NoSpare            string        // "" or "wait": stay degraded; "shrink": retire the copyset (§19.4)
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
	Draining  map[NodeID]bool // nodes to replace while live (brief-drain)
	Cfg       PlannerConfig
}

// ActionKind names a controller action.
type ActionKind string

const (
	ActFailover   ActionKind = "failover"
	ActDrop       ActionKind = "drop"
	ActReplace    ActionKind = "replace"
	ActForm       ActionKind = "form"
	ActAssign     ActionKind = "assign"
	ActDelete     ActionKind = "delete"
	ActState      ActionKind = "state"
	ActPrune      ActionKind = "prune"       // drop a shard config no live incarnation serves
	ActPruneMap   ActionKind = "prune-map"   // drop a dead incarnation's shard map
	ActMoveStart  ActionKind = "move-start"  // §19.1 step 1
	ActMoveFlip   ActionKind = "move-flip"   // step 2
	ActMoveFinish ActionKind = "move-finish" // step 3
	ActMoveAbort  ActionKind = "move-abort"
)

// NoSpareShrink is the no_spare policy that retires a degraded copyset.
const NoSpareShrink = "shrink"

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
	UUID      string // delete, prune, prune-map: the incarnation acted on
	To        string // move: destination copyset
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
// form, prune, assign, delete (DETAILED_DESIGN §9). Prunes come before
// assigns: an assign waits on the slots a dead incarnation still holds.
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
	moveTargets := map[string]bool{}
	for _, cs := range in.Copysets {
		for _, cfg := range cs.Shards {
			if cfg.Moving != nil {
				moveTargets[cfg.Moving.To] = true
			}
		}
	}
	used := map[NodeID]bool{}
	spares := func() []NodeInfo {
		var r []NodeInfo
		for _, id := range sortedKeys(in.Nodes) {
			if in.Live[id] && !inCopyset[id] && !used[id] && !in.Draining[id] {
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
			if cfg.Frozen() {
				continue // only the move's finish may change it (§19.2)
			}
			if !in.Live[cfg.Primary] {
				for _, m := range EffectiveMembers(cs, cfg) {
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
			if cfg.Frozen() {
				continue
			}
			for _, m := range cs.Members {
				if !cfg.IsInSync(m) {
					full = false
				}
			}
		}
		want := cs.State
		switch {
		case cs.State == CopysetDraining:
			if len(cs.Shards) == 0 && !moveTargets[csid] {
				want = CopysetRetired
			}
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
			} else if in.Cfg.NoSpare == NoSpareShrink && cs.State != CopysetDraining && len(usableTargets(in, R, csid)) > 0 {
				acts = append(acts, Action{Kind: ActState, Copyset: csid, State: CopysetDraining})
			}
		}
		if cs.State != CopysetDraining {
			acts = append(acts, planDrain(in, cs, spares, used, domains)...)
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

	acts = append(acts, planPrunes(in)...)
	acts = append(acts, planMoves(in, R)...)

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
		if cs.State != CopysetRetired && cs.State != CopysetDraining && len(cs.Members) == R && anyLive {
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
			acts = append(acts, Action{Kind: ActDelete, Index: name, UUID: meta.UUID})
		}
	}
	return acts
}

// planPrunes finds records of dead index incarnations: a shard map whose
// UUID is not the catalog's (the catalog record is written before the map
// and removed after it, so such a map can never become live again), and a
// shard config that no live incarnation serves: of another UUID, or of a
// ready index whose (immutable) map places the shard elsewhere. Configs of
// a creating index are left alone: its assign may still be under way.
func planPrunes(in *PlanInput) []Action {
	var acts []Action
	for _, name := range sortedKeys(in.ShardMaps) {
		sm := in.ShardMaps[name]
		if meta := in.Catalog[name]; meta == nil || meta.UUID != sm.UUID {
			acts = append(acts, Action{Kind: ActPruneMap, Index: name, UUID: sm.UUID})
		}
	}
	for _, csid := range sortedKeys(in.Copysets) {
		cs := in.Copysets[csid]
		for _, sk := range cs.SortedShardKeys() {
			cfg := cs.Shards[sk]
			k, err := ParseShardKey(sk)
			if err != nil || cfg.UUID == "" {
				continue
			}
			meta := in.Catalog[k.Index]
			orphan := meta == nil || meta.UUID != cfg.UUID
			if !orphan && meta.State == IndexReady {
				sm := in.ShardMaps[k.Index]
				orphan = sm != nil && sm.UUID == meta.UUID &&
					(k.Shard >= len(sm.Copysets) || sm.Copysets[k.Shard] != csid) &&
					!finishingMoveTo(in, sm, k, csid)
			}
			if orphan {
				acts = append(acts, Action{Kind: ActPrune, Copyset: csid, Shard: sk, Term: cfg.Term, UUID: cfg.UUID})
			}
		}
	}
	return acts
}

// finishingMoveTo reports whether shard k's home config (on the copyset
// its map names) has flipped in a move to csid: csid's copy of the config
// is step 3.1 of that move, not a leftover (§19.3).
func finishingMoveTo(in *PlanInput, sm *ShardMap, k ShardKey, csid string) bool {
	if k.Shard >= len(sm.Copysets) {
		return false
	}
	home := in.Copysets[sm.Copysets[k.Shard]]
	if home == nil {
		return false
	}
	c := home.Shards[k.String()]
	return c != nil && c.Frozen() && c.Moving.To == csid && c.UUID == sm.UUID
}

// usableTargets are the copysets a shard may move to: healthy, full size,
// every member live and none draining, other than except.
func usableTargets(in *PlanInput, R int, except string) []string {
	var r []string
	for _, csid := range sortedKeys(in.Copysets) {
		cs := in.Copysets[csid]
		if csid == except || !copysetUsable(in, cs, R) {
			continue
		}
		r = append(r, csid)
	}
	return r
}

func copysetUsable(in *PlanInput, cs *CopysetRec, R int) bool {
	if cs.State != CopysetHealthy || len(cs.Members) != R {
		return false
	}
	for _, m := range cs.Members {
		if !in.Live[m] || in.Draining[m] {
			return false
		}
	}
	return true
}

// planDrain replaces a live draining member of cs once a spare can take
// its place: fail its primaries over, drop it from the in-sync sets, then
// swap in the spare (§19.4). With no spare, nothing changes.
func planDrain(in *PlanInput, cs *CopysetRec, spares func() []NodeInfo, used map[NodeID]bool, domains map[NodeID]string) []Action {
	var acts []Action
	for _, m := range cs.Members {
		if !in.Draining[m] || !in.Live[m] {
			continue
		}
		sp, ok := PickReplacement(cs, m, spares(), domains)
		if !ok {
			continue
		}
		inUse, moving := false, false
		for _, sk := range cs.SortedShardKeys() {
			cfg := cs.Shards[sk]
			if cfg.Moving != nil {
				moving = true
				continue
			}
			switch {
			case cfg.Primary == m:
				inUse = true
				for _, q := range cs.Members {
					if q != m && in.Live[q] && !in.Draining[q] && cfg.IsInSync(q) {
						acts = append(acts, Action{Kind: ActFailover, Copyset: cs.ID, Shard: sk, Term: cfg.Term, Old: m, New: q})
						break
					}
				}
			case cfg.IsInSync(m):
				inUse = true
				acts = append(acts, Action{Kind: ActDrop, Copyset: cs.ID, Shard: sk, Term: cfg.Term, Old: m})
			}
		}
		if !inUse && !moving {
			used[sp.ID] = true
			acts = append(acts, Action{Kind: ActReplace, Copyset: cs.ID, Old: m, New: sp.ID})
		}
		break // one member at a time
	}
	return acts
}

// planMoves advances the move in progress (flip, finish or abort), or,
// with none, starts one: off a draining copyset first, else from the most
// to the least loaded usable copyset when they differ by 2 or more.
func planMoves(in *PlanInput, R int) []Action {
	var acts []Action
	busy := false
	for _, csid := range sortedKeys(in.Copysets) {
		cs := in.Copysets[csid]
		for _, sk := range cs.SortedShardKeys() {
			cfg := cs.Shards[sk]
			if cfg.Moving == nil {
				continue
			}
			k, err := ParseShardKey(sk)
			if err != nil {
				continue
			}
			meta, sm := in.Catalog[k.Index], in.ShardMaps[k.Index]
			if meta == nil || sm == nil || sm.UUID != meta.UUID || !cfgOfIncarnation(cfg, meta.UUID) ||
				k.Shard >= len(sm.Copysets) || sm.Copysets[k.Shard] != csid {
				continue // a leftover: pruned
			}
			busy = true
			mv := cfg.Moving
			base := Action{Copyset: csid, Shard: sk, Term: cfg.Term, To: mv.To, UUID: cfg.UUID}
			if mv.Flipped {
				base.Kind = ActMoveFinish
				acts = append(acts, base)
				continue
			}
			dst := in.Copysets[mv.To]
			if dst == nil || !copysetUsable(in, dst, R) || !slices.Equal(dst.Members, mv.Members) {
				if slices.Contains(cs.Members, cfg.Primary) {
					base.Kind = ActMoveAbort
					acts = append(acts, base)
					continue
				}
			}
			all := true
			for _, m := range mv.Members {
				all = all && cfg.IsInSync(m)
			}
			if !all {
				continue
			}
			q := NodeID("")
			if slices.Contains(mv.Members, cfg.Primary) && in.Live[cfg.Primary] {
				q = cfg.Primary
			}
			for _, m := range mv.Members {
				if q == "" && in.Live[m] {
					q = m
				}
			}
			if q != "" {
				base.Kind, base.New = ActMoveFlip, q
				acts = append(acts, base)
			}
		}
	}
	if busy {
		return acts
	}
	// one movable shard of copyset csid: ready index, mapped here, not moving
	movable := func(csid string) string {
		cs := in.Copysets[csid]
		for _, sk := range cs.SortedShardKeys() {
			cfg := cs.Shards[sk]
			k, err := ParseShardKey(sk)
			if err != nil || cfg.Moving != nil {
				continue
			}
			meta, sm := in.Catalog[k.Index], in.ShardMaps[k.Index]
			if meta == nil || meta.State != IndexReady || sm == nil || sm.UUID != meta.UUID ||
				!cfgOfIncarnation(cfg, meta.UUID) || k.Shard >= len(sm.Copysets) || sm.Copysets[k.Shard] != csid {
				continue
			}
			return sk
		}
		return ""
	}
	start := func(src, dst, sk string) []Action {
		cfg := in.Copysets[src].Shards[sk]
		return []Action{{Kind: ActMoveStart, Copyset: src, Shard: sk, Term: cfg.Term, To: dst, UUID: cfg.UUID}}
	}
	targets := usableTargets(in, R, "")
	if len(targets) == 0 {
		return nil
	}
	least := func(except string) string {
		best := ""
		for _, t := range targets {
			if t != except && (best == "" || len(in.Copysets[t].Shards) < len(in.Copysets[best].Shards)) {
				best = t
			}
		}
		return best
	}
	for _, csid := range sortedKeys(in.Copysets) {
		if in.Copysets[csid].State != CopysetDraining {
			continue
		}
		if sk := movable(csid); sk != "" {
			if dst := least(csid); dst != "" {
				return start(csid, dst, sk)
			}
		}
	}
	most := ""
	for _, t := range targets {
		if most == "" || len(in.Copysets[t].Shards) > len(in.Copysets[most].Shards) {
			most = t
		}
	}
	dst := least(most)
	if dst == "" || len(in.Copysets[most].Shards)-len(in.Copysets[dst].Shards) < 2 {
		return nil
	}
	if sk := movable(most); sk != "" {
		return start(most, dst, sk)
	}
	return nil
}

func existingPrimaries(in *PlanInput, sm *ShardMap, name string) []NodeID {
	var r []NodeID
	for i, csid := range sm.Copysets {
		p := NodeID("")
		if cs := in.Copysets[csid]; cs != nil {
			if cfg := cs.Shards[ShardKey{name, i}.String()]; cfg != nil {
				p = cfg.Primary
			} else if len(cs.Members) > 0 {
				p = newShardPrimary(cs.Members, cs.Members[i%len(cs.Members)], in.Live)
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
		if a.State == CopysetRetired && len(in.Copysets[a.Copyset].Shards) > 0 {
			return
		}
		in.Copysets[a.Copyset].State = a.State
	case ActAssign:
		uuid := a.Map.UUID
		sm := in.ShardMaps[a.Index]
		switch {
		case sm == nil:
			sm = a.Map
			in.ShardMaps[a.Index] = sm
		case sm.UUID != uuid:
			return // another incarnation's map holds the slot until pruned
		}
		for i, csid := range sm.Copysets {
			cs := in.Copysets[csid]
			k := ShardKey{a.Index, i}.String()
			if cur := cs.Shards[k]; cur != nil {
				if !cfgOfIncarnation(cur, uuid) {
					return
				}
				continue
			}
			cfg := NewShardCfg(cs.Members, assignPrimary(a, sm, i), in.Live, uuid)
			if cfg == nil {
				return // no live member: the index stays creating
			}
			cs.Shards[k] = cfg
		}
		if m := in.Catalog[a.Index]; m != nil && m.UUID == uuid && m.State == IndexCreating {
			m.State = IndexReady
		}
	case ActDelete:
		for _, cs := range in.Copysets {
			for k, cfg := range cs.Shards {
				if strings.HasPrefix(k, a.Index+"/") && cfgOfIncarnation(cfg, a.UUID) {
					delete(cs.Shards, k)
				}
			}
		}
		if sm := in.ShardMaps[a.Index]; sm != nil && sm.UUID == a.UUID {
			delete(in.ShardMaps, a.Index)
		}
		if m := in.Catalog[a.Index]; m != nil && m.UUID == a.UUID && m.State == IndexDeleting {
			delete(in.Catalog, a.Index)
		}
	case ActMoveStart, ActMoveFlip, ActMoveAbort:
		cs := in.Copysets[a.Copyset]
		cfg := cs.Shards[a.Shard]
		if cfg == nil || cfg.Term != a.Term {
			return
		}
		var nc *ShardCfg
		var ok bool
		switch a.Kind {
		case ActMoveStart:
			if dst := in.Copysets[a.To]; dst != nil {
				nc, ok = cfg.WithMoveStarted(a.To, dst.Members)
			}
		case ActMoveFlip:
			nc, ok = cfg.WithMoveFlipped(a.New)
		default:
			nc, ok = cfg.WithMoveAborted(cs.Members)
		}
		if ok {
			cs.Shards[a.Shard] = nc
		}
	case ActMoveFinish:
		cfg := in.Copysets[a.Copyset].Shards[a.Shard]
		dst := in.Copysets[a.To]
		k, err := ParseShardKey(a.Shard)
		sm := in.ShardMaps[k.Index]
		if err != nil || cfg == nil || !cfg.Frozen() || dst == nil || sm == nil || sm.Copysets[k.Shard] != a.Copyset {
			return
		}
		c := cfg.clone()
		c.Moving = nil
		dst.Shards[a.Shard] = c
		m := *sm
		m.Copysets = slices.Clone(sm.Copysets)
		m.Copysets[k.Shard] = a.To
		in.ShardMaps[k.Index] = &m
	case ActPrune:
		if cs := in.Copysets[a.Copyset]; cs != nil {
			if cfg := cs.Shards[a.Shard]; cfg != nil && cfg.UUID == a.UUID && (a.Term == 0 || cfg.Term == a.Term) {
				delete(cs.Shards, a.Shard)
			}
		}
	case ActPruneMap:
		if sm := in.ShardMaps[a.Index]; sm != nil && sm.UUID == a.UUID {
			delete(in.ShardMaps, a.Index)
		}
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
func NewShardCfg(members []NodeID, primary NodeID, live map[NodeID]bool, uuid string) *ShardCfg {
	p := newShardPrimary(members, primary, live)
	if p == "" {
		return nil
	}
	cfg := &ShardCfg{Term: 1, Primary: p, UUID: uuid}
	for _, m := range members {
		if live[m] {
			cfg.InSync = append(cfg.InSync, m)
		}
	}
	return cfg
}

// assignPrimary is the planned primary of shard i when the stored map is
// the one the action planned, else no preference (a racing controller's
// map won: any live member will do).
func assignPrimary(a Action, stored *ShardMap, i int) NodeID {
	if slices.Equal(stored.Copysets, a.Map.Copysets) && i < len(a.Primaries) {
		return a.Primaries[i]
	}
	return ""
}
