package brief

// Control-plane records, serialized with greenpack.

//go:generate greenpack

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

// Control-plane tables, all small and slow-changing (ARCHITECTURE §4.1).
// In Tube each is named with the cluster's prefix in front, brief- by
// default: brief-catalog.
const (
	TableNodes    = "nodes"
	TableCatalog  = "catalog"
	TableShardMap = "shardmap"
	TableCopysets = "copysets"
	TableCtl      = "ctl"
	TableDrain    = "drain" // node id -> DrainRec: replace this live node

	KeyLeader  = "leader"
	KeyVersion = "version"

	// MaxMappingBytes bounds an index mapping kept in the control plane.
	MaxMappingBytes = 64 << 10
)

var (
	ErrNotFound    = errors.New("brief: not found")
	ErrCASConflict = errors.New("brief: compare-and-swap conflict")
	ErrNoChange    = errors.New("brief: no change")
	ErrUnavailable = errors.New("brief: unavailable")
	// ErrShardFrozen: the config has flipped in a shard move and only the
	// controller's finish step may change it (DETAILED_DESIGN §19.2).
	ErrShardFrozen = errors.New("brief: shard config is frozen by a move")
)

// CopysetState is the lifecycle state of a copyset.
type CopysetState string

const (
	CopysetHealthy    CopysetState = "healthy"
	CopysetDegraded   CopysetState = "degraded"   // a member is down
	CopysetRecovering CopysetState = "recovering" // a replacement is copying
	CopysetRetired    CopysetState = "retired"
	CopysetDraining   CopysetState = "draining" // no_spare shrink: shards move away, then retired
)

// ShardCfg is the replication configuration of one shard: the TLA+ model's
// rec. Terms are per shard (DETAILED_DESIGN §1.2).
type ShardCfg struct {
	Term    int64    `json:"term" zid:"0"`
	Primary string   `json:"primary" zid:"1"`
	InSync  []string `json:"in_sync" zid:"2"`
	// UUID is the index incarnation the config was created for. Index
	// names are reused; UUIDs never are, so a config of a deleted
	// incarnation can be told apart from the live one's (TLA+
	// BriefPlacement). Empty only in hand-built test records, where it
	// matches any incarnation.
	UUID string `json:"uuid,omitempty" zid:"3"`
	// Moving is set while the shard moves to another copyset (§19).
	Moving *ShardMove `json:"moving,omitempty" zid:"4"`
	// Blocked is the write block (DETAILED_DESIGN §20.6): the primary
	// admits no write while its config is blocked.
	Blocked bool `json:"blocked,omitempty" zid:"5"`
}

// WithBlocked sets or clears the write block, term+1 (TLA+ Block).
func (c *ShardCfg) WithBlocked(on bool) (*ShardCfg, bool) {
	if c.Blocked == on {
		return c, false
	}
	r := c.clone()
	r.Blocked = on
	r.Term++
	return r, true
}

// ShardMove describes a shard move in progress (DETAILED_DESIGN §19.1).
type ShardMove struct {
	To      string   `json:"to" zid:"0"`      // destination copyset
	Members []string `json:"members" zid:"1"` // its members when the move started
	Flipped bool     `json:"flipped" zid:"2"` // primary and in-sync set are now on To; frozen
}

// Frozen reports whether the config has flipped in a move: until the
// controller finishes the move, nothing may change it (§19.2).
func (c *ShardCfg) Frozen() bool { return c.Moving != nil && c.Moving.Flipped }

// EffectiveMembers are the nodes that host the shard and that its primary
// streams to, copies to and joins (§19.1): the copyset's members, plus the
// destination's while moving, and only the destination's once flipped.
func EffectiveMembers(cs *CopysetRec, c *ShardCfg) []NodeID {
	switch {
	case c == nil || c.Moving == nil:
		return slices.Clone(cs.Members)
	case c.Moving.Flipped:
		return slices.Clone(c.Moving.Members)
	}
	r := slices.Clone(cs.Members)
	for _, m := range c.Moving.Members {
		if !slices.Contains(r, m) {
			r = append(r, m)
		}
	}
	sort.Strings(r)
	return r
}

// WithMoveStarted starts moving the shard to copyset to (§19.1 step 1).
// The term is unchanged: no in-sync set changes.
func (c *ShardCfg) WithMoveStarted(to string, members []NodeID) (*ShardCfg, bool) {
	if c.Moving != nil {
		return c, false
	}
	r := c.clone()
	r.Moving = &ShardMove{To: to, Members: slices.Clone(members)}
	return r, true
}

// WithMoveFlipped is step 2 (TLA+ MoveFlip): term+1, primary q, in sync
// exactly the destination members; frozen. Every destination member must
// already be in sync.
func (c *ShardCfg) WithMoveFlipped(q NodeID) (*ShardCfg, bool) {
	if c.Moving == nil || c.Moving.Flipped || !slices.Contains(c.Moving.Members, q) {
		return c, false
	}
	for _, m := range c.Moving.Members {
		if !c.IsInSync(m) {
			return c, false
		}
	}
	r := c.clone()
	r.Term++
	r.Primary = q
	r.InSync = slices.Clone(c.Moving.Members)
	sort.Strings(r.InSync)
	r.Moving.Flipped = true
	return r, true
}

// WithMoveAborted ends an unflipped move (TLA+ MoveAbort): term+1, the
// in-sync set back to the source members. The primary must be one.
func (c *ShardCfg) WithMoveAborted(src []NodeID) (*ShardCfg, bool) {
	if c.Moving == nil || c.Moving.Flipped || !slices.Contains(src, c.Primary) {
		return c, false
	}
	r := c.clone()
	r.Term++
	r.Moving = nil
	r.InSync = slices.DeleteFunc(r.InSync, func(x NodeID) bool { return !slices.Contains(src, x) })
	return r, true
}

// DrainRec asks the controller to replace a live node (table brief-drain).
type DrainRec struct {
	Node  string    `json:"node" zid:"0"`
	Since time.Time `json:"since" zid:"1"`
}

// cfgOfIncarnation reports whether c belongs to index incarnation uuid.
func cfgOfIncarnation(c *ShardCfg, uuid string) bool {
	return c != nil && (c.UUID == "" || c.UUID == uuid)
}

func (c *ShardCfg) clone() *ShardCfg {
	r := *c
	r.InSync = slices.Clone(c.InSync)
	if c.Moving != nil {
		m := *c.Moving
		m.Members = slices.Clone(c.Moving.Members)
		r.Moving = &m
	}
	return &r
}

// IsInSync reports whether id is in the in-sync set.
func (c *ShardCfg) IsInSync(id NodeID) bool { return slices.Contains(c.InSync, id) }

// WithInSyncRemoved drops a backup (never the primary) from the in-sync set.
func (c *ShardCfg) WithInSyncRemoved(id NodeID) (*ShardCfg, bool) {
	if id == c.Primary || !c.IsInSync(id) {
		return c, false
	}
	r := c.clone()
	r.InSync = slices.DeleteFunc(r.InSync, func(x NodeID) bool { return x == id })
	r.Term++
	return r, true
}

// WithInSyncAdded adds a caught-up member to the in-sync set.
func (c *ShardCfg) WithInSyncAdded(id NodeID) (*ShardCfg, bool) {
	if c.IsInSync(id) {
		return c, false
	}
	r := c.clone()
	r.InSync = append(r.InSync, id)
	sort.Strings(r.InSync)
	r.Term++
	return r, true
}

// WithPrimary fails over to p, which must be in sync; the old primary
// leaves the in-sync set (it is presumed dead or deposed).
func (c *ShardCfg) WithPrimary(p NodeID) (*ShardCfg, bool) {
	if p == c.Primary || !c.IsInSync(p) {
		return c, false
	}
	r := c.clone()
	old := r.Primary
	r.InSync = slices.DeleteFunc(r.InSync, func(x NodeID) bool { return x == old })
	r.Primary = p
	r.Term++
	return r, true
}

// CopysetRec is the control-plane record of one copyset (table
// brief-copysets). It is changed only by CAS.
type CopysetRec struct {
	ID      string               `json:"id" zid:"0"`
	Members []string             `json:"members" zid:"1"`
	State   CopysetState         `json:"state" zid:"2"`
	Shards  map[string]*ShardCfg `json:"shards" zid:"3"` // ShardKey.String() -> cfg
	// Replaced records the last member replacement (old -> new).
	Replaced map[string]string `json:"replaced,omitempty" zid:"4"`
}

// Clone deep-copies the record so mutators never alias a cached copy.
func (cs *CopysetRec) Clone() *CopysetRec {
	b, _ := cs.MarshalMsg(nil)
	var r CopysetRec
	_ = unmarshalMsg(b, &r)
	if r.Shards == nil {
		r.Shards = map[string]*ShardCfg{}
	}
	return &r
}

func (cs *CopysetRec) HasMember(id NodeID) bool { return slices.Contains(cs.Members, id) }

func (cs *CopysetRec) ShardCfgOf(k ShardKey) *ShardCfg { return cs.Shards[k.String()] }

// SortedShardKeys returns the shard keys in a stable order.
func (cs *CopysetRec) SortedShardKeys() []string {
	ks := make([]string, 0, len(cs.Shards))
	for k := range cs.Shards {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// ValidateMembers checks size and failure-domain distinctness.
func (cs *CopysetRec) ValidateMembers(R int, domains map[NodeID]string) error {
	if len(cs.Members) != R {
		return fmt.Errorf("copyset %s: %d members, want %d", cs.ID, len(cs.Members), R)
	}
	seen, doms := map[NodeID]bool{}, map[string]bool{}
	for _, m := range cs.Members {
		if seen[m] {
			return fmt.Errorf("copyset %s: duplicate member %s", cs.ID, m)
		}
		seen[m] = true
		d := domainOfID(m, domains)
		if doms[d] {
			return fmt.Errorf("copyset %s: two members in domain %s", cs.ID, d)
		}
		doms[d] = true
	}
	return nil
}

// Validate checks the record's structural invariants (DETAILED_DESIGN §4.2).
func (cs *CopysetRec) Validate(R int, domains map[NodeID]string) error {
	if err := cs.ValidateMembers(R, domains); err != nil {
		return err
	}
	for k, c := range cs.Shards {
		if _, err := ParseShardKey(k); err != nil {
			return err
		}
		if c.Term < 1 {
			return fmt.Errorf("copyset %s shard %s: term %d", cs.ID, k, c.Term)
		}
		if !c.IsInSync(c.Primary) {
			return fmt.Errorf("copyset %s shard %s: primary %s not in sync", cs.ID, k, c.Primary)
		}
		seen := map[NodeID]bool{}
		for _, m := range c.InSync {
			if seen[m] {
				return fmt.Errorf("copyset %s shard %s: duplicate in-sync %s", cs.ID, k, m)
			}
			seen[m] = true
			if !cs.HasMember(m) {
				return fmt.Errorf("copyset %s shard %s: in-sync %s not a member", cs.ID, k, m)
			}
		}
	}
	return nil
}

// WithMemberReplaced swaps a failed member for a spare. The failed member
// must already be out of every shard's in-sync set (failover and backup
// removal come first), so the swap never touches a replica that may hold
// acknowledged writes others lack.
func (cs *CopysetRec) WithMemberReplaced(old, repl NodeID) (*CopysetRec, error) {
	if !cs.HasMember(old) || cs.HasMember(repl) {
		return nil, fmt.Errorf("copyset %s: cannot replace %s with %s", cs.ID, old, repl)
	}
	for k, c := range cs.Shards {
		if c.IsInSync(old) {
			return nil, fmt.Errorf("copyset %s: %s still in sync for %s", cs.ID, old, k)
		}
	}
	r := cs.Clone()
	for i, m := range r.Members {
		if m == old {
			r.Members[i] = repl
		}
	}
	sort.Strings(r.Members)
	if r.Replaced == nil {
		r.Replaced = map[NodeID]NodeID{}
	}
	r.Replaced[old] = repl
	r.State = CopysetRecovering
	return r, nil
}

// IndexState is the lifecycle state of an index.
type IndexState string

const (
	IndexCreating IndexState = "creating"
	IndexReady    IndexState = "ready"
	IndexDeleting IndexState = "deleting"
)

// IndexMeta is the catalog record of one index (table brief-catalog).
type IndexMeta struct {
	Name     string     `json:"name" zid:"0"`
	UUID     string     `json:"uuid" zid:"1"`
	Shards   int        `json:"shards" zid:"2"`
	Replicas int        `json:"replicas" zid:"3"`
	Mapping  []byte     `json:"mapping,omitempty" zid:"4"` // bleve IndexMapping JSON; empty = default
	State    IndexState `json:"state" zid:"5"`
	Created  time.Time  `json:"created" zid:"6"`
	// ES is the index's Elasticsearch definition (esIndexDef JSON):
	// mappings, flat settings, blocks. Empty for indexes made by Brief's
	// own API.
	ES []byte `json:"es,omitempty" zid:"7"`
	// Durability is Brief's own API's setting: "" or "durable" (each
	// commit synced before it is acked) or "async" (synced every
	// DefaultSyncInterval). The ES/OS index.translog.* settings, in ES,
	// take precedence (SyncPolicy).
	Durability string `json:"durability,omitempty" zid:"8"`
}

// SyncPolicy is how the index's replicas sync commits (Shard.SetDurability).
func (m *IndexMeta) SyncPolicy() (async bool, every time.Duration) {
	async, every = m.Durability == "async", DefaultSyncInterval
	if len(m.ES) == 0 {
		return
	}
	d := esDef(m)
	if v := d.Settings["index.translog.durability"]; v != "" {
		async = strings.EqualFold(v, "async")
	}
	if v := d.Settings["index.translog.sync_interval"]; v != "" {
		if t, err := parseESDuration(v); err == nil && t >= 100*time.Millisecond {
			every = t
		}
	}
	return
}

func (m *IndexMeta) Validate() error {
	if err := ValidIndexName(m.Name); err != nil {
		return err
	}
	if m.UUID == "" {
		return errors.New("brief: index uuid missing")
	}
	switch m.Durability {
	case "", "durable", "async":
	default:
		return fmt.Errorf("brief: durability %q must be durable or async", m.Durability)
	}
	if !ValidShardCount(m.Shards) {
		return fmt.Errorf("brief: shard count %d must be a power of two in [1,%d]", m.Shards, MaxShards)
	}
	if m.Replicas < 1 || m.Replicas > 7 {
		return fmt.Errorf("brief: replicas %d out of range", m.Replicas)
	}
	if len(m.Mapping) > MaxMappingBytes {
		return fmt.Errorf("brief: mapping is %d bytes, max %d", len(m.Mapping), MaxMappingBytes)
	}
	return nil
}

// ShardMap assigns each shard of an index to a copyset (table brief-shardmap).
type ShardMap struct {
	Index    string   `json:"index" zid:"0"`
	UUID     string   `json:"uuid" zid:"1"`
	Copysets []string `json:"copysets" zid:"2"` // shard -> copyset id
}

// NodeInfo is what placement and the data plane need to know about a node.
type NodeInfo struct {
	ID     string `json:"id" zid:"0"`
	Addr   string `json:"addr" zid:"1"`   // data-plane (rpc_hybrid) address
	HTTP   string `json:"http" zid:"2"`   // HTTP API address, if any
	Domain string `json:"domain" zid:"3"` // failure domain (rack, zone, ...)
}

// NodeRec is a node's self-description (table brief-nodes).
type NodeRec struct {
	Info    NodeInfo  `json:"info" zid:"0"`
	Started time.Time `json:"started" zid:"1"`
	// Host and DataDir: where the node keeps its shards' documents and
	// bleve indexes ("" DataDir: in memory), so that they can be found
	// (and wiped) after the node or its host restarts.
	Host    string `json:"host,omitempty" zid:"2"`
	DataDir string `json:"data_dir,omitempty" zid:"3"`
}

// LeaseRec is the controller lease (brief-ctl/leader).
type LeaseRec struct {
	Holder string    `json:"holder" zid:"0"`
	Until  time.Time `json:"until" zid:"1"`
	Epoch  int64     `json:"epoch" zid:"2"`
}

// VersionRec is brief-ctl/version: bumped on every placement change so a
// cache can detect staleness with one small read.
type VersionRec struct {
	V int64 `json:"v" zid:"0"`
}
