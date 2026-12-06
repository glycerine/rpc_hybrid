package brief

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"
)

// Control-plane tables, all small and slow-changing (ARCHITECTURE §4.1).
const (
	TableNodes    = "brief-nodes"
	TableCatalog  = "brief-catalog"
	TableShardMap = "brief-shardmap"
	TableCopysets = "brief-copysets"
	TableCtl      = "brief-ctl"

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
)

// CopysetState is the lifecycle state of a copyset.
type CopysetState string

const (
	CopysetHealthy    CopysetState = "healthy"
	CopysetDegraded   CopysetState = "degraded"   // a member is down
	CopysetRecovering CopysetState = "recovering" // a replacement is copying
	CopysetRetired    CopysetState = "retired"
)

// ShardCfg is the replication configuration of one shard: the TLA+ model's
// rec. Terms are per shard (DETAILED_DESIGN §1.2).
type ShardCfg struct {
	Term    int64    `json:"term"`
	Primary NodeID   `json:"primary"`
	InSync  []NodeID `json:"in_sync"`
}

func (c *ShardCfg) clone() *ShardCfg {
	r := *c
	r.InSync = slices.Clone(c.InSync)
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
	ID      string               `json:"id"`
	Members []NodeID             `json:"members"`
	State   CopysetState         `json:"state"`
	Shards  map[string]*ShardCfg `json:"shards"` // ShardKey.String() -> cfg
	// Replaced records the last member replacement (old -> new).
	Replaced map[NodeID]NodeID `json:"replaced,omitempty"`
}

// Clone deep-copies the record so mutators never alias a cached copy.
func (cs *CopysetRec) Clone() *CopysetRec {
	b, _ := json.Marshal(cs)
	var r CopysetRec
	_ = json.Unmarshal(b, &r)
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
	Name     string          `json:"name"`
	UUID     string          `json:"uuid"`
	Shards   int             `json:"shards"`
	Replicas int             `json:"replicas"`
	Mapping  json.RawMessage `json:"mapping,omitempty"` // bleve IndexMapping JSON; empty = default
	State    IndexState      `json:"state"`
	Created  time.Time       `json:"created"`
}

func (m *IndexMeta) Validate() error {
	if err := ValidIndexName(m.Name); err != nil {
		return err
	}
	if m.UUID == "" {
		return errors.New("brief: index uuid missing")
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
	Index    string   `json:"index"`
	UUID     string   `json:"uuid"`
	Copysets []string `json:"copysets"` // shard -> copyset id
}

// NodeRec is a node's self-description (table brief-nodes).
type NodeRec struct {
	NodeInfo
	Started time.Time `json:"started"`
}

// LeaseRec is the controller lease (brief-ctl/leader).
type LeaseRec struct {
	Holder NodeID    `json:"holder"`
	Until  time.Time `json:"until"`
	Epoch  int64     `json:"epoch"`
}

// VersionRec is brief-ctl/version: bumped on every placement change so a
// cache can detect staleness with one small read.
type VersionRec struct {
	V int64 `json:"v"`
}
