package brief

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// controller runs on every node but acts only while its node holds the
// controller lease (brief-ctl/leader). Every action is applied by CAS and
// re-validated against the record it changes, so two controllers that
// both believe they lead (clock trouble) cannot corrupt placement: the
// second's stale actions fail validation and are skipped (DETAILED_DESIGN
// §9, TLA config StaleController).
type controller struct {
	n         *Node
	mu        sync.Mutex // guards leader and until (read by IsLeader)
	leader    bool
	until     time.Time
	downSince map[NodeID]time.Time
	applied   atomic.Int64
}

func newController(n *Node) *controller {
	return &controller{n: n, downSince: map[NodeID]time.Time{}}
}

func (c *controller) loop() {
	defer c.n.wg.Done()
	t := time.NewTicker(c.n.cfg.CtlEvery)
	defer t.Stop()
	for {
		ch := c.n.cfg.Membership.Changed()
		select {
		case <-c.n.done:
			return
		case <-t.C:
		case <-ch:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := c.tick(ctx); err != nil && !c.n.closing() && !errors.Is(err, context.Canceled) {
			log.Printf("brief %s: controller: %v", c.n.ID(), err)
		}
		cancel()
	}
}

// IsLeader reports whether this node currently holds the controller lease.
func (c *controller) IsLeader() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leader && time.Now().Before(c.until)
}

func (c *controller) stepDown() {
	c.mu.Lock()
	c.leader = false
	c.mu.Unlock()
}

func (c *controller) tick(ctx context.Context) error {
	if err := c.lease(ctx); err != nil {
		return err
	}
	if !c.IsLeader() {
		return nil
	}
	return c.step(ctx)
}

// lease acquires, renews or observes the controller lease. Renewal writes
// only when less than half the lease remains.
func (c *controller) lease(ctx context.Context) error {
	n := c.n
	cp := n.cfg.CP
	self := n.ID()
	if !n.cfg.Membership.LeaseValid() {
		c.stepDown()
		return nil
	}
	now := time.Now()
	var cur LeaseRec
	ver, err := GetRecord(ctx, cp, TableCtl, KeyLeader, &cur)
	switch {
	case errors.Is(err, ErrNotFound):
		ver, cur = 0, LeaseRec{}
	case err != nil:
		c.stepDown()
		return err
	}
	live := n.cfg.Membership.Live()
	var next *LeaseRec
	switch {
	case cur.Holder == self:
		if cur.Until.Sub(now) < n.cfg.LeaseDur/2 {
			next = &LeaseRec{Holder: self, Until: now.Add(n.cfg.LeaseDur), Epoch: cur.Epoch}
		} else {
			c.becomeLeader(cur.Until)
			return nil
		}
	case ver == 0 || now.After(cur.Until.Add(n.cfg.ClockDrift)) || !live[cur.Holder]:
		next = &LeaseRec{Holder: self, Until: now.Add(n.cfg.LeaseDur), Epoch: cur.Epoch + 1}
	default:
		c.stepDown()
		return nil
	}
	b, err := next.MarshalMsg(nil)
	if err != nil {
		return err
	}
	if _, err := cp.CAS(ctx, TableCtl, KeyLeader, ver, b); err != nil {
		c.stepDown()
		if errors.Is(err, ErrCASConflict) {
			return nil
		}
		return err
	}
	c.becomeLeader(next.Until)
	return nil
}

func (c *controller) becomeLeader(until time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.leader {
		c.downSince = map[NodeID]time.Time{}
	}
	c.leader, c.until = true, until
}

// step plans once from a fresh read of placement and applies the actions.
func (c *controller) step(ctx context.Context) error {
	n := c.n
	v, err := loadView(ctx, n.cfg.CP)
	if err != nil {
		return err
	}
	now := time.Now()
	live := n.cfg.Membership.Live()
	for id := range v.nodes {
		if live[id] {
			delete(c.downSince, id)
		} else if _, ok := c.downSince[id]; !ok {
			c.downSince[id] = now
		}
	}
	in := &PlanInput{Now: now, Live: live, Nodes: v.nodes, Catalog: v.catalog, ShardMaps: v.maps,
		Copysets: v.copysets, DownSince: c.downSince, Draining: v.drain, Cfg: n.cfg.Planner}
	acts := Plan(in)
	changed := false
	var firstErr error
	for _, a := range acts {
		ok, err := c.apply(ctx, v, a)
		if err != nil {
			firstErr = err
			break
		}
		if ok {
			changed = true
			c.applied.Add(1)
		}
	}
	if changed {
		if _, err := BumpVersion(ctx, n.cfg.CP); err != nil {
			return err
		}
		n.RequestRefresh()
	}
	return firstErr
}

func skipNoChange(err error) (bool, error) {
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, ErrNoChange), errors.Is(err, ErrNotFound), errors.Is(err, ErrCASConflict):
		return false, nil
	}
	return false, err
}

func (c *controller) updateCopyset(ctx context.Context, id string, mut func(cs *CopysetRec) error) (bool, error) {
	_, err := UpdateRecord(ctx, c.n.cfg.CP, TableCopysets, id, func(old *CopysetRec) (*CopysetRec, error) {
		if old == nil {
			return nil, ErrNoChange
		}
		cs := old.Clone()
		if cs.Shards == nil {
			cs.Shards = map[string]*ShardCfg{}
		}
		if err := mut(cs); err != nil {
			return nil, err
		}
		return cs, nil
	})
	return skipNoChange(err)
}

// apply performs one action by CAS, re-validating it against the record it
// changes. It reports whether anything was written.
func (c *controller) apply(ctx context.Context, v *view, a Action) (bool, error) {
	cp := c.n.cfg.CP
	switch a.Kind {
	case ActFailover, ActDrop:
		return c.updateCopyset(ctx, a.Copyset, func(cs *CopysetRec) error {
			cfg := cs.Shards[a.Shard]
			if cfg == nil || cfg.Term != a.Term {
				return ErrNoChange
			}
			var nc *ShardCfg
			var ok bool
			if a.Kind == ActFailover {
				if cfg.Primary != a.Old {
					return ErrNoChange
				}
				nc, ok = cfg.WithPrimary(a.New)
			} else {
				nc, ok = cfg.WithInSyncRemoved(a.Old)
			}
			if !ok {
				return ErrNoChange
			}
			cs.Shards[a.Shard] = nc
			return nil
		})
	case ActReplace:
		return c.updateCopyset(ctx, a.Copyset, func(cs *CopysetRec) error {
			r, err := cs.WithMemberReplaced(a.Old, a.New)
			if err != nil {
				return ErrNoChange
			}
			*cs = *r
			return nil
		})
	case ActState:
		return c.updateCopyset(ctx, a.Copyset, func(cs *CopysetRec) error {
			if cs.State == a.State || (a.State == CopysetRetired && len(cs.Shards) > 0) {
				return ErrNoChange
			}
			cs.State = a.State
			return nil
		})
	case ActForm:
		b, err := a.Rec.MarshalMsg(nil)
		if err != nil {
			return false, err
		}
		_, err = cp.CAS(ctx, TableCopysets, a.Rec.ID, 0, b)
		return skipNoChange(err)
	case ActAssign:
		// TLA+ BriefPlacement: the map slot is written only when empty (or
		// already ours) -- never over another incarnation's map, which the
		// planner prunes first -- and the configs go where the STORED map
		// says, since a racing controller's map may have won.
		wrote := false
		uuid := a.Map.UUID
		_, err := UpdateRecord(ctx, cp, TableShardMap, a.Index, func(old *ShardMap) (*ShardMap, error) {
			if old != nil {
				return nil, ErrNoChange
			}
			return a.Map, nil
		})
		if w, err := skipNoChange(err); err != nil {
			return false, err
		} else {
			wrote = wrote || w
		}
		var sm ShardMap
		if _, err := GetRecord(ctx, cp, TableShardMap, a.Index, &sm); err != nil {
			return skipNoChange(err)
		}
		if sm.UUID != uuid {
			return wrote, nil // the slot holds another incarnation's map
		}
		live := c.n.cfg.Membership.Live()
		for i, csid := range sm.Copysets {
			k := ShardKey{a.Index, i}.String()
			ours := true
			w, err := c.updateCopyset(ctx, csid, func(cs *CopysetRec) error {
				if cur := cs.Shards[k]; cur != nil {
					ours = cfgOfIncarnation(cur, uuid)
					return ErrNoChange
				}
				// Re-validated against the current record: the planned
				// primary may have been replaced or died since planning.
				cfg := NewShardCfg(cs.Members, assignPrimary(a, &sm, i), live, uuid)
				if cfg == nil {
					return fmt.Errorf("brief: no live member of copyset %s for %s", csid, k)
				}
				cs.Shards[k] = cfg
				return nil
			})
			if err != nil {
				return false, err
			}
			wrote = wrote || w
			if !ours {
				return wrote, nil // a dead incarnation's config: pruned, then retried
			}
		}
		_, err = UpdateRecord(ctx, cp, TableCatalog, a.Index, func(old *IndexMeta) (*IndexMeta, error) {
			if old == nil || old.UUID != uuid || old.State != IndexCreating {
				return nil, ErrNoChange
			}
			m := *old
			m.State = IndexReady
			return &m, nil
		})
		w, err := skipNoChange(err)
		return wrote || w, err
	case ActDelete:
		wrote := false
		prefix := a.Index + "/"
		for csid, cs := range v.copysets {
			has := false
			for k := range cs.Shards {
				if strings.HasPrefix(k, prefix) {
					has = true
				}
			}
			if !has {
				continue
			}
			w, err := c.updateCopyset(ctx, csid, func(cs *CopysetRec) error {
				n := 0
				for k, cfg := range cs.Shards {
					if strings.HasPrefix(k, prefix) && cfgOfIncarnation(cfg, a.UUID) {
						delete(cs.Shards, k)
						n++
					}
				}
				if n == 0 {
					return ErrNoChange
				}
				return nil
			})
			if err != nil {
				return false, err
			}
			wrote = wrote || w
		}
		for _, table := range []string{TableShardMap, TableCatalog} {
			cur, err := cp.Get(ctx, table, a.Index)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				return false, err
			}
			if table == TableCatalog {
				var m IndexMeta
				if unmarshalMsg(cur.Val, &m) != nil || m.State != IndexDeleting || m.UUID != a.UUID {
					continue
				}
			} else {
				var m ShardMap
				if unmarshalMsg(cur.Val, &m) != nil || m.UUID != a.UUID {
					continue // a newer incarnation's map
				}
			}
			w, err := skipNoChange(cp.Delete(ctx, table, a.Index, cur.Version))
			if err != nil {
				return false, err
			}
			wrote = wrote || w
		}
		return wrote, nil
	case ActPrune:
		return c.updateCopyset(ctx, a.Copyset, func(cs *CopysetRec) error {
			// the term guards a moved-back config of the same incarnation (§19.3)
			if cfg := cs.Shards[a.Shard]; cfg == nil || cfg.UUID != a.UUID || (a.Term != 0 && cfg.Term != a.Term) {
				return ErrNoChange
			}
			delete(cs.Shards, a.Shard)
			return nil
		})
	case ActMoveStart:
		var dst CopysetRec
		if _, err := GetRecord(ctx, cp, TableCopysets, a.To, &dst); err != nil {
			return skipNoChange(err)
		}
		if dst.State != CopysetHealthy {
			return false, nil
		}
		return c.updateCopyset(ctx, a.Copyset, func(cs *CopysetRec) error {
			cfg := cs.Shards[a.Shard]
			if cfg == nil || cfg.Term != a.Term || cfg.UUID != a.UUID {
				return ErrNoChange
			}
			nc, ok := cfg.WithMoveStarted(a.To, dst.Members)
			if !ok {
				return ErrNoChange
			}
			cs.Shards[a.Shard] = nc
			return nil
		})
	case ActMoveFlip:
		return c.updateCopyset(ctx, a.Copyset, func(cs *CopysetRec) error {
			cfg := cs.Shards[a.Shard]
			if cfg == nil || cfg.Term != a.Term || cfg.Moving == nil || cfg.Moving.To != a.To {
				return ErrNoChange
			}
			nc, ok := cfg.WithMoveFlipped(a.New)
			if !ok {
				return ErrNoChange
			}
			cs.Shards[a.Shard] = nc
			return nil
		})
	case ActMoveAbort:
		return c.updateCopyset(ctx, a.Copyset, func(cs *CopysetRec) error {
			cfg := cs.Shards[a.Shard]
			if cfg == nil || cfg.Term != a.Term {
				return ErrNoChange
			}
			nc, ok := cfg.WithMoveAborted(cs.Members)
			if !ok {
				return ErrNoChange
			}
			cs.Shards[a.Shard] = nc
			return nil
		})
	case ActMoveFinish:
		return c.finishMove(ctx, a)
	case ActPruneMap:
		cur, err := cp.Get(ctx, TableShardMap, a.Index)
		if err != nil {
			return skipNoChange(err)
		}
		var m ShardMap
		if unmarshalMsg(cur.Val, &m) != nil || m.UUID != a.UUID {
			return false, nil
		}
		return skipNoChange(cp.Delete(ctx, TableShardMap, a.Index, cur.Version))
	}
	return false, nil
}

// finishMove is §19.1 step 3: copy the frozen config to the destination,
// then point the map's slot at it. Both re-read fresh records; a config
// that is not frozen toward a.To, or a slot that no longer names the
// source, means another controller got here first.
func (c *controller) finishMove(ctx context.Context, a Action) (bool, error) {
	cp := c.n.cfg.CP
	k, err := ParseShardKey(a.Shard)
	if err != nil {
		return false, nil
	}
	var src CopysetRec
	if _, err := GetRecord(ctx, cp, TableCopysets, a.Copyset, &src); err != nil {
		return skipNoChange(err)
	}
	cfg := src.Shards[a.Shard]
	if cfg == nil || !cfg.Frozen() || cfg.Moving.To != a.To || cfg.UUID != a.UUID {
		return false, nil
	}
	copied := cfg.clone()
	copied.Moving = nil
	wrote, err := c.updateCopyset(ctx, a.To, func(cs *CopysetRec) error {
		if cs.State == CopysetRetired {
			return fmt.Errorf("brief: move target %s retired", a.To)
		}
		if cur := cs.Shards[a.Shard]; cur != nil {
			if cur.UUID != copied.UUID {
				return ErrNoChange // another incarnation's: pruned first
			}
			if cur.Term >= copied.Term {
				return ErrNoChange // already copied
			}
		}
		cs.Shards[a.Shard] = copied
		return nil
	})
	if err != nil {
		return false, err
	}
	var dst CopysetRec
	if _, err := GetRecord(ctx, cp, TableCopysets, a.To, &dst); err != nil {
		return skipNoChange(err)
	}
	if cur := dst.Shards[a.Shard]; cur == nil || cur.UUID != copied.UUID || cur.Term != copied.Term {
		return wrote, nil
	}
	_, err = UpdateRecord(ctx, cp, TableShardMap, k.Index, func(old *ShardMap) (*ShardMap, error) {
		if old == nil || old.UUID != a.UUID || k.Shard >= len(old.Copysets) || old.Copysets[k.Shard] != a.Copyset {
			return nil, ErrNoChange
		}
		m := *old
		m.Copysets = slices.Clone(old.Copysets)
		m.Copysets[k.Shard] = a.To
		return &m, nil
	})
	w, err := skipNoChange(err)
	return wrote || w, err
}
