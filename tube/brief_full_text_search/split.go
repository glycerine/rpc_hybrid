package brief

// Shard split: POST|PUT /{index}/_split/{target} (SPLIT_DESIGN.md,
// DETAILED_DESIGN §20.9, status-board row 15).
//
// The source must be write-blocked. The target gets f·n shards (f a power
// of two); child t lives on the copyset of parent t/f, with the parent's
// primary as its primary. Each parent's primary then copies its documents
// into the children through the children's ordinary write path, once
// every op it holds is on its whole in-sync set (GCP = LCP; TLA+
// BriefSplit). The target stays write-blocked in the catalog until the
// copy is complete.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// IndexSplitting is a split target's catalog state while the split writes
// its shard map and configs. The planner neither assigns nor prunes such
// an index; the split marks it ready itself.
const IndexSplitting IndexState = "splitting"

// Tests set these while seeders of an earlier, abandoned split may still
// be running (a seeder outlives the request that started it), so they are
// atomics (a plain global raced: log.red3, TestSplit_ResumeAfterAbandonedRequest).
var (
	// splitPageBytesV bounds one page of documents the seeder copies.
	splitPageBytesV atomic.Int64
	// splitSeedHookV, when set (tests), runs after the seeder of source
	// shard k has copied page number page (1-based).
	splitSeedHookV atomic.Pointer[func(n *Node, k ShardKey, page int)]
)

func init() { splitPageBytesV.Store(1 << 20) }

func splitPageBytes() int { return int(splitPageBytesV.Load()) }

// setSplitPageBytes sets the page bound and returns the old one (tests).
func setSplitPageBytes(n int) int { return int(splitPageBytesV.Swap(int64(n))) }

// setSplitSeedHook installs (nil: removes) the seeder hook (tests).
func setSplitSeedHook(f func(n *Node, k ShardKey, page int)) {
	if f == nil {
		splitSeedHookV.Store(nil)
		return
	}
	splitSeedHookV.Store(&f)
}

var (
	// splitGCPWait is how long the seeder waits for GCP = LCP before it
	// answers "unavailable" (the coordinator retries).
	splitGCPWait = 2 * time.Second

	errSplitSourceChanged   = errors.New("brief: split source changed during the split")
	errSplitSourceUnblocked = errors.New("brief: split source is not write-blocked")
	errSplitTargetTaken     = errors.New("brief: split target name is taken")
)

func init() {
	nodeRPCHooks["splitseed"] = func(ctx context.Context, n *Node, from NodeID, req []byte) ([]byte, error) {
		var q SplitSeedRPC
		if err := decode(req, &q); err != nil {
			return nil, err
		}
		resp, err := n.splitSeedShard(ctx, &q)
		if err != nil {
			return nil, err
		}
		return encode(resp)
	}
}

// ---------------- the REST handler ----------------

func splitBlockErr(src string) *esError {
	return esErr(500, "illegal_state_exception", "index %s must block write operations to resize index. use \"index.blocks.write=true\"", src)
}

// splitRoutingShards is the most shards a split chain from n can reach:
// n doubled while it stays within MaxShards (ES: number_of_routing_shards).
func splitRoutingShards(n int) int {
	r := n
	for r*2 <= MaxShards {
		r *= 2
	}
	return r
}

// splitTargetShards validates index.number_of_shards for a split of an
// n-shard source, with OpenSearch's errors (pinned against 3.10.1).
func splitTargetShards(n int, flat map[string]string) (int, error) {
	s := flat["index.number_of_shards"]
	if s == "" {
		return 0, esErr(400, "action_request_validation_exception", "Validation Failed: 1: index.number_of_shards is required for split operations;")
	}
	t, err := strconv.Atoi(s)
	if err != nil || t < 1 {
		return 0, esErr(400, "illegal_argument_exception", "Failed to parse value [%s] for setting [index.number_of_shards] must be >= 1", s)
	}
	if t < n {
		return 0, esErr(400, "illegal_argument_exception", "the number of source shards [%d] must be less that the number of target shards [%d]", n, t)
	}
	if t%n != 0 {
		return 0, esErr(400, "illegal_argument_exception", "the number of source shards [%d] must be a factor of [%d]", n, t)
	}
	if f := t / n; f&(f-1) != 0 || t > MaxShards {
		return 0, esErr(500, "illegal_state_exception", "the number of routing shards [%d] must be a multiple of the target shards [%d]", splitRoutingShards(n), t)
	}
	return t, nil
}

// splitTargetDef is the target's ES definition: the source's mappings and
// settings (the write block included, as ES copies it), overlaid by the
// request's settings (null removes one), plus the resize provenance.
func splitTargetDef(src *esIndexDef, srcName, srcUUID string, shards int, body map[string]string) *esIndexDef {
	d := &esIndexDef{Mappings: deepCopyMap(src.Mappings), Settings: map[string]string{}}
	for k, v := range src.Settings {
		switch {
		case k == "index.uuid", k == "index.provided_name", k == "index.creation_date",
			k == "index.number_of_routing_shards",
			strings.HasPrefix(k, "index.version."), strings.HasPrefix(k, "index.resize."):
			continue
		}
		d.Settings[k] = v
	}
	for k, v := range body {
		if v == "" {
			delete(d.Settings, k)
		} else {
			d.Settings[k] = v
		}
	}
	d.Settings["index.number_of_shards"] = strconv.Itoa(shards)
	d.Settings["index.resize.source.name"] = srcName
	d.Settings["index.resize.source.uuid"] = srcUUID
	return d
}

func (a *esAPI) split(q *esReq) error {
	ctx, cp := q.ctx, a.n.cfg.CP
	src, tgt := q.vars["index"], q.vars["target"]
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	for k := range body {
		if k != "settings" && k != "aliases" {
			return esErr(400, "x_content_parse_exception", "[resize_request] unknown field [%s]", k)
		}
	}
	flat := map[string]string{}
	if s, ok := body["settings"].(map[string]any); ok {
		flat = flattenSettings(s)
	}
	aliases, _ := body["aliases"].(map[string]any)
	if e := validESIndexName(tgt); e != nil {
		return e
	}
	st, err := a.state(ctx)
	if err != nil {
		return err
	}
	srcMeta := st.indices[src]
	if srcMeta == nil || srcMeta.State != IndexReady {
		return indexNotFound(src)
	}
	if st.defs[src].Settings["index.blocks.write"] != "true" {
		return splitBlockErr(src)
	}

	// A split of the same source into the same target that did not
	// finish (its coordinator died, or the client gave up) is resumed.
	var rec SplitRec
	recVer, err := GetRecord(ctx, cp, TableSplit, tgt, &rec)
	switch {
	case errors.Is(err, ErrNotFound):
		recVer = 0
	case err != nil:
		return err
	}
	resume := recVer != 0 && rec.Source == src && rec.SourceUUID == srcMeta.UUID
	if resume {
		if m := st.indices[tgt]; m == nil {
			// placement never started, or the target was deleted: a new
			// incarnation (UUIDs are never reused)
			rec.TargetUUID = randomHex(16)
			rec.Seeded = false
		} else if m.UUID != rec.TargetUUID {
			resume = false
		}
	}
	if !resume {
		shards, err := splitTargetShards(srcMeta.Shards, flat)
		if err != nil {
			return err
		}
		if st.aliases[tgt] != nil || st.streams[tgt] != nil {
			return esErr(400, "invalid_index_name_exception", "Invalid index name [%s], already exists as alias", tgt).with("index", tgt)
		}
		if m := st.indices[tgt]; m != nil {
			return esErr(400, "resource_already_exists_exception", "index [%s/%s] already exists", tgt, m.UUID).with("index", tgt).with("index_uuid", m.UUID)
		}
		def, err := json.Marshal(splitTargetDef(st.defs[src], src, srcMeta.UUID, shards, flat))
		if err != nil {
			return err
		}
		al, err := json.Marshal(aliases)
		if err != nil {
			return err
		}
		rec = SplitRec{Source: src, SourceUUID: srcMeta.UUID, SourceShards: srcMeta.Shards,
			Target: tgt, TargetUUID: randomHex(16), TargetShards: shards, Def: def, Aliases: al, Started: time.Now()}
	}
	b, err := rec.MarshalMsg(nil)
	if err != nil {
		return err
	}
	if _, err := cp.CAS(ctx, TableSplit, tgt, recVer, b); err != nil {
		if errors.Is(err, ErrCASConflict) {
			return esErr(400, "resource_already_exists_exception", "index [%s/_na_] already exists", tgt).with("index", tgt).with("index_uuid", "_na_")
		}
		return err
	}
	if err := a.runSplit(ctx, &rec, srcMeta); err != nil {
		if errors.Is(err, errSplitTargetTaken) {
			a.n.splitDropRec(context.Background(), &rec)
			return esErr(400, "resource_already_exists_exception", "index [%s/_na_] already exists", tgt).with("index", tgt).with("index_uuid", "_na_")
		}
		if errors.Is(err, errSplitSourceChanged) || errors.Is(err, errSplitSourceUnblocked) ||
			strings.Contains(err.Error(), errSplitSourceChanged.Error()) {
			// the source took writes: the target is not a copy of it
			dctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			a.deleteIndexES(dctx, tgt)
			a.n.splitDropRec(dctx, &rec)
			cancel()
			return splitBlockErr(src)
		}
		return err
	}
	return q.ok(map[string]any{"acknowledged": true, "shards_acknowledged": true, "index": tgt})
}

// runSplit performs (or resumes) every step after the SplitRec is stored.
func (a *esAPI) runSplit(ctx context.Context, rec *SplitRec, srcMeta *IndexMeta) error {
	n := a.n
	// 1. The block is confirmed by every source primary (idempotent).
	if err := n.SetWriteBlock(ctx, rec.Source, true); err != nil {
		return err
	}
	// 2. Place the target, write-blocked in the catalog.
	final := &esIndexDef{}
	if err := decodeJSONNumber(rec.Def, final); err != nil {
		return err
	}
	seeding := *final
	seeding.Settings = map[string]string{}
	for k, v := range final.Settings {
		seeding.Settings[k] = v
	}
	seeding.Settings["index.blocks.write"] = "true"
	sb, err := json.Marshal(&seeding)
	if err != nil {
		return err
	}
	if err := n.splitPlace(ctx, rec, srcMeta.Mapping, sb); err != nil {
		return err
	}
	// 3. Copy the documents, once.
	if !rec.Seeded {
		if _, err := n.splitSeed(ctx, rec); err != nil {
			return err
		}
		_, err := UpdateRecord(ctx, n.cfg.CP, TableSplit, rec.Target, func(old *SplitRec) (*SplitRec, error) {
			if old == nil || old.TargetUUID != rec.TargetUUID {
				return nil, errSplitTargetTaken
			}
			r := *old
			r.Seeded = true
			return &r, nil
		})
		if err != nil {
			return err
		}
		rec.Seeded = true
	}
	// 4. The final definition; a copied write block goes to the configs too.
	if err := a.updateIndexDef(ctx, rec.Target, func(d *esIndexDef) error {
		d.Settings = final.Settings
		d.Mappings = final.Mappings
		return nil
	}); err != nil {
		return err
	}
	if final.blocked() {
		if err := n.SetWriteBlock(ctx, rec.Target, true); err != nil {
			return err
		}
	}
	var aliases map[string]any
	if len(rec.Aliases) > 0 {
		decodeJSONNumber(rec.Aliases, &aliases)
	}
	if len(aliases) > 0 {
		var acts []any
		for _, al := range sortedKeys(aliases) {
			add := map[string]any{"index": rec.Target, "alias": al}
			if p, ok := aliases[al].(map[string]any); ok {
				for k, v := range p {
					add[k] = v
				}
			}
			acts = append(acts, map[string]any{"add": add})
		}
		if err := a.applyAliasActions(ctx, acts); err != nil {
			return err
		}
	}
	n.splitDropRec(ctx, rec)
	return nil
}

// splitDropRec removes rec's SplitRec if it is still the stored one.
func (n *Node) splitDropRec(ctx context.Context, rec *SplitRec) {
	cur, err := n.cfg.CP.Get(ctx, TableSplit, rec.Target)
	if err != nil {
		return
	}
	var r SplitRec
	if unmarshalMsg(cur.Val, &r) == nil && r.TargetUUID == rec.TargetUUID {
		n.cfg.CP.Delete(ctx, TableSplit, rec.Target, cur.Version)
	}
}

// ---------------- placement ----------------

// splitPlace creates the target (SPLIT_DESIGN.md §3 step 2): the catalog
// record in state splitting, the shard map with child t on parent t/f's
// copyset, each child's config (primary: the parent's), then ready.
// Every write is create-or-confirm, so a resumed split repeats it safely.
func (n *Node) splitPlace(ctx context.Context, rec *SplitRec, mapping, esDef []byte) error {
	cp := n.cfg.CP
	uuid := rec.TargetUUID
	meta := &IndexMeta{Name: rec.Target, UUID: uuid, Shards: rec.TargetShards, Replicas: n.cfg.Planner.R,
		Mapping: mapping, State: IndexSplitting, Created: rec.Started, ES: esDef}
	if err := meta.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	_, err := UpdateRecord(ctx, cp, TableCatalog, rec.Target, func(old *IndexMeta) (*IndexMeta, error) {
		switch {
		case old == nil:
			return meta, nil
		case old.UUID == uuid:
			return nil, ErrNoChange
		}
		return nil, errSplitTargetTaken
	})
	if err != nil && !errors.Is(err, ErrNoChange) {
		return err
	}
	var srcMap ShardMap
	if _, err := GetRecord(ctx, cp, TableShardMap, rec.Source, &srcMap); err != nil {
		return err
	}
	if srcMap.UUID != rec.SourceUUID || len(srcMap.Copysets) != rec.SourceShards {
		return errSplitSourceChanged
	}
	f := rec.TargetShards / rec.SourceShards
	want := &ShardMap{Index: rec.Target, UUID: uuid}
	for t := 0; t < rec.TargetShards; t++ {
		want.Copysets = append(want.Copysets, srcMap.Copysets[t/f])
	}
	var sm ShardMap
	for {
		_, err := UpdateRecord(ctx, cp, TableShardMap, rec.Target, func(old *ShardMap) (*ShardMap, error) {
			if old == nil {
				return want, nil
			}
			return nil, ErrNoChange
		})
		if err != nil && !errors.Is(err, ErrNoChange) {
			return err
		}
		if _, err := GetRecord(ctx, cp, TableShardMap, rec.Target, &sm); err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if sm.UUID == uuid {
			break
		}
		// a dead incarnation's map: the planner prunes it
		if err := splitPause(ctx, n); err != nil {
			return err
		}
	}
	v, err := loadView(ctx, cp)
	if err != nil {
		return err
	}
	live := n.cfg.Membership.Live()
	for t, csid := range sm.Copysets {
		k := ShardKey{rec.Target, t}.String()
		_, pcfg := v.shardCfg(ShardKey{rec.Source, t / f})
		prim := NodeID("")
		if pcfg != nil {
			prim = pcfg.Primary
		}
		for {
			stale := false
			_, err := UpdateRecord(ctx, cp, TableCopysets, csid, func(old *CopysetRec) (*CopysetRec, error) {
				if old == nil {
					return nil, fmt.Errorf("brief: split %s: copyset %s is gone", rec.Target, csid)
				}
				if cur := old.Shards[k]; cur != nil {
					stale = !cfgOfIncarnation(cur, uuid)
					return nil, ErrNoChange
				}
				cfg := NewShardCfg(old.Members, prim, live, uuid)
				if cfg == nil {
					return nil, fmt.Errorf("%w: no live member of copyset %s for %s", ErrUnavailable, csid, k)
				}
				cs := old.Clone()
				cs.Shards[k] = cfg
				return cs, nil
			})
			if err != nil && !errors.Is(err, ErrNoChange) {
				if !errors.Is(err, ErrUnavailable) {
					return err
				}
				stale = true
			}
			if !stale {
				break
			}
			// a dead incarnation's config (pruned by the planner), or no
			// live member yet
			if err := splitPause(ctx, n); err != nil {
				return err
			}
			live = n.cfg.Membership.Live()
		}
	}
	_, err = UpdateRecord(ctx, cp, TableCatalog, rec.Target, func(old *IndexMeta) (*IndexMeta, error) {
		switch {
		case old == nil || old.UUID != uuid || old.State == IndexDeleting:
			return nil, errSplitTargetTaken
		case old.State == IndexReady:
			return nil, ErrNoChange
		}
		m := *old
		m.State = IndexReady
		return &m, nil
	})
	if err != nil && !errors.Is(err, ErrNoChange) {
		return err
	}
	if _, err := BumpVersion(ctx, cp); err != nil {
		return err
	}
	return n.reload(ctx)
}

func splitPause(ctx context.Context, n *Node) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(n.cfg.Poll):
		return nil
	}
}

// ---------------- seeding ----------------

// splitSeed asks each source shard's primary to copy its documents into
// the target, retrying on another primary after a failover.
func (n *Node) splitSeed(ctx context.Context, rec *SplitRec) (int64, error) {
	var total atomic.Int64
	var wg sync.WaitGroup
	errs := make([]error, rec.SourceShards)
	for s := 0; s < rec.SourceShards; s++ {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			k := ShardKey{rec.Source, s}
			errs[s] = n.withRetry(ctx, func(v *view) error {
				if m := v.catalog[rec.Source]; m == nil || m.UUID != rec.SourceUUID || m.State != IndexReady {
					return errSplitSourceChanged
				}
				_, cfg := v.shardCfg(k)
				if cfg == nil {
					return ErrNoReplica{Shard: k.String()}
				}
				if !cfg.Blocked {
					return errSplitSourceUnblocked
				}
				var out SplitSeedResp
				err := n.call(ctx, cfg.Primary, "splitseed", &SplitSeedRPC{Index: rec.Source, Shard: s,
					SourceUUID: rec.SourceUUID, Target: rec.Target, TargetShards: rec.TargetShards, SourceShards: rec.SourceShards}, &out)
				if err == nil {
					total.Add(out.Docs)
				}
				return err
			})
		}(s)
	}
	wg.Wait()
	return total.Load(), errors.Join(errs...)
}

// splitSeedShard is the seeder, on the node holding the source shard's
// primary (SPLIT_DESIGN.md §4, TLA+ BriefSplit Seed with SeedGuard =
// "committed"). It reads the shard only when:
//   - it is the primary, with read authority, its config is blocked, and
//     every write it admitted has committed or failed (the block's
//     barrier);
//   - GCP = LCP: every op it holds is on every in-sync member at its
//     term, so no failover can roll any of them back.
//
// Then the store is final: it holds every acknowledged write and nothing
// that can be lost. The documents go to the children with create, so a
// retried seed (after a failover) only adds what an earlier one missed.
func (n *Node) splitSeedShard(ctx context.Context, q *SplitSeedRPC) (*SplitSeedResp, error) {
	k := ShardKey{q.Index, q.Shard}
	lr := n.local(k)
	if lr == nil {
		return nil, ErrNoReplica{Shard: k.String()}
	}
	if lr.uuid != q.SourceUUID {
		return nil, fmt.Errorf("%w: %s is incarnation %s, not %s", errSplitSourceChanged, k, lr.uuid, q.SourceUUID)
	}
	if q.SourceShards < 1 || q.TargetShards%q.SourceShards != 0 {
		return nil, fmt.Errorf("%w: split %d -> %d", ErrInvalid, q.SourceShards, q.TargetShards)
	}
	shift := bits.TrailingZeros(uint(q.TargetShards / q.SourceShards))
	r, sh := lr.rep, lr.sh
	r.mu.Lock()
	prim := r.primary
	var cfg *ShardCfg
	if r.cfg != nil {
		cfg = r.cfg.clone()
	}
	r.mu.Unlock()
	if !prim || cfg == nil {
		return nil, ErrNotPrimary{}
	}
	if !cfg.Blocked {
		// this node has not seen the blocked config yet
		n.RequestRefresh()
		return nil, fmt.Errorf("%w: %s config not blocked here yet", ErrUnavailable, k)
	}
	if _, err := r.WaitBlocked(ctx, cfg.Term, false); err != nil {
		if errors.Is(err, errNotBlockedYet) {
			return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
		return nil, err
	}
	deadline := time.Now().Add(splitGCPWait)
	var m ShardMeta
	for {
		r.advanceGCP()
		if m = sh.Meta(); m.GCP >= m.LCP {
			break
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("%w: %s: GCP %d < LCP %d", ErrUnavailable, k, m.GCP, m.LCP)
		}
		r.wakePumps()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	gen := sh.Gen()
	// Only a primary with read authority holds every acknowledged write
	// (leases.go). One that was deposed and has not heard of it, and that
	// last saw the shard blocked, would seed the children without the
	// writes acknowledged since (TestHandoff_DeposedPrimarySeedsNoSplit).
	if !r.ServesReads() {
		return nil, ErrNotPrimary{}
	}
	var docs int64
	after := ""
	for page := 1; ; page++ {
		ds, more, err := sh.DocPage(after, splitPageBytes()) // ErrClosed if the replica closes mid-seed
		if err != nil {
			return nil, err
		}
		if len(ds) == 0 {
			break
		}
		reqs := make([]WriteReq, len(ds))
		for i, d := range ds {
			if c := ShardOf(d.ID, q.TargetShards); c>>shift != q.Shard {
				return nil, fmt.Errorf("brief: split: doc %q of %s routes to child %d", d.ID, k, c)
			}
			reqs[i] = WriteReq{Op: OpCreate, ID: d.ID, Source: d.Source}
		}
		res, err := n.bulk(ctx, q.Target, reqs)
		if err != nil {
			return nil, err
		}
		for _, x := range res {
			if x.Status >= 300 && !(x.Status == 409 && x.Error == "document_already_exists") {
				return nil, fmt.Errorf("%w: split: copy %q into %s: %d %s", ErrUnavailable, x.ID, q.Target, x.Status, x.Error)
			}
		}
		docs += int64(len(ds))
		if hook := splitSeedHookV.Load(); hook != nil {
			(*hook)(n, k, page)
		}
		after = ds[len(ds)-1].ID
		if !more {
			break
		}
	}
	// nothing was applied to the store while it was read
	if m2 := sh.Meta(); m2.LCP != m.LCP || sh.Gen() != gen {
		return nil, fmt.Errorf("%w: %s LCP %d -> %d", errSplitSourceChanged, k, m.LCP, m2.LCP)
	}
	return &SplitSeedResp{Docs: docs, LCP: m.LCP}, nil
}
