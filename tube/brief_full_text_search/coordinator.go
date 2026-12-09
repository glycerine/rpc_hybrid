package brief

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/glycerine/bleve/v2"
	bsearch "github.com/glycerine/bleve/v2/search"
)

// IndexSpec describes an index to create.
type IndexSpec struct {
	Name    string `json:"name"`
	Shards  int    `json:"shards"`
	Mapping []byte `json:"mapping,omitempty"` // bleve IndexMapping JSON
	ES      []byte `json:"es,omitempty"`      // Elasticsearch definition (esIndexDef JSON)
	// Durability: "" or "durable", or "async" (IndexMeta.Durability).
	Durability string `json:"durability,omitempty"`
	// AllField gives documents the composite _all field (allfield.go).
	AllField bool `json:"all_field,omitempty"`
}

// SearchOptions tune a distributed search.
type SearchOptions struct {
	// WaitIndexed makes every shard wait until its index covers every
	// write committed before the search started (read-your-writes).
	WaitIndexed bool
	// NoSource skips the fetch phase.
	NoSource bool
	// MinSeqNo maps a shard number to a seqno its index must have passed
	// before that shard answers (read-your-writes for given writes, whose
	// responses name their shard and seqno). Bounded by ctx.
	MinSeqNo map[int]uint64
}

// SearchHit is one merged hit.
type SearchHit struct {
	ID        string              `json:"_id"`
	Score     float64             `json:"_score"`
	Sort      []string            `json:"sort,omitempty"`
	Fragments map[string][]string `json:"highlight,omitempty"`
	// Locations are the matched terms' positions (with IncludeLocations),
	// from which the native API cuts its highlight fragments.
	Locations bsearch.FieldTermLocationMap `json:"-"`
	Fields    map[string]any      `json:"fields,omitempty"`
	Source    json.RawMessage     `json:"_source,omitempty"`
}

// ShardsInfo counts shard outcomes of a search.
type ShardsInfo struct {
	Total      int               `json:"total"`
	Successful int               `json:"successful"`
	Failed     int               `json:"failed"`
	Errors     map[string]string `json:"errors,omitempty"`
}

// SearchResponse is the merged result of a distributed search.
type SearchResponse struct {
	Total    uint64               `json:"total"`
	MaxScore float64              `json:"max_score"`
	Took     time.Duration        `json:"took"`
	Hits     []SearchHit          `json:"hits"`
	Facets   bsearch.FacetResults `json:"facets,omitempty"`
	Shards   ShardsInfo           `json:"_shards"`
}

// ClusterStatus is a fresh read of placement, for admin and tests.
type ClusterStatus struct {
	Version  int64         `json:"version"`
	Leader   string        `json:"leader"`
	Nodes    []NodeInfo    `json:"nodes"`
	Live     []NodeID      `json:"live"`
	Indexes  []*IndexMeta  `json:"indexes"`
	Copysets []*CopysetRec `json:"copysets"`
}

// ErrIndexExists and ErrInvalid classify client errors.
var (
	ErrIndexExists = errors.New("brief: index already exists")
	ErrInvalid     = errors.New("brief: invalid request")
)

// retryable reports whether a data-plane error means "placement moved or
// a node is briefly gone; refresh and retry".
func retryable(err error) bool {
	var np ErrNotPrimary
	var nr ErrNoReplica
	var st ErrStaleTerm
	return errors.Is(err, ErrUnreachable) || errors.As(err, &np) || errors.As(err, &nr) || errors.As(err, &st) ||
		errors.Is(err, ErrClosed) || errors.Is(err, ErrUnavailable) || errors.Is(err, ErrNeedSync) ||
		errors.Is(err, context.DeadlineExceeded)
}

// withRetry runs f until it succeeds, fails permanently, or ctx ends;
// a write, so it gives up after Timing.WriteWait (see retryFor).
func (n *Node) withRetry(ctx context.Context, f func(v *view) error) error {
	return n.retryFor(ctx, n.cfg.Timing.WriteWait, f)
}

// retryFor runs f until it succeeds, fails permanently, or ctx ends.
// Between attempts it reloads placement. After wait it gives up with
// ErrUnavailable: a shard whose copies are all on nodes that are gone
// (restarted under another name, or never coming back) would otherwise
// hold a request with no deadline of its own forever.
func (n *Node) retryFor(ctx context.Context, wait time.Duration, f func(v *view) error) error {
	backoff := n.cfg.Timing.Retry
	start := time.Now()
	warned := false
	for {
		err := f(n.curView())
		if err == nil || !retryable(err) {
			return err
		}
		var gone *goneNodeErr
		if !warned && errors.As(err, &gone) {
			n.warnGone(gone, wait)
			warned = true
		}
		if ctx.Err() != nil {
			return fmt.Errorf("%w (last error: %v)", ctx.Err(), err)
		}
		if wait > 0 && time.Since(start) >= wait {
			return fmt.Errorf("%w: no copy answered in %v (last error: %v)", ErrUnavailable, wait, err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last error: %v)", ctx.Err(), err)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 200*time.Millisecond)
		n.reload(ctx)
	}
}

// onNode says which node a shard's call failed on, and whether that node
// is a live member: what an operator needs when a shard is unavailable.
func (n *Node) onNode(k ShardKey, to NodeID, err error) error {
	if err == nil || !retryable(err) {
		return err
	}
	if !n.cfg.Membership.Live()[to] {
		return &goneNodeErr{k: k, to: to, err: err}
	}
	return fmt.Errorf("shard %s on node %s: %w", k, to, err)
}

// goneNodeErr: a shard's call failed on a node that is not a live member.
type goneNodeErr struct {
	k   ShardKey
	to  NodeID
	err error
}

func (e *goneNodeErr) Error() string {
	return fmt.Sprintf("shard %s on node %s, which is not a live member: %v", e.k, e.to, e.err)
}

func (e *goneNodeErr) Unwrap() error { return e.err }

// warnGone warns, at once, that a request waits on a node that is not
// running: it waits up to wait for the node to restart, then fails with
// 503. Once per request (not per retry), and once per shard and node in
// a wait however many requests wait on it.
func (n *Node) warnGone(e *goneNodeErr, wait time.Duration) {
	key := e.k.String() + "@" + e.to
	n.goneMu.Lock()
	if n.goneWarned == nil {
		n.goneWarned = map[string]time.Time{}
	}
	last, ok := n.goneWarned[key]
	now := time.Now()
	if ok && now.Sub(last) < wait {
		n.goneMu.Unlock()
		return
	}
	n.goneWarned[key] = now
	n.goneMu.Unlock()
	logWarnf("brief %s: warning: shard %s is on node %s, which is not running: waiting up to %v for it to restart, then failing with 503 (unavailable)",
		n.ID(), e.k, e.to, wait)
}

// indexMeta returns a ready index, reloading placement once if unknown.
func (n *Node) indexMeta(ctx context.Context, name string) (*IndexMeta, error) {
	checkAt := time.Now().Add(shortfallGrace)
	for attempt := 0; ; attempt++ {
		v := n.curView()
		m := v.catalog[name]
		if m != nil && m.State == IndexReady && v.maps[name] != nil && v.maps[name].UUID == m.UUID {
			return m, nil
		}
		if attempt > 0 && (m == nil || m.State == IndexDeleting) {
			return nil, fmt.Errorf("brief: index %q: %w", name, ErrNotFound)
		}
		// an index recorded but not placed (a refused create keeps its
		// record): if the cluster cannot place it at all, say so now
		// rather than at the caller's deadline
		if now := time.Now(); m != nil && m.State == IndexCreating && now.After(checkAt) {
			checkAt = now.Add(time.Second)
			if why := n.PlacementShortfall(ctx); why != "" {
				return nil, fmt.Errorf("%w: index %q is not placed: %s", ErrUnavailable, name, why)
			}
		}
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(n.cfg.Poll):
			}
		}
		if err := n.reload(ctx); err != nil {
			return nil, err
		}
	}
}

func primaryOf(v *view, k ShardKey) (NodeID, error) {
	_, cfg := v.shardCfg(k)
	if cfg == nil {
		return "", ErrNoReplica{Shard: k.String()}
	}
	return cfg.Primary, nil
}

// readTargets returns the in-sync replicas of a shard, primary first.
func readTargets(v *view, k ShardKey) []NodeID {
	_, cfg := v.shardCfg(k)
	if cfg == nil {
		return nil
	}
	r := []NodeID{cfg.Primary}
	for _, m := range cfg.InSync {
		if m != cfg.Primary {
			r = append(r, m)
		}
	}
	return r
}

// readMode chooses which replicas may answer a read.
type readMode int

const (
	readAny     readMode = iota // any in-sync replica, rotating
	readPrimary                 // the primary only (realtime get)
)

// readCall sends a read to the replicas of a shard that mode allows,
// failing over between them and retrying after a placement reload.
func (n *Node) readCall(ctx context.Context, k ShardKey, mode readMode, method string, req, resp Msg) error {
	return n.retryFor(ctx, n.cfg.Timing.ReadWait, func(v *view) error {
		ts := readTargets(v, k)
		if len(ts) == 0 {
			return ErrNoReplica{Shard: k.String()}
		}
		if mode == readPrimary {
			ts = ts[:1]
		}
		off := 0
		if mode == readAny {
			off = int(atomic.AddUint64(&n.rr, 1) % uint64(len(ts)))
		}
		var err error
		for i := range ts {
			to := ts[(off+i)%len(ts)]
			err = n.onNode(k, to, n.call(ctx, to, method, req, resp))
			if err == nil || !retryable(err) {
				return err
			}
		}
		return err
	})
}

// Bulk applies writes to an index. Results are in request order; per-item
// failures are in the results, the error is for whole-request failures.
func (n *Node) Bulk(ctx context.Context, index string, reqs []WriteReq) ([]WriteResult, error) {
	meta, err := n.indexMeta(ctx, index)
	if err != nil {
		return nil, err
	}
	res := make([]WriteResult, len(reqs))
	groups := map[int][]int{}
	for i := range reqs {
		r := &reqs[i]
		if r.ID == "" {
			if r.Op == OpIndex || r.Op == OpCreate || r.Op == "" {
				r.ID = randomHex(10)
			} else {
				res[i] = badReq("", "missing _id")
				continue
			}
		}
		s := ShardOf(r.ID, meta.Shards)
		groups[s] = append(groups[s], i)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	for s, idxs := range groups {
		wg.Add(1)
		go func(s int, idxs []int) {
			defer wg.Done()
			k := ShardKey{index, s}
			rpc := &WriteRPC{Shard: k}
			for _, i := range idxs {
				rpc.Reqs = append(rpc.Reqs, reqs[i])
			}
			var out WriteRPCResp
			err := n.withRetry(ctx, func(v *view) error {
				p, err := primaryOf(v, k)
				if err != nil {
					return err
				}
				out = WriteRPCResp{}
				return n.onNode(k, p, n.call(ctx, p, "write", rpc, &out))
			})
			if err == nil && len(out.Results) != len(idxs) {
				err = fmt.Errorf("brief: shard %s returned %d results for %d writes", k, len(out.Results), len(idxs))
			}
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				for _, i := range idxs {
					res[i] = WriteResult{ID: reqs[i].ID, Result: ResultError, Status: 503, Error: err.Error()}
				}
				return
			}
			for j, i := range idxs {
				res[i] = out.Results[j]
				res[i].Shard = s
			}
		}(s, idxs)
	}
	wg.Wait()
	if firstErr != nil && len(groups) == 1 {
		return res, firstErr
	}
	return res, nil
}

// Get returns a document, or nil if it does not exist. It reads the
// primary only, so it sees every acknowledged write (realtime get).
func (n *Node) Get(ctx context.Context, index, id string) (*DocRec, error) {
	meta, err := n.indexMeta(ctx, index)
	if err != nil {
		return nil, err
	}
	k := ShardKey{index, ShardOf(id, meta.Shards)}
	var out GetRPCResp
	if err := n.readCall(ctx, k, readPrimary, "get", &GetRPC{Shard: k, IDs: []string{id}}, &out); err != nil {
		return nil, err
	}
	if len(out.Docs) == 0 {
		return nil, nil
	}
	return &out.Docs[0], nil
}

// getLocal reads a document from this node's own replica (tests, admin).
func (n *Node) getLocal(index, id string) (*DocRec, error) {
	meta := n.curView().catalog[index]
	if meta == nil {
		return nil, ErrNotFound
	}
	lr := n.local(ShardKey{index, ShardOf(id, meta.Shards)})
	if lr == nil {
		return nil, ErrNoReplica{Shard: index}
	}
	return lr.sh.Get(id)
}

// remoteShard adapts one shard to bleve.Index so bleve.MultiSearch can do
// the merge (sort, paging, facets) exactly as it would for local indexes.
// MultiSearch calls only Name and SearchInContext.
type bleveIndex = bleve.Index

type remoteShard struct {
	bleveIndex
	n    *Node
	k    ShardKey
	opts SearchOptions
}

func (r *remoteShard) Name() string { return r.k.String() }

func (r *remoteShard) SearchInContext(ctx context.Context, req *bleve.SearchRequest) (*bleve.SearchResult, error) {
	if len(req.Facets) > 0 {
		// Ask each shard for more terms than needed so the merged top
		// terms are exact unless a term is rare on every shard.
		fs := bleve.FacetsRequest{}
		for name, f := range req.Facets {
			g := *f
			g.Size = f.Size*3/2 + 10
			fs[name] = &g
		}
		cp := *req
		cp.Facets = fs
		req = &cp
	}
	b, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	var out SearchRPCResp
	if err := r.n.readCall(ctx, r.k, readAny, "search", &SearchRPC{Shard: r.k, Request: b, WaitIndexed: r.opts.WaitIndexed, MinSeq: r.opts.MinSeqNo[r.k.Shard]}, &out); err != nil {
		return nil, err
	}
	var sr bleve.SearchResult
	if err := json.Unmarshal(out.Result, &sr); err != nil {
		return nil, err
	}
	if sr.Facets == nil {
		sr.Facets = bsearch.FacetResults{}
	}
	return &sr, nil
}

// Search runs a query on every shard of an index and merges the results,
// then fetches _source for the returned page from the shards' doc stores.
func (n *Node) Search(ctx context.Context, index string, req *bleve.SearchRequest, opts SearchOptions) (*SearchResponse, error) {
	t0 := time.Now()
	meta, err := n.indexMeta(ctx, index)
	if err != nil {
		return nil, err
	}
	if req.Size == 0 && req.From == 0 {
		req.Size = 10
	}
	idxs := make([]bleve.Index, meta.Shards)
	for s := range idxs {
		idxs[s] = &remoteShard{n: n, k: ShardKey{index, s}, opts: opts}
	}
	sr, err := bleve.MultiSearch(ctx, req, nil, idxs...)
	if err != nil {
		return nil, err
	}
	resp := &SearchResponse{Total: sr.Total, MaxScore: sr.MaxScore, Facets: sr.Facets,
		Shards: ShardsInfo{Total: meta.Shards, Successful: meta.Shards}}
	if sr.Status != nil && len(sr.Status.Errors) > 0 {
		resp.Shards.Failed = len(sr.Status.Errors)
		resp.Shards.Successful = meta.Shards - resp.Shards.Failed
		resp.Shards.Errors = map[string]string{}
		for k, e := range sr.Status.Errors {
			resp.Shards.Errors[k] = e.Error()
		}
		if resp.Shards.Successful == 0 {
			unavailable := true
			for _, e := range sr.Status.Errors {
				unavailable = unavailable && retryable(e)
			}
			if unavailable {
				return nil, fmt.Errorf("%w: search failed on every shard: %v", ErrUnavailable, resp.Shards.Errors)
			}
			return nil, fmt.Errorf("brief: search failed on every shard: %v", resp.Shards.Errors)
		}
	}
	byShard := map[int][]int{}
	for i, h := range sr.Hits {
		resp.Hits = append(resp.Hits, SearchHit{ID: h.ID, Score: h.Score, Sort: h.Sort, Fragments: h.Fragments, Fields: h.Fields, Locations: h.Locations})
		s := ShardOf(h.ID, meta.Shards)
		byShard[s] = append(byShard[s], i)
	}
	if !opts.NoSource && len(resp.Hits) > 0 {
		var wg sync.WaitGroup
		for s, hs := range byShard {
			wg.Add(1)
			go func(s int, hs []int) {
				defer wg.Done()
				k := ShardKey{index, s}
				q := &GetRPC{Shard: k}
				for _, i := range hs {
					q.IDs = append(q.IDs, resp.Hits[i].ID)
				}
				var out GetRPCResp
				if err := n.readCall(ctx, k, readPrimary, "get", q, &out); err != nil {
					return
				}
				src := map[string][]byte{}
				for _, d := range out.Docs {
					src[d.ID] = d.Source
				}
				for _, i := range hs {
					resp.Hits[i].Source = src[resp.Hits[i].ID]
				}
			}(s, hs)
		}
		wg.Wait()
	}
	resp.Took = time.Since(t0)
	return resp, nil
}

// CreateIndex records a new index and waits until the controller has
// placed its shards.
func (n *Node) CreateIndex(ctx context.Context, spec IndexSpec) error {
	if spec.Shards == 0 {
		spec.Shards = 1
	}
	if len(spec.ES) == 0 {
		// every index is an ES index: one asked for without a definition
		// gets the default, its fields mapped dynamically as they come
		def := esIndexDef{Mappings: map[string]any{}, Settings: map[string]string{
			"index.number_of_shards": strconv.Itoa(spec.Shards), "index.number_of_replicas": "1"}}
		if spec.AllField {
			def.Settings["index.brief.all_field"] = "true"
		}
		b, err := json.Marshal(def)
		if err != nil {
			return err
		}
		spec.ES = b
	}
	if len(spec.Mapping) == 0 {
		spec.Mapping = DefaultNativeMapping()
	}
	if m, err := withAllField(spec.Mapping, spec.AllField); err != nil {
		return fmt.Errorf("%w: mapping: %v", ErrInvalid, err)
	} else {
		spec.Mapping = m
	}
	if _, err := buildMapping(spec.Mapping); err != nil {
		return fmt.Errorf("%w: mapping: %v", ErrInvalid, err)
	}
	meta := &IndexMeta{Name: spec.Name, UUID: randomHex(16), Shards: spec.Shards, Replicas: n.cfg.Planner.R,
		Mapping: spec.Mapping, State: IndexCreating, Created: time.Now(), ES: spec.ES, Durability: spec.Durability}
	if err := meta.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	b, err := meta.MarshalMsg(nil)
	if err != nil {
		return err
	}
	if _, err := n.cfg.CP.CAS(ctx, TableCatalog, spec.Name, 0, b); err != nil {
		if errors.Is(err, ErrCASConflict) {
			return fmt.Errorf("%w: %q", ErrIndexExists, spec.Name)
		}
		return err
	}
	if _, err := BumpVersion(ctx, n.cfg.CP); err != nil {
		return err
	}
	checkAt := time.Now().Add(shortfallGrace)
	for {
		var cur IndexMeta
		_, err := GetRecord(ctx, n.cfg.CP, TableCatalog, spec.Name, &cur)
		if err == nil && cur.UUID == meta.UUID && cur.State == IndexReady {
			return n.reload(ctx)
		}
		if err == nil && cur.UUID != meta.UUID {
			return fmt.Errorf("brief: index %q was replaced while being created", spec.Name)
		}
		// past the grace, an index that cannot be placed at all is refused
		// now rather than at the caller's deadline; it stays recorded, and
		// is placed once enough nodes join
		if now := time.Now(); now.After(checkAt) {
			checkAt = now.Add(time.Second)
			if why := n.PlacementShortfall(ctx); why != "" {
				return fmt.Errorf("%w: index %q cannot be placed: %s", ErrUnavailable, spec.Name, why)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("brief: index %q not placed yet: %w", spec.Name, ctx.Err())
		case <-time.After(n.cfg.Poll):
		}
	}
}

// DeleteIndex marks an index for deletion and waits until it is gone.
func (n *Node) DeleteIndex(ctx context.Context, name string) error {
	_, err := UpdateRecord(ctx, n.cfg.CP, TableCatalog, name, func(old *IndexMeta) (*IndexMeta, error) {
		if old == nil {
			return nil, ErrNotFound
		}
		if old.State == IndexDeleting {
			return nil, ErrNoChange
		}
		m := *old
		m.State = IndexDeleting
		return &m, nil
	})
	if err != nil && !errors.Is(err, ErrNoChange) {
		return fmt.Errorf("brief: delete index %q: %w", name, err)
	}
	if _, err := BumpVersion(ctx, n.cfg.CP); err != nil {
		return err
	}
	for {
		_, err := n.cfg.CP.Get(ctx, TableCatalog, name)
		if errors.Is(err, ErrNotFound) {
			return n.reload(ctx)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(n.cfg.Poll):
		}
	}
}

// Indexes lists the ready indexes in this node's view.
func (n *Node) Indexes() []string {
	v := n.curView()
	var r []string
	for name, m := range v.catalog {
		if m.State == IndexReady {
			r = append(r, name)
		}
	}
	sort.Strings(r)
	return r
}

// Status reads placement fresh from the control plane.
func (n *Node) Status(ctx context.Context) *ClusterStatus {
	st := &ClusterStatus{}
	v, err := loadView(ctx, n.cfg.CP)
	if err != nil {
		v = n.curView()
	}
	st.Version = v.version
	var lr LeaseRec
	if _, err := GetRecord(ctx, n.cfg.CP, TableCtl, KeyLeader, &lr); err == nil {
		st.Leader = lr.Holder
	}
	for _, id := range sortedKeys(v.nodes) {
		st.Nodes = append(st.Nodes, v.nodes[id])
	}
	live := n.cfg.Membership.Live()
	for id := range live {
		st.Live = append(st.Live, id)
	}
	sort.Strings(st.Live)
	for _, name := range sortedKeys(v.catalog) {
		st.Indexes = append(st.Indexes, v.catalog[name])
	}
	for _, id := range sortedKeys(v.copysets) {
		if cs := v.copysets[id]; cs.State != CopysetRetired {
			st.Copysets = append(st.Copysets, cs)
		}
	}
	return st
}

// ShardStatus collects replica status from every live node.
func (n *Node) ShardStatus(ctx context.Context) []ReplicaStatus {
	live := n.cfg.Membership.Live()
	ids := make([]string, 0, len(live))
	for id := range live {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var mu sync.Mutex
	var out []ReplicaStatus
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func(id NodeID) {
			defer wg.Done()
			var r StatusRPCResp
			if err := n.call(ctx, id, "status", &StatusRPC{}, &r); err != nil {
				return
			}
			mu.Lock()
			out = append(out, r.Replicas...)
			mu.Unlock()
		}(id)
	}
	wg.Wait()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Shard != out[j].Shard {
			return out[i].Shard < out[j].Shard
		}
		return out[i].Node < out[j].Node
	})
	return out
}

// Health summarizes cluster health: green when every shard has its full
// in-sync set, yellow when some shard is under-replicated but every
// primary is live, red when a shard's primary is down.
type Health struct {
	Status        string `json:"status"`
	Nodes         int    `json:"number_of_nodes"`
	Copysets      int    `json:"copysets"`
	Indices       int    `json:"indices"`
	ActiveShards  int    `json:"active_primary_shards"`
	UnderReplicas int    `json:"under_replicated_shards"`
	Leader        string `json:"controller"`
}

func (n *Node) Health(ctx context.Context) *Health {
	st := n.Status(ctx)
	live := map[NodeID]bool{}
	for _, id := range st.Live {
		live[id] = true
	}
	h := &Health{Status: "green", Nodes: len(st.Live), Copysets: len(st.Copysets), Indices: len(st.Indexes), Leader: st.Leader}
	for _, cs := range st.Copysets {
		for _, m := range cs.Members {
			if !live[m] && h.Status == "green" {
				h.Status = "yellow"
			}
		}
		for _, cfg := range cs.Shards {
			if !live[cfg.Primary] {
				h.Status = "red"
				continue
			}
			h.ActiveShards++
			if len(cfg.InSync) < len(cs.Members) {
				h.UnderReplicas++
				if h.Status == "green" {
					h.Status = "yellow"
				}
			}
		}
	}
	return h
}

// logWarnf is where a node warns of a shard waiting on a node that is
// gone (tests watch it).
var logWarnf = log.Printf
