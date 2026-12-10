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
	return n.retryIf(ctx, wait, retryable, f)
}

// retryIf is retryFor with its own test of which errors to try again on.
func (n *Node) retryIf(ctx context.Context, wait time.Duration, again func(error) bool, f func(v *view) error) error {
	backoff := n.cfg.Timing.Retry
	start := time.Now()
	warned := false
	for {
		err := f(n.curView())
		if err == nil || !again(err) {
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

// pinnedCall sends a read to the one node that can answer it: the node
// that holds a point in time or a scroll's cursor. A node that does not
// serve reads at the moment (a primary without read authority between
// two heartbeats, as on a machine starved of CPU) refuses before it
// touches the cursor, and is asked again for ReadWait, as readCall asks
// the copies of a shard again: its cursor is as it was. A node that has
// lost what it held says so with another error, which is not tried
// again.
func (n *Node) pinnedCall(ctx context.Context, to NodeID, method string, req, resp Msg) error {
	lapse := func(err error) bool { return errors.Is(err, ErrNeedSync) }
	return n.retryIf(ctx, n.cfg.Timing.ReadWait, lapse, func(*view) error {
		return n.call(ctx, to, method, req, resp)
	})
}

// bulk replicates writes to an index's shards: each group of requests to
// its shard's primary, which applies them and replicates them to its
// backups. Results are in request order; per-item failures are in the
// results, the error is for whole-request failures.
//
// bulk is only one step of a write, not an API to call on its own: it
// does not map the documents' new fields into the index's ES mappings,
// which the write path does first (esAPI.writeBatch, behind the ES API
// and Node.WriteDocs). A document written by bulk alone is stored, but
// its unmapped fields are not in the index's mapping.
func (n *Node) bulk(ctx context.Context, index string, reqs []WriteReq) ([]WriteResult, error) {
	return n.bulkNamed(ctx, index, reqs, nil)
}

// bulkNamed is bulk; with kn the writes are some of a client's request
// that carries a key, and go out under the names its record gives them
// (each WriteReq's Serial is set), not under this coordinator's
// (idempotency.go).
func (n *Node) bulkNamed(ctx context.Context, index string, reqs []WriteReq, kn *keyedNames) ([]WriteResult, error) {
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
			mine := make([]WriteReq, len(idxs))
			for j, i := range idxs {
				mine[j] = reqs[i]
			}
			var results []WriteResult
			var err error
			if kn != nil {
				results, err = n.writeShardKeyed(ctx, k, mine, kn)
			} else {
				results, err = n.writeShard(ctx, k, mine)
			}
			out := WriteRPCResp{Results: results}
			if err == nil && len(out.Results) != len(idxs) {
				err = fmt.Errorf("brief: shard %s returned %d results for %d writes", k, len(out.Results), len(idxs))
			}
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				status := 503
				if errors.Is(err, ErrKeyExpired) {
					status = 410 // sending it again will not help
				}
				for _, i := range idxs {
					res[i] = WriteResult{ID: reqs[i].ID, Result: ResultError, Status: status, Error: err.Error()}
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

// writeShard sends writes to their shard's primary until it answers,
// under names that let a primary tell a write it has applied before
// (requests.go): every try carries the same client id, serials and
// token, so a try whose answer was lost, or whose primary applied it
// and could not commit it, is sent again and applied once.
//
// A primary that cannot tell whether it applied the writes refuses them
// all (ErrStaleRequest) and gives a fresh token. If no earlier try can
// have been applied, the writes get new serials and that token, and are
// sent again; otherwise nobody here can know, and the answer is
// ErrOutcomeUnknown.
func (n *Node) writeShard(ctx context.Context, k ShardKey, reqs []WriteReq) ([]WriteResult, error) {
	w := n.names
	// maybe: a try of these writes, under any name they have had, may
	// have been applied
	maybe := false
	for issue := 0; ; issue++ {
		uuid := ""
		if _, cfg := n.curView().shardCfg(k); cfg != nil {
			uuid = cfg.UUID
		}
		// a token a replica gave lately: a primary then has not forgotten
		// above it, and no try is refused for it after one that may have
		// been applied. Nothing is sent yet, so a failure here is a write
		// that was not applied.
		if err := n.freshToken(ctx, k, uuid); err != nil {
			return nil, err
		}
		first, tokenUUID, since := w.begin(k, uuid, len(reqs))
		// a request, once sent, is not changed: a primary on this node is
		// given it as it is, and may still hold it after its try is over
		named := make([]WriteReq, len(reqs))
		for i := range reqs {
			named[i] = reqs[i]
			named[i].Serial = first + uint64(i)
		}
		var out WriteRPCResp
		err := n.retryIf(ctx, n.cfg.Timing.WriteWait, retryableWrite, func(v *view) error {
			p, err := primaryOf(v, k)
			if err != nil {
				return err
			}
			rpc := &WriteRPC{Shard: k, Reqs: named, Client: w.id, Floor: w.floor(k), Since: since, UUID: tokenUUID}
			out = WriteRPCResp{}
			err = n.onNode(k, p, n.call(ctx, p, "write", rpc, &out))
			if err != nil && !notApplied(err) {
				maybe = true
			}
			return err
		})
		w.end(k, first)
		var stale ErrStaleRequest
		switch {
		case err == nil:
			w.learn(k, out.UUID, out.Point)
			return out.Results, nil
		case !errors.As(err, &stale):
			return nil, err
		}
		w.learn(k, stale.UUID, stale.Point)
		if maybe {
			return nil, fmt.Errorf("%w: an earlier try may have been applied, and the primary cannot tell (%v)", ErrOutcomeUnknown, err)
		}
		if issue >= 3 {
			return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
	}
}

// keyedNames names the writes of one client request that carries an
// Idempotency-Key: the client id its record gave the request, and the
// request's token for each shard it writes to. Every arrival of the
// request, at any node, sends its writes under these (idempotency.go).
type keyedNames struct {
	client string
	tokens map[ShardKey]keyedToken
}

// keyedToken is a request's token for one shard: a seq of the shard
// incarnation UUID that was committed before any write of the request
// was sent there.
type keyedToken struct {
	UUID  string `json:"uuid"`
	Since uint64 `json:"since"`
}

// keyedBase is the base of a keyed request: its writes are numbered by
// their place in the client's request, from 1. Its client id is the
// request's alone, so the floor never rises above it: the names stay
// until the replicas forget the client (trimWriters).
const keyedBase = 1

// ErrKeyExpired: a write of a request that carries a key was refused by
// its shard's primary, which no longer keeps what it would need to tell
// whether the write was applied (ErrStaleRequest): the request's first
// arrival is too long ago. The write was not applied now. A keyed
// request cannot be named anew, as a coordinator's own is: another
// arrival of it may be sending the old names.
var ErrKeyExpired = errors.New("brief: the idempotency key has expired")

// writeShardKeyed is writeShard for writes of a request that carries a
// key: under the request's own names and token, the same at every
// arrival, and never under new ones.
func (n *Node) writeShardKeyed(ctx context.Context, k ShardKey, reqs []WriteReq, kn *keyedNames) ([]WriteResult, error) {
	tok, ok := kn.tokens[k]
	if !ok {
		return nil, fmt.Errorf("brief: the request's record has no token for shard %s", k)
	}
	var out WriteRPCResp
	err := n.retryIf(ctx, n.cfg.Timing.WriteWait, retryableWrite, func(v *view) error {
		p, err := primaryOf(v, k)
		if err != nil {
			return err
		}
		rpc := &WriteRPC{Shard: k, Reqs: reqs, Client: kn.client, Base: keyedBase, Floor: keyedBase, Since: tok.Since, UUID: tok.UUID}
		out = WriteRPCResp{}
		return n.onNode(k, p, n.call(ctx, p, "write", rpc, &out))
	})
	var stale ErrStaleRequest
	switch {
	case err == nil:
		n.names.learn(k, out.UUID, out.Point)
		return out.Results, nil
	case errors.As(err, &stale):
		n.names.learn(k, stale.UUID, stale.Point)
		return nil, fmt.Errorf("%w: shard %s can no longer tell whether this request's writes were applied (%v)", ErrKeyExpired, k, err)
	}
	return nil, err
}

// keyToken is a token of shard k for a keyed request that has none for
// it yet: a committed seq of the shard's incarnation, of now.
func (n *Node) keyToken(ctx context.Context, k ShardKey) (keyedToken, error) {
	uuid := ""
	if _, cfg := n.curView().shardCfg(k); cfg != nil {
		uuid = cfg.UUID
	}
	if err := n.freshToken(ctx, k, uuid); err != nil {
		return keyedToken{}, err
	}
	tokenUUID, since := n.names.token(k, uuid)
	return keyedToken{UUID: tokenUUID, Since: since}, nil
}

// freshToken has this node, as a coordinator, hold a token of shard k
// that a replica gave within Timing.TokenFresh: it asks the shard's
// primary for one if it does not (a node that has just started, a shard
// it has not written to for a while). placed is the incarnation the
// placement names.
func (n *Node) freshToken(ctx context.Context, k ShardKey, placed string) error {
	if !n.names.old(k, placed, n.cfg.Timing.TokenFresh) {
		return nil
	}
	var out *TokenRPCResp
	err := n.retryFor(ctx, n.cfg.Timing.WriteWait, func(v *view) error {
		p, err := primaryOf(v, k)
		if err != nil {
			return err
		}
		if p == n.ID() {
			out, err = n.localToken(k)
			return err
		}
		out = &TokenRPCResp{}
		return n.onNode(k, p, n.call(ctx, p, "token", &TokenRPC{Shard: k}, out))
	})
	if err != nil {
		return err
	}
	n.names.learn(k, out.UUID, out.Point)
	return nil
}

// localToken is a token of shard k from this node's replica: its GCP,
// which is committed whatever this replica is or was.
func (n *Node) localToken(k ShardKey) (*TokenRPCResp, error) {
	lr := n.local(k)
	if lr == nil {
		return nil, ErrNoReplica{Shard: k.String()}
	}
	m := lr.sh.Meta()
	return &TokenRPCResp{Point: m.GCP, UUID: m.UUID}, nil
}

// retryableWrite: a named write is also sent again when its primary
// applied it and could not commit it: the next primary has it and
// answers for it, or does not and applies it.
func retryableWrite(err error) bool {
	return retryable(err) || errors.Is(err, ErrOutcomeUnknown)
}

// notApplied reports whether err, from a primary, says that it applied
// none of the writes sent to it. Any other error may hide that it did.
func notApplied(err error) bool {
	var np ErrNotPrimary
	var nr ErrNoReplica
	var st ErrStaleTerm
	var sr ErrStaleRequest
	return errors.As(err, &np) || errors.As(err, &nr) || errors.As(err, &st) || errors.As(err, &sr) || errors.Is(err, ErrNeedSync)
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
		spec.Mapping = defaultBleveMapping()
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
			if err := n.reload(ctx); err != nil {
				return err
			}
			n.waitOpened(ctx, spec.Name, meta.UUID)
			return nil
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

// waitOpened waits until the members of a new index's shards have opened
// them. A shard begins with every member in sync, and a member opens it
// when it next reads the placement: a write that comes before that waits
// for the member, and after ReplicaTimeout the primary drops it (a new
// term, and a full copy to get it back). So the index is not given to
// its creator until its members can take a write.
//
// The wait ends after ReplicaTimeout at the latest, and does not count a
// member that is not live: an index is created all the same, and the
// primary deals with a member that lags as it always does.
func (n *Node) waitOpened(ctx context.Context, name, uuid string) {
	ctx, cancel := context.WithTimeout(ctx, n.cfg.Timing.ReplicaTimeout)
	defer cancel()
	for {
		v := n.curView()
		sm := v.maps[name]
		if sm == nil || sm.UUID != uuid {
			return // deleted or replaced meanwhile
		}
		live := n.cfg.Membership.Live()
		want := map[NodeID][]string{}
		for i := range sm.Copysets {
			k := ShardKey{Index: name, Shard: i}
			if _, cfg := v.shardCfg(k); cfg != nil {
				for _, m := range cfg.InSync {
					if live[m] {
						want[m] = append(want[m], k.String())
					}
				}
			}
		}
		var missing atomic.Bool
		var wg sync.WaitGroup
		for id, shards := range want {
			wg.Add(1)
			go func(id NodeID, shards []string) {
				defer wg.Done()
				var r StatusRPCResp
				if err := n.call(ctx, id, "status", &StatusRPC{Index: name}, &r); err != nil {
					missing.Store(true)
					return
				}
				open := map[string]bool{}
				for _, st := range r.Replicas {
					if st.UUID == uuid {
						open[st.Shard] = true
					}
				}
				for _, s := range shards {
					if !open[s] {
						missing.Store(true)
					}
				}
			}(id, shards)
		}
		wg.Wait()
		if !missing.Load() {
			return
		}
		select {
		case <-ctx.Done():
			return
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
