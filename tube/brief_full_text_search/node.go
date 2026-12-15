package brief

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// NodeConfig configures one Brief node.
type NodeConfig struct {
	Info       NodeInfo
	CP         ControlPlane
	Transport  Transport
	Membership Membership
	// Files, if set, lets full copies move document stores as files
	// (RPCFileSync for RPCTransport nodes). On-disk shards only.
	Files   FileCopier
	Timing  Timing
	Planner PlannerConfig
	// DataDir holds shard directories; "" keeps every shard in memory.
	DataDir string
	// StorageRoot is the whole storage directory the node was configured
	// with (brief serve -data), which ingest tools keep out of; it
	// defaults to DataDir. A -local cluster's nodes share one.
	StorageRoot string
	// Poll is how often the node checks the placement version.
	Poll time.Duration
	// CtlEvery is the controller tick; LeaseDur the controller lease.
	CtlEvery time.Duration
	LeaseDur time.Duration
	// ClockDrift bounds clock skew; a lease is taken over only after
	// Until+ClockDrift.
	ClockDrift time.Duration
	// KeepOps is the per-shard op-log retention once all replicas match.
	KeepOps int
	// KeepWriterOps: see ShardConfig (0 = the default).
	KeepWriterOps int
	// StoreFormat is the record format the node's shards write: 0 the
	// newest; 1 records that binaries from before store-once read (each
	// source in its doc and op records), while a rolling upgrade may yet
	// be rolled back. See ShardConfig.StoreFormat.
	StoreFormat int
	// SourceCodec is how the node's shards compress the sources they
	// store: "zstd:NN" or "s2" ("" zstd:07). See ShardConfig.SourceCodec.
	SourceCodec string
	// SourceCacheBytes bounds the decoded sources searches keep for the
	// next (es_source_cache.go; 0: 64 MB). The cache is the process's:
	// the last node started sets it.
	SourceCacheBytes int64
}

func (c *NodeConfig) fill() {
	c.Timing.fill()
	if c.Planner.R <= 0 {
		c.Planner.R = 3
	}
	if c.Planner.DelayedReplacement <= 0 {
		c.Planner.DelayedReplacement = time.Minute
	}
	if c.Poll <= 0 {
		c.Poll = 100 * time.Millisecond
	}
	if c.CtlEvery <= 0 {
		c.CtlEvery = 250 * time.Millisecond
	}
	if c.LeaseDur <= 0 {
		c.LeaseDur = 5 * time.Second
	}
	if c.ClockDrift <= 0 {
		c.ClockDrift = c.LeaseDur / 10
	}
}

// view is a node's cached copy of the control-plane placement records.
type view struct {
	version  int64
	nodes    map[NodeID]NodeInfo
	catalog  map[string]*IndexMeta
	maps     map[string]*ShardMap
	copysets map[string]*CopysetRec
	drain    map[NodeID]bool

	// es is the ES API's aliases and data streams, read with the rest by
	// a node's reload (nil in a view loadView alone made). Their writes
	// bump the version (esUpdate), so the poll loop keeps them current.
	es *esMeta
	// esOnce makes esSt, the ES API's state as of this view, which a
	// search resolves its index names with (esAPI.viewState).
	esOnce sync.Once
	esSt   *esState
}

func emptyView() *view {
	return &view{nodes: map[NodeID]NodeInfo{}, catalog: map[string]*IndexMeta{}, maps: map[string]*ShardMap{}, copysets: map[string]*CopysetRec{}, drain: map[NodeID]bool{}}
}

// shardCfg returns the copyset id and config of a shard, if placed.
func (v *view) shardCfg(k ShardKey) (*CopysetRec, *ShardCfg) {
	sm := v.maps[k.Index]
	if sm == nil || k.Shard < 0 || k.Shard >= len(sm.Copysets) {
		return nil, nil
	}
	cs := v.copysets[sm.Copysets[k.Shard]]
	if cs == nil {
		return nil, nil
	}
	if cfg := cs.Shards[k.String()]; cfgOfIncarnation(cfg, sm.UUID) {
		return cs, cfg
	}
	return cs, nil
}

func loadTable[T any, PT interface {
	*T
	Msg
}](ctx context.Context, cp ControlPlane, table string) (map[string]*T, error) {
	l, err := cp.List(ctx, table)
	if err != nil {
		return nil, err
	}
	r := make(map[string]*T, len(l))
	for _, kv := range l {
		v := new(T)
		if err := unmarshalMsg(kv.Val, PT(v)); err != nil {
			return nil, fmt.Errorf("brief: decode %s/%s: %w", table, kv.Key, err)
		}
		r[kv.Key] = v
	}
	return r, nil
}

// loadView reads all placement records. The version is read first, so a
// view is never newer than the version it claims.
func loadView(ctx context.Context, cp ControlPlane) (*view, error) {
	ver, err := ReadVersion(ctx, cp)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	v := &view{version: ver}
	nodes, err := loadTable[NodeRec](ctx, cp, TableNodes)
	if err != nil {
		return nil, err
	}
	v.nodes = map[NodeID]NodeInfo{}
	for id, n := range nodes {
		v.nodes[id] = n.Info
	}
	if v.catalog, err = loadTable[IndexMeta](ctx, cp, TableCatalog); err != nil {
		return nil, err
	}
	if v.maps, err = loadTable[ShardMap](ctx, cp, TableShardMap); err != nil {
		return nil, err
	}
	if v.copysets, err = loadTable[CopysetRec](ctx, cp, TableCopysets); err != nil {
		return nil, err
	}
	drains, err := loadTable[DrainRec](ctx, cp, TableDrain)
	if err != nil {
		return nil, err
	}
	v.drain = map[NodeID]bool{}
	for id := range drains {
		v.drain[id] = true
	}
	return v, nil
}

type localReplica struct {
	rep  *Replica
	sh   *Shard
	uuid string
	// the index definition SetDurability was last derived from (the
	// reconcile loop runs every Poll; decoding ES each time is waste)
	durES  []byte
	durNat string
	durSet bool
}

// Node is one Brief server: it hosts shard replicas as placement says,
// serves the data-plane RPCs, coordinates client requests, and runs the
// controller when it holds the controller lease.
type Node struct {
	cfg NodeConfig
	env *nodeEnv
	ctl *controller

	mu   sync.Mutex
	view *view
	reps map[ShardKey]*localReplica

	// goneWarned: when warnGone last warned of a shard waiting on a node
	// that is not running, by shard@node.
	goneMu     sync.Mutex
	goneWarned map[string]time.Time

	// recMu serializes reload+reconcile: two concurrent reconciles could
	// each open a replica of the same shard, leaving an orphan that keeps
	// acting (even as primary) outside n.reps.
	recMu sync.Mutex

	// bumpOwed: a placement change this node made is in the control
	// plane and its version bump failed; the poll loop retries it.
	bumpOwed atomic.Bool

	refresh chan struct{}
	done    chan struct{}
	once    sync.Once
	wg      sync.WaitGroup
	rr      uint64 // read-replica rotation

	pits esLocalPits // points in time opened on this node's replicas

	// names: how this node, as a coordinator, names the writes it sends
	// so that one sent twice is applied once (requests.go)
	names *writeNames
}

// StartNode registers the node in the control plane and starts its loops.
func StartNode(ctx context.Context, cfg NodeConfig) (*Node, error) {
	cfg.fill()
	if cfg.SourceCacheBytes > 0 {
		setSourceCacheBytes(cfg.SourceCacheBytes)
	}
	if cfg.CP == nil || cfg.Transport == nil || cfg.Membership == nil || cfg.Info.ID == "" {
		return nil, errors.New("brief: NodeConfig needs Info.ID, CP, Transport and Membership")
	}
	if cfg.DataDir != "" && cfg.Files == nil {
		return nil, errors.New("brief: NodeConfig with a DataDir needs Files: on-disk shards are copied as files")
	}
	n := &Node{cfg: cfg, view: emptyView(), reps: map[ShardKey]*localReplica{},
		refresh: make(chan struct{}, 1), done: make(chan struct{}), names: newWriteNames()}
	n.env = &nodeEnv{n: n}
	n.ctl = newController(n)
	rec := &NodeRec{Info: cfg.Info, Started: time.Now()}
	rec.Host, _ = os.Hostname()
	if cfg.DataDir != "" {
		rec.DataDir = cfg.DataDir
		if abs, err := filepath.Abs(cfg.DataDir); err == nil {
			rec.DataDir = abs
		}
	}
	if _, err := UpdateRecord(ctx, cfg.CP, TableNodes, cfg.Info.ID, func(*NodeRec) (*NodeRec, error) { return rec, nil }); err != nil {
		return nil, err
	}
	if _, err := BumpVersion(ctx, cfg.CP); err != nil {
		return nil, err
	}
	cfg.Transport.Serve(n.handle)
	if err := n.reload(ctx); err != nil {
		log.Printf("brief %s: initial load: %v", cfg.Info.ID, err)
	}
	n.wg.Add(2)
	go n.pollLoop()
	go n.ctl.loop()
	return n, nil
}

func (n *Node) ID() NodeID { return n.cfg.Info.ID }

// StorageRoot returns the absolute path of the node's configured storage
// directory (NodeConfig.StorageRoot), "" when it keeps everything in
// memory.
func (n *Node) StorageRoot() string {
	root := n.cfg.StorageRoot
	if root == "" {
		root = n.cfg.DataDir
	}
	if root == "" {
		return ""
	}
	if abs, err := filepath.Abs(root); err == nil {
		return abs
	}
	return root
}

// RequestRefresh asks the poll loop to reload placement now.
func (n *Node) RequestRefresh() { poke(n.refresh) }

func (n *Node) curView() *view {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.view
}

func (n *Node) closing() bool {
	select {
	case <-n.done:
		return true
	default:
		return false
	}
}

func (n *Node) pollLoop() {
	defer n.wg.Done()
	sess := NewSession() // the poller's
	defer sess.Close()
	t := time.NewTicker(n.cfg.Poll)
	defer t.Stop()
	for {
		force := false
		select {
		case <-n.done:
			return
		case <-t.C:
		case <-n.refresh:
			force = true
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if n.bumpOwed.CompareAndSwap(true, false) {
			// cleared first: a change whose bump fails from now on owes
			// one again, and one before is covered by this bump
			if _, err := BumpVersion(ctx, n.cfg.CP); err != nil {
				n.bumpOwed.Store(true)
			} else {
				force = true
			}
		}
		if !force {
			ver, err := ReadVersion(ctx, n.cfg.CP)
			if err != nil || ver == n.curView().version {
				cancel()
				continue
			}
		}
		if err := n.reloadIn(ctx, sess); err != nil && !n.closing() {
			log.Printf("brief %s: reload: %v", n.ID(), err)
		}
		cancel()
	}
}

// bumpVersion bumps the placement version after a change this node made
// in the control plane, so that the nodes reload for it. The change is
// made whether or not the bump is: a failed bump is owed, and the poll
// loop retries it until it is made.
func (n *Node) bumpVersion(ctx context.Context) {
	if _, err := BumpVersion(ctx, n.cfg.CP); err != nil {
		n.bumpOwed.Store(true)
		if !n.closing() {
			log.Printf("brief %s: bump version (will retry): %v", n.ID(), err)
		}
	}
}

// reload reads placement and reconciles the local replicas with it.
func (n *Node) reload(ctx context.Context) error {
	// Its callers (startup, REST handlers) otherwise use no store: the
	// reconfiguration brings a session for itself. pollLoop keeps one.
	sess := NewSession()
	defer sess.Close()
	return n.reloadIn(ctx, sess)
}

// reloadIn is reload with the calling goroutine's Session.
func (n *Node) reloadIn(ctx context.Context, sess *Session) error {
	n.recMu.Lock()
	defer n.recMu.Unlock()
	v, err := loadView(ctx, n.cfg.CP)
	if err != nil {
		return err
	}
	if v.es, err = loadESMeta(ctx, n.cfg.CP); err != nil {
		return err
	}
	n.mu.Lock()
	if n.closing() {
		n.mu.Unlock()
		return ErrClosed
	}
	if v.version < n.view.version {
		n.mu.Unlock()
		return nil
	}
	n.view = v
	n.mu.Unlock()
	n.reconcile(sess, v)
	return nil
}

type wantReplica struct {
	cfg     *ShardCfg
	members []NodeID
	meta    *IndexMeta
}

// reconcile opens replicas this node should host, applies the current
// shard configs, and closes (and destroys) replicas it should no longer
// host. Callers hold recMu.
func (n *Node) reconcile(sess *Session, v *view) {
	self := n.ID()
	want := map[ShardKey]wantReplica{}
	for _, cs := range v.copysets {
		if cs.State == CopysetRetired {
			continue
		}
		for sk, cfg := range cs.Shards {
			k, err := ParseShardKey(sk)
			if err != nil {
				continue
			}
			meta, sm := v.catalog[k.Index], v.maps[k.Index]
			if meta == nil || sm == nil || sm.UUID != meta.UUID || !cfgOfIncarnation(cfg, meta.UUID) ||
				k.Shard >= len(sm.Copysets) || sm.Copysets[k.Shard] != cs.ID {
				continue // a dead incarnation's or misplaced config: pruned by the planner
			}
			members := EffectiveMembers(cs, cfg)
			if !slices.Contains(members, self) {
				continue
			}
			// a primary must not re-join a draining member that the
			// controller dropped from the in-sync set (§19.4)
			members = slices.DeleteFunc(members, func(m NodeID) bool { return m != self && v.drain[m] })
			want[k] = wantReplica{cfg: cfg, members: members, meta: meta}
		}
	}
	var drop []*localReplica
	n.mu.Lock()
	for k, lr := range n.reps {
		if w, ok := want[k]; !ok || w.meta.UUID != lr.uuid {
			drop = append(drop, lr)
			delete(n.reps, k)
		}
	}
	n.mu.Unlock()
	for _, lr := range drop {
		lr.rep.Close()
		if err := lr.sh.Destroy(); err != nil {
			log.Printf("brief %s: destroy %s: %v", self, lr.sh.Key(), err)
		}
	}
	keys := make([]ShardKey, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
	for _, k := range keys {
		w := want[k]
		n.mu.Lock()
		lr := n.reps[k]
		n.mu.Unlock()
		if lr == nil {
			if n.closing() {
				// Close has emptied the map, not closed these shards
				return
			}
			sh, err := OpenShard(ShardConfig{Key: k, UUID: w.meta.UUID, Dir: n.shardDir(k, w.meta.UUID), Mapping: w.meta.Mapping, KeepOps: n.cfg.KeepOps, KeepWriterOps: n.cfg.KeepWriterOps, StoreFormat: n.cfg.StoreFormat, SourceCodec: n.cfg.SourceCodec, ES: w.meta.ES})
			if err != nil {
				log.Printf("brief %s: open %s: %v", self, k, err)
				continue
			}
			lr = &localReplica{sh: sh, uuid: w.meta.UUID,
				rep: NewReplica(ReplicaConfig{Key: k, Self: self, Shard: sh, Transport: n.cfg.Transport, Env: n.env, Timing: n.cfg.Timing, Files: n.cfg.Files})}
			n.mu.Lock()
			if n.closing() {
				n.mu.Unlock()
				lr.rep.Close()
				sh.Close()
				return
			}
			n.reps[k] = lr
			n.mu.Unlock()
		}
		if !lr.durSet || lr.durNat != w.meta.Durability || !bytes.Equal(lr.durES, w.meta.ES) {
			async, every := w.meta.SyncPolicy()
			lr.sh.SetDurability(sess, async, every)
			if !bytes.Equal(lr.durES, w.meta.ES) {
				lr.sh.SetESDef(w.meta.ES)
			}
			lr.durSet, lr.durNat, lr.durES = true, w.meta.Durability, w.meta.ES
		}
		lr.rep.SetConfig(sess, w.cfg, w.members)
	}
}

func (n *Node) shardDir(k ShardKey, uuid string) string {
	if n.cfg.DataDir == "" {
		return ""
	}
	u := uuid
	if len(u) > 12 {
		u = u[:12]
	}
	name := k.Index
	if len(name) > 96 {
		name = name[:96]
	}
	return filepath.Join(n.cfg.DataDir, name+"-"+u, strconv.Itoa(k.Shard))
}

func (n *Node) local(k ShardKey) *localReplica {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.reps[k]
}

// Close stops the node. Shards stay on disk.
func (n *Node) Close() {
	n.once.Do(func() {
		n.mu.Lock()
		close(n.done)
		n.mu.Unlock()
		// a reconcile in progress (the poll loop's, or a request's
		// reload) finishes with the shards it knows of still in the map;
		// later ones see the node closing and open nothing
		n.recMu.Lock()
		n.mu.Lock()
		reps := n.reps
		n.reps = map[ShardKey]*localReplica{}
		n.mu.Unlock()
		n.recMu.Unlock()
		n.wg.Wait()
		n.cfg.Transport.Close()
		n.pits.mu.Lock()
		for id, p := range n.pits.m {
			p.release()
			delete(n.pits.m, id)
		}
		n.pits.mu.Unlock()
		for _, lr := range reps {
			lr.rep.Close()
			lr.sh.Close()
		}
	})
}

// handle serves the data-plane RPCs.
func (n *Node) handle(ctx context.Context, from NodeID, method string, req []byte) ([]byte, error) {
	// A request is served on a goroutine of its own (each transport starts
	// one), which this Session is for.
	sess := NewSession()
	defer sess.Close()
	switch method {
	case "replicate":
		var q ReplicateReq
		if err := decode(req, &q); err != nil {
			return nil, err
		}
		lr := n.local(q.Shard)
		if lr == nil {
			return nil, ErrNoReplica{Shard: q.Shard.String()}
		}
		resp, err := lr.rep.HandleReplicate(sess, ctx, &q)
		if err != nil {
			return nil, err
		}
		return encode(resp)
	case "write":
		var q WriteRPC
		if err := decode(req, &q); err != nil {
			return nil, err
		}
		lr := n.local(q.Shard)
		if lr == nil {
			return nil, ErrNoReplica{Shard: q.Shard.String()}
		}
		resp, err := lr.rep.WriteNamed(ctx, &q)
		if err != nil {
			return nil, err
		}
		return encode(resp)
	case "blockwait":
		var q BlockWaitRPC
		if err := decode(req, &q); err != nil {
			return nil, err
		}
		lr := n.local(q.Shard)
		if lr == nil {
			return nil, ErrNoReplica{Shard: q.Shard.String()}
		}
		t, err := lr.rep.WaitBlocked(ctx, q.Term, q.Unblock)
		if err != nil {
			return nil, err
		}
		return encode(&BlockWaitResp{Term: t})
	case "esscan":
		var q ESScanRPC
		if err := decode(req, &q); err != nil {
			return nil, err
		}
		lr := n.local(q.Shard)
		if lr == nil {
			return nil, ErrNoReplica{Shard: q.Shard.String()}
		}
		if !lr.rep.ServesReads() {
			return nil, ErrNeedSync
		}
		resp, err := esScanShard(sess, ctx, n, lr, &q)
		if err != nil {
			return nil, err
		}
		return encode(resp)
	case "espit":
		var q ESPitRPC
		if err := decode(req, &q); err != nil {
			return nil, err
		}
		lr := n.local(q.Shard)
		if lr == nil {
			return nil, ErrNoReplica{Shard: q.Shard.String()}
		}
		resp, err := esPitShard(ctx, n, lr, &q)
		if err != nil {
			return nil, err
		}
		return encode(resp)
	case "get":
		var q GetRPC
		if err := decode(req, &q); err != nil {
			return nil, err
		}
		lr := n.local(q.Shard)
		if lr == nil {
			return nil, ErrNoReplica{Shard: q.Shard.String()}
		}
		// realtime get: the primary only (coordinators send "get" with
		// readPrimary), and only while it holds its lease
		if err := lr.rep.ServesPrimaryReads(); err != nil {
			return nil, err
		}
		// and of committed writes only: a write applied here but not yet
		// on the backups could still be lost by a failover
		var out GetRPCResp
		var gerr error
		read := func(sess *Session) { // on the writer goroutine
			for _, id := range q.IDs {
				d, err := lr.sh.Get(sess, id)
				if err != nil {
					gerr = err
					return
				}
				if d != nil {
					out.Docs = append(out.Docs, *d)
				}
			}
		}
		if err := lr.rep.ReadCommitted(ctx, read); err != nil {
			return nil, err
		}
		if gerr != nil {
			return nil, gerr
		}
		return encode(&out)
	case "token":
		var q TokenRPC
		if err := decode(req, &q); err != nil {
			return nil, err
		}
		resp, err := n.localToken(q.Shard)
		if err != nil {
			return nil, err
		}
		return encode(resp)
	case "status":
		var q StatusRPC
		if len(req) > 0 {
			if err := decode(req, &q); err != nil {
				return nil, err
			}
		}
		return encode(&StatusRPCResp{Node: n.ID(), Replicas: n.localStatus(q.Index)})
	}
	if h := nodeRPCHooks[method]; h != nil {
		return h(ctx, sess, n, from, req)
	}
	return nil, fmt.Errorf("brief: unknown method %q", method)
}

// nodeRPCHooks serve more data-plane RPC methods; files add to it from
// init, so that a new sub-system needs no edits to handle.
var nodeRPCHooks = map[string]func(ctx context.Context, sess *Session, n *Node, from NodeID, req []byte) ([]byte, error){}

// IsController reports whether this node holds the controller lease now.
func (n *Node) IsController() bool { return n.ctl.IsLeader() }

// LocalStatus reports this node's replicas, sorted by shard.
func (n *Node) LocalStatus() []ReplicaStatus { return n.localStatus("") }

// localStatus is LocalStatus, of one index's replicas if index is set.
func (n *Node) localStatus(index string) []ReplicaStatus {
	n.mu.Lock()
	reps := make([]*localReplica, 0, len(n.reps))
	for k, lr := range n.reps {
		if index == "" || k.Index == index {
			reps = append(reps, lr)
		}
	}
	n.mu.Unlock()
	out := make([]ReplicaStatus, 0, len(reps))
	for _, lr := range reps {
		st := lr.rep.Status()
		st.UUID = lr.uuid
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Shard < out[j].Shard })
	return out
}

// call sends an RPC to a node, short-circuiting calls to itself.
func (n *Node) call(ctx context.Context, to NodeID, method string, req Msg, resp Msg) error {
	if to == n.ID() {
		// a write to a local primary: the requests as they are, not
		// encoded and decoded again (Replica.Write only reads them, and
		// nothing reuses the buffers they point into)
		if q, ok := req.(*WriteRPC); ok && method == "write" {
			if out, ok := resp.(*WriteRPCResp); ok {
				lr := n.local(q.Shard)
				if lr == nil {
					return ErrNoReplica{Shard: q.Shard.String()}
				}
				resp, err := lr.rep.WriteNamed(ctx, q)
				if err != nil {
					return err
				}
				*out = *resp
				return nil
			}
		}
		selfCallEncodes.Add(1)
		b, err := encode(req)
		if err != nil {
			return err
		}
		out, err := n.handle(ctx, to, method, b)
		if err != nil {
			return err
		}
		return decode(out, resp)
	}
	info, ok := n.curView().nodes[to]
	if !ok {
		info = NodeInfo{ID: to}
	}
	return n.cfg.Transport.Call(ctx, info, method, req, resp)
}

// selfCallEncodes counts calls a node made to itself through encoding.
var selfCallEncodes atomic.Int64

// nodeEnv implements ReplEnv for the node's replicas.
type nodeEnv struct{ n *Node }

func (e *nodeEnv) Node(id NodeID) (NodeInfo, bool) {
	info, ok := e.n.curView().nodes[id]
	return info, ok
}

func (e *nodeEnv) LeaseValid() bool { return e.n.cfg.Membership.LeaseValid() }

func (e *nodeEnv) RequestRefresh() { e.n.RequestRefresh() }

func (e *nodeEnv) UpdateShardCfg(ctx context.Context, key ShardKey, mutate func(cur *ShardCfg) (*ShardCfg, error)) (*ShardCfg, error) {
	cs, _ := e.n.curView().shardCfg(key)
	if cs == nil {
		return nil, ErrNotFound
	}
	sk := key.String()
	var out *ShardCfg
	_, err := UpdateRecord(ctx, e.n.cfg.CP, TableCopysets, cs.ID, func(old *CopysetRec) (*CopysetRec, error) {
		if old == nil || old.Shards[sk] == nil {
			return nil, ErrNotFound
		}
		if old.Shards[sk].Frozen() {
			return nil, ErrShardFrozen
		}
		nc, err := mutate(old.Shards[sk].clone())
		if err != nil {
			return nil, err
		}
		c := old.Clone()
		c.Shards[sk] = nc
		out = nc
		return c, nil
	})
	if err != nil {
		return nil, err
	}
	e.n.bumpVersion(ctx)
	e.n.RequestRefresh()
	return out, nil
}

// Drain asks the controller to replace live node id with a spare (on), or
// cancels that (DETAILED_DESIGN §19.4).
func (n *Node) Drain(ctx context.Context, id NodeID, on bool) error {
	if on {
		b, err := (&DrainRec{Node: id, Since: time.Now()}).MarshalMsg(nil)
		if err != nil {
			return err
		}
		ver := int64(0)
		if cur, err := n.cfg.CP.Get(ctx, TableDrain, id); err == nil {
			ver = cur.Version
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		if _, err := n.cfg.CP.CAS(ctx, TableDrain, id, ver, b); err != nil {
			return err
		}
	} else {
		cur, err := n.cfg.CP.Get(ctx, TableDrain, id)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := n.cfg.CP.Delete(ctx, TableDrain, id, cur.Version); err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
	}
	n.bumpVersion(ctx)
	n.RequestRefresh()
	return nil
}

// lifeCtx is a context for this node's background work (plugin runners,
// async searches): it ends after d, or as soon as the node closes, so no
// such work outlives its node and waits out its timeout on a cluster that
// is gone.
func (n *Node) lifeCtx(d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	go func() {
		select {
		case <-n.done:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}
