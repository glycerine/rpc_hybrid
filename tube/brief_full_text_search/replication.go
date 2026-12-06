package brief

import (
	"context"
	"errors"
	"slices"
	"sort"
	"sync"
	"time"
)

// ErrNeedSync: the backup has not resynchronized to the sender's term yet;
// the sender must start with a Hello.
var ErrNeedSync = errors.New("brief: replica needs resync for this term")

// Replication frame kinds (ReplicateReq.Kind).
const (
	KindAppend = iota + 1
	KindHello
	KindResync
	KindCopyBegin
	KindCopyDocs
	KindCopyEnd
)

// ReplicateReq is a primary-to-replica frame (method "replicate").
type ReplicateReq struct {
	Shard   ShardKey `json:"shard"`
	Term    int64    `json:"term"`
	Primary NodeID   `json:"primary"`
	GCP     uint64   `json:"gcp"`
	Kind    int      `json:"kind"`
	From    uint64   `json:"from,omitempty"`
	Ops     []OpRec  `json:"ops,omitempty"`
	Docs    []DocRec `json:"docs,omitempty"`
	CopyLCP uint64   `json:"copy_lcp,omitempty"`
}

// ReplicateResp is the replica's answer.
type ReplicateResp struct {
	LCP      uint64 `json:"lcp"`
	NeedFrom uint64 `json:"need_from,omitempty"`
}

// Timing tunes replication.
type Timing struct {
	ReplicaTimeout time.Duration // a backup silent this long is dropped from in-sync
	Heartbeat      time.Duration // idle frame interval (carries GCP)
	Retry          time.Duration // backoff after a failed call
	MaxBatchOps    int           // ops per group-commit batch
	MaxFrameOps    int           // ops per replication frame
	MaxFrameBytes  int
	MaxRetainOps   uint64 // op-log retention for lagging peers before they need a full copy
	CopyPageBytes  int
}

// DefaultTiming is the production default.
func DefaultTiming() Timing {
	return Timing{ReplicaTimeout: 5 * time.Second, Heartbeat: 250 * time.Millisecond, Retry: 50 * time.Millisecond,
		MaxBatchOps: 2000, MaxFrameOps: 2000, MaxFrameBytes: 8 << 20, MaxRetainOps: 1 << 20, CopyPageBytes: 2 << 20}
}

func (t *Timing) fill() {
	d := DefaultTiming()
	if t.ReplicaTimeout <= 0 {
		t.ReplicaTimeout = d.ReplicaTimeout
	}
	if t.Heartbeat <= 0 {
		t.Heartbeat = d.Heartbeat
	}
	if t.Retry <= 0 {
		t.Retry = d.Retry
	}
	if t.MaxBatchOps <= 0 {
		t.MaxBatchOps = d.MaxBatchOps
	}
	if t.MaxFrameOps <= 0 {
		t.MaxFrameOps = d.MaxFrameOps
	}
	if t.MaxFrameBytes <= 0 {
		t.MaxFrameBytes = d.MaxFrameBytes
	}
	if t.MaxRetainOps == 0 {
		t.MaxRetainOps = d.MaxRetainOps
	}
	if t.CopyPageBytes <= 0 {
		t.CopyPageBytes = d.CopyPageBytes
	}
}

// ReplEnv is what a replica needs from its node.
type ReplEnv interface {
	Node(id NodeID) (NodeInfo, bool)
	// LeaseValid reports whether this node's membership lease is valid now
	// (discounted by the clock drift bound). A primary acts only while it is.
	LeaseValid() bool
	// UpdateShardCfg CASes this shard's config in its copyset record.
	UpdateShardCfg(ctx context.Context, key ShardKey, mutate func(cur *ShardCfg) (*ShardCfg, error)) (*ShardCfg, error)
	// RequestRefresh asks the node to re-read placement soon.
	RequestRefresh()
}

// ReplicaConfig configures a Replica.
type ReplicaConfig struct {
	Key       ShardKey
	Self      NodeID
	Shard     *Shard
	Transport Transport
	Env       ReplEnv
	Timing    Timing
}

type writeJob struct {
	reqs []WriteReq
	res  []WriteResult
	err  error
	done chan struct{}
}

type pump struct {
	peer       NodeID
	match      uint64
	syncedTerm int64
	retain     uint64 // retention floor while copying
	copying    bool
	wake       chan struct{}
	lastErr    error
	lastOK     time.Time
}

type joinReq struct{ peer NodeID }

// Replica runs the replication protocol for one shard on one node: the
// primary side (writer loop, one pump per peer) when this node is the
// shard's primary, and the backup side (HandleReplicate) always.
type Replica struct {
	rc ReplicaConfig
	t  Timing

	mu       sync.Mutex
	cfg      *ShardCfg
	members  []NodeID
	primary  bool
	term     int64
	pumps    map[NodeID]*pump
	queue    chan *writeJob
	joins    chan joinReq
	stop     chan struct{} // closes when the primary role ends
	progress chan struct{}

	hmu     sync.Mutex // serializes HandleReplicate
	copyTo  int64      // term of an in-progress incoming full copy
	copyLCP uint64

	closed chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
}

// NewReplica creates the replica; it acts once SetConfig is called.
func NewReplica(rc ReplicaConfig) *Replica {
	rc.Timing.fill()
	return &Replica{rc: rc, t: rc.Timing, pumps: map[NodeID]*pump{}, progress: make(chan struct{}), closed: make(chan struct{})}
}

func (r *Replica) Shard() *Shard { return r.rc.Shard }

func (r *Replica) broadcastLocked() {
	close(r.progress)
	r.progress = make(chan struct{})
}

// SetConfig installs the shard's current configuration (from the copyset
// record). Older terms are ignored.
func (r *Replica) SetConfig(cfg *ShardCfg, members []NodeID) {
	if cfg == nil {
		return
	}
	r.rc.Shard.ObserveTerm(cfg.Term)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.isClosed() {
		return
	}
	if r.cfg != nil && cfg.Term < r.cfg.Term {
		return
	}
	r.cfg = cfg.clone()
	r.members = slices.Clone(members)
	am := cfg.Primary == r.rc.Self
	switch {
	case am && !r.primary:
		r.startPrimaryLocked()
	case !am && r.primary:
		r.stopPrimaryLocked()
	}
	if am {
		r.term = cfg.Term
		r.syncPumpsLocked()
		for _, p := range r.pumps {
			poke(p.wake)
		}
	}
	r.broadcastLocked()
}

func poke(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (r *Replica) isClosed() bool {
	select {
	case <-r.closed:
		return true
	default:
		return false
	}
}

func (r *Replica) startPrimaryLocked() {
	r.primary = true
	r.stop = make(chan struct{})
	r.queue = make(chan *writeJob, 1024)
	r.joins = make(chan joinReq, 16)
	r.pumps = map[NodeID]*pump{}
	r.wg.Add(1)
	go r.writerLoop(r.stop, r.queue, r.joins)
}

func (r *Replica) stopPrimaryLocked() {
	r.primary = false
	close(r.stop)
	r.pumps = map[NodeID]*pump{}
}

func (r *Replica) syncPumpsLocked() {
	want := map[NodeID]bool{}
	for _, m := range r.members {
		if m != r.rc.Self {
			want[m] = true
		}
	}
	for _, m := range r.cfg.InSync {
		if m != r.rc.Self {
			want[m] = true
		}
	}
	for id := range r.pumps {
		if !want[id] {
			delete(r.pumps, id) // its goroutine notices and exits
		}
	}
	for id := range want {
		if r.pumps[id] == nil {
			p := &pump{peer: id, wake: make(chan struct{}, 1)}
			r.pumps[id] = p
			r.wg.Add(1)
			go r.pumpLoop(p, r.stop)
		}
	}
}

// Write submits client writes; it returns when they are committed (on every
// in-sync replica) or failed.
func (r *Replica) Write(ctx context.Context, reqs []WriteReq) ([]WriteResult, error) {
	r.mu.Lock()
	if !r.primary {
		hint := ""
		if r.cfg != nil {
			hint = r.cfg.Primary
		}
		r.mu.Unlock()
		return nil, ErrNotPrimary{Primary: hint}
	}
	q, stop := r.queue, r.stop
	r.mu.Unlock()
	job := &writeJob{reqs: reqs, done: make(chan struct{})}
	select {
	case q <- job:
	case <-stop:
		return nil, ErrNotPrimary{}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-job.done:
		return job.res, job.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *Replica) writerLoop(stop chan struct{}, q chan *writeJob, joins chan joinReq) {
	defer r.wg.Done()
	defer func() {
		for {
			select {
			case j := <-q:
				j.err = ErrNotPrimary{}
				close(j.done)
			default:
				return
			}
		}
	}()
	tick := time.NewTicker(r.t.Heartbeat)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-r.closed:
			return
		case j := <-joins:
			r.tryJoin(stop, j.peer)
		case <-tick.C:
			r.truncate()
		case j := <-q:
			jobs := []*writeJob{j}
			n := len(j.reqs)
		collect:
			for n < r.t.MaxBatchOps {
				select {
				case j2 := <-q:
					jobs = append(jobs, j2)
					n += len(j2.reqs)
				default:
					break collect
				}
			}
			r.processBatch(stop, jobs)
		}
	}
}

func finish(jobs []*writeJob, err error) {
	for _, j := range jobs {
		j.err = err
		close(j.done)
	}
}

func (r *Replica) currentTerm() (int64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.term, r.primary
}

func (r *Replica) processBatch(stop chan struct{}, jobs []*writeJob) {
	if !r.rc.Env.LeaseValid() {
		finish(jobs, ErrNotPrimary{})
		return
	}
	term, ok := r.currentTerm()
	if !ok {
		finish(jobs, ErrNotPrimary{})
		return
	}
	var reqs []WriteReq
	for _, j := range jobs {
		reqs = append(reqs, j.reqs...)
	}
	ops, res, err := r.rc.Shard.ApplyPrimary(term, reqs)
	if err != nil {
		var st ErrStaleTerm
		if errors.As(err, &st) {
			r.rc.Env.RequestRefresh()
			err = ErrNotPrimary{}
		}
		finish(jobs, err)
		return
	}
	if len(ops) > 0 {
		end := ops[len(ops)-1].Seq
		r.wakePumps()
		if err := r.waitInSync(stop, end); err != nil {
			finish(jobs, err)
			return
		}
	}
	r.advanceGCP()
	i := 0
	for _, j := range jobs {
		j.res = res[i : i+len(j.reqs)]
		i += len(j.reqs)
		close(j.done)
	}
}

func (r *Replica) wakePumps() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.pumps {
		poke(p.wake)
	}
}

// waitInSync blocks until every in-sync backup has acked through end in the
// current term. A backup that stays silent for ReplicaTimeout is removed
// from the in-sync set by CAS; only after that CAS succeeds does the wait
// stop requiring it (PacificA rule; TLA+ PrimaryShrink).
func (r *Replica) waitInSync(stop chan struct{}, end uint64) error {
	start := time.Now()
	for {
		r.mu.Lock()
		if !r.primary || r.cfg.Primary != r.rc.Self {
			r.mu.Unlock()
			return ErrNotPrimary{}
		}
		var lagging []NodeID
		for _, b := range r.cfg.InSync {
			if b == r.rc.Self {
				continue
			}
			p := r.pumps[b]
			if p == nil || p.syncedTerm != r.term || p.match < end {
				lagging = append(lagging, b)
			}
		}
		ch := r.progress
		r.mu.Unlock()
		if len(lagging) == 0 {
			return nil
		}
		if !r.rc.Env.LeaseValid() {
			return ErrNotPrimary{}
		}
		if time.Since(start) >= r.t.ReplicaTimeout {
			for _, b := range lagging {
				if err := r.shrink(b); err != nil {
					var np ErrNotPrimary
					if errors.As(err, &np) {
						return err
					}
					// control plane unavailable: keep trying; nothing is acked meanwhile.
				}
			}
			start = time.Now()
			continue
		}
		timer := time.NewTimer(r.t.ReplicaTimeout - time.Since(start))
		select {
		case <-ch:
		case <-timer.C:
		case <-stop:
			timer.Stop()
			return ErrNotPrimary{}
		case <-r.closed:
			timer.Stop()
			return ErrClosed
		}
		timer.Stop()
	}
}

// shrink removes backup b from the in-sync set (term+1) by CAS.
func (r *Replica) shrink(b NodeID) error {
	r.mu.Lock()
	term, members := r.term, r.members
	r.mu.Unlock()
	if !r.rc.Env.LeaseValid() {
		return ErrNotPrimary{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), r.t.ReplicaTimeout)
	defer cancel()
	nw, err := r.rc.Env.UpdateShardCfg(ctx, r.rc.Key, func(cur *ShardCfg) (*ShardCfg, error) {
		if cur == nil || cur.Primary != r.rc.Self {
			return nil, ErrNotPrimary{}
		}
		if cur.Term != term {
			return nil, errStaleView
		}
		n, changed := cur.WithInSyncRemoved(b)
		if !changed {
			return nil, ErrNoChange
		}
		return n, nil
	})
	switch {
	case err == nil:
		r.SetConfig(nw, members)
		return nil
	case errors.Is(err, errStaleView), errors.Is(err, ErrNoChange):
		r.rc.Env.RequestRefresh()
		return nil
	}
	var np ErrNotPrimary
	if errors.As(err, &np) {
		r.rc.Env.RequestRefresh()
	}
	return err
}

var errStaleView = errors.New("brief: cached shard config is stale")

// tryJoin runs on the writer goroutine, so no op can be applied between
// the caught-up check and the CAS (TLA+ Join).
func (r *Replica) tryJoin(stop chan struct{}, b NodeID) {
	r.mu.Lock()
	p := r.pumps[b]
	ok := r.primary && p != nil && p.syncedTerm == r.term && !r.cfg.IsInSync(b) && slices.Contains(r.members, b)
	term, members := r.term, r.members
	var match uint64
	if p != nil {
		match = p.match
	}
	r.mu.Unlock()
	if !ok || match != r.rc.Shard.Meta().LCP || !r.rc.Env.LeaseValid() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), r.t.ReplicaTimeout)
	defer cancel()
	nw, err := r.rc.Env.UpdateShardCfg(ctx, r.rc.Key, func(cur *ShardCfg) (*ShardCfg, error) {
		if cur == nil || cur.Primary != r.rc.Self {
			return nil, ErrNotPrimary{}
		}
		if cur.Term != term {
			return nil, errStaleView
		}
		n, changed := cur.WithInSyncAdded(b)
		if !changed {
			return nil, ErrNoChange
		}
		return n, nil
	})
	if err != nil {
		r.rc.Env.RequestRefresh()
		return
	}
	r.SetConfig(nw, members)
}

// advanceGCP sets the global checkpoint to the minimum acked seq over the
// in-sync set (current term only).
func (r *Replica) advanceGCP() {
	lcp := r.rc.Shard.Meta().LCP
	r.mu.Lock()
	g := lcp
	for _, b := range r.cfg.InSync {
		if b == r.rc.Self {
			continue
		}
		p := r.pumps[b]
		if p == nil || p.syncedTerm != r.term {
			g = 0
			break
		}
		g = min(g, p.match)
	}
	r.mu.Unlock()
	r.rc.Shard.SetGCP(g)
}

// truncate drops op-log entries every peer has (or that a far-behind peer
// will get by full copy instead).
func (r *Replica) truncate() {
	m := r.rc.Shard.Meta()
	r.mu.Lock()
	floor := m.LCP
	for _, p := range r.pumps {
		f := p.match
		if p.copying {
			f = p.retain
		}
		floor = min(floor, f)
	}
	r.mu.Unlock()
	if m.LCP > r.t.MaxRetainOps {
		floor = max(floor, m.LCP-r.t.MaxRetainOps)
	}
	r.rc.Shard.Truncate(floor)
}

// pumpLoop streams the op log to one peer for as long as this node is
// primary and the peer is a member.
func (r *Replica) pumpLoop(p *pump, stop chan struct{}) {
	defer r.wg.Done()
	for {
		select {
		case <-stop:
			return
		case <-r.closed:
			return
		default:
		}
		r.mu.Lock()
		if r.pumps[p.peer] != p {
			r.mu.Unlock()
			return
		}
		term, synced, match := r.term, p.syncedTerm, p.match
		r.mu.Unlock()
		lcp := r.rc.Shard.Meta().LCP
		var err error
		idle := false
		switch {
		case synced != term:
			err = r.syncPeer(p, term)
		case match < lcp:
			err = r.appendTo(p, term, match+1)
		default:
			idle = true
		}
		if err != nil {
			r.mu.Lock()
			p.lastErr = err
			r.mu.Unlock()
			var st ErrStaleTerm
			if errors.As(err, &st) {
				r.rc.Env.RequestRefresh()
			}
			if !sleepOr(r.t.Retry, stop, r.closed) {
				return
			}
			continue
		}
		if idle {
			r.maybeJoin(p)
			t := time.NewTimer(r.t.Heartbeat)
			select {
			case <-stop:
				t.Stop()
				return
			case <-r.closed:
				t.Stop()
				return
			case <-p.wake:
			case <-t.C:
				// heartbeat: carries the GCP and detects a lost peer
				r.appendTo(p, term, lcp+1)
			}
			t.Stop()
		}
	}
}

func sleepOr(d time.Duration, a, b chan struct{}) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-a:
		return false
	case <-b:
		return false
	case <-t.C:
		return true
	}
}

func (r *Replica) maybeJoin(p *pump) {
	r.mu.Lock()
	want := r.primary && p.syncedTerm == r.term && !r.cfg.IsInSync(p.peer) && slices.Contains(r.members, p.peer)
	joins := r.joins
	r.mu.Unlock()
	if want && p.match == r.rc.Shard.Meta().LCP {
		select {
		case joins <- joinReq{peer: p.peer}:
		default:
		}
	}
}

func (r *Replica) call(peer NodeID, req *ReplicateReq) (*ReplicateResp, error) {
	info, ok := r.rc.Env.Node(peer)
	if !ok {
		return nil, ErrUnreachable
	}
	req.Shard, req.Primary = r.rc.Key, r.rc.Self
	ctx, cancel := context.WithTimeout(context.Background(), r.t.ReplicaTimeout)
	defer cancel()
	var resp ReplicateResp
	if err := r.rc.Transport.Call(ctx, info, "replicate", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (r *Replica) setMatch(p *pump, term int64, lcp uint64, synced bool) {
	r.mu.Lock()
	if term == r.term {
		p.match = lcp
		if synced {
			p.syncedTerm = term
		}
		p.lastErr, p.lastOK = nil, time.Now()
	}
	r.broadcastLocked()
	r.mu.Unlock()
}

// syncPeer brings a peer into the current term: Hello yields its rollback
// point k; then one Resync frame atomically replaces its suffix above k
// with ours (TLA+ AtomicResync), or a full copy if k+1 is below our op log.
func (r *Replica) syncPeer(p *pump, term int64) error {
	m := r.rc.Shard.Meta()
	resp, err := r.call(p.peer, &ReplicateReq{Term: term, GCP: m.GCP, Kind: KindHello})
	if err != nil {
		return err
	}
	from := resp.NeedFrom
	if from == 0 {
		from = 1
	}
	if from < m.OplogLow {
		return r.fullCopy(p, term)
	}
	// The frame must reach min(peer LCP, our LCP) so that the peer never
	// loses an op without its replacement.
	need := min(resp.LCP, m.LCP)
	var ops []OpRec
	if from <= m.LCP {
		ops, err = r.rc.Shard.OpsFrom(from, int(m.LCP-from+1), 1<<62)
		if errors.Is(err, ErrOpsTruncated) {
			return r.fullCopy(p, term)
		}
		if err != nil {
			return err
		}
	}
	_ = need
	resp2, err := r.call(p.peer, &ReplicateReq{Term: term, GCP: m.GCP, Kind: KindResync, From: from, Ops: ops})
	if err != nil {
		return err
	}
	r.setMatch(p, term, resp2.LCP, true)
	return nil
}

func (r *Replica) appendTo(p *pump, term int64, from uint64) error {
	m := r.rc.Shard.Meta()
	var ops []OpRec
	if from <= m.LCP {
		var err error
		ops, err = r.rc.Shard.OpsFrom(from, r.t.MaxFrameOps, r.t.MaxFrameBytes)
		if errors.Is(err, ErrOpsTruncated) {
			r.mu.Lock()
			p.syncedTerm = 0 // forces Hello, then full copy
			r.mu.Unlock()
			return err
		}
		if err != nil {
			return err
		}
	}
	resp, err := r.call(p.peer, &ReplicateReq{Term: term, GCP: m.GCP, Kind: KindAppend, From: from, Ops: ops})
	if err != nil {
		var gap ErrGap
		switch {
		case errors.As(err, &gap):
			r.setMatch(p, term, gap.NeedFrom-1, false)
			return nil
		case errors.Is(err, ErrNeedSync):
			r.mu.Lock()
			p.syncedTerm = 0
			r.mu.Unlock()
			return nil
		}
		return err
	}
	r.setMatch(p, term, resp.LCP, false)
	return nil
}

// fullCopy ships every document to a peer that is too far behind. The peer
// is first removed from the in-sync set: a copy is not atomic.
func (r *Replica) fullCopy(p *pump, term int64) error {
	r.mu.Lock()
	inSync := r.cfg.IsInSync(p.peer)
	r.mu.Unlock()
	if inSync {
		if err := r.shrink(p.peer); err != nil {
			return err
		}
		return errStaleView // term changed; start over
	}
	m := r.rc.Shard.Meta()
	S, gcp := m.LCP, m.GCP
	r.mu.Lock()
	p.copying, p.retain = true, S
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		p.copying = false
		r.mu.Unlock()
	}()
	if _, err := r.call(p.peer, &ReplicateReq{Term: term, GCP: gcp, Kind: KindCopyBegin, CopyLCP: S}); err != nil {
		return err
	}
	after := ""
	for {
		docs, more, err := r.rc.Shard.DocPage(after, r.t.CopyPageBytes)
		if err != nil {
			return err
		}
		if len(docs) > 0 {
			if _, err := r.call(p.peer, &ReplicateReq{Term: term, Kind: KindCopyDocs, Docs: docs}); err != nil {
				return err
			}
			after = docs[len(docs)-1].ID
		}
		if !more {
			break
		}
	}
	resp, err := r.call(p.peer, &ReplicateReq{Term: term, GCP: gcp, Kind: KindCopyEnd, CopyLCP: S})
	if err != nil {
		return err
	}
	r.setMatch(p, term, resp.LCP, true)
	return nil
}

// HandleReplicate is the backup side of the protocol (DETAILED_DESIGN §7.2).
func (r *Replica) HandleReplicate(ctx context.Context, req *ReplicateReq) (*ReplicateResp, error) {
	r.hmu.Lock()
	defer r.hmu.Unlock()
	sh := r.rc.Shard
	m := sh.Meta()
	if req.Term < m.KnownTerm {
		return nil, ErrStaleTerm{Known: m.KnownTerm}
	}
	if req.Term > m.KnownTerm {
		if err := sh.ObserveTerm(req.Term); err != nil {
			return nil, err
		}
		r.mu.Lock()
		deposed := r.primary && r.term < req.Term
		r.mu.Unlock()
		if deposed {
			r.rc.Env.RequestRefresh()
		}
	}
	r.mu.Lock()
	selfPrimary := r.primary && r.term == req.Term
	r.mu.Unlock()
	if selfPrimary {
		return nil, errors.New("brief: two primaries claim the same term")
	}
	var err error
	switch req.Kind {
	case KindHello:
		return &ReplicateResp{LCP: m.LCP, NeedFrom: sh.ResyncPoint(req.GCP) + 1}, nil
	case KindResync:
		if req.Term == sh.Meta().SyncedTerm {
			err = sh.ApplyReplica(req.Term, req.Ops, req.GCP)
		} else {
			err = sh.Resync(req.Term, req.From, req.Ops, req.GCP)
		}
	case KindAppend:
		if req.Term > sh.Meta().SyncedTerm {
			return nil, ErrNeedSync
		}
		err = sh.ApplyReplica(req.Term, req.Ops, req.GCP)
		if err == nil {
			m := sh.Meta()
			if m.GCP > m.OplogLow+uint64(2*sh.cfg.KeepOps) {
				sh.Truncate(m.GCP)
			}
		}
	case KindCopyBegin:
		if err = sh.ResetForCopy(); err == nil {
			r.copyTo, r.copyLCP = req.Term, req.CopyLCP
		}
	case KindCopyDocs:
		if r.copyTo != req.Term {
			return nil, errors.New("brief: copy pages without a copy in progress")
		}
		err = sh.InstallDocs(req.Docs)
	case KindCopyEnd:
		if r.copyTo != req.Term || r.copyLCP != req.CopyLCP {
			return nil, errors.New("brief: copy end without a matching copy")
		}
		err = sh.FinishCopy(req.CopyLCP, req.GCP, req.Term)
		r.copyTo = 0
	default:
		return nil, errors.New("brief: unknown replication frame")
	}
	if err != nil {
		return nil, err
	}
	return &ReplicateResp{LCP: sh.Meta().LCP}, nil
}

// ReplicaStatus is a snapshot for admin and tests.
type ReplicaStatus struct {
	Shard    string            `json:"shard"`
	Role     string            `json:"role"`
	Term     int64             `json:"term"`
	Primary  NodeID            `json:"primary"`
	InSync   []NodeID          `json:"in_sync"`
	LCP      uint64            `json:"lcp"`
	GCP      uint64            `json:"gcp"`
	Indexed  uint64            `json:"indexed"`
	OplogLow uint64            `json:"oplog_low"`
	Matches  map[NodeID]uint64 `json:"matches,omitempty"`
	Docs     uint64            `json:"docs"`
}

func (r *Replica) Status() ReplicaStatus {
	m := r.rc.Shard.Meta()
	n, _ := r.rc.Shard.DocCount()
	r.mu.Lock()
	defer r.mu.Unlock()
	st := ReplicaStatus{Shard: r.rc.Key.String(), Role: "backup", LCP: m.LCP, GCP: m.GCP, Indexed: r.rc.Shard.Indexed(),
		OplogLow: m.OplogLow, Term: m.KnownTerm, Docs: n}
	if r.cfg != nil {
		st.Primary, st.InSync = r.cfg.Primary, slices.Clone(r.cfg.InSync)
		sort.Strings(st.InSync)
	}
	if r.primary {
		st.Role, st.Term = "primary", r.term
		st.Matches = map[NodeID]uint64{}
		for id, p := range r.pumps {
			st.Matches[id] = p.match
		}
	}
	return st
}

// Close stops the replica (not the shard).
func (r *Replica) Close() {
	r.once.Do(func() {
		r.mu.Lock()
		close(r.closed)
		if r.primary {
			r.stopPrimaryLocked()
		}
		r.mu.Unlock()
		r.wg.Wait()
	})
}
