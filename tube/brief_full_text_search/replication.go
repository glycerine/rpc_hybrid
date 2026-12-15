package brief

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/glycerine/rpc_hybrid/tube/storesync"
)

// ErrNeedSync: the backup has not resynchronized to the sender's term yet;
// the sender must start with a Hello.
var ErrNeedSync = errors.New("brief: replica needs resync for this term")

// ErrOutcomeUnknown: the primary applied the write but could not commit
// it (it lost its lease or primaryship, or closed, while waiting for its
// backups). A backup may hold it and become primary, so the write may or
// may not survive. A write with no name must not be sent again: it
// could be applied twice. A coordinator's writes have names, and it
// sends them again: the next primary holds the write and answers for
// it, or does not and applies it (requests.go). The coordinator answers
// with this error itself when no primary can tell it which.
var ErrOutcomeUnknown = errors.New("brief: the write may or may not have been applied; outcome unknown")

// Replication frame kinds (ReplicateReq.Kind).
const (
	KindAppend = iota + 1
	KindHello
	KindResync
	KindCopyBegin
	KindCopyDocs
	KindCopyEnd
	KindFileBegin  // taker: stage a directory and admit the giver's push
	KindFileEnd    // taker: install the pushed image
	KindFileAbort  // taker: drop the staging directory
	KindFileStatus // taker: is the push still arriving? (ReplicateResp.Activity)
)

var debugRepl = os.Getenv("BRIEF_DEBUG_REPL") != ""

// copyFrameTimeout bounds the file-copy frames that do local disk work on
// the taker (staging, install and index rebuild).
const copyFrameTimeout = 2 * time.Minute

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
	// CopyStallTimeout: a file-copy push whose taker sees nothing arrive
	// for this long is cancelled and the copy starts over. Generous: a big
	// file can be hashed for a while before its first bytes arrive.
	CopyStallTimeout time.Duration
	// ReadLease: how long a backup may serve reads after the stamp its
	// primary last granted a lease with (leases.go). Default the lesser
	// of 1 s and half the ReplicaTimeout, so a backup silent long enough
	// to be shrunk has already lost its lease.
	ReadLease time.Duration
	// ReadWait and WriteWait: how long a request with no deadline of its
	// own waits for a shard with no reachable copy (its nodes restarting,
	// or gone) before failing unavailable (503). WriteWait defaults to
	// OpenSearch's default write timeout, a minute; ReadWait to 10 s.
	ReadWait  time.Duration
	WriteWait time.Duration
	// TokenFresh: a coordinator asks a shard's primary for a token before
	// it names a write, unless it learned one this recently (an answer
	// to a write brings one). Default 5 s. It bounds how old a token can
	// be, and so what a primary can have forgotten above it: nothing,
	// unless KeepWriterOps ops were committed on the shard meanwhile
	// (requests.go). No rule of requests.go depends on it.
	TokenFresh time.Duration
}

// DefaultTiming is the production default.
func DefaultTiming() Timing {
	return Timing{ReplicaTimeout: 5 * time.Second, Heartbeat: 250 * time.Millisecond, Retry: 50 * time.Millisecond,
		MaxBatchOps: 2000, MaxFrameOps: 2000, MaxFrameBytes: 8 << 20, MaxRetainOps: 1 << 20, CopyPageBytes: 2 << 20,
		CopyStallTimeout: 2 * time.Minute, ReadWait: 10 * time.Second, WriteWait: time.Minute,
		TokenFresh: 5 * time.Second}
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
	if t.CopyStallTimeout <= 0 {
		t.CopyStallTimeout = d.CopyStallTimeout
	}
	if t.ReadWait <= 0 {
		t.ReadWait = d.ReadWait
	}
	if t.WriteWait <= 0 {
		t.WriteWait = d.WriteWait
	}
	if t.TokenFresh <= 0 {
		t.TokenFresh = d.TokenFresh
	}
	if t.ReadLease <= 0 {
		t.ReadLease = min(time.Second, t.ReplicaTimeout/2)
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
	// Files, if set, lets full copies move the document store as files
	// (filecopy.go); otherwise, and as a fallback, pages of documents.
	Files FileCopier
}

type writeJob struct {
	barrier int64 // > 0: a block barrier for this term (BlockWait), no writes
	unblock bool  // the barrier waits for the block to be cleared instead
	// read, if set: a realtime read, run on the writer goroutine once
	// every op applied here is on every in-sync backup (ReadCommitted).
	// It gets the writer goroutine's Session, the one it runs on.
	read func(sess *Session)
	reqs []WriteReq
	// name: the request reqs came in, if its coordinator named them
	// (requests.go)
	name *WriteRPC
	res  []WriteResult
	// point, uuid: a committed seq of this shard incarnation, for the
	// coordinator's next token
	point uint64
	uuid  string
	err   error
	done  chan struct{}
}

type pump struct {
	peer       NodeID
	match      uint64
	syncedTerm int64
	retain     uint64 // retention floor while copying
	copying    bool
	// catchingUp: the peer finished a full copy and is replaying the ops
	// after its image. Like copying, it pins the op log against the
	// MaxRetainOps cap, or a copy that takes longer than the cap's worth
	// of ingest would never end (DETAILED_DESIGN §15, FIXED).
	catchingUp bool
	wake       chan struct{}
	lastErr    error
	lastOK     time.Time
	// read authority (leases.go): when this primary sent the latest
	// frame the peer answered in ackTerm; when the pump started; and the
	// deadline of the call to the peer now under way, if any
	ackSent   time.Time
	ackAt     time.Time // when that answer came
	ackTerm   int64
	since     time.Time
	callUntil time.Time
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
	// An incoming copy by pages empties the store when it begins, so the
	// frame that begins one must be the one this replica is waiting for,
	// not a late frame of an earlier try. Each Hello answer offers an id,
	// good for one copy (copyOffer); the copy's frames carry it (copyID).
	copyOffer uint64
	copyID    uint64

	fileStaging string // incoming file copy: staging directory
	fileGiver   string // the giver it admits (KindFileStatus)
	fileTerm    int64
	fileRelease func()
	fileGen     uint64    // the incoming copy's number (watchFileCopy)
	fileSeen    time.Time // its giver's last frame

	// rec is the latest recovery (Status); guarded by mu
	rec                    RecoveryRec
	fileCopies, pageCopies atomic.Uint64
	copyFallback           atomic.Value // string: why the last full copy was by pages

	// read leases (leases.go); the maps and times are guarded by mu
	epoch        int64       // this incarnation, for stamps
	base         time.Time   // origin of stampNow
	readUntil    time.Time   // backup: may serve reads until then
	legacyLeases atomic.Bool // tests: act as a binary from before read leases (leases.go)
	stamps       map[NodeID]leaseStamp
	leaseEnd     map[NodeID]time.Time // primary: a peer's lease may last until
	revoked      map[NodeID]int64     // primary: no grants to the peer in this term
	// lastAccept is when this replica last took a frame from a primary,
	// or was opened on a store with a history (a restart); zero for a
	// replica that never did either. A primary acknowledges nothing
	// until twice the lease bound after it (the fence, leases.go).
	lastAccept time.Time
	termSince  time.Time // primary: when it took up its current term
	// lost: this replica's store may lack ops it acknowledged before it
	// last stopped. Until the record has it out of the in-sync set it is
	// no primary and takes no frame; leaving: it is getting itself out
	// (lostops.go).
	lost, leaving bool
	// want is the backups this primary is joining, by the term it
	// started to count them in: needed like in-sync ones from before the
	// join CAS is sent until a newer config is loaded (leases.go)
	want map[NodeID]int64

	closed chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
}

// NewReplica creates the replica; it acts once SetConfig is called.
func NewReplica(rc ReplicaConfig) *Replica {
	rc.Timing.fill()
	r := &Replica{rc: rc, t: rc.Timing, pumps: map[NodeID]*pump{}, progress: make(chan struct{}), closed: make(chan struct{}),
		epoch: newEpoch(), base: time.Now(), stamps: map[NodeID]leaseStamp{}, leaseEnd: map[NodeID]time.Time{}, revoked: map[NodeID]int64{},
		want: map[NodeID]int64{}}
	now := time.Now().UnixMilli()
	r.rec = RecoveryRec{Type: "empty_store", Stage: "done", Start: now, Stop: now}
	m := rc.Shard.Meta()
	if m.LCP > 0 {
		r.rec.Type = "existing_store"
	}
	if m.KnownTerm > 0 {
		// a store that has seen a config: an earlier incarnation of this
		// replica may have taken a frame, or granted a lease, just now
		r.lastAccept = time.Now()
	}
	r.lost = rc.Shard.MayHaveLostOps()
	return r
}

// recPeer starts a peer recovery from primary at stage, unless one is
// under way. Caller holds hmu.
func (r *Replica) recPeer(primary NodeID, stage string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.rec.Stage != "done" && r.rec.Source == primary {
		r.rec.Stage = stage
		return
	}
	r.rec = RecoveryRec{Type: "peer", Stage: stage, Source: primary, Start: time.Now().UnixMilli()}
}

// recNote updates the recovery under way, if any.
func (r *Replica) recNote(f func(rec *RecoveryRec)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.rec.Stage != "done" {
		f(&r.rec)
	}
}

// leadsLocked: this replica is the primary of its config and has seen no
// newer term (proof/ Leads). Only then does it acknowledge, answer reads
// or grant leases. r.mu held.
func (r *Replica) leadsLocked() bool {
	return r.primary && r.cfg != nil && r.cfg.Primary == r.rc.Self && r.rc.Shard.Meta().KnownTerm == r.term
}

// neededLocked is the backups this primary needs, for an acknowledgement
// and for its read authority: the in-sync set of its config, and those
// it is joining (want). r.mu held.
func (r *Replica) neededLocked() []NodeID {
	out := make([]NodeID, 0, len(r.cfg.InSync)+len(r.want))
	for _, b := range r.cfg.InSync {
		if b != r.rc.Self {
			out = append(out, b)
		}
	}
	for b, t := range r.want {
		if t == r.term && b != r.rc.Self && !r.cfg.IsInSync(b) {
			out = append(out, b)
		}
	}
	return out
}

func (r *Replica) needsLocked(b NodeID) bool {
	return r.cfg.IsInSync(b) || r.want[b] == r.term
}

// selfInSyncLocked: this replica is in its shard's in-sync set. r.mu held.
func (r *Replica) selfInSyncLocked() bool { return r.cfg != nil && r.cfg.IsInSync(r.rc.Self) }

func (r *Replica) Shard() *Shard { return r.rc.Shard }

func (r *Replica) broadcastLocked() {
	close(r.progress)
	r.progress = make(chan struct{})
}

// SetConfig installs the shard's current configuration (from the copyset
// record). Older terms are ignored.
func (r *Replica) SetConfig(sess *Session, cfg *ShardCfg, members []NodeID) {
	if cfg == nil {
		return
	}
	r.rc.Shard.ObserveTerm(sess, cfg.Term)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.isClosed() {
		return
	}
	if r.cfg != nil && cfg.Term < r.cfg.Term {
		return
	}
	if r.rec.Stage != "done" && cfg.IsInSync(r.rc.Self) {
		r.rec.Stage, r.rec.Stop = "done", time.Now().UnixMilli()
	}
	r.cfg = cfg.clone()
	r.members = slices.Clone(members)
	r.lostLocked()
	// a primary only of the newest term it has seen: once it has taken a
	// frame of a newer one, an older config cannot make it a primary; and
	// not with a store that may lack what it acknowledged (lostops.go)
	am := cfg.Primary == r.rc.Self && r.rc.Shard.Meta().KnownTerm == cfg.Term && !r.lost
	switch {
	case am && !r.primary:
		r.startPrimaryLocked()
	case !am && r.primary:
		r.stopPrimaryLocked()
	}
	if am {
		if r.term != cfg.Term {
			r.termSince = time.Now()
			clear(r.want) // the new config says who is in sync
		}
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
	r.termSince = time.Now()
	clear(r.want)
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
			p := &pump{peer: id, wake: make(chan struct{}, 1), since: time.Now()}
			r.pumps[id] = p
			r.wg.Add(1)
			go r.pumpLoop(p, r.stop)
		}
	}
}

// Write submits client writes; it returns when they are committed (on every
// in-sync replica) or failed.
func (r *Replica) Write(ctx context.Context, reqs []WriteReq) ([]WriteResult, error) {
	job := &writeJob{reqs: reqs, done: make(chan struct{})}
	if err := r.submit(ctx, job); err != nil {
		return nil, err
	}
	return job.res, nil
}

// WriteNamed is Write for one request of a coordinator: if it named its
// writes (q.Client), a write this replica has applied before is not
// applied again and gets the answer it got then, and the request is
// refused whole (ErrStaleRequest) if this replica cannot tell for one
// of them (requests.go).
func (r *Replica) WriteNamed(ctx context.Context, q *WriteRPC) (*WriteRPCResp, error) {
	job := &writeJob{reqs: q.Reqs, done: make(chan struct{})}
	if q.Client != "" {
		job.name = q
	}
	if err := r.submit(ctx, job); err != nil {
		return nil, err
	}
	return &WriteRPCResp{Results: job.res, Point: job.point, UUID: job.uuid}, nil
}

// submit hands job to the writer and waits for it.
func (r *Replica) submit(ctx context.Context, job *writeJob) error {
	r.mu.Lock()
	if !r.primary {
		hint := ""
		if r.cfg != nil {
			hint = r.cfg.Primary
		}
		r.mu.Unlock()
		return ErrNotPrimary{Primary: hint}
	}
	q, stop := r.queue, r.stop
	r.mu.Unlock()
	select {
	case q <- job:
	case <-stop:
		return ErrNotPrimary{}
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-job.done:
		return job.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

var (
	errNotBlockedYet = errors.New("brief: shard config not blocked yet")
	// ErrIndexBlocked is a write refused by the write block.
	ErrIndexBlocked = errors.New("brief: index write block")
)

// WaitBlocked is the primary's half of the write block: it returns once
// this replica, as primary, has seen its config blocked at term or later
// and every write admitted before has committed or failed.
func (r *Replica) WaitBlocked(ctx context.Context, term int64, unblock bool) (int64, error) {
	r.mu.Lock()
	if !r.primary {
		r.mu.Unlock()
		return 0, ErrNotPrimary{}
	}
	q, stop := r.queue, r.stop
	r.mu.Unlock()
	job := &writeJob{barrier: max(term, 1), unblock: unblock, done: make(chan struct{})}
	select {
	case q <- job:
	case <-stop:
		return 0, ErrNotPrimary{}
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	select {
	case <-job.done:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	if job.err != nil {
		return 0, job.err
	}
	t, _ := r.currentTerm()
	return t, nil
}

func (r *Replica) writerLoop(stop chan struct{}, q chan *writeJob, joins chan joinReq) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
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
			r.tryJoin(sess, stop, j.peer)
		case <-tick.C:
			r.truncate(sess)
			r.dropSilent(sess)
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
			r.processBatch(sess, stop, jobs)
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

func (r *Replica) processBatch(sess *Session, stop chan struct{}, jobs []*writeJob) {
	if !r.rc.Env.LeaseValid() {
		finish(jobs, ErrNotPrimary{})
		return
	}
	term, ok := r.currentTerm()
	if !ok {
		finish(jobs, ErrNotPrimary{})
		return
	}
	// The write block (DETAILED_DESIGN §20.6): batches run one at a time
	// on this goroutine, so once a batch sees the blocked config, every
	// earlier batch has committed or failed, and no later one applies.
	r.mu.Lock()
	blocked, cfgTerm := r.cfg != nil && r.cfg.Blocked, int64(0)
	if r.cfg != nil {
		cfgTerm = r.cfg.Term
	}
	r.mu.Unlock()
	var writes, reads []*writeJob
	defer func() { r.serveReads(sess, stop, reads) }() // after this batch's writes commit or fail
	for _, j := range jobs {
		switch {
		case j.read != nil:
			reads = append(reads, j)
		case j.barrier > 0:
			if blocked == j.unblock || cfgTerm < j.barrier {
				j.err = errNotBlockedYet
			}
			close(j.done)
		case blocked:
			j.res = make([]WriteResult, len(j.reqs))
			for i, q := range j.reqs {
				j.res[i] = WriteResult{ID: q.ID, Result: ResultError, Status: 403, Error: ErrIndexBlocked.Error()}
			}
			close(j.done)
		default:
			writes = append(writes, j)
		}
	}
	jobs = writes
	if len(jobs) == 0 {
		return
	}
	bs := make([]*writeBatch, len(jobs))
	for i, j := range jobs {
		b := &writeBatch{reqs: j.reqs}
		if q := j.name; q != nil {
			b.client, b.floor, b.since, b.uuid, b.first = q.Client, q.Floor, q.Since, q.UUID, q.Base
		}
		bs[i] = b
	}
	ops, err := r.rc.Shard.ApplyBatches(sess, term, bs)
	if err != nil {
		var st ErrStaleTerm
		if errors.As(err, &st) {
			r.rc.Env.RequestRefresh()
			err = ErrNotPrimary{}
		}
		if errors.Is(err, ErrOutcomeUnknown) {
			// committed here, its sync failed: its ops are in the log,
			// and the backups are sent them as any others
			r.wakePumps()
		}
		finish(jobs, err)
		return
	}
	// A request this replica cannot vouch for is refused now: none of
	// its writes was applied, whatever becomes of the others'. The GCP
	// is its coordinator's next token: it is committed, and at or above
	// all this replica has forgotten under (ReqLow <= GCP+1), so a write
	// named after it is not refused for its token here.
	total := 0
	writes, kept := jobs[:0], bs[:0]
	for i, j := range jobs {
		if bs[i].stale {
			m := r.rc.Shard.Meta()
			j.err = ErrStaleRequest{UUID: m.UUID, Point: m.GCP}
			close(j.done)
			continue
		}
		writes, kept = append(writes, j), append(kept, bs[i])
		total += len(j.reqs)
	}
	jobs, bs = writes, kept
	if len(jobs) == 0 {
		return
	}
	// An item that produced no op (a create of a document that exists,
	// a delete of one that does not, a failed if_seq_no) is answered from
	// the documents here: a read. Like a realtime get it waits until all
	// that is applied here is committed, and for read authority. So is
	// a write this replica applied before, answered from its kept name
	// (requests.go).
	noop := len(ops) < total
	switch {
	case len(ops) > 0:
		end := ops[len(ops)-1].Seq
		r.wakePumps()
		bytes := 0
		for i := range ops {
			bytes += ops[i].size()
		}
		if err := r.waitInSync(sess, stop, end, transferAllowance(bytes), noop); err != nil {
			// the ops are applied here and may be on a backup that
			// becomes primary: a second try with no name could apply
			// them twice
			finish(jobs, fmt.Errorf("%w: applied on the primary, not committed (%v)", ErrOutcomeUnknown, err))
			return
		}
	case noop:
		if err := r.waitInSync(sess, stop, r.rc.Shard.Meta().LCP, 0, true); err != nil {
			finish(jobs, ErrNotPrimary{}) // nothing was applied: retry on the next primary
			return
		}
	}
	r.advanceGCP()
	m := r.rc.Shard.Meta()
	for i, j := range jobs {
		j.res, j.point, j.uuid = bs[i].res, m.GCP, m.UUID
		close(j.done)
	}
}

// serveReads runs realtime reads on the writer goroutine, between
// batches: once every op this primary has applied is on every in-sync
// backup in its term, its document store holds exactly the committed
// writes, so a read sees no write that a failover could still lose.
// And only with read authority (leases.go), so it misses no write a
// newer primary has acknowledged.
func (r *Replica) serveReads(sess *Session, stop chan struct{}, reads []*writeJob) {
	if len(reads) == 0 {
		return
	}
	var err error
	if !r.rc.Env.LeaseValid() {
		err = ErrNotPrimary{}
	} else if werr := r.waitInSync(sess, stop, r.rc.Shard.Meta().LCP, 0, true); werr != nil {
		err = ErrNotPrimary{} // nothing was applied: retry on the next primary
	}
	for _, j := range reads {
		if err != nil {
			j.err = err
		} else {
			j.read(sess)
		}
		close(j.done)
	}
}

// ReadCommitted runs read on the primary's writer goroutine once every
// op applied here is committed (on every in-sync backup), with no write
// applied in between: a realtime get that sees only committed writes.
// read must not block, and must use the Session it is given (the writer
// goroutine's), not its caller's. ErrNotPrimary if this replica is not,
// or stops being, the primary.
func (r *Replica) ReadCommitted(ctx context.Context, read func(sess *Session)) error {
	r.mu.Lock()
	if !r.primary {
		hint := ""
		if r.cfg != nil {
			hint = r.cfg.Primary
		}
		r.mu.Unlock()
		return ErrNotPrimary{Primary: hint}
	}
	q, stop := r.queue, r.stop
	r.mu.Unlock()
	job := &writeJob{read: read, done: make(chan struct{})}
	select {
	case q <- job:
	case <-stop:
		return ErrNotPrimary{}
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-job.done:
		return job.err
	case <-ctx.Done():
		return ctx.Err()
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
// current term. A backup that stays silent for ReplicaTimeout (plus extra,
// the time allowed to move a large batch: transferAllowance) is removed
// from the in-sync set by CAS; only after that CAS succeeds does the wait
// stop requiring it (PacificA rule; TLA+ PrimaryShrink).
//
// With read, the caller will answer from the documents here: the wait
// also needs read authority (leases.go) when it returns.
func (r *Replica) waitInSync(sess *Session, stop chan struct{}, end uint64, extra time.Duration, read bool) error {
	start := time.Now()
	timeout := r.t.ReplicaTimeout + extra
	for {
		r.mu.Lock()
		// stop is the writer's stint: once it ends (even if a new one
		// has begun since, whose resync may have replaced the batch's
		// ops) the batch is not this writer's to ack. Checked here, not
		// only in the select below, which may take another ready case.
		if r.stop != stop || !r.leadsLocked() {
			r.mu.Unlock()
			return ErrNotPrimary{}
		}
		var lagging []NodeID
		for _, b := range r.neededLocked() {
			p := r.pumps[b]
			if p == nil || p.syncedTerm != r.term || p.match < end {
				lagging = append(lagging, b)
			}
		}
		// a peer out of sync that may still serve reads must have the
		// write, or its read lease must run out first (leases.go)
		now := time.Now()
		leased, leaseOut := r.leaseBlockersLocked(end, now)
		stale := read && !r.authorityLocked(now)
		ch := r.progress
		r.mu.Unlock()
		if len(lagging) == 0 && !leased && !stale {
			return nil
		}
		if !r.rc.Env.LeaseValid() {
			return ErrNotPrimary{}
		}
		if stale {
			// a backup that has answered nothing for ReplicaTimeout is
			// shrunk; a deposed primary learns here that it is one
			var np ErrNotPrimary
			if err := r.dropSilent(sess); errors.As(err, &np) {
				return err
			}
		}
		if len(lagging) > 0 && time.Since(start) >= timeout {
			for _, b := range lagging {
				if err := r.shrink(sess, b); err != nil {
					var np ErrNotPrimary
					if errors.As(err, &np) {
						return err
					}
					// control plane unavailable: keep trying; nothing is acked meanwhile.
				}
			}
			start, timeout = time.Now(), r.t.ReplicaTimeout
			continue
		}
		wait := time.Duration(1<<63 - 1)
		if len(lagging) > 0 {
			wait = timeout - time.Since(start)
		}
		if leased {
			wait = min(wait, leaseOut.Sub(now))
		}
		if stale {
			wait = min(wait, r.t.Heartbeat)
		}
		timer := time.NewTimer(wait)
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

// shrink removes backup b from the in-sync set (term+1) by CAS. For a
// backup this primary is still joining, whose join CAS may or may not
// have landed, a config without it in sync gets a new term all the same:
// that voids a join still on its way.
func (r *Replica) shrink(sess *Session, b NodeID) error {
	r.mu.Lock()
	term, members := r.term, r.members
	r.revoked[b] = term // grant b no more read leases (leases.go)
	joining := r.want[b] == term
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
			if !joining {
				return nil, ErrNoChange
			}
			n = cur.clone()
			n.Term++
		}
		return n, nil
	})
	switch {
	case err == nil:
		r.SetConfig(sess, nw, members)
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
//
// The CAS can take effect long after it is sent, or without its answer
// reaching this primary, and the backup is in sync (it may be made
// primary) from the moment it does. So this primary counts the backup as
// needed, for acknowledgements and for its read authority, from before
// it sends the CAS until it loads a newer config (want); and starts to
// count it only if it answered a frame of this term less than ReadLease
// ago, so that its fence, were it the next primary, covers the leases
// this one granted without it (leases.go; proof/ want, join).
func (r *Replica) tryJoin(sess *Session, stop chan struct{}, b NodeID) {
	now := time.Now()
	r.mu.Lock()
	p := r.pumps[b]
	ok := r.leadsLocked() && p != nil && p.syncedTerm == r.term && !r.cfg.IsInSync(b) && slices.Contains(r.members, b) &&
		p.match == r.rc.Shard.Meta().LCP
	term, members := r.term, r.members
	if ok && r.want[b] != term {
		if ok = p.ackTerm == term && now.Before(p.ackSent.Add(r.t.ReadLease)); ok {
			r.want[b] = term
		}
	}
	r.mu.Unlock()
	if !ok || !r.rc.Env.LeaseValid() {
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
	r.SetConfig(sess, nw, members)
}

// advanceGCP sets the global checkpoint to the minimum acked seq over the
// in-sync set (current term only).
func (r *Replica) advanceGCP() {
	lcp := r.rc.Shard.Meta().LCP
	r.mu.Lock()
	g := lcp
	for _, b := range r.neededLocked() {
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
func (r *Replica) truncate(sess *Session) {
	m := r.rc.Shard.Meta()
	r.mu.Lock()
	floor, pinned := m.LCP, m.LCP
	for _, p := range r.pumps {
		switch {
		case p.copying:
			pinned = min(pinned, p.retain)
		case p.catchingUp:
			pinned = min(pinned, p.match)
		default:
			floor = min(floor, p.match)
		}
	}
	r.mu.Unlock()
	if m.LCP > r.t.MaxRetainOps {
		floor = max(floor, m.LCP-r.t.MaxRetainOps)
	}
	r.rc.Shard.Truncate(sess, min(floor, pinned))
}

// pumpLoop streams the op log to one peer for as long as this node is
// primary and the peer is a member.
func (r *Replica) pumpLoop(p *pump, stop chan struct{}) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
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
			err = r.syncPeer(sess, p, term)
		case match < lcp:
			err = r.appendTo(sess, p, term, match+1)
		default:
			idle = true
		}
		if err != nil {
			r.mu.Lock()
			p.lastErr = err
			p.catchingUp = false // a failing peer must not pin the log
			r.mu.Unlock()
			if debugRepl {
				fmt.Fprintf(os.Stderr, "brief repl %s %v -> %s: %v\n", r.rc.Self, r.rc.Key, p.peer, err)
			}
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
				r.appendTo(sess, p, term, lcp+1)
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
	return r.callT(peer, req, r.t.ReplicaTimeout)
}

// minTransferBytesPerSec is the slowest data-plane throughput a call
// carrying a large payload is allowed for (transferAllowance).
const minTransferBytesPerSec = 8 << 20

// transferAllowance is the time added to a call's deadline for moving n
// bytes: none for a call of one rpc message, otherwise n at
// minTransferBytesPerSec, so a call carrying a large document (up to
// MaxFileDocBytes) is not cut off by a deadline sized for small ones.
func transferAllowance(n int) time.Duration {
	if n <= rpcPartBytes {
		return 0
	}
	return time.Duration(int64(n) * int64(time.Second) / minTransferBytesPerSec)
}

func (r *Replica) callT(peer NodeID, req *ReplicateReq, d time.Duration) (*ReplicateResp, error) {
	info, ok := r.rc.Env.Node(peer)
	if !ok {
		return nil, ErrUnreachable
	}
	req.Shard, req.Primary, req.UUID = r.rc.Key, r.rc.Self, r.rc.Shard.Meta().UUID
	leaseOK := r.rc.Env.LeaseValid()
	d += transferAllowance(req.Msgsize())
	sent := time.Now()
	r.mu.Lock()
	r.grantLocked(peer, req, leaseOK, sent)
	if p := r.pumps[peer]; p != nil {
		p.callUntil = sent.Add(d)
	}
	r.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	var resp ReplicateResp
	if err := r.rc.Transport.Call(ctx, info, "replicate", req, &resp); err != nil {
		return nil, err
	}
	r.noteAnswer(peer, req.Term, sent, &resp)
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
		if p.catchingUp && lcp+r.t.MaxRetainOps >= r.rc.Shard.Meta().LCP {
			p.catchingUp = false // within the cap again
		}
	}
	r.broadcastLocked()
	r.mu.Unlock()
}

// copied records a finished full copy: the peer is synced at the image's
// LCP and pins the op log until it has replayed to within the cap.
func (r *Replica) copied(p *pump, term int64, lcp uint64) {
	r.mu.Lock()
	p.catchingUp = true
	r.mu.Unlock()
	r.setMatch(p, term, lcp, true)
}

// syncPeer brings a peer into the current term: Hello yields its rollback
// point k; then one Resync frame atomically replaces its suffix above k
// with ours (TLA+ AtomicResync), or a full copy if k+1 is below our op log.
func (r *Replica) syncPeer(sess *Session, p *pump, term int64) error {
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
		return r.fullCopy(sess, p, term, resp.Copy)
	}
	// The frame must reach min(peer LCP, our LCP) so that the peer never
	// loses an op without its replacement.
	need := min(resp.LCP, m.LCP)
	var ops []OpRec
	if from <= m.LCP {
		ops, err = r.rc.Shard.opsFrom(sess, from, int(m.LCP-from+1), 1<<62, false)
		if errors.Is(err, ErrOpsTruncated) {
			return r.fullCopy(sess, p, term, resp.Copy)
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

func (r *Replica) appendTo(sess *Session, p *pump, term int64, from uint64) error {
	m := r.rc.Shard.Meta()
	var ops []OpRec
	if from <= m.LCP {
		var err error
		ops, err = r.rc.Shard.opsFrom(sess, from, r.t.MaxFrameOps, r.t.MaxFrameBytes, false)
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

// newCopyID is an id for one copy by pages (ReplicateResp.Copy); never 0.
func newCopyID() uint64 {
	var b [8]byte
	crand.Read(b[:])
	return binary.LittleEndian.Uint64(b[:]) | 1
}

// pageCopyHook runs on the giver of a copy by pages before it reads each
// page (tests).
var pageCopyHook testHook[func(giver, taker NodeID, page int)]

// fullCopy ships every document to a peer that is too far behind. The peer
// is first removed from the in-sync set: a copy is not atomic. copyID is
// the peer's offer of a copy by pages, from its Hello answer.
func (r *Replica) fullCopy(sess *Session, p *pump, term int64, copyID uint64) error {
	r.mu.Lock()
	inSync := r.cfg.IsInSync(p.peer)
	r.mu.Unlock()
	if inSync {
		if err := r.shrink(sess, p.peer); err != nil {
			return err
		}
		return errStaleView // term changed; start over
	}
	gen := r.rc.Shard.Gen()
	m := r.rc.Shard.Meta()
	gcp := m.GCP
	r.mu.Lock()
	// Pinned at the GCP: a page copy ships the ops above the GCP
	// (FinishCopy), so they must still be in our op log at copy end.
	p.copying, p.retain = true, gcp
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		p.copying = false
		r.mu.Unlock()
	}()
	// One mechanism per storage mode: an on-disk shard is copied as files
	// (jsync); pages are for in-memory shards, which have no files. A file
	// copy that cannot start just now (ErrFileCopyBusy) is an error like
	// any other: the pump retries it. The one exception is a taker that
	// keeps this shard in memory (ErrNoFileCopy), which can only take pages.
	if r.rc.Shard.cfg.Dir != "" {
		if r.rc.Files == nil {
			return errors.New("brief: an on-disk shard needs a file copier (NodeConfig.Files)")
		}
		err := r.fileCopy(sess, p, term)
		if !errors.Is(err, ErrNoFileCopy) {
			return err
		}
		r.copyFallback.Store(err.Error())
		if debugRepl {
			fmt.Fprintf(os.Stderr, "brief repl %s %v -> %s: page copy, the taker keeps the shard in memory: %v\n", r.rc.Self, r.rc.Key, p.peer, err)
		}
	}
	// The pages are read while this primary goes on writing: each holds
	// its documents as some write between the copy's beginning and its
	// end left them. So the copy ends at S, our LCP read after the last
	// page, at or above every write a page can hold; and the taker
	// applies the ops (gcp, S] over the pages, with our before-images.
	// Its store is then exactly ours at S, and what of it is above the
	// GCP can be rolled back (TestHandoff_PageCopyKeepsNoUncommittedWrite).
	r.pageCopies.Add(1)
	if _, err := r.call(p.peer, &ReplicateReq{Term: term, GCP: gcp, Kind: KindCopyBegin, CopyLCP: m.LCP, CopyID: copyID}); err != nil {
		return err
	}
	after := ""
	for page := 0; ; page++ {
		if h, ok := pageCopyHook.Get(); ok {
			h(r.rc.Self, p.peer, page)
		}
		docs, more, err := r.rc.Shard.DocPage(sess, after, r.t.CopyPageBytes)
		if err != nil {
			return err
		}
		if len(docs) > 0 {
			if _, err := r.call(p.peer, &ReplicateReq{Term: term, Kind: KindCopyDocs, Docs: docs, CopyID: copyID}); err != nil {
				return err
			}
			after = docs[len(docs)-1].ID
		}
		if !more {
			break
		}
	}
	// With the documents go the names of the writes that made them, as of
	// S: the taker then answers for a write as we would (requests.go).
	S, reqLow, names, err := r.rc.Shard.Names(sess)
	if err != nil {
		return err
	}
	above, err := r.rc.Shard.OpsFrom(sess, gcp+1, int(S-gcp), 1<<62)
	if err != nil && !(S == gcp && errors.Is(err, ErrOpsTruncated)) {
		return err
	}
	if S == gcp {
		above = nil
	}
	// A newer primary may have replaced part of our log meanwhile (we are
	// deposed): the pages then mix two histories, and are no copy.
	if r.rc.Shard.Gen() != gen || r.rc.Shard.Meta().KnownTerm != term {
		return errStaleView
	}
	resp, err := r.callT(p.peer, &ReplicateReq{Term: term, GCP: gcp, Kind: KindCopyEnd, CopyLCP: S, Ops: above, CopyID: copyID,
		Names: names, ReqLow: reqLow}, copyFrameTimeout)
	if err != nil {
		return err
	}
	r.copied(p, term, resp.LCP)
	return nil
}

// fileCopy gives the peer a frozen image of the document store as files
// (filecopy.go). The op-log retention floor (p.retain, set by fullCopy)
// is at most the image's LCP, so the peer can catch up from the image.
func (r *Replica) fileCopy(sess *Session, p *pump, term int64) error {
	sh := r.rc.Shard
	giver := "brief-give-" + r.rc.Self + "-" + randomHex(6)
	resp, err := r.callT(p.peer, &ReplicateReq{Term: term, Kind: KindFileBegin, File: giver}, copyFrameTimeout)
	if err != nil {
		return err
	}
	abort := func() {
		r.call(p.peer, &ReplicateReq{Term: term, Kind: KindFileAbort, File: giver})
	}
	// a taker that cannot read this store's records (an older binary:
	// MaxFormat 0) gets pages, which carry sources inline
	if max(resp.MaxFormat, storeFormatInline) < sh.Meta().Format {
		abort()
		return fmt.Errorf("%w: the taker reads store formats up to %d, this store is format %d",
			ErrNoFileCopy, max(resp.MaxFormat, storeFormatInline), sh.Meta().Format)
	}
	img, err := sh.SnapshotDocs(sess, filepath.Join(sh.cfg.Dir, "copy-view-"+randomHex(6)))
	if err != nil {
		abort()
		return err
	}
	info, ok := r.rc.Env.Node(p.peer)
	if !ok {
		img.End(sess)
		abort()
		return ErrUnreachable
	}
	ctx, cancel := context.WithTimeout(context.Background(), storesync.Timeout)
	go func() {
		select {
		case <-r.closed:
			cancel()
		case <-ctx.Done():
		}
	}()
	if debugRepl {
		fmt.Fprintf(os.Stderr, "brief repl %s %v -> %s: file push of image at %d begins\n", r.rc.Self, r.rc.Key, p.peer, img.LCP)
	}
	stalled := make(chan string, 1)
	go r.watchPush(ctx, cancel, p.peer, term, giver, stalled)
	n, err := r.rc.Files.Push(ctx, info, giver, img.View, resp.Path)
	cancel()
	select {
	case why := <-stalled:
		err = fmt.Errorf("brief: file copy push to %s abandoned: %s (pushed err: %v)", p.peer, why, err)
	default:
	}
	if debugRepl {
		fmt.Fprintf(os.Stderr, "brief repl %s %v -> %s: file push sent %d bytes: %v\n", r.rc.Self, r.rc.Key, p.peer, n, err)
	}
	img.End(sess)
	if err != nil {
		abort()
		return fmt.Errorf("brief: file copy push to %s: %w", p.peer, err)
	}
	resp, err = r.callT(p.peer, &ReplicateReq{Term: term, GCP: sh.Meta().GCP, Kind: KindFileEnd, CopyLCP: img.LCP, File: giver}, copyFrameTimeout)
	if err != nil {
		return err
	}
	r.fileCopies.Add(1)
	r.copied(p, term, resp.LCP)
	return nil
}

// watchPush cancels a file-copy push that stops arriving. jsync can lose
// its circuit to the taker and only log it ("no circuit avail"), leaving
// the push to wait out storesync.Timeout (hours). The taker reports what
// it sees in its staging directory (KindFileStatus): if it no longer
// expects this giver, or nothing changed there for CopyStallTimeout
// (calls that fail count as no change), the push is cancelled and the
// copy starts over. It returns when ctx ends.
func (r *Replica) watchPush(ctx context.Context, cancel func(), peer NodeID, term int64, giver string, stalled chan<- string) {
	every := max(r.t.CopyStallTimeout/10, 50*time.Millisecond)
	tick := time.NewTicker(every)
	defer tick.Stop()
	last, since := int64(-2), time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		resp, err := r.callT(peer, &ReplicateReq{Term: term, Kind: KindFileStatus, File: giver}, every)
		switch {
		case err == nil && resp.Activity == -1:
			stalled <- "the taker no longer expects it"
			cancel()
			return
		case err == nil && resp.Activity != last:
			last, since = resp.Activity, time.Now()
		case time.Since(since) >= r.t.CopyStallTimeout:
			stalled <- fmt.Sprintf("nothing arrived for %v", r.t.CopyStallTimeout)
			cancel()
			return
		}
	}
}

// watchFileCopy drops incoming copy gen once its giver has sent nothing
// for twice CopyStallTimeout: a live giver asks after its push every
// CopyStallTimeout/10 (watchPush). One that went away (crashed, deposed)
// would otherwise hold the node's file-copy gate, which admits one copy
// at a time, and the staging directory, until this replica closed.
func (r *Replica) watchFileCopy(gen uint64) {
	idle := 2 * r.t.CopyStallTimeout
	var check func()
	check = func() {
		r.hmu.Lock()
		defer r.hmu.Unlock()
		if r.fileGen != gen || r.fileGiver == "" || r.isClosed() {
			return // ended, or a later copy's
		}
		if wait := idle - time.Since(r.fileSeen); wait > 0 {
			time.AfterFunc(wait, check)
			return
		}
		r.dropFileCopyLocked()
	}
	time.AfterFunc(idle, check)
}

// dropFileCopyLocked abandons an incoming file copy. Caller holds hmu.
func (r *Replica) dropFileCopyLocked() {
	if r.fileStaging != "" {
		DiscardStaging(r.fileStaging)
		r.fileStaging = ""
	}
	r.fileGiver = ""
	if r.fileRelease != nil {
		r.fileRelease()
		r.fileRelease = nil
	}
}

// HandleReplicate is the backup side of the protocol (DETAILED_DESIGN §7.2).
func (r *Replica) HandleReplicate(sess *Session, ctx context.Context, req *ReplicateReq) (*ReplicateResp, error) {
	stamp := r.stampNow()
	resp, err := r.handleReplicate(sess, ctx, req)
	if err != nil {
		return nil, err
	}
	r.takeLease(req, resp, stamp)
	return resp, nil
}

func (r *Replica) handleReplicate(sess *Session, ctx context.Context, req *ReplicateReq) (*ReplicateResp, error) {
	r.hmu.Lock()
	defer r.hmu.Unlock()
	resp, err := r.handleFrame(sess, ctx, req)
	if err != nil {
		return nil, err
	}
	// The frame is taken: its sender may count this replica as following
	// it, for a lease bound from when it sent the frame. So this replica,
	// should it be the next primary, acknowledges nothing until twice
	// that after now (the fence, leases.go). A frame that a newer config
	// overtook while it was handled is refused instead: SetConfig makes
	// the newer term known before it makes this replica a primary, so
	// under mu either the term is known here, or the fence starts now.
	r.mu.Lock()
	defer r.mu.Unlock()
	if known := r.rc.Shard.Meta().KnownTerm; known > req.Term {
		return nil, ErrStaleTerm{Known: known}
	}
	r.lastAccept = time.Now()
	return resp, nil
}

// handleFrame applies one frame. Caller holds hmu.
func (r *Replica) handleFrame(sess *Session, ctx context.Context, req *ReplicateReq) (*ReplicateResp, error) {
	sh := r.rc.Shard
	m := sh.Meta()
	if req.UUID != "" && req.UUID != m.UUID {
		return nil, ErrNoReplica{Shard: req.Shard.String()}
	}
	if req.Term < m.KnownTerm {
		return nil, ErrStaleTerm{Known: m.KnownTerm}
	}
	if req.Term > m.KnownTerm {
		if err := sh.ObserveTerm(sess, req.Term); err != nil {
			return nil, err
		}
		// a primary that sees a newer term is deposed: it stops at once,
		// before this frame can replace ops its writer is waiting on
		// (TestHandoff_PrimaryStepsDownOnNewerTermFrame). The config that
		// deposed it, or a later one, says what it is next.
		r.mu.Lock()
		deposed := r.primary && r.term < req.Term
		if deposed {
			r.stopPrimaryLocked()
			r.broadcastLocked()
		}
		r.mu.Unlock()
		if deposed {
			r.rc.Env.RequestRefresh()
		}
	}
	r.mu.Lock()
	selfPrimary := r.primary && r.term == req.Term
	lost := r.lost
	r.mu.Unlock()
	if selfPrimary {
		return nil, errors.New("brief: two primaries claim the same term")
	}
	if lost {
		return nil, errLostOps
	}
	var err error
	switch req.Kind {
	case KindHello:
		r.mu.Lock()
		behind := !r.selfInSyncLocked()
		fresh := r.rec.Type == "empty_store"
		r.mu.Unlock()
		if behind || fresh {
			r.recPeer(req.Primary, "translog")
		}
		if !behind {
			// already in sync (a new index's replica): nothing to recover
			r.recNote(func(rec *RecoveryRec) { rec.Stage, rec.Stop = "done", time.Now().UnixMilli() })
		}
		// The sender starts over with this replica: a copy by pages it
		// was taking is over, and the next one carries a new id.
		r.copyTo, r.copyOffer = 0, newCopyID()
		return &ReplicateResp{LCP: m.LCP, NeedFrom: sh.ResyncPoint(req.GCP) + 1, Copy: r.copyOffer}, nil
	case KindResync:
		r.copyTo, r.copyOffer = 0, 0 // no copy goes on, or begins, past a resync
		r.recNote(func(rec *RecoveryRec) { rec.Ops += int64(len(req.Ops)); rec.OpsDone += int64(len(req.Ops)) })
		if req.Term == sh.Meta().SyncedTerm {
			err = sh.ApplyReplica(sess, req.Term, req.Ops, req.GCP)
		} else {
			err = sh.Resync(sess, req.Term, req.From, req.Ops, req.GCP)
		}
	case KindAppend:
		if req.Term > sh.Meta().SyncedTerm {
			return nil, ErrNeedSync
		}
		r.recNote(func(rec *RecoveryRec) { rec.Ops += int64(len(req.Ops)); rec.OpsDone += int64(len(req.Ops)) })
		err = sh.ApplyReplica(sess, req.Term, req.Ops, req.GCP)
		if err == nil {
			m := sh.Meta()
			if m.GCP > m.OplogLow+uint64(2*sh.cfg.KeepOps) {
				sh.Truncate(sess, m.GCP)
			}
		}
	case KindFileBegin:
		if r.rc.Files == nil || sh.cfg.Dir == "" {
			return nil, ErrNoFileCopy
		}
		r.dropFileCopyLocked()
		release, err := r.rc.Files.Expect(req.File)
		if err != nil {
			return nil, err
		}
		staging, err := sh.StageDocStore()
		if err != nil {
			release()
			return nil, err
		}
		r.fileStaging, r.fileTerm, r.fileRelease, r.fileGiver = staging, req.Term, release, req.File
		r.fileGen++
		r.fileSeen = time.Now()
		r.watchFileCopy(r.fileGen)
		r.recPeer(req.Primary, "index")
		maxFormat := maxStoreFormat
		if f := testTakerMaxFormat.Load(); f != 0 {
			maxFormat = int(f)
		}
		return &ReplicateResp{LCP: m.LCP, Path: staging, MaxFormat: maxFormat}, nil
	case KindFileStatus:
		if r.fileStaging == "" || r.fileGiver != req.File || r.fileTerm != req.Term {
			return &ReplicateResp{LCP: m.LCP, Activity: -1}, nil
		}
		r.fileSeen = time.Now()
		return &ReplicateResp{LCP: m.LCP, Activity: stagingActivity(r.fileStaging)}, nil
	case KindFileEnd:
		// of the try whose files this replica is taking (File names it),
		// not a late frame of an earlier one: that would install what has
		// arrived so far of the later image
		// (TestFileCopy_LateEndOfEarlierTryIsRefused)
		if r.fileStaging == "" || r.fileTerm != req.Term || r.fileGiver != req.File {
			return nil, errors.New("brief: file copy end without a matching begin")
		}
		staging := r.fileStaging
		r.fileStaging = ""
		r.dropFileCopyLocked() // closes the gate; staging is now ours
		r.dropLease()
		files, size := dirStats(staging)
		lcp, err := sh.InstallDocStore(sess, staging, req.Term, req.GCP, req.CopyLCP)
		if err == nil {
			r.recNote(func(rec *RecoveryRec) {
				rec.Stage, rec.Files, rec.FilesDone, rec.Bytes, rec.BytesDone = "translog", files, files, size, size
			})
		}
		if err != nil {
			return nil, err
		}
		if lcp != req.CopyLCP {
			return nil, fmt.Errorf("brief: file copy image at LCP %d, giver said %d", lcp, req.CopyLCP)
		}
		return &ReplicateResp{LCP: lcp}, nil
	case KindFileAbort:
		if r.fileGiver == req.File && r.fileTerm == req.Term {
			r.dropFileCopyLocked()
		}
		return &ReplicateResp{LCP: m.LCP}, nil
	case KindCopyBegin:
		// Only the copy this replica offered in its last Hello answer: a
		// late frame of an earlier try would empty the store under a
		// later copy, or under one that is done and counted
		// (TestHandoff_PageCopySurvivesStaleBegin).
		if req.CopyID == 0 || req.CopyID != r.copyOffer {
			return nil, errors.New("brief: copy begin without this replica's offer")
		}
		r.copyOffer = 0
		// the store is emptied, then filled page by page: no reads from
		// it, whatever lease this replica still holds (leases.go)
		r.dropLease()
		if err = sh.ResetForCopy(sess); err == nil {
			r.copyTo, r.copyLCP, r.copyID = req.Term, req.CopyLCP, req.CopyID
			r.recPeer(req.Primary, "index")
		}
	case KindCopyDocs:
		if r.copyTo != req.Term || r.copyID != req.CopyID {
			return nil, errors.New("brief: copy pages without a copy in progress")
		}
		err = sh.InstallDocs(sess, req.Docs)
		if err == nil {
			var n int64
			for _, d := range req.Docs {
				n += int64(len(d.Source))
			}
			r.recNote(func(rec *RecoveryRec) { rec.Bytes += n; rec.BytesDone += n })
		}
	case KindCopyEnd:
		// the copy ends at the giver's LCP after its last page, at or
		// above the one it began at
		if r.copyTo != req.Term || r.copyID != req.CopyID || req.CopyLCP < r.copyLCP {
			return nil, errors.New("brief: copy end without a matching copy")
		}
		err = sh.FinishCopy(sess, req.CopyLCP, req.GCP, req.Term, req.Ops, req.Names, req.ReqLow)
		r.copyTo = 0
		if err == nil {
			r.recNote(func(rec *RecoveryRec) {
				rec.Stage = "translog"
				rec.Ops += int64(len(req.Ops))
				rec.OpsDone += int64(len(req.Ops))
			})
		}
	default:
		return nil, errors.New("brief: unknown replication frame")
	}
	if err != nil {
		return nil, err
	}
	return &ReplicateResp{LCP: sh.Meta().LCP}, nil
}

func (r *Replica) Status() ReplicaStatus {
	m := r.rc.Shard.Meta()
	n, _ := r.rc.Shard.DocCount()
	r.mu.Lock()
	defer r.mu.Unlock()
	st := ReplicaStatus{Node: r.rc.Self, Shard: r.rc.Key.String(), Role: "backup", LCP: m.LCP, GCP: m.GCP, Indexed: r.rc.Shard.Indexed(),
		OplogLow: m.OplogLow, Term: m.KnownTerm, Docs: n, FileCopies: r.fileCopies.Load(), PageCopies: r.pageCopies.Load()}
	st.CopyFallback, _ = r.copyFallback.Load().(string)
	rec := r.rec
	st.Recovery = &rec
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

// ServesReads reports whether this replica may answer reads: its latest
// known config lists it as in sync, and it is the primary with read
// authority, or a backup holding a read lease (leases.go).
func (r *Replica) ServesReads() bool {
	leaseOK := r.rc.Env.LeaseValid()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cfg == nil || !r.cfg.IsInSync(r.rc.Self) {
		return false
	}
	now := time.Now()
	if r.primary && r.cfg.Primary == r.rc.Self {
		return leaseOK && r.authorityLocked(now)
	}
	return now.Before(r.readUntil)
}

// ServesPrimaryReads is nil if this replica may take a realtime get: it
// is the primary of its current config and holds a valid membership
// lease. That alone does not let it answer: a deposed primary whose view
// has not caught up passes. ReadCommitted answers only with read
// authority (serveReads).
func (r *Replica) ServesPrimaryReads() error {
	r.mu.Lock()
	ok := r.primary && r.cfg != nil && r.cfg.Primary == r.rc.Self
	hint := ""
	if r.cfg != nil && r.cfg.Primary != r.rc.Self {
		hint = r.cfg.Primary
	}
	r.mu.Unlock()
	if !ok || !r.rc.Env.LeaseValid() {
		return ErrNotPrimary{Primary: hint}
	}
	return nil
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
		r.hmu.Lock()
		r.dropFileCopyLocked()
		r.hmu.Unlock()
	})
}
