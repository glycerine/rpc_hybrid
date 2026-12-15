package brief

// Snapshots and restore (sub-system 16, DETAILED_DESIGN §21).
//
// A shard snapshot is the shard's documents as of one sequence number S
// (the primary's LCP when the session opens), read in pages by the
// coordinating node and stored as content-addressed chunks in an `fs`
// repository. Restore makes a fresh index from the snapshot's metadata and
// loads the docs through the ordinary bulk path.

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ---------------- the shard side: snapshot sessions ----------------

// errSnapSessionLost fails a shard snapshot: the session expired, or the
// shard changed under it (new store, new term, truncated log).
var errSnapSessionLost = errors.New("brief: snapshot session lost")

type snapSession struct {
	n      *Node
	key    ShardKey
	uuid   string
	seq    uint64 // S: every op <= seq, none above
	gen    uint64
	term   int64
	expiry time.Time
}

var snapSessions = struct {
	sync.Mutex
	m map[string]*snapSession
}{m: map[string]*snapSession{}}

// snapSessionTTL: a session unused this long is dropped with its op-log pin.
var snapSessionTTL = time.Minute

func init() { nodeRPCHooks["snapshot_shard"] = handleSnapShard }

func sweepSnapSessions() {
	now := time.Now()
	snapSessions.Lock()
	var dead []*snapSession
	var ids []string
	for id, s := range snapSessions.m {
		if now.After(s.expiry) {
			dead = append(dead, s)
			ids = append(ids, id)
			delete(snapSessions.m, id)
		}
	}
	snapSessions.Unlock()
	for i, s := range dead {
		if lr := s.n.local(s.key); lr != nil {
			lr.sh.UnpinOps(ids[i])
		}
	}
}

func handleSnapShard(ctx context.Context, sess *Session, n *Node, from NodeID, req []byte) ([]byte, error) {
	var q SnapShardRPC
	if err := decode(req, &q); err != nil {
		return nil, err
	}
	sweepSnapSessions()
	lr := n.local(q.Shard)
	if lr == nil {
		return nil, ErrNoReplica{Shard: q.Shard.String()}
	}
	switch q.Op {
	case SnapOpen:
		// only a primary with read authority (leases.go): a deposed one
		// that has not heard of it lacks what the new primary acknowledged
		term, prim := lr.rep.currentTerm()
		if !prim || !lr.rep.ServesReads() {
			return nil, ErrNotPrimary{}
		}
		id := "snap-" + randomHex(12)
		lr.sh.PinOps(id, lr.sh.Meta().GCP) // ops above the GCP stay; S >= GCP
		s := &snapSession{n: n, key: q.Shard, uuid: lr.uuid, seq: lr.sh.Meta().LCP, gen: lr.sh.Gen(), term: term,
			expiry: time.Now().Add(snapSessionTTL)}
		if t2, p2 := lr.rep.currentTerm(); t2 != term || !p2 {
			lr.sh.UnpinOps(id)
			return nil, ErrNotPrimary{}
		}
		snapSessions.Lock()
		snapSessions.m[id] = s
		snapSessions.Unlock()
		time.AfterFunc(snapSessionTTL+time.Second, sweepSnapSessions)
		return encode(&SnapShardResp{Session: id, Seq: s.seq, UUID: s.uuid})
	case SnapPage:
		snapSessions.Lock()
		s := snapSessions.m[q.Session]
		if s != nil {
			s.expiry = time.Now().Add(snapSessionTTL)
		}
		snapSessions.Unlock()
		if s == nil || s.n != n || s.key != q.Shard {
			return nil, errSnapSessionLost
		}
		resp, err := snapPage(sess, lr, s, q.After, q.MaxBytes)
		if err != nil {
			return nil, err
		}
		return encode(resp)
	case SnapClose:
		snapSessions.Lock()
		s := snapSessions.m[q.Session]
		delete(snapSessions.m, q.Session)
		snapSessions.Unlock()
		if s != nil {
			lr.sh.UnpinOps(q.Session)
		}
		return encode(&SnapShardResp{Session: q.Session})
	}
	return nil, fmt.Errorf("%w: snapshot_shard op %d", ErrInvalid, q.Op)
}

// snapPage is the page of docs after `after`, as of the session's S: read
// the current docs, THEN the ops above S (TLA+ BriefSnapshot: reading the
// ops first is the OpsBeforePage bug). In the page's id range, a doc an op
// above S touched is replaced by the before-image of its earliest such op.
func snapPage(sess *Session, lr *localReplica, s *snapSession, after string, maxBytes int) (*SnapShardResp, error) {
	if maxBytes <= 0 {
		maxBytes = 4 << 20
	}
	docs, more, err := lr.sh.DocPage(sess, after, maxBytes)
	if err != nil {
		return nil, err
	}
	if h, ok := snapBetweenReads.Get(); ok {
		h(s.key)
	}
	first := map[string]*DocRec{}
	touched := map[string]bool{}
	from := s.seq + 1
	for {
		ops, err := lr.sh.OpsFrom(sess, from, 4096, 8<<20)
		if errors.Is(err, ErrOpsTruncated) {
			if lr.sh.Meta().LCP < from {
				break
			}
			return nil, fmt.Errorf("%w: op log truncated above the snapshot point", errSnapSessionLost)
		}
		if err != nil {
			return nil, err
		}
		if len(ops) == 0 {
			break
		}
		for i := range ops {
			op := &ops[i]
			if !touched[op.DocID] {
				touched[op.DocID] = true
				first[op.DocID] = op.Prev
			}
		}
		from = ops[len(ops)-1].Seq + 1
	}
	// the store must still be the one the session opened on, with nothing
	// rolled back (TLA+ NoGenCheck: a rollback between the reads leaks into
	// the page). A Resync or a full copy moves the generation; a term bump
	// with the same primary (an in-sync change) rolls nothing back, so it
	// keeps the session (TestSnapshot_BackupLossMidSnapshotStillSucceeds).
	if _, p := lr.rep.currentTerm(); lr.uuid != s.uuid || lr.sh.Gen() != s.gen || !p {
		return nil, fmt.Errorf("%w: the shard changed (store replaced or rolled back, or no longer primary)", errSnapSessionLost)
	}
	last := ""
	if more && len(docs) > 0 {
		last = docs[len(docs)-1].ID
	}
	inRange := func(id string) bool { return id > after && (!more || id <= last) }
	var out []DocRec
	for _, d := range docs {
		if touched[d.ID] {
			continue
		}
		if d.Seq > s.seq {
			return nil, fmt.Errorf("%w: doc %q at seq %d above the point %d without an op", errSnapSessionLost, d.ID, d.Seq, s.seq)
		}
		out = append(out, d)
	}
	for id := range touched {
		if p := first[id]; p != nil && inRange(id) {
			d := *p
			d.ID = id
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return &SnapShardResp{Seq: s.seq, Docs: out, More: more, Last: last}, nil
}

// ---------------- repository ----------------

const (
	snapRepoPrefix = "snapshot_repo/"
	snapRunningKey = "snapshot/running"
)

type snapRepo struct {
	Type     string            `json:"type"`
	Settings map[string]string `json:"settings"`
}

func (r *snapRepo) location() string { return r.Settings["location"] }

// snapListEntry is one snapshot in the repository's index.json.
type snapListEntry struct {
	Name  string `json:"name"`
	UUID  string `json:"uuid"`
	State string `json:"state"`
}

type snapIndexFile struct {
	Generation int64           `json:"generation"`
	Snapshots  []snapListEntry `json:"snapshots"`
}

type snapFailure struct {
	Index     string `json:"index"`
	IndexUUID string `json:"index_uuid"`
	ShardID   int    `json:"shard_id"`
	Reason    string `json:"reason"`
	NodeID    string `json:"node_id,omitempty"`
	Status    string `json:"status"`
}

type snapShard struct {
	Shard   int      `json:"shard"`
	State   string   `json:"state"` // SUCCESS | FAILED
	Seq     uint64   `json:"seq"`   // the point S
	Docs    int64    `json:"docs"`
	Bytes   int64    `json:"bytes"`
	Blobs   []string `json:"blobs"`
	Node    string   `json:"node,omitempty"`
	Failure string   `json:"failure,omitempty"`
	// chunks this snapshot wrote (the rest were already in the repository)
	NewFiles int64 `json:"new_files"`
	NewBytes int64 `json:"new_bytes"`
}

type snapIndex struct {
	Name    string          `json:"name"`
	UUID    string          `json:"uuid"`
	Shards  int             `json:"shards"`
	Mapping json.RawMessage `json:"mapping,omitempty"` // bleve
	ES      json.RawMessage `json:"es,omitempty"`      // esIndexDef
	Aliases map[string]any  `json:"aliases,omitempty"`
	Shard   []*snapShard    `json:"shard"`
}

// snapInfo is snap-<uuid>.json.
type snapInfo struct {
	Name               string                `json:"name"`
	UUID               string                `json:"uuid"`
	State              string                `json:"state"`
	Reason             string                `json:"reason,omitempty"`
	Start              int64                 `json:"start_ms"`
	End                int64                 `json:"end_ms"`
	IncludeGlobalState bool                  `json:"include_global_state"`
	Partial            bool                  `json:"partial"`
	Indices            []string              `json:"indices"`
	Failures           []snapFailure         `json:"failures"`
	Total              int                   `json:"total_shards"`
	Failed             int                   `json:"failed_shards"`
	Successful         int                   `json:"successful_shards"`
	Index              map[string]*snapIndex `json:"index"`
	// Global is the cluster's global metadata at finalization, when
	// IncludeGlobalState (nil in snapshots written before it was kept).
	Global *snapGlobal `json:"global,omitempty"`
}

// snapGlobal is the global state a snapshot keeps: OpenSearch's
// Metadata.persistentSettings, templates and customs, as Brief stores
// them in TableES. Each map is the kind's whole content (empty when there
// were none), because restore replaces a custom wholesale.
type snapGlobal struct {
	Persistent map[string]string `json:"persistent"`
	// TableES prefix ("template/", "index_template/", ...) -> name -> body
	Kinds map[string]map[string]json.RawMessage `json:"kinds"`
}

func repoMissing(name string) *esError {
	return esErr(404, "repository_missing_exception", "[%s] missing", name)
}

func snapMissing(repo, snap string) *esError {
	return esErr(404, "snapshot_missing_exception", "[%s:%s] is missing", repo, snap)
}

func snapConcurrent(repo, snap string) *esError {
	return esErr(409, "concurrent_snapshot_execution_exception",
		"[%s:%s] Cannot start another operation, already running [1] operations and the current limit for concurrent snapshot operations is set to [1]", repo, snap)
}

func snapRestoreErr(status int, repo, snap, uuid, format string, args ...any) *esError {
	return esErr(status, "snapshot_restore_exception", "[%s:%s/%s] %s", repo, snap, uuid, fmt.Sprintf(format, args...))
}

func (a *esAPI) loadRepo(ctx context.Context, name string) (*snapRepo, error) {
	b, _, err := a.esGetRaw(ctx, snapRepoPrefix+name)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, repoMissing(name)
	}
	r := &snapRepo{}
	if err := json.Unmarshal(b, r); err != nil {
		return nil, err
	}
	return r, nil
}

// verifyLocation makes the directory and writes and removes a probe file.
func verifyLocation(repo, dir string) error {
	if err := os.MkdirAll(filepath.Join(dir, "blobs"), 0o755); err != nil {
		return esErr(500, "repository_verification_exception", "[%s] path is not accessible on the node: %v", repo, err)
	}
	p := filepath.Join(dir, "tests-"+randomHex(8))
	if err := os.WriteFile(p, []byte(repo), 0o644); err != nil {
		return esErr(500, "repository_verification_exception", "[%s] store location [%s] is not accessible on the node: %v", repo, dir, err)
	}
	os.Remove(p)
	return nil
}

// writeAtomic writes a file by temp + rename.
func writeAtomic(path string, b []byte) error {
	tmp := path + ".tmp-" + randomHex(6)
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

func readRepoIndex(dir string) (*snapIndexFile, error) {
	f := &snapIndexFile{}
	b, err := os.ReadFile(filepath.Join(dir, "index.json"))
	if errors.Is(err, os.ErrNotExist) {
		return f, nil
	}
	if err != nil {
		return nil, err
	}
	return f, json.Unmarshal(b, f)
}

func writeRepoIndex(dir string, f *snapIndexFile) error {
	f.Generation++
	b, err := json.MarshalIndent(f, "", " ")
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(dir, "index.json"), b)
}

func snapInfoPath(dir, uuid string) string { return filepath.Join(dir, "snap-"+uuid+".json") }

func readSnapInfo(dir, uuid string) (*snapInfo, error) {
	b, err := os.ReadFile(snapInfoPath(dir, uuid))
	if err != nil {
		return nil, err
	}
	si := &snapInfo{}
	return si, json.Unmarshal(b, si)
}

func writeSnapInfo(dir string, si *snapInfo) error {
	b, err := json.MarshalIndent(si, "", " ")
	if err != nil {
		return err
	}
	return writeAtomic(snapInfoPath(dir, si.UUID), b)
}

// ---------------- chunks ----------------

// snapDoc is one line of a chunk.
type snapDoc struct {
	ID      string          `json:"id"`
	Seq     uint64          `json:"seq"`
	Term    int64           `json:"term"`
	Version int64           `json:"version"`
	Source  json.RawMessage `json:"source"`
}

// snapChunkMax bounds a chunk's uncompressed size; snapChunkCut makes the
// content-defined boundaries (a chunk ends after a doc whose id hash is 0
// mod snapChunkCut).
var (
	snapChunkMax = 4 << 20
	snapChunkCut = uint64(64)
)

func blobPath(dir, h string) string { return filepath.Join(dir, "blobs", h[:2], h) }

type snapChunker struct {
	dir     string
	buf     bytes.Buffer
	sh      *snapShard
	pending int
}

func (c *snapChunker) add(d DocRec) error {
	src := json.RawMessage(d.Source)
	if !json.Valid(src) {
		b, _ := json.Marshal(string(d.Source))
		src = b
	}
	line, err := json.Marshal(snapDoc{ID: d.ID, Seq: d.Seq, Term: d.Term, Version: d.Version, Source: src})
	if err != nil {
		return err
	}
	c.buf.Write(line)
	c.buf.WriteByte('\n')
	c.pending++
	c.sh.Docs++
	h := fnv.New64a()
	h.Write([]byte(d.ID))
	if h.Sum64()%snapChunkCut == 0 || c.buf.Len() >= snapChunkMax {
		return c.flush()
	}
	return nil
}

func (c *snapChunker) flush() error {
	if c.pending == 0 {
		return nil
	}
	var z bytes.Buffer
	zw := gzip.NewWriter(&z)
	zw.Write(c.buf.Bytes())
	if err := zw.Close(); err != nil {
		return err
	}
	c.buf.Reset()
	c.pending = 0
	sum := sha256.Sum256(z.Bytes())
	h := hex.EncodeToString(sum[:])
	c.sh.Blobs = append(c.sh.Blobs, h)
	c.sh.Bytes += int64(z.Len())
	p := blobPath(c.dir, h)
	if _, err := os.Stat(p); err == nil {
		return nil // already in the repository: incremental
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	if err := writeAtomic(p, z.Bytes()); err != nil {
		return err
	}
	c.sh.NewFiles++
	c.sh.NewBytes += int64(z.Len())
	return nil
}

func readBlob(dir, h string) ([]snapDoc, error) {
	b, err := os.ReadFile(blobPath(dir, h))
	if err != nil {
		return nil, err
	}
	if sum := sha256.Sum256(b); hex.EncodeToString(sum[:]) != h {
		return nil, fmt.Errorf("brief: snapshot blob %s is corrupt", h)
	}
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		return nil, err
	}
	var out []snapDoc
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 1<<20), 1<<30)
	for sc.Scan() {
		var d snapDoc
		if err := json.Unmarshal(sc.Bytes(), &d); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, sc.Err()
}

// ---------------- the operation lock ----------------

// snapRunning is the control-plane record of the one snapshot operation
// running in the cluster.
type snapRunning struct {
	Op                 string            `json:"op"` // snapshot | delete
	Repo               string            `json:"repo"`
	Snapshot           string            `json:"snapshot"`
	UUID               string            `json:"uuid"`
	Node               string            `json:"node"`
	Start              int64             `json:"start_ms"`
	Indices            []string          `json:"indices,omitempty"`
	IncludeGlobalState bool              `json:"include_global_state"`
	Shards             map[string]string `json:"shards,omitempty"` // "index/n" -> INIT | SUCCESS | FAILED
}

// snapLocal: operations this process is running, by uuid.
var snapLocal sync.Map

func (a *esAPI) snapOwnerAlive(r *snapRunning) bool {
	if r.Node == a.n.ID() {
		_, ok := snapLocal.Load(r.UUID)
		return ok
	}
	return a.n.cfg.Membership.Live()[r.Node]
}

func (a *esAPI) loadRunning(ctx context.Context) (*snapRunning, error) {
	b, _, err := a.esGetRaw(ctx, snapRunningKey)
	if err != nil || b == nil {
		return nil, err
	}
	r := &snapRunning{}
	return r, json.Unmarshal(b, r)
}

// snapLock takes the operation lock for rec, taking over a stale one.
func (a *esAPI) snapLock(ctx context.Context, rec *snapRunning) error {
	var stale *snapRunning
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	err = a.esUpdate(ctx, snapRunningKey, func(cur []byte) ([]byte, error) {
		stale = nil
		if cur != nil {
			r := &snapRunning{}
			if json.Unmarshal(cur, r) == nil && a.snapOwnerAlive(r) {
				return nil, snapConcurrent(rec.Repo, rec.Snapshot)
			}
			stale = r
		}
		return b, nil
	})
	if err != nil {
		return err
	}
	snapLocal.Store(rec.UUID, true)
	if stale != nil {
		a.finalizeStale(ctx, stale)
	}
	return nil
}

func (a *esAPI) snapUnlock(ctx context.Context, uuid string) {
	a.esUpdate(ctx, snapRunningKey, func(cur []byte) ([]byte, error) {
		r := &snapRunning{}
		if cur == nil || json.Unmarshal(cur, r) != nil || r.UUID != uuid {
			return cur, nil
		}
		return nil, nil
	})
	snapLocal.Delete(uuid)
}

// finalizeStale records a snapshot whose coordinating node died as FAILED.
func (a *esAPI) finalizeStale(ctx context.Context, r *snapRunning) {
	if r.Op != "snapshot" {
		return
	}
	repo, err := a.loadRepo(ctx, r.Repo)
	if err != nil {
		return
	}
	dir := repo.location()
	idx, err := readRepoIndex(dir)
	if err != nil {
		return
	}
	for _, e := range idx.Snapshots {
		if e.UUID == r.UUID {
			return // finalized before the node died
		}
	}
	si := &snapInfo{Name: r.Snapshot, UUID: r.UUID, State: "FAILED", Reason: fmt.Sprintf("node [%s] left while the snapshot was running", r.Node),
		Start: r.Start, End: time.Now().UnixMilli(), IncludeGlobalState: r.IncludeGlobalState, Indices: r.Indices,
		Failures: []snapFailure{}, Index: map[string]*snapIndex{}}
	for k, st := range r.Shards {
		si.Total++
		if st == "SUCCESS" {
			si.Successful++
			continue
		}
		si.Failed++
		ix, sh, _ := strings.Cut(k, "/")
		n, _ := strconv.Atoi(sh)
		si.Failures = append(si.Failures, snapFailure{Index: ix, IndexUUID: ix, ShardID: n, Reason: si.Reason, NodeID: r.Node, Status: "INTERNAL_SERVER_ERROR"})
	}
	if writeSnapInfo(dir, si) != nil {
		return
	}
	idx.Snapshots = append(idx.Snapshots, snapListEntry{Name: si.Name, UUID: si.UUID, State: si.State})
	writeRepoIndex(dir, idx)
}

// ---------------- taking a snapshot ----------------

// testHook holds a function tests install while the code that calls it
// may run on other goroutines (a plain global func races).
type testHook[F any] struct{ p atomic.Pointer[F] }

// Set installs f (use Clear to remove the hook: a nil func in an
// interface is not == nil, so Set cannot tell).
func (h *testHook[F]) Set(f F) { h.p.Store(&f) }

// Clear removes the hook.
func (h *testHook[F]) Clear() { h.p.Store(nil) }

// Get returns the hook and whether one is set.
func (h *testHook[F]) Get() (F, bool) {
	if p := h.p.Load(); p != nil {
		return *p, true
	}
	var zero F
	return zero, false
}

// Test hooks: snapPageHook runs on the coordinator before each page call;
// snapPageBytes is the page size asked of the primary. Atomics: tests set
// them while page work may still run on other goroutines.
var (
	snapPageHook testHook[func(k ShardKey, page int, node NodeID)]
	// snapBetweenReads runs on the primary between a page's doc read and
	// its op-log read (the window TLA+ OpsBeforePage is about)
	snapBetweenReads testHook[func(k ShardKey)]
	snapPageBytesV   atomic.Int64
	snapParallel     = 4
)

func init() { snapPageBytesV.Store(4 << 20) }

var invalidSnapChars = `\/*?"<>| ,#`

func validSnapName(repo, name string) *esError {
	bad := func(why string) *esError {
		return esErr(400, "invalid_snapshot_name_exception", "[%s:%s] Invalid snapshot name [%s], %s", repo, name, name, why)
	}
	switch {
	case name == "":
		return bad("cannot be empty")
	case strings.ContainsAny(name, " \t\n"):
		return bad("must not contain whitespace")
	case strings.Contains(name, ","):
		return bad("must not contain ','")
	case strings.Contains(name, "#"):
		return bad("must not contain '#'")
	case strings.HasPrefix(name, "_"):
		return bad("must not start with '_'")
	case strings.ToLower(name) != name:
		return bad("must be lowercase")
	case strings.ContainsAny(name, invalidSnapChars):
		return bad(`must not contain the following characters [\, /, *, ?, ", <, >, |,  , ,]`)
	}
	return nil
}

type snapCreateReq struct {
	repo, name         string
	indices            string
	ignoreUnavailable  bool
	includeGlobalState bool
	partial            bool
}

// listOrString reads an ES "indices" value: "a,b" or ["a","b"].
func listOrString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []any:
		var parts []string
		for _, e := range x {
			parts = append(parts, scalarString(e))
		}
		return strings.Join(parts, ",")
	}
	return ""
}

// startSnapshot validates, takes the lock and returns the run to do.
func (a *esAPI) startSnapshot(ctx context.Context, r *snapCreateReq) (*snapInfo, *snapRepo, error) {
	repo, err := a.loadRepo(ctx, r.repo)
	if err != nil {
		return nil, nil, err
	}
	if e := validSnapName(r.repo, r.name); e != nil {
		return nil, nil, e
	}
	dir := repo.location()
	idx, err := readRepoIndex(dir)
	if err != nil {
		return nil, nil, err
	}
	for _, e := range idx.Snapshots {
		if e.Name == r.name {
			return nil, nil, esErr(400, "invalid_snapshot_name_exception", "[%s:%s] Invalid snapshot name [%s], snapshot with the same name already exists", r.repo, r.name, r.name)
		}
	}
	st, err := a.state(ctx)
	if err != nil {
		return nil, nil, err
	}
	expr := r.indices
	if expr == "" {
		expr = "_all"
	}
	names, err := st.resolve(expr, resolveOpts{ignoreUnavailable: r.ignoreUnavailable, allowNoIndices: true, open: true, hidden: true})
	if err != nil {
		return nil, nil, err
	}
	si := &snapInfo{Name: r.name, UUID: esAutoID(), State: "IN_PROGRESS", Start: time.Now().UnixMilli(),
		IncludeGlobalState: r.includeGlobalState, Partial: r.partial, Indices: names, Failures: []snapFailure{},
		Index: map[string]*snapIndex{}}
	v := a.n.curView()
	var missing []string
	shards := map[string]string{}
	for _, name := range names {
		m := st.indices[name]
		ix := &snapIndex{Name: name, UUID: m.UUID, Shards: m.Shards, Aliases: a.aliasesOf(st, name)}
		if len(m.Mapping) > 0 {
			ix.Mapping = json.RawMessage(m.Mapping)
		}
		if len(m.ES) > 0 {
			ix.ES = json.RawMessage(m.ES)
		}
		for s := 0; s < m.Shards; s++ {
			ix.Shard = append(ix.Shard, &snapShard{Shard: s, State: "INIT"})
			shards[fmt.Sprintf("%s/%d", name, s)] = "INIT"
			if p, err := primaryOf(v, ShardKey{name, s}); err != nil || p == "" || !a.n.cfg.Membership.Live()[p] {
				if !slices.Contains(missing, name) {
					missing = append(missing, name)
				}
			}
		}
		si.Index[name] = ix
	}
	if len(missing) > 0 && !r.partial {
		return nil, nil, esErr(500, "snapshot_exception", "[%s:%s/%s] Indices don't have primary shards [%s]", r.repo, r.name, si.UUID, strings.Join(missing, ", "))
	}
	rec := &snapRunning{Op: "snapshot", Repo: r.repo, Snapshot: r.name, UUID: si.UUID, Node: a.n.ID(), Start: si.Start,
		Indices: names, IncludeGlobalState: r.includeGlobalState, Shards: shards}
	if err := a.snapLock(ctx, rec); err != nil {
		return nil, nil, err
	}
	// re-read under the lock: a snapshot of the same name may have finished meanwhile
	if idx, err = readRepoIndex(dir); err == nil {
		for _, e := range idx.Snapshots {
			if e.Name == r.name {
				a.snapUnlock(ctx, si.UUID)
				return nil, nil, esErr(400, "invalid_snapshot_name_exception", "[%s:%s] Invalid snapshot name [%s], snapshot with the same name already exists", r.repo, r.name, r.name)
			}
		}
	}
	return si, repo, nil
}

// runSnapshot captures every shard, then finalizes and releases the lock.
func (a *esAPI) runSnapshot(ctx context.Context, repoName string, repo *snapRepo, si *snapInfo) {
	dir := repo.location()
	type job struct {
		ix *snapIndex
		sh *snapShard
	}
	var jobs []job
	for _, name := range si.Indices {
		ix := si.Index[name]
		for _, sh := range ix.Shard {
			jobs = append(jobs, job{ix, sh})
		}
	}
	sem := make(chan struct{}, max(1, snapParallel))
	var wg sync.WaitGroup
	for _, j := range jobs {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			a.snapshotShard(ctx, dir, j.ix, j.sh)
			k := fmt.Sprintf("%s/%d", j.ix.Name, j.sh.Shard)
			state := j.sh.State
			a.esUpdate(ctx, snapRunningKey, func(cur []byte) ([]byte, error) {
				r := &snapRunning{}
				if cur == nil || json.Unmarshal(cur, r) != nil || r.UUID != si.UUID {
					return cur, nil
				}
				r.Shards[k] = state
				return json.Marshal(r)
			})
		}()
	}
	wg.Wait()
	si.End = time.Now().UnixMilli()
	for _, name := range si.Indices {
		ix := si.Index[name]
		for _, sh := range ix.Shard {
			si.Total++
			if sh.State == "SUCCESS" {
				si.Successful++
				continue
			}
			si.Failed++
			si.Failures = append(si.Failures, snapFailure{Index: ix.Name, IndexUUID: ix.UUID, ShardID: sh.Shard, Reason: sh.Failure,
				NodeID: sh.Node, Status: "INTERNAL_SERVER_ERROR"})
		}
	}
	si.State = "SUCCESS"
	if si.Failed > 0 {
		si.State = "PARTIAL"
	}
	var err error
	if si.IncludeGlobalState {
		// OpenSearch writes the global metadata of the cluster state the
		// snapshot is finalized in
		if si.Global, err = a.captureGlobalState(ctx); err != nil {
			si.State, si.Reason, si.Global = "FAILED", "failed to read the global state: "+err.Error(), nil
		}
	}
	err = writeSnapInfo(dir, si)
	if err == nil {
		var idx *snapIndexFile
		if idx, err = readRepoIndex(dir); err == nil {
			idx.Snapshots = append(idx.Snapshots, snapListEntry{Name: si.Name, UUID: si.UUID, State: si.State})
			err = writeRepoIndex(dir, idx)
		}
	}
	if err != nil {
		si.State, si.Reason = "FAILED", err.Error()
	}
	a.snapUnlock(context.Background(), si.UUID)
}

// snapshotShard reads one shard as of its point from its primary into
// chunks. A failure marks the shard FAILED (not retried, as in ES).
func (a *esAPI) snapshotShard(ctx context.Context, dir string, ix *snapIndex, sh *snapShard) {
	k := ShardKey{ix.Name, sh.Shard}
	fail := func(err error) {
		sh.State, sh.Failure, sh.Blobs = "FAILED", err.Error(), nil
	}
	var open SnapShardResp
	var node NodeID
	octx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err := a.n.withRetry(octx, func(v *view) error {
		p, err := primaryOf(v, k)
		if err != nil {
			return err
		}
		node = p
		return a.n.call(octx, p, "snapshot_shard", &SnapShardRPC{Shard: k, Op: SnapOpen}, &open)
	})
	cancel()
	sh.Node = node
	if err != nil {
		fail(err)
		return
	}
	if open.UUID != ix.UUID {
		fail(fmt.Errorf("brief: shard %s is now of index uuid %s, not %s", k, open.UUID, ix.UUID))
		return
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		var out SnapShardResp
		a.n.call(cctx, node, "snapshot_shard", &SnapShardRPC{Shard: k, Op: SnapClose, Session: open.Session}, &out)
		cancel()
	}()
	sh.Seq = open.Seq
	c := &snapChunker{dir: dir, sh: sh}
	after := ""
	for page := 0; ; page++ {
		if h, ok := snapPageHook.Get(); ok {
			h(k, page, node)
		}
		var pr SnapShardResp
		pctx, cancel := context.WithTimeout(ctx, time.Minute)
		err := a.n.call(pctx, node, "snapshot_shard", &SnapShardRPC{Shard: k, Op: SnapPage, Session: open.Session, After: after, MaxBytes: int(snapPageBytesV.Load())}, &pr)
		cancel()
		if err != nil {
			fail(err)
			return
		}
		for _, d := range pr.Docs {
			if err := c.add(d); err != nil {
				fail(err)
				return
			}
		}
		if !pr.More {
			break
		}
		after = pr.Last
	}
	if err := c.flush(); err != nil {
		fail(err)
		return
	}
	sh.State = "SUCCESS"
}

// ---------------- reading snapshots ----------------

// repoSnapshots lists the finalized snapshots of a repository.
func repoSnapshots(dir string) ([]*snapInfo, error) {
	idx, err := readRepoIndex(dir)
	if err != nil {
		return nil, err
	}
	var out []*snapInfo
	for _, e := range idx.Snapshots {
		si, err := readSnapInfo(dir, e.UUID)
		if err != nil {
			return nil, err
		}
		out = append(out, si)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Start < out[j].Start })
	return out, nil
}

// runningInfo renders the running record as an IN_PROGRESS snapshot.
func runningInfo(r *snapRunning) *snapInfo {
	si := &snapInfo{Name: r.Snapshot, UUID: r.UUID, State: "IN_PROGRESS", Start: r.Start, IncludeGlobalState: r.IncludeGlobalState,
		Indices: r.Indices, Failures: []snapFailure{}}
	for _, st := range r.Shards {
		si.Total++
		switch st {
		case "SUCCESS":
			si.Successful++
		case "FAILED":
			si.Failed++
		}
	}
	return si
}

func (a *esAPI) findSnapshot(ctx context.Context, repoName, name string) (*snapRepo, *snapInfo, error) {
	repo, err := a.loadRepo(ctx, repoName)
	if err != nil {
		return nil, nil, err
	}
	all, err := repoSnapshots(repo.location())
	if err != nil {
		return nil, nil, err
	}
	for _, si := range all {
		if si.Name == name {
			return repo, si, nil
		}
	}
	return repo, nil, snapMissing(repoName, name)
}

// ---------------- deleting ----------------

func (a *esAPI) deleteSnapshots(ctx context.Context, repoName string, names []string) error {
	repo, err := a.loadRepo(ctx, repoName)
	if err != nil {
		return err
	}
	dir := repo.location()
	uuid := esAutoID()
	if err := a.snapLock(ctx, &snapRunning{Op: "delete", Repo: repoName, Snapshot: strings.Join(names, ","), UUID: uuid,
		Node: a.n.ID(), Start: time.Now().UnixMilli()}); err != nil {
		return err
	}
	defer a.snapUnlock(context.Background(), uuid)
	idx, err := readRepoIndex(dir)
	if err != nil {
		return err
	}
	drop := map[string]bool{}
	for _, n := range names {
		found := false
		for _, e := range idx.Snapshots {
			if esGlob(n, e.Name) || n == "_all" {
				drop[e.UUID] = true
				found = true
			}
		}
		if !found && !strings.Contains(n, "*") && n != "_all" {
			return snapMissing(repoName, n)
		}
	}
	var keep []snapListEntry
	for _, e := range idx.Snapshots {
		if !drop[e.UUID] {
			keep = append(keep, e)
		}
	}
	idx.Snapshots = keep
	if err := writeRepoIndex(dir, idx); err != nil {
		return err
	}
	for u := range drop {
		os.Remove(snapInfoPath(dir, u))
	}
	return sweepRepo(dir, idx)
}

// sweepRepo removes every blob and snap file no listed snapshot needs.
// Only the lock holder runs it, so no snapshot is writing blobs meanwhile.
func sweepRepo(dir string, idx *snapIndexFile) error {
	live := map[string]bool{}
	files := map[string]bool{}
	for _, e := range idx.Snapshots {
		files["snap-"+e.UUID+".json"] = true
		si, err := readSnapInfo(dir, e.UUID)
		if err != nil {
			return err // never sweep on a partial view
		}
		for _, ix := range si.Index {
			for _, sh := range ix.Shard {
				for _, h := range sh.Blobs {
					live[h] = true
				}
			}
		}
	}
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), "snap-") && !files[e.Name()] {
			os.Remove(filepath.Join(dir, e.Name()))
		}
	}
	subs, _ := os.ReadDir(filepath.Join(dir, "blobs"))
	for _, s := range subs {
		sd := filepath.Join(dir, "blobs", s.Name())
		bl, _ := os.ReadDir(sd)
		for _, b := range bl {
			if !live[b.Name()] {
				os.Remove(filepath.Join(sd, b.Name()))
			}
		}
		os.Remove(sd) // only if empty
	}
	return nil
}

// ---------------- restore ----------------

// snapshotIndexClosed reports whether an index is closed. Brief has no
// closed indexes yet; a closed target would be replaced by restore.
var snapshotIndexClosed = func(m *IndexMeta) bool { return false }

type snapRestoreReq struct {
	repo, name          string
	indices             string
	ignoreUnavailable   bool
	partial             bool
	renamePattern       string
	renameReplacement   string
	includeAliases      bool
	includeGlobalState  bool // restore's default is false
	indexSettings       map[string]string
	ignoreIndexSettings []string
	openStatus          int // the status of the restore-over-open-index error
}

type snapRestorePlan struct {
	src    *snapIndex
	target string
	exists *IndexMeta // a closed index to replace
}

// planRestore validates the whole restore before anything changes.
func (a *esAPI) planRestore(ctx context.Context, r *snapRestoreReq) (*snapRepo, *snapInfo, []snapRestorePlan, error) {
	repo, si, err := a.findSnapshot(ctx, r.repo, r.name)
	if err != nil {
		return nil, nil, nil, err
	}
	if si.State != "SUCCESS" && si.State != "PARTIAL" {
		return nil, nil, nil, snapRestoreErr(500, r.repo, si.Name, si.UUID, "unsupported snapshot state [%s]", si.State)
	}
	var sel []string
	if r.indices == "" || r.indices == "_all" {
		sel = append(sel, si.Indices...)
	} else {
		seen := map[string]bool{}
		for _, pat := range strings.Split(r.indices, ",") {
			pat = strings.TrimSpace(pat)
			hit := false
			for _, n := range si.Indices {
				if esGlob(pat, n) {
					hit = true
					if !seen[n] {
						seen[n] = true
						sel = append(sel, n)
					}
				}
			}
			if !hit && !strings.Contains(pat, "*") && !r.ignoreUnavailable {
				return nil, nil, nil, snapRestoreErr(404, r.repo, si.Name, si.UUID, "index [%s] not found", pat).with("index", pat)
			}
		}
	}
	var re *regexp.Regexp
	if r.renamePattern != "" {
		if re, err = regexp.Compile(r.renamePattern); err != nil {
			return nil, nil, nil, esErr(400, "illegal_argument_exception", "invalid rename_pattern [%s]: %v", r.renamePattern, err)
		}
	}
	st, err := a.state(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	var plan []snapRestorePlan
	targets := map[string]bool{}
	for _, n := range sel {
		ix := si.Index[n]
		if ix == nil {
			continue
		}
		target := n
		if re != nil {
			target = re.ReplaceAllString(n, r.renameReplacement)
		}
		if targets[target] {
			return nil, nil, nil, snapRestoreErr(500, r.repo, si.Name, si.UUID, "indices [%s] and another index are renamed into the same index [%s]", n, target)
		}
		targets[target] = true
		if e := validESIndexName(target); e != nil {
			return nil, nil, nil, e
		}
		for _, sh := range ix.Shard {
			if sh.State != "SUCCESS" && !r.partial {
				return nil, nil, nil, snapRestoreErr(500, r.repo, si.Name, si.UUID, "index [%s] wasn't fully snapshotted - cannot restore", n)
			}
		}
		p := snapRestorePlan{src: ix, target: target}
		if m := st.indices[target]; m != nil {
			if !snapshotIndexClosed(m) {
				return nil, nil, nil, snapRestoreErr(r.openStatus, r.repo, si.Name, si.UUID,
					"cannot restore index [%s] because an open index with same name already exists in the cluster. Either close or delete the existing index or restore the index under a different name by providing a rename pattern and replacement name", target)
			}
			if m.Shards != ix.Shards {
				return nil, nil, nil, snapRestoreErr(500, r.repo, si.Name, si.UUID, "cannot restore index [%s] with [%d] shards from a snapshot of index [%s] with [%d] shards", target, m.Shards, n, ix.Shards)
			}
			p.exists = m
		} else if st.aliases[target] != nil {
			return nil, nil, nil, snapRestoreErr(500, r.repo, si.Name, si.UUID, "cannot restore index [%s] because an alias with the same name exists", target)
		}
		plan = append(plan, p)
	}
	return repo, si, plan, nil
}

// runRestore creates and fills the targets; returns the RestoreInfo body.
func (a *esAPI) runRestore(ctx context.Context, r *snapRestoreReq, repo *snapRepo, si *snapInfo, plan []snapRestorePlan) (map[string]any, error) {
	dir := repo.location()
	var names []string
	total, ok := 0, 0
	for _, p := range plan {
		if p.exists != nil {
			if err := a.deleteIndexES(ctx, p.target); err != nil {
				return nil, err
			}
		}
		if err := a.restoreIndex(ctx, r, dir, p); err != nil {
			return nil, err
		}
		names = append(names, p.target)
		for _, sh := range p.src.Shard {
			total++
			if sh.State == "SUCCESS" {
				ok++
			}
		}
	}
	if names == nil {
		names = []string{}
	}
	return map[string]any{"snapshot": si.Name, "indices": names,
		"shards": map[string]any{"total": total, "failed": total - ok, "successful": ok}}, nil
}

var snapHeldSettings = []string{"index.blocks.write", "index.blocks.read_only", "index.blocks.read_only_allow_delete"}

func (a *esAPI) restoreIndex(ctx context.Context, r *snapRestoreReq, dir string, p snapRestorePlan) error {
	ix := p.src
	held := map[string]string{}
	if len(ix.ES) > 0 {
		def := &esIndexDef{}
		if err := decodeJSONNumber(ix.ES, def); err != nil {
			return err
		}
		if def.Mappings == nil {
			def.Mappings = map[string]any{}
		}
		if def.Settings == nil {
			def.Settings = map[string]string{}
		}
		for k, v := range r.indexSettings {
			def.Settings[k] = v
		}
		for _, pat := range r.ignoreIndexSettings {
			for k := range def.Settings {
				if esGlob(pat, k) {
					delete(def.Settings, k)
				}
			}
		}
		def.Settings["index.number_of_shards"] = strconv.Itoa(ix.Shards)
		for _, k := range snapHeldSettings {
			if v, ok := def.Settings[k]; ok {
				held[k] = v
				delete(def.Settings, k)
			}
		}
		def.RecoveredFrom = "snapshot/" + r.repo + "/" + r.name
		if err := a.createIndex(ctx, p.target, def, nil); err != nil {
			return err
		}
	} else if err := a.n.CreateIndex(ctx, IndexSpec{Name: p.target, Shards: ix.Shards, Mapping: ix.Mapping}); err != nil {
		if errors.Is(err, ErrIndexExists) {
			return esErr(400, "resource_already_exists_exception", "index [%s] already exists", p.target).with("index", p.target)
		}
		return err
	}
	var batch []WriteReq
	size := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		res, err := a.n.bulk(ctx, p.target, batch)
		if err != nil {
			return err
		}
		for _, wr := range res {
			if wr.Status >= 300 {
				return fmt.Errorf("brief: restore of [%s] doc %q: %s", p.target, wr.ID, wr.Error)
			}
		}
		batch, size = batch[:0], 0
		return nil
	}
	for _, sh := range ix.Shard {
		if sh.State != "SUCCESS" {
			continue
		}
		for _, h := range sh.Blobs {
			docs, err := readBlob(dir, h)
			if err != nil {
				return err
			}
			for _, d := range docs {
				batch = append(batch, WriteReq{Op: OpIndex, ID: d.ID, Source: []byte(d.Source)})
				size += len(d.Source)
				if len(batch) >= 500 || size >= 4<<20 {
					if err := flush(); err != nil {
						return err
					}
				}
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if len(held) > 0 {
		if err := a.setSettings(ctx, p.target, held); err != nil {
			return err
		}
	}
	if r.includeAliases && len(ix.Aliases) > 0 {
		st, err := a.state(ctx)
		if err != nil {
			return err
		}
		var acts []any
		for al, props := range ix.Aliases {
			if st.indices[al] != nil {
				continue // an index took the alias's name; ES would refuse, Brief skips it
			}
			add := map[string]any{"index": p.target, "alias": al}
			if pm, ok := props.(map[string]any); ok {
				for k, v := range pm {
					add[k] = v
				}
			}
			acts = append(acts, map[string]any{"add": add})
		}
		if len(acts) > 0 {
			if err := a.applyAliasActions(ctx, acts); err != nil {
				return err
			}
		}
	}
	return nil
}

// ---------------- global state ----------------

// snapGlobalKinds are the TableES kinds a snapshot's global state keeps:
// legacy templates (Metadata.templates), and the customs composable index
// templates, component templates, ingest pipelines, search pipelines
// (SearchPipelineMetadata) and ILM policies (ES only; OpenSearch has
// none). Data streams go with their indices in OpenSearch, and Brief
// keeps no stored scripts. A kind a snapshot lacks (one taken before the
// kind existed) is left alone on restore.
var snapGlobalKinds = []string{"template/", "index_template/", "component_template/", "pipeline/", spPrefix, "ilm/"}

// snapLegacyTemplates is the one kind restore merges by name rather than
// replaces (RestoreService puts each IndexTemplateMetadata; customs are
// put whole).
const snapLegacyTemplates = "template/"

func (a *esAPI) captureGlobalState(ctx context.Context) (*snapGlobal, error) {
	cs, err := a.loadClusterSettings(ctx)
	if err != nil {
		return nil, err
	}
	l, err := a.n.cfg.CP.List(ctx, TableES)
	if err != nil {
		return nil, err
	}
	g := &snapGlobal{Persistent: cs.Persistent, Kinds: map[string]map[string]json.RawMessage{}}
	for _, k := range snapGlobalKinds {
		g.Kinds[k] = map[string]json.RawMessage{}
	}
	for _, kv := range l {
		for _, k := range snapGlobalKinds {
			if name, ok := strings.CutPrefix(kv.Key, k); ok {
				g.Kinds[k][name] = json.RawMessage(slices.Clone(kv.Val))
			}
		}
	}
	return g, nil
}

// restoreGlobalState is RestoreService.restoreGlobalStateIfRequested: the
// persistent settings are replaced by the snapshot's (emptied when the
// snapshot has no global state; transient ones are kept), legacy templates
// are put by name, and each other kind the snapshot has replaces the
// cluster's whole. A snapshot written before Brief kept global state
// leaves the cluster's alone.
func (a *esAPI) restoreGlobalState(ctx context.Context, si *snapInfo) error {
	g := si.Global
	if g == nil {
		if si.IncludeGlobalState {
			return nil // an old snapshot: its global state is unknown, not empty
		}
		g = &snapGlobal{} // OpenSearch wrote an empty global Metadata
	}
	persistent := g.Persistent
	if persistent == nil {
		persistent = map[string]string{}
	}
	err := a.esUpdate(ctx, "cluster/settings", func(cur []byte) ([]byte, error) {
		r := &clusterSettingsRec{}
		if cur != nil {
			json.Unmarshal(cur, r)
		}
		if r.Transient == nil {
			r.Transient = map[string]string{}
		}
		r.Persistent = persistent
		return json.Marshal(r)
	})
	if err != nil {
		return err
	}
	for _, k := range snapGlobalKinds {
		want, ok := g.Kinds[k]
		if !ok {
			continue // the custom was absent: OpenSearch leaves the cluster's
		}
		if k != snapLegacyTemplates {
			have, err := a.esList(ctx, k)
			if err != nil {
				return err
			}
			for name := range have {
				if _, keep := want[name]; !keep {
					if err := a.esUpdate(ctx, k+name, func([]byte) ([]byte, error) { return nil, nil }); err != nil {
						return err
					}
				}
			}
		}
		for _, name := range sortedKeysS(want) {
			b := []byte(want[name])
			if err := a.esUpdate(ctx, k+name, func([]byte) ([]byte, error) { return b, nil }); err != nil {
				return err
			}
		}
	}
	return nil
}
