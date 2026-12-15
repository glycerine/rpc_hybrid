package brief

// File-level shard copy (sub-system 13, DETAILED_DESIGN §15).
//
// A replica too far behind for op catch-up gets the primary's document
// store as files. The primary freezes its yogadb at one checkpoint
// (BeginSnapshot) while writes go on, and jsync (tube/storesync) pushes
// the frozen files into a staging directory beside the taker's store,
// sending only the chunks that differ from what the taker already has.
// The taker swaps the staged store in, rebuilds its bleve index locally,
// and catches up from the image's LCP with the ordinary op stream.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/glycerine/rpc_hybrid/tube/storesync"
	"github.com/glycerine/yogadb"
)

// ErrNoFileCopy: this shard or node cannot take part in a file copy (an
// in-memory shard, no file sync configured, or a copy already running).
// The primary falls back to the page copy.
var ErrNoFileCopy = errors.New("brief: file copy not possible")

// ErrFileCopyBusy: a file copy cannot start just now (the giver's image or
// the taker's gate is in use by another copy); the giver retries later.
var ErrFileCopyBusy = errors.New("brief: file copy busy")

const docsDirName = "docs.yoga"

// yogaConfig is every shard store's configuration. OmitMemWalFsync:
// yogadb does not fsync its MEMWAL, nor LARGE.VLOG per value, on each
// commit. Brief makes each commit durable with one db.Sync after the
// whole batch is written, before anything is acknowledged
// (Shard.update). Per-value fsyncs cost about 23 fsyncs per 10-document
// commit, which on macOS (F_FULLFSYNC, ~4 ms each) made a commit take
// ~80 ms and replication miss its deadlines.
//
// DisableBackgroundFlush: yogadb's flush worker would flush the memtable
// and fsync on its own timer (every 5 s while there are writes). Brief
// already syncs every commit (durable) or every sync interval (async),
// so the worker only added fsyncs; with it off, the store fsyncs only
// when Brief calls Sync or Close, or when a memtable reaches yogadb's
// capacity. Unsynced writes stay in the MEMWAL, replayed on open.
func yogaConfig() *yogadb.Config {
	c := &yogadb.Config{AutoVacuumPct: 0.2, OmitMemWalFsync: true, DisableBackgroundFlush: true}
	if yogaConfigHook != nil {
		yogaConfigHook(c)
	}
	return c
}

// yogaConfigHook lets tests adjust every store's configuration (for
// example a file system whose syncs are slow, as on macOS).
var yogaConfigHook func(*yogadb.Config)

func (s *Shard) docsDir() string { return filepath.Join(s.cfg.Dir, docsDirName) }

// DocImage is a frozen image of a shard's document store, linked into a
// view directory. End releases it; until then the files do not change.
type DocImage struct {
	LCP  uint64
	View string
	s    *Shard
	once sync.Once
	err  error
}

// End takes the store out of snapshot mode and removes the view.
func (im *DocImage) End(sess *Session) error {
	im.once.Do(func() {
		os.RemoveAll(im.View)
		logs, err := sess.on(im.s.db).EndSnapshot()
		for _, l := range logs {
			os.Remove(l) // brief catches up from the op stream, not yogadb's log
		}
		if len(logs) > 0 {
			os.Remove(filepath.Dir(logs[0]))
		}
		im.err = err
		<-im.s.images // only now: EndSnapshot has finished ending it
	})
	return im.err
}

// SnapshotDocs freezes the document store at its current LCP and links
// the frozen files into view (created; it must be on the same filesystem).
// Writes continue meanwhile; they are not in the image.
//
// A shard has one image at a time (yogadb has one snapshot). A second
// caller waits until the image before it has ended, rather than failing:
// two members needing a copy close together (each has its own pump)
// otherwise saw yogadb's "snapshot active" or "snapshot is ending", and
// the copy fell back to pages.
func (s *Shard) SnapshotDocs(sess *Session, view string) (*DocImage, error) {
	if s.cfg.Dir == "" {
		return nil, ErrNoFileCopy
	}
	select {
	case s.images <- struct{}{}:
	case <-s.closed:
		return nil, ErrClosed
	}
	s.mu.Lock() // no write commits between the freeze and reading LCP
	if s.isClosed() {
		s.mu.Unlock()
		<-s.images
		return nil, ErrClosed
	}
	snap, err := sess.on(s.db).BeginSnapshot()
	lcp := s.meta.LCP
	s.mu.Unlock()
	if errors.Is(err, yogadb.ErrSnapshotActive) || errors.Is(err, yogadb.ErrSnapshotEnding) {
		<-s.images
		return nil, fmt.Errorf("%w: %v", ErrFileCopyBusy, err)
	}
	if err != nil {
		<-s.images
		return nil, err
	}
	im := &DocImage{LCP: lcp, View: view, s: s}
	base := s.docsDir()
	for _, f := range snap.Files {
		rel, err := filepath.Rel(base, f.AbsPath)
		if err == nil && strings.HasPrefix(rel, "..") {
			err = fmt.Errorf("snapshot file %s outside %s", f.AbsPath, base)
		}
		if err == nil {
			dst := filepath.Join(view, rel)
			if err = os.MkdirAll(filepath.Dir(dst), 0o700); err == nil {
				err = os.Link(f.AbsPath, dst)
			}
		}
		if err != nil {
			im.End(sess)
			return nil, err
		}
	}
	return im, nil
}

// StageDocStore makes a staging directory beside the store, holding a copy
// of the store's files as the basis jsync compares against. A copy, not
// links: the store stays open and may write its files in place.
// stagingActivity is a value that changes whenever a push writes into the
// staging directory: jsync writes each file as a temporary beside its
// final name and renames it, so sizes, names and modification times move.
func stagingActivity(dir string) int64 {
	var h int64 = 1
	filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		h = h*31 + info.Size()
		h = h*31 + info.ModTime().UnixNano()
		for _, c := range []byte(d.Name()) {
			h = h*31 + int64(c)
		}
		return nil
	})
	if h == -1 {
		h = -2
	}
	return h
}

func (s *Shard) StageDocStore() (string, error) {
	if s.cfg.Dir == "" {
		return "", ErrNoFileCopy
	}
	staging, err := os.MkdirTemp(s.cfg.Dir, docsDirName+".sync-")
	if err != nil {
		return "", err
	}
	base := s.docsDir()
	entries, err := os.ReadDir(base)
	if err != nil {
		os.RemoveAll(staging)
		return "", err
	}
	for _, e := range entries {
		if e.IsDir() || strings.HasSuffix(strings.ToLower(e.Name()), ".lock") || !e.Type().IsRegular() {
			continue
		}
		if err := copyFile(filepath.Join(base, e.Name()), filepath.Join(staging, e.Name())); err != nil {
			os.RemoveAll(staging)
			return "", err
		}
	}
	return staging, nil
}

func copyFile(from, to string) error {
	in, err := os.Open(from)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(to, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// DiscardStaging removes a staging directory that will not be installed.
func DiscardStaging(staging string) {
	if staging != "" {
		storesync.Discard(staging)
	}
}

// InstallDocStore replaces the document store with the image in staging
// (as pushed by the primary in term), verifies that it is this shard's
// and the one the copy session announced (wantLCP), rebuilds the index
// and returns the image's LCP. A refused image leaves the store as it
// was; staging is consumed either way.
//
// An image never takes the shard back: one from an older term than the
// shard knows, or from its synced term but behind its LCP, is refused
// (TLC BriefReplication_ImageRegressBug.cfg: a late, older image replacing
// a newer one the primary has counted loses acked ops).
func (s *Shard) InstallDocStore(sess *Session, staging string, term int64, gcp, wantLCP uint64) (uint64, error) {
	defer DiscardStaging(staging)
	img, err := readImageMeta(staging)
	if err != nil {
		return 0, fmt.Errorf("brief: file copy image: %w", err)
	}
	s.imu.Lock()
	s.mu.Lock()
	unlock := func() { s.mu.Unlock(); s.imu.Unlock() }
	if s.isClosed() {
		unlock()
		return 0, ErrClosed
	}
	if img.UUID != s.meta.UUID || img.Index != s.meta.Index || img.Shard != s.meta.Shard {
		unlock()
		return 0, fmt.Errorf("brief: file copy image is %s/%d uuid %s, not %s/%d uuid %s",
			img.Index, img.Shard, img.UUID, s.meta.Index, s.meta.Shard, s.meta.UUID)
	}
	if img.LCP != wantLCP {
		unlock()
		return 0, fmt.Errorf("brief: file copy image at LCP %d, the copy session announced %d", img.LCP, wantLCP)
	}
	if term < s.meta.KnownTerm {
		unlock()
		return 0, fmt.Errorf("brief: file copy image from term %d, shard knows term %d", term, s.meta.KnownTerm)
	}
	if term == s.meta.SyncedTerm && img.LCP < s.meta.LCP {
		unlock()
		return 0, fmt.Errorf("brief: file copy image at LCP %d would take the shard back from LCP %d in term %d", img.LCP, s.meta.LCP, term)
	}
	nm := img
	nm.Clean, nm.Async = false, s.meta.Async // this store's, not the giver's
	nm.GCP = min(max(gcp, nm.GCP), nm.LCP)
	if nm.OplogLow > nm.GCP+1 {
		// resync keeps ops below the floor as committed (TLC
		// FloorIsCommitted). Refused before the swap: the store stays.
		unlock()
		return 0, fmt.Errorf("brief: file copy image has op-log floor %d above GCP %d", nm.OplogLow-1, nm.GCP)
	}
	s.gen.Add(1)
	s.idx.Close()
	s.dbmu.Lock()
	s.db.Close()
	live := s.docsDir()
	prev := live + ".prev-" + randomHex(6)
	swapErr := os.Rename(live, prev)
	if swapErr == nil {
		if swapErr = os.Rename(staging, live); swapErr != nil {
			os.Rename(prev, live)
		}
	}
	db, err := yogadb.OpenFlexDB(live, yogaConfig())
	if err != nil && swapErr == nil {
		// the image does not open: put the old store back
		os.RemoveAll(live)
		os.Rename(prev, live)
		swapErr = err
		db, err = yogadb.OpenFlexDB(live, yogaConfig())
	}
	if err != nil {
		s.dbmu.Unlock()
		unlock()
		s.Close()
		return 0, fmt.Errorf("brief: reopen store after file copy: %w", err)
	}
	db.AllowReads()
	s.db = db
	s.dbmu.Unlock()
	if swapErr != nil {
		err := s.openIndex()
		unlock()
		return 0, errors.Join(fmt.Errorf("brief: install file copy: %w", swapErr), err)
	}
	os.RemoveAll(prev)
	nm.KnownTerm = max(s.meta.KnownTerm, term, nm.KnownTerm)
	nm.SyncedTerm = term
	err = s.commitMeta(sess, &nm, nil)
	if p := s.bleveDir(); p != "" {
		os.RemoveAll(p)
	}
	s.indexed.Store(0)
	// committed (if perhaps not synced): the meta is the image's, and
	// the shard needs the image's index whatever became of the sync
	landed := err == nil || errors.As(err, new(errNotSynced))
	var ierr error
	if landed {
		ierr = s.openIndex()
	}
	// the index is built before the indexer is let in: its checkpoint
	// is 0, and the image's op log may begin above that (FinishCopy)
	s.mu.Unlock()
	if landed && ierr == nil {
		ierr = s.rebuildIndexLocked(sess)
	}
	err = errors.Join(err, ierr)
	s.imu.Unlock()
	if err != nil {
		return 0, err
	}
	return nm.LCP, nil
}

func readImageMeta(dir string) (ShardMeta, error) {
	var m ShardMeta
	db, err := yogadb.OpenFlexDB(dir, yogaConfig())
	if err != nil {
		return m, err
	}
	defer db.Close()
	db.AllowReads()
	sess := db.NewSessionPerGoro() // for this private database's life
	defer sess.Close()
	raw, found, _, _, err := sess.Get(keyMeta)
	if err != nil {
		return m, err
	}
	if !found {
		return m, errors.New("image has no shard meta")
	}
	return m, unmarshalMsg(raw, &m)
}

// FileCopier moves shard images between nodes.
type FileCopier interface {
	// Expect admits one incoming push from the giver service; release
	// closes the gate. ErrFileCopyBusy if another copy is being taken.
	Expect(giverService string) (release func(), err error)
	// Push sends dir from into dir to on node peer. giverService is the
	// name the peer's gate expects.
	Push(ctx context.Context, peer NodeInfo, giverService, from, to string) (int64, error)
	// Service names a node's taking side.
	Self() NodeID
}

// RPCFileSync is the FileCopier of an RPCTransport node: jsync over the
// node's rpc_hybrid server.
type RPCFileSync struct {
	tr    *RPCTransport
	gate  storesync.Gate
	busy  sync.Mutex
	sent  atomic.Int64
	fails atomic.Int64
	abort atomic.Int64
	hangs atomic.Int64 // tests: pushes that hang until cancelled
	push  atomic.Int64 // pushes started
}

func syncServiceOf(id NodeID) string { return "brief-sync-" + id }

// NewRPCFileSync registers the taking side of jsync on tr's server.
func NewRPCFileSync(tr *RPCTransport) (*RPCFileSync, error) {
	f := &RPCFileSync{tr: tr}
	if err := storesync.Listen(tr.srv, syncServiceOf(tr.self), &f.gate); err != nil {
		return nil, err
	}
	return f, nil
}

func (f *RPCFileSync) Self() NodeID { return f.tr.self }

func (f *RPCFileSync) Expect(giver string) (func(), error) {
	if !f.busy.TryLock() {
		return nil, fmt.Errorf("%w: another file copy is being taken", ErrFileCopyBusy)
	}
	f.gate.Expect(giver)
	var once sync.Once
	return func() {
		once.Do(func() {
			f.gate.Expect("")
			f.busy.Unlock()
		})
	}, nil
}

func (f *RPCFileSync) Push(ctx context.Context, peer NodeInfo, giver, from, to string) (int64, error) {
	f.push.Add(1)
	if f.fails.Load() > 0 && f.fails.Add(-1) >= 0 {
		f.abort.Add(1)
		return 0, errors.New("brief: injected push failure")
	}
	if f.hangs.Load() > 0 && f.hangs.Add(-1) >= 0 {
		// as a push whose circuit died: jsync logs it and never finishes
		<-ctx.Done()
		f.abort.Add(1)
		return 0, ctx.Err()
	}
	n, err := storesync.Push(ctx, f.tr.srv, f.tr.self, giver, syncServiceOf(peer.ID), "tcp://"+peer.Addr, from, to)
	f.sent.Add(n)
	if err != nil {
		f.abort.Add(1)
	}
	return n, err
}

// BytesSent is the total that this node's pushes put on the network.
func (f *RPCFileSync) BytesSent() int64 { return f.sent.Load() }

// Pushes counts the pushes this node started.
func (f *RPCFileSync) Pushes() int64 { return f.push.Load() }

// Aborts counts pushes that failed.
func (f *RPCFileSync) Aborts() int64 { return f.abort.Load() }

// FailNextPushes makes the next n pushes fail (tests).
func (f *RPCFileSync) FailNextPushes(n int64) { f.fails.Store(n) }

// HangNextPushes makes the next n pushes hang until their context ends
// (tests): a push whose circuit died, which jsync never reports.
func (f *RPCFileSync) HangNextPushes(n int64) { f.hangs.Store(n) }

// dirStats counts the regular files under dir and their bytes.
func dirStats(dir string) (files, bytes int64) {
	filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if fi, err := d.Info(); err == nil {
				files++
				bytes += fi.Size()
			}
		}
		return nil
	})
	return
}
