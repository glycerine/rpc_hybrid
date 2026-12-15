package brief

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/glycerine/bleve/v2/analysis/datetime/optional"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	index "github.com/blevesearch/bleve_index_api"
	"github.com/glycerine/bleve/v2"
	"github.com/glycerine/bleve/v2/document"
	"github.com/glycerine/bleve/v2/index/scorch"
	"github.com/glycerine/bleve/v2/mapping"
	"github.com/glycerine/greenpack/msgp"
	"github.com/glycerine/yogadb"
)

// Write operation types (WriteReq.Op).
const (
	OpIndex  = "index"  // create or replace
	OpCreate = "create" // create only
	OpUpdate = "update" // partial merge into an existing doc (or upsert)
	OpDelete = "delete"
	// OpProbe writes nothing: of a named write it asks whether the name
	// is kept. If it is, the answer is the kept one, as for any second
	// try; if not, the result is ResultNoop with no seq (requests.go).
	OpProbe = "probe"
)

// Results (WriteResult.Result).
const (
	ResultCreated  = "created"
	ResultUpdated  = "updated"
	ResultDeleted  = "deleted"
	ResultNotFound = "not_found"
	ResultNoop     = "noop"
	ResultError    = "error"
)

// MaxDocIDBytes bounds a document id.
const MaxDocIDBytes = 512

var (
	ErrOpsTruncated = errors.New("brief: requested ops were truncated from the op log")
	ErrClosed       = errors.New("brief: shard closed")
)

func (o *OpRec) size() int {
	return max(len(o.Source), int(o.Size)) + len(o.DocID) + len(o.Name) + 64
}

// ErrStaleTerm is returned to a sender whose term is older than one this
// replica has already seen: it fences deposed primaries.
type ErrStaleTerm struct{ Known int64 }

func (e ErrStaleTerm) Error() string {
	return fmt.Sprintf("brief: stale term; replica knows term %d", e.Known)
}

// ErrGap: the frame does not start at or before LCP+1.
type ErrGap struct{ NeedFrom uint64 }

func (e ErrGap) Error() string {
	return fmt.Sprintf("brief: gap in op stream; need from %d", e.NeedFrom)
}

// ErrResyncPoint: a resync asked to roll back below the safe point k.
type ErrResyncPoint struct{ K uint64 }

func (e ErrResyncPoint) Error() string {
	return fmt.Sprintf("brief: resync must start at or before %d", e.K+1)
}

// Op kinds.
const (
	KindIndex  = 1
	KindDelete = 2
)

// ShardConfig configures one replica. Dir == "" keeps it in memory.
type ShardConfig struct {
	Key     ShardKey
	UUID    string
	Dir     string
	Mapping []byte // bleve IndexMapping JSON
	KeepOps int    // ops kept below the truncation floor (default 10000)
	// KeepWriterOps: a coordinator's names and floor are forgotten once
	// its last op is this far behind the GCP (requests.go; default 1<<24)
	KeepWriterOps int
	IndexBatch    int // ops per bleve batch (default 2000)
	// StoreFormat is the record format to write (storeFormat*; 0: the
	// newest). storeFormatInline keeps a store readable by binaries from
	// before store-once, for a cluster that may yet be downgraded.
	StoreFormat int
	// SourceCodec is how sources are compressed: "zstd:NN" or "s2"
	// ("" the default, zstd:07; source_codec.go).
	SourceCodec string
	// ES is the index's Elasticsearch definition (esIndexDef JSON), if
	// it has one: its documents are then indexed as the ES engine
	// indexes them (esBleveDoc), under its mappings (SetESDef updates).
	ES []byte
}

// Store record formats (ShardMeta.Format).
const (
	// storeFormatInline: each doc and op record carries its source
	storeFormatInline = 1
	// storeFormatOnce: each source is stored once, in v/<seq>
	storeFormatOnce = 2
	// maxStoreFormat is the newest format this binary reads and writes
	maxStoreFormat = storeFormatOnce
)

// writeFormat is the record format a shard of cfg writes.
func writeFormat(cfg ShardConfig) int {
	if cfg.StoreFormat == storeFormatInline {
		return storeFormatInline
	}
	return maxStoreFormat
}

// testTakerMaxFormat (tests only), when set, is the MaxFormat a file
// copy taker reports, as a taker from an older binary would.
var testTakerMaxFormat atomic.Int64

// Shard is one replica: yogadb (documents, op log, meta) plus bleve.
type Shard struct {
	cfg ShardConfig
	// lostOps: see MayHaveLostOps
	lostOps atomic.Bool
	// esMap: the index's ES mappings, when it has an ES definition (its
	// documents are then indexed by esBleveDoc)
	esMap atomic.Pointer[esShardMap]
	mu    sync.Mutex // serializes mutations of db and meta

	// images holds a token while a file-copy image exists, from
	// SnapshotDocs until its End has finished (yogadb has one snapshot).
	images chan struct{}

	syncs atomic.Int64 // store syncs made (Syncs)
	// durability (SetDurability): async commits are not synced one by
	// one; the syncer syncs the store every syncEvery while dirty
	async     atomic.Bool
	dirty     atomic.Bool
	syncEvery atomic.Int64 // time.Duration
	meta      ShardMeta
	db        *yogadb.FlexDB
	codec     *sourceCodec // compresses the sources written (cfg.SourceCodec)
	cbuf      []byte       // its scratch (sourceCodec.compress), under mu
	// dbmu guards the db handle itself: readers outside mu hold it shared;
	// InstallDocStore holds it exclusively while it swaps the store.
	// Lock order: imu, mu, dbmu.
	dbmu sync.RWMutex

	pins map[string]uint64 // PIT id -> seq whose later ops must stay (under mu)
	gen  atomic.Uint64     // bumped when the doc store is replaced wholesale

	// pending: sources of versions kept by path, until indexed
	pending pendingBodies

	imu     sync.Mutex // indexer critical section; guards idx swaps
	idx     bleve.Index
	indexed atomic.Uint64
	im      *mapping.IndexMappingImpl

	pmu      sync.Mutex
	progress chan struct{}

	wake   chan struct{}
	closed chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
	// idxErr is the error of the indexer's last pass, nil if it worked.
	idxErr atomic.Pointer[idxFault]
}

// idxFault is a pass of the indexer that failed. Each is its own, so a
// wait can tell one that failed after it began from one before.
type idxFault struct{ err error }

const (
	keyMeta     = "m/meta"
	briefSeqKey = "brief-seq"
)

func docKey(id string) string { return "d/" + id }
func opKey(seq uint64) string { return fmt.Sprintf("o/%016x", seq) }

// verKey holds the source of the document version written by op seq,
// as raw bytes. Each version's source is stored once, there: the doc
// record (d/) and op records (o/, and their before-images) carry it
// out of line, as a nil Source. A record that still carries its source
// inline (an older store) is read as is, and moved out of line when
// rewritten.
//
// A version is needed while it is a current doc, while the op that
// wrote it is in the op log (OpsFrom ships it), and while the op that
// replaced it is (its before-image, for rollback and snapshots). The
// op that replaced it is the later of those ops, so the version is
// dropped when that op is truncated (Truncate); a version whose op is
// rolled back is dropped then (rollbackAbove).
func verKey(seq uint64) string { return fmt.Sprintf("v/%016x", seq) }

func randomHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// bleveMapping is the bleve index mapping type.
type bleveMapping = mapping.IndexMappingImpl

// defaultBleveMapping is the bleve mapping every index has under its ES
// mappings: documents are indexed as ES documents (esBleveDoc), so it
// only names a default analyzer, the ES standard one (esStdAnalyzerName),
// for anything that analyzes a field through it.
func defaultBleveMapping() []byte {
	im := bleve.NewIndexMapping()
	im.DefaultAnalyzer = esStdAnalyzerName
	im.StoreDynamic = false // _source lives in yogadb
	b, err := json.Marshal(im)
	if err != nil {
		panic(err)
	}
	return b
}

func buildMapping(raw []byte) (*mapping.IndexMappingImpl, error) {
	im := bleve.NewIndexMapping()
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, im); err != nil {
			return nil, fmt.Errorf("brief: bad index mapping: %w", err)
		}
	} else {
		// _source lives in yogadb; bleve need not store fields.
		im.StoreDynamic = false
	}
	if err := im.Validate(); err != nil {
		return nil, fmt.Errorf("brief: invalid index mapping: %w", err)
	}
	// bleve's default date detection, bounded in length (dateparse.go).
	// Only the parser in use changes, not the stored mapping: dates parse
	// as before.
	if im.DefaultDateTimeParser == optional.Name {
		im.DefaultDateTimeParser = boundedDateParserName
	}
	return im, nil
}

// OpenShard opens (or creates) a replica.
func OpenShard(cfg ShardConfig) (*Shard, error) {
	if cfg.StoreFormat < 0 || cfg.StoreFormat > maxStoreFormat {
		return nil, fmt.Errorf("brief: store format %d: this binary writes formats %d to %d", cfg.StoreFormat, storeFormatInline, maxStoreFormat)
	}
	if cfg.KeepOps <= 0 {
		cfg.KeepOps = 10000
	}
	if cfg.KeepWriterOps <= 0 {
		cfg.KeepWriterOps = defaultKeepWriterOps
	}
	if cfg.IndexBatch <= 0 {
		cfg.IndexBatch = 2000
	}
	codec, err := parseSourceCodec(cfg.SourceCodec)
	if err != nil {
		return nil, err
	}
	im, err := buildMapping(cfg.Mapping)
	if err != nil {
		return nil, err
	}
	s := &Shard{cfg: cfg, im: im, codec: codec, wake: make(chan struct{}, 1), closed: make(chan struct{}), progress: make(chan struct{}),
		images: make(chan struct{}, 1)}
	s.SetESDef(cfg.ES)
	ycfg := yogaConfig()
	ypath := filepath.Join(cfg.Dir, "docs.yoga")
	if cfg.Dir == "" {
		ycfg.NoDisk, ycfg.DisableBackgroundFlush = true, true
		ycfg.FS = nil // an explicit FS would override NoDisk
		ypath = "mem-" + randomHex(8)
	} else if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, err
	}
	s.db, err = yogadb.OpenFlexDB(ypath, ycfg)
	if err != nil {
		return nil, err
	}
	s.db.AllowReads()
	// The opening goroutine's session, for the loading done here; whoever
	// uses the shard afterwards brings its own (Session).
	load := NewSession()
	defer load.Close()
	raw, found, _, _, err := load.on(s.db).Get(keyMeta)
	if err != nil {
		s.db.Close()
		return nil, err
	}
	if found {
		if err := unmarshalMsg(raw, &s.meta); err != nil {
			s.db.Close()
			return nil, err
		}
		if s.meta.UUID != cfg.UUID || s.meta.Index != cfg.Key.Index || s.meta.Shard != cfg.Key.Shard {
			s.db.Close()
			return nil, fmt.Errorf("brief: shard dir %q holds %s/%d uuid %s, not %s uuid %s",
				cfg.Dir, s.meta.Index, s.meta.Shard, s.meta.UUID, cfg.Key, cfg.UUID)
		}
		if s.meta.Format > maxStoreFormat {
			s.db.Close()
			return nil, fmt.Errorf("brief: shard dir %q holds store format %d; this binary reads formats up to %d",
				cfg.Dir, s.meta.Format, maxStoreFormat)
		}
		// a store that will now get records of a newer format says so
		if f := writeFormat(cfg); f > max(s.meta.Format, storeFormatInline) {
			s.meta.Format = f
			if err := s.update(load, func(tx *storeTx) error { return putMeta(tx, &s.meta) }); err != nil {
				s.db.Close()
				return nil, err
			}
		}
		// stopped without a clean close while its commits were not synced:
		// some of the last may be gone (MayHaveLostOps)
		s.lostOps.Store(s.meta.Async && !s.meta.Clean)
		if s.meta.Clean {
			s.meta.Clean = false // synced: s.async is not set yet
			if err := s.update(load, func(tx *storeTx) error { return putMeta(tx, &s.meta) }); err != nil {
				s.db.Close()
				return nil, err
			}
		}
	} else {
		s.meta = ShardMeta{Index: cfg.Key.Index, Shard: cfg.Key.Shard, UUID: cfg.UUID, OplogLow: 1, Format: writeFormat(cfg)}
		if err := s.update(load, func(tx *storeTx) error { return putMeta(tx, &s.meta) }); err != nil {
			s.db.Close()
			return nil, err
		}
	}
	if err := s.openIndex(); err != nil {
		s.db.Close()
		return nil, err
	}
	s.wg.Add(2)
	go s.indexLoop()
	go s.syncLoop()
	s.kick()
	return s, nil
}

func (s *Shard) bleveDir() string {
	if s.cfg.Dir == "" {
		return ""
	}
	return filepath.Join(s.cfg.Dir, "bleve")
}

// openIndex opens or creates the bleve index; caller holds imu or is in
// construction.
func (s *Shard) openIndex() error {
	p := s.bleveDir()
	var err error
	if p != "" {
		if _, statErr := os.Stat(p); statErr == nil {
			s.idx, err = bleve.Open(p)
		} else {
			s.idx, err = bleve.NewUsing(p, s.im, scorch.Name, scorch.Name, nil)
		}
	} else {
		s.idx, err = bleve.NewUsing("", s.im, scorch.Name, scorch.Name, nil)
	}
	if err != nil {
		return err
	}
	seq := uint64(0)
	if b, err := s.idx.GetInternal([]byte(briefSeqKey)); err == nil && len(b) > 0 {
		fmt.Sscanf(string(b), "%d", &seq)
	}
	// bleve can only be behind yogadb; never trust it to be ahead.
	if seq > s.meta.LCP {
		seq = 0
	}
	s.indexed.Store(seq)
	return nil
}

func putMeta(tx *storeTx, m *ShardMeta) error {
	b, err := m.MarshalMsg(nil)
	if err != nil {
		return err
	}
	_, err = tx.Put(keyMeta, b, 0)
	return err
}

func putMsg(tx *storeTx, key string, v msgp.Marshaler) error {
	b, err := v.MarshalMsg(nil)
	if err != nil {
		return err
	}
	_, err = tx.Put(key, b, 0)
	return err
}

type getter interface {
	Get(key string) ([]byte, bool, uint64, yogadb.HLC, error)
}

// getDoc reads doc id. Its Source points into the bytes g returned,
// which are not copied again: the store returns a fresh copy for each
// Get, and a storeTx returns the bytes a Put gave it, which nothing
// changes.
func getDoc(g getter, id string) (*DocRec, error) {
	d, err := getDocHead(g, id)
	if err != nil || d == nil || d.Source != nil {
		return d, err
	}
	if err := loadSource(g, d); err != nil {
		return nil, err
	}
	d.stored = true // in this store's v/ or f/: a rewrite need not store it again
	return d, nil
}

// getDocHead is getDoc without reading an out-of-line source (nil
// Source then): what a write needs of the doc it replaces, its version.
// A doc kept by path is not read from its file, which may already hold
// the version being written.
func getDocHead(g getter, id string) (*DocRec, error) {
	b, found, _, _, err := g.Get(docKey(id))
	if err != nil || !found {
		return nil, err
	}
	d := &DocRec{}
	if err := unmarshalAliasing(b, d); err != nil {
		return nil, err
	}
	return d, nil
}

// loadSource fills an out-of-line Source from its version record: the
// bytes in v/<Seq> (compressed, its value type naming the codec:
// source_codec.go), or the file a FileRef in f/<Seq> names (fileref.go).
func loadSource(g getter, d *DocRec) error {
	if d == nil || d.Source != nil {
		return nil
	}
	v, found, vtyp, _, err := g.Get(verKey(d.Seq))
	if err != nil {
		return err
	}
	if found {
		src, err := decompressSource(v, vtyp)
		if err != nil {
			return fmt.Errorf("brief: source of doc %q version %d (seq %d): %w", d.ID, d.Version, d.Seq, err)
		}
		d.Source = src
		return nil
	}
	v, found, _, _, err = g.Get(refKey(d.Seq))
	if err != nil {
		return err
	}
	if found {
		return loadRef(g, d, v)
	}
	return fmt.Errorf("brief: source of doc %q version %d (seq %d) is missing", d.ID, d.Version, d.Seq)
}

// putSource stores the source d carries in its version record, unless
// getDoc read it from there: its FileRef, for a version kept by path,
// else its bytes, compressed by the shard's codec (source_codec.go).
func putSource(tx *storeTx, d *DocRec) error {
	if d == nil || d.Source == nil || d.stored {
		return nil
	}
	if d.Ref != nil {
		return putMsg(tx, refKey(d.Seq), d.Ref)
	}
	b, vtyp := tx.codec.compress(d.Source, tx.cbuf)
	_, err := tx.Put(verKey(d.Seq), b, vtyp)
	return err
}

// dropVersion deletes the version record of seq, v/ or f/.
func dropVersion(tx *storeTx, seq uint64) error {
	for _, k := range []string{verKey(seq), refKey(seq)} {
		_, found, _, _, err := tx.Get(k)
		if err != nil {
			return err
		}
		if found {
			return tx.Delete(k)
		}
	}
	return nil
}

// outOfLine is d's record without its source (stored in v/<Seq> or,
// with its Ref, f/<Seq>).
func outOfLine(d *DocRec) *DocRec {
	if d == nil {
		return nil
	}
	m := *d
	m.Source, m.Ref, m.stored, m.FileError = nil, nil, false, ""
	return &m
}

// setDoc stores d or, when d is nil, deletes the doc.
func setDoc(tx *storeTx, id string, d *DocRec) error {
	if d == nil {
		if _, found, _, _, _ := tx.Get(docKey(id)); !found {
			return nil
		}
		return tx.Delete(docKey(id))
	}
	if tx.inline {
		return putMsg(tx, docKey(id), d)
	}
	if err := putSource(tx, d); err != nil {
		return err
	}
	return putMsg(tx, docKey(id), outOfLine(d))
}

// putOp appends op to the op log, its source and before-image's
// source out of line.
func putOp(tx *storeTx, op *OpRec) error {
	if tx.inline {
		return putMsg(tx, opKey(op.Seq), op)
	}
	if op.Kind == KindIndex && op.Source != nil {
		if err := putSource(tx, &DocRec{Seq: op.Seq, Source: op.Source, Ref: op.Ref}); err != nil {
			return err
		}
	}
	if err := putSource(tx, op.Prev); err != nil {
		return err
	}
	m := *op
	if op.Source != nil {
		m.Size = int64(len(op.Source))
	}
	m.Source, m.Ref, m.Prev = nil, nil, outOfLine(op.Prev)
	return putMsg(tx, opKey(op.Seq), &m)
}

// loadOp fills an op's out-of-line sources: its own and, withPrev, its
// before-image's.
func loadOp(g getter, op *OpRec, withPrev bool) error {
	if op.Kind == KindIndex && op.Source == nil {
		d := DocRec{ID: op.DocID, Seq: op.Seq, Version: op.Version}
		if err := loadSource(g, &d); err != nil {
			return err
		}
		op.Source, op.Ref = d.Source, d.Ref
	}
	if withPrev {
		return loadSource(g, op.Prev)
	}
	return nil
}

// Meta returns a copy of the replication state.
func (s *Shard) Meta() ShardMeta {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.meta
}

// MayHaveLostOps reports whether this store was opened after a stop that
// was not clean while its commits were not synced (async durability): it
// may lack ops it held, and acknowledged, before it stopped. Its replica
// then leaves the shard's in-sync set before it does anything else
// (lostops.go), and says so here (FoundOps).
func (s *Shard) MayHaveLostOps() bool { return s.lostOps.Load() }

// FoundOps: the replica is out of the in-sync set, or is all that is
// left of it; whatever this store lacks no longer matters.
func (s *Shard) FoundOps() { s.lostOps.Store(false) }

// Key returns the shard key.
func (s *Shard) Key() ShardKey { return s.cfg.Key }

// Indexed is the highest seq reflected in the bleve index.
func (s *Shard) Indexed() uint64 { return s.indexed.Load() }

// rlockDB takes dbmu shared for a read of the store, unless the shard is
// closed: then it returns false holding nothing. Close takes dbmu
// exclusively around db.Close, so a reader that got true reads an open
// store until it releases dbmu.
func (s *Shard) rlockDB() bool {
	s.dbmu.RLock()
	if s.isClosed() {
		s.dbmu.RUnlock()
		return false
	}
	return true
}

// getLive is getDoc under rlockDB.
func (s *Shard) getLive(sess *Session, id string) (*DocRec, error) {
	if !s.rlockDB() {
		return nil, ErrClosed
	}
	defer s.dbmu.RUnlock()
	return getDoc(sess.on(s.db), id)
}

// getToIndex is getLive for the indexer: a version kept by path may come
// from pendingBodies, the body it was written with, rather than its file.
func (s *Shard) getToIndex(sess *Session, id string) (*DocRec, error) {
	if !s.rlockDB() {
		return nil, ErrClosed
	}
	defer s.dbmu.RUnlock()
	return getDoc(withPending{sess.on(s.db), &s.pending, true}, id)
}

func (s *Shard) isClosed() bool {
	select {
	case <-s.closed:
		return true
	default:
		return false
	}
}

// update runs fn against one storeTx and commits it as one yogadb batch,
// without fsync; then, durable, it makes the commit durable with a
// single Sync before returning, or, async, leaves the sync to the
// syncer. Every write to the store goes through here, under s.mu, and
// nothing it wrote is acknowledged before it returns. If fn fails,
// nothing is written. If the commit succeeds and only the sync fails, the
// batch is in the store (readable, perhaps not durable): the error is an
// errNotSynced.
func (s *Shard) update(sess *Session, fn func(tx *storeTx) error) error {
	tx := newStoreTx(sess.on(s.db))
	tx.inline = s.cfg.StoreFormat == storeFormatInline
	tx.codec, tx.cbuf = s.codec, &s.cbuf
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.commit(); err != nil {
		return err
	}
	if s.async.Load() {
		s.dirty.Store(true) // the syncer syncs it within syncEvery
		return nil
	}
	s.syncs.Add(1)
	if err := sess.on(s.db).Sync(); err != nil {
		return errNotSynced{err}
	}
	return nil
}

// errNotSynced: a commit is in the store, and its sync failed. Whoever
// wrote it cannot tell whether it is durable: its outcome is unknown.
type errNotSynced struct{ err error }

func (e errNotSynced) Error() string {
	return fmt.Sprintf("%v: committed to the store, and its sync failed: %v", ErrOutcomeUnknown, e.err)
}

func (e errNotSynced) Unwrap() []error { return []error{ErrOutcomeUnknown, e.err} }

// SetDurability sets how commits reach the disk: synced each before it is
// acked (async false, the default), or, async, synced together every
// syncEvery (an acked write then survives R-1 process crashes but not
// R-1 simultaneous power losses). Close syncs in either case.
//
// The store records the mode (ShardMeta.Async), in a synced commit before
// the first commit that is not: a store opened after a stop that was not
// clean then knows whether it may have lost commits (MayHaveLostOps).
func (s *Shard) SetDurability(sess *Session, async bool, syncEvery time.Duration) {
	if syncEvery <= 0 {
		syncEvery = DefaultSyncInterval
	}
	s.syncEvery.Store(int64(syncEvery))
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isClosed() {
		return
	}
	if s.meta.Async == async {
		s.async.Store(async)
		return
	}
	s.async.Store(false) // this commit is synced, and with it all before
	nm := s.meta
	nm.Async = async
	if err := s.commitMeta(sess, &nm, nil); err != nil {
		log.Printf("brief: shard %v: set durability: %v", s.cfg.Key, err)
		s.async.Store(s.meta.Async)
		return
	}
	s.async.Store(async)
}

// DefaultSyncInterval is how often an async-durability shard syncs.
const DefaultSyncInterval = 5 * time.Second

// syncLoop syncs the store while async commits are unsynced.
func (s *Shard) syncLoop() {
	defer s.wg.Done()
	sess := NewSession() // the syncer's
	defer sess.Close()
	for {
		d := time.Duration(s.syncEvery.Load())
		if d <= 0 {
			d = DefaultSyncInterval
		}
		select {
		case <-s.closed:
			return
		case <-time.After(d):
		}
		if !s.dirty.Swap(false) {
			continue
		}
		s.mu.Lock()
		if s.rlockDB() {
			s.syncs.Add(1)
			if err := sess.on(s.db).Sync(); err != nil {
				log.Printf("brief: shard %v: sync: %v", s.cfg.Key, err)
				s.dirty.Store(true)
			}
			s.dbmu.RUnlock()
		}
		s.mu.Unlock()
	}
}

// Syncs counts the store syncs this replica has made.
func (s *Shard) Syncs() int64 { return s.syncs.Load() }

// commitMeta writes mutations plus the new meta in one yogadb transaction
// and adopts the meta if the transaction commits, also when its sync then
// fails: the store has it, and a meta behind the store would hand out its
// seqs again.
func (s *Shard) commitMeta(sess *Session, nm *ShardMeta, fn func(tx *storeTx) error) error {
	if s.isClosed() {
		return ErrClosed
	}
	err := s.update(sess, func(tx *storeTx) error {
		if fn != nil {
			if err := fn(tx); err != nil {
				return err
			}
		}
		return putMeta(tx, nm)
	})
	if err == nil || errors.As(err, new(errNotSynced)) {
		s.meta = *nm
	}
	return err
}

// ObserveTerm records that term t exists; older terms are fenced from now on.
func (s *Shard) ObserveTerm(sess *Session, t int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t <= s.meta.KnownTerm {
		return nil
	}
	nm := s.meta
	nm.KnownTerm = t
	return s.commitMeta(sess, &nm, nil)
}

// ApplyPrimary assigns seqnos to reqs in term, applies them in one durable
// transaction, and returns the ops to replicate plus per-item results.
// Items that fail validation or preconditions produce no op.
func (s *Shard) ApplyPrimary(sess *Session, term int64, reqs []WriteReq) ([]OpRec, []WriteResult, error) {
	b := &writeBatch{reqs: reqs}
	ops, err := s.ApplyBatches(sess, term, []*writeBatch{b})
	if err != nil {
		return nil, nil, err
	}
	return ops, b.res, nil
}

// errExtVersionConflict: a write's external version is not above the
// document's (WriteReq.ExtVersion).
const errExtVersionConflict = "version_conflict_external"

func badReq(id, msg string) WriteResult {
	return WriteResult{ID: id, Result: ResultError, Status: 400, Error: msg}
}

// isJSONObject reports whether b is valid JSON whose value is an
// object; it validates b in place rather than decoding it.
func isJSONObject(b []byte) bool {
	t := bytes.TrimLeft(b, " \t\r\n")
	return len(t) > 0 && t[0] == '{' && json.Valid(b)
}

// applyOne evaluates one request against the current (in-transaction) doc
// state; on success it writes d/ and o/ and returns the op.
// name, if not nil, is the batch whose client and floor, with r.Serial,
// name the write (requests.go).
func (s *Shard) applyOne(tx *storeTx, term int64, seq uint64, r WriteReq, name *writeBatch) (WriteResult, *OpRec, error) {
	if r.ID == "" || len(r.ID) > MaxDocIDBytes {
		return badReq(r.ID, "document id must be 1..512 bytes"), nil, nil
	}
	// the doc replaced, without its source unless the write merges into
	// it (or the store keeps sources inline)
	cur, err := getDocHead(tx, r.ID)
	if err != nil {
		return WriteResult{}, nil, err
	}
	if cur != nil && cur.Source == nil && (r.Op == OpUpdate || tx.inline) {
		if err := loadSource(tx, cur); err != nil {
			return WriteResult{}, nil, err
		}
		cur.stored = true
		if r.Op == OpUpdate && cur.FileError != "" {
			return WriteResult{ID: r.ID, Result: ResultError, Status: 409, Error: cur.FileError}, nil, nil
		}
	}
	if r.IfSeq != nil || r.IfTerm != nil {
		if cur == nil || r.IfSeq != nil && cur.Seq != *r.IfSeq || r.IfTerm != nil && cur.Term != *r.IfTerm {
			// a conflict reports the current doc's seq and term (Seq 0:
			// no document) for the client's error message
			res := WriteResult{ID: r.ID, Result: ResultError, Status: 409, Error: "version_conflict"}
			if cur != nil {
				res.Seq, res.Term = cur.Seq, cur.Term
			}
			return res, nil, nil
		}
	}
	if r.ExtVersion != nil && cur != nil && (*r.ExtVersion < cur.Version || *r.ExtVersion == cur.Version && !r.ExtGTE) {
		return WriteResult{ID: r.ID, Result: ResultError, Status: 409, Error: errExtVersionConflict,
			Seq: cur.Seq, Term: cur.Term, Version: cur.Version}, nil, nil
	}
	version := int64(1)
	if cur != nil {
		version = cur.Version + 1
	}
	if r.ExtVersion != nil {
		version = *r.ExtVersion
	}
	op := &OpRec{Seq: seq, Term: term, DocID: r.ID, Version: version, Prev: cur}
	res := WriteResult{ID: r.ID, Status: 200, Seq: seq, Term: term, Version: version}
	switch r.Op {
	case OpIndex, OpCreate:
		if !isJSONObject(r.Source) {
			return badReq(r.ID, "source must be a JSON object"), nil, nil
		}
		if r.Op == OpCreate && cur != nil {
			return WriteResult{ID: r.ID, Result: ResultError, Status: 409, Error: "document_already_exists"}, nil, nil
		}
		op.Kind, op.Source, op.Ref = KindIndex, compactJSON(r.Source), r.Ref
		res.Result = ResultUpdated
		if cur == nil {
			res.Result, res.Status = ResultCreated, 201
		}
	case OpUpdate:
		if !isJSONObject(r.Source) {
			return badReq(r.ID, "partial doc must be a JSON object"), nil, nil
		}
		if cur == nil {
			if !r.Upsert {
				return WriteResult{ID: r.ID, Result: ResultNotFound, Status: 404, Error: "document_missing"}, nil, nil
			}
			op.Kind, op.Source = KindIndex, compactJSON(r.Source)
			res.Result, res.Status = ResultCreated, 201
			break
		}
		merged, changed, err := mergeJSON(cur.Source, r.Source)
		if err != nil {
			return badReq(r.ID, err.Error()), nil, nil
		}
		if !changed {
			return WriteResult{ID: r.ID, Result: ResultNoop, Status: 200, Seq: cur.Seq, Term: cur.Term, Version: cur.Version}, nil, nil
		}
		op.Kind, op.Source = KindIndex, merged
		res.Result = ResultUpdated
	case OpDelete:
		if cur == nil {
			return WriteResult{ID: r.ID, Result: ResultNotFound, Status: 404}, nil, nil
		}
		op.Kind = KindDelete
		res.Result = ResultDeleted
	default:
		return badReq(r.ID, "unknown op "+r.Op), nil, nil
	}
	if name != nil {
		op.Name = packName(name.client, r.Serial, name.named, name.floor)
	}
	if err := writeOp(tx, op); err != nil {
		return WriteResult{}, nil, err
	}
	return res, op, nil
}

// writeOp applies op to d/ and appends it to o/; its source is stored
// once, in v/<seq> (or, in storeFormatInline, in both records). A named
// op's name is kept with it (requests.go).
func writeOp(tx *storeTx, op *OpRec) error {
	if err := keepName(tx, op); err != nil {
		return err
	}
	return storeOp(tx, op)
}

// storeOp is writeOp without the op's name: for an op whose name is
// kept already (the ops a copy by pages ends with, FinishCopy).
func storeOp(tx *storeTx, op *OpRec) error {
	var d *DocRec
	if op.Kind == KindIndex {
		d = &DocRec{ID: op.DocID, Term: op.Term, Seq: op.Seq, Version: op.Version, Source: op.Source, Ref: op.Ref}
	}
	if err := setDoc(tx, op.DocID, d); err != nil {
		return err
	}
	if d != nil {
		d.stored = true // setDoc stored it
	}
	if tx.inline {
		return putOp(tx, op) // with its source, as setDoc's record has
	}
	m := *op
	m.Source, m.Ref, m.Size = nil, nil, int64(len(op.Source)) // in v/ or f/<seq> (setDoc) or, a delete, none
	if err := putOp(tx, &m); err != nil {
		return err
	}
	return nil
}

// compactJSON is b without insignificant whitespace: b itself when it
// has none (no copy), else a compacted copy.
func compactJSON(b []byte) []byte {
	if isCompactJSON(b) {
		return b
	}
	var buf bytes.Buffer
	buf.Grow(len(b))
	if json.Compact(&buf, b) != nil {
		return bytes.Clone(b)
	}
	return buf.Bytes()
}

// isCompactJSON reports whether b has no whitespace outside strings.
func isCompactJSON(b []byte) bool {
	in, esc := false, false
	for _, c := range b {
		switch {
		case esc:
			esc = false
		case in:
			if c == '\\' {
				esc = true
			} else if c == '"' {
				in = false
			}
		case c == '"':
			in = true
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			return false
		}
	}
	return true
}

// mergeJSON deep-merges partial into base (objects merge recursively; any
// other value replaces).
func mergeJSON(base, partial []byte) ([]byte, bool, error) {
	var a, p map[string]any
	if err := json.Unmarshal(base, &a); err != nil {
		return nil, false, err
	}
	if err := json.Unmarshal(partial, &p); err != nil {
		return nil, false, err
	}
	orig, _ := json.Marshal(a)
	mergeMaps(a, p)
	out, err := json.Marshal(a)
	if err != nil {
		return nil, false, err
	}
	return out, !bytes.Equal(orig, out), nil
}

func mergeMaps(a, p map[string]any) {
	for k, v := range p {
		if pm, ok := v.(map[string]any); ok {
			if am, ok := a[k].(map[string]any); ok {
				mergeMaps(am, pm)
				continue
			}
		}
		if reflect.DeepEqual(a[k], v) {
			continue
		}
		a[k] = v
	}
}

// ApplyReplica appends ops from the primary of the same term. Ops at or
// below LCP are duplicates and are skipped; the remainder must start at
// LCP+1 and be contiguous. gcp is the primary's global checkpoint.
func (s *Shard) ApplyReplica(sess *Session, term int64, ops []OpRec, gcp uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if term < s.meta.KnownTerm {
		return ErrStaleTerm{Known: s.meta.KnownTerm}
	}
	i := 0
	for i < len(ops) && ops[i].Seq <= s.meta.LCP {
		i++
	}
	ops = ops[i:]
	if len(ops) > 0 && ops[0].Seq != s.meta.LCP+1 {
		return ErrGap{NeedFrom: s.meta.LCP + 1}
	}
	for j := 1; j < len(ops); j++ {
		if ops[j].Seq != ops[j-1].Seq+1 {
			return fmt.Errorf("brief: non-contiguous op frame at %d", ops[j].Seq)
		}
	}
	nm := s.meta
	nm.KnownTerm = max(nm.KnownTerm, term)
	if len(ops) > 0 {
		nm.LCP = ops[len(ops)-1].Seq
	}
	nm.GCP = max(nm.GCP, min(gcp, nm.LCP))
	if len(ops) == 0 && nm == s.meta {
		return nil
	}
	err := s.commitMeta(sess, &nm, func(tx *storeTx) error {
		return applyOps(tx, ops)
	})
	if err == nil && len(ops) > 0 {
		s.keepPending(ops)
		s.kick()
	}
	return err
}

// keepPending keeps the sources of the committed ops' versions kept by
// path for the indexer (pendingBodies). A replica only: the primary has
// just read each file, and holding the bodies costs it more memory
// (measured: RSS 480 MB for 100 MB of files, against 390 MB reading
// each file again) than the second read costs time.
func (s *Shard) keepPending(ops []OpRec) {
	for i := range ops {
		if op := &ops[i]; op.Ref != nil && op.Source != nil {
			s.pending.add(op.Seq, op.Ref, op.Source)
		}
	}
}

// applyOps writes ops, recomputing each before-image from local state.
func applyOps(tx *storeTx, ops []OpRec) error {
	for k := range ops {
		op := ops[k]
		cur, err := getDocHead(tx, op.DocID)
		if err != nil {
			return err
		}
		if cur != nil && cur.Source == nil && tx.inline {
			if err := loadSource(tx, cur); err != nil {
				return err
			}
			cur.stored = true
		}
		op.Prev = cur
		if err := writeOp(tx, &op); err != nil {
			return err
		}
	}
	return nil
}

// ResyncPoint is k = min(primaryGCP, own GCP, LCP): the highest seq below
// which this replica's log is certainly identical to any legitimate
// primary's (TLA+ model, DETAILED_DESIGN §1.2).
func (s *Shard) ResyncPoint(primaryGCP uint64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return min(primaryGCP, s.meta.GCP, s.meta.LCP)
}

// Resync adopts a new term's primary in ONE transaction: roll back every
// op above from-1 (restoring before-images) and install ops (the
// primary's suffix starting at from). There is never a moment at which
// this replica lacks an op it held unless the primary's suffix replaces it.
func (s *Shard) Resync(sess *Session, term int64, from uint64, ops []OpRec, gcp uint64) error {
	if from == 1 {
		if err := s.dropPartialCopy(sess); err != nil {
			return err
		}
	}
	affected := map[string]bool{}
	r, err := s.resyncLocked(sess, term, from, ops, gcp, affected)
	if err != nil {
		return err
	}
	// ops above the resync point may be gone or replaced: readers holding a
	// point in the log must start over (Gen)
	s.gen.Add(1)
	// Lock order is imu before mu; mu is released here.
	s.reindexAfterRewrite(sess, affected, r)
	return nil
}

func (s *Shard) resyncLocked(sess *Session, term int64, from uint64, ops []OpRec, gcp uint64, affected map[string]bool) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if term < s.meta.KnownTerm {
		return 0, ErrStaleTerm{Known: s.meta.KnownTerm}
	}
	if term <= s.meta.SyncedTerm {
		return 0, fmt.Errorf("brief: resync to term %d but already synced to %d", term, s.meta.SyncedTerm)
	}
	k := min(gcp, s.meta.GCP, s.meta.LCP)
	if from == 0 || from-1 > k {
		return 0, ErrResyncPoint{K: k}
	}
	// Before-images below OplogLow are gone; those ops are committed
	// (<= our GCP) and identical everywhere, so keep them.
	r := max(from-1, s.meta.OplogLow-1)
	for len(ops) > 0 && ops[0].Seq <= r {
		ops = ops[1:]
	}
	if len(ops) > 0 && ops[0].Seq != r+1 {
		return 0, ErrGap{NeedFrom: r + 1}
	}
	for j := 1; j < len(ops); j++ {
		if ops[j].Seq != ops[j-1].Seq+1 {
			return 0, fmt.Errorf("brief: non-contiguous resync frame at %d", ops[j].Seq)
		}
	}
	nm := s.meta
	nm.KnownTerm, nm.SyncedTerm = term, term
	nm.LCP = r
	if len(ops) > 0 {
		nm.LCP = ops[len(ops)-1].Seq
	}
	nm.GCP = max(min(nm.GCP, nm.LCP), min(gcp, nm.LCP))
	err := s.commitMeta(sess, &nm, func(tx *storeTx) error {
		if err := rollbackAbove(tx, r, s.meta.LCP, affected); err != nil {
			return err
		}
		for _, op := range ops {
			affected[op.DocID] = true
		}
		return applyOps(tx, ops)
	})
	return r, err
}

// rollbackAbove undoes ops (r, lcp] newest first.
func rollbackAbove(tx *storeTx, r, lcp uint64, affected map[string]bool) error {
	for seq := lcp; seq > r; seq-- {
		b, found, _, _, err := tx.Get(opKey(seq))
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("brief: op %d missing during rollback", seq)
		}
		var op OpRec
		if err := unmarshalMsg(b, &op); err != nil {
			return err
		}
		if err := setDoc(tx, op.DocID, op.Prev); err != nil {
			return err
		}
		if err := dropNamesAbove(tx, &op, r); err != nil {
			return err
		}
		if err := tx.Delete(opKey(seq)); err != nil {
			return err
		}
		if op.Kind == KindIndex && op.Source == nil {
			// the version this op wrote is gone with it
			if err := dropVersion(tx, seq); err != nil {
				return err
			}
		}
		affected[op.DocID] = true
	}
	return nil
}

// OpsFrom returns up to maxOps ops starting at from (at least one if any
// exist, whatever maxBytes says), with their sources and before-images.
func (s *Shard) OpsFrom(sess *Session, from uint64, maxOps, maxBytes int) ([]OpRec, error) {
	return s.opsFrom(sess, from, maxOps, maxBytes, true)
}

// opsFrom is OpsFrom; withPrev false leaves before-images' sources out
// (nil), for a receiver that recomputes before-images itself
// (ApplyReplica, Resync).
func (s *Shard) opsFrom(sess *Session, from uint64, maxOps, maxBytes int, withPrev bool) ([]OpRec, error) {
	m := s.Meta()
	if from < m.OplogLow {
		return nil, ErrOpsTruncated
	}
	var out []OpRec
	var err error
	size := 0
	if !s.rlockDB() {
		return nil, ErrClosed
	}
	verr := sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
		tx.AscendRange(opKey(from), "o0", func(k string, v []byte, _ uint64, _ yogadb.HLC) bool {
			var op OpRec
			if err = unmarshalMsg(v, &op); err != nil {
				return false
			}
			if op.Seq > m.LCP {
				return false
			}
			if len(out) > 0 && len(out) >= maxOps {
				return false
			}
			// a version kept by path ships the body it was written with,
			// while the indexer still holds it
			if err = loadOp(withPending{tx, &s.pending, false}, &op, withPrev); err != nil {
				return false
			}
			if len(out) > 0 && size+op.size() > maxBytes {
				return false
			}
			out = append(out, op)
			size += op.size()
			return true
		})
		return nil
	})
	s.dbmu.RUnlock()
	if err == nil {
		err = verr // a View that failed (an I/O error) read only part
	}
	if err != nil {
		return nil, err
	}
	if len(out) > 0 && out[0].Seq != from {
		return nil, ErrOpsTruncated
	}
	return out, nil
}

// opHead is what the indexer needs of an op: its seq and the doc it
// wrote.
type opHead struct {
	Seq   uint64
	DocID string
}

// opHeadsFrom is OpsFrom for the indexer: the heads of the same ops,
// read without copying their sources.
func (s *Shard) opHeadsFrom(sess *Session, from uint64, maxOps, maxBytes int) ([]opHead, error) {
	m := s.Meta()
	if from < m.OplogLow {
		return nil, ErrOpsTruncated
	}
	var out []opHead
	var err error
	size := 0
	if !s.rlockDB() {
		return nil, ErrClosed
	}
	verr := sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
		tx.AscendRange(opKey(from), "o0", func(k string, v []byte, _ uint64, _ yogadb.HLC) bool {
			// the sources alias v, which the iterator may reuse: only
			// the seq and doc id (a string, so copied) are kept
			var op OpRec
			if err = unmarshalAliasing(v, &op); err != nil {
				return false
			}
			if op.Seq > m.LCP {
				return false
			}
			if len(out) > 0 && (len(out) >= maxOps || size+op.size() > maxBytes) {
				return false
			}
			out = append(out, opHead{op.Seq, op.DocID})
			size += op.size()
			return true
		})
		return nil
	})
	s.dbmu.RUnlock()
	if err == nil {
		err = verr // a View that failed (an I/O error) read only part
	}
	if err != nil {
		return nil, err
	}
	if len(out) > 0 && out[0].Seq != from {
		return nil, ErrOpsTruncated
	}
	return out, nil
}

// SetGCP raises the global checkpoint (never above LCP). It is persisted
// with the next transaction; a lower GCP after a crash is always safe.
func (s *Shard) SetGCP(g uint64) {
	s.mu.Lock()
	s.meta.GCP = max(s.meta.GCP, min(g, s.meta.LCP))
	s.mu.Unlock()
}

// Truncate drops ops at or below min(target, GCP, indexed) - KeepOps.
func (s *Shard) Truncate(sess *Session, target uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.trimWriters(sess); err != nil {
		return err
	}
	floor := min(target, s.meta.GCP, s.indexed.Load())
	for _, pin := range s.pins {
		floor = min(floor, pin) // a point in time needs the ops above its seq
	}
	if floor <= uint64(s.cfg.KeepOps) {
		return nil
	}
	floor -= uint64(s.cfg.KeepOps)
	if floor < s.meta.OplogLow {
		return nil
	}
	// the versions the truncated ops replaced are now unreachable
	var drop []uint64
	var err error
	if !s.rlockDB() {
		return ErrClosed
	}
	verr := sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
		tx.AscendRange(opKey(s.meta.OplogLow), opKey(floor+1), func(k string, v []byte, _ uint64, _ yogadb.HLC) bool {
			var op OpRec
			if err = unmarshalAliasing(v, &op); err != nil {
				return false
			}
			if op.Prev != nil && op.Prev.Source == nil {
				drop = append(drop, op.Prev.Seq)
			}
			return true
		})
		return nil
	})
	s.dbmu.RUnlock()
	if err == nil {
		err = verr // a View that failed (an I/O error) read only part
	}
	if err != nil {
		return err
	}
	nm := s.meta
	nm.OplogLow = floor + 1
	return s.commitMeta(sess, &nm, func(tx *storeTx) error {
		if _, _, err := tx.DeleteRange(true, opKey(s.meta.OplogLow), opKey(floor), true, true); err != nil {
			return err
		}
		for _, seq := range drop {
			if err := dropVersion(tx, seq); err != nil {
				return err
			}
		}
		return nil
	})
}

// Get returns the stored doc, or nil.
func (s *Shard) Get(sess *Session, id string) (*DocRec, error) {
	return s.getLive(sess, id)
}

// CountDocs is the number of documents in the store: its doc keys,
// walked without reading a value.
func (s *Shard) CountDocs(sess *Session) (int64, error) {
	if !s.rlockDB() {
		return 0, ErrClosed
	}
	defer s.dbmu.RUnlock()
	var n int64
	err := sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
		it := tx.NewIter()
		defer it.Close()
		for it.Seek(docKey("")); it.Valid() && it.Key() < "d0"; it.Next() {
			n++
		}
		return nil
	})
	return n, err
}

// DocPage returns docs with id > after, up to about maxBytes (at least one).
func (s *Shard) DocPage(sess *Session, after string, maxBytes int) (docs []DocRec, more bool, err error) {
	start := docKey("")
	if after != "" {
		start = docKey(after) + "\x00"
	}
	size := 0
	if !s.rlockDB() {
		return nil, false, ErrClosed
	}
	verr := sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
		tx.AscendRange(start, "d0", func(k string, v []byte, _ uint64, _ yogadb.HLC) bool {
			if len(docs) > 0 && size >= maxBytes {
				more = true
				return false
			}
			var d DocRec
			if err = unmarshalMsg(v, &d); err != nil {
				return false
			}
			if err = loadSource(tx, &d); err != nil {
				return false
			}
			docs = append(docs, d)
			size += len(v) + len(d.Source)
			return true
		})
		return nil
	})
	s.dbmu.RUnlock()
	if err == nil {
		err = verr // a View that failed (an I/O error) read only part
	}
	return
}

// dropPartialCopy empties a store that holds documents but no op: what a
// copy by pages that stopped half way leaves (ResetForCopy, then some
// pages). Those documents are of no log, and some may be writes their
// giver never committed: a resync from the first op must not build on
// them (TestHandoff_PageCopyStoppedHalfWayLeavesNothing).
func (s *Shard) dropPartialCopy(sess *Session) error {
	if s.Meta().LCP != 0 {
		return nil
	}
	docs, _, err := s.DocPage(sess, "", 1)
	if err != nil || len(docs) == 0 {
		return err
	}
	return s.ResetForCopy(sess)
}

// ResetForCopy empties the replica before a full copy.
func (s *Shard) ResetForCopy(sess *Session) error {
	s.gen.Add(1)
	s.imu.Lock() // lock order: imu, then mu
	defer s.imu.Unlock()
	s.mu.Lock()
	if s.isClosed() {
		s.mu.Unlock()
		return ErrClosed
	}
	if _, err := sess.on(s.db).Clear(true); err != nil {
		s.mu.Unlock()
		return err
	}
	nm := ShardMeta{Index: s.meta.Index, Shard: s.meta.Shard, UUID: s.meta.UUID, KnownTerm: s.meta.KnownTerm, OplogLow: 1, Async: s.meta.Async}
	err := s.commitMeta(sess, &nm, nil)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	s.idx.Close()
	if p := s.bleveDir(); p != "" {
		os.RemoveAll(p)
	}
	s.indexed.Store(0)
	s.pending.dropThrough(^uint64(0))
	return s.openIndex()
}

// InstallDocs stores copied docs.
func (s *Shard) InstallDocs(sess *Session, docs []DocRec) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isClosed() {
		return ErrClosed
	}
	return s.update(sess, func(tx *storeTx) error {
		for i := range docs {
			if err := setDoc(tx, docs[i].ID, &docs[i]); err != nil {
				return err
			}
		}
		return nil
	})
}

// FinishCopy sets the state the copy represents (all ops <= lcp) and
// rebuilds the index from the documents.
//
// The op-log floor is the GCP, not the LCP: resync keeps every op below
// the floor as committed and identical everywhere, which ops above the
// GCP are not (TLC: FloorIsCommitted, DETAILED_DESIGN §16). So the copy
// carries the op records (gcp, lcp], with their before-images, and they
// stay rollbackable. Without them (a giver that no longer has them) the
// floor would have to sit above the GCP: refused.
//
// The pages were read while the giver went on writing, so a document
// may be as any op in (the giver's LCP at the copy's beginning, lcp]
// left it. The ops above the GCP are therefore applied here, in order,
// each with the before-image the giver recorded (not this store's
// document, which may already be the op's own result): the documents
// are then exactly the giver's at lcp.
//
// names and reqLow are the giver's Names as of lcp: what it keeps of
// the names of writes, and its ReqLow. With them this replica keeps
// what the giver keeps and vouches for what the giver vouches for: a
// second try of a write that is in the documents is answered here as
// the giver would answer it (requests.go). reqLow 0 is a copy that
// brings no names.
func (s *Shard) FinishCopy(sess *Session, lcp, gcp uint64, term int64, above []OpRec, names []byte, reqLow uint64) error {
	gcp = min(gcp, lcp)
	if uint64(len(above)) != lcp-gcp {
		return fmt.Errorf("brief: copy end needs the %d ops above GCP %d, got %d", lcp-gcp, gcp, len(above))
	}
	for i, op := range above {
		if op.Seq != gcp+1+uint64(i) {
			return fmt.Errorf("brief: copy end op %d out of order", op.Seq)
		}
	}
	// The indexer is kept out from here to the end of the rebuild: its
	// checkpoint is of before the copy, and once the op log begins at
	// the copy's GCP a pass would look for ops that are not there.
	s.imu.Lock() // lock order: imu, then mu
	defer s.imu.Unlock()
	s.mu.Lock()
	nm := s.meta
	nm.LCP, nm.GCP, nm.OplogLow = lcp, gcp, gcp+1
	nm.ReqLow = reqLow
	if reqLow == 0 {
		// the pages brought documents, not the names of the writes that
		// made them: this replica has no name of an op at or below the
		// GCP, and cannot vouch for a write whose token is below it
		nm.ReqLow = gcp + 1
	}
	nm.KnownTerm, nm.SyncedTerm = max(nm.KnownTerm, term), term
	err := s.commitMeta(sess, &nm, func(tx *storeTx) error {
		if reqLow != 0 {
			if err := installNames(tx, names); err != nil {
				return err
			}
		}
		for i := range above {
			var err error
			if reqLow != 0 {
				err = storeOp(tx, &above[i]) // its name is among names
			} else {
				err = writeOp(tx, &above[i])
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.rebuildIndexLocked(sess)
}

// RebuildIndex re-indexes every document and sets the index checkpoint to
// the current LCP.
func (s *Shard) RebuildIndex(sess *Session) error {
	s.imu.Lock()
	defer s.imu.Unlock()
	return s.rebuildIndexLocked(sess)
}

// reindexAll makes the index anew from the documents, for an indexer
// whose checkpoint is under the op log's floor: the ops it would read
// next are gone (the index was lost, or is older than the store), and
// with them the deletes it has not seen. So the index is emptied first.
func (s *Shard) reindexAll(sess *Session) error {
	s.imu.Lock()
	defer s.imu.Unlock()
	m := s.Meta()
	at := s.indexed.Load()
	if at >= m.LCP || at+1 >= m.OplogLow {
		return nil // no longer so
	}
	logWarnf("brief: shard %s/%d: its index is at seq %d and its op log begins at %d: indexing its documents anew",
		m.Index, m.Shard, at, m.OplogLow)
	s.mu.Lock() // openIndex reads the meta
	s.idx.Close()
	if p := s.bleveDir(); p != "" {
		os.RemoveAll(p)
	}
	s.indexed.Store(0)
	err := s.openIndex()
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.rebuildIndexLocked(sess)
}

// rebuildIndexLocked is RebuildIndex; the caller holds imu.
func (s *Shard) rebuildIndexLocked(sess *Session) error {
	lcp := s.Meta().LCP
	after := ""
	for {
		docs, more, err := s.DocPage(sess, after, 4<<20)
		if err != nil {
			return err
		}
		b := s.idx.NewBatch()
		for i := range docs {
			if err := s.indexDoc(b, &docs[i]); err != nil {
				return err
			}
		}
		if !more {
			b.SetInternal([]byte(briefSeqKey), []byte(fmt.Sprint(lcp)))
		}
		if err := s.idx.Batch(b); err != nil {
			return err
		}
		if !more {
			break
		}
		after = docs[len(docs)-1].ID
	}
	s.indexed.Store(lcp)
	s.pending.dropThrough(lcp)
	s.notifyProgress()
	return nil
}

func (s *Shard) indexDoc(b *bleve.Batch, d *DocRec) error {
	if d.FileError != "" {
		warnFileErr(d.ID, d.FileError) // indexed by title, url and path only
	}
	var file map[string]any // kept by path: the file's document, made without JSON
	if d.fileBody != nil {
		file = fileFields(d.Ref.Path, d.Ref.Rel, d.fileBody)
	}
	em := s.esMap.Load()
	if em == nil {
		em = &esShardMap{mappings: map[string]any{}, fields: map[string]*esField{}}
	}
	src := file
	if src == nil {
		var err error
		if src, err = decodeForIndex(d.Source); err != nil {
			return err
		}
	}
	doc := esBleveDoc(d.ID, src, em.fieldsFor(src))
	if !allFieldOff(s.im) {
		// the index asked for _all (index.brief.all_field)
		doc.AddField(document.NewCompositeFieldWithIndexingOptions("_all", true, nil, nil, index.IndexField))
	}
	return b.IndexAdvanced(doc)
}

// reindexAfterRewrite brings bleve in line after a rollback: the ids whose
// state changed are re-indexed from d/ now, and the indexer restarts from r.
func (s *Shard) reindexAfterRewrite(sess *Session, affected map[string]bool, r uint64) {
	s.imu.Lock()
	defer s.imu.Unlock()
	if s.indexed.Load() > r {
		s.indexed.Store(r)
	}
	b := s.idx.NewBatch()
	for id := range affected {
		d, err := s.getToIndex(sess, id)
		if err != nil {
			continue
		}
		if d == nil {
			b.Delete(id)
		} else {
			s.indexDoc(b, d)
		}
	}
	b.SetInternal([]byte(briefSeqKey), []byte(fmt.Sprint(s.indexed.Load())))
	if err := s.idx.Batch(b); err != nil {
		s.indexFailed(err)
	}
	s.kick()
}

// indexFailed records the error of an indexer pass, and tells those
// that wait for the index.
func (s *Shard) indexFailed(err error) {
	s.idxErr.Store(&idxFault{err})
	s.notifyProgress()
}

func (s *Shard) kick() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Shard) notifyProgress() {
	s.pmu.Lock()
	close(s.progress)
	s.progress = make(chan struct{})
	s.pmu.Unlock()
}

func (s *Shard) progressCh() chan struct{} {
	s.pmu.Lock()
	defer s.pmu.Unlock()
	return s.progress
}

func (s *Shard) indexLoop() {
	defer s.wg.Done()
	sess := NewSession() // the indexer's
	defer sess.Close()
	retry := time.Duration(0)
	for {
		select {
		case <-s.closed:
			return
		case <-s.wake:
		}
		for !s.isClosed() {
			more, err := s.indexOnce(sess)
			if errors.Is(err, ErrOpsTruncated) {
				// the ops above the index's checkpoint are gone
				more, err = true, s.reindexAll(sess)
			}
			if err != nil {
				// kept until a pass works; and it is tried again, also
				// if no write comes to wake the indexer
				s.indexFailed(err)
				retry = min(max(2*retry, 100*time.Millisecond), 5*time.Second)
				time.AfterFunc(retry, s.kick)
				break
			}
			retry = 0
			if s.idxErr.Load() != nil {
				s.idxErr.Store(nil)
			}
			if !more {
				break
			}
		}
	}
}

// indexOnce indexes the next batch of ops; it reports whether it did work.
func (s *Shard) indexOnce(sess *Session) (bool, error) {
	s.imu.Lock()
	defer s.imu.Unlock()
	from := s.indexed.Load() + 1
	lcp := s.Meta().LCP
	if from > lcp {
		return false, nil
	}
	ops, err := s.opHeadsFrom(sess, from, s.cfg.IndexBatch, 16<<20)
	if err != nil || len(ops) == 0 {
		return false, err
	}
	b := s.idx.NewBatch()
	seen := map[string]bool{}
	for i := len(ops) - 1; i >= 0; i-- {
		id := ops[i].DocID
		if seen[id] {
			continue
		}
		seen[id] = true
		d, err := s.getToIndex(sess, id)
		if err != nil {
			return false, err
		}
		if d == nil {
			b.Delete(id)
		} else if err := s.indexDoc(b, d); err != nil {
			return false, err
		}
	}
	last := ops[len(ops)-1].Seq
	b.SetInternal([]byte(briefSeqKey), []byte(fmt.Sprint(last)))
	if err := s.idx.Batch(b); err != nil {
		return false, err
	}
	s.indexed.Store(last)
	s.pending.dropThrough(last)
	s.notifyProgress()
	return true, nil
}

// WaitIndexed blocks until the index reflects seq (or ctx ends).
func (s *Shard) WaitIndexed(ctx context.Context, seq uint64) error {
	// An error the indexer met before this wait began is not this
	// wait's: the indexer tries again now, and only a pass that fails
	// from here on ends the wait.
	before := s.idxErr.Load()
	if before != nil {
		s.kick()
	}
	for {
		ch := s.progressCh()
		if s.indexed.Load() >= seq {
			return nil
		}
		if f := s.idxErr.Load(); f != nil && f != before {
			return f.err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.closed:
			return ErrClosed
		case <-ch:
		}
	}
}

// DocCount is the number of documents in the index.
func (s *Shard) DocCount() (uint64, error) {
	s.imu.Lock()
	defer s.imu.Unlock()
	return s.idx.DocCount()
}

// Close persists meta and closes storage.
func (s *Shard) Close() error {
	var err error
	s.once.Do(func() {
		theSourceCache.dropShard(s)
		s.mu.Lock()
		nm := s.meta
		// clean, unless it still may lack ops from an earlier stop that
		// was not: its replica has not dealt with that yet
		nm.Clean = !s.lostOps.Load()
		// The closing goroutine's session, for the last write, as
		// OpenShard has one for the first.
		closing := NewSession()
		err = s.commitMeta(closing, &nm, nil)
		closing.Close()
		close(s.closed)
		s.mu.Unlock()
		s.wg.Wait()
		s.imu.Lock()
		s.idx.Close()
		s.imu.Unlock()
		// readers outside the wait group hold dbmu shared and check
		// isClosed under it (rlockDB), so none is inside the store now
		s.dbmu.Lock()
		s.db.Close()
		s.dbmu.Unlock()
		s.codec.close() // no writes now: s.closed
	})
	return err
}

// Destroy closes the replica and deletes its directory.
func (s *Shard) Destroy() error {
	s.Close()
	if s.cfg.Dir != "" {
		return os.RemoveAll(s.cfg.Dir)
	}
	return nil
}

// PinOps keeps the op log above seq from truncation until UnpinOps(id).
func (s *Shard) PinOps(id string, seq uint64) {
	s.mu.Lock()
	if s.pins == nil {
		s.pins = map[string]uint64{}
	}
	s.pins[id] = seq
	s.mu.Unlock()
}

func (s *Shard) UnpinOps(id string) {
	s.mu.Lock()
	delete(s.pins, id)
	s.mu.Unlock()
}

// Gen is the doc-store generation: it changes when the store is replaced
// by a full copy and when a resync rewrites the log above its resync
// point, either of which invalidates points in time (PITs, snapshot
// sessions, a split seeder's read).
func (s *Shard) Gen() uint64 { return s.gen.Load() }
