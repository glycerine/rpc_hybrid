package tube

import (
	"fmt"
	"iter"
	"sort"
	"time"

	"github.com/glycerine/rpc_hybrid/tube/leased"
	"github.com/glycerine/vfs"
	"github.com/glycerine/yogadb"
)

//go:generate greenpack

// KVScan is the serializable result set returned by ShowKeys and range scans.
type KVScan struct {
	Leafz []*leased.Leaf `zid:"0"`
}

func newKVScan() *KVScan {
	return &KVScan{}
}

func (s *KVScan) InsertLeaf(lf *leased.Leaf) {
	if s == nil || lf == nil {
		return
	}
	s.Leafz = append(s.Leafz, lf.Clone())
}

func (s *KVScan) Size() int {
	if s == nil {
		return 0
	}
	return len(s.Leafz)
}

func (s *KVScan) sorted(desc bool) []*leased.Leaf {
	if s == nil || len(s.Leafz) == 0 {
		return nil
	}
	leafz := make([]*leased.Leaf, len(s.Leafz))
	copy(leafz, s.Leafz)
	sort.Slice(leafz, func(i, j int) bool {
		if desc {
			return leafz[i].Key > leafz[j].Key
		}
		return leafz[i].Key < leafz[j].Key
	})
	return leafz
}

func (s *KVScan) Ascend() iter.Seq2[Key, *leased.Leaf] {
	return func(yield func(Key, *leased.Leaf) bool) {
		for _, lf := range s.sorted(false) {
			if !yield(Key(lf.Key), lf) {
				return
			}
		}
	}
}

func (s *KVScan) Descend() iter.Seq2[Key, *leased.Leaf] {
	return func(yield func(Key, *leased.Leaf) bool) {
		for _, lf := range s.sorted(true) {
			if !yield(Key(lf.Key), lf) {
				return
			}
		}
	}
}

// KVDir is a read-only view of one directory of a KVStore.
type KVDir struct {
	store *KVStore
	path  Path
}

// Path is the directory's path text.
func (s *KVDir) Path() Key { return s.path.Text() }

func (s *KVDir) Len() int {
	if s == nil || s.store == nil {
		return 0
	}
	scan, err := s.store.scanDirPath(s.path, "", "", false, false, nil)
	if err != nil {
		return 0
	}
	return scan.Size()
}

func (s *KVDir) All() iter.Seq2[Key, *leased.Leaf] {
	return func(yield func(Key, *leased.Leaf) bool) {
		if s == nil || s.store == nil {
			return
		}
		scan, err := s.store.scanDirPath(s.path, "", "", false, false, nil)
		if err != nil {
			return
		}
		for key, leaf := range scan.Ascend() {
			if !yield(key, leaf) {
				return
			}
		}
	}
}

func (s *KVDir) String() (r string) {
	for k, lf := range s.All() {
		r += fmt.Sprintf("%v : %v\n", k, string(lf.Value))
	}
	return
}

// KVRow is one raw row of the store: the portable snapshot image is the
// store's rows in key order.
type KVRow struct {
	K string `zid:"0"`
	V []byte `zid:"1"`
}

// KVStore is the replicated key-value state: a tree of directories,
// each holding leaves (keys) and child directories. See KEYSPACE.md and
// keypath.go for the row layout in yogadb.
//
// Every method names a directory by path text (see ParsePath).
type KVStore struct {
	db *yogadb.FlexDB `msg:"-"`
	// sess is the session through which every call on db is made; use
	// session(). A yogadb.SessionPerGoro belongs to the goroutine that
	// made it, and a store changes hands: it is loaded (Open) or copied
	// (clone, for Inspect) on one goroutine and then served or read on
	// another. So the session is made by the first goroutine to use the
	// store, and whoever prepares a store for another goroutine closes its
	// own when done (handOff), leaving the next user to make one.
	sess         *yogadb.SessionPerGoro `msg:"-"`
	path         string                 `msg:"-"`
	noDisk       bool                   `msg:"-"`
	parTx        *yogadb.WriteTx        `msg:"-"`
	parAppReady  bool                   `msg:"-"`
	parAppIndex  int64                  `msg:"-"`
	parTxFailure error                  `msg:"-"`
	parFault     error                  `msg:"-"`
	parFaultPath string                 `msg:"-"`
	parFS        vfs.FS                 `msg:"-"` // Per-store backend fault injection; nil uses disk.

	// Rows is populated only for portable state snapshots. The live
	// store is yogadb; ordinary persistor saves leave it empty.
	Rows          []KVRow `zid:"0"`
	SnapshotValid bool    `zid:"1"`
}

func newKVStore() (r *KVStore) {
	r = &KVStore{}
	panicOn(r.Open("", true))
	return
}

func newKVStoreAt(path string, noDisk bool) (r *KVStore, err error) {
	r = &KVStore{}
	err = r.Open(path, noDisk)
	return
}

func newKVStoreMemoryPath() string {
	return "tube-kv-mem-" + cryRand15B()
}

func (s *KVStore) Open(path string, noDisk bool) error {
	if s == nil {
		return nil
	}
	if s.parFault != nil {
		return ErrPARRecovering
	}
	if s.parTx != nil {
		return ErrPARConflict
	}
	s.parAppReady = false
	loadSnapshot := s.SnapshotValid
	rows := cloneRows(s.Rows)

	if s.db != nil {
		s.handOff()
		s.db.Close()
		s.db = nil
	}
	if path == "" {
		path = newKVStoreMemoryPath()
	}
	cfg := &yogadb.Config{
		FS:                     s.parFS,
		NoDisk:                 noDisk,
		DisableBackgroundFlush: true,
	}
	db, err := yogadb.OpenFlexDB(path, cfg)
	if err != nil {
		return err
	}
	db.AllowReads()
	s.db = db
	s.path = path
	s.noDisk = noDisk
	if loadSnapshot {
		if err := s.replaceWithSnapshot(rows); err != nil {
			return err
		}
		s.Rows = nil
		s.SnapshotValid = false
	}
	// The loading is done; whoever serves the store makes its own session.
	s.handOff()
	return nil
}

// session returns the store's session, made by the calling goroutine if
// the store has none (see sess).
func (s *KVStore) session() *yogadb.SessionPerGoro {
	if s.sess == nil {
		s.sess = s.db.NewSessionPerGoro()
	}
	return s.sess
}

// handOff closes the session of the goroutine that has finished with the
// store, so that the goroutine it goes to makes its own.
func (s *KVStore) handOff() {
	if s.sess != nil {
		panicOn(s.sess.Close())
		s.sess = nil
	}
}

func (s *KVStore) Attach(path string, noDisk bool) error {
	if s.parFault != nil {
		return ErrPARRecovering
	}
	rows, err := s.snapshotRows()
	if err != nil {
		return err
	}
	s.Rows = rows
	s.SnapshotValid = true
	return s.Open(path, noDisk)
}

func (s *KVStore) Close() {
	if s == nil {
		return
	}
	if s.db == nil {
		return
	}
	if s.parTx != nil {
		panicOn(s.parTx.Rollback())
		s.parTx = nil
	}
	s.handOff()
	s.db.Close()
	s.db = nil
}

func (s *KVStore) isPersistent() bool {
	return s != nil && s.db != nil && !s.noDisk && s.path != ""
}

func (s *KVStore) ensureDB() error {
	if s == nil {
		return fmt.Errorf("nil KVStore")
	}
	if s.db != nil {
		return nil
	}
	return s.Open("", true)
}

func (s *KVStore) PostLoadHook() {
	// Opening the in-memory transport image consumes its portable fields.
	// Preserve them until Attach/Open installs the image at its durable path.
	valid, rows := s.SnapshotValid, s.Rows
	panicOn(s.Open("", true))
	s.SnapshotValid, s.Rows = valid, rows
}

func cloneRows(in []KVRow) []KVRow {
	if len(in) == 0 {
		return nil
	}
	out := make([]KVRow, len(in))
	for i, r := range in {
		out[i] = KVRow{K: r.K, V: append([]byte(nil), r.V...)}
	}
	return out
}

func prefixEnd(prefix string) string {
	if prefix == "" {
		return ""
	}
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] != 0xff {
			b[i]++
			return string(b[:i+1])
		}
	}
	return ""
}

func decodeStoredLeaf(key Key, val []byte) (*leased.Leaf, error) {
	lf := &leased.Leaf{}
	left, err := lf.UnmarshalMsg(val)
	if err != nil {
		return nil, err
	}
	if len(left) != 0 {
		return nil, fmt.Errorf("leased leaf decode left %d extra bytes", len(left))
	}
	lf.Key = string(key)
	return lf, nil
}

// parsePathArg parses path text given to the store. A bad path is a
// validation error: it fails the operation without faulting the store.
func parsePathArg(text Key) (Path, error) {
	return ParsePath(string(text))
}

// rowSizeError reports a row key longer than yogadb.MaxKeySize. It is a
// validation error: the operation fails its ticket without faulting the
// state store.
func rowSizeError(row string) error {
	if n := len(row); n > yogadb.MaxKeySize {
		return &parValidationError{fmt.Errorf("%w: path plus key is %v bytes stored; the limit is %v", ErrKeyTooLarge, n, yogadb.MaxKeySize)}
	}
	return nil
}

// leafSizeError reports whether key in directory pathText fits the store.
func leafSizeError(pathText, key Key) error {
	p, err := parsePathArg(pathText)
	if err != nil {
		return err
	}
	return rowSizeError(leafRow(p, key))
}

// dirSizeError reports whether directory pathText fits the store.
func dirSizeError(pathText Key) error {
	p, err := parsePathArg(pathText)
	if err != nil {
		return err
	}
	return rowSizeError(dirMarkerRow(p))
}

// linkSizeError reports whether a link at path linkText fits the store.
func linkSizeError(linkText Key) error {
	p, err := parsePathArg(linkText)
	if err != nil {
		return err
	}
	if p.IsRoot() {
		return fmt.Errorf("%w: the root cannot be a symbolic link", ErrBadPath)
	}
	return rowSizeError(linkRow(p.Parent(), p[len(p)-1]))
}

// dirExistsTx reports whether directory p exists. The root always does.
func dirExistsTx(tx yogadb.ReadOnlyDB, p Path) (bool, error) {
	if p.IsRoot() {
		return true, nil
	}
	_, found, _, _, err := tx.Get(dirMarkerRow(p))
	return found, err
}

// ensureDirTx makes directory p and any missing ancestors (mkdir -p).
// Invariant I1 (a directory's marker exists only if its ancestors'
// markers do) lets it stop at the first one that exists.
func ensureDirTx(tx *yogadb.WriteTx, p Path) error {
	if p.IsRoot() {
		return nil
	}
	row := dirMarkerRow(p)
	_, found, _, _, err := tx.Get(row)
	if err != nil || found {
		return err
	}
	if err := rowSizeError(row); err != nil {
		return err
	}
	if err := ensureDirTx(tx, p.Parent()); err != nil {
		return err
	}
	_, err = tx.Put(row, dirMarkerValue, 0)
	return err
}

func putLeafTx(tx *yogadb.WriteTx, p Path, lf *leased.Leaf) error {
	if lf == nil {
		return nil
	}
	row := leafRow(p, Key(lf.Key))
	if err := rowSizeError(row); err != nil {
		return err
	}
	b, err := lf.Clone().MarshalMsg(nil)
	if err != nil {
		return err
	}
	if err := ensureDirTx(tx, p); err != nil {
		return err
	}
	_, err = tx.Put(row, b, 0)
	return err
}

func getLeafTx(tx yogadb.ReadOnlyDB, p Path, key Key) (*leased.Leaf, bool, error) {
	val, found, _, _, err := tx.Get(leafRow(p, key))
	if err != nil || !found {
		return nil, false, err
	}
	lf, err := decodeStoredLeaf(key, val)
	if err != nil {
		return nil, false, err
	}
	return lf, true, nil
}

// hasChildDirTx reports whether directory p has a child directory.
func hasChildDirTx(tx yogadb.ReadOnlyDB, p Path) bool {
	found := false
	tx.AscendRange(linkRowsEnd(p), subtreeEnd(p), func(string, []byte, uint64, yogadb.HLC) bool {
		found = true
		return false
	})
	return found
}

// MakeDir makes directory pathText and any missing ancestors. It
// succeeds if the directory exists already.
func (s *KVStore) MakeDir(pathText Key) error {
	p, err := parsePathArg(pathText)
	if err != nil {
		return err
	}
	if err := s.ensureDB(); err != nil {
		return err
	}
	return s.parUpdate(func(tx *yogadb.WriteTx) error {
		w := &linkWalk{}
		real, _, err := w.dir(tx, p)
		if err != nil {
			return err
		}
		if w.dangling != nil {
			return w.dangling
		}
		return ensureDirTx(tx, real)
	})
}

// DeleteDir deletes directory pathText: its keys, its links and its
// marker. Unless recursive, it fails with ErrDirHasChildren if the
// directory has child directories; with recursive it deletes the whole
// subtree. Deleting the root deletes what it holds and leaves the root
// itself, which always exists. Deleting a directory that does not exist
// succeeds. Links on the path are followed, but not a link that the last
// segment names: deleting that is refused.
func (s *KVStore) DeleteDir(pathText Key, recursive bool) error {
	p, err := parsePathArg(pathText)
	if err != nil {
		return err
	}
	if err := s.ensureDB(); err != nil {
		return err
	}
	return s.parUpdate(func(tx *yogadb.WriteTx) error {
		w := &linkWalk{}
		p, exists, isLink, err := w.lastDir(tx, p)
		if err != nil {
			return err
		}
		if isLink {
			return &parValidationError{fmt.Errorf("%w: '%v' is a symbolic link, not a directory; delete it as a key", ErrBadPath, p)}
		}
		if !exists {
			return nil
		}
		if recursive {
			_, _, err = tx.DeleteRange(true, subtreeStart(p), subtreeEnd(p), true, false)
			return err
		}
		if hasChildDirTx(tx, p) {
			return &parValidationError{fmt.Errorf("%w: '%v'", ErrDirHasChildren, p)}
		}
		if _, _, err = tx.DeleteRange(true, leafRowBase(p), linkRowsEnd(p), true, false); err != nil {
			return err
		}
		if p.IsRoot() {
			return nil
		}
		return tx.Delete(dirMarkerRow(p))
	})
}

// MoveDir moves directory oldText, with its whole subtree, to newText,
// making newText's missing ancestors. newText must not exist, and must
// not lie inside oldText. Leaves keep their versions, leases and values.
// Links on both paths are followed, but not a link that either last
// segment names. Links that move keep their targets, as in Unix, unless
// AllowSymlinkBacklink is false: then a moved link's target, which lies
// below the link, moves with it, so links still only point down.
func (s *KVStore) MoveDir(oldText, newText Key) error {
	oldp, err := parsePathArg(oldText)
	if err != nil {
		return err
	}
	newp, err := parsePathArg(newText)
	if err != nil {
		return err
	}
	if oldp.IsRoot() || newp.IsRoot() {
		return fmt.Errorf("%w: cannot move the root directory, or move a directory onto it", ErrBadPath)
	}
	if oldp.Equal(newp) {
		return nil
	}
	if err := s.ensureDB(); err != nil {
		return err
	}
	return s.parUpdate(func(tx *yogadb.WriteTx) error {
		w := &linkWalk{}
		oldReal, exists, isLink, err := w.lastDir(tx, oldp)
		if err != nil {
			return err
		}
		if isLink {
			return &parValidationError{fmt.Errorf("%w: '%v' is a symbolic link, not a directory; to move it, delete it and make it again", ErrBadPath, oldp)}
		}
		if !exists {
			return &parValidationError{fmt.Errorf("error in move directory: '%v' not found", oldp)}
		}
		newParent, _, err := w.dir(tx, newp.Parent())
		if err != nil {
			return err
		}
		if w.dangling != nil {
			return w.dangling
		}
		name := newp[len(newp)-1]
		newReal := newParent.Child(name)
		if oldReal.Equal(newReal) {
			return nil
		}
		if oldReal.Contains(newReal) {
			return &parValidationError{fmt.Errorf("%w: cannot move '%v' inside itself, to '%v'", ErrBadPath, oldReal, newReal)}
		}
		exists, err = dirExistsTx(tx, newReal)
		if err != nil {
			return err
		}
		if exists {
			return &parValidationError{fmt.Errorf("error in move directory: target '%v' already exists", newReal)}
		}
		if _, found, _, _, err := tx.Get(linkRow(newParent, name)); err != nil || found {
			if err != nil {
				return err
			}
			return &parValidationError{fmt.Errorf("%w: '%v' already holds a symbolic link named '%v'", ErrNameInUse, newParent, name)}
		}
		oldp, newp := oldReal, newReal
		oldStart, newStart := subtreeStart(oldp), subtreeStart(newp)
		var rows []KVRow
		var rebaseErr error
		tx.AscendRange(oldStart, subtreeEnd(oldp), func(k string, v []byte, _ uint64, _ yogadb.HLC) bool {
			v = append([]byte(nil), v...)
			if !allowSymlinkBacklink {
				// links only point down, so a moved link's target
				// moves with it (see AllowSymlinkBacklink)
				if _, kind, _, ok := decodeRow(k); ok && kind == rowLink {
					if v, rebaseErr = rebaseTarget(v, oldp, newp); rebaseErr != nil {
						return false
					}
				}
			}
			rows = append(rows, KVRow{K: newStart + k[len(oldStart):], V: v})
			return true
		})
		if rebaseErr != nil {
			return rebaseErr
		}
		// Check every new row's size before the first write, so a move
		// that does not fit fails without a change.
		for _, r := range rows {
			if err := rowSizeError(r.K); err != nil {
				return err
			}
		}
		if _, _, err := tx.DeleteRange(true, oldStart, subtreeEnd(oldp), true, false); err != nil {
			return err
		}
		if err := ensureDirTx(tx, newp.Parent()); err != nil {
			return err
		}
		for _, r := range rows {
			if _, err := tx.Put(r.K, r.V, 0); err != nil {
				return err
			}
		}
		return nil
	})
}

// rebaseTarget moves a link target that lies in oldp to the same place
// in newp. A target outside oldp, from a store made while
// AllowSymlinkBacklink was true, is left as it is.
func rebaseTarget(v []byte, oldp, newp Path) ([]byte, error) {
	target, err := ParsePath(string(v))
	if err != nil {
		return nil, fmt.Errorf("corrupt symbolic link target '%s': %w", v, err)
	}
	if !oldp.Contains(target) {
		return v, nil
	}
	moved := append(append(Path(nil), newp...), target[len(oldp):]...)
	return []byte(moved.String()), nil
}

func (s *KVStore) PutLeaf(pathText Key, lf *leased.Leaf) error {
	p, err := parsePathArg(pathText)
	if err != nil {
		return err
	}
	if err := s.ensureDB(); err != nil {
		return err
	}
	return s.parUpdate(func(tx *yogadb.WriteTx) error {
		w := &linkWalk{}
		real, _, err := w.dir(tx, p)
		if err != nil {
			return err
		}
		if w.dangling != nil {
			return w.dangling
		}
		return putLeafTx(tx, real, lf)
	})
}

func (s *KVStore) DeleteLeaf(pathText, key Key) error {
	p, err := parsePathArg(pathText)
	if err != nil {
		return err
	}
	if err := s.ensureDB(); err != nil {
		return err
	}
	return s.parUpdate(func(tx *yogadb.WriteTx) error {
		w := &linkWalk{}
		real, exists, err := w.dir(tx, p)
		if err != nil || !exists {
			return err
		}
		return tx.Delete(leafRow(real, key))
	})
}

// GetLeaf reads one leaf. With autoDelete, an expired
// auto-delete leaf reads as ErrKeyNotFound.
//
// Specular Bug 4: reads must never mutate replicated
// state. GetLeaf used to move an expired auto-delete leaf
// to the "dead" table and delete it, in a write
// transaction decided by this replica's own clock; a
// leader-local read did so outside the log, so replicas
// diverged. Now expiry only hides the leaf from the reader.
func (s *KVStore) GetLeaf(pathText, key Key, autoDelete bool) (*leased.Leaf, error) {
	var now *time.Time
	if autoDelete {
		tm := time.Now()
		now = &tm
	}
	return s.getLeafAsOf(pathText, key, now)
}

// getLeafAsOf reads one leaf; if now is not nil, an
// auto-delete leaf expired as of now reads as
// ErrKeyNotFound. It never changes the store.
func (s *KVStore) getLeafAsOf(pathText, key Key, now *time.Time) (*leased.Leaf, error) {
	return s.getLeafAt(pathText, key, now, true)
}

// getLeafAt reads one leaf, following links on the path, and with
// followKey a link that key names too.
func (s *KVStore) getLeafAt(pathText, key Key, now *time.Time, followKey bool) (*leased.Leaf, error) {
	p, err := parsePathArg(pathText)
	if err != nil {
		return nil, err
	}
	if err := s.ensureDB(); err != nil {
		return nil, err
	}
	var out *leased.Leaf
	var opErr error
	err = s.parView(func(tx yogadb.ReadOnlyDB) error {
		w := &linkWalk{}
		var err error
		if followKey {
			p, key, err = w.leaf(tx, p, key)
		} else {
			p, _, err = w.dir(tx, p)
		}
		if err != nil {
			return viewErr(err, &opErr)
		}
		if w.dangling != nil {
			return nil // a dangling link: not found
		}
		lf, found, err := getLeafTx(tx, p, key)
		if err != nil || !found {
			return err
		}
		if leafExpiredAutoDelete(p, lf, now) {
			return nil // hidden from readers, but not deleted.
		}
		out = lf
		return nil
	})
	if err == nil {
		err = opErr
	}
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, ErrKeyNotFound
	}
	return out, nil
}

// deadDir is where expired auto-delete leaves were once moved; its
// leaves never expire from view.
var deadDir = Path{"dead"}

// leafExpiredAutoDelete reports whether a reader at time
// now should treat lf as gone. It never changes the store.
func leafExpiredAutoDelete(p Path, lf *leased.Leaf, now *time.Time) bool {
	return now != nil && lf.AutoDelete && !p.Equal(deadDir) && lf.Leasor != "" && lf.LeaseUntilTm.Before(*now)
}

func (s *KVStore) scanDir(pathText Key, start Key, endx Key, descend bool, prefixMode bool, now *time.Time) (*KVScan, error) {
	p, err := parsePathArg(pathText)
	if err != nil {
		return nil, err
	}
	return s.scanDirPath(p, start, endx, descend, prefixMode, now)
}

func (s *KVStore) scanDirPath(p Path, start Key, endx Key, descend bool, prefixMode bool, now *time.Time) (*KVScan, error) {
	if err := s.ensureDB(); err != nil {
		return nil, err
	}
	results := newKVScan()
	var opErr error
	// Specular Bug 4: scans are reads; a read-only view.
	err := s.parView(func(tx yogadb.ReadOnlyDB) error {
		w := &linkWalk{}
		p, exists, err := w.dir(tx, p)
		if err != nil {
			return viewErr(err, &opErr)
		}
		if !exists {
			return ErrKeyNotFound
		}
		base := leafRowBase(p)
		lower := base + string(start)
		var upper string
		switch {
		case prefixMode:
			upper = prefixEnd(lower)
		case endx != "":
			upper = base + string(endx)
		}
		if upper == "" || upper > leafRowsEnd(p) {
			upper = leafRowsEnd(p)
		}
		var scanErr error
		visit := func(k string, val []byte) bool {
			key := Key(k[len(base):])
			lf, err := decodeStoredLeaf(key, val)
			if err != nil {
				scanErr = err
				return false
			}
			if !leafExpiredAutoDelete(p, lf, now) {
				results.InsertLeaf(lf)
			}
			return true
		}
		if !descend {
			tx.AscendRange(lower, upper, func(k string, val []byte, _ uint64, _ yogadb.HLC) bool {
				return visit(k, val)
			})
			return scanErr
		}
		tx.Descend(upper, func(k string, val []byte, _ uint64, _ yogadb.HLC) bool {
			if k >= upper {
				return true
			}
			if k < lower {
				return false
			}
			return visit(k, val)
		})
		return scanErr
	})
	if err == nil {
		err = opErr
	}
	if err != nil {
		return nil, err
	}
	return results, nil
}

// ShowKeys lists the keys of directory pathText, hiding expired
// auto-delete leaves.
func (s *KVStore) ShowKeys(pathText Key) (*KVScan, error) {
	now := time.Now()
	return s.scanDir(pathText, "", "", false, false, &now)
}

// ListDir lists the child directories and the symbolic links of
// pathText, following links to it. Each is returned as a leaf whose Key
// is its name: a directory has Vtype VtypeDir and no value; a link has
// Vtype VtypeSymlink and its target's path text as value.
func (s *KVStore) ListDir(pathText Key) (*KVScan, error) {
	p, err := parsePathArg(pathText)
	if err != nil {
		return nil, err
	}
	if err := s.ensureDB(); err != nil {
		return nil, err
	}
	results := newKVScan()
	var opErr error
	err = s.parView(func(tx yogadb.ReadOnlyDB) error {
		w := &linkWalk{}
		p, exists, err := w.dir(tx, p)
		if err != nil {
			return viewErr(err, &opErr)
		}
		if !exists {
			return ErrKeyNotFound
		}
		links, targets := linksTx(tx, p)
		for i, name := range links {
			results.InsertLeaf(leased.NewLeaf(string(name), []byte(targets[i]), VtypeSymlink))
		}
		names, err := childDirsTx(tx, p)
		for _, name := range names {
			results.InsertLeaf(leased.NewLeaf(string(name), nil, VtypeDir))
		}
		return err
	})
	if err == nil {
		err = opErr
	}
	if err != nil {
		return nil, err
	}
	return results, nil
}

// childDirsTx lists p's child directories in order. It reads one row per
// child: after each child it seeks past that child's whole subtree.
func childDirsTx(tx yogadb.ReadOnlyDB, p Path) (names []Key, err error) {
	enc := subtreeStart(p)
	lo, hi := linkRowsEnd(p), subtreeEnd(p)
	for {
		var next string
		found := false
		tx.AscendRange(lo, hi, func(k string, _ []byte, _ uint64, _ yogadb.HLC) bool {
			next, found = k, true
			return false
		})
		if !found {
			return
		}
		name, ok := firstSegmentAfter(next, enc)
		if !ok {
			return names, fmt.Errorf("corrupt key-value row %q below '%v'", next, p)
		}
		names = append(names, name)
		lo = subtreeEnd(p.Child(name))
	}
}

// pathLeaf is a leaf with the directory it is in.
type pathLeaf struct {
	dir  Path
	leaf *leased.Leaf
}

// subtreeLeaves returns every leaf in directory pathText, and with
// recursive, every leaf below it too. It resolves the path as DeleteDir
// and MoveDir do; a path naming a link, or nothing, has no leaves.
func (s *KVStore) subtreeLeaves(pathText Key, recursive bool) ([]pathLeaf, error) {
	p, err := parsePathArg(pathText)
	if err != nil {
		return nil, err
	}
	if err := s.ensureDB(); err != nil {
		return nil, err
	}
	var out []pathLeaf
	var opErr error
	err = s.parView(func(tx yogadb.ReadOnlyDB) error {
		w := &linkWalk{}
		p, exists, _, err := w.lastDir(tx, p)
		if err != nil {
			return viewErr(err, &opErr)
		}
		if !exists {
			return nil
		}
		lo, hi := leafRowBase(p), leafRowsEnd(p)
		if recursive {
			lo, hi = subtreeStart(p), subtreeEnd(p)
		}
		var scanErr error
		tx.AscendRange(lo, hi, func(k string, val []byte, _ uint64, _ yogadb.HLC) bool {
			dir, kind, key, ok := decodeRow(k)
			if !ok {
				scanErr = fmt.Errorf("corrupt key-value row %q", k)
				return false
			}
			if kind != rowLeaf {
				return true
			}
			lf, err := decodeStoredLeaf(key, val)
			if err != nil {
				scanErr = err
				return false
			}
			out = append(out, pathLeaf{dir: dir, leaf: lf})
			return true
		})
		return scanErr
	})
	if err == nil {
		err = opErr
	}
	return out, err
}

// Len is the number of leaves in the store.
func (s *KVStore) Len() int {
	rows, err := s.snapshotRows()
	if err != nil {
		return 0
	}
	n := 0
	for _, r := range rows {
		if _, kind, _, ok := decodeRow(r.K); ok && kind == rowLeaf {
			n++
		}
	}
	return n
}

// All yields every directory in path order, the root first.
func (s *KVStore) All() iter.Seq2[Key, *KVDir] {
	return func(yield func(Key, *KVDir) bool) {
		rows, err := s.snapshotRows()
		if err != nil {
			return
		}
		if !yield(Path(nil).Text(), &KVDir{store: s}) {
			return
		}
		for _, r := range rows {
			p, kind, _, ok := decodeRow(r.K)
			if !ok || kind != rowMarker {
				continue
			}
			if !yield(p.Text(), &KVDir{store: s, path: p}) {
				return
			}
		}
	}
}

func (s *KVStore) String() (r string) {
	if s == nil {
		return "<nil>"
	}
	rows, err := s.snapshotRows()
	if err != nil {
		return fmt.Sprintf("<KVStore error: %v>", err)
	}
	for _, row := range rows {
		p, kind, key, ok := decodeRow(row.K)
		if ok && kind == rowLink {
			r += fmt.Sprintf("path:'%v' link:'%v' -> '%v'\n", p, key, string(row.V))
		}
		if !ok || kind != rowLeaf {
			continue
		}
		leaf, err := decodeStoredLeaf(key, row.V)
		if err != nil {
			continue
		}
		r += fmt.Sprintf("path:'%v' key:'%v' value:'%v' vtype:'%v'\n", p, leaf.Key, string(leaf.Value), leaf.Vtype)
	}
	return
}

// mustDirLeaves returns the leaves of directory pathText, or nil.
func (s *KVStore) mustDirLeaves(pathText Key) []*leased.Leaf {
	scan, err := s.scanDir(pathText, "", "", false, false, nil)
	if err != nil {
		return nil
	}
	return scan.sorted(false)
}

// Merge copies every row of r into s.
func (s *KVStore) Merge(r *KVStore) {
	if s == nil || r == nil {
		return
	}
	rows, err := r.snapshotRows()
	panicOn(err)
	panicOn(s.ensureDB())
	panicOn(s.parUpdate(func(tx *yogadb.WriteTx) error {
		for _, row := range rows {
			if _, err := tx.Put(row.K, row.V, 0); err != nil {
				return err
			}
		}
		return nil
	}))
}

func (s *KVStore) clone() (r *KVStore) {
	if s != nil && s.parFault != nil {
		// Inspection/cloning must not turn unavailable rows into a valid empty
		// portable snapshot at the saved LastApplied boundary.
		r = &KVStore{Rows: cloneRows(s.Rows), SnapshotValid: s.SnapshotValid}
		r.PostLoadHook()
		r.parFault, r.parFaultPath = s.parFault, s.parFaultPath
		return r
	}
	rows, err := s.snapshotRows()
	panicOn(err)
	r = &KVStore{Rows: cloneRows(rows), SnapshotValid: true}
	panicOn(r.Open("", true))
	r.Rows = cloneRows(rows)
	r.SnapshotValid = true
	return
}

// snapshotRows copies out every row of the tree, in key order.
func (s *KVStore) snapshotRows() (rows []KVRow, err error) {
	if s == nil {
		return nil, nil
	}
	if err = s.ensureDB(); err != nil {
		return nil, err
	}
	err = s.parView(func(tx yogadb.ReadOnlyDB) error {
		tx.AscendRange(kvRowPrefix, kvRowEnd, func(k string, val []byte, _ uint64, _ yogadb.HLC) bool {
			rows = append(rows, KVRow{K: k, V: append([]byte(nil), val...)})
			return true
		})
		return nil
	})
	return
}

func (s *KVStore) replaceWithSnapshot(rows []KVRow) error {
	if err := s.ensureDB(); err != nil {
		return err
	}
	return s.parUpdate(func(tx *yogadb.WriteTx) error {
		if _, err := tx.Clear(true); err != nil {
			return err
		}
		for _, r := range rows {
			if _, err := tx.Put(r.K, r.V, 0); err != nil {
				return err
			}
		}
		return nil
	})
}

// readAsOf is the time at which a read decides lease
// expiry: the log entry time for a logged command (the
// same on every replica), else the local clock.
func readAsOf(tkt *Ticket) time.Time {
	if tkt != nil && !tkt.RaftLogEntryTm.IsZero() {
		return tkt.RaftLogEntryTm
	}
	return time.Now()
}

func (state *RaftState) kvstoreRangeScan(tkt *Ticket, path, tktKey, tktKeyEndx Key, descend bool) (results *KVScan, err error) {
	if state == nil || state.KVstore == nil {
		return nil, ErrKeyNotFound
	}
	now := readAsOf(tkt)
	return state.KVstore.scanDir(path, tktKey, tktKeyEndx, descend, false, &now)
}

func (state *RaftState) kvstorePrefixScan(tkt *Ticket, path, tktPrefix Key, descend bool) (results *KVScan, err error) {
	if state == nil || state.KVstore == nil {
		return nil, ErrKeyNotFound
	}
	now := readAsOf(tkt)
	return state.KVstore.scanDir(path, tktPrefix, "", descend, true, &now)
}

func (state *RaftState) KVStoreRead(tkt *Ticket, path, tktKey Key) ([]byte, string, error) {
	lf, err := state.KVStoreReadLeaf(tkt, path, tktKey)
	if err != nil {
		return nil, "", err
	}
	return lf.Value, lf.Vtype, nil
}

func (state *RaftState) KVStoreReadLeaf(tkt *Ticket, path, tktKey Key) (*leased.Leaf, error) {
	if state == nil || state.KVstore == nil {
		return nil, ErrKeyNotFound
	}
	// Specular Bug 4: when applying a logged command, decide
	// expiry from the log entry's time so every replica
	// decides the same; only an unlogged (leader-local)
	// read uses the local clock.
	now := readAsOf(tkt)
	return state.KVstore.getLeafAsOf(path, tktKey, &now)
}

// KVStoreReadLeafNoFollow is KVStoreReadLeaf without following a link
// that tktKey names: DeleteKey removes the link itself.
func (state *RaftState) KVStoreReadLeafNoFollow(tkt *Ticket, path, tktKey Key) (*leased.Leaf, error) {
	if state == nil || state.KVstore == nil {
		return nil, ErrKeyNotFound
	}
	now := readAsOf(tkt)
	return state.KVstore.getLeafAt(path, tktKey, &now, false)
}

func (state *RaftState) ensureDeadzone() error {
	if state == nil || state.KVstore == nil {
		return ErrKeyNotFound
	}
	return state.KVstore.MakeDir(deadDir.Text())
}

func (state *RaftState) DumpStdoutAnnotatePath(path string) {
	if state == nil {
		fmt.Printf("\n(none) empty RaftState from path '%v'.\n", path)
	} else {
		fmt.Printf("\nRaftState from path '%v':\n%v\n", path, state.String())
		if state.KVstore != nil {
			fmt.Printf("KVstore: (len %v)\n", state.KVstore.Len())
			for dir, tab := range state.KVstore.All() {
				fmt.Printf("    directory '%v' (len %v):\n", dir, tab.Len())
				var extra string
				for key, leaf := range tab.All() {
					if leaf.Leasor == "" {
						extra = ""
					} else {
						extra = fmt.Sprintf("[LeaseEpoch: %v, Leasor:'%v'; until '%v' (in %v; t0: '%v')] WriteRaftLogIndex:%v", leaf.LeaseEpoch, leaf.Leasor, nice(leaf.LeaseUntilTm), leaf.LeaseUntilTm.Sub(time.Now()), nice(leaf.LeaseEpochT0), leaf.WriteRaftLogIndex)
					}
					fmt.Printf("       key: '%v' (version %v): %v%v\n", key, leaf.Version, extra, StringFromVtype(leaf.Value, leaf.Vtype))
				}
			}
		} else {
			fmt.Printf("(nil KVstore)\n")
		}
	}
}
