package brief

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/glycerine/greenpack/msgp"
)

// Versioned is one control-plane record.
type Versioned struct {
	Key     string
	Val     []byte
	Version int64
}

// ControlPlane is the small, linearizable, CAS-capable store that holds
// placement (Tube in production; MemControlPlane in tests). Nothing whose
// rate scales with traffic may be written to it.
type ControlPlane interface {
	Get(ctx context.Context, table, key string) (Versioned, error)
	// CAS writes val iff the record's current version equals oldVersion
	// (0: the record must not exist). It returns the new version.
	CAS(ctx context.Context, table, key string, oldVersion int64, val []byte) (int64, error)
	Delete(ctx context.Context, table, key string, oldVersion int64) error
	List(ctx context.Context, table string) ([]Versioned, error)
	// ListPrefix lists the table's records whose keys begin with prefix.
	ListPrefix(ctx context.Context, table, prefix string) ([]Versioned, error)
}

// prefixEnd is the least key above every key beginning with prefix (""
// if there is none: no bound).
func prefixEnd(prefix string) string {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1])
		}
	}
	return ""
}

// MemControlPlane is an in-memory ControlPlane with fault injection.
type MemControlPlane struct {
	mu       sync.Mutex
	tables   map[string]map[string]Versioned
	ver      int64
	failNext int
	down     bool
	writes   int64
	reads    int64
	keyW     map[string]int64
	path     string // if set, every write is persisted here before it is acknowledged
}

func NewMemControlPlane() *MemControlPlane {
	return &MemControlPlane{tables: map[string]map[string]Versioned{}}
}

// OpenFileControlPlane is a MemControlPlane persisted to one file (a
// greenpack CPSnapshot, replaced atomically on every write). It serves
// single-machine clusters (tests, brief serve -memonly); production uses Tube.
func OpenFileControlPlane(path string) (*MemControlPlane, error) {
	m := NewMemControlPlane()
	m.path = path
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return m, nil
	}
	if err != nil {
		return nil, err
	}
	var snap CPSnapshot
	if err := unmarshalMsg(b, &snap); err != nil {
		return nil, fmt.Errorf("brief: control plane file %s: %w", path, err)
	}
	m.ver = snap.Ver
	for _, e := range snap.Entries {
		if m.tables[e.Table] == nil {
			m.tables[e.Table] = map[string]Versioned{}
		}
		m.tables[e.Table][e.Key] = Versioned{Key: e.Key, Val: e.Val, Version: e.Version}
	}
	return m, nil
}

func (m *MemControlPlane) persistLocked() error {
	if m.path == "" {
		return nil
	}
	snap := CPSnapshot{Ver: m.ver}
	for tn, t := range m.tables {
		for k, v := range t {
			snap.Entries = append(snap.Entries, CPEntry{Table: tn, Key: k, Val: v.Val, Version: v.Version})
		}
	}
	b, err := snap.MarshalMsg(nil)
	if err != nil {
		return err
	}
	tmp := m.path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, m.path)
}

// FailNext makes the next n calls fail with ErrUnavailable.
func (m *MemControlPlane) FailNext(n int) { m.mu.Lock(); m.failNext = n; m.mu.Unlock() }

// SetDown makes every call fail with ErrUnavailable while down.
func (m *MemControlPlane) SetDown(d bool) { m.mu.Lock(); m.down = d; m.mu.Unlock() }

// Writes counts successful CAS and Delete calls.
func (m *MemControlPlane) Writes() int64 { m.mu.Lock(); defer m.mu.Unlock(); return m.writes }

// KeyWrites counts successful CAS writes of one key.
func (m *MemControlPlane) KeyWrites(table, key string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.keyW[table+"/"+key]
}

// Reads counts Get and List calls.
func (m *MemControlPlane) Reads() int64 { m.mu.Lock(); defer m.mu.Unlock(); return m.reads }

func (m *MemControlPlane) fault() error {
	if m.down {
		return ErrUnavailable
	}
	if m.failNext > 0 {
		m.failNext--
		return ErrUnavailable
	}
	return nil
}

func (m *MemControlPlane) Get(ctx context.Context, table, key string) (Versioned, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fault(); err != nil {
		return Versioned{}, err
	}
	m.reads++
	v, ok := m.tables[table][key]
	if !ok {
		return Versioned{}, ErrNotFound
	}
	v.Val = bytes.Clone(v.Val)
	return v, nil
}

func (m *MemControlPlane) CAS(ctx context.Context, table, key string, oldVersion int64, val []byte) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fault(); err != nil {
		return 0, err
	}
	t := m.tables[table]
	if t == nil {
		t = map[string]Versioned{}
		m.tables[table] = t
	}
	cur, ok := t[key]
	if !ok && oldVersion != 0 || ok && cur.Version != oldVersion {
		return 0, ErrCASConflict
	}
	m.ver++
	t[key] = Versioned{Key: key, Val: bytes.Clone(val), Version: m.ver}
	if err := m.persistLocked(); err != nil {
		if ok {
			t[key] = cur
		} else {
			delete(t, key)
		}
		return 0, fmt.Errorf("%w: persist: %v", ErrUnavailable, err)
	}
	m.writes++
	if m.keyW == nil {
		m.keyW = map[string]int64{}
	}
	m.keyW[table+"/"+key]++
	return m.ver, nil
}

func (m *MemControlPlane) Delete(ctx context.Context, table, key string, oldVersion int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fault(); err != nil {
		return err
	}
	cur, ok := m.tables[table][key]
	if !ok {
		return ErrNotFound
	}
	if cur.Version != oldVersion {
		return ErrCASConflict
	}
	delete(m.tables[table], key)
	if err := m.persistLocked(); err != nil {
		m.tables[table][key] = cur
		return fmt.Errorf("%w: persist: %v", ErrUnavailable, err)
	}
	m.writes++
	return nil
}

func (m *MemControlPlane) List(ctx context.Context, table string) ([]Versioned, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fault(); err != nil {
		return nil, err
	}
	m.reads++
	var r []Versioned
	for _, v := range m.tables[table] {
		v.Val = bytes.Clone(v.Val)
		r = append(r, v)
	}
	sort.Slice(r, func(i, j int) bool { return r[i].Key < r[j].Key })
	return r, nil
}

func (m *MemControlPlane) ListPrefix(ctx context.Context, table, prefix string) ([]Versioned, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fault(); err != nil {
		return nil, err
	}
	m.reads++
	var r []Versioned
	for k, v := range m.tables[table] {
		if strings.HasPrefix(k, prefix) {
			v.Val = bytes.Clone(v.Val)
			r = append(r, v)
		}
	}
	sort.Slice(r, func(i, j int) bool { return r[i].Key < r[j].Key })
	return r, nil
}

// GetRecord reads and JSON-decodes a record, returning its version.
func GetRecord(ctx context.Context, cp ControlPlane, table, key string, into msgp.Unmarshaler) (int64, error) {
	v, err := cp.Get(ctx, table, key)
	if err != nil {
		return 0, err
	}
	return v.Version, unmarshalMsg(v.Val, into)
}

// UpdateRecord is the read-modify-CAS loop every control-plane writer uses.
// mutate receives the current record (nil if absent) and returns the new
// one, or ErrNoChange to write nothing. Conflicts are retried; transient
// unavailability is retried until ctx ends.
func UpdateRecord[T any, PT interface {
	*T
	Msg
}](ctx context.Context, cp ControlPlane, table, key string, mutate func(old *T) (*T, error)) (*T, error) {
	backoff := time.Millisecond
	for attempt := 0; ; attempt++ {
		var old *T
		var ver int64
		v, err := cp.Get(ctx, table, key)
		switch {
		case err == nil:
			old = new(T)
			if err := unmarshalMsg(v.Val, PT(old)); err != nil {
				return nil, err
			}
			ver = v.Version
		case errors.Is(err, ErrNotFound):
		default:
			if !sleepCtx(ctx, &backoff) {
				return nil, err
			}
			continue
		}
		nw, err := mutate(old)
		if err != nil {
			return nil, err
		}
		b, err := PT(nw).MarshalMsg(nil)
		if err != nil {
			return nil, err
		}
		_, err = cp.CAS(ctx, table, key, ver, b)
		if err == nil {
			return nw, nil
		}
		if attempt > 100 {
			return nil, err
		}
		if !errors.Is(err, ErrCASConflict) && !sleepCtx(ctx, &backoff) {
			return nil, err
		}
	}
}

func sleepCtx(ctx context.Context, backoff *time.Duration) bool {
	t := time.NewTimer(*backoff)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
	}
	if *backoff < 200*time.Millisecond {
		*backoff *= 2
	}
	return true
}

// BumpVersion increments brief-ctl/version; every placement change bumps it.
func BumpVersion(ctx context.Context, cp ControlPlane) (int64, error) {
	r, err := UpdateRecord(ctx, cp, TableCtl, KeyVersion, func(old *VersionRec) (*VersionRec, error) {
		if old == nil {
			return &VersionRec{V: 1}, nil
		}
		return &VersionRec{V: old.V + 1}, nil
	})
	if err != nil {
		return 0, err
	}
	return r.V, nil
}

// ReadVersion reads brief-ctl/version (0 if never bumped).
func ReadVersion(ctx context.Context, cp ControlPlane) (int64, error) {
	var r VersionRec
	_, err := GetRecord(ctx, cp, TableCtl, KeyVersion, &r)
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	return r.V, err
}
