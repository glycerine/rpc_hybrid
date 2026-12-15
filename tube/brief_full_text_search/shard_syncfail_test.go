package brief

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/glycerine/vfs"
	"github.com/glycerine/yogadb"
)

// failSyncFS fails every sync of the files a store opens through it while
// fail is set, as a disk returning EIO would.
type failSyncFS struct {
	vfs.FS
	fail *atomic.Bool
}

type failSyncFile struct {
	vfs.File
	fail *atomic.Bool
}

var errInjectedSync = errors.New("injected sync EIO")

func (f failSyncFile) Sync() error {
	if f.fail.Load() {
		return errInjectedSync
	}
	return f.File.Sync()
}

func (f failSyncFile) SyncData() error {
	if f.fail.Load() {
		return errInjectedSync
	}
	return f.File.SyncData()
}

func (f failSyncFile) SyncTo(n int64) (bool, error) {
	if f.fail.Load() {
		return false, errInjectedSync
	}
	return f.File.SyncTo(n)
}

func (s failSyncFS) wrap(f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return failSyncFile{f, s.fail}, nil
}

func (s failSyncFS) Create(name string, c vfs.DiskWriteCategory) (vfs.File, error) {
	return s.wrap(s.FS.Create(name, c))
}

func (s failSyncFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	return s.wrap(s.FS.Open(name, opts...))
}

func (s failSyncFS) OpenReadWrite(name string, c vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	return s.wrap(s.FS.OpenReadWrite(name, c, opts...))
}

func (s failSyncFS) OpenDir(name string) (vfs.File, error) { return s.wrap(s.FS.OpenDir(name)) }

func (s failSyncFS) ReuseForWrite(old, name string, c vfs.DiskWriteCategory) (vfs.File, error) {
	return s.wrap(s.FS.ReuseForWrite(old, name, c))
}

// TestShard_SyncFailsAfterCommit: a durable write commits its batch to
// the store and then syncs it. When only the sync failed, the batch (its
// documents, ops and new meta) was in the store, but the shard kept its old
// meta: the next write took the same seq, overwrote the first's op and
// source records, and the first document read back the second's source.
// The shard adopts what it committed, and the write's outcome is unknown
// (it is in the store, perhaps not durably), not failed.
func TestShard_SyncFailsAfterCommit(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	var fail atomic.Bool
	saved := yogaConfigHook
	defer func() { yogaConfigHook = saved }()
	yogaConfigHook = func(c *yogadb.Config) { c.FS = failSyncFS{vfs.Default, &fail} }
	sh, err := OpenShard(ShardConfig{Key: ShardKey{"i", 0}, UUID: "u", Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer sh.Close()

	fail.Store(true)
	_, _, err = sh.ApplyPrimary(sess, 1, []WriteReq{{Op: OpIndex, ID: "a", Source: []byte(`{"who":"A"}`)}})
	fail.Store(false)
	if err == nil {
		t.Fatal("write with a failing sync: no error")
	}
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("write with a failing sync: %v; want ErrOutcomeUnknown (it was committed)", err)
	}
	if lcp := sh.Meta().LCP; lcp != 1 {
		t.Errorf("after the committed write: meta LCP %d; want 1, the store's", lcp)
	}
	if _, _, err := sh.ApplyPrimary(sess, 1, []WriteReq{{Op: OpIndex, ID: "b", Source: []byte(`{"who":"B"}`)}}); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{"a": `{"who":"A"}`, "b": `{"who":"B"}`} {
		d, err := sh.Get(sess, id)
		if err != nil || d == nil {
			t.Fatalf("Get(%s): %v, %v", id, d, err)
		}
		if string(d.Source) != want {
			t.Errorf("Get(%s): source %s at seq %d; want %s", id, d.Source, d.Seq, want)
		}
	}
	if lcp := sh.Meta().LCP; lcp != 2 {
		t.Errorf("after two writes: LCP %d; want 2", lcp)
	}
}
