package brief

import (
	"os"
	"time"

	"github.com/glycerine/vfs"
	"github.com/glycerine/yogadb"
)

// BRIEF_TEST_FSYNC_DELAY=4ms makes every yogadb file sync (Sync,
// SyncData, SyncTo) sleep that long first, to emulate a machine whose
// fsync is slow: macOS's F_FULLFSYNC costs about 4 ms on an M5 Pro
// against 0.5 ms here (BenchmarkFsync). Timing-sensitive failures seen
// only on such machines can then be reproduced on this one.
func init() {
	d, err := time.ParseDuration(os.Getenv("BRIEF_TEST_FSYNC_DELAY"))
	if err != nil || d <= 0 {
		return
	}
	yogaConfigHook = func(c *yogadb.Config) { c.FS = slowSyncFS{vfs.Default, d} }
}

type slowSyncFS struct {
	vfs.FS
	d time.Duration
}

type slowSyncFile struct {
	vfs.File
	d time.Duration
}

func (f slowSyncFile) Sync() error     { time.Sleep(f.d); return f.File.Sync() }
func (f slowSyncFile) SyncData() error { time.Sleep(f.d); return f.File.SyncData() }
func (f slowSyncFile) SyncTo(n int64) (bool, error) {
	time.Sleep(f.d)
	return f.File.SyncTo(n)
}

func (s slowSyncFS) wrap(f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return slowSyncFile{f, s.d}, nil
}

func (s slowSyncFS) Create(name string, c vfs.DiskWriteCategory) (vfs.File, error) {
	return s.wrap(s.FS.Create(name, c))
}
func (s slowSyncFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	return s.wrap(s.FS.Open(name, opts...))
}
func (s slowSyncFS) OpenReadWrite(name string, c vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	return s.wrap(s.FS.OpenReadWrite(name, c, opts...))
}
func (s slowSyncFS) OpenDir(name string) (vfs.File, error) { return s.wrap(s.FS.OpenDir(name)) }
func (s slowSyncFS) ReuseForWrite(old, name string, c vfs.DiskWriteCategory) (vfs.File, error) {
	return s.wrap(s.FS.ReuseForWrite(old, name, c))
}
