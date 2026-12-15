package brief

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/glycerine/vfs"
	"github.com/glycerine/yogadb"
)

// countSyncFS counts the syncs of every file a store opens through it.
type countSyncFS struct {
	vfs.FS
	n *atomic.Int64
}

type countSyncFile struct {
	vfs.File
	n *atomic.Int64
}

func (f countSyncFile) Sync() error     { f.n.Add(1); return f.File.Sync() }
func (f countSyncFile) SyncData() error { f.n.Add(1); return f.File.SyncData() }
func (f countSyncFile) SyncTo(n int64) (bool, error) {
	f.n.Add(1)
	return f.File.SyncTo(n)
}

func (s countSyncFS) wrap(f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return countSyncFile{f, s.n}, nil
}

func (s countSyncFS) Create(name string, c vfs.DiskWriteCategory) (vfs.File, error) {
	return s.wrap(s.FS.Create(name, c))
}
func (s countSyncFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	return s.wrap(s.FS.Open(name, opts...))
}
func (s countSyncFS) OpenReadWrite(name string, c vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	return s.wrap(s.FS.OpenReadWrite(name, c, opts...))
}
func (s countSyncFS) OpenDir(name string) (vfs.File, error) { return s.wrap(s.FS.OpenDir(name)) }
func (s countSyncFS) ReuseForWrite(old, name string, c vfs.DiskWriteCategory) (vfs.File, error) {
	return s.wrap(s.FS.ReuseForWrite(old, name, c))
}

// An on-disk shard's store syncs only when Brief syncs it: yogadb's
// background flusher, which flushes the memtable and fsyncs on its own
// timer, is off. Brief already syncs every commit (durable) or every
// sync interval (async), so the flusher only added fsyncs, and it would
// defeat a load that defers every sync to its end.
func TestShard_StoreSyncsOnlyWhenBriefSyncs(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	var syncs atomic.Int64
	saved := yogaConfigHook
	defer func() { yogaConfigHook = saved }()
	yogaConfigHook = func(c *yogadb.Config) {
		if saved != nil {
			saved(c)
		}
		c.FS = countSyncFS{vfs.Default, &syncs}
		c.BackgroundFlushInterval = 20 * time.Millisecond // would flush often, if it ran
	}
	s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.SetDurability(sess, true, time.Hour)         // async, and Brief's syncer will not run in this test
	before, briefBefore := syncs.Load(), s.Syncs() // the open's own durable meta write is not counted
	for i := range 20 {
		mustApply(sess, t, s, 1, idx(string(rune('a'+i)), "t", "alpha beta"))
	}
	waitIdx(t, s)
	time.Sleep(500 * time.Millisecond) // many flusher intervals
	if n := syncs.Load() - before; n != 0 {
		t.Fatalf("the store made %d syncs Brief did not ask for (yogadb's background flusher is on)", n)
	}
	if n := s.Syncs() - briefBefore; n != 0 {
		t.Fatalf("Brief synced %d times in async mode within the hour", n)
	}
}
