package brief

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// Commit-latency benchmarks, to compare machines. On macOS Go's
// File.Sync is F_FULLFSYNC (a drive-cache flush), far slower than
// Linux fsync, and a yogadb write transaction syncs the previous one's
// data when it begins, so each Brief commit pays for several syncs.
// The file-copy tests run three nodes on one disk with 2 s replication
// deadlines; if a commit takes tens of milliseconds and more under
// concurrency, those deadlines are missed and members drop out of sync.
//
//	go test -run xxx -bench 'Fsync|ShardCommit' -benchtime 200x .

// BenchmarkFsync: one 4 KiB append and File.Sync per op.
func BenchmarkFsync(b *testing.B) {
	f, err := os.Create(filepath.Join(b.TempDir(), "f"))
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	buf := make([]byte, 4096)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := f.Write(buf); err != nil {
			b.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			b.Fatal(err)
		}
	}
}

func benchShard(b *testing.B) *Shard {
	s, err := OpenShard(ShardConfig{Key: ShardKey{"bench", 0}, UUID: "u", Dir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	return s
}

func commitTen(sess *Session, b *testing.B, s *Shard, i int) {
	reqs := make([]WriteReq, 10)
	for j := range reqs {
		reqs[j] = idx(fmt.Sprintf("d%07d", i*10+j), "body", "lorem ipsum dolor sit amet")
	}
	if _, _, err := s.ApplyPrimary(sess, 1, reqs); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkShardCommit: one shard, a 10-document commit per op (the
// file-copy tests' batch size).
func BenchmarkShardCommit(b *testing.B) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := benchShard(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		commitTen(sess, b, s, i)
	}
}

// BenchmarkShardCommit3: three shards on one disk committing at once,
// as the three nodes of a test cluster do; ns/op is per commit of each.
func BenchmarkShardCommit3(b *testing.B) {
	ss := []*Shard{benchShard(b), benchShard(b), benchShard(b)}
	b.ResetTimer()
	var wg sync.WaitGroup
	for _, s := range ss {
		wg.Add(1)
		go func(s *Shard) {
			sess := NewSession() // this goroutine's
			defer sess.Close()
			defer wg.Done()
			for i := 0; i < b.N; i++ {
				commitTen(sess, b, s, i)
			}
		}(s)
	}
	wg.Wait()
}
