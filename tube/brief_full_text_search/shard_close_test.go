package brief

import (
	"fmt"
	"sync"
	"testing"
)

// TestShard_ReadersRaceClose: a reader that is not inside the shard's
// write path (DocPage for a split's seeder or a scan, Get, OpsFrom) may
// run while the shard closes. It must get ErrClosed or a result, never
// touch the store after db.Close (a yogadb panic before).
func TestShard_ReadersRaceClose(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	for round := 0; round < 30; round++ {
		s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		var reqs []WriteReq
		for i := 0; i < 200; i++ {
			reqs = append(reqs, idx(fmt.Sprintf("d%03d", i), "body", "some words here"))
		}
		mustApply(sess, t, s, 1, reqs...)
		var wg sync.WaitGroup
		for r := 0; r < 4; r++ {
			wg.Add(1)
			go func() {
				sess := NewSession() // this goroutine's
				defer sess.Close()
				defer wg.Done()
				for k := 0; k < 200; k++ {
					if _, _, err := s.DocPage(sess, "", 1<<20); err != nil {
						return
					}
					if _, err := s.Get(sess, "d100"); err != nil {
						return
					}
				}
			}()
		}
		s.Close()
		wg.Wait()
		if _, _, err := s.DocPage(sess, "", 1<<20); err != ErrClosed {
			t.Fatalf("DocPage after Close: %v, want ErrClosed", err)
		}
	}
}

// TestShard_ResyncMovesGeneration: a resync can roll back ops above the
// GCP, so readers holding a point in the log (a PIT, a snapshot session,
// a split seeder) must see the generation move. A deposed primary that has
// not yet learned its new config accepts the new primary's resync while it
// still thinks it is primary, so a role or term check alone misses this.
func TestShard_ResyncMovesGeneration(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	mustApply(sess, t, s, 1, idx("a"), idx("b"))
	g := s.Gen()
	if err := s.Resync(sess, 2, 1, nil, 0); err != nil {
		t.Fatal(err)
	}
	if s.Meta().LCP != 0 {
		t.Fatalf("resync kept LCP %d", s.Meta().LCP)
	}
	if s.Gen() == g {
		t.Fatal("a resync that rolled back ops left the generation unchanged")
	}
}
