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
	for round := 0; round < 30; round++ {
		s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		var reqs []WriteReq
		for i := 0; i < 200; i++ {
			reqs = append(reqs, idx(fmt.Sprintf("d%03d", i), "body", "some words here"))
		}
		mustApply(t, s, 1, reqs...)
		var wg sync.WaitGroup
		for r := 0; r < 4; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := 0; k < 200; k++ {
					if _, _, err := s.DocPage("", 1<<20); err != nil {
						return
					}
					if _, err := s.Get("d100"); err != nil {
						return
					}
				}
			}()
		}
		s.Close()
		wg.Wait()
		if _, _, err := s.DocPage("", 1<<20); err != ErrClosed {
			t.Fatalf("DocPage after Close: %v, want ErrClosed", err)
		}
	}
}
