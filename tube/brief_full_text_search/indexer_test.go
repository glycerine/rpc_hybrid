package brief

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The indexer follows the op log, behind the writes. These are the cases
// where the ops it would read next are not there: it must then index
// from the documents, and a wait for it must end well. Both were found
// as a test that failed once in sixteen runs on a loaded machine: the
// indexer met "requested ops were truncated" at the end of a copy, kept
// the error, and every later wait for it failed with it.

// A copy by pages ends: the taker's LCP and the floor of its op log
// move to the copy's, and its index is built from the documents. An
// indexer pass that runs in between has a checkpoint from before the
// copy and an op log that begins after it. It must not run in between.
func TestShard_CopyEndsWhileTheIndexerRuns(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	for round := 0; round < 40; round++ {
		donor, taker := memShard(t), memShard(t)
		var reqs []WriteReq
		for i := 0; i < 20; i++ {
			reqs = append(reqs, idx(fmt.Sprintf("d%02d", i), "body", "common"))
		}
		mustApply(sess, t, donor, 1, reqs...)
		S := donor.Meta().LCP
		if err := taker.ResetForCopy(sess); err != nil {
			t.Fatal(err)
		}
		docs, more, err := donor.DocPage(sess, "", 1<<20)
		if err != nil || more {
			t.Fatal(more, err)
		}
		if err := taker.InstallDocs(sess, docs); err != nil {
			t.Fatal(err)
		}
		// indexer passes, one after another, all through the copy's end
		stop, done := make(chan struct{}), make(chan error, 1)
		go func() {
			sess := NewSession() // this goroutine's
			defer sess.Close()
			for {
				select {
				case <-stop:
					done <- nil
					return
				default:
				}
				if _, err := taker.indexOnce(sess); err != nil {
					done <- err
					return
				}
			}
		}()
		if err := taker.FinishCopy(sess, S, S, 1, nil, nil, 0); err != nil {
			t.Fatal(err)
		}
		close(stop)
		if err := <-done; err != nil {
			t.Fatalf("round %d: an indexer pass during the end of a copy: %v", round, err)
		}
		waitIdx(t, taker)
		if got := len(search(t, taker, "common")); got != 20 {
			t.Fatalf("round %d: the index has %d documents; want 20", round, got)
		}
	}
}

// A shard on disk is opened with an index that is behind its op log's
// floor: the index was lost (its directory is gone), and the ops that
// made the documents were truncated long ago. The indexer cannot read
// them. It indexes the documents instead, and those deleted since are
// not in the index.
func TestShard_IndexBehindTheOpLogIsRebuilt(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	dir := t.TempDir()
	cfg := ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", Dir: dir, KeepOps: 1}
	s, err := OpenShard(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var reqs []WriteReq
	for i := 0; i < 30; i++ {
		reqs = append(reqs, idx(fmt.Sprintf("d%02d", i), "body", "common"))
	}
	mustApply(sess, t, s, 1, reqs...)
	mustApply(sess, t, s, 1, del("d00"), del("d01"))
	waitIdx(t, s)
	lcp := s.Meta().LCP
	s.SetGCP(lcp)
	if err := s.Truncate(sess, lcp); err != nil {
		t.Fatal(err)
	}
	if low := s.Meta().OplogLow; low <= 1 {
		t.Fatalf("the op log was not truncated (floor %d): the test does not do what it is for", low)
	}
	s.Close()
	if err := os.RemoveAll(filepath.Join(dir, "bleve")); err != nil {
		t.Fatal(err)
	}

	s2, err := OpenShard(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s2.WaitIndexed(ctx, lcp); err != nil {
		t.Fatalf("waiting for an index that is behind the op log's floor: %v", err)
	}
	if got := len(search(t, s2, "common")); got != 28 {
		t.Fatalf("the rebuilt index has %d documents; want 28", got)
	}
	// and it follows the op log again
	mustApply(sess, t, s2, 1, idx("new", "body", "common"), del("d02"))
	waitIdx(t, s2)
	if got := len(search(t, s2, "common")); got != 28 {
		t.Fatalf("after two more writes the index has %d documents; want 28", got)
	}
}

// An error the indexer met and got past does not fail the waits that
// come after it.
func TestShard_IndexerErrorThatPassedIsForgotten(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	mustApply(sess, t, s, 1, idx("a", "body", "common"))
	waitIdx(t, s)
	s.indexFailed(fmt.Errorf("a pass that failed"))
	// the next pass succeeds; a wait that has to wait is not failed by the old error
	done, next := make(chan error, 1), s.Meta().LCP+1
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done <- s.WaitIndexed(ctx, next)
	}()
	mustApply(sess, t, s, 1, idx("b", "body", "common"))
	if err := <-done; err != nil {
		t.Fatalf("a wait after an indexer error that has passed: %v", err)
	}
}
