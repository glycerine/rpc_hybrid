package storesync

import (
	"context"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"
)

// A push that is cancelled returns only after jsync's giver has stopped
// reading the directory: its caller removes the directory next (brief
// removes a cancelled copy's view at once), and a giver still chunking
// it found its files gone and panicked the whole process.
func TestCancelledPushJoinsItsGiver(t *testing.T) {
	giver, taker := startNode(t, "g"), startNode(t, "t")
	fill(t, giver.dir, 6, 16<<20, 7)
	var gate Gate
	service := names.Sync + "join-" + "x"
	if err := Listen(taker.srv, service, &gate); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(taker.dir, 0700); err != nil {
		t.Fatal(err)
	}
	staging, err := Stage(taker.dir)
	if err != nil {
		t.Fatal(err)
	}
	defer Discard(staging)
	for round := 0; round < 3; round++ {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(time.Duration(50+100*round)*time.Millisecond, cancel)
		// As a taker does: open the gate for one push, and shut it (which
		// waits for this node's taker of that push) before the next.
		gate.Expect(names.Sync + giver.id)
		_, err := Push(ctx, giver.srv, "srv_"+giver.id, names.Sync+giver.id, service, taker.addr, giver.dir, staging)
		gate.Expect("")
		cancel()
		if err == nil {
			continue // finished before the cancel: nothing to check this round
		}
		buf := make([]byte, 8<<20)
		stacks := string(buf[:runtime.Stack(buf, true)])
		// the directory giver, or a per-file giver the taker asked for
		if strings.Contains(stacks, "jsync.(*SyncService).DirGiver(") || strings.Contains(stacks, "jsync.(*SyncService).Giver(") {
			t.Fatalf("round %d: Push returned (%v) while a giver of its files still runs", round, err)
		}
	}
	// what brief does after a push returns: remove the view
	if err := os.RemoveAll(giver.dir); err != nil {
		t.Fatal(err)
	}
}
