package storesync

import (
	"context"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"
)

// takerFrames are the functions of jsync's taking side: while one runs, it
// may write into the destination directory or remove files from it.
var takerFrames = []string{
	"jsync.(*SyncService).DirTaker(",
	"jsync.(*SyncService).takeOneFile(",
	"jsync.(*SyncService).dirTakerRequestIndivFiles",
	"jsync.(*SyncService).Taker(",
}

// runningTaker returns the stack of a goroutine of jsync's taking side, or
// "" if none runs.
func runningTaker() string {
	buf := make([]byte, 16<<20)
	stacks := string(buf[:runtime.Stack(buf, true)])
	for _, g := range strings.Split(stacks, "\n\n") {
		for _, fr := range takerFrames {
			if strings.Contains(g, fr) {
				return g
			}
		}
	}
	return ""
}

// Once a taker shuts its gate after a push, nothing of that push runs on
// its node any more. A cancelled push returns on the giver before the taker
// has seen it end, and that taker went on: it finished the take it had been
// told to give up, removing the files only the destination held, while the
// next push into the same staging directory walked it. The walk met a file
// removed under it and crashed the process. Expect("") now ends the
// circuits the gate admitted and waits for their takers.
func TestShuttingTheGateJoinsTheTaker(t *testing.T) {
	giver, taker := startNode(t, "g"), startNode(t, "t")
	fill(t, giver.dir, 6, 16<<20, 7)
	var gate Gate
	service := names.Sync + "join-" + "y"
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
	cancelled := 0
	for round := 0; round < 12; round++ {
		ctx, cancel := context.WithCancel(t.Context())
		// From very early (the push is surely cut short) to late.
		time.AfterFunc(time.Duration(1+15*round)*time.Millisecond, cancel)
		gate.Expect(names.Sync + giver.id)
		_, err := Push(ctx, giver.srv, "srv_"+giver.id, names.Sync+giver.id, service, taker.addr, giver.dir, staging)
		gate.Expect("")
		cancel()
		if err == nil {
			continue
		}
		cancelled++
		// A taker could also start late, on a message already on its way;
		// the gate is shut, so none may.
		for start := time.Now(); time.Since(start) < 300*time.Millisecond; time.Sleep(2 * time.Millisecond) {
			if g := runningTaker(); g != "" {
				t.Fatalf("round %d: %v after the gate shut on a cancelled push (%v), a taker runs:\n%s", round, time.Since(start), err, g)
			}
		}
	}
	if cancelled == 0 {
		t.Fatal("no push was cancelled before it finished: nothing was tested")
	}
	t.Logf("%d of 12 pushes were cancelled, and no taker ran after its gate shut", cancelled)
}
