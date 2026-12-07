package jsync

import (
	"fmt"
	"testing"

	rpc "github.com/glycerine/rpc_hybrid"
)

// A LocalPeer whose context is cancelled is a normal shutdown: the
// DirTaker/DirGiver recovery must not re-panic it and kill the process
// (seen ending a brief_full_text_search run).
func TestIsNormalShutdown_PeerContextCancelled(t *testing.T) {
	for _, err := range []error{rpc.ErrContextCancelled, rpc.ErrContextCancelledCkt,
		rpc.ErrContextCancelledPeer, rpc.ErrHaltRequested,
		fmt.Errorf("wrapped: %w", rpc.ErrContextCancelledPeer)} {
		if !isNormalShutdown(err) {
			t.Fatalf("not seen as a normal shutdown: %v", err)
		}
	}
	if isNormalShutdown(fmt.Errorf("disk full")) || isNormalShutdown("a string") {
		t.Fatal("an ordinary failure seen as a normal shutdown")
	}
}
