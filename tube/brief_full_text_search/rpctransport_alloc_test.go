package brief

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"
)

// bigCallAlloc is the bytes allocated (client and server together) by
// one echo call of an n-byte payload over TCP.
func bigCallAlloc(t *testing.T, n int) uint64 {
	t.Helper()
	a, _, err := ListenRPCTransport("a", "127.0.0.1:0", testRPCConfig())
	if err != nil {
		t.Fatal(err)
	}
	b, bAddr, err := ListenRPCTransport("b", "127.0.0.1:0", testRPCConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	b.Serve(bigHandler)
	ib := NodeInfo{ID: "b", Addr: bAddr.String()}
	ctx, cancel := context.WithTimeout(bg, 60*time.Second)
	defer cancel()
	req := &WireErr{Msg: strings.Repeat("e", n)}
	var resp WireErr
	if err := a.Call(ctx, ib, "echo", &WireErr{Msg: "warm"}, &resp); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if err := a.Call(ctx, ib, "echo", req, &resp); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if len(resp.Msg) != n {
		t.Fatalf("echo came back as %d bytes", len(resp.Msg))
	}
	return after.TotalAlloc - before.TotalAlloc
}

// A large call costs a few copies of its payload, not dozens: the
// request and reply are each gathered once, at their full size, and
// are not wrapped and unwrapped again in frames and envelopes. The floor
// is 10 copies: in each direction, encoding and decoding the payload
// (2), rpc_hybrid's receive buffer and its decode of each message (2),
// and brief's one gathering of the parts (1).
func TestRPCTransport_LargeCallCopies(t *testing.T) {
	n := 20 << 20
	got := bigCallAlloc(t, n)
	t.Logf("echo of %d MB allocated %d MB (%.1f copies)", n>>20, got>>20, float64(got)/float64(n))
	if got > 11*uint64(n) {
		t.Fatalf("echo of %d MB allocated %d MB: over 11 copies", n>>20, got>>20)
	}
}
