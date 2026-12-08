package brief

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"
)

// bigHandler answers "grow" with a reply of the size its request names,
// and "echo" with its request; "fail" fails after reading a large request.
func bigHandler(ctx context.Context, from NodeID, method string, req []byte) ([]byte, error) {
	var w WireErr
	if err := decode(req, &w); err != nil {
		return nil, err
	}
	switch method {
	case "grow":
		n, _ := strconv.Atoi(w.Msg)
		return encode(&WireErr{Msg: strings.Repeat("g", n), Hint: string(from)})
	case "echo":
		return encode(&WireErr{Msg: w.Msg, Hint: string(from)})
	case "fail":
		return nil, ErrNotFound
	}
	return nil, nil
}

// Requests and replies over rpc_hybrid's single-message payload (about
// 1.2 MB) go through: a large request is streamed to the server, a large
// reply streamed back, and typed errors still arrive; small calls stay
// single messages.
func TestRPCTransport_LargeRequestsAndReplies(t *testing.T) {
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

	for _, n := range []int{10, 1 << 20, 5 << 20, 20<<20 + 7} {
		big := strings.Repeat("e", n)
		var resp WireErr
		if err := a.Call(ctx, ib, "echo", &WireErr{Msg: big}, &resp); err != nil {
			t.Fatalf("echo of %d bytes: %v", n, err)
		}
		if resp.Msg != big || resp.Hint != "a" {
			t.Fatalf("echo of %d bytes came back as %d bytes from %q", n, len(resp.Msg), resp.Hint)
		}
		if err := a.Call(ctx, ib, "grow", &WireErr{Msg: strconv.Itoa(n)}, &resp); err != nil {
			t.Fatalf("reply of %d bytes: %v", n, err)
		}
		if len(resp.Msg) != n || strings.Trim(resp.Msg, "g") != "" {
			t.Fatalf("reply of %d bytes came back as %d bytes", n, len(resp.Msg))
		}
	}
	if err := a.Call(ctx, ib, "fail", &WireErr{Msg: strings.Repeat("f", 3<<20)}, nil); err != ErrNotFound && !strings.Contains(err.Error(), "not found") {
		t.Fatalf("typed error after a large request: %v", err)
	}
}
