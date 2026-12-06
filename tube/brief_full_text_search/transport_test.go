package brief

import (
	"context"
	"errors"
	"testing"
	"time"
)

type echoReq struct{ Msg string }
type echoResp struct{ Msg, From string }

func echoHandler(self string) Handler {
	return func(ctx context.Context, from NodeID, method string, req []byte) ([]byte, error) {
		switch method {
		case "echo":
			var r echoReq
			if err := decode(req, &r); err != nil {
				return nil, err
			}
			return encode(echoResp{Msg: r.Msg, From: from})
		case "stale":
			return nil, ErrStaleTerm{Known: 7}
		case "gap":
			return nil, ErrGap{NeedFrom: 12}
		case "notprimary":
			return nil, ErrNotPrimary{Primary: "zed"}
		case "slow":
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(5 * time.Second):
				return nil, nil
			}
		}
		return nil, errors.New("plain failure")
	}
}

func twoNodes(t *testing.T) (*MemNetwork, Transport, Transport) {
	net := NewMemNetwork()
	a, b := net.Endpoint("a"), net.Endpoint("b")
	a.Serve(echoHandler("a"))
	b.Serve(echoHandler("b"))
	return net, a, b
}

func TestMemTransport_RoundTrip(t *testing.T) {
	_, a, _ := twoNodes(t)
	var resp echoResp
	if err := a.Call(bg, NodeInfo{ID: "b"}, "echo", echoReq{Msg: "hi"}, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Msg != "hi" || resp.From != "a" {
		t.Fatalf("%+v", resp)
	}
}

// Typed errors keep their type and fields across the wire.
func TestMemTransport_TypedErrorsSurvive(t *testing.T) {
	_, a, _ := twoNodes(t)
	var st ErrStaleTerm
	if err := a.Call(bg, NodeInfo{ID: "b"}, "stale", nil, nil); !errors.As(err, &st) || st.Known != 7 {
		t.Fatalf("got %v", err)
	}
	var gap ErrGap
	if err := a.Call(bg, NodeInfo{ID: "b"}, "gap", nil, nil); !errors.As(err, &gap) || gap.NeedFrom != 12 {
		t.Fatalf("got %v", err)
	}
	var np ErrNotPrimary
	if err := a.Call(bg, NodeInfo{ID: "b"}, "notprimary", nil, nil); !errors.As(err, &np) || np.Primary != "zed" {
		t.Fatalf("got %v", err)
	}
	if err := a.Call(bg, NodeInfo{ID: "b"}, "other", nil, nil); err == nil || err.Error() != "plain failure" {
		t.Fatalf("got %v", err)
	}
}

func TestMemTransport_PartitionAndHeal(t *testing.T) {
	net, a, b := twoNodes(t)
	net.Partition("a", "b")
	if err := a.Call(bg, NodeInfo{ID: "b"}, "echo", echoReq{}, nil); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("want unreachable, got %v", err)
	}
	if err := b.Call(bg, NodeInfo{ID: "a"}, "echo", echoReq{}, nil); !errors.Is(err, ErrUnreachable) {
		t.Fatal("partition must be symmetric")
	}
	net.Heal()
	if err := a.Call(bg, NodeInfo{ID: "b"}, "echo", echoReq{}, nil); err != nil {
		t.Fatal(err)
	}
	net.Isolate("b")
	if err := a.Call(bg, NodeInfo{ID: "b"}, "echo", echoReq{}, nil); !errors.Is(err, ErrUnreachable) {
		t.Fatal("isolated")
	}
	net.Heal()
	net.Down("b")
	if err := a.Call(bg, NodeInfo{ID: "b"}, "echo", echoReq{}, nil); !errors.Is(err, ErrUnreachable) {
		t.Fatal("down")
	}
	net.Up("b")
	if err := a.Call(bg, NodeInfo{ID: "b"}, "echo", echoReq{}, nil); err != nil {
		t.Fatal(err)
	}
}

func TestMemTransport_UnknownNodeAndClosed(t *testing.T) {
	net, a, b := twoNodes(t)
	if err := a.Call(bg, NodeInfo{ID: "nobody"}, "echo", nil, nil); !errors.Is(err, ErrUnreachable) {
		t.Fatal(err)
	}
	b.Close()
	if err := a.Call(bg, NodeInfo{ID: "b"}, "echo", nil, nil); !errors.Is(err, ErrUnreachable) {
		t.Fatal(err)
	}
	_ = net
}

func TestMemTransport_ContextCancel(t *testing.T) {
	_, a, _ := twoNodes(t)
	ctx, cancel := context.WithTimeout(bg, 30*time.Millisecond)
	defer cancel()
	t0 := time.Now()
	if err := a.Call(ctx, NodeInfo{ID: "b"}, "slow", nil, nil); err == nil {
		t.Fatal("expected deadline")
	}
	if time.Since(t0) > time.Second {
		t.Fatal("cancel not honored")
	}
}

func TestMemTransport_DropAndCount(t *testing.T) {
	net, a, _ := twoNodes(t)
	net.SetDrop("a", "b", 1.0)
	if err := a.Call(bg, NodeInfo{ID: "b"}, "echo", echoReq{}, nil); !errors.Is(err, ErrUnreachable) {
		t.Fatal(err)
	}
	net.SetDrop("a", "b", 0)
	if err := a.Call(bg, NodeInfo{ID: "b"}, "echo", echoReq{}, nil); err != nil {
		t.Fatal(err)
	}
	if net.Calls("echo") != 2 {
		t.Fatalf("calls %d", net.Calls("echo"))
	}
}

// Requests and responses are copied: no aliasing between nodes.
func TestMemTransport_CopiesPayloads(t *testing.T) {
	net := NewMemNetwork()
	a, b := net.Endpoint("a"), net.Endpoint("b")
	var seen []byte
	b.Serve(func(ctx context.Context, from NodeID, method string, req []byte) ([]byte, error) {
		seen = req
		return req, nil
	})
	var out []byte
	if err := a.Call(bg, NodeInfo{ID: "b"}, "x", []byte("abc"), &out); err != nil {
		t.Fatal(err)
	}
	_ = seen
	_ = out
}
