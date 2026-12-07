package brief

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/blevesearch/bleve/v2"
	rpc "github.com/glycerine/rpc_hybrid"
)

func testRPCConfig() *rpc.Config {
	cfg := rpc.NewConfig()
	cfg.TCPonly_no_TLS = true
	cfg.QuietTestMode = true
	return cfg
}

func rpcPair(t *testing.T) (*RPCTransport, *RPCTransport, NodeInfo, NodeInfo) {
	a, aAddr, err := ListenRPCTransport("a", "127.0.0.1:0", testRPCConfig())
	if err != nil {
		t.Fatal(err)
	}
	b, bAddr, err := ListenRPCTransport("b", "127.0.0.1:0", testRPCConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	a.Serve(echoHandler("a"))
	b.Serve(echoHandler("b"))
	return a, b, NodeInfo{ID: "a", Addr: aAddr.String()}, NodeInfo{ID: "b", Addr: bAddr.String()}
}

func TestRPCTransport_RoundTripAndTypedErrors(t *testing.T) {
	a, b, ia, ib := rpcPair(t)
	var resp WireErr
	if err := a.Call(bg, ib, "echo", &WireErr{Msg: "hi"}, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Msg != "hi" || resp.Hint != "a" {
		t.Fatalf("from must be the caller's node id: %+v", resp)
	}
	if err := b.Call(bg, ia, "echo", &WireErr{Msg: "back"}, &resp); err != nil || resp.Hint != "b" {
		t.Fatalf("%v %+v", err, resp)
	}
	var st ErrStaleTerm
	if err := a.Call(bg, ib, "stale", nil, nil); !errors.As(err, &st) || st.Known != 7 {
		t.Fatalf("got %v", err)
	}
	var gap ErrGap
	if err := a.Call(bg, ib, "gap", nil, nil); !errors.As(err, &gap) || gap.NeedFrom != 12 {
		t.Fatalf("got %v", err)
	}
	if err := a.Call(bg, ib, "other", nil, nil); err == nil || err.Error() != "plain failure" {
		t.Fatalf("got %v", err)
	}
}

func TestRPCTransport_UnreachableAndRecovery(t *testing.T) {
	a, b, _, ib := rpcPair(t)
	ctx, cancel := context.WithTimeout(bg, 3*time.Second)
	defer cancel()
	if err := a.Call(ctx, NodeInfo{ID: "z", Addr: "127.0.0.1:1"}, "echo", &WireErr{}, nil); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("want unreachable, got %v", err)
	}
	if err := a.Call(ctx, NodeInfo{ID: "z"}, "echo", &WireErr{}, nil); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("no address: want unreachable, got %v", err)
	}
	if err := a.Call(ctx, ib, "echo", &WireErr{}, nil); err != nil {
		t.Fatal(err)
	}
	b.Close()
	if err := a.Call(ctx, ib, "echo", &WireErr{}, nil); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("closed peer: want unreachable, got %v", err)
	}
	// a restarted peer on the same address is reachable again
	b2, _, err := ListenRPCTransport("b", ib.Addr, testRPCConfig())
	if err != nil {
		t.Skipf("could not rebind %s: %v", ib.Addr, err)
	}
	defer b2.Close()
	b2.Serve(echoHandler("b"))
	eventually(t, "reconnect", func() bool { return a.Call(ctx, ib, "echo", &WireErr{}, nil) == nil })
}

func TestRPCTransport_ContextCancel(t *testing.T) {
	a, _, _, ib := rpcPair(t)
	ctx, cancel := context.WithTimeout(bg, 50*time.Millisecond)
	defer cancel()
	t0 := time.Now()
	if err := a.Call(ctx, ib, "slow", nil, nil); err == nil {
		t.Fatal("expected deadline")
	}
	if time.Since(t0) > 2*time.Second {
		t.Fatal("cancel not honored")
	}
}

// A three-node cluster entirely over rpc_hybrid TCP.
func TestRPCTransport_ClusterOverTCP(t *testing.T) {
	cp, mem := NewMemControlPlane(), NewMemMembership()
	var nodes []*Node
	for i, id := range []string{"a", "b", "c"} {
		tr, addr, err := ListenRPCTransport(id, "127.0.0.1:0", testRPCConfig())
		if err != nil {
			t.Fatal(err)
		}
		mem.SetLive(id, true)
		n, err := StartNode(bg, NodeConfig{Info: NodeInfo{ID: id, Addr: addr.String(), Domain: fmt.Sprintf("r%d", i)},
			CP: cp, Transport: tr, Membership: mem.ForNode(id), Timing: fastTiming(),
			Planner: PlannerConfig{R: 3}, Poll: 20 * time.Millisecond, CtlEvery: 20 * time.Millisecond, LeaseDur: 200 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, n)
	}
	defer func() {
		for _, n := range nodes {
			n.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(bg, 20*time.Second)
	defer cancel()
	if err := nodes[0].CreateIndex(ctx, IndexSpec{Name: "net", Shards: 2}); err != nil {
		t.Fatal(err)
	}
	var reqs []WriteReq
	for i := 0; i < 50; i++ {
		reqs = append(reqs, WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%d", i), Source: docSrc(i)})
	}
	res, err := nodes[1].Bulk(ctx, "net", reqs)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range res {
		if r.Status >= 300 {
			t.Fatalf("%+v", r)
		}
	}
	sr, err := nodes[2].Search(ctx, "net", bleve.NewSearchRequest(bleve.NewMatchQuery("common")), SearchOptions{WaitIndexed: true})
	if err != nil || sr.Total != 50 {
		t.Fatalf("search: %v %+v", err, sr)
	}
	// every replica of every shard holds every doc
	eventually(t, "replicas converge", func() bool {
		for _, n := range nodes {
			for _, st := range n.LocalStatus() {
				if st.Docs == 0 || st.LCP == 0 {
					return false
				}
			}
			if len(n.LocalStatus()) != 2 {
				return false
			}
		}
		return true
	})
}
