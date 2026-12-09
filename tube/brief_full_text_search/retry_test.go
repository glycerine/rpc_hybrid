package brief

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A coordinator sends a write again when it cannot tell whether the
// primary took it: the connection broke, or the primary changed. The
// write may have been applied, and acknowledged by every in-sync
// replica, before the answer was lost. Sent again it must not be
// applied a second time: it took effect once, and the answer is the one
// the first try earned.

// retryCluster is a three-node cluster with a one-shard index "t" that
// has taken a write, the shard's primary, and a node that is not the
// primary to coordinate from (its writes cross the network).
func retryCluster(t *testing.T) (c *testCluster, co, prim *Node) {
	t.Helper()
	c = newTestCluster(t, "a", "b", "c")
	c.createIndex("t", 1)
	c.bulk("t", WriteReq{Op: OpIndex, ID: "warm", Source: docSrc(0)})
	p, err := primaryOf(c.any().curView(), ShardKey{"t", 0})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		if id != p {
			co = c.node(id)
			break
		}
	}
	return c, co, c.node(p)
}

// loseFirstWriteAnswer loses the answer of co's next write to another
// node, after running then (if any) at the moment the answer is lost.
func loseFirstWriteAnswer(c *testCluster, co *Node, then func()) *atomic.Int32 {
	lost := new(atomic.Int32)
	c.net.SetAfterCall(func(from, to NodeID, method string) bool {
		if method != "write" || from != co.ID() || !lost.CompareAndSwap(0, 1) {
			return false
		}
		if then != nil {
			then()
		}
		return true
	})
	return lost
}

// A create that was applied, and whose answer was lost, answers
// "created" when the coordinator sends it again: not a conflict with
// the document it made itself.
func TestRetry_CreateWhoseAnswerWasLost(t *testing.T) {
	c, co, _ := retryCluster(t)
	lost := loseFirstWriteAnswer(c, co, nil)
	ctx, cancel := ctx5()
	defer cancel()
	res, err := co.bulk(ctx, "t", []WriteReq{{Op: OpCreate, ID: "d", Source: docSrc(1)}})
	if err != nil {
		t.Fatal(err)
	}
	if lost.Load() != 1 {
		t.Fatal("premise: the answer of the first try was not lost")
	}
	if res[0].Status != 201 || res[0].Result != ResultCreated || res[0].Version != 1 {
		t.Fatalf("the create was applied, its answer was lost, and sent again it answers %+v; want created (201) at version 1: it was applied twice", res[0])
	}
}

// The first try is applied and a reader sees it. Another client then
// replaces the document and is told so. The coordinator's second try of
// the first write must not put the first value back: that write took
// effect before the reader saw it, once.
func TestRetry_LateRetryDoesNotUndoALaterWrite(t *testing.T) {
	c, co, prim := retryCluster(t)
	var between atomic.Value
	lost := loseFirstWriteAnswer(c, co, func() {
		ctx, cancel := ctx5()
		defer cancel()
		d, err := prim.Get(ctx, "t", "d")
		if err != nil || d == nil || !strings.Contains(string(d.Source), `"n":1`) {
			between.Store(fmt.Sprintf("premise: a reader should see the first write once it is applied: %v, %v", d, err))
			return
		}
		res, err := prim.bulk(ctx, "t", []WriteReq{{Op: OpIndex, ID: "d", Source: docSrc(2)}})
		if err != nil || res[0].Status != 200 {
			between.Store(fmt.Sprintf("premise: the second client's write should be acknowledged: %+v, %v", res, err))
		}
	})
	ctx, cancel := ctx5()
	defer cancel()
	res, err := co.bulk(ctx, "t", []WriteReq{{Op: OpIndex, ID: "d", Source: docSrc(1)}})
	if err != nil {
		t.Fatal(err)
	}
	if lost.Load() != 1 {
		t.Fatal("premise: the answer of the first try was not lost")
	}
	if why := between.Load(); why != nil {
		t.Fatal(why)
	}
	d, err := co.Get(ctx, "t", "d")
	if err != nil || d == nil {
		t.Fatal(d, err)
	}
	if !strings.Contains(string(d.Source), `"n":2`) {
		t.Fatalf("a reader saw the first write, the second write was then acknowledged, and now the document is %s (version %d): the first write was applied a second time, over the second", d.Source, d.Version)
	}
	if res[0].Status != 201 || res[0].Version != 1 {
		t.Fatalf("the first write created the document at version 1; sent again it answers %+v", res[0])
	}
}

// The primary applies a create, every in-sync replica has it, and the
// primary dies before its answer leaves. The coordinator sends the
// create to the next primary, which holds the document already: the
// answer is still "created".
func TestRetry_CreateWhosePrimaryDiedBeforeAnswering(t *testing.T) {
	c, co, prim := retryCluster(t)
	lost := loseFirstWriteAnswer(c, co, func() { c.kill(prim.ID()) })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := co.bulk(ctx, "t", []WriteReq{{Op: OpCreate, ID: "d", Source: docSrc(1)}})
	if err != nil {
		t.Fatal(err)
	}
	if lost.Load() != 1 {
		t.Fatal("premise: the answer of the first try was not lost")
	}
	if res[0].Status != 201 || res[0].Result != ResultCreated || res[0].Version != 1 {
		t.Fatalf("the create is on every in-sync replica, its primary died before answering, and the next primary answers %+v; want created (201) at version 1", res[0])
	}
}
