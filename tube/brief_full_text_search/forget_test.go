package brief

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

// A primary that cannot tell whether it applied a write refuses it
// (ErrStaleRequest), and a coordinator that cannot tell either answers
// 503, outcome unknown. These are the ways a primary came to be unable
// to tell when it need not have been: the write's name was thrown away
// by a copy, or the coordinator's token was older than it had to be.

// A coordinator's create is applied and is on every replica, and its
// answer is lost. One replica then falls behind and is filled again by
// a copy by pages, and becomes the primary. The coordinator's second
// try reaches it. The document the first try made is in its store: it
// must answer for the write, as the replica it was copied from would,
// and not refuse it as one it cannot vouch for.
func TestForget_PageCopiedPrimaryAnswersARetry(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	timing := fastTiming()
	timing.MaxRetainOps = 5
	h := newReplHarness(sess, t, timing)
	ctx, cancel := context.WithTimeout(bg, 10*time.Second)
	defer cancel()
	q := &WriteRPC{Shard: h.key, Client: clientA, Floor: 1, UUID: "u", Reqs: []WriteReq{create("d", "v", "1")}}
	q.Reqs[0].Serial = 1
	first, err := h.reps["a"].WriteNamed(ctx, q)
	if err != nil || first.Results[0].Status != 201 {
		t.Fatalf("premise: the first try: %+v, %v", first, err)
	}
	eventually(t, "every replica holds the write", func() bool { return h.has(sess, "b", "d") && h.has(sess, "c", "d") })
	if !hasName(sess, t, h.shards["c"], clientA, 1) {
		t.Fatal("premise: c keeps the name of the write it took")
	}
	// c falls behind what a keeps of its op log
	h.net.Partition("a", "c")
	for i := 0; i < 40; i++ {
		h.mustWrite("a", idx(fmt.Sprintf("f%d", i)))
	}
	eventually(t, "a truncates its op log", func() bool { return h.shards["a"].Meta().OplogLow >= 10 })
	h.net.Heal()
	eventually(t, "c is in sync again, filled by a copy by pages", func() bool {
		return h.cfg().IsInSync("c") && h.reps["a"].Status().PageCopies > 0 &&
			h.shards["c"].Meta().LCP == h.shards["a"].Meta().LCP
	})
	// a dies; c takes over
	h.net.Isolate("a")
	h.setStale("a", true)
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithPrimary("c"); return n })
	eventually(t, "c is the primary", func() bool { return h.cfg().Primary == "c" && h.reps["c"].Status().Role == "primary" })
	lcp := h.shards["c"].Meta().LCP
	var again *WriteRPCResp
	eventually(t, "c answers the second try", func() bool {
		again, err = h.reps["c"].WriteNamed(ctx, q)
		var np ErrNotPrimary
		return !errors.As(err, &np)
	})
	if err != nil {
		t.Fatalf("the write is committed and in c's documents; c, filled by a copy by pages, answers its second try: %v", err)
	}
	if !reflect.DeepEqual(again.Results, first.Results) {
		t.Fatalf("second try answered %+v; the first try earned %+v", again.Results, first.Results)
	}
	if now := h.shards["c"].Meta().LCP; now != lcp {
		t.Fatalf("the second try was applied: LCP %d, was %d", now, lcp)
	}
}

// forgetfulCluster is a three-node cluster whose replicas forget a
// stopped client two ops behind the GCP, with a one-shard index "t",
// its primary, and a node that is not the primary to coordinate from.
// tokenFresh is Timing.TokenFresh, if not 0.
func forgetfulCluster(t *testing.T, tokenFresh time.Duration) (c *testCluster, co, prim *Node) {
	t.Helper()
	c = newTestCluster(t)
	c.tweak = func(cfg *NodeConfig) {
		cfg.KeepWriterOps = 2
		cfg.Timing.TokenFresh = tokenFresh
	}
	for i, id := range []string{"a", "b", "c"} {
		c.add(NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i)})
	}
	c.createIndex("t", 1)
	p, err := primaryOf(c.any().curView(), ShardKey{"t", 0})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		if id != p {
			co = c.node(id)
		}
	}
	return c, co, c.node(p)
}

// writeUntilForgotten has the primary write, as its own coordinator,
// until the shard has forgotten under a seq above low.
func writeUntilForgotten(t *testing.T, prim *Node, low uint64) {
	t.Helper()
	ctx, cancel := ctx5()
	defer cancel()
	k := ShardKey{"t", 0}
	eventually(t, fmt.Sprintf("the shard forgot under a seq above %d", low), func() bool {
		if _, err := prim.bulk(ctx, "t", []WriteReq{{Op: OpIndex, ID: "w", Source: docSrc(0)}}); err != nil {
			t.Fatal(err)
		}
		return prim.local(k).sh.Meta().ReqLow > low
	})
}

// createWithFirstAnswerLost has co create document id, loses the answer
// of its first try, and wants the create answered as applied once.
func createWithFirstAnswerLost(t *testing.T, c *testCluster, co *Node, id, what string) {
	t.Helper()
	lost := loseFirstWriteAnswer(c, co, nil)
	ctx, cancel := ctx5()
	defer cancel()
	res, err := co.bulk(ctx, "t", []WriteReq{{Op: OpCreate, ID: id, Source: docSrc(1)}})
	if lost.Load() != 1 {
		t.Fatal("premise: the answer of the first try was not lost")
	}
	if err != nil {
		t.Fatalf("%s, its first answer lost: %v", what, err)
	}
	if res[0].Status != 201 || res[0].Result != ResultCreated || res[0].Version != 1 {
		t.Fatalf("answer %+v; want created (201) at version 1", res[0])
	}
	d, err := co.Get(ctx, "t", id)
	if err != nil || d == nil || d.Version != 1 {
		t.Fatalf("the document: %+v, %v; want version 1", d, err)
	}
}

// A node has just started: as a coordinator it has no token of the
// shard, and the shard has forgotten the clients that stopped (as any
// shard has that took more than KeepWriterOps ops). Its first write
// reaches the primary, and the answer is lost. Whatever the primary did
// with the write, the coordinator sends it again and must get an
// answer: the write is new, and there is nothing a primary could have
// forgotten about it.
func TestForget_FirstWriteOfACoordinatorAnswerLost(t *testing.T) {
	c, co, prim := forgetfulCluster(t, 0)
	writeUntilForgotten(t, prim, 1)
	createWithFirstAnswerLost(t, c, co, "d", "a coordinator's first write to a shard that has forgotten old clients")
}

// A coordinator has a token of the shard, and then sends it nothing for
// longer than TokenFresh while others write: the shard forgets above
// the token. The coordinator's next write is as new as a first one, and
// the loss of its first answer must not leave its outcome unknown.
func TestForget_WriteAfterAPauseAnswerLost(t *testing.T) {
	fresh := 50 * time.Millisecond
	c, co, prim := forgetfulCluster(t, fresh)
	ctx, cancel := ctx5()
	defer cancel()
	if _, err := co.bulk(ctx, "t", []WriteReq{{Op: OpCreate, ID: "first", Source: docSrc(1)}}); err != nil {
		t.Fatal(err)
	}
	_, since := co.names.token(ShardKey{"t", 0}, "")
	writeUntilForgotten(t, prim, since+1)
	time.Sleep(2 * fresh)
	createWithFirstAnswerLost(t, c, co, "d", "a write after a pause in which the shard forgot above the coordinator's token")
}

// A token is asked for once, not with every write: the answer to a
// write brings the next.
func TestForget_TokenIsAskedForOnce(t *testing.T) {
	c, co, _ := forgetfulCluster(t, 0)
	var tokens, writes atomic.Int32
	c.net.SetAfterCall(func(from, to NodeID, method string) bool {
		if from == co.ID() {
			switch method {
			case "token":
				tokens.Add(1)
			case "write":
				writes.Add(1)
			}
		}
		return false
	})
	ctx, cancel := ctx5()
	defer cancel()
	for i := 0; i < 5; i++ {
		if _, err := co.bulk(ctx, "t", []WriteReq{{Op: OpIndex, ID: fmt.Sprint("d", i), Source: docSrc(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	if tokens.Load() != 1 || writes.Load() != 5 {
		t.Fatalf("five writes in a row cost %d token calls and %d write calls; want 1 and 5", tokens.Load(), writes.Load())
	}
}
