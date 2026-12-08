package brief

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/bleve/v2"
)

// A shard whose only copy was on a node that is gone for good (a node
// kept in memory, restarted under a new name) is unavailable: a search or
// a write with no deadline of its own fails with 503 after waiting
// ReadWait or WriteWait, and says which node the shard's copies were on,
// rather than retrying forever.
func TestLostShardFailsRatherThanHangs(t *testing.T) {
	c := newTestCluster(t)
	c.tweak = func(cfg *NodeConfig) {
		cfg.Planner.R = 1
		cfg.Timing.ReadWait = 300 * time.Millisecond
		cfg.Timing.WriteWait = 300 * time.Millisecond
	}
	c.add(NodeInfo{ID: "a", Domain: "rack0"})
	c.add(NodeInfo{ID: "b", Domain: "rack1"})
	c.createIndex("lost", 1)
	c.bulk("lost", WriteReq{Op: OpIndex, ID: "d1", Source: docSrc(1)})
	holder, err := primaryOf(c.any().curView(), ShardKey{"lost", 0})
	if err != nil {
		t.Fatal(err)
	}
	other := "a"
	if holder == "a" {
		other = "b"
	}
	c.kill(holder)
	n := c.node(other)

	type result struct {
		err error
		res []WriteResult
	}
	within := func(what string, f func() result) result {
		t.Helper()
		ch := make(chan result, 1)
		go func() { ch <- f() }()
		select {
		case r := <-ch:
			return r
		case <-time.After(10 * time.Second):
			t.Fatalf("%s on a lost shard still waiting after 10s", what)
		}
		return result{}
	}
	r := within("search", func() result {
		_, err := n.Search(context.Background(), "lost", bleve.NewSearchRequest(bleve.NewMatchAllQuery()), SearchOptions{})
		return result{err: err}
	})
	if !errors.Is(r.err, ErrUnavailable) || !strings.Contains(r.err.Error(), holder) {
		t.Fatalf("search: %v; want unavailable, naming node %s", r.err, holder)
	}
	r = within("write", func() result {
		res, err := n.Bulk(context.Background(), "lost", []WriteReq{{Op: OpIndex, ID: "d2", Source: docSrc(2)}})
		return result{err: err, res: res}
	})
	msg := ""
	if r.err != nil {
		msg = r.err.Error()
	} else if len(r.res) == 1 && r.res[0].Status == 503 {
		msg = r.res[0].Error
	}
	if !strings.Contains(msg, "unavailable") || !strings.Contains(msg, holder) {
		t.Fatalf("write: err %v, results %+v; want unavailable, naming node %s", r.err, r.res, holder)
	}
}
