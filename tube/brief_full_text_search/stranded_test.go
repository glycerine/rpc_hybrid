package brief

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// A shard whose every copy is on nodes that are not live members (say a
// node restarted under a new name, with its old data directory gone) can
// take no write or search until one comes back. StrandedShards says so,
// naming the index, the shard and the nodes, for brief serve to warn
// about at once rather than leave a client waiting.
func TestStrandedShardsNamesTheGoneNode(t *testing.T) {
	c := newTestCluster(t)
	c.tweak = func(cfg *NodeConfig) { cfg.Planner.R = 1 }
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
	n := c.node(other)
	if why := n.StrandedShards(context.Background()); why != "" {
		t.Fatalf("every node is up, yet: %s", why)
	}
	c.kill(holder)
	why := n.StrandedShards(context.Background())
	if !strings.Contains(why, `"lost"`) || !strings.Contains(why, holder) {
		t.Fatalf("stranded shards: %q; want index \"lost\" and node %s named", why, holder)
	}
}

// A write to a stranded shard warns at once, while it still waits the
// whole WriteWait for the node to restart, and says it is waiting for a
// restart, and how long, before it fails.
func TestStrandedWriteWarnsAtOnceThenWaits(t *testing.T) {
	warned := make(chan string, 16)
	old := logWarnf
	logWarnf = func(format string, args ...any) { warned <- fmt.Sprintf(format, args...) }
	defer func() { logWarnf = old }()

	const wait = 2 * time.Second
	c := newTestCluster(t)
	c.tweak = func(cfg *NodeConfig) {
		cfg.Planner.R = 1
		cfg.Timing.WriteWait = wait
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
	n := c.node(other)
	c.kill(holder)
	for len(warned) > 0 {
		<-warned
	}

	if why := n.StrandedShards(context.Background()); !strings.Contains(why, "restart") || !strings.Contains(why, wait.String()) {
		t.Fatalf("stranded shards: %q; want it to say writes wait %v for a restart", why, wait)
	}

	start := time.Now()
	done := make(chan struct{})
	go func() {
		n.WriteDocs(context.Background(), "lost", []WriteReq{{Op: OpIndex, ID: "d2", Source: docSrc(2)}})
		close(done)
	}()
	select {
	case w := <-warned:
		if !strings.Contains(w, holder) || !strings.Contains(w, "lost") || !strings.Contains(w, "restart") || !strings.Contains(w, wait.String()) {
			t.Fatalf("warning %q; want shard lost/0, node %s, and waiting %v for a restart", w, holder, wait)
		}
		if el := time.Since(start); el > wait/2 {
			t.Fatalf("warned after %v, not at once", el)
		}
	case <-done:
		t.Fatal("the write ended with no warning")
	case <-time.After(wait / 2):
		t.Fatalf("no warning within %v of the write", wait/2)
	}
	select {
	case <-done:
		t.Fatalf("the write gave up after %v, before WriteWait %v", time.Since(start), wait)
	case <-time.After(wait / 2):
	}
	<-done
	// once per wait, not once per retry
	if extra := len(warned); extra > 0 {
		t.Fatalf("%d more warnings for the one write: %q", extra, <-warned)
	}
}
