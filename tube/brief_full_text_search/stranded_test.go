package brief

import (
	"context"
	"strings"
	"testing"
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
