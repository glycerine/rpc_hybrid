package brief

import (
	"context"
	"strings"
	"testing"
)

// A write whose primary is this node goes to it directly: the requests,
// documents and all, are not encoded and decoded again on the way, as
// they are for another node.
func TestBulk_LocalPrimaryIsCalledDirectly(t *testing.T) {
	ctx := context.Background()
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	if err := lc.LoadDocs(ctx, "x", 1, []WriteReq{{Op: OpIndex, ID: "a", Source: []byte(`{"t":"one"}`)}}); err != nil {
		t.Fatal(err)
	}
	n := lc.Nodes[0]
	before := selfCallEncodes.Load()
	big := []byte(`{"t":"` + strings.Repeat("w ", 1<<20) + `"}`)
	res, err := n.WriteDocs(ctx, "x", []WriteReq{{Op: OpIndex, ID: "b", Source: big}})
	if err != nil || len(res) != 1 || res[0].Status >= 300 {
		t.Fatalf("bulk: %v %+v", err, res)
	}
	if k := selfCallEncodes.Load() - before; k != 0 {
		t.Fatalf("a local write encoded its request %d times", k)
	}
	d, err := n.Get(ctx, "x", "b")
	if err != nil || d == nil || len(d.Source) != len(big) {
		t.Fatalf("get: %v", err)
	}
}
