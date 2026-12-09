package brief

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// A cluster that cannot place an index at all (fewer live nodes in
// distinct failure domains than the copyset size, and no copyset yet)
// refuses the create promptly and says what is missing, instead of
// waiting out the caller's deadline with "not placed yet".
func TestCreateIndex_UnplaceableFailsFastAndSaysWhy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 1, Replicas: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	n := lc.Nodes[0]
	if msg := n.PlacementShortfall(ctx); !strings.Contains(msg, "3 nodes") || !strings.Contains(msg, "1 live node") {
		t.Fatalf("PlacementShortfall = %q", msg)
	}
	t0 := time.Now()
	err = n.CreateIndex(ctx, IndexSpec{Name: "doc", Shards: 1})
	if err == nil {
		t.Fatal("an index no copyset can hold was created")
	}
	if took := time.Since(t0); took > 20*time.Second {
		t.Fatalf("took %v to refuse: it waited instead of failing fast", took)
	}
	if !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), "distinct failure domains") || !strings.Contains(err.Error(), "-replicas") {
		t.Fatalf("error does not say what is missing: %v", err)
	}
}

// A cluster that can place an index reports no shortfall.
func TestPlacementShortfall_NoneWhenPlaceable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	if msg := lc.Nodes[0].PlacementShortfall(ctx); msg != "" {
		t.Fatalf("3 nodes, R=3: shortfall %q", msg)
	}
	if err := lc.Nodes[0].CreateIndex(ctx, IndexSpec{Name: "doc", Shards: 1}); err != nil {
		t.Fatal(err)
	}
	if msg := lc.Nodes[0].PlacementShortfall(ctx); msg != "" {
		t.Fatalf("with a copyset: shortfall %q", msg)
	}
}

// An index that was recorded but cannot be placed (a refused create
// keeps its record) refuses writes promptly too, saying why, instead of
// each bulk request waiting out its deadline: "brief index" run twice on
// a too-small cluster waited 30 s and said only "1 of 1 bulk items failed".
func TestBulk_UnplacedIndexFailsFastAndSaysWhy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 1, Replicas: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	n := lc.Nodes[0]
	if err := n.CreateIndex(ctx, IndexSpec{Name: "doc", Shards: 1}); err == nil {
		t.Fatal("an index no copyset can hold was created")
	}
	t0 := time.Now()
	_, err = n.WriteDocs(ctx, "doc", []WriteReq{{Op: OpIndex, ID: "a", Source: []byte(`{"t":"x"}`)}})
	if took := time.Since(t0); took > 20*time.Second {
		t.Fatalf("took %v to refuse the write", took)
	}
	if !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), "not placed") || !strings.Contains(err.Error(), "-replicas") {
		t.Fatalf("write to an unplaced index: %v", err)
	}
}
