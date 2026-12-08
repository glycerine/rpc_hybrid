package brief

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// A node records in the control plane (Tube's brief-nodes table) where
// its data is: its host and its data directory. An operator, or brief
// wipe, finds every node's documents and indexes from there.
func TestNodeRecordsWhereItsDataIs(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 2, DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	recs, err := loadTable[NodeRec](ctx, lc.CP, TableNodes)
	if err != nil {
		t.Fatal(err)
	}
	host, _ := os.Hostname()
	for _, n := range lc.Nodes {
		r := recs[n.ID()]
		if r == nil {
			t.Fatalf("no record of node %s", n.ID())
		}
		want, _ := filepath.Abs(filepath.Join(dir, n.ID()))
		if r.DataDir != want || r.Host != host {
			t.Fatalf("node %s records data %q on host %q; want %q on %q", n.ID(), r.DataDir, r.Host, want, host)
		}
	}
}
