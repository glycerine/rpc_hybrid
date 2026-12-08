package brief

import (
	"context"
	"slices"
	"testing"

	"github.com/glycerine/rpc_hybrid/tube"
)

// A cluster's Tube tables are its prefix and the table: brief-catalog,
// not brief-brief-catalog. brief wipe drops that cluster's tables, and
// the doubled names of older Brief versions, but never another cluster's
// whose prefix merely starts with this one's (brief-prod- under brief-).
func TestTubeTableNames(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a Tube cluster")
	}
	bubbleOrNot(t, func(t *testing.T) {
		c, _, leadi, _ := tube.SetupTestCluster(t, 3, 0, 8721)
		defer c.Close()
		n := c.Nodes[leadi]
		ctx := context.Background()
		tables := func() []string {
			tkt, err := n.ShowKeys(ctx, "", 0, nil)
			if err = tktErr(tkt, err); err != nil {
				t.Fatal(err)
			}
			var names []string
			if tkt.KeyValRangeScan != nil {
				for _, lf := range tkt.KeyValRangeScan.Leafz {
					names = append(names, lf.Key)
				}
			}
			slices.Sort(names)
			return names
		}
		put := func(cp *TubeControlPlane, table string) {
			if _, err := cp.CAS(ctx, table, "k", 0, []byte("v")); err != nil {
				t.Fatalf("%s%s: %v", cp.prefix, table, err)
			}
		}
		cp := NewTubeControlPlane(n, "brief-")
		put(cp, TableCatalog)
		put(cp, TableNodes)
		if got := tables(); !slices.Contains(got, "brief-catalog") || !slices.Contains(got, "brief-nodes") {
			t.Fatalf("tables %v; want brief-catalog and brief-nodes", got)
		}
		put(NewTubeControlPlane(n, "brief-brief-"), "catalog") // an older Brief's
		put(NewTubeControlPlane(n, "brief-prod-"), "catalog")  // another cluster's

		if _, err := cp.DropTables(ctx); err != nil {
			t.Fatal(err)
		}
		got := tables()
		for _, gone := range []string{"brief-catalog", "brief-nodes", "brief-brief-catalog"} {
			if slices.Contains(got, gone) {
				t.Fatalf("after wipe, tables %v still have %s", got, gone)
			}
		}
		if !slices.Contains(got, "brief-prod-catalog") {
			t.Fatalf("wiping cluster brief- dropped cluster brief-prod-'s table: left %v", got)
		}
	})
}
