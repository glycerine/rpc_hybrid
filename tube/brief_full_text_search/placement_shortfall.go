package brief

import (
	"context"
	"fmt"
	"time"
)

// PlacementShortfall says why the cluster cannot place an index's shards
// now, or "" if it can (or cannot tell). Shards go to copysets, and a
// copyset needs Planner.R live nodes in distinct failure domains (a node
// without a domain is its own) beyond Planner.MinSpares spares. With no
// copyset yet and too few such nodes, nothing can be placed until more
// nodes join, so a create would only wait.
func (n *Node) PlacementShortfall(ctx context.Context) string {
	v, err := loadView(ctx, n.cfg.CP)
	if err != nil {
		return ""
	}
	for _, cs := range v.copysets {
		if cs.State != CopysetRetired {
			return "" // shards can go to an existing copyset
		}
	}
	R := max(n.cfg.Planner.R, 1)
	live := n.cfg.Membership.Live()
	doms := map[string]bool{}
	count := 0
	for id, info := range v.nodes {
		if live[id] && !v.drain[id] {
			doms[domainOf(info)] = true
			count++
		}
	}
	if len(doms) >= R && count >= R+n.cfg.Planner.MinSpares {
		return ""
	}
	spares := ""
	if n.cfg.Planner.MinSpares > 0 {
		spares = fmt.Sprintf(" (plus %d spare(s))", n.cfg.Planner.MinSpares)
	}
	return fmt.Sprintf("placing shards needs a copyset of %d nodes in distinct failure domains%s, "+
		"but the cluster has %d live node(s) in %d domain(s): start more brief serve nodes, "+
		"or run the nodes with -replicas %d or fewer", R, spares, count, len(doms), max(len(doms), 1))
}

// shortfallGrace is how long a create waits before it checks whether its
// index can be placed at all: nodes that are still joining get time to.
var shortfallGrace = 3 * time.Second

// StrandedShards is not written yet.
func (n *Node) StrandedShards(ctx context.Context) string { return "" }
