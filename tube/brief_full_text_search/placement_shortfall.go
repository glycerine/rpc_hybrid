package brief

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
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

// StrandedShards says which shards have no copy on a live member, or ""
// if none does (or it cannot tell). Such a shard takes no write or search
// until one of its nodes comes back: a write waits Timing.WriteWait, then
// fails. It happens when brief serve restarts under a new node name, its
// old data directory gone or moved, so brief serve warns of it at once.
func (n *Node) StrandedShards(ctx context.Context) string {
	v, err := loadView(ctx, n.cfg.CP)
	if err != nil {
		return ""
	}
	live := n.cfg.Membership.Live()
	var parts []string
	for _, index := range slices.Sorted(maps.Keys(v.maps)) {
		sm := v.maps[index]
		var shards []string
		gone := map[string]bool{}
		for i := range sm.Copysets {
			_, cfg := v.shardCfg(ShardKey{index, i})
			if cfg == nil {
				continue
			}
			copies := cfg.InSync
			if len(copies) == 0 && cfg.Primary != "" {
				copies = []string{cfg.Primary}
			}
			if len(copies) == 0 || slices.ContainsFunc(copies, func(id string) bool { return live[id] }) {
				continue
			}
			shards = append(shards, strconv.Itoa(i))
			for _, id := range copies {
				gone[id] = true
			}
		}
		if len(shards) > 0 {
			parts = append(parts, fmt.Sprintf("index %q shard(s) %s only on node(s) %s",
				index, strings.Join(shards, ","), strings.Join(slices.Sorted(maps.Keys(gone)), ", ")))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return fmt.Sprintf("%s, which are not running: writes to them wait up to %v (searches %v) for a restart, then fail with 503",
		strings.Join(parts, "; "), n.cfg.Timing.WriteWait, n.cfg.Timing.ReadWait)
}
