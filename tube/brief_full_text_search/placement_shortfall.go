package brief

import "context"

// PlacementShortfall says why no index can be placed now, or "" if one can.
func (n *Node) PlacementShortfall(ctx context.Context) string { return "" }
