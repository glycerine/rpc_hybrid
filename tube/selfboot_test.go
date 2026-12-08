package tube

import (
	"testing"
	"time"
)

// A lone replica with no membership (a fresh tube -demo node) adds
// itself, through its own node and its own URL as the leader guess: it
// becomes the only member and, so, the leader. tubeadd does the same
// from another process; from within the node the request used to be
// refused because the leader guess pointed back at itself.
func Test404_lone_node_adds_itself_and_leads(t *testing.T) {
	bubbleOrNot(t, func(t *testing.T) {
		cfg := NewTubeConfigTest(1, t.Name(), faketime)
		cfg.testNum = 404 // >= 400: no membership means no leadership
		c := NewCluster(t.Name(), cfg)
		c.Start()
		defer c.Close()
		node := c.Nodes[0]

		if look := node.Inspect(); look.MC != nil && look.MC.PeerNames.Len() > 0 {
			t.Fatalf("fresh node already has members: %v", look.MC)
		}
		_, _, err := node.AddPeerIDToCluster(bkg, false, false, node.name, node.PeerID, TUBE_REPLICA, node.BaseServerHostPort(), node.URL, 10*time.Second)
		if err != nil {
			t.Fatalf("self-add of a lone node: %v", err)
		}
		deadline := time.Now().Add(30 * time.Second)
		for {
			look := node.Inspect()
			_, member := look.MC.PeerNames.Get2(node.name)
			if member && look.Role == LEADER && look.CurrentLeaderName == node.name {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("lone node is not the leader and sole member: role %v, leader %q, MC %v", look.Role, look.CurrentLeaderName, look.MC)
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
}
