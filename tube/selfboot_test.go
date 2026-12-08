package tube

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	rpc "github.com/glycerine/rpc_hybrid"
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

// A sole member whose election timer fires becomes leader in a new term,
// and must vote for itself in that term before it leads: otherwise its
// saved state holds a vote from an older term, which PAR rejects at the
// next start (insufficient trustworthy evidence), so a single-node
// cluster (tube -demo) could not restart a second time.
func TestSoleMemberElectionVotesInItsNewTerm(t *testing.T) {
	n := specularNode(t, "f", FOLLOWER, 1, nil, "f")
	n.state.MC.ConfigTerm = 1
	n.PeerServiceName = TUBE_REPLICA
	n.MyPeer = &rpc.LocalPeer{Ctx: context.Background(), PeerServiceName: TUBE_REPLICA, PeerID: n.PeerID}
	n.state.VotedFor = n.PeerID
	n.state.VotedForName = n.name
	n.state.HaveVotedTerm = 1
	n.state.HaveVoted = true
	n.state.KVstore = newKVStore()
	path := filepath.Join(t.TempDir(), "state")
	cfg := &TubeConfig{}
	saver, _, err := cfg.NewRaftStatePersistor(path, n, false)
	if err != nil {
		t.Fatal(err)
	}
	defer saver.close()
	n.saver = saver
	if _, err := saver.save(n.state); err != nil {
		t.Fatal(err)
	}

	n.beginElection()

	if n.role != LEADER {
		t.Fatalf("sole member did not become leader: %v", n.role)
	}
	if _, err := saver.save(n.state); err != nil {
		t.Fatal(err)
	}
	n.state.KVstore.Close()
	reopened, st, err := cfg.NewRaftStatePersistor(path, n, true)
	if err != nil {
		t.Fatalf("saved state of the new leader cannot be reopened: %v", err)
	}
	defer reopened.close()
	if st != nil && st.KVstore != nil {
		defer st.KVstore.Close()
	}
	if st.CurrentTerm < 2 || st.HaveVotedTerm != st.CurrentTerm || st.VotedFor != n.PeerID {
		t.Fatalf("leader term %d, vote %q in term %d: want a self-vote in the new term", st.CurrentTerm, st.VotedFor, st.HaveVotedTerm)
	}
}
