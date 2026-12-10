package brief

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// bigDocOverTCP indexes one document of about size bytes into a
// three-node cluster whose nodes talk over rpc_hybrid (as brief serve's
// do), and wants it written, replicated to every replica, and found.
func bigDocOverTCP(t *testing.T, size int) {
	cp, mem := NewMemControlPlane(), NewMemMembership()
	// The times are a served cluster's, not those of the tests of
	// failover (fastTiming drops a backup that is silent for 150ms).
	// The three nodes are one process, and under the race detector it
	// stalls for longer than that while 100 MB are built, encoded and
	// copied: the primary dropped both backups before the write began.
	// And the search waits for the index to hold the document, which
	// bleve takes over 20 seconds to index there: longer than the 10
	// seconds a read waits by default.
	timing := fastTiming()
	timing.ReplicaTimeout = DefaultTiming().ReplicaTimeout
	timing.ReadWait = 3 * time.Minute
	var nodes []*Node
	for i, id := range []string{"a", "b", "c"} {
		tr, addr, err := ListenRPCTransport(id, "127.0.0.1:0", testRPCConfig())
		if err != nil {
			t.Fatal(err)
		}
		mem.SetLive(id, true)
		n, err := StartNode(bg, NodeConfig{Info: NodeInfo{ID: id, Addr: addr.String(), Domain: fmt.Sprintf("r%d", i)},
			CP: cp, Transport: tr, Membership: mem.ForNode(id), Timing: timing,
			Planner: PlannerConfig{R: 3}, Poll: 20 * time.Millisecond, CtlEvery: 20 * time.Millisecond, LeaseDur: 200 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, n)
	}
	defer func() {
		for _, n := range nodes {
			n.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(bg, 6*time.Minute)
	defer cancel()
	if err := nodes[0].CreateIndex(ctx, IndexSpec{Name: "big", Shards: 1}); err != nil {
		t.Fatal(err)
	}
	words := []string{"alpha", "bravo", "charlie", "delta", "echo"}
	var b strings.Builder
	for i := 0; b.Len() < size; i++ {
		b.WriteString(words[i%len(words)])
		b.WriteString(fmt.Sprintf("%d ", i%1000))
	}
	b.WriteString("needlexyz")
	src, _ := json.Marshal(map[string]string{"title": "big", "body": b.String()})
	res, err := nodes[1].WriteDocs(ctx, "big", []WriteReq{{Op: OpIndex, ID: "big1", Source: src}})
	if err != nil {
		t.Fatalf("bulk of a %d-byte document: %v", len(src), err)
	}
	if res[0].Status >= 300 {
		t.Fatalf("bulk of a %d-byte document: %+v", len(src), res[0])
	}
	sr, err := esSearchOn(ctx, nodes[2], "big", `{"query":{"query_string":{"query":"needlexyz"}},"size":0}`)
	if err != nil || sr.Total != 1 {
		for _, n := range nodes {
			for _, st := range n.LocalStatus() {
				t.Logf("%s: role %s term %d primary %s insync %v lcp %d gcp %d indexed %d docs %d", st.Node, st.Role, st.Term, st.Primary, st.InSync, st.LCP, st.GCP, st.Indexed, st.Docs)
			}
		}
		t.Fatalf("search: %v %+v", err, sr)
	}
	eventually(t, "every replica holds the big document", func() bool {
		for _, n := range nodes {
			st := n.LocalStatus()
			if len(st) != 1 || st[0].Docs != 1 {
				return false
			}
		}
		return true
	})
}

// A document over rpc_hybrid's single-message payload (about 1.2 MB) is
// written and replicated between nodes like any other.
func TestBigDoc_OverOneMessage(t *testing.T) { bigDocOverTCP(t, 5<<20) }

// A document at the 100 MB file limit (MaxFileDocBytes) is written,
// replicated and found over TCP.
func TestBigDoc_AtTheFileLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("uses several GB of memory")
	}
	bigDocOverTCP(t, MaxFileDocBytes-4096)
}
