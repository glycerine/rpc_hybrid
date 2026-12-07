package main

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// brief serve warns when its cluster cannot place any index (too few live
// nodes for -replicas), and says nothing when it can.
func TestWatchPlacement_WarnsWhenTooFewNodes(t *testing.T) {
	for _, tc := range []struct {
		nodes, replicas int
		warn            bool
	}{{1, 3, true}, {3, 3, false}} {
		ctx, cancel := context.WithCancel(context.Background())
		lc, err := brief.StartLocalCluster(ctx, brief.LocalClusterConfig{Nodes: tc.nodes, Replicas: tc.replicas})
		if err != nil {
			t.Fatal(err)
		}
		var out syncBuf
		done := make(chan struct{})
		go func() {
			defer close(done)
			watchPlacement(ctx, lc.Nodes[0], &out, 0, 20*time.Millisecond)
		}()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) && !strings.Contains(out.String(), "warning") {
			time.Sleep(20 * time.Millisecond)
			if !tc.warn && time.Now().After(deadline.Add(-4*time.Second)) {
				break // a second of checks is enough to see no warning
			}
		}
		cancel()
		<-done
		lc.Close()
		got := out.String()
		if tc.warn && (!strings.Contains(got, "warning") || !strings.Contains(got, "-replicas")) {
			t.Fatalf("%d node(s), -replicas %d: no warning: %q", tc.nodes, tc.replicas, got)
		}
		if !tc.warn && got != "" {
			t.Fatalf("%d node(s), -replicas %d: unexpected output %q", tc.nodes, tc.replicas, got)
		}
	}
}
