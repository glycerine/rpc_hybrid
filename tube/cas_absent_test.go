package tube

import (
	"context"
	"strings"
	"testing"
	"time"
)

// CASKeyMustNotExist (-1) as oldVersionCAS creates a key only if it is
// absent: a second create is rejected and leaves the first value intact.
func TestCASKeyMustNotExistCreatesOnlyIfAbsent(t *testing.T) {
	bubbleOrNot(t, func(t *testing.T) {
		c, _, leadi, _ := SetupTestCluster(t, 3, 0, 8701)
		defer c.Close()
		leader := c.Nodes[leadi]
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		tkt, err := leader.CAS(ctx, "t", "k", nil, Val("first"), 0, nil, "", 0, false, CASKeyMustNotExist, 0)
		if err != nil || !tkt.CASwapped {
			t.Fatalf("create of absent key: err=%v tkt=%v", err, tkt)
		}
		_, err = leader.CAS(ctx, "t", "k", nil, Val("second"), 0, nil, "", 0, false, CASKeyMustNotExist, 0)
		if err == nil || !strings.Contains(err.Error(), rejectedWritePrefix) {
			t.Fatalf("second create must be rejected, got %v", err)
		}
		rd, err := leader.Read(ctx, "t", "k", 0, nil)
		if err != nil || string(rd.Val) != "first" || rd.VersionRead != 1 {
			t.Fatalf("read: err=%v val=%q version=%v", err, rd.Val, rd.VersionRead)
		}
		// a version CAS still works on the created key
		tkt, err = leader.CAS(ctx, "t", "k", nil, Val("third"), 0, nil, "", 0, false, 1, 0)
		if err != nil || !tkt.CASwapped {
			t.Fatalf("version CAS after create: %v", err)
		}
		// out-of-range negative versions are refused by the client
		if _, err := leader.CAS(ctx, "t", "k2", nil, Val("x"), 0, nil, "", 0, false, -2, 0); err == nil {
			t.Fatal("oldVersionCAS -2 accepted")
		}
	})
}
