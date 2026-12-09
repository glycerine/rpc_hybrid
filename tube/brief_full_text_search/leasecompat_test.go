package brief

import (
	"testing"
	"time"
)

// Read leases need no upgrade in lockstep. A replica running a binary
// from before read leases (legacyLeases: it neither grants leases as a
// primary nor stamps its answers as a backup; the fields it does not
// know are skipped on decode) works with upgraded ones:

// under an old primary, upgraded backups replicate every write but,
// never granted a lease, serve no reads, while the primary does;
func TestLeaseCompat_OldPrimaryNewBackups(t *testing.T) {
	h := newReplHarness(t, fastTiming())
	h.reps["a"].legacyLeases.Store(true)
	h.mustWrite("a", idx("x"))
	h.mustWrite("a", idx("y"))
	if !h.reps["a"].ServesReads() {
		t.Fatal("the primary should serve reads")
	}
	for _, n := range []NodeID{"b", "c"} {
		if !h.has(n, "y") {
			t.Fatalf("%s lacks an acknowledged write", n)
		}
		if h.reps[n].ServesReads() {
			t.Fatalf("%s serves reads under a primary that grants no lease", n)
		}
	}
}

// and an upgraded primary with an old backup (whose answers carry no
// stamp) serves reads, and acknowledges writes, once that backup is cut
// off, as promptly as before leases: it never granted it a lease to
// wait out.
func TestLeaseCompat_NewPrimaryOldBackup(t *testing.T) {
	h := newReplHarness(t, fastTiming())
	h.reps["c"].legacyLeases.Store(true)
	h.mustWrite("a", idx("x"))
	if !h.reps["a"].ServesReads() || !h.reps["b"].ServesReads() {
		t.Fatal("the primary and the upgraded backup should serve reads")
	}
	h.net.Partition("a", "c")
	start := time.Now()
	h.mustWrite("a", idx("y"))
	took := time.Since(start)
	if h.cfg().IsInSync("c") {
		t.Fatal("c should have been shrunk")
	}
	if bound := fastTiming().ReplicaTimeout + fastTiming().ReadLease; took > 2*bound {
		t.Fatalf("the write took %v with an old backup cut off", took)
	}
}
