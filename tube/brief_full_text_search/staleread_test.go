package brief

import "testing"

// A backup shrunk out of the in-sync set may not hear of it (its view of
// the placement is stale), yet once a write is acknowledged without it,
// it must no longer answer reads: every replica that still serves reads
// has every acknowledged write.
func TestReplication_ShrunkBackupStopsServingReads(t *testing.T) {
	h := newReplHarness(t, fastTiming())
	h.mustWrite("a", idx("before"))
	if !h.reps["c"].ServesReads() {
		t.Fatal("an in-sync backup should serve reads")
	}
	h.setStale("c", true) // c never learns it was shrunk
	h.net.Partition("a", "c")
	h.mustWrite("a", idx("during")) // acked once c is shrunk out
	if h.cfg().IsInSync("c") {
		t.Fatal("c should have been shrunk")
	}
	for _, n := range h.nodes {
		if h.reps[n].ServesReads() && !h.has(n, "during") {
			t.Fatalf("%s serves reads without the acknowledged write", n)
		}
	}
}
