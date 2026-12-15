package brief

import "testing"

// A backup shrunk out of the in-sync set may not hear of it (its view of
// the placement is stale), yet once a write is acknowledged without it,
// it must no longer answer reads: every replica that still serves reads
// has every acknowledged write.
func TestReplication_ShrunkBackupStopsServingReads(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("before"))
	eventually(t, "an in-sync backup serves reads", h.reps["c"].ServesReads)
	h.setStale("c", true) // c never learns it was shrunk
	h.net.Partition("a", "c")
	h.mustWrite("a", idx("during")) // acked once c is shrunk out
	if h.cfg().IsInSync("c") {
		t.Fatal("c should have been shrunk")
	}
	for _, n := range h.nodes {
		if h.reps[n].ServesReads() && !h.has(sess, n, "during") {
			t.Fatalf("%s serves reads without the acknowledged write", n)
		}
	}
}

// The same when the controller, not the primary, takes a backup out of
// the in-sync set: the primary learns it at once, the backup (stale)
// never does, and a write the primary then acknowledges without it must
// not be missing from a replica that serves reads.
func TestReplication_RemovedBackupStopsServingReads(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", idx("before"))
	h.setStale("c", true)
	h.net.Partition("a", "c")
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg { n, _ := c.WithInSyncRemoved("c"); return n })
	h.mustWrite("a", idx("after-removal"))
	for _, n := range h.nodes {
		if h.reps[n].ServesReads() && !h.has(sess, n, "after-removal") {
			t.Fatalf("%s serves reads without the acknowledged write", n)
		}
	}
}
