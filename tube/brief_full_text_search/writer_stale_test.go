package brief

import (
	"errors"
	"testing"
	"time"
)

// TestWaitInSync_StaleWriterRefused: the writer of a primary's stint waits
// until its batch is on the in-sync backups, then acks it. If the replica
// was deposed and made primary again meanwhile (a new stint: the
// rollback a new term may make can have replaced the batch's ops), the
// old writer's wait looked only at the replica as it is now, and acked
// ops that may no longer be in the log. A writer acks nothing after its
// stint ends.
func TestWaitInSync_StaleWriterRefused(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.setCfg(sess, func(c *ShardCfg) *ShardCfg {
		c = c.clone()
		c.Term++
		c.InSync = []NodeID{"a"} // nothing to wait for but the stint
		return c
	})
	h.propagate(sess)
	r := h.reps["a"]
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.mu.Lock()
		if r.leadsLocked() && r.term == h.cfg().Term {
			break
		}
		r.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("a does not lead in the new term")
		}
		time.Sleep(5 * time.Millisecond)
	}
	r.mu.Unlock()
	deadline = time.Now().Add(20 * time.Second)
	// the old writer's wait races its stint's end (a select): try often
	for i := 0; i < 20; i++ {
		// the backups' read leases run out: the stint's writer needs
		// nothing more (the harness may begin a new stint meanwhile, as
		// the backups rejoin: then wait with that one's)
		var old chan struct{}
		for {
			r.mu.Lock()
			old = r.stop
			r.mu.Unlock()
			err := r.waitInSync(sess, old, r.rc.Shard.Meta().LCP, 0, false)
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("the current stint's writer: %v", err)
			}
			time.Sleep(5 * time.Millisecond)
		}
		r.mu.Lock()
		r.stopPrimaryLocked()  // deposed ...
		r.startPrimaryLocked() // ... and primary again: a new stint
		r.mu.Unlock()
		err := r.waitInSync(sess, old, r.rc.Shard.Meta().LCP, 0, false)
		if !errors.As(err, new(ErrNotPrimary)) {
			t.Fatalf("try %d: the old stint's writer: %v; want ErrNotPrimary", i, err)
		}
	}
}
