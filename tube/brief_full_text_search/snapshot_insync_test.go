package brief

import (
	"sync"
	"testing"
	"time"
)

// TestSnapshot_BackupLossMidSnapshotStillSucceeds: a backup of a shard
// dies while the shard is being snapshotted. Its removal from the in-sync
// set bumps the shard's term, but the primary stays primary and rolls
// nothing back, so the session's point is intact and the shard snapshot
// must succeed (a rollback would move the shard generation and fail it).
func TestSnapshot_BackupLossMidSnapshotStillSucceeds(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	c := newTestCluster(t, "a", "b", "c", "d")
	e0 := newSnapES(t, c, "a", true)
	e0.must(200, "PUT", "/snap-b", `{"settings":{"number_of_shards":1}}`)
	snapBulk(e0, "snap-b", 0, 120)
	ctx, cancel := ctx5()
	defer cancel()
	c.any().reload(ctx)
	k := ShardKey{"snap-b", 0}
	_, cfg := c.any().curView().shardCfg(k)
	if cfg == nil || len(cfg.InSync) < 2 {
		t.Fatalf("shard config %+v", cfg)
	}
	var victim NodeID
	for _, id := range cfg.InSync {
		if id != cfg.Primary {
			victim = id
			break
		}
	}
	coord := cfg.Primary
	term0 := cfg.Term
	e := newSnapES(t, c, coord, true)
	snapPutRepo(e, "snap-repo")
	before := snapAllDocs(sess, t, c, "snap-b")
	setSnapPageBytes(t, 300)
	var once sync.Once
	setSnapHook(t, func(sk ShardKey, page int, node NodeID) {
		if sk != k || page != 1 {
			return
		}
		once.Do(func() {
			c.kill(victim)
			deadline := time.Now().Add(10 * time.Second)
			for time.Now().Before(deadline) {
				c.node(coord).reload(ctx)
				if _, cf := c.node(coord).curView().shardCfg(k); cf != nil && cf.Term > term0 && !cf.IsInSync(victim) {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
			t.Errorf("the backup's removal never bumped the term")
		})
	})
	b := e.must(200, "PUT", "/_snapshot/snap-repo/b1?wait_for_completion=true", `{"indices":"snap-b"}`)
	snapPageHook.Clear()
	if get(b, "snapshot.state") != "SUCCESS" {
		t.Fatalf("snapshot after losing a backup mid-session: %v", b)
	}
	e.must(200, "POST", "/_snapshot/snap-repo/b1/_restore?wait_for_completion=true", `{"rename_pattern":"(.+)","rename_replacement":"r-$1"}`)
	sameDocs(t, "r-snap-b", snapAllDocs(sess, t, c, "r-snap-b"), before)
}
