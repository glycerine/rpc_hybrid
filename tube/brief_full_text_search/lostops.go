package brief

import (
	"context"
	"errors"
	"log"
)

// A replica that may have lost ops.
//
// With async durability (index.translog.durability: async) a replica
// acknowledges an op before its store has synced it, and a crash loses
// the commits that were not synced. A replica that is back before its
// failure was seen keeps its place in the record: still in sync, perhaps
// still the primary, in the same term, without ops it acknowledged. The
// design rests on an in-sync replica holding every acknowledged write
// (proof/: acked_in_sync), so such a replica is in sync no longer:
//
//   - as the record's primary it would go on in its term with a log
//     shorter than its backups', and assign their seqnos again;
//   - as an in-sync backup it could be made primary, and roll back, on
//     the replicas that kept them, the writes it lost.
//
// A store knows that it was stopped with commits unsynced
// (Shard.MayHaveLostOps). Its replica then is no primary and takes no
// replication frame until the record has it out of the in-sync set, and
// gets itself out by CAS (leave): as the primary it hands the shard to
// another in-sync member, which holds every acknowledged write; as a
// backup it removes itself. Out of the in-sync set it is brought back
// like any replica that fell behind. Only when it is the one in-sync
// member left does the loss stand: no replica holds what it lacks.

var errLostOps = errors.New("brief: replica restarted without its last commits and is leaving the in-sync set")

// lostLocked acts on r.cfg for a replica that may have lost ops: out of
// the in-sync set it has nothing to answer for; in it, it leaves. r.mu
// held.
func (r *Replica) lostLocked() {
	if !r.lost {
		return
	}
	if r.cfg.Primary != r.rc.Self && !r.cfg.IsInSync(r.rc.Self) {
		r.lost = false
		r.rc.Shard.FoundOps()
		return
	}
	if !r.leaving {
		r.leaving = true
		r.wg.Add(1)
		go r.leave()
	}
}

// leave takes this replica, which may have lost ops, out of the in-sync
// set of the record.
func (r *Replica) leave() {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	defer r.wg.Done()
	for {
		r.mu.Lock()
		lost, members := r.lost, r.members
		if !lost {
			r.leaving = false
		}
		r.mu.Unlock()
		if !lost {
			return
		}
		self := r.rc.Self
		alone := false
		ctx, cancel := context.WithTimeout(context.Background(), r.t.ReplicaTimeout)
		nw, err := r.rc.Env.UpdateShardCfg(ctx, r.rc.Key, func(cur *ShardCfg) (*ShardCfg, error) {
			alone = false
			switch {
			case cur == nil:
			case cur.Primary == self:
				for _, b := range cur.InSync {
					if _, ok := r.rc.Env.Node(b); ok && b != self {
						n, _ := cur.WithPrimary(b)
						return n, nil
					}
				}
				alone = true
			case cur.IsInSync(self):
				n, _ := cur.WithInSyncRemoved(self)
				return n, nil
			}
			return nil, ErrNoChange
		})
		cancel()
		switch {
		case err == nil:
			r.SetConfig(sess, nw, members)
		case errors.Is(err, ErrNoChange) && alone:
			// no other replica is in sync: none holds what this one lacks
			log.Printf("brief: shard %v on %s: restarted without its last unsynced commits, and no other replica is in sync: "+
				"writes acknowledged in the last sync interval may be lost", r.rc.Key, self)
			r.mu.Lock()
			r.lost, r.leaving = false, false
			r.rc.Shard.FoundOps()
			cfg := r.cfg
			r.mu.Unlock()
			r.SetConfig(sess, cfg, members)
			return
		default:
			r.rc.Env.RequestRefresh()
		}
		if !sleepOr(r.t.Retry, r.closed, nil) {
			return
		}
	}
}
