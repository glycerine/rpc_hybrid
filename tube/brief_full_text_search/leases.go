package brief

import (
	"math/rand/v2"
	"time"
)

// Read leases keep a backup that has been cut off from its primary from
// answering reads that miss acknowledged writes.
//
// A backup serves reads only while it holds a lease from its primary
// (ServesReads). Each answer a backup gives the primary carries a stamp:
// the backup's monotonic clock when it took the request, in its current
// incarnation. The primary grants a lease by echoing the latest stamp of
// an in-sync, synced backup in a later frame; the backup may then serve
// reads until stamp + ReadLease by its own clock. The stamp was taken
// before the primary received it, so the lease ends, in real time, by
// the primary's receipt of the stamp plus ReadLease (plus a margin for
// clock rate): leaseEnd. A delayed frame can only shorten a lease.
//
// The primary acknowledges a write only once every peer that may still
// hold a lease has the write, or that lease has run out (waitInSync).
// For in-sync backups this changes nothing: they must ack anyway. It
// covers backups no longer in sync, whether the primary shrank them
// (it stops granting them leases first: revoked) or the controller
// removed them; and, through fenceUntil, leases an earlier primary (or
// an earlier incarnation of this one) may have granted before this
// replica became primary.

type leaseStamp struct {
	epoch, stamp int64
	at           time.Time // when the primary received it
}

func newEpoch() int64 { return int64(rand.Uint64()>>1) | 1 }

// leaseBound is how long after the primary receives a stamp the lease
// it grants with it can last: ReadLease plus a margin for the backup's
// clock running slow.
func (r *Replica) leaseBound() time.Duration {
	L := r.t.ReadLease
	return L + L/10 + time.Millisecond
}

// stampNow is this replica's monotonic clock, in its incarnation.
func (r *Replica) stampNow() int64 { return int64(time.Since(r.base)) + 1 }

// legacyLeases (tests only) makes a replica act on the wire as one from
// before read leases: as a primary it grants none, as a backup it stamps
// no answer.

// grantLocked grants peer a read lease in req if it is an in-sync,
// synced backup of this primary not being shrunk, and records how long
// the lease can last. r.mu held; leaseOK is the primary's own
// membership lease, checked by the caller.
func (r *Replica) grantLocked(peer NodeID, req *ReplicateReq, leaseOK bool) {
	st, ok := r.stamps[peer]
	p := r.pumps[peer]
	if r.legacyLeases || !leaseOK || !ok || !r.primary || p == nil || p.syncedTerm != r.term ||
		r.cfg == nil || !r.cfg.IsInSync(peer) || r.revoked[peer] == r.term {
		return
	}
	req.LeaseEpoch, req.LeaseStamp, req.LeaseNanos = st.epoch, st.stamp, int64(r.t.ReadLease)
	if end := st.at.Add(r.leaseBound()); end.After(r.leaseEnd[peer]) {
		r.leaseEnd[peer] = end
	}
}

// noteStamp records a peer's stamp from its answer.
func (r *Replica) noteStamp(peer NodeID, resp *ReplicateResp) {
	if resp.StampEpoch == 0 {
		return
	}
	r.mu.Lock()
	r.stamps[peer] = leaseStamp{resp.StampEpoch, resp.Stamp, time.Now()}
	r.mu.Unlock()
}

// takeLease stamps a backup's answer and takes the lease the request
// grants, if any.
func (r *Replica) takeLease(req *ReplicateReq, resp *ReplicateResp, stamp int64) {
	if r.legacyLeases {
		return
	}
	resp.StampEpoch, resp.Stamp = r.epoch, stamp
	if req.LeaseEpoch != r.epoch || req.LeaseStamp <= 0 || req.LeaseStamp > stamp {
		return
	}
	until := r.base.Add(time.Duration(req.LeaseStamp + req.LeaseNanos))
	r.mu.Lock()
	if until.After(r.readUntil) {
		r.readUntil = until
	}
	r.mu.Unlock()
}

// leaseBlockersLocked reports whether a peer outside the in-sync set
// may still hold a read lease without having acked through end, and if
// so the earliest time one such lease runs out. r.mu held.
func (r *Replica) leaseBlockersLocked(end uint64, now time.Time) (bool, time.Time) {
	var earliest time.Time
	blocked := false
	check := func(b NodeID, until time.Time) {
		if b == r.rc.Self || r.cfg.IsInSync(b) || !now.Before(until) {
			return
		}
		if p := r.pumps[b]; p != nil && p.syncedTerm == r.term && p.match >= end {
			return
		}
		if !blocked || until.Before(earliest) {
			earliest = until
		}
		blocked = true
	}
	for b, until := range r.leaseEnd {
		check(b, until)
	}
	if now.Before(r.fenceUntil) {
		for _, b := range r.members {
			check(b, r.fenceUntil)
		}
	}
	return blocked, earliest
}
