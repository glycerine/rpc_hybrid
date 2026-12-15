package brief

import (
	"math/rand/v2"
	"time"
)

// Who may answer reads (proof/, tla/BriefHandoffLease.tla): a replica
// that answers a read must hold every write acknowledged to a client,
// whoever acknowledged it. The control plane may name a new primary at
// any time, while the old one is alive and has not heard of it, so no
// replica may answer on the strength of its own view of the config.
//
// A primary has read authority while every backup it needs (the in-sync
// set of its view, and any backup it is joining: tryJoin) has answered,
// in the primary's current term, a frame the primary sent less than
// ReadLease ago (authorityLocked). A backup
// that answers a frame has not seen a newer term; once it has, it
// refuses this primary's frames, and the authority runs out.
//
// A backup serves reads only while it holds a lease from its primary
// (ServesReads). Each answer a backup gives the primary carries a stamp:
// the backup's monotonic clock when it took the request, in its current
// incarnation. The primary grants a lease, only while it has read
// authority itself, by echoing the latest stamp of an in-sync, synced
// backup in a later frame; the backup may then serve reads until stamp +
// ReadLease by its own clock. The stamp was taken before the primary
// received it, so the lease ends, in real time, by the primary's receipt
// of the stamp plus ReadLease (plus a margin for clock rate): leaseEnd.
// A delayed frame can only shorten a lease.
//
// The fence: a primary acknowledges no write until twice the lease bound
// after the last frame it took itself as a backup (lastAccept), or after
// it restarted. The primary it took that frame from lost its authority
// within one bound of it, and any lease that primary granted while it
// had authority ends within two. A primary that has been one for longer
// is past its fence, and so is the new primary after a crash failover,
// which the controller starts only once a membership lease ran out. A
// planned handoff (a drain's failover, a move's flip) holds writes for
// up to the two bounds.
//
// The primary also acknowledges a write only once every peer it granted
// a lease itself has the write, or that lease has run out (waitInSync).
// For in-sync backups this changes nothing: they must ack anyway. It
// covers backups no longer in sync, whether the primary shrank them (it
// stops granting them leases first: revoked) or the controller removed
// them.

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

// authorityLocked reports whether this replica is a primary with read
// authority at now: it has seen no newer term, and every backup it needs
// has answered, in its current term, a frame it sent less than ReadLease
// before. A primary that needs no backup has it always. r.mu held.
func (r *Replica) authorityLocked(now time.Time) bool {
	if !r.leadsLocked() {
		return false
	}
	for _, b := range r.neededLocked() {
		p := r.pumps[b]
		if p == nil || p.ackTerm != r.term || !now.Before(p.ackSent.Add(r.t.ReadLease)) {
			return false
		}
	}
	return true
}

// fenceLocked is the time before which this replica, as a primary,
// acknowledges nothing: twice the lease bound after the last frame it
// took. r.mu held.
func (r *Replica) fenceLocked() time.Time {
	if r.lastAccept.IsZero() {
		return time.Time{}
	}
	return r.lastAccept.Add(2 * r.leaseBound())
}

// grantLocked grants peer a read lease in req if it is an in-sync,
// synced backup of this primary not being shrunk, and this primary has
// read authority now; it records how long the lease can last. r.mu
// held; leaseOK is the primary's own membership lease, checked by the
// caller.
func (r *Replica) grantLocked(peer NodeID, req *ReplicateReq, leaseOK bool, now time.Time) {
	st, ok := r.stamps[peer]
	p := r.pumps[peer]
	if r.legacyLeases.Load() || !leaseOK || !ok || !r.primary || p == nil || p.syncedTerm != r.term ||
		r.cfg == nil || !r.cfg.IsInSync(peer) || r.revoked[peer] == r.term || !r.authorityLocked(now) {
		return
	}
	req.LeaseEpoch, req.LeaseStamp, req.LeaseNanos = st.epoch, st.stamp, int64(r.t.ReadLease)
	if end := st.at.Add(r.leaseBound()); end.After(r.leaseEnd[peer]) {
		r.leaseEnd[peer] = end
	}
}

// noteAnswer records that peer answered a frame of term that this
// primary sent at sent, and the answer's stamp.
func (r *Replica) noteAnswer(peer NodeID, term int64, sent time.Time, resp *ReplicateResp) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p := r.pumps[peer]; p != nil && r.primary && term == r.term {
		if p.ackTerm != term || sent.After(p.ackSent) {
			p.ackTerm, p.ackSent = term, sent
		}
		p.ackAt = time.Now()
		p.callUntil = time.Time{}
	}
	if resp.StampEpoch != 0 {
		r.stamps[peer] = leaseStamp{resp.StampEpoch, resp.Stamp, time.Now()}
	}
}

// dropSilent removes from the in-sync set (shrink) every backup that has
// answered no frame for ReplicaTimeout: without its answers this primary
// has no read authority and grants no leases, so nothing could read the
// shard until a write came to shrink it. It runs on the writer
// goroutine. The error is the first shrink's that failed.
func (r *Replica) dropSilent(sess *Session) error {
	now := time.Now()
	var silent []NodeID
	r.mu.Lock()
	if r.leadsLocked() {
		for _, b := range r.neededLocked() {
			p := r.pumps[b]
			if p == nil {
				continue
			}
			if p.silent(r.term, r.termSince, now, r.t.ReplicaTimeout) {
				silent = append(silent, b)
			}
		}
	}
	r.mu.Unlock()
	for _, b := range silent {
		if err := r.shrink(sess, b); err != nil {
			return err
		}
	}
	return nil
}

// silent reports whether the pump's peer has answered nothing for
// timeout, in a term that began at termSince.
func (p *pump) silent(term int64, termSince, now time.Time, timeout time.Duration) bool {
	last := termSince
	if p.since.After(last) {
		last = p.since
	}
	// An answer is a sign of life when it comes, however long ago the
	// frame it answers was sent (read authority counts from the sending,
	// authorityLocked; this does not).
	if p.ackTerm == term && p.ackAt.After(last) {
		last = p.ackAt
	}
	// a call that carries a large frame has longer to be answered
	return now.Sub(last) >= timeout && !now.Before(p.callUntil)
}

// takeLease stamps a backup's answer and takes the lease the request
// grants, if any.
func (r *Replica) takeLease(req *ReplicateReq, resp *ReplicateResp, stamp int64) {
	if r.legacyLeases.Load() {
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

// dropLease gives up this backup's read lease: its store is about to be
// replaced by a copy, and is no place to read from until its primary
// has it in sync again and grants a new one.
func (r *Replica) dropLease() {
	r.mu.Lock()
	r.readUntil = time.Time{}
	r.mu.Unlock()
}

// leaseBlockersLocked reports whether a peer outside the in-sync set
// may still hold a read lease without having acked through end, or the
// fence is not past, and if so the earliest time one of them is.
// r.mu held.
func (r *Replica) leaseBlockersLocked(end uint64, now time.Time) (bool, time.Time) {
	var earliest time.Time
	blocked := false
	check := func(b NodeID, until time.Time) {
		if b == r.rc.Self || r.needsLocked(b) || !now.Before(until) {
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
	// the fence: a lease an earlier primary granted, to a peer this one
	// may not know of, and that primary's own read authority
	if f := r.fenceLocked(); now.Before(f) {
		if !blocked || f.Before(earliest) {
			earliest = f
		}
		blocked = true
	}
	return blocked, earliest
}
