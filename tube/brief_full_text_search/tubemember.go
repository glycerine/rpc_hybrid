package brief

import (
	"sync"
	"time"

	"github.com/glycerine/rpc_hybrid/tube"
)

// TubeMembership implements Membership from a Tube RMember: the czar's
// roster upcalls give the live set (Brief node ids are Tube member
// names), and operating-lease grants give LeaseValid, discounted by the
// clock drift bound. It must be the only reader of the RMember's channels.
type TubeMembership struct {
	drift time.Duration
	now   func() time.Time

	mu    sync.Mutex
	live  map[NodeID]bool
	until time.Time
	ch    chan struct{}

	done chan struct{}
	once sync.Once
}

// NewTubeMembership consumes m's channels. m must be started and Ready.
func NewTubeMembership(m *tube.RMember) *TubeMembership {
	return newTubeMembership(m.UpcallMembershipChangeCh, m.OperatingLeaseRenewCh, m.ClockDriftBound, time.Now)
}

func newTubeMembership(up <-chan *tube.PingReply, grants <-chan tube.OperatingLeaseRenewal, drift time.Duration, now func() time.Time) *TubeMembership {
	t := &TubeMembership{drift: drift, now: now, live: map[NodeID]bool{}, ch: make(chan struct{}), done: make(chan struct{})}
	go t.loop(up, grants)
	return t
}

func (t *TubeMembership) loop(up <-chan *tube.PingReply, grants <-chan tube.OperatingLeaseRenewal) {
	for {
		select {
		case <-t.done:
			return
		case r := <-up:
			if live, ok := liveFromPingReply(r); ok {
				t.setLive(live)
			}
		case g := <-grants:
			t.mu.Lock()
			if g.Until.After(t.until) {
				t.until = g.Until
			}
			t.mu.Unlock()
		}
	}
}

// liveFromPingReply extracts member names; malformed replies are ignored.
func liveFromPingReply(r *tube.PingReply) (map[NodeID]bool, bool) {
	if r == nil || r.Members == nil || r.Vers == nil {
		return nil, false
	}
	live := map[NodeID]bool{}
	if d := r.Members.CzarDet; d != nil && d.Det != nil && d.Det.Name != "" {
		live[d.Det.Name] = true
	} else if r.Members.CzarName != "" {
		live[r.Members.CzarName] = true
	}
	if r.Members.PeerNames != nil {
		for name, d := range r.Members.PeerNames.All() {
			if d != nil && d.Det != nil && d.Det.Name != "" {
				name = d.Det.Name
			}
			if name != "" {
				live[name] = true
			}
		}
	} else {
		for _, d := range r.Members.SerzPeerDetails {
			if d != nil && d.Det != nil && d.Det.Name != "" {
				live[d.Det.Name] = true
			}
		}
	}
	return live, len(live) > 0
}

func (t *TubeMembership) setLive(live map[NodeID]bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	same := len(live) == len(t.live)
	for k := range live {
		if !t.live[k] {
			same = false
		}
	}
	if same {
		return
	}
	t.live = live
	close(t.ch)
	t.ch = make(chan struct{})
}

func (t *TubeMembership) Live() map[NodeID]bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	r := make(map[NodeID]bool, len(t.live))
	for k := range t.live {
		r[k] = true
	}
	return r
}

func (t *TubeMembership) LeaseValid() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return !t.until.IsZero() && t.now().Before(t.until.Add(-t.drift))
}

func (t *TubeMembership) Changed() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ch
}

// Close stops consuming the RMember's channels.
func (t *TubeMembership) Close() { t.once.Do(func() { close(t.done) }) }
