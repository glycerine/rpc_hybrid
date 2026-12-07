package brief

import "sync"

// Membership is a node's view of cluster membership: who is live, and
// whether this node's own lease is valid. In production it comes from the
// Tube czar (tubemember.go); MemMembership serves tests and local clusters.
type Membership interface {
	// Live returns the current set of live members.
	Live() map[NodeID]bool
	// LeaseValid reports whether this node's membership lease is valid now,
	// discounted by the clock drift bound. Primaries act only while it is.
	LeaseValid() bool
	// Changed fires (is closed) when the live set changes.
	Changed() <-chan struct{}
}

// MemMembership is a shared in-memory membership service.
type MemMembership struct {
	mu   sync.Mutex
	live map[NodeID]bool
	ch   chan struct{}
}

func NewMemMembership() *MemMembership {
	return &MemMembership{live: map[NodeID]bool{}, ch: make(chan struct{})}
}

// SetLive marks a node live or dead (dead also revokes its lease).
func (m *MemMembership) SetLive(id NodeID, live bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.live[id] == live {
		return
	}
	if live {
		m.live[id] = true
	} else {
		delete(m.live, id)
	}
	close(m.ch)
	m.ch = make(chan struct{})
}

// ForNode returns node id's view.
func (m *MemMembership) ForNode(id NodeID) Membership { return &memView{m: m, id: id} }

type memView struct {
	m  *MemMembership
	id NodeID
}

func (v *memView) Live() map[NodeID]bool {
	v.m.mu.Lock()
	defer v.m.mu.Unlock()
	r := make(map[NodeID]bool, len(v.m.live))
	for k := range v.m.live {
		r[k] = true
	}
	return r
}

func (v *memView) LeaseValid() bool {
	v.m.mu.Lock()
	defer v.m.mu.Unlock()
	return v.m.live[v.id]
}

func (v *memView) Changed() <-chan struct{} {
	v.m.mu.Lock()
	defer v.m.mu.Unlock()
	return v.m.ch
}
