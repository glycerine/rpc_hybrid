package brief

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"

	"github.com/glycerine/greenpack/msgp"
)

// ErrUnreachable: the peer could not be reached (down, partitioned,
// unknown, or the connection failed).
var ErrUnreachable = errors.New("brief: peer unreachable")

// ErrNotPrimary: the receiver is not the primary of the shard for the
// current term. Primary is a hint, possibly empty.
type ErrNotPrimary struct{ Primary NodeID }

func (e ErrNotPrimary) Error() string { return "brief: not primary (primary hint: " + e.Primary + ")" }

// ErrNoReplica: this node holds no replica of the shard.
type ErrNoReplica struct{ Shard string }

func (e ErrNoReplica) Error() string { return "brief: no replica of " + e.Shard + " here" }

// Handler serves one request. req is the greenpack payload: the
// handler's own, which no one changes afterwards, so what it decodes
// from req may point into it. Likewise the reply it returns must be
// bytes it will not change (a fresh encoding).
type Handler func(ctx context.Context, from NodeID, method string, req []byte) ([]byte, error)

// Transport is the data plane: request/response calls between nodes.
type Transport interface {
	// Call sends req (greenpack-encoded) and decodes the reply into resp
	// (if non-nil).
	Call(ctx context.Context, to NodeInfo, method string, req msgp.Marshaler, resp msgp.Unmarshaler) error
	Serve(h Handler)
	Close() error
}

func encode(v msgp.Marshaler) ([]byte, error) {
	if v == nil || isNilPtr(v) {
		return nil, nil
	}
	return v.MarshalMsg(nil)
}

// decode decodes a received request or reply b into v, with v's []byte
// fields (doc sources) pointing into b rather than copied out of it.
// Every transport hands a receiver bytes it alone holds (a fresh
// network buffer, or a fresh encoding), and nothing changes them
// afterwards.
func decode(b []byte, v msgp.Unmarshaler) error {
	if v == nil || isNilPtr(v) || len(b) == 0 {
		return nil
	}
	if c, ok := v.(cfgUnmarshaler); ok {
		return unmarshalAliasing(b, c)
	}
	return unmarshalMsg(b, v)
}

func toWire(err error) *WireErr {
	if err == nil {
		return nil
	}
	var st ErrStaleTerm
	var gap ErrGap
	var rp ErrResyncPoint
	var np ErrNotPrimary
	var nr ErrNoReplica
	var sr ErrStaleRequest
	switch {
	case errors.As(err, &sr):
		return &WireErr{Code: "stale_request", NeedFrom: sr.Point, Hint: sr.UUID, Msg: err.Error()}
	case errors.As(err, &st):
		return &WireErr{Code: "stale_term", Known: st.Known, Msg: err.Error()}
	case errors.As(err, &gap):
		return &WireErr{Code: "gap", NeedFrom: gap.NeedFrom, Msg: err.Error()}
	case errors.As(err, &rp):
		return &WireErr{Code: "resync_point", NeedFrom: rp.K, Msg: err.Error()}
	case errors.As(err, &np):
		return &WireErr{Code: "not_primary", Hint: np.Primary, Msg: err.Error()}
	case errors.As(err, &nr):
		return &WireErr{Code: "no_replica", Hint: nr.Shard, Msg: err.Error()}
	case errors.Is(err, ErrOpsTruncated):
		return &WireErr{Code: "ops_truncated", Msg: err.Error()}
	case errors.Is(err, ErrOutcomeUnknown):
		return &WireErr{Code: "outcome_unknown", Msg: err.Error()}
	case errors.Is(err, ErrNeedSync):
		return &WireErr{Code: "need_sync", Msg: err.Error()}
	case errors.Is(err, ErrNoFileCopy):
		return &WireErr{Code: "no_file_copy", Msg: err.Error()}
	case errors.Is(err, ErrFileCopyBusy):
		return &WireErr{Code: "file_copy_busy", Msg: err.Error()}
	case errors.Is(err, ErrNotFound):
		return &WireErr{Code: "not_found", Msg: err.Error()}
	case errors.Is(err, ErrClosed):
		return &WireErr{Code: "closed", Msg: err.Error()}
	case errors.Is(err, ErrUnavailable):
		return &WireErr{Code: "unavailable", Msg: err.Error()}
	case errors.Is(err, context.DeadlineExceeded):
		return &WireErr{Code: "deadline", Msg: err.Error()}
	}
	return &WireErr{Code: "error", Msg: err.Error()}
}

func (w *WireErr) toErr() error {
	switch w.Code {
	case "stale_term":
		return ErrStaleTerm{Known: w.Known}
	case "gap":
		return ErrGap{NeedFrom: w.NeedFrom}
	case "resync_point":
		return ErrResyncPoint{K: w.NeedFrom}
	case "not_primary":
		return ErrNotPrimary{Primary: w.Hint}
	case "no_replica":
		return ErrNoReplica{Shard: w.Hint}
	case "stale_request":
		return ErrStaleRequest{UUID: w.Hint, Point: w.NeedFrom}
	case "ops_truncated":
		return ErrOpsTruncated
	case "outcome_unknown":
		return fmt.Errorf("%w: %s", ErrOutcomeUnknown, w.Msg)
	case "need_sync":
		return ErrNeedSync
	case "no_file_copy":
		return fmt.Errorf("%w: %s", ErrNoFileCopy, w.Msg)
	case "file_copy_busy":
		return fmt.Errorf("%w: %s", ErrFileCopyBusy, w.Msg)
	case "not_found":
		return ErrNotFound
	case "closed":
		return ErrClosed
	case "unavailable":
		return ErrUnavailable
	case "deadline":
		return fmt.Errorf("remote: %w", context.DeadlineExceeded)
	}
	return errors.New(w.Msg)
}

func serveEnvelope(ctx context.Context, h Handler, from NodeID, method string, req []byte) []byte {
	return envelopeOf(h(ctx, from, method, req))
}

// envelopeOf is the encoded Envelope of a handler's reply.
func envelopeOf(body []byte, err error) []byte {
	env := Envelope{Err: toWire(err), Body: body}
	b, _ := env.MarshalMsg(nil)
	return b
}

func openEnvelope(b []byte, resp msgp.Unmarshaler) error {
	var env Envelope
	if err := unmarshalAliasing(b, &env); err != nil {
		return fmt.Errorf("brief: bad reply: %w", err)
	}
	if env.Err != nil {
		return env.Err.toErr()
	}
	return decode(env.Body, resp)
}

// MemNetwork connects in-process endpoints, with fault injection.
type MemNetwork struct {
	mu        sync.Mutex
	endpoints map[NodeID]*memEndpoint
	cut       map[[2]NodeID]bool
	isolated  map[NodeID]bool
	down      map[NodeID]bool
	drop      map[[2]NodeID]float64
	rng       *rand.Rand
	calls     map[string]int
	after     func(from, to NodeID, method string) bool
}

func NewMemNetwork() *MemNetwork {
	return &MemNetwork{endpoints: map[NodeID]*memEndpoint{}, cut: map[[2]NodeID]bool{},
		isolated: map[NodeID]bool{}, down: map[NodeID]bool{}, drop: map[[2]NodeID]float64{},
		rng: rand.New(rand.NewSource(1)), calls: map[string]int{}}
}

type memEndpoint struct {
	net    *MemNetwork
	id     NodeID
	mu     sync.Mutex
	h      Handler
	closed bool
}

// Endpoint creates (or replaces) the endpoint of node id.
func (n *MemNetwork) Endpoint(id NodeID) Transport {
	n.mu.Lock()
	defer n.mu.Unlock()
	e := &memEndpoint{net: n, id: id}
	n.endpoints[id] = e
	return e
}

func pair(a, b NodeID) [2]NodeID {
	if a > b {
		a, b = b, a
	}
	return [2]NodeID{a, b}
}

// Partition cuts the link between a and b (both directions).
func (n *MemNetwork) Partition(a, b NodeID) { n.mu.Lock(); n.cut[pair(a, b)] = true; n.mu.Unlock() }

// Isolate cuts every link of a.
func (n *MemNetwork) Isolate(a NodeID) { n.mu.Lock(); n.isolated[a] = true; n.mu.Unlock() }

// Heal removes all partitions, isolations and drop rates.
func (n *MemNetwork) Heal() {
	n.mu.Lock()
	n.cut, n.isolated, n.drop = map[[2]NodeID]bool{}, map[NodeID]bool{}, map[[2]NodeID]float64{}
	n.mu.Unlock()
}

// Down makes a node unreachable (as if crashed); Up undoes it.
func (n *MemNetwork) Down(a NodeID) { n.mu.Lock(); n.down[a] = true; n.mu.Unlock() }
func (n *MemNetwork) Up(a NodeID)   { n.mu.Lock(); delete(n.down, a); n.mu.Unlock() }

// SetDrop drops calls between a and b with probability p.
func (n *MemNetwork) SetDrop(a, b NodeID, p float64) {
	n.mu.Lock()
	n.drop[pair(a, b)] = p
	n.mu.Unlock()
}

// SetAfterCall has f run after a call's handler has answered and before
// the caller has the answer; if f returns true the answer is lost, and
// the caller is told the node could not be reached. What a connection
// that breaks after the request was served looks like.
func (n *MemNetwork) SetAfterCall(f func(from, to NodeID, method string) bool) {
	n.mu.Lock()
	n.after = f
	n.mu.Unlock()
}

func (n *MemNetwork) answerLost(from, to NodeID, method string) bool {
	n.mu.Lock()
	f := n.after
	n.mu.Unlock()
	return f != nil && f(from, to, method)
}

// Calls counts calls of method (delivered or not).
func (n *MemNetwork) Calls(method string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.calls[method]
}

func (n *MemNetwork) route(from, to NodeID, method string) (*memEndpoint, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.calls[method]++
	e := n.endpoints[to]
	if e == nil || n.down[to] || n.down[from] || n.isolated[to] || n.isolated[from] || n.cut[pair(from, to)] {
		return nil, false
	}
	if p := n.drop[pair(from, to)]; p > 0 && n.rng.Float64() < p {
		return nil, false
	}
	return e, true
}

func (e *memEndpoint) Serve(h Handler) { e.mu.Lock(); e.h = h; e.mu.Unlock() }

func (e *memEndpoint) Close() error { e.mu.Lock(); e.closed = true; e.mu.Unlock(); return nil }

func (e *memEndpoint) Call(ctx context.Context, to NodeInfo, method string, req msgp.Marshaler, resp msgp.Unmarshaler) error {
	e.mu.Lock()
	closed := e.closed
	e.mu.Unlock()
	if closed {
		return ErrUnreachable
	}
	dst, ok := e.net.route(e.id, to.ID, method)
	if !ok {
		return fmt.Errorf("%w: %s -> %s", ErrUnreachable, e.id, to.ID)
	}
	dst.mu.Lock()
	h, dclosed := dst.h, dst.closed
	dst.mu.Unlock()
	if h == nil || dclosed {
		return fmt.Errorf("%w: %s not serving", ErrUnreachable, to.ID)
	}
	body, err := encode(req)
	if err != nil {
		return err
	}
	type result struct{ b []byte }
	ch := make(chan result, 1)
	go func() { ch <- result{serveEnvelope(ctx, h, e.id, method, bytes.Clone(body))} }()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case r := <-ch:
		if e.net.answerLost(e.id, to.ID, method) {
			return fmt.Errorf("%w: the answer of %s from %s was lost", ErrUnreachable, method, to.ID)
		}
		return openEnvelope(r.b, resp)
	}
}
