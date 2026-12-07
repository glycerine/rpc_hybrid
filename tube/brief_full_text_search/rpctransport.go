package brief

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/glycerine/greenpack/msgp"
	rpc "github.com/glycerine/rpc_hybrid"
)

// RPCServiceName is the rpc_hybrid service Brief registers.
const RPCServiceName = "brief"

// RPCTransport carries Brief's data plane over rpc_hybrid (TCP/TLS/QUIC
// with the hybrid post-quantum handshake). Each request is an RPCFrame;
// each reply an Envelope, so typed errors survive the trip.
type RPCTransport struct {
	self  NodeID
	cfg   *rpc.Config
	srv   *rpc.Server
	ownSv bool

	mu       sync.Mutex
	clients  map[string]*rpc.Client
	timeouts map[*rpc.Client]int // calls in a row that ended on their deadline
	h        Handler
	closed   bool

	dials atomic.Int64 // clients dialed (tests)
}

// rpcMaxTimeouts: a cached client whose calls end on their deadline this
// many times in a row, with no reply in between, is evicted.
const rpcMaxTimeouts = 3

// NewRPCTransport serves on an existing rpc_hybrid server (for example
// the Tube node's) and dials peers with clones of cfg.
func NewRPCTransport(self NodeID, srv *rpc.Server, cfg *rpc.Config) *RPCTransport {
	return &RPCTransport{self: self, cfg: cfg, srv: srv, clients: map[string]*rpc.Client{},
		timeouts: map[*rpc.Client]int{}}
}

// ListenRPCTransport starts its own rpc_hybrid server on addr.
func ListenRPCTransport(self NodeID, addr string, cfg *rpc.Config) (*RPCTransport, net.Addr, error) {
	scfg := cfg.CloneForNewServer()
	scfg.ServerAddr = addr
	srv := rpc.NewServer("brief-"+self, scfg)
	a, err := srv.Start()
	if err != nil {
		return nil, nil, err
	}
	t := NewRPCTransport(self, srv, cfg)
	t.ownSv = true
	return t, a, nil
}

func (t *RPCTransport) Serve(h Handler) {
	t.mu.Lock()
	first := t.h == nil
	t.h = h
	t.mu.Unlock()
	if first {
		t.srv.Register2Func(RPCServiceName, t.serve)
	}
}

func (t *RPCTransport) serve(req *rpc.Message, reply *rpc.Message) error {
	t.mu.Lock()
	h, closed := t.h, t.closed
	t.mu.Unlock()
	if closed || h == nil {
		return ErrClosed
	}
	var f RPCFrame
	if err := unmarshalMsg(req.JobSerz, &f); err != nil {
		return fmt.Errorf("brief: bad frame: %w", err)
	}
	ctx := context.Background()
	if !req.HDR.Deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, req.HDR.Deadline)
		defer cancel()
	}
	reply.JobSerz = serveEnvelope(ctx, h, f.From, f.Method, f.Body)
	return nil
}

func (t *RPCTransport) client(ctx context.Context, addr string) (*rpc.Client, error) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, ErrClosed
	}
	c := t.clients[addr]
	t.mu.Unlock()
	if c != nil && !c.IsDown() {
		return c, nil
	}
	if c != nil {
		t.drop(addr, c) // down: its connection is gone, dial a new one
	}
	ccfg := t.cfg.Clone()
	ccfg.ClientDialToHostPort = addr
	t.dials.Add(1)
	c, err := rpc.NewClient("brief-"+t.self, ccfg)
	if err != nil {
		return nil, err
	}
	if err := c.StartWithCtx(ctx); err != nil {
		c.Close()
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		c.Close()
		return nil, ErrClosed
	}
	if old := t.clients[addr]; old != nil {
		c.Close()
		return old, nil
	}
	t.clients[addr] = c
	return c, nil
}

func (t *RPCTransport) drop(addr string, c *rpc.Client) {
	t.mu.Lock()
	if t.clients[addr] == c {
		delete(t.clients, addr)
	}
	delete(t.timeouts, c)
	t.mu.Unlock()
	c.Close()
}

// noteCall records how a call on c ended. A reply clears the count; a
// call that ran out its deadline adds one, and rpcMaxTimeouts in a row
// evict c. A connection can wedge without the client noticing (the
// peer's replies are never read, and its server logs "send timeout"):
// without this, every later call to that peer would time out on it.
// A healthy but slow peer that is evicted costs only a redial.
func (t *RPCTransport) noteCall(addr string, c *rpc.Client, timedOut bool) {
	t.mu.Lock()
	if t.clients[addr] != c {
		t.mu.Unlock()
		return
	}
	if !timedOut {
		delete(t.timeouts, c)
		t.mu.Unlock()
		return
	}
	t.timeouts[c]++
	evict := t.timeouts[c] >= rpcMaxTimeouts
	t.mu.Unlock()
	if evict {
		t.drop(addr, c)
	}
}

func (t *RPCTransport) Call(ctx context.Context, to NodeInfo, method string, req msgp.Marshaler, resp msgp.Unmarshaler) error {
	if to.Addr == "" {
		return fmt.Errorf("%w: no address for %s", ErrUnreachable, to.ID)
	}
	body, err := encode(req)
	if err != nil {
		return err
	}
	f := RPCFrame{From: t.self, Method: method, Body: body}
	fb, err := f.MarshalMsg(nil)
	if err != nil {
		return err
	}
	dctx := ctx
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		dctx, cancel = context.WithTimeout(ctx, time.Minute)
		defer cancel()
	}
	c, err := t.client(dctx, to.Addr)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: dial %s (%s): %v", ErrUnreachable, to.ID, to.Addr, err)
	}
	m := rpc.NewMessage()
	m.HDR.ToServiceName = RPCServiceName
	m.HDR.FromServiceName = RPCServiceName
	m.JobSerz = fb
	if dl, ok := dctx.Deadline(); ok {
		m.HDR.Deadline = dl // the server bounds the handler by it
	}
	// We never hand rpc_hybrid a cancel channel: its cancel path copies
	// the header while the send loop may still be writing it (a data race
	// in rpc_hybrid cli.go). Without one, the call is bounded by
	// rpc_hybrid's own 20s default timeout, and we return early on ctx.
	type result struct {
		reply *rpc.Message
		err   error
	}
	ch := make(chan result, 1)
	go func() {
		r, err := c.SendAndGetReply(m, nil, 0)
		ch <- result{r, err}
	}()
	var reply *rpc.Message
	select {
	case <-dctx.Done():
		// a deadline, not a cancel by the caller, counts against c
		t.noteCall(to.Addr, c, errors.Is(dctx.Err(), context.DeadlineExceeded))
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return dctx.Err()
	case r := <-ch:
		reply, err = r.reply, r.err
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(dctx.Err(), context.DeadlineExceeded) {
			t.noteCall(to.Addr, c, true)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, context.DeadlineExceeded) || dctx.Err() != nil {
			return err
		}
		t.drop(to.Addr, c)
		return fmt.Errorf("%w: %s: %v", ErrUnreachable, to.ID, err)
	}
	t.noteCall(to.Addr, c, false)
	if reply.JobErrs != "" {
		if reply.JobErrs == ErrClosed.Error() {
			return fmt.Errorf("%w: %s closed", ErrUnreachable, to.ID)
		}
		return errors.New(reply.JobErrs)
	}
	return openEnvelope(reply.JobSerz, resp)
}

func (t *RPCTransport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	cs := t.clients
	t.clients = map[string]*rpc.Client{}
	t.mu.Unlock()
	for _, c := range cs {
		c.Close()
	}
	if t.ownSv {
		return t.srv.Close()
	}
	return nil
}
