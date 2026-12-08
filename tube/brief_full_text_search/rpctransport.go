package brief

import (
	"context"
	"encoding/binary"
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
	held     map[string]heldReply // large replies awaiting their fetch

	dials atomic.Int64 // clients dialed (tests)
}

// rpcMaxTimeouts: a cached client whose calls end on their deadline this
// many times in a row, with no reply in between, is evicted.
const rpcMaxTimeouts = 3

// NewRPCTransport serves on an existing rpc_hybrid server (for example
// the Tube node's) and dials peers with clones of cfg.
func NewRPCTransport(self NodeID, srv *rpc.Server, cfg *rpc.Config) *RPCTransport {
	return &RPCTransport{self: self, cfg: cfg, srv: srv, clients: map[string]*rpc.Client{},
		timeouts: map[*rpc.Client]int{}, held: map[string]heldReply{}}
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
		t.srv.RegisterBistreamFunc(rpcBigService, t.serveBig)
		t.srv.RegisterServerSendsDownloadFunc(rpcFetchService, t.serveFetch)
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
	if err := unmarshalAliasing(req.JobSerz, &f); err != nil {
		return fmt.Errorf("brief: bad frame: %w", err)
	}
	ctx := context.Background()
	if !req.HDR.Deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, req.HDR.Deadline)
		defer cancel()
	}
	kind, rb := serveReply(ctx, h, f.From, f.Method, f.Body)
	if len(rb) > rpcPartBytes {
		// too large for one message: hold it for the caller to fetch
		// as a download stream (serveFetch)
		if reply.HDR.Args == nil {
			reply.HDR.Args = map[string]string{}
		}
		reply.HDR.Args[rpcHeldArg] = t.hold(kind, rb)
		return nil
	}
	reply.JobSerz = rb
	return nil
}

// Replies over rpcPartBytes are streamed, and a successful one is sent
// as its body alone (replyRaw) rather than inside an Envelope, which
// would cost a copy to wrap and another to unwrap.
const (
	replyEnvelope byte = 0 // the payload is an Envelope
	replyRaw      byte = 1 // the payload is a successful reply's body
)

// serveReply runs h and returns its reply: a successful body over
// rpcPartBytes as itself (replyRaw), anything else as an Envelope.
func serveReply(ctx context.Context, h Handler, from NodeID, method string, req []byte) (byte, []byte) {
	body, err := h(ctx, from, method, req)
	if err == nil && len(body) > rpcPartBytes {
		return replyRaw, body
	}
	return replyEnvelope, envelopeOf(body, err)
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
	// We never hand rpc_hybrid a cancel channel: its cancel path copies
	// the header while the send loop may still be writing it (a data race
	// in rpc_hybrid cli.go). Without one, the call is bounded by
	// rpc_hybrid's own 20s default timeout, and we return early on ctx.
	type result struct {
		rb      []byte
		raw     bool
		jobErrs string
		err     error
	}
	ch := make(chan result, 1)
	go func() {
		rb, raw, jobErrs, err := t.exchange(dctx, c, method, body)
		ch <- result{rb, raw, jobErrs, err}
	}()
	var r result
	select {
	case <-dctx.Done():
		// a deadline, not a cancel by the caller, counts against c
		t.noteCall(to.Addr, c, errors.Is(dctx.Err(), context.DeadlineExceeded))
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return dctx.Err()
	case r = <-ch:
	}
	if err := r.err; err != nil {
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
	if r.jobErrs != "" {
		if r.jobErrs == ErrClosed.Error() {
			return fmt.Errorf("%w: %s closed", ErrUnreachable, to.ID)
		}
		return errors.New(r.jobErrs)
	}
	if r.raw {
		return decode(r.rb, resp)
	}
	return openEnvelope(r.rb, resp)
}

// rpcPartBytes is the most a single rpc_hybrid message of Brief carries:
// under rpc_hybrid's per-message payload (rpc.UserMaxPayload, about 1.2
// MB). A larger request is streamed to the server (rpcBigService); a
// larger reply is held and streamed back (rpcFetchService).
const rpcPartBytes = 1 << 20

const (
	rpcBigService   = "brief-big"   // bistream: a large request in, its reply out
	rpcFetchService = "brief-fetch" // download: a held large reply
	rpcHeldArg      = "brief-held"  // reply header naming a held reply
)

// heldReplyTTL bounds how long a large reply waits for its fetch.
const heldReplyTTL = 2 * time.Minute

type heldReply struct {
	kind byte // replyEnvelope or replyRaw
	b    []byte
	at   time.Time
}

// exchange sends method and its encoded request body to c's server and
// returns the reply payload (an Envelope, or with raw set a successful
// reply's body), or the server's job error text. A body over
// rpcPartBytes goes as a bistream, in parts (callBig); a reply over it
// comes back as a stream.
func (t *RPCTransport) exchange(ctx context.Context, c *rpc.Client, method string, body []byte) (rb []byte, raw bool, jobErrs string, err error) {
	if len(body) > rpcPartBytes {
		return t.callBig(ctx, c, method, body)
	}
	f := RPCFrame{From: t.self, Method: method, Body: body}
	fb, err := f.MarshalMsg(nil)
	if err != nil {
		return nil, false, "", err
	}
	m := rpc.NewMessage()
	m.HDR.ToServiceName = RPCServiceName
	m.HDR.FromServiceName = RPCServiceName
	m.JobSerz = fb
	if dl, ok := ctx.Deadline(); ok {
		m.HDR.Deadline = dl // the server bounds the handler by it
	}
	reply, err := c.SendAndGetReply(m, nil, 0)
	if err != nil {
		return nil, false, "", err
	}
	if reply.JobErrs != "" {
		return nil, false, reply.JobErrs, nil
	}
	if id := reply.HDR.Args[rpcHeldArg]; id != "" {
		return t.fetch(ctx, c, id)
	}
	return reply.JobSerz, false, "", nil
}

// A large request is streamed with a header at the start of its first
// part, ahead of the body: the caller's node id, the method, and the
// body's length, so the server gathers it into one buffer of the right
// size. No RPCFrame wraps it.
func appendBigHeader(b []byte, from NodeID, method string, n int) []byte {
	b = binary.AppendUvarint(b, uint64(len(from)))
	b = append(b, from...)
	b = binary.AppendUvarint(b, uint64(len(method)))
	b = append(b, method...)
	return binary.AppendUvarint(b, uint64(n))
}

func readBigHeader(b []byte) (from NodeID, method string, n int, rest []byte, err error) {
	str := func() (string, bool) {
		l, k := binary.Uvarint(b)
		if k <= 0 || uint64(len(b)-k) < l {
			return "", false
		}
		v := string(b[k : k+int(l)])
		b = b[k+int(l):]
		return v, true
	}
	f, ok1 := str()
	m, ok2 := str()
	l, k := binary.Uvarint(b)
	if !ok1 || !ok2 || k <= 0 {
		return "", "", 0, nil, errors.New("brief: bad large request header")
	}
	return NodeID(f), m, int(l), b[k:], nil
}

// callBig streams a large request body to the server in parts of
// rpcPartBytes (the first led by its header) and reads back the reply,
// which serveBig streams in parts.
func (t *RPCTransport) callBig(ctx context.Context, c *rpc.Client, method string, body []byte) (rb []byte, raw bool, jobErrs string, err error) {
	b, err := c.NewBistreamer(rpcBigService)
	if err != nil {
		return nil, false, "", err
	}
	defer c.UnregisterChannel(b.CallID(), rpc.CallIDReadMap)
	defer c.UnregisterChannel(b.CallID(), rpc.CallIDErrorMap)
	for off, part := 0, 0; off < len(body); part++ {
		end := min(off+rpcPartBytes, len(body))
		m := rpc.NewMessage()
		if dl, ok := ctx.Deadline(); ok {
			m.HDR.Deadline = dl
		}
		if part == 0 {
			m.JobSerz = append(appendBigHeader(make([]byte, 0, 64+end), t.self, method, len(body)), body[:end]...)
			err = b.Begin(ctx, m)
		} else {
			m.JobSerz = body[off:end]
			err = b.UploadMore(ctx, m, end == len(body), 0)
		}
		if err != nil {
			b.Close()
			return nil, false, "", err
		}
		off = end
	}
	return readParts(ctx, b.ReadDownloadsCh, b.ErrorCh, b.Close)
}

// fetch downloads the held reply id from c's server.
func (t *RPCTransport) fetch(ctx context.Context, c *rpc.Client, id string) (rb []byte, raw bool, jobErrs string, err error) {
	d, err := c.NewDownloader(ctx, rpcFetchService)
	if err != nil {
		return nil, false, "", err
	}
	defer c.UnregisterChannel(d.CallID(), rpc.CallIDReadMap)
	defer c.UnregisterChannel(d.CallID(), rpc.CallIDErrorMap)
	if err := d.BeginDownload(ctx, id); err != nil {
		d.Close()
		return nil, false, "", err
	}
	return readParts(ctx, d.ReadDownloadsCh, d.ErrorCh, d.Close)
}

// readParts gathers a streamed reply (sendParts) until the stream's
// final reply, which carries the server function's error, if any. The
// first part's header gives the reply's kind and length, so it is
// gathered into one buffer of the right size.
func readParts(ctx context.Context, parts, errs <-chan *rpc.Message, cancel func()) (rb []byte, raw bool, jobErrs string, err error) {
	var buf []byte
	first := true
	for {
		select {
		case <-ctx.Done():
			cancel()
			return nil, false, "", ctx.Err()
		case m := <-errs:
			if m.JobErrs != "" {
				return nil, false, m.JobErrs, nil
			}
			return nil, false, "", errors.New("brief: stream failed")
		case m := <-parts:
			switch m.HDR.Typ {
			case rpc.CallRPCReply:
				if m.JobErrs != "" {
					return nil, false, m.JobErrs, nil
				}
				if first {
					return nil, false, "", errors.New("brief: empty reply stream")
				}
				return buf, raw, "", nil
			default:
				b := m.JobSerz
				if first {
					first = false
					l, k := binary.Uvarint(b[min(1, len(b)):])
					if len(b) < 1 || k <= 0 {
						return nil, false, "", errors.New("brief: bad reply stream header")
					}
					raw = b[0] == replyRaw
					buf = make([]byte, 0, l)
					b = b[1+k:]
				}
				buf = append(buf, b...)
			}
		}
	}
}

// hold keeps a large reply for its fetch, and drops any held longer
// than heldReplyTTL (their callers gave up).
func (t *RPCTransport) hold(kind byte, rb []byte) string {
	id := rpc.NewCallID(rpcFetchService)
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	for k, h := range t.held {
		if now.Sub(h.at) > heldReplyTTL {
			delete(t.held, k)
		}
	}
	t.held[id] = heldReply{kind: kind, b: rb, at: now}
	return id
}

// sendParts streams a reply of kind to the client in parts of
// rpcPartBytes, the first led by its header (kind, length), the last
// marked so.
func sendParts(ctx context.Context, kind byte, b []byte, send func(ctx context.Context, msg *rpc.Message, last bool) error) error {
	for off := 0; ; {
		end := min(off+rpcPartBytes, len(b))
		m := rpc.NewMessage()
		if off == 0 {
			hdr := binary.AppendUvarint(append(make([]byte, 0, 16+end), kind), uint64(len(b)))
			m.JobSerz = append(hdr, b[:end]...)
		} else {
			m.JobSerz = b[off:end]
		}
		if err := send(ctx, m, end == len(b)); err != nil {
			return err
		}
		if end == len(b) {
			return nil
		}
		off = end
	}
}

// serveFetch streams a held reply to the client that fetches it.
func (t *RPCTransport) serveFetch(srv *rpc.Server, ctx context.Context, req *rpc.Message, send func(ctx context.Context, msg *rpc.Message, last bool) error, lastReply *rpc.Message) error {
	id := req.HDR.Args["downloadRequestedPath"]
	t.mu.Lock()
	h, ok := t.held[id]
	delete(t.held, id)
	t.mu.Unlock()
	if !ok {
		return fmt.Errorf("brief: held reply %s is gone", id)
	}
	return sendParts(ctx, h.kind, h.b, send)
}

// serveBig gathers a large request (callBig) into one buffer, serves it
// as serve does, and streams the reply back in parts.
func (t *RPCTransport) serveBig(srv *rpc.Server, ctx context.Context, req *rpc.Message, uploads <-chan *rpc.Message, send func(ctx context.Context, msg *rpc.Message, last bool) error, lastReply *rpc.Message) error {
	t.mu.Lock()
	h, closed := t.h, t.closed
	t.mu.Unlock()
	if closed || h == nil {
		return ErrClosed
	}
	var (
		from   NodeID
		method string
		body   []byte
	)
	next := int64(0)
	for done := false; !done; {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case m := <-uploads:
			if m.HDR.StreamPart != next {
				return fmt.Errorf("brief: request part %d arrived where %d was due", m.HDR.StreamPart, next)
			}
			b := m.JobSerz
			if next == 0 {
				var n int
				var err error
				if from, method, n, b, err = readBigHeader(b); err != nil {
					return err
				}
				body = make([]byte, 0, n)
			}
			next++
			body = append(body, b...)
			done = m.HDR.Typ == rpc.CallUploadEnd
		}
	}
	kind, rb := serveReply(ctx, h, from, method, body)
	return sendParts(ctx, kind, rb, send)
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
