package brief

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/glycerine/yogadb"
)

// A write that is sent again is applied once.
//
// A coordinator sends a write again when it cannot tell whether the
// primary took it: the connection broke after the request went out, the
// primary changed, the primary applied the write and could not commit
// it. Without more, the write is then applied as often as it arrives:
// a create answers 409 for the document it made, a delete 404 for the
// one it deleted, and a late second try puts its value back over a
// write that another client was told had replaced it.
//
// So a coordinator names its writes. The name is the coordinator's
// client id (WriteRPC.Client: long, random, new each time the node
// starts) and a serial number (WriteReq.Serial: counted up, never used
// twice), and every try of a write carries the same name. The primary
// puts the name in the op (OpRec.Name), and every replica
// that applies the op keeps the name with the op's answer, in the same
// store transaction. The names of the writes of one request (they are
// numbered from its first serial) that a replica applies in one
// transaction are kept in one record (q/<client>/<base>/<seq>), and
// the client's record lists the records: a request of a thousand
// writes costs a record or two more, not a thousand, and nothing is
// read or scanned to keep a name.
// A primary that finds the name of a write answers from it, once the op
// is committed in its term and it has read authority (the answer is a
// read: leases.go), and applies nothing. A replica that rolls an op
// back drops its name with it (rollbackAbove): the write was not
// acknowledged, and the next primary takes it for new.
//
// Names cannot be kept for ever, and a replica that has dropped one
// must not take the write for new. It drops them in three ways, and
// refuses in two:
//
//   - The floor. Each try carries the client's floor (WriteRPC.Floor):
//     the client is done with every serial under it that it sent to
//     this shard (it has the answer, or has given up), and will not
//     send one again. The op records the floor (in OpRec.Name); a replica
//     that applies the op drops what it kept of the client's requests
//     that begin under it, and keeps the floor (c/<client>, a
//     WriterRec). A write with no name here, of a request that begins
//     under the stored floor, is refused: only a stray copy of a try
//     can be that late.
//
//   - Forgetting a client (trimWriters). A coordinator that stopped
//     leaves its last names and its floor behind. A replica drops
//     them once the client's last op is KeepWriterOps behind its GCP,
//     and raises ShardMeta.ReqLow to the seq under which it forgot.
//
//   - A copy by pages that brings no names (FinishCopy with ReqLow 0)
//     brings documents, and the ops above the giver's GCP: the taker
//     has no name of an op below that, and sets ReqLow to the GCP + 1.
//     A giver sends its names (Names): the taker then keeps what the
//     giver keeps, its ReqLow is the giver's, and the copy forgets
//     nothing. (So does a copy by files, which brings the store.)
//
//     For those two, each write carries a token (WriteRPC.Since, with
//     the UUID of the shard incarnation it is a seq of): a seq the
//     client knew to be committed when it gave the write its serial.
//     If the write is ever applied, its op is above the token: what
//     was committed before the write existed does not hold it. So a
//     write with no name here, whose token is at or above ReqLow-1,
//     was not applied below ReqLow, where this replica has forgotten;
//     and above it this replica has every name, or a floor over it.
//     A write whose token is under ReqLow-1, or of another incarnation,
//     and that has no name here, is refused (ErrStaleRequest): the
//     replica cannot tell.
//
// A refusal applies none of the writes sent with it, and gives the
// client a fresh token. The coordinator then gives the writes new
// serials and sends them again, if no earlier try of them can have
// been applied; otherwise it answers that the outcome is unknown
// (coordinator.go writeShard).
//
// So that this is rare, a coordinator names a write with a token a
// replica gave it lately (within Timing.TokenFresh): from the answer to
// a write, or else it asks the primary for one first (freshToken). A
// primary then refuses the write for its token only if it forgot above
// it since: KeepWriterOps ops were committed on the shard in that time.
//
// A request need not be the writes of one call. A client's request that
// carries an Idempotency-Key is named once for all its arrivals at all
// nodes, and its writes go out in several calls: a call then says which
// request its writes are of (WriteRPC.Base), and their serials rise
// from no lower than that without following one another. Such a
// request's client id is its own and its floor never rises, so its
// names stay until the replicas forget the client; and it is never
// named anew (idempotency.go, coordinator.go writeShardKeyed). OpProbe
// asks whether a named write was applied, and applies nothing.
//
// What rides on a rolled-back op and is not undone: the floor it
// raised and the names that floor dropped (they are facts about the
// client, whatever becomes of the op), and WriterRec.Last (an upper
// bound, and still one). ReqLow is never lowered.
//
// tla/BriefRequestIds.tla checks the rules, and that each is needed;
// proof/Brief/Requests.lean proves that a write a primary takes for new
// has no op in its log (applied_once), that a name's op is in the log
// (answer_is_true), and that the floor refuses no write still being
// sent (floor_spares_open). DETAILED_DESIGN §7.3c.

// ErrStaleRequest: a named write has no name here and this replica
// cannot tell whether it was applied: its token is under what the
// replica has forgotten, or of another incarnation of the shard, or its
// serial is under its client's floor. None of the writes sent with it
// was applied. Point is a committed seq of the incarnation UUID: a
// token for the client's next writes.
type ErrStaleRequest struct {
	UUID  string
	Point uint64
}

func (e ErrStaleRequest) Error() string {
	return fmt.Sprintf("brief: the write is older than this replica can vouch for (shard incarnation %s, committed seq %d)", e.UUID, e.Point)
}

// newClientID is a coordinator's name for itself: 144 random bits, as
// 24 letters that are safe in a store key.
func newClientID() string {
	var b [18]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return base64.RawURLEncoding.EncodeToString(b[:])
}

// validClient: a client id goes into store keys, between slashes.
func validClient(c string) bool {
	if len(c) < 16 || len(c) > 64 {
		return false
	}
	for i := 0; i < len(c); i++ {
		b := c[i]
		if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '-' || b == '_') {
			return false
		}
	}
	return true
}

// nameKey is where a replica keeps the names of the writes of the
// request that begins at serial base which it applied in one store
// transaction, the first of them as op seq.
func nameKey(client string, base, seq uint64) string {
	return fmt.Sprintf("q/%s/%016x/%016x", client, base, seq)
}
func writerKey(client string) string { return "c/" + client }

// packName is OpRec.Name: the op applied the write serial of client,
// which came in the request that begins at serial base, with the
// client's floor.
func packName(client string, serial, base, floor uint64) []byte {
	b := make([]byte, 0, 3*binary.MaxVarintLen64+len(client))
	b = binary.AppendUvarint(b, serial)
	b = binary.AppendUvarint(b, base)
	b = binary.AppendUvarint(b, floor)
	return append(b, client...)
}

// opName is an op's name, unpacked. client points into OpRec.Name.
type opName struct {
	client              []byte
	serial, base, floor uint64
}

// name unpacks o.Name; ok is false if the op has none.
func (o *OpRec) name() (n opName, ok bool) {
	b := o.Name
	if len(b) == 0 {
		return n, false
	}
	var k int
	if n.serial, k = binary.Uvarint(b); k <= 0 {
		return n, false
	}
	b = b[k:]
	if n.base, k = binary.Uvarint(b); k <= 0 {
		return n, false
	}
	b = b[k:]
	if n.floor, k = binary.Uvarint(b); k <= 0 {
		return n, false
	}
	n.client = b[k:]
	return n, n.serial != 0 && len(n.client) > 0
}

// nameItem is what a replica keeps of a named write it applied: the
// op's answer, for a later try of the write.
type nameItem struct {
	serial, seq   uint64
	term, version int64
	kind          int
	created       bool // the op made the document
}

// appendItem adds it to the bytes of a names record: a record is its
// items one after another, packed, since it holds one for each write
// of a request.
func appendItem(b []byte, it nameItem) []byte {
	b = binary.AppendUvarint(b, it.serial)
	b = binary.AppendUvarint(b, it.seq)
	b = binary.AppendVarint(b, it.term)
	b = binary.AppendVarint(b, it.version)
	flags := byte(it.kind) << 1
	if it.created {
		flags |= 1
	}
	return append(b, flags)
}

func parseItems(b []byte) ([]nameItem, error) {
	var items []nameItem
	bad := errors.New("brief: a record of write names is damaged")
	for len(b) > 0 {
		var it nameItem
		var k int
		if it.serial, k = binary.Uvarint(b); k <= 0 {
			return nil, bad
		}
		b = b[k:]
		if it.seq, k = binary.Uvarint(b); k <= 0 {
			return nil, bad
		}
		b = b[k:]
		if it.term, k = binary.Varint(b); k <= 0 {
			return nil, bad
		}
		b = b[k:]
		if it.version, k = binary.Varint(b); k <= 0 || len(b) == k {
			return nil, bad
		}
		it.kind, it.created = int(b[k]>>1), b[k]&1 != 0
		b = b[k+1:]
		items = append(items, it)
	}
	return items, nil
}

// nameID names a request: its client, and its first serial.
type nameID struct {
	client string
	base   uint64
}

// namesBuf is the names a batch adds for one request, packed: written
// at commit as one record, whose key seq is part of. writerBuf is a
// client's record as the batch has left it, read from the store once
// and written once.
type namesBuf struct {
	seq   uint64
	items []byte
}

type writerBuf struct {
	client string
	rec    WriterRec
	dirty  bool
}

// writer is the record of client, zero if the store has none.
func (tx *storeTx) writer(client string) (*writerBuf, error) {
	if w := tx.writers[client]; w != nil {
		return w, nil
	}
	w := &writerBuf{client: client}
	b, found, _, _, err := tx.Get(writerKey(client))
	if err != nil {
		return nil, err
	}
	if found {
		if err := unmarshalMsg(b, &w.rec); err != nil {
			return nil, err
		}
	}
	if tx.writers == nil {
		tx.writers = map[string]*writerBuf{}
	}
	tx.writers[client] = w
	return w, nil
}

// chunk is the names kept at c for client: those the batch is adding,
// or a record of the store.
func (tx *storeTx) chunk(client string, c WriteNameChunk) ([]nameItem, error) {
	if n := tx.names[nameID{client, c.Base}]; n != nil && n.seq == c.Seq {
		return parseItems(n.items)
	}
	b, found, _, _, err := tx.Get(nameKey(client, c.Base, c.Seq))
	if err != nil || !found {
		return nil, err
	}
	return parseItems(b)
}

// dropChunk drops the names kept at c for client.
func (tx *storeTx) dropChunk(client string, c WriteNameChunk) error {
	id := nameID{client, c.Base}
	if n := tx.names[id]; n != nil && n.seq == c.Seq {
		delete(tx.names, id) // not yet in the store
		return nil
	}
	return tx.Delete(nameKey(client, c.Base, c.Seq))
}

// flushNames puts the names the batch added and the client records it
// changed among its writes.
func (tx *storeTx) flushNames() error {
	for id, n := range tx.names {
		if _, err := tx.Put(nameKey(id.client, id.base, n.seq), n.items, 0); err != nil {
			return err
		}
	}
	tx.names = nil
	for c, w := range tx.writers {
		if !w.dirty {
			continue
		}
		w.dirty = false
		if err := putMsg(tx, writerKey(c), &w.rec); err != nil {
			return err
		}
	}
	return nil
}

// answer is the answer the op the name was kept for gave.
func (n *nameItem) answer(id string) WriteResult {
	res := WriteResult{ID: id, Status: 200, Seq: n.seq, Term: n.term, Version: n.version, Result: ResultUpdated}
	switch {
	case n.kind == KindDelete:
		res.Result = ResultDeleted
	case n.created:
		res.Result, res.Status = ResultCreated, 201
	}
	return res
}

// keepName keeps the name of a named op with its answer, and does what
// the op's floor asks: writeOp's part in request ids. op.Prev is the
// document the op replaced, as writeOp's callers have set it.
//
// It reads nothing but the client's record, once a batch: the names a
// batch adds for a request go into a record of their own, and the
// client's record lists the records, so that a floor finds those to
// drop and a second try those to look in without a scan.
func keepName(tx *storeTx, op *OpRec) error {
	nm, ok := op.name()
	if !ok {
		return nil
	}
	w := tx.writers[string(nm.client)] // no copy of the id for the lookup
	if w == nil {
		var err error
		if w, err = tx.writer(string(nm.client)); err != nil {
			return err
		}
	}
	id := nameID{w.client, nm.base}
	n := tx.names[id]
	if n == nil {
		n = &namesBuf{seq: op.Seq}
		if tx.names == nil {
			tx.names = map[nameID]*namesBuf{}
		}
		tx.names[id] = n
		w.rec.Chunks = append(w.rec.Chunks, WriteNameChunk{Base: nm.base, Seq: op.Seq})
	}
	n.items = appendItem(n.items, nameItem{serial: nm.serial, seq: op.Seq, term: op.Term,
		version: op.Version, kind: op.Kind, created: op.Kind == KindIndex && op.Prev == nil})
	if nm.floor > w.rec.Floor {
		// every request under the floor, whatever floor is stored: a
		// backup takes the op of a stray try its primary let through,
		// of a request under the floor this backup has stored
		keep := w.rec.Chunks[:0]
		for _, c := range w.rec.Chunks {
			if c.Base >= nm.floor {
				keep = append(keep, c)
			} else if err := tx.dropChunk(w.client, c); err != nil {
				return err
			}
		}
		w.rec.Chunks, w.rec.Floor = keep, nm.floor
	}
	w.rec.Last, w.dirty = op.Seq, true
	return nil
}

// dropNamesAbove drops the names of the ops of op's request that are
// rolled back: those above lcp, op among them.
func dropNamesAbove(tx *storeTx, op *OpRec, lcp uint64) error {
	nm, ok := op.name()
	if !ok {
		return nil
	}
	w, err := tx.writer(string(nm.client))
	if err != nil {
		return err
	}
	id := nameID{w.client, nm.base}
	if _, done := tx.rolled[id]; done {
		return nil
	}
	if tx.rolled == nil {
		tx.rolled = map[nameID]struct{}{}
	}
	tx.rolled[id] = struct{}{}
	keep := w.rec.Chunks[:0]
	for _, c := range w.rec.Chunks {
		switch {
		case c.Base != nm.base:
		case c.Seq > lcp: // all of it: seq is its first
			if err := tx.dropChunk(w.client, c); err != nil {
				return err
			}
			w.dirty = true
			continue
		default:
			items, err := tx.chunk(w.client, c)
			if err != nil {
				return err
			}
			var left []byte
			kept := 0
			for _, it := range items {
				if it.seq <= lcp {
					left = appendItem(left, it)
					kept++
				}
			}
			if kept == len(items) {
				break
			}
			if n := tx.names[id]; n != nil && n.seq == c.Seq {
				n.items = left
			} else if _, err := tx.Put(nameKey(w.client, c.Base, c.Seq), left, 0); err != nil {
				return err
			}
		}
		keep = append(keep, c)
	}
	w.rec.Chunks = keep
	return nil
}

// Names is what this replica keeps of the names of writes: its clients'
// records and the records of their requests (c/ and q/), packed, as of
// the LCP returned with them, and its ReqLow (at least 1). A copy by
// pages ends with them (FinishCopy): pages bring documents, and a taker
// without the names of the writes that made them could not answer for
// one, and would refuse a second try of a write it holds.
//
// They are read in one step with the LCP: a name is kept in the commit
// that applies its op, so these are the names of the ops through that
// LCP, no more and no fewer than the giver itself would look in.
func (s *Shard) Names(sess *Session) (lcp, reqLow uint64, packed []byte, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.rlockDB() {
		return 0, 0, nil, ErrClosed
	}
	verr := sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
		add := func(k string, v []byte, _ uint64, _ yogadb.HLC) bool {
			packed = binary.AppendUvarint(packed, uint64(len(k)))
			packed = append(packed, k...)
			packed = binary.AppendUvarint(packed, uint64(len(v)))
			packed = append(packed, v...)
			return true
		}
		tx.AscendRange("c/", "c0", add)
		tx.AscendRange("q/", "q0", add)
		return nil
	})
	s.dbmu.RUnlock()
	if err == nil {
		err = verr // a View that failed (an I/O error) read only part
	}
	if err != nil {
		return 0, 0, nil, err
	}
	return s.meta.LCP, max(s.meta.ReqLow, 1), packed, nil
}

// installNames puts the records of a giver's Names into this store,
// which holds none (ResetForCopy).
func installNames(tx *storeTx, packed []byte) error {
	bad := errors.New("brief: the names a copy ends with are damaged")
	part := func() ([]byte, bool) {
		n, k := binary.Uvarint(packed)
		if k <= 0 || uint64(len(packed)-k) < n {
			return nil, false
		}
		b := packed[k : k+int(n)]
		packed = packed[k+int(n):]
		return b, true
	}
	for len(packed) > 0 {
		k, ok := part()
		if !ok || len(k) < 3 || (k[0] != 'c' && k[0] != 'q') || k[1] != '/' {
			return bad
		}
		v, ok := part()
		if !ok {
			return bad
		}
		if _, err := tx.Put(string(k), bytes.Clone(v), 0); err != nil {
			return err
		}
	}
	return nil
}

// writeBatch is the writes of one request to a primary, and what became
// of them.
type writeBatch struct {
	// client names the writes with their serials, if not "": see WriteRPC
	client       string
	floor, since uint64
	uuid         string
	// first: WriteRPC.Base
	first uint64
	reqs  []WriteReq
	// named: base(), once ApplyBatches has found the request well named
	named uint64

	res []WriteResult
	// stale: refused, and none of reqs applied (ErrStaleRequest)
	stale bool
}

// base is the first serial of the request b's writes are of, and so the
// name of the request; 0 if they are not numbered as a coordinator
// numbers them: one by one from the first's serial, or, with a base
// given (first), rising from no lower than it.
func (b *writeBatch) base() uint64 {
	if len(b.reqs) == 0 || b.reqs[0].Serial == 0 {
		return 0
	}
	if b.first != 0 {
		prev := b.first - 1
		for i := range b.reqs {
			if b.reqs[i].Serial <= prev {
				return 0
			}
			prev = b.reqs[i].Serial
		}
		return b.first
	}
	base := b.reqs[0].Serial
	for i := range b.reqs {
		if b.reqs[i].Serial != base+uint64(i) {
			return 0
		}
	}
	return base
}

// at is the place among b's writes of the one named serial.
func (b *writeBatch) at(serial uint64) (int, bool) {
	if b.first == 0 {
		i := serial - b.reqs[0].Serial
		return int(i), serial >= b.reqs[0].Serial && i < uint64(len(b.reqs))
	}
	i := sort.Search(len(b.reqs), func(i int) bool { return b.reqs[i].Serial >= serial })
	return i, i < len(b.reqs) && b.reqs[i].Serial == serial
}

// plan looks up the names of b's writes. have[i] is the name kept for
// reqs[i], if it was applied before (its Seq is then not 0). If a write
// has none and this replica cannot tell whether it was applied, b is
// stale.
func (s *Shard) plan(tx *storeTx, b *writeBatch, base uint64) (have []nameItem, err error) {
	w, err := tx.writer(b.client)
	if err != nil {
		return nil, err
	}
	missing := len(b.reqs)
	for _, c := range w.rec.Chunks {
		if c.Base != base {
			continue
		}
		items, err := tx.chunk(b.client, c)
		if err != nil {
			return nil, err
		}
		for _, it := range items {
			if i, ok := b.at(it.serial); ok {
				if have == nil {
					have = make([]nameItem, len(b.reqs))
				}
				if have[i].seq == 0 {
					missing--
				}
				have[i] = it
			}
		}
	}
	if missing == 0 {
		return have, nil
	}
	fresh := b.uuid == s.meta.UUID && b.since+1 >= s.meta.ReqLow
	if !fresh || base < w.rec.Floor {
		b.stale = true
		return nil, nil
	}
	return have, nil
}

// ApplyBatches is ApplyPrimary for writes that may be named: a write
// whose name this replica has kept is not applied, and its answer is
// the kept one; a batch with a write this replica cannot vouch for is
// refused whole (stale). Each batch's res is filled, in request order,
// unless it is stale.
func (s *Shard) ApplyBatches(sess *Session, term int64, bs []*writeBatch) ([]OpRec, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if term < s.meta.KnownTerm {
		return nil, ErrStaleTerm{Known: s.meta.KnownTerm}
	}
	var ops []OpRec
	nm := s.meta
	err := s.commitMeta(sess, &nm, func(tx *storeTx) error {
		seq := s.meta.LCP
		ops = ops[:0]
		for _, b := range bs {
			b.stale, b.res = false, make([]WriteResult, len(b.reqs))
			var have []nameItem
			named := b.client != "" && len(b.reqs) > 0
			if named {
				why := ""
				switch {
				case !validClient(b.client):
					why = "client id must be 16..64 letters, digits, - or _"
				case b.base() == 0:
					why = "the writes of a named request must be numbered from its first serial, one by one, or rise from its base"
				}
				if why != "" {
					for i := range b.reqs {
						b.res[i] = badReq(b.reqs[i].ID, why)
					}
					continue
				}
				var err error
				b.named = b.base()
				if have, err = s.plan(tx, b, b.named); err != nil {
					return err
				}
				if b.stale {
					b.res = nil
					continue
				}
			}
			for i, r := range b.reqs {
				if have != nil && have[i].seq != 0 {
					b.res[i] = have[i].answer(r.ID)
					continue
				}
				if r.Op == OpProbe {
					b.res[i] = WriteResult{ID: r.ID, Result: ResultNoop, Status: 200}
					continue
				}
				var name *writeBatch
				if named {
					name = b
				}
				res, op, err := s.applyOne(tx, term, seq+1, r, name)
				if err != nil {
					return err
				}
				b.res[i] = res
				if op != nil {
					seq++
					ops = append(ops, *op)
				}
			}
		}
		nm.LCP = seq
		if term > nm.KnownTerm {
			nm.KnownTerm = term
		}
		nm.SyncedTerm = term
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.kick()
	return ops, nil
}

// defaultKeepWriterOps: a client is forgotten once its last op is this
// far behind the GCP. A client's entry is small, and the names it left
// are those of its last request; what the number has to cover is a
// coordinator that is still sending a write again, which it does for
// at most Timing.WriteWait.
const defaultKeepWriterOps = 1 << 24

// trimWriters forgets the clients whose last op is KeepWriterOps
// behind the GCP: their names and floors go, and ReqLow rises to the
// seq they were all under. Called with s.mu held.
func (s *Shard) trimWriters(sess *Session) error {
	keep := uint64(s.cfg.KeepWriterOps)
	if s.meta.GCP <= keep {
		return nil
	}
	h := s.meta.GCP - keep
	if h < s.meta.ReqLow+keep/8+1 {
		return nil // not yet worth a scan
	}
	var gone []string
	var err error
	if !s.rlockDB() {
		return ErrClosed
	}
	verr := sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
		tx.AscendRange("c/", "c0", func(k string, v []byte, _ uint64, _ yogadb.HLC) bool {
			var w WriterRec
			if err = unmarshalMsg(v, &w); err != nil {
				return false
			}
			if w.Last < h {
				gone = append(gone, k[len("c/"):])
			}
			return true
		})
		return nil
	})
	s.dbmu.RUnlock()
	if err == nil {
		err = verr // a View that failed (an I/O error) read only part
	}
	if err != nil {
		return err
	}
	nm := s.meta
	nm.ReqLow = h
	return s.commitMeta(sess, &nm, func(tx *storeTx) error {
		for _, c := range gone {
			if err := tx.Delete(writerKey(c)); err != nil {
				return err
			}
			if _, _, err := tx.DeleteRange(true, "q/"+c+"/", "q/"+c+"0", true, false); err != nil { // its names
				return err
			}
		}
		return nil
	})
}

// writeNames is a coordinator's side: its client id, its serials, and
// for each shard it writes to, the token for its next writes and the
// requests it is still sending.
type writeNames struct {
	id string

	mu sync.Mutex
	// serial: the last serial given out. A request gets its serials and
	// is noted as being sent in one step, under mu: a floor computed in
	// between would pass it.
	serial uint64
	shards map[ShardKey]*writeShard
}

type writeShard struct {
	// uuid, since: the token, a committed seq of the incarnation uuid
	uuid  string
	since uint64
	// learned: when a replica last gave the token (zero: none has; the
	// token is then seq 0, which a shard that has forgotten refuses)
	learned time.Time
	// placed: the incarnation the placement last named
	placed string
	// open: the first serial of each request being sent to the shard
	open map[uint64]struct{}
}

func newWriteNames() *writeNames {
	return &writeNames{id: newClientID(), shards: map[ShardKey]*writeShard{}}
}

func (w *writeNames) shard(k ShardKey) *writeShard {
	sh := w.shards[k]
	if sh == nil {
		sh = &writeShard{open: map[uint64]struct{}{}}
		w.shards[k] = sh
	}
	return sh
}

// place notes the incarnation the placement names for the shard. When
// it names a new one, a token of the old one is of no use, and the
// token is seq 0 of the new one, which is committed in any log. While
// it names the same one, a token a replica gave stands, also of another
// incarnation: this node's placement may be behind.
func (sh *writeShard) place(placed string) {
	if placed == "" || sh.placed == placed {
		return
	}
	sh.placed = placed
	if sh.uuid != placed {
		sh.uuid, sh.since, sh.learned = placed, 0, time.Time{}
	}
}

// begin gives n writes to shard k their serials, first and the n-1
// after it, and their token. placed is the incarnation the placement
// names (place).
func (w *writeNames) begin(k ShardKey, placed string, n int) (first uint64, tokenUUID string, since uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	first = w.serial + 1
	w.serial += uint64(n)
	sh := w.shard(k)
	sh.place(placed)
	sh.open[first] = struct{}{}
	return first, sh.uuid, sh.since
}

// token is this client's token for shard k as it is now.
func (w *writeNames) token(k ShardKey, placed string) (uuid string, since uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	sh := w.shard(k)
	sh.place(placed)
	return sh.uuid, sh.since
}

// old reports whether this client's token for shard k is one no replica
// gave within fresh: the coordinator then asks for one before it names
// a write (Node.freshToken). A token is never wrong for being old. But
// a primary that has forgotten above it refuses the write, and if a try
// before that failed in a way that may hide that it was applied, nobody
// can tell the client what became of its write.
func (w *writeNames) old(k ShardKey, placed string, fresh time.Duration) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	sh := w.shard(k)
	sh.place(placed)
	return sh.learned.IsZero() || time.Since(sh.learned) > fresh
}

// floor: this client is done with every serial under it that it sent
// to shard k.
func (w *writeNames) floor(k ShardKey) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	f := w.serial + 1
	for first := range w.shard(k).open {
		f = min(f, first)
	}
	return f
}

// end: the request that began at first is done with; none of its
// serials is sent again.
func (w *writeNames) end(k ShardKey, first uint64) {
	w.mu.Lock()
	delete(w.shard(k).open, first)
	w.mu.Unlock()
}

// learn takes a committed seq of shard k's incarnation uuid, from a
// primary's answer, as the token for the writes to come.
func (w *writeNames) learn(k ShardKey, uuid string, point uint64) {
	if uuid == "" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	sh := w.shard(k)
	if sh.uuid != uuid {
		sh.uuid, sh.since = uuid, point
	} else if point > sh.since {
		sh.since = point
	}
	sh.learned = time.Now()
}
