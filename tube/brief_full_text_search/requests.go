package brief

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"sync"
	"sync/atomic"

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
// puts the name in the op (OpRec.Client, Serial), and every replica
// that applies the op keeps the name with the op's answer
// (q/<client>/<serial>, a WriteNameRec), in the same store transaction.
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
//     send one again. The op records the floor (OpRec.Floor); a replica
//     that applies the op drops the client's names under it and keeps
//     the floor (c/<client>, a WriterRec). A write with no name here
//     and a serial under the stored floor is refused: only a stray
//     copy of a try can be that late.
//
//   - Forgetting a client (trimWriters). A coordinator that stopped
//     leaves its last names and its floor behind. A replica drops
//     them once the client's last op is KeepWriterOps behind its GCP,
//     and raises ShardMeta.ReqLow to the seq under which it forgot.
//
//   - A copy by pages (FinishCopy) brings documents, and the ops above
//     the giver's GCP: the taker has no name of an op below that, and
//     sets ReqLow to the GCP + 1. (A copy by files brings the names
//     with the store.)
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
// (coordinator.go bulk).
//
// What rides on a rolled-back op and is not undone: the floor it
// raised and the names that floor dropped (they are facts about the
// client, whatever becomes of the op), and WriterRec.Last and High
// (bounds, still bounds). ReqLow is never lowered.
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

func nameKey(client string, serial uint64) string {
	return fmt.Sprintf("q/%s/%016x", client, serial)
}
func writerKey(client string) string { return "c/" + client }

func getName(g getter, client string, serial uint64) (*WriteNameRec, error) {
	b, found, _, _, err := g.Get(nameKey(client, serial))
	if err != nil || !found {
		return nil, err
	}
	n := &WriteNameRec{}
	if err := unmarshalMsg(b, n); err != nil {
		return nil, err
	}
	return n, nil
}

func getWriter(g getter, client string) (*WriterRec, error) {
	b, found, _, _, err := g.Get(writerKey(client))
	if err != nil || !found {
		return nil, err
	}
	w := &WriterRec{}
	if err := unmarshalMsg(b, w); err != nil {
		return nil, err
	}
	return w, nil
}

// answer is the answer the op the name was kept for gave.
func (n *WriteNameRec) answer(id string) WriteResult {
	res := WriteResult{ID: id, Status: 200, Seq: n.Seq, Term: n.Term, Version: n.Version, Result: ResultUpdated}
	switch {
	case n.Kind == KindDelete:
		res.Result = ResultDeleted
	case n.Created:
		res.Result, res.Status = ResultCreated, 201
	}
	return res
}

// keepName keeps the name of a named op with its answer, and does what
// the op's floor asks: writeOp's part in request ids. op.Prev is the
// document the op replaced, as writeOp's callers have set it.
func keepName(tx *storeTx, op *OpRec) error {
	if op.Serial == 0 || op.Client == "" {
		return nil
	}
	n := WriteNameRec{Seq: op.Seq, Term: op.Term, Version: op.Version, Kind: op.Kind, Created: op.Kind == KindIndex && op.Prev == nil}
	if err := putMsg(tx, nameKey(op.Client, op.Serial), &n); err != nil {
		return err
	}
	w, err := getWriter(tx, op.Client)
	if err != nil {
		return err
	}
	if w == nil {
		w = &WriterRec{}
	}
	if op.Floor > w.Floor {
		// all of them, not only those from the stored floor up: a backup
		// takes the op of a stray try its primary let through, whose
		// serial is under the floor this backup has stored
		if _, _, err := tx.DeleteRange(true, "q/"+op.Client+"/", nameKey(op.Client, op.Floor), true, false); err != nil {
			return err
		}
		w.Floor = op.Floor
	}
	w.Last, w.High = op.Seq, max(w.High, op.Serial)
	return putMsg(tx, writerKey(op.Client), w)
}

// dropName drops the name of an op that is rolled back.
func dropName(tx *storeTx, op *OpRec) error {
	if op.Serial == 0 || op.Client == "" {
		return nil
	}
	n, err := getName(tx, op.Client, op.Serial)
	if err != nil || n == nil || n.Seq != op.Seq {
		return err
	}
	return tx.Delete(nameKey(op.Client, op.Serial))
}

// writeBatch is the writes of one request to a primary, and what became
// of them.
type writeBatch struct {
	// client names the writes with their serials, if not "": see WriteRPC
	client       string
	floor, since uint64
	uuid         string
	reqs         []WriteReq

	res []WriteResult
	// stale: refused, and none of reqs applied (ErrStaleRequest)
	stale bool
}

// plan looks up the names of b's writes. have[i] is the name kept for
// reqs[i], if it was applied before. If a write has none and this
// replica cannot tell whether it was applied, b is stale.
func (s *Shard) plan(tx *storeTx, b *writeBatch) (have []*WriteNameRec, err error) {
	if b.client == "" {
		return nil, nil
	}
	w, err := getWriter(tx, b.client)
	if err != nil {
		return nil, err
	}
	fresh := b.uuid == s.meta.UUID && b.since+1 >= s.meta.ReqLow
	var floor, high uint64
	if w != nil {
		floor, high = w.Floor, w.High
	}
	for i := range b.reqs {
		serial := b.reqs[i].Serial
		if serial == 0 {
			continue
		}
		var n *WriteNameRec
		if serial <= high { // names are of serials up to High
			if n, err = getName(tx, b.client, serial); err != nil {
				return nil, err
			}
		}
		if n != nil {
			if have == nil {
				have = make([]*WriteNameRec, len(b.reqs))
			}
			have[i] = n
			continue
		}
		if !fresh || serial < floor {
			b.stale = true
			return nil, nil
		}
	}
	return have, nil
}

// ApplyBatches is ApplyPrimary for writes that may be named: a write
// whose name this replica has kept is not applied, and its answer is
// the kept one; a batch with a write this replica cannot vouch for is
// refused whole (stale). Each batch's res is filled, in request order,
// unless it is stale.
func (s *Shard) ApplyBatches(term int64, bs []*writeBatch) ([]OpRec, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if term < s.meta.KnownTerm {
		return nil, ErrStaleTerm{Known: s.meta.KnownTerm}
	}
	var ops []OpRec
	nm := s.meta
	err := s.commitMeta(&nm, func(tx *storeTx) error {
		seq := s.meta.LCP
		ops = ops[:0]
		for _, b := range bs {
			b.stale, b.res = false, make([]WriteResult, len(b.reqs))
			named := b.client != ""
			if named && !validClient(b.client) {
				for i := range b.reqs {
					b.res[i] = badReq(b.reqs[i].ID, "client id must be 16..64 letters, digits, - or _")
				}
				continue
			}
			have, err := s.plan(tx, b)
			if err != nil {
				return err
			}
			if b.stale {
				b.res = nil
				continue
			}
			for i, r := range b.reqs {
				if have != nil && have[i] != nil {
					b.res[i] = have[i].answer(r.ID)
					continue
				}
				var name *writeBatch
				if named && r.Serial != 0 {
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
func (s *Shard) trimWriters() error {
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
	s.db.View(func(tx *yogadb.ReadOnlyTx) error {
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
	if err != nil {
		return err
	}
	nm := s.meta
	nm.ReqLow = h
	return s.commitMeta(&nm, func(tx *storeTx) error {
		for _, c := range gone {
			if err := tx.Delete(writerKey(c)); err != nil {
				return err
			}
			if _, _, err := tx.DeleteRange(true, "q/"+c+"/", "q/"+c+"0", true, false); err != nil {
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
	id     string
	serial atomic.Uint64

	mu     sync.Mutex
	shards map[ShardKey]*writeShard
}

type writeShard struct {
	// uuid, since: the token, a committed seq of the incarnation uuid
	uuid  string
	since uint64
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

// begin gives n writes to shard k their serials, first and the n-1
// after it, and their token. placed is the incarnation the placement
// names. When it names a new one, a token of the old one is of no use,
// and the token is seq 0 of the new one, which is committed in any
// log. While it names the same one, a token a primary gave stands,
// also of another incarnation: this node's placement may be behind.
func (w *writeNames) begin(k ShardKey, placed string, n int) (first uint64, tokenUUID string, since uint64) {
	first = w.serial.Add(uint64(n)) - uint64(n) + 1
	w.mu.Lock()
	defer w.mu.Unlock()
	sh := w.shard(k)
	if placed != "" && sh.placed != placed {
		sh.placed = placed
		if sh.uuid != placed {
			sh.uuid, sh.since = placed, 0
		}
	}
	sh.open[first] = struct{}{}
	return first, sh.uuid, sh.since
}

// floor: this client is done with every serial under it that it sent
// to shard k.
func (w *writeNames) floor(k ShardKey) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	f := w.serial.Load() + 1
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
}
