package brief

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/glycerine/blake3"
)

// A client's request that is sent again is applied once.
//
// An HTTP client sends its request again when no answer came: the
// connection broke, it timed out, the node it spoke to died. Each
// arrival is a new request to Brief, and so a document sent with no id
// is indexed twice, a create answers 409 for the document it made, an
// update by script counts twice, and a late arrival puts its value back
// over a write that another client was told had replaced it.
// op_type=create and if_seq_no protect a client that chooses its ids
// and reads before it writes; nothing protects the others.
//
// A client that sends an Idempotency-Key header with a document write
// (_doc, _create, _update, _bulk, a delete) says that every arrival
// with that key is one request. Its writes are then applied once,
// whichever node each arrival reaches and whatever became of the nodes
// before, and each arrival is answered for that one application.
//
// The writes of such a request are named as a coordinator names its
// own (requests.go), so that a shard's primary applies each once. But
// the names must be the same at every arrival, on every node, and a
// coordinator's names are its own. So the request gets:
//
//   - A record (idemRec), a document of a hidden index, whose id is the
//     key's hash. The first arrival makes it with op_type=create, so
//     one arrival makes it and the others read it. It holds the
//     request's fingerprint (the key with another request is refused,
//     422), a client id that is the request's alone, the index each
//     target name of the request was first resolved to (an alias or a
//     data stream may point elsewhere when the request arrives again),
//     and the request's token for each shard it writes to.
//
//   - Names from the record: the record's client id, and for each write
//     its place in the request as its serial (keyedBase, WriteRPC.Base).
//     A document with no id gets one from the key and its place.
//
//   - The token. A token is a seq of a shard that was committed before
//     any write of the request was sent there; a primary that has
//     forgotten above it refuses the write rather than apply it twice
//     (requests.go). A later arrival does not know when the first sent
//     its writes, so the token is in the record, and no write of the
//     request goes to a shard before the record holds a token for it.
//     An arrival that needs a shard or a target the record lacks adds
//     it with a write conditional on the record's seq (if_seq_no): the
//     token it adds is of before that write, and no arrival sent the
//     shard anything before it.
//
// What an arrival is answered: a write whose name the primary keeps
// gets the answer of its one application. A write that produced no op
// before (a create of a document that was there, a delete of one that
// was not) has no name and is evaluated again, so at most one arrival
// applies it. An update that this arrival finds needless, or in
// conflict, asks first whether an earlier arrival applied it (OpProbe).
//
// How long: an arrival more than ESConfig.IdempotencyKeep after the
// record was made is refused (410), and the record is deleted after
// twice that. A shard forgets the request's names once KeepWriterOps
// ops were committed after its writes; an arrival after that is refused
// too (ErrKeyExpired, 410). So an arrival is applied once or refused,
// until the record is deleted: after that the key is new.
//
// Requests by query (_update_by_query, _delete_by_query, _reindex) are
// refused with a key: their writes are what a search finds at each
// arrival, not what the request says.
//
// DETAILED_DESIGN §7.3d. Checked: tla/BriefRequestIds.tla has the record
// and the arrivals, with a switch for each rule above;
// proof/Brief/Keyed.lean proves that a keyed request's steps are steps
// of the request id model, and that its writes are applied once.

const (
	// idemHeader is the request header (draft-ietf-httpapi-idempotency-
	// key-header).
	idemHeader = "Idempotency-Key"
	// idemIndex is the hidden index of the requests' records.
	idemIndex = ".brief-idempotency"
	// defaultIdemKeep is ESConfig.IdempotencyKeep's default.
	defaultIdemKeep = time.Hour
	// idemMaxKey: a key's longest length, in bytes.
	idemMaxKey = 255
)

var idemIdx = &plgIndex{
	name:     idemIndex,
	settings: map[string]string{"index.number_of_shards": "4"},
	// the record is read by id only; created is what the sweep finds it by
	mappings: mustJSONMap(`{"dynamic":"false","properties":{"created":{"type":"long"}}}`),
}

// idemRec is the record of a request that carries a key.
type idemRec struct {
	// FP is the request's fingerprint: what was sent, but for the key.
	FP string `json:"fp"`
	// Client names the request's writes, at every arrival.
	Client string `json:"client"`
	// Created: when the record was made, in ms.
	Created int64 `json:"created"`
	// Targets: the index each target name of the request's items was
	// first resolved to.
	Targets map[string]idemTarget `json:"targets,omitempty"`
	// Tokens: the request's token for each shard it writes to
	// ("<index>/<shard>").
	Tokens map[string]keyedToken `json:"tokens,omitempty"`
}

// idemTarget is an index a request writes to: its name, the incarnation
// that had the name, and its number of shards (a write's shard is of
// its id and that number).
type idemTarget struct {
	Index  string `json:"index"`
	UUID   string `json:"uuid"`
	Shards int    `json:"shards"`
}

func idemExpired(format string, args ...any) *esError {
	return esErr(410, "idempotency_key_expired_exception", format, args...)
}

// idemKey is the request's key, "" if it has none.
func idemKey(q *esReq) (string, error) {
	vs := q.r.Header.Values(idemHeader)
	if len(vs) == 0 {
		return "", nil
	}
	key := strings.TrimSpace(vs[0])
	if len(vs) > 1 {
		return "", esErr(400, "illegal_argument_exception", "more than one %s header", idemHeader)
	}
	// the draft's value is a quoted string; a bare one is taken too
	if len(key) >= 2 && key[0] == '"' && key[len(key)-1] == '"' {
		key = key[1 : len(key)-1]
	}
	if key == "" || len(key) > idemMaxKey {
		return "", esErr(400, "illegal_argument_exception", "%s must be 1 to %d bytes", idemHeader, idemMaxKey)
	}
	for i := 0; i < len(key); i++ {
		if key[i] < 0x20 || key[i] > 0x7e {
			return "", esErr(400, "illegal_argument_exception", "%s must be printable ASCII", idemHeader)
		}
	}
	return key, nil
}

// noIdemKey refuses a key on a request whose writes its body does not
// determine.
func noIdemKey(q *esReq) error {
	if len(q.r.Header.Values(idemHeader)) == 0 {
		return nil
	}
	return esErr(400, "illegal_argument_exception",
		"%s is not supported on this request: its writes are those its query finds at each arrival, so two arrivals are not one request. It is supported on _doc, _create, _update, _bulk and a document's delete", idemHeader)
}

// idemRecID is the id of a key's record. Keys are a user's own: two
// users with one key have two requests.
func idemRecID(q *esReq, key string) string {
	h := blake3.New(32, nil)
	if u := osSecUserOf(q.ctx); u != nil {
		h.Write([]byte(u.name))
	}
	h.Write([]byte{0})
	h.Write([]byte(key))
	return hex.EncodeToString(h.Sum(nil)[:20])
}

// idemFingerprint is what a request is, but for its key: two arrivals
// with one key and other fingerprints are two requests, and a mistake.
func idemFingerprint(q *esReq) string {
	h := blake3.New(32, nil)
	for _, part := range []string{q.r.Method, q.r.URL.EscapedPath(), q.r.URL.Query().Encode()} {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	h.Write(q.body)
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// idemAutoID is the id of a document sent with none, in a request that
// carries a key: the same at every arrival.
func idemAutoID(recID string, serial uint64) string {
	sum := blake3.Sum256([]byte(fmt.Sprintf("%s/%d", recID, serial)))
	return base64.RawURLEncoding.EncodeToString(sum[:15])
}

// idemNow is the time by which keys age.
func (a *esAPI) idemNow() time.Time {
	if a.cfg.idemNow != nil {
		return a.cfg.idemNow()
	}
	return time.Now()
}

func (a *esAPI) idemKeep() time.Duration {
	if a.cfg.IdempotencyKeep > 0 {
		return a.cfg.IdempotencyKeep
	}
	return defaultIdemKeep
}

// writeItemsOf performs the write items of request q: as one request
// with every other arrival that carries its key, if it carries one.
// Each item's serial is its place in the request, from 1.
func (a *esAPI) writeItemsOf(q *esReq, items []*esWriteItem) error {
	key, err := idemKey(q)
	if err != nil {
		return err
	}
	if key == "" {
		return a.writeItems(q.ctx, items)
	}
	ctx := q.ctx
	recID, fp := idemRecID(q, key), idemFingerprint(q)
	st, err := a.state(ctx)
	if err != nil {
		return err
	}
	// each item's index as this arrival sees it (made, if it is to be)
	for _, it := range items {
		if it.serial == 0 {
			return fmt.Errorf("brief: an item of a request with a key has no place in it")
		}
		if it.autoID {
			it.id = idemAutoID(recID, it.serial)
		}
		a.prepare(ctx, &st, it)
	}
	rec, err := a.idemRecord(ctx, recID, fp, st, items)
	if err != nil {
		return err
	}
	// each item's index as the request's first arrivals saw it, and the
	// names every arrival sends
	kn := &keyedNames{client: rec.Client, tokens: map[ShardKey]keyedToken{}}
	for _, it := range items {
		if it.err != nil {
			continue
		}
		tg := rec.Targets[it.target]
		if it.err = idemTargetIs(st, it.target, tg); it.err != nil {
			continue
		}
		it.index, it.kn = tg.Index, kn
		k := ShardKey{tg.Index, ShardOf(it.id, tg.Shards)}
		kn.tokens[k] = rec.Tokens[k.String()]
	}
	a.runItems(ctx, st, items)
	return nil
}

// idemTargetIs: the index tg, which the request's target name was first
// resolved to, is still that index. If it was deleted, or deleted and
// made again, or split, the request's writes have nowhere to go: under
// the same names they must go to the same shards.
func idemTargetIs(st *esState, target string, tg idemTarget) *esError {
	if m := st.indices[tg.Index]; m == nil || st.defs[tg.Index] == nil || m.UUID != tg.UUID || m.Shards != tg.Shards {
		return idemExpired("[%s] was index [%s] when this request first arrived, and that index is gone or was replaced since", target, tg.Index)
	}
	return nil
}

// idemRecord is the record of the request this arrival is of, with a
// target for each of its items' target names and a token for each of
// their shards: made by this arrival, or by an earlier one and, if this
// arrival needs what it lacks, added to.
func (a *esAPI) idemRecord(ctx context.Context, recID, fp string, st *esState, items []*esWriteItem) (*idemRec, error) {
	if err := a.plgEnsure(ctx, idemIdx); err != nil {
		return nil, err
	}
	var rec *idemRec // the record as read, nil before it was
	var doc *DocRec
	for try := 0; try < 20; try++ {
		next := &idemRec{FP: fp, Client: newClientID(), Created: a.idemNow().UnixMilli()}
		if rec != nil {
			next = rec.clone()
		}
		added, err := a.idemAdd(ctx, next, st, items)
		if err != nil {
			return nil, err
		}
		if rec != nil && !added {
			return rec, nil
		}
		src, err := json.Marshal(map[string]any{"created": next.Created, "plan": next})
		if err != nil {
			return nil, err
		}
		w := WriteReq{Op: OpCreate, ID: recID, Source: src}
		if rec != nil {
			seq, term := doc.Seq, doc.Term
			w.Op, w.IfSeq, w.IfTerm = OpIndex, &seq, &term
		}
		res, err := a.n.bulk(ctx, idemIndex, []WriteReq{w})
		if err != nil {
			return nil, err
		}
		switch {
		case res[0].Status == 200 || res[0].Status == 201:
			return next, nil
		case res[0].Status != 409:
			return nil, fmt.Errorf("brief: the request's record: %d %s", res[0].Status, res[0].Error)
		}
		// another arrival made it, or added to it: read it and see
		if doc, err = a.n.Get(ctx, idemIndex, recID); err != nil {
			return nil, err
		}
		if rec = nil; doc == nil {
			continue // and it is gone again (deleted as too old): make it
		}
		var stored struct {
			Plan *idemRec `json:"plan"`
		}
		if err := json.Unmarshal(doc.Source, &stored); err != nil || stored.Plan == nil {
			return nil, fmt.Errorf("brief: the record of the request's key is damaged: %v", err)
		}
		rec = stored.Plan
		if rec.FP != fp {
			return nil, esErr(422, "idempotency_key_reused_exception",
				"this %s was sent before with another request (another method, path, parameters or body)", idemHeader)
		}
		if age := a.idemNow().Sub(time.UnixMilli(rec.Created)); age > a.idemKeep() {
			return nil, idemExpired("this %s was first sent %v ago; a request is kept as one for %v", idemHeader, age.Round(time.Second), a.idemKeep())
		}
	}
	return nil, fmt.Errorf("%w: the record of the request's key changed under every try to read it", ErrUnavailable)
}

func (r *idemRec) clone() *idemRec {
	c := *r
	c.Targets, c.Tokens = make(map[string]idemTarget, len(r.Targets)), make(map[string]keyedToken, len(r.Tokens))
	for k, v := range r.Targets {
		c.Targets[k] = v
	}
	for k, v := range r.Tokens {
		c.Tokens[k] = v
	}
	return &c
}

// idemAdd adds to rec what items need and it lacks: the index of a
// target name (as this arrival resolved it), and a token of now for a
// shard. A token is asked for before the record that holds it is
// written, and nothing is sent to its shard before that.
func (a *esAPI) idemAdd(ctx context.Context, rec *idemRec, st *esState, items []*esWriteItem) (added bool, err error) {
	if rec.Targets == nil {
		rec.Targets, rec.Tokens = map[string]idemTarget{}, map[string]keyedToken{}
	}
	for _, it := range items {
		if it.err != nil {
			continue
		}
		tg, ok := rec.Targets[it.target]
		if !ok {
			m := st.indices[it.index]
			if m == nil {
				it.err = indexNotFound(it.index)
				continue
			}
			tg = idemTarget{Index: it.index, UUID: m.UUID, Shards: m.Shards}
			rec.Targets[it.target], added = tg, true
		}
		k := ShardKey{tg.Index, ShardOf(it.id, tg.Shards)}
		if _, ok := rec.Tokens[k.String()]; ok {
			continue
		}
		if e := idemTargetIs(st, it.target, tg); e != nil {
			continue // the item is refused for it when the record is agreed
		}
		tok, err := a.n.keyToken(ctx, k)
		if err != nil {
			return false, err
		}
		rec.Tokens[k.String()], added = tok, true
	}
	return added, nil
}

// idemProbe asks, for an update item of a request with a key that this
// arrival is about to answer without a write (it changes nothing, its
// document is missing, its condition fails), whether an earlier arrival
// applied the item's write: then that is why, and the answer is that
// write's. It reports whether it answered the item.
func (a *esAPI) idemProbe(ctx context.Context, it *esWriteItem) bool {
	if it.kn == nil {
		return false
	}
	w := WriteReq{Op: OpProbe, ID: it.id, Serial: it.serial}
	res, err := a.n.bulkNamed(ctx, it.index, []WriteReq{w}, it.kn)
	if len(res) == 1 && res[0].Seq != 0 && res[0].Status < 300 {
		it.res, it.err = res[0], nil
		return true
	}
	if len(res) == 1 && res[0].Status >= 300 {
		it.res = res[0]
		it.err = resultError(it)
		return true
	}
	if err != nil {
		it.err = toESError(err)
		return true
	}
	return false
}

// idemSweep deletes the records made more than twice IdempotencyKeep
// ago: an arrival with such a key was refused for half that time.
func (a *esAPI) idemSweep(ctx context.Context) error {
	if a.n.curView().catalog[idemIndex] == nil {
		return nil
	}
	cutoff := a.idemNow().Add(-2 * a.idemKeep()).UnixMilli()
	body := map[string]any{"query": map[string]any{"range": map[string]any{"created": map[string]any{"lt": cutoff}}}}
	_, err := a.byQuery(ctx, idemIndex, resolveOpts{ignoreUnavailable: true, allowNoIndices: true, open: true, hidden: true}, body, true, "proceed", 0)
	return err
}

// idemStartSweeper runs idemSweep now and then, until the node stops.
func idemStartSweeper(a *esAPI) {
	every := min(max(a.idemKeep()/2, time.Second), 10*time.Minute)
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-a.n.done:
				return
			case <-t.C:
			}
			ctx, cancel := a.n.lifeCtx(every)
			if err := a.idemSweep(ctx); err != nil && !errors.Is(err, context.Canceled) && ctx.Err() == nil {
				logWarnf("brief %s: deleting old idempotency records: %v", a.n.ID(), err)
			}
			cancel()
		}
	}()
}
