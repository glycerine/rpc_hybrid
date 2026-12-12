package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Document APIs (OPENSEARCH_DASH_SPEC §3.7): index, create, get, delete, update,
// mget, bulk, the by-query APIs and their tasks.

// ---------------- the write block (DETAILED_DESIGN §20.6) ----------------

// SetWriteBlock sets or clears the write block on every shard of index:
// CAS each shard config (Blocked, term+1), then wait until each shard's
// primary confirms the new state: when blocking, that it admits nothing
// more and every write it admitted has committed or failed; when
// unblocking, that it admits writes again. The catalog (the coordinator
// fast path) is the caller's to update first.
func (n *Node) SetWriteBlock(ctx context.Context, index string, on bool) error {
	meta, err := n.indexMeta(ctx, index)
	if err != nil {
		return err
	}
	env := &nodeEnv{n: n}
	terms := make([]int64, meta.Shards)
	for s := 0; s < meta.Shards; s++ {
		k := ShardKey{index, s}
		for {
			nc, err := env.UpdateShardCfg(ctx, k, func(cur *ShardCfg) (*ShardCfg, error) {
				nc, changed := cur.WithBlocked(on)
				if !changed {
					return nil, ErrNoChange
				}
				return nc, nil
			})
			if errors.Is(err, ErrNoChange) {
				_, cfg := n.curView().shardCfg(k)
				if fresh, e := loadView(ctx, n.cfg.CP); e == nil {
					_, cfg = fresh.shardCfg(k)
				}
				if cfg != nil {
					terms[s] = cfg.Term
				}
				break
			}
			if errors.Is(err, ErrShardFrozen) {
				// a move is flipping this shard: its finish copies the
				// config, Blocked included; retry until it settles
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(n.cfg.Poll):
				}
				n.reload(ctx)
				continue
			}
			if err != nil {
				return err
			}
			terms[s] = nc.Term
			break
		}
	}
	// Wait for every primary to apply the new config: after a block, it
	// admits no more writes; after an unblock, it admits them again.
	var wg sync.WaitGroup
	errs := make([]error, meta.Shards)
	for s := 0; s < meta.Shards; s++ {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			k := ShardKey{index, s}
			errs[s] = n.withRetry(ctx, func(v *view) error {
				p, err := primaryOf(v, k)
				if err != nil {
					return err
				}
				var out BlockWaitResp
				err = n.call(ctx, p, "blockwait", &BlockWaitRPC{Shard: k, Term: terms[s], Unblock: !on}, &out)
				if err != nil && strings.Contains(err.Error(), errNotBlockedYet.Error()) {
					return ErrUnavailable // retryable: the primary has not seen the config yet
				}
				return err
			})
		}(s)
	}
	wg.Wait()
	return errors.Join(errs...)
}

// ---------------- sequence numbers ----------------

// ES numbers each shard's operations from 0; Brief's op log from 1. The ES
// layer translates at its boundary.
func esSeq(s uint64) int64     { return int64(s) - 1 }
func briefSeq(s uint64) uint64 { return s + 1 }

// ---------------- write items ----------------

// esWriteItem is one document write of any API (single, bulk, by-query).
type esWriteItem struct {
	op           string // index, create, update, delete
	target       string // the name in the request: index, alias or data stream
	id           string
	source       map[string]any // index/create: the doc; update: unused
	update       map[string]any // update: the request body (doc, upsert, script, ...)
	ifSeq        *uint64
	ifTerm       *int64
	extVer       *int64 // version_type=external(_gte): WriteReq.ExtVersion
	extGTE       bool
	requireAlias bool
	autoID       bool
	retries      int // update: retry_on_conflict

	// outputs
	index  string // concrete index
	res    WriteResult
	err    *esError
	getSrc []byte // update with _source: the new source
	// raw, when source is nil: index/create's doc as the client sent it,
	// one JSON object (rawJSONObject). It is stored as it is, and checked
	// by applyDynamicRaw, never decoded into a map here.
	raw []byte
	// ref: index/create of a file kept by path (_bulk?brief_files=true);
	// raw is the document read from it.
	ref *FileRef
	// serial: the item's place in its request, from 1 (set by the
	// handlers of client requests). kn, if the request carries an
	// Idempotency-Key: the names its writes go out under, of which
	// serial is this item's (idempotency.go).
	serial uint64
	kn     *keyedNames
}

// esBlockReason is ES's message for the write block.
func esBlockErr(index string) *esError {
	return esErr(403, "cluster_block_exception", "index [%s] blocked by: [FORBIDDEN/8/index write (api)];", index)
}

// resultError turns a failed WriteResult into the ES error.
func resultError(it *esWriteItem) *esError {
	r := &it.res
	switch r.Status {
	case 409:
		if r.Error == errExtVersionConflict {
			than := "higher or equal to"
			if it.extGTE {
				than = "higher than"
			}
			return esErr(409, "version_conflict_engine_exception", "[%s]: version conflict, current version [%d] is %s the one provided [%d]", it.id, r.Version, than, *it.extVer).
				with("index", it.index).with("index_uuid", "_na_").with("shard", "0")
		}
		if r.Error == "document_already_exists" {
			return esErr(409, "version_conflict_engine_exception", "[%s]: version conflict, document already exists (current version [%d])", it.id, max(r.Version, 1)).
				with("index", it.index).with("index_uuid", "_na_").with("shard", "0")
		}
		seq, term := "", ""
		if it.ifSeq != nil {
			seq = strconv.FormatInt(esSeq(*it.ifSeq), 10)
		}
		if it.ifTerm != nil {
			term = strconv.FormatInt(*it.ifTerm, 10)
		}
		current := " but no document was found"
		if r.Seq != 0 {
			current = fmt.Sprintf(" current document has seqNo [%d] and primary term [%d]", esSeq(r.Seq), r.Term)
		}
		return esErr(409, "version_conflict_engine_exception", "[%s]: version conflict, required seqNo [%s], primary term [%s].%s", it.id, seq, term, current).
			with("index", it.index).with("index_uuid", "_na_").with("shard", "0")
	case 404:
		if r.Error == "document_missing" {
			return esErr(404, "document_missing_exception", "[%s]: document missing", it.id).with("index", it.index).with("index_uuid", "_na_").with("shard", "0")
		}
		return nil
	case 403:
		return esBlockErr(it.index)
	case 410:
		return idemExpired("%s", r.Error).with("index", it.index)
	case 400:
		return esErr(400, "document_parsing_exception", "%s", r.Error).with("index", it.index)
	case 503:
		return esErr(503, "unavailable_shards_exception", "%s", r.Error).with("index", it.index)
	}
	if r.Status >= 300 {
		return esErr(r.Status, "exception", "%s", r.Error)
	}
	return nil
}

// itemBody is the ES response object for one write.
func (a *esAPI) itemBody(it *esWriteItem, shards int) map[string]any {
	if it.err != nil {
		return map[string]any{"_index": it.index, "_id": it.id, "status": it.err.Status, "error": it.err.object()}
	}
	r := &it.res
	m := map[string]any{"_index": it.index, "_id": it.id, "_version": r.Version, "result": r.Result,
		"_shards": map[string]any{"total": shards, "successful": shards, "failed": 0},
		"_seq_no": esSeq(r.Seq), "_primary_term": r.Term, "status": r.Status}
	if r.Result == ResultNoop || r.Result == ResultNotFound {
		m["_shards"] = map[string]any{"total": 0, "successful": 0, "failed": 0}
	}
	if r.Result == ResultNotFound {
		delete(m, "_seq_no")
		delete(m, "_primary_term")
		m["_version"] = 1
	}
	return m
}

// forcedRefresh marks a write made with refresh=true as ES does
// (capture): "forced_refresh": true on every write that changed a doc.
func forcedRefresh(q *esReq, it *esWriteItem, body map[string]any) {
	v, set := q.params["refresh"]
	if !set || it.err != nil || (len(v) > 0 && v[0] != "" && v[0] != "true") {
		return
	}
	switch it.res.Result {
	case ResultNoop, ResultNotFound:
		return
	}
	body["forced_refresh"] = true
}

// prepare resolves an item's concrete index (auto-creating it when
// allowed) and checks the block. It returns false with it.err set.
func (a *esAPI) prepare(ctx context.Context, st **esState, it *esWriteItem) bool {
	target, ds, err := (*st).writeTarget(it.target, it.requireAlias)
	if err != nil || target == "" {
		// *st may be the node's view (writeItems), which may not have
		// an index or alias another node has just made: resolve again
		// from the control plane before failing or auto-creating.
		if ns, ferr := a.state(ctx); ferr == nil {
			*st = ns
			target, ds, err = ns.writeTarget(it.target, it.requireAlias)
		}
	}
	if err != nil {
		it.err = toESError(err)
		return false
	}
	if target == "" {
		if it.op == OpDelete {
			it.err = indexNotFound(it.target)
			return false
		}
		if _, err := a.autoCreate(ctx, it.target); err != nil {
			it.err = toESError(err)
			return false
		}
		ns, err := a.state(ctx)
		if err != nil {
			it.err = toESError(err)
			return false
		}
		*st = ns
		if target, ds, err = ns.writeTarget(it.target, false); err != nil || target == "" {
			if err == nil {
				err = indexNotFound(it.target)
			}
			it.err = toESError(err)
			return false
		}
	}
	it.index = target
	if ds && it.op != OpCreate {
		it.err = esErr(400, "illegal_argument_exception", "only write ops with an op_type of create are allowed in data streams")
		return false
	}
	if (*st).defs[target].blocked() {
		it.err = esBlockErr(target)
		return false
	}
	if it.ifSeq != nil && it.ifTerm == nil || it.ifSeq == nil && it.ifTerm != nil {
		it.err = esErr(400, "action_request_validation_exception", "Validation Failed: 1: ifSeqNo is set, but primary term is [0];")
		if it.ifSeq == nil {
			it.err = esErr(400, "action_request_validation_exception", "Validation Failed: 1: ifSeqNo is unassigned, but primary term is [%d];", *it.ifTerm)
		}
		return false
	}
	return true
}

// mapDocs applies dynamic mapping for docs about to be written to index,
// CASing the mapping once if they add fields. errs[i] is set for a doc
// that does not fit.
func (a *esAPI) mapDocs(ctx context.Context, st *esState, index string, docs []*esWriteItem) []*esError {
	errs := make([]*esError, len(docs))
	def := st.defs[index]
	cur := def.Mappings
	changed := false
	for i, d := range docs {
		m, ch, err := d.applyDynamic(cur)
		if err != nil {
			errs[i] = toESError(err)
			errs[i].with("index", index)
			continue
		}
		if ch {
			cur, changed = m, true
		}
	}
	if !changed {
		return errs
	}
	err := a.updateIndexDef(ctx, index, func(d *esIndexDef) error {
		m := d.Mappings
		for i, doc := range docs {
			if errs[i] != nil {
				continue
			}
			nm, _, err := doc.applyDynamic(m)
			if err != nil {
				errs[i] = toESError(err)
				continue
			}
			m = nm
		}
		d.Mappings = m
		return nil
	})
	if err != nil {
		e := toESError(err)
		for i := range errs {
			if errs[i] == nil {
				errs[i] = e
			}
		}
	}
	return errs
}

// applyDynamic is applyDynamic, or applyDynamicRaw, on the item's doc.
func (it *esWriteItem) applyDynamic(mappings map[string]any) (map[string]any, bool, error) {
	if it.source == nil && it.raw != nil {
		return applyDynamicRaw(mappings, it.raw)
	}
	return applyDynamic(mappings, it.source)
}

// writeItems performs items in order. Items for the same document keep
// their order: consecutive index/create/delete items are batched per
// index; an update is a read-modify-write of its own.
func (a *esAPI) writeItems(ctx context.Context, items []*esWriteItem) error {
	// The node's view, not a read of the control plane (viewState): a
	// write to an index it does not have yet re-reads (prepare); the
	// write block is enforced by the shards' configs, not by this view;
	// and a mapping change is made from the catalog record by CAS
	// (updateIndexDef).
	st := a.viewState()
	var batch []*esWriteItem
	var bst *esState // the state batch's items were prepared with
	flush := func() {
		if len(batch) > 0 {
			a.writeBatch(ctx, bst, batch)
			batch = nil
		}
	}
	for _, it := range items {
		prev := st
		ok := a.prepare(ctx, &st, it)
		if st != prev {
			// prepare re-read the state for this item: the items
			// before it are written with the one they were prepared
			// with
			bst = prev
			flush()
		}
		if !ok {
			continue
		}
		bst = st
		if it.op == OpUpdate {
			flush()
			a.updateOne(ctx, st, it)
			continue
		}
		batch = append(batch, it)
	}
	flush()
	return nil
}

// runItems is writeItems for items that are prepared: each has its
// index, or its error.
func (a *esAPI) runItems(ctx context.Context, st *esState, items []*esWriteItem) {
	var batch []*esWriteItem
	flush := func() {
		if len(batch) > 0 {
			a.writeBatch(ctx, st, batch)
			batch = nil
		}
	}
	for _, it := range items {
		switch {
		case it.err != nil:
		case it.op == OpUpdate:
			flush()
			a.updateOne(ctx, st, it)
		default:
			batch = append(batch, it)
		}
	}
	flush()
}

func (a *esAPI) writeBatch(ctx context.Context, st *esState, batch []*esWriteItem) {
	byIndex := map[string][]*esWriteItem{}
	var order []string
	for _, it := range batch {
		if byIndex[it.index] == nil {
			order = append(order, it.index)
		}
		byIndex[it.index] = append(byIndex[it.index], it)
	}
	var wg sync.WaitGroup
	for _, index := range order {
		its := byIndex[index]
		wg.Add(1)
		go func() {
			defer wg.Done()
			var docs []*esWriteItem
			var di []int
			knn := false
			if def := st.defs[index]; def != nil {
				props, _ := def.Mappings["properties"].(map[string]any)
				knn = knnHasVectors(props)
			}
			for i, it := range its {
				if knn && it.source == nil && it.raw != nil {
					// k-NN may rewrite the doc's vectors: it needs the map,
					// and the doc is stored as rewritten, not by path
					it.ref = nil
					if err := decodeJSONNumber(it.raw, &it.source); err != nil {
						it.err = esErr(400, "document_parsing_exception", "[1:1] failed to parse: %v", err)
					}
					it.raw = nil
				}
				if it.op != OpDelete && it.err == nil {
					it.err = knnPrepareSource(st.defs[index], it.id, it.source) // os_knn.go
				}
				if it.op != OpDelete && it.err == nil {
					docs = append(docs, it)
					di = append(di, i)
				}
			}
			if st.defs[index] == nil {
				// deleted since the items were prepared
				for _, it := range its {
					if it.err == nil {
						it.err = indexNotFound(index)
					}
				}
				return
			}
			for j, e := range a.mapDocs(ctx, st, index, docs) {
				if e != nil {
					its[di[j]].err = e
				}
			}
			var reqs []WriteReq
			var live []*esWriteItem
			for _, it := range its {
				if it.err != nil {
					continue
				}
				r := WriteReq{Op: it.op, ID: it.id, IfSeq: it.ifSeq, IfTerm: it.ifTerm, ExtVersion: it.extVer, ExtGTE: it.extGTE}
				if it.kn != nil {
					r.Serial = it.serial
				}
				if it.source == nil && it.raw != nil {
					r.Source, r.Ref = it.raw, it.ref // as the client sent it, or by path
				} else if it.source != nil {
					b, err := json.Marshal(it.source)
					if err != nil {
						it.err = esErr(400, "document_parsing_exception", "%v", err)
						continue
					}
					r.Source = b
				}
				reqs = append(reqs, r)
				live = append(live, it)
			}
			if len(reqs) == 0 {
				return
			}
			// the items of a request with a key all carry its names
			res, err := a.n.bulkNamed(ctx, index, reqs, live[0].kn)
			for i, it := range live {
				if res != nil && i < len(res) && res[i].Status != 0 {
					it.res = res[i]
					it.id = res[i].ID
					it.err = resultError(it)
					continue
				}
				if err != nil {
					it.err = toESError(err)
				}
			}
		}()
	}
	wg.Wait()
}

// updateOne is _update: read the current doc on the primary, compute the
// new source (partial doc, upsert, or script), then write it with OCC on
// the read version, retrying a conflict up to retry_on_conflict times.
func (a *esAPI) updateOne(ctx context.Context, st *esState, it *esWriteItem) {
	body := it.update
	for attempt := 0; ; attempt++ {
		cur, err := a.n.Get(ctx, it.index, it.id)
		if err != nil {
			it.err = toESError(err)
			return
		}
		if it.ifSeq != nil && (cur == nil || cur.Seq != *it.ifSeq || cur.Term != *it.ifTerm) {
			if a.idemProbe(ctx, it) {
				return // an earlier arrival of the request made it so
			}
			it.res = WriteResult{ID: it.id, Status: 409, Error: "version_conflict"}
			if cur != nil {
				it.res.Seq, it.res.Term = cur.Seq, cur.Term
			}
			it.err = resultError(it)
			return
		}
		newSrc, op, noop, e := computeUpdate(cur, body, it)
		if (e != nil || noop) && a.idemProbe(ctx, it) {
			return // an earlier arrival of the request made it so
		}
		if e != nil {
			it.err = e
			return
		}
		if noop {
			it.res = WriteResult{ID: it.id, Result: ResultNoop, Status: 200, Seq: cur.Seq, Term: cur.Term, Version: cur.Version}
			it.getSrc = cur.Source
			return
		}
		if op == OpDelete {
			w := &esWriteItem{op: OpDelete, id: it.id, index: it.index, target: it.target, serial: it.serial, kn: it.kn}
			if cur != nil {
				s, t := cur.Seq, cur.Term
				w.ifSeq, w.ifTerm = &s, &t
			}
			a.writeBatch(ctx, st, []*esWriteItem{w})
			it.res, it.err = w.res, w.err
			return
		}
		w := &esWriteItem{op: OpIndex, id: it.id, index: it.index, target: it.target, source: newSrc, serial: it.serial, kn: it.kn}
		if cur == nil {
			w.op = OpCreate
		} else {
			s, t := cur.Seq, cur.Term
			w.ifSeq, w.ifTerm = &s, &t
		}
		a.writeBatch(ctx, st, []*esWriteItem{w})
		conflict := w.err != nil && w.err.Status == 409
		if conflict && attempt < it.retries {
			continue
		}
		it.res, it.err = w.res, w.err
		if conflict {
			it.err = esErr(409, "version_conflict_engine_exception", "[%s]: version conflict, document was changed concurrently", it.id).with("index", it.index)
		}
		if it.err == nil {
			it.getSrc, _ = json.Marshal(newSrc)
		}
		return
	}
}

// computeUpdate returns the new source of an update, or noop, or (for a
// script that sets ctx.op = "delete") OpDelete.
func computeUpdate(cur *DocRec, body map[string]any, it *esWriteItem) (map[string]any, string, bool, *esError) {
	doc, hasDoc := body["doc"].(map[string]any)
	upsert, hasUpsert := body["upsert"].(map[string]any)
	script, hasScript := body["script"]
	docAsUpsert := body["doc_as_upsert"] == true
	scriptedUpsert := body["scripted_upsert"] == true
	if !hasDoc && !hasScript {
		return nil, "", false, esErr(400, "action_request_validation_exception", "Validation Failed: 1: script or doc is missing;")
	}
	if cur == nil {
		switch {
		case hasScript && scriptedUpsert:
			src := map[string]any{}
			if hasUpsert {
				src = deepCopyMap(upsert)
			}
			out, op, err := runUpdateScript(script, src, nil, true)
			if err != nil {
				return nil, "", false, err
			}
			if op == "none" {
				return nil, "", false, esErr(404, "document_missing_exception", "[%s]: document missing", it.id).with("index", it.index)
			}
			return out, OpIndex, false, nil
		case hasUpsert:
			return upsert, OpIndex, false, nil
		case hasDoc && docAsUpsert:
			return doc, OpIndex, false, nil
		}
		return nil, "", false, esErr(404, "document_missing_exception", "[%s]: document missing", it.id).
			with("index", it.index).with("index_uuid", "_na_").with("shard", "0")
	}
	var src map[string]any
	if err := decodeJSONNumber(cur.Source, &src); err != nil {
		return nil, "", false, esErr(500, "exception", "stored source: %v", err)
	}
	if hasScript {
		out, op, err := runUpdateScript(script, src, cur, false)
		if err != nil {
			return nil, "", false, err
		}
		switch op {
		case "none", "noop":
			return nil, "", true, nil
		case "delete":
			return nil, OpDelete, false, nil
		}
		return out, OpIndex, false, nil
	}
	before, _ := json.Marshal(src)
	mergeMaps(src, doc)
	after, _ := json.Marshal(src)
	if bytes.Equal(before, after) && body["detect_noop"] != false {
		return nil, "", true, nil
	}
	return src, OpIndex, false, nil
}

// ---------------- single-document handlers ----------------

func seqTermParams(q *esReq) (*uint64, *int64, error) {
	var s *uint64
	var t *int64
	if v := q.param("if_seq_no"); v != "" {
		x, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return nil, nil, esErr(400, "illegal_argument_exception", "Failed to parse long parameter [if_seq_no] with value [%s]", v)
		}
		x = briefSeq(x)
		s = &x
	}
	if v := q.param("if_primary_term"); v != "" {
		x, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, nil, esErr(400, "illegal_argument_exception", "Failed to parse long parameter [if_primary_term] with value [%s]", v)
		}
		t = &x
	}
	return s, t, nil
}

// versionParams reads version and version_type (a request's parameters or
// a bulk item's metadata, through get) for op. Brief has external
// versioning; internal versioning for optimistic concurrency is refused,
// as OpenSearch refuses it, for if_seq_no and if_primary_term.
func versionParams(get func(string) string, op string) (*int64, bool, *esError) {
	v, vt := get("version"), get("version_type")
	if v == "" {
		return nil, false, nil
	}
	x, err := strconv.ParseInt(v, 10, 64)
	if err != nil || x < 0 {
		return nil, false, esErr(400, "illegal_argument_exception", "Failed to parse long parameter [version] with value [%s]", v)
	}
	gte := false
	switch vt {
	case "", "internal":
		return nil, false, esErr(400, "action_request_validation_exception",
			"Validation Failed: 1: internal versioning can not be used for optimistic concurrency control. Please use `if_seq_no` and `if_primary_term` instead;")
	case "external", "external_gt":
	case "external_gte":
		gte = true
	default:
		return nil, false, esErr(400, "illegal_argument_exception", "No version type match [%s]", vt)
	}
	switch op {
	case OpUpdate:
		return nil, false, esErr(400, "action_request_validation_exception", "Validation Failed: 1: version type [%s] is not supported by the update API;", strings.ToUpper(vt))
	case OpCreate:
		return nil, false, esErr(400, "action_request_validation_exception", "Validation Failed: 1: create operations only support internal versioning. use index instead;")
	}
	return &x, gte, nil
}

// docBody is a _doc or _create body: the document as sent (raw) when it
// is one JSON object as rawJSONObject takes it, else decoded (src).
func (q *esReq) docBody() (src map[string]any, raw []byte, err error) {
	body := bytes.TrimSpace(q.body)
	if len(body) == 0 {
		return nil, nil, esErr(400, "action_request_validation_exception", "Validation Failed: 1: source is missing;")
	}
	if rawJSONObject(body) {
		return nil, body, nil
	}
	var m map[string]any
	if err := decodeJSONNumber(q.body, &m); err != nil || m == nil {
		return nil, nil, esErr(400, "document_parsing_exception", "[1:1] failed to parse: not a JSON object")
	}
	return m, nil, nil
}

func (a *esAPI) shardsOf(index string) int {
	if m := a.n.curView().catalog[index]; m != nil && m.Replicas > 0 {
		return m.Replicas
	}
	return 1
}

func (a *esAPI) writeOneAndRespond(q *esReq, it *esWriteItem) error {
	it.serial = 1
	if err := a.writeItemsOf(q, []*esWriteItem{it}); err != nil {
		return err
	}
	if it.err != nil {
		return it.err
	}
	body := a.itemBody(it, a.shardsOf(it.index))
	forcedRefresh(q, it, body)
	status := it.res.Status
	delete(body, "status")
	if it.op == OpUpdate {
		if g := updateGet(it, updateGetFilter(q, it.update)); g != nil {
			body["get"] = g
		}
	}
	if q.r.Method == "PUT" || q.r.Method == "POST" {
		q.w.Header().Set("Location", "/"+it.index+"/_doc/"+it.id)
	}
	return q.json(status, body)
}

// updateGetFilter is the _source filter for an update's "get", from the
// body's _source or the URL's _source/_source_includes/_source_excludes.
// nil means the request asked for no get (OpenSearch and ES then send
// none).
func updateGetFilter(q *esReq, body map[string]any) *sourceFilter {
	var sf *sourceFilter
	if spec, ok := body["_source"]; ok {
		sf = sourceFilterOf(nil, spec)
	} else {
		for _, k := range []string{"_source", "_source_includes", "_source_include", "_source_excludes", "_source_exclude"} {
			if _, ok := q.params[k]; ok {
				sf = sourceFilterOf(q, nil)
				break
			}
		}
	}
	if sf == nil || sf.off {
		return nil
	}
	return sf
}

// updateGet is the "get" object of a successful update (OPENSEARCH_DASH_SPEC
// §3.5): {_seq_no, _primary_term, found, _source (filtered)}. A script
// that deleted the doc gets one without _source, as OpenSearch does.
func updateGet(it *esWriteItem, sf *sourceFilter) map[string]any {
	if sf == nil || it.err != nil || it.res.Result == ResultNotFound {
		return nil
	}
	g := map[string]any{"_seq_no": esSeq(it.res.Seq), "_primary_term": it.res.Term, "found": true}
	if it.res.Result == ResultDeleted {
		return g
	}
	if it.getSrc == nil {
		return nil
	}
	g["_source"] = sf.apply(it.getSrc)
	return g
}

// noPipelines refuses ?pipeline=: Brief stores pipelines but does not run
// them; OPENSEARCH_DASH_SPEC §7).
func noPipelines(q *esReq) error {
	if p := q.param("pipeline"); p != "" && p != "_none" {
		return esErr(400, "illegal_argument_exception", "brief: ingest pipelines are stored but not executed; cannot apply pipeline [%s]", p)
	}
	return nil
}

func (a *esAPI) indexDoc(q *esReq) error {
	if err := noPipelines(q); err != nil {
		return err
	}
	src, raw, err := q.docBody()
	if err != nil {
		return err
	}
	s, t, err := seqTermParams(q)
	if err != nil {
		return err
	}
	it := &esWriteItem{op: OpIndex, target: q.vars["index"], id: q.vars["id"], source: src, raw: raw, ifSeq: s, ifTerm: t,
		requireAlias: q.boolParam("require_alias", false)}
	switch q.param("op_type") {
	case "create":
		it.op = OpCreate
	case "", "index":
	default:
		return esErr(400, "illegal_argument_exception", "opType must be 'create' or 'index', found: [%s]", q.param("op_type"))
	}
	if v, gte, e := versionParams(q.param, it.op); e != nil {
		return e
	} else {
		it.extVer, it.extGTE = v, gte
	}
	if it.id == "" {
		it.id, it.op, it.autoID = esAutoID(), OpCreate, true
	}
	return a.writeOneAndRespond(q, it)
}

func (a *esAPI) createDoc(q *esReq) error {
	if err := noPipelines(q); err != nil {
		return err
	}
	src, raw, err := q.docBody()
	if err != nil {
		return err
	}
	it := &esWriteItem{op: OpCreate, target: q.vars["index"], id: q.vars["id"], source: src, raw: raw, requireAlias: q.boolParam("require_alias", false)}
	if _, _, e := versionParams(q.param, it.op); e != nil {
		return e
	}
	return a.writeOneAndRespond(q, it)
}

func (a *esAPI) deleteDoc(q *esReq) error {
	s, t, err := seqTermParams(q)
	if err != nil {
		return err
	}
	it := &esWriteItem{op: OpDelete, target: q.vars["index"], id: q.vars["id"], ifSeq: s, ifTerm: t}
	if v, gte, e := versionParams(q.param, it.op); e != nil {
		return e
	} else {
		it.extVer, it.extGTE = v, gte
	}
	return a.writeOneAndRespond(q, it)
}

func (a *esAPI) updateDoc(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	s, t, err := seqTermParams(q)
	if err != nil {
		return err
	}
	retries, err := q.intParam("retry_on_conflict", 0)
	if err != nil {
		return err
	}
	it := &esWriteItem{op: OpUpdate, target: q.vars["index"], id: q.vars["id"], update: body, ifSeq: s, ifTerm: t,
		retries: retries, requireAlias: q.boolParam("require_alias", false)}
	return a.writeOneAndRespond(q, it)
}

var autoIDCounter atomic.Uint64

// esAutoID makes a 20-character time-ordered id, like ES's.
func esAutoID() string {
	return fmt.Sprintf("%011x%09x", time.Now().UnixMicro(), autoIDCounter.Add(1)&0xfffffffff)
}

// ---------------- get / mget ----------------

// sourceFilter is _source filtering: off, or includes/excludes globs.
type sourceFilter struct {
	off      bool
	includes []string
	excludes []string
}

// sourceFilterOf reads _source, _source_includes and _source_excludes;
// spec (from a body) overrides the parameters. nil means "whole source".
func sourceFilterOf(q *esReq, spec any) *sourceFilter {
	sf := &sourceFilter{}
	set := false
	if q != nil {
		if v, ok := q.params["_source"]; ok {
			set = true
			switch s := strings.Join(v, ","); s {
			case "false":
				sf.off = true
			case "true", "":
			default:
				sf.includes = strings.Split(s, ",")
			}
		}
		for _, p := range []string{"_source_includes", "_source_include"} {
			if v := q.param(p); v != "" {
				set = true
				sf.includes = append(sf.includes, strings.Split(v, ",")...)
			}
		}
		for _, p := range []string{"_source_excludes", "_source_exclude"} {
			if v := q.param(p); v != "" {
				set = true
				sf.excludes = append(sf.excludes, strings.Split(v, ",")...)
			}
		}
	}
	if spec != nil {
		set = true
		*sf = sourceFilter{}
		switch x := spec.(type) {
		case bool:
			sf.off = !x
		case string:
			sf.includes = []string{x}
		case []any:
			for _, e := range x {
				sf.includes = append(sf.includes, scalarString(e))
			}
		case map[string]any:
			for _, k := range []string{"includes", "include"} {
				for _, e := range asList(x[k]) {
					if s, ok := e.(string); ok {
						sf.includes = append(sf.includes, s)
					}
				}
			}
			for _, k := range []string{"excludes", "exclude"} {
				for _, e := range asList(x[k]) {
					if s, ok := e.(string); ok {
						sf.excludes = append(sf.excludes, s)
					}
				}
			}
		}
	}
	if !set {
		return &sourceFilter{}
	}
	return sf
}

// apply returns the filtered source (nil when off).
func (sf *sourceFilter) apply(src []byte) any {
	if sf != nil && sf.off {
		return nil
	}
	if sf == nil || len(sf.includes) == 0 && len(sf.excludes) == 0 {
		// unfiltered: the stored bytes, in the client's key order (a
		// stored source is a JSON object, checked when written: not
		// scanned again here)
		if t := bytes.TrimLeft(src, " \t\r\n"); len(t) > 0 && t[0] == '{' {
			return json.RawMessage(src)
		}
	}
	var m map[string]any
	if decodeJSONNumber(src, &m) != nil {
		return json.RawMessage(src)
	}
	return filterSourceMap(m, "", sf.includes, sf.excludes)
}

// applyMap is apply, as a map when the source is an object.
func (sf *sourceFilter) applyMap(src []byte) (map[string]any, bool) {
	switch v := sf.apply(src).(type) {
	case map[string]any:
		return v, true
	case json.RawMessage:
		var m map[string]any
		if decodeJSONNumber(v, &m) == nil && m != nil {
			return m, true
		}
	}
	return nil, false
}

func filterSourceMap(m map[string]any, prefix string, inc, exc []string) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		p := k
		if prefix != "" {
			p = prefix + "." + k
		}
		if matchAny(exc, p) {
			continue
		}
		included := len(inc) == 0 || matchAny(inc, p) || matchAny(inc, p+".*") && false
		for _, i := range inc {
			if strings.HasSuffix(i, ".*") && esGlob(strings.TrimSuffix(i, ".*"), p) {
				included = true
			}
		}
		if included && !hasDeeperExclude(exc, p) {
			out[k] = v
			continue
		}
		// a deeper include (o.p) or exclude below this key
		if sub, ok := v.(map[string]any); ok && (included || prefixOfAny(inc, p)) {
			subInc := inc
			if included {
				subInc = nil
			}
			if r := filterSourceMap(sub, p, subInc, exc); len(r) > 0 || included {
				out[k] = r
			}
		} else if l, ok := v.([]any); ok && prefixOfAny(inc, p) {
			var arr []any
			for _, e := range l {
				if sm, ok := e.(map[string]any); ok {
					if r := filterSourceMap(sm, p, inc, exc); len(r) > 0 {
						arr = append(arr, r)
					}
				}
			}
			if len(arr) > 0 {
				out[k] = arr
			}
		}
	}
	return out
}

func prefixOfAny(pats []string, p string) bool {
	for _, x := range pats {
		if strings.HasPrefix(x, p+".") || strings.HasPrefix(x, "*") {
			return true
		}
	}
	return false
}

func hasDeeperExclude(exc []string, p string) bool {
	for _, x := range exc {
		if strings.HasPrefix(x, p+".") || strings.HasPrefix(x, "*") {
			return true
		}
	}
	return false
}

func docBody(index string, d *DocRec, sf *sourceFilter) map[string]any {
	b := map[string]any{"_index": index, "_id": d.ID, "_version": d.Version, "_seq_no": esSeq(d.Seq), "_primary_term": d.Term, "found": true}
	if src := sf.apply(d.Source); src != nil || sf != nil && sf.off {
		b["_source"] = src
		if sf != nil && sf.off {
			delete(b, "_source")
		}
	}
	return b
}

// readIndex resolves a single index (or alias to one index) for a read,
// with the node's view (viewState: no control-plane call), or, when the
// view does not have the name yet, from the control plane.
func (a *esAPI) readIndex(ctx context.Context, name string) (string, error) {
	index, err := readIndexIn(a.viewState(), name)
	if err == nil {
		return index, nil
	}
	st, ferr := a.state(ctx)
	if ferr != nil {
		return "", ferr
	}
	return readIndexIn(st, name)
}

func readIndexIn(st *esState, name string) (string, error) {
	names, err := st.resolve(name, resolveOpts{open: true, hidden: true})
	if err != nil {
		return "", err
	}
	if len(names) != 1 {
		if t, _, err := st.writeTarget(name, false); err == nil && t != "" {
			return t, nil
		}
		return "", esErr(400, "illegal_argument_exception", "alias [%s] has more than one index associated with it, can't execute a single index op", name)
	}
	return names[0], nil
}

func (a *esAPI) getDoc(q *esReq) error {
	index, err := a.readIndex(q.ctx, q.vars["index"])
	if err != nil {
		return err
	}
	d, err := a.n.Get(q.ctx, index, q.vars["id"])
	if err != nil {
		return err
	}
	if d, err = a.secDoc(q.ctx, index, d); err != nil {
		return err
	}
	if d == nil {
		return q.json(404, map[string]any{"_index": index, "_id": q.vars["id"], "found": false})
	}
	if err := fileReadErr(d); err != nil {
		return err
	}
	sf := sourceFilterOf(q, nil)
	b := docBody(index, d, sf)
	if sf.off {
		b["_source"] = nil
		delete(b, "_source")
	}
	return q.ok(b)
}

func (a *esAPI) getSource(q *esReq) error {
	index, err := a.readIndex(q.ctx, q.vars["index"])
	if err != nil {
		return err
	}
	d, err := a.n.Get(q.ctx, index, q.vars["id"])
	if err != nil {
		return err
	}
	if d, err = a.secDoc(q.ctx, index, d); err != nil {
		return err
	}
	if d == nil {
		return esErr(404, "resource_not_found_exception", "Document not found [%s]/[%s]", index, q.vars["id"])
	}
	if err := fileReadErr(d); err != nil {
		return err
	}
	return q.ok(sourceFilterOf(q, nil).apply(d.Source))
}

func (a *esAPI) mget(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	type want struct {
		index, id string
		sf        *sourceFilter
	}
	var ws []want
	def := q.vars["index"]
	if docs, ok := body["docs"].([]any); ok {
		for _, x := range docs {
			m, _ := x.(map[string]any)
			idx, _ := m["_index"].(string)
			if idx == "" {
				idx = def
			}
			w := want{index: idx, id: scalarString(m["_id"]), sf: sourceFilterOf(q, nil)}
			if s, ok := m["_source"]; ok {
				w.sf = sourceFilterOf(nil, s)
			}
			ws = append(ws, w)
		}
	}
	if ids, ok := body["ids"].([]any); ok {
		for _, x := range ids {
			ws = append(ws, want{index: def, id: scalarString(x), sf: sourceFilterOf(q, nil)})
		}
	}
	if len(ws) == 0 {
		return esErr(400, "action_request_validation_exception", "Validation Failed: 1: no documents to get;")
	}
	out := make([]any, len(ws))
	var wg sync.WaitGroup
	for i, w := range ws {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if w.index == "" {
				out[i] = map[string]any{"_index": nil, "_id": w.id, "error": esErr(400, "illegal_argument_exception", "index is missing").object()}
				return
			}
			if target, err := a.secItem(q, "indices:data/read/mget[shard]", w.index); err != nil {
				out[i] = map[string]any{"_index": w.index, "_id": w.id, "error": toESError(err).body()["error"]}
				return
			} else {
				w.index = target
			}
			index, err := a.readIndex(q.ctx, w.index)
			if err != nil {
				out[i] = map[string]any{"_index": w.index, "_id": w.id, "error": toESError(err).object()}
				return
			}
			d, err := a.n.Get(q.ctx, index, w.id)
			if err == nil {
				// the caller's document- and field-level security, as
				// GET _doc applies it
				d, err = a.secDoc(q.ctx, index, d)
			}
			switch {
			case err != nil:
				out[i] = map[string]any{"_index": index, "_id": w.id, "error": toESError(err).object()}
			case d == nil:
				out[i] = map[string]any{"_index": index, "_id": w.id, "found": false}
			default:
				b := docBody(index, d, w.sf)
				out[i] = b
			}
		}()
	}
	wg.Wait()
	return q.ok(map[string]any{"docs": out})
}

// ---------------- bulk ----------------

func (a *esAPI) bulk(q *esReq) error {
	if err := noPipelines(q); err != nil {
		return err
	}
	defIndex := q.vars["index"]
	requireAlias := q.boolParam("require_alias", false)
	byPath := q.boolParam("brief_files", false) // es_fileref.go
	fileBudget := a.cfg.MaxBody                 // the files one request has read, as if sent
	var items []*esWriteItem
	var ops []string
	// lines are slices of the body, not copies: a document's line is
	// stored as it is
	rest := q.body
	line := 0
	next := func() ([]byte, bool) {
		for len(rest) > 0 {
			l := rest
			if i := bytes.IndexByte(rest, '\n'); i >= 0 {
				l, rest = rest[:i], rest[i+1:]
			} else {
				rest = nil
			}
			line++
			if b := bytes.TrimSpace(l); len(b) > 0 {
				return b, true
			}
		}
		return nil, false
	}
	for {
		ab, ok := next()
		if !ok {
			break
		}
		var act map[string]map[string]any
		if err := decodeJSONNumber(ab, &act); err != nil || len(act) != 1 {
			return esErr(400, "illegal_argument_exception", "Malformed action/metadata line [%d], expected START_OBJECT or END_OBJECT but found [VALUE_STRING]", line)
		}
		var op string
		var meta map[string]any
		for k, v := range act {
			op, meta = k, v
		}
		switch op {
		case "index", "create", "update", "delete":
		default:
			return esErr(400, "illegal_argument_exception", "Malformed action/metadata line [%d], expected field [create], [delete], [index] or [update] but found [%s]", line, op)
		}
		it := &esWriteItem{op: op, target: defIndex, requireAlias: requireAlias}
		if s, ok := meta["_index"].(string); ok {
			it.target = s
		}
		if v, ok := meta["_id"]; ok {
			it.id = scalarString(v)
		}
		if v, ok := meta["require_alias"].(bool); ok {
			it.requireAlias = v
		}
		if v, ok := meta["if_seq_no"]; ok {
			x, _ := strconv.ParseUint(scalarString(v), 10, 64)
			x = briefSeq(x)
			it.ifSeq = &x
		}
		if v, ok := meta["if_primary_term"]; ok {
			x, _ := strconv.ParseInt(scalarString(v), 10, 64)
			it.ifTerm = &x
		}
		if v, gte, e := versionParams(func(k string) string {
			if v, ok := meta[k]; ok {
				return scalarString(v)
			}
			return ""
		}, op); e != nil {
			it.err = e
		} else {
			it.extVer, it.extGTE = v, gte
		}
		if v, ok := meta["retry_on_conflict"]; ok {
			it.retries, _ = strconv.Atoi(scalarString(v))
		}
		if op != "delete" {
			sb, ok := next()
			if !ok {
				return esErr(400, "illegal_argument_exception", "The bulk request must be terminated by a newline [\\n]")
			}
			if byPath {
				if op == "update" {
					it.err = esErr(400, "illegal_argument_exception", "brief_files takes index and create, not update")
				} else {
					it.raw, it.ref, it.err = readFileItem(sb, &fileBudget)
					if it.err == nil && it.id == "" {
						it.id = fileDocID(it.ref.Path)
					}
				}
			} else if op != "update" && rawJSONObject(sb) {
				it.raw = sb // checked and stored as sent (applyDynamicRaw)
			} else {
				var src map[string]any
				if err := decodeJSONNumber(sb, &src); err != nil || src == nil {
					it.err = esErr(400, "document_parsing_exception", "[1:1] failed to parse: %v", err)
				}
				if op == "update" {
					it.update = src
				} else {
					it.source = src
				}
			}
		}
		if it.target == "" {
			it.err = esErr(400, "action_request_validation_exception", "Validation Failed: 1: index is missing;")
		}
		if it.id == "" {
			switch op {
			case "index", "create":
				it.id, it.autoID = esAutoID(), true
				if op == "index" {
					it.op = OpCreate
				}
			default:
				it.err = esErr(400, "action_request_validation_exception", "Validation Failed: 1: id is missing;")
			}
		}
		items = append(items, it)
		ops = append(ops, op)
		it.serial = uint64(len(items))
	}
	if len(items) == 0 {
		return esErr(400, "action_request_validation_exception", "Validation Failed: 1: no requests added;")
	}
	a.secBulk(q, items, ops) // per-index authorization (os_security_authz.go)
	var live []*esWriteItem
	for _, it := range items {
		if it.err == nil {
			live = append(live, it)
		}
	}
	start := time.Now()
	if err := a.writeItemsOf(q, live); err != nil {
		return err
	}
	errs := false
	out := make([]any, len(items))
	for i, it := range items {
		if it.index == "" {
			it.index = it.target
		}
		b := a.itemBody(it, a.shardsOf(it.index))
		forcedRefresh(q, it, b)
		if it.err != nil {
			errs = true
		}
		if it.op == OpUpdate && it.err == nil && it.res.Result == ResultNotFound {
			errs = true
		}
		if it.op == OpUpdate {
			if g := updateGet(it, updateGetFilter(q, it.update)); g != nil {
				b["get"] = g
			}
		}
		out[i] = map[string]any{ops[i]: b}
	}
	return q.ok(map[string]any{"took": time.Since(start).Milliseconds(), "errors": errs, "items": out})
}

// ---------------- by query ----------------

// byQuery runs delete_by_query or update_by_query (no script: re-index
// in place) over the matching docs, with OCC per doc.
func (a *esAPI) byQuery(ctx context.Context, expr string, o resolveOpts, body map[string]any, del bool, conflicts string, maxDocs int) (map[string]any, error) {
	start := time.Now()
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	names, err := st.resolve(expr, o)
	if err != nil {
		return nil, err
	}
	sreq := map[string]any{"query": body["query"]}
	if sreq["query"] == nil {
		sreq["query"] = map[string]any{"match_all": map[string]any{}}
	}
	hits, err := a.scanAll(ctx, st, names, sreq)
	if err != nil {
		return nil, err
	}
	if maxDocs > 0 && len(hits) > maxDocs {
		hits = hits[:maxDocs]
	}
	script, hasScript := body["script"]
	var items []*esWriteItem
	noops := 0
	for _, h := range hits {
		s, t := h.Doc.Seq, h.Doc.Term
		it := &esWriteItem{op: OpDelete, target: h.index, id: h.Doc.ID, ifSeq: &s, ifTerm: &t}
		if !del {
			var src map[string]any
			if err := decodeJSONNumber(h.Doc.Source, &src); err != nil {
				continue
			}
			it.op = OpIndex
			if hasScript {
				out, op, e := runUpdateScript(script, src, &h.Doc, false)
				if e != nil {
					return nil, e
				}
				switch op {
				case "none", "noop":
					noops++
					continue
				case "delete":
					it.op = OpDelete
					out = nil
				}
				src = out
			}
			it.source = src
		}
		items = append(items, it)
	}
	if err := a.writeItems(ctx, items); err != nil {
		return nil, err
	}
	updated, deleted, conflictsN := 0, 0, 0
	var failures []any
	for _, it := range items {
		switch {
		case it.err == nil && it.op == OpDelete:
			deleted++
		case it.err == nil:
			updated++
		case it.err.Status == 409:
			conflictsN++
			if conflicts != "proceed" {
				failures = append(failures, map[string]any{"index": it.index, "id": it.id, "cause": it.err.object(), "status": 409})
			}
		default:
			failures = append(failures, map[string]any{"index": it.index, "id": it.id, "cause": it.err.object(), "status": it.err.Status})
		}
	}
	if failures == nil {
		failures = []any{}
	}
	res := map[string]any{"took": time.Since(start).Milliseconds(), "timed_out": false, "total": len(hits),
		"deleted": deleted, "updated": updated, "batches": 1, "version_conflicts": conflictsN, "noops": noops,
		"retries": map[string]any{"bulk": 0, "search": 0}, "throttled_millis": 0, "requests_per_second": -1.0,
		"throttled_until_millis": 0, "failures": failures}
	return res, nil
}

func (a *esAPI) byQueryHandler(q *esReq, del bool) error {
	if err := noIdemKey(q); err != nil {
		return err
	}
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	conflicts := q.param("conflicts")
	if c, ok := body["conflicts"].(string); ok {
		conflicts = c
	}
	maxDocs, err := q.intParam("max_docs", 0)
	if err != nil {
		return err
	}
	if v, ok := body["max_docs"]; ok {
		maxDocs, _ = strconv.Atoi(scalarString(v))
	}
	expr := q.vars["index"]
	o := q.resolveOpts(false, true)
	action := "indices:data/write/update/byquery"
	if del {
		action = "indices:data/write/delete/byquery"
	}
	run := func(ctx context.Context) (map[string]any, error) {
		return a.byQuery(ctx, expr, o, body, del, conflicts, maxDocs)
	}
	if !q.boolParam("wait_for_completion", true) {
		id := a.tasks.start(action, run)
		return q.ok(map[string]any{"task": id})
	}
	res, err := run(q.ctx)
	if err != nil {
		return err
	}
	return q.ok(res)
}

func (a *esAPI) updateByQuery(q *esReq) error { return a.byQueryHandler(q, false) }
func (a *esAPI) deleteByQuery(q *esReq) error { return a.byQueryHandler(q, true) }

// ---------------- tasks ----------------

type esTask struct {
	id     string
	action string
	desc   string // the task's description, as _tasks shows it
	start  time.Time
	done   chan struct{}
	res    map[string]any
	err    error
	cancel context.CancelFunc
}

type esTaskStore struct {
	n    *Node
	mu   sync.Mutex
	next int64
	m    map[string]*esTask
}

func newESTaskStore(n *Node) *esTaskStore { return &esTaskStore{n: n, m: map[string]*esTask{}} }

func (s *esTaskStore) start(action string, run func(ctx context.Context) (map[string]any, error)) string {
	return s.startDesc(action, "", run)
}

// startDesc starts a task with a description.
func (s *esTaskStore) startDesc(action, desc string, run func(ctx context.Context) (map[string]any, error)) string {
	ctx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.next++
	id := fmt.Sprintf("%s:%d", esNodeID(s.n.ID()), s.next)
	t := &esTask{id: id, action: action, desc: desc, start: time.Now(), done: make(chan struct{}), cancel: cancel}
	s.m[id] = t
	s.mu.Unlock()
	go func() {
		defer cancel()
		t.res, t.err = run(ctx)
		close(t.done)
	}()
	return id
}

func (s *esTaskStore) get(id string) *esTask {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m[id]
}

func (t *esTask) info(node string) map[string]any {
	parts := strings.SplitN(t.id, ":", 2)
	num, _ := strconv.ParseInt(parts[1], 10, 64)
	status := map[string]any{"total": 0, "updated": 0, "created": 0, "deleted": 0, "batches": 0, "version_conflicts": 0, "noops": 0}
	select {
	case <-t.done: // a finished task's status is its result's counts
		for k := range status {
			if v, ok := t.res[k]; ok {
				status[k] = v
			}
		}
	default:
	}
	m := map[string]any{"node": parts[0], "id": num, "type": "transport", "action": t.action,
		"start_time_in_millis": t.start.UnixMilli(), "running_time_in_nanos": time.Since(t.start).Nanoseconds(),
		"cancellable": true, "cancelled": false, "headers": map[string]any{}, "status": status}
	if t.desc != "" {
		m["description"] = t.desc
	}
	return m
}

func (a *esAPI) getTask(q *esReq) error {
	id := q.vars["task"]
	t := a.tasks.get(id)
	if t == nil {
		return esErr(404, "resource_not_found_exception", "task [%s] isn't running and hasn't stored its results", id)
	}
	if q.boolParam("wait_for_completion", false) {
		timeout, err := q.durParam("timeout", 30*time.Second)
		if err != nil {
			return err
		}
		select {
		case <-t.done:
		case <-time.After(timeout):
			return esErr(408, "elasticsearch_timeout_exception", "Timed out waiting for completion of task [%s]", id)
		case <-q.ctx.Done():
			return q.ctx.Err()
		}
	}
	out := map[string]any{"task": t.info(""), "completed": false}
	select {
	case <-t.done:
		out["completed"] = true
		if t.err != nil {
			out["error"] = toESError(t.err).object()
		} else {
			out["response"] = t.res
		}
	default:
	}
	return q.ok(out)
}

func (a *esAPI) listTasks(q *esReq) error {
	a.tasks.mu.Lock()
	defer a.tasks.mu.Unlock()
	tasks := map[string]any{}
	for id, t := range a.tasks.m {
		select {
		case <-t.done:
			continue
		default:
		}
		tasks[id] = t.info("")
	}
	return q.ok(map[string]any{"nodes": map[string]any{esNodeID(a.n.ID()): map[string]any{"name": a.n.ID(), "tasks": tasks}}})
}

func (a *esAPI) cancelTask(q *esReq) error {
	t := a.tasks.get(q.vars["task"])
	if t == nil {
		return esErr(404, "resource_not_found_exception", "task [%s] is not found", q.vars["task"])
	}
	t.cancel()
	return q.ok(map[string]any{"nodes": map[string]any{}})
}

// WriteDocs writes docs to index as the ES API's _bulk does: new fields
// are mapped dynamically first, then the writes are replicated (bulk).
// It is a node's one write. The index must exist. A doc whose source
// is not one JSON object fails on its own. Each doc's result is in order;
// err is for the request as a whole.
func (n *Node) WriteDocs(ctx context.Context, index string, docs []WriteReq) ([]WriteResult, error) {
	if _, err := n.indexMeta(ctx, index); err != nil {
		return nil, err // not made here: the ES API's auto-create is its own
	}
	a := &esAPI{n: n, cfg: ESConfig{MaxBody: MaxHTTPBody}}
	items := make([]*esWriteItem, len(docs))
	for i := range docs {
		d := &docs[i]
		it := &esWriteItem{op: d.Op, target: index, id: d.ID, ifSeq: d.IfSeq, ifTerm: d.IfTerm, extVer: d.ExtVersion, extGTE: d.ExtGTE, ref: d.Ref}
		switch d.Op {
		case OpIndex, OpCreate:
			if !rawJSONObject(d.Source) {
				it.err = esErr(400, "document_parsing_exception", "[1:1] the document is not one JSON object")
			}
			it.raw = d.Source
		case OpDelete:
		default:
			it.err = esErr(400, "illegal_argument_exception", "WriteDocs does not do %q", d.Op)
		}
		items[i] = it
	}
	var todo []*esWriteItem
	for _, it := range items {
		if it.err == nil {
			todo = append(todo, it)
		}
	}
	if err := a.writeItems(ctx, todo); err != nil {
		return nil, err
	}
	out := make([]WriteResult, len(items))
	for i, it := range items {
		out[i] = it.res
		if it.err != nil {
			out[i] = WriteResult{ID: it.id, Result: ResultError, Status: it.err.Status, Error: it.err.Error()}
		}
	}
	return out, nil
}
