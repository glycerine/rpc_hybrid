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
	"sort"
	"sync"
	"sync/atomic"
	"time"

	index "github.com/blevesearch/bleve_index_api"
)

// The shard phase of the ES search executor (DETAILED_DESIGN §20.5): scan
// the replica's documents (or a point-in-time view of them), evaluate the
// query, return the count and the top hits by the sort.

// errPitMissing travels as text over RPC; the coordinator maps it to 404
// search_context_missing_exception.
var errPitMissing = errors.New("brief: search_context_missing: point in time is gone")

// esLocalPit is a point in time on one local replica.
type esLocalPit struct {
	key    ShardKey
	uuid   string
	seq    uint64 // the snapshot: every op <= seq, none above
	gen    uint64
	ttl    time.Duration
	expiry time.Time
	// r: the shard's bleve index pinned at seq (nil: the shard has no
	// ES definition, or it could not be pinned): searches under the PIT
	// read it (pitViewOf)
	r index.IndexReader
	// cursor: a scroll's remaining matches on this shard (es_scroll.go);
	// nil for a PIT that is not a scroll's
	cursor *esScrollCursor
}

// release lets go of the pinned snapshot.
func (p *esLocalPit) release() {
	if p.r != nil {
		p.r.Close()
		p.r = nil
	}
}

type esLocalPits struct {
	mu sync.Mutex
	m  map[string]*esLocalPit
}

// sweep drops expired PITs (and their op-log pins).
func (n *Node) sweepPits() {
	now := time.Now()
	n.pits.mu.Lock()
	var dead []*esLocalPit
	var ids []string
	for id, p := range n.pits.m {
		if now.After(p.expiry) {
			dead = append(dead, p)
			ids = append(ids, id)
			delete(n.pits.m, id)
		}
	}
	n.pits.mu.Unlock()
	for i, p := range dead {
		p.release()
		if lr := n.local(p.key); lr != nil {
			lr.sh.UnpinOps(ids[i])
		}
	}
}

func esPitShard(ctx context.Context, n *Node, lr *localReplica, q *ESPitRPC) (*ESPitResp, error) {
	n.sweepPits()
	if q.Open {
		// The PIT is the primary's LCP, not its GCP: every acknowledged
		// write is in the primary's log, but right after a failover its
		// GCP lags the last ones the old primary acked
		// (TestES_PitAfterFailoverSeesAckedWrite; BriefSnapshot
		// OpenAtGCP). Ops above the GCP survive until a resync or a full
		// copy, and either moves the shard generation, which pitDocs checks.
		// and only a primary with read authority (leases.go) opens
		// one: a deposed primary that has not heard of it lacks what
		// the new primary has acknowledged
		if _, prim := lr.rep.currentTerm(); !prim || !lr.rep.ServesReads() {
			return nil, ErrNotPrimary{}
		}
		m := lr.sh.Meta()
		id := randomHex(12)
		ttl := time.Duration(q.TTLms) * time.Millisecond
		p := &esLocalPit{key: q.Shard, uuid: lr.uuid, seq: m.LCP, gen: lr.sh.Gen(), ttl: ttl, expiry: time.Now().Add(ttl)}
		if lr.sh.esMap.Load() != nil {
			// the index pinned once it covers the LCP: the PIT is
			// what it covers then (every op up to it is committed
			// here, and it holds every write acked before the open)
			if r, seq, err := lr.sh.pinIndex(ctx, m.LCP); err == nil {
				p.r, p.seq = r, seq
			}
		}
		lr.sh.PinOps(id, m.GCP)
		n.pits.mu.Lock()
		if n.pits.m == nil {
			n.pits.m = map[string]*esLocalPit{}
		}
		n.pits.m[id] = p
		n.pits.mu.Unlock()
		return &ESPitResp{ID: id, Found: true}, nil
	}
	n.pits.mu.Lock()
	p, found := n.pits.m[q.ID]
	delete(n.pits.m, q.ID)
	n.pits.mu.Unlock()
	if found {
		p.release()
	}
	if found {
		lr.sh.UnpinOps(q.ID)
	}
	return &ESPitResp{ID: q.ID, Found: found}, nil
}

// fullScans counts the reads of every document of a replica (shardDocs).
var fullScans atomic.Int64

// shardDocs reads every document of the replica, in id order.
func shardDocs(sess *Session, sh *Shard) ([]DocRec, error) {
	fullScans.Add(1)
	var out []DocRec
	after := ""
	for {
		docs, more, err := sh.DocPage(sess, after, 4<<20)
		if err != nil {
			return nil, err
		}
		out = append(out, docs...)
		if !more || len(docs) == 0 {
			return out, nil
		}
		after = docs[len(docs)-1].ID
	}
}

// pitDocs is the replica's documents as of the PIT: the current docs with
// every op above the PIT's seq undone by the before-image of the earliest
// such op of each doc.
func pitDocs(sess *Session, n *Node, lr *localReplica, id string) ([]DocRec, error) {
	p, err := n.livePit(lr, id)
	if err != nil {
		return nil, err
	}
	return p.docs(sess, lr.sh)
}

// livePit is the live PIT id on lr, its keep-alive extended.
func (n *Node) livePit(lr *localReplica, id string) (*esLocalPit, error) {
	n.pits.mu.Lock()
	p := n.pits.m[id]
	if p != nil {
		p.expiry = time.Now().Add(p.ttl)
	}
	n.pits.mu.Unlock()
	if p == nil || p.uuid != lr.uuid || p.gen != lr.sh.Gen() {
		return nil, errPitMissing
	}
	return p, nil
}

// changedSince is the documents the ops above the PIT changed, each with
// its state at the PIT (nil: absent then).
func (p *esLocalPit) changedSince(sess *Session, sh *Shard) (map[string]*DocRec, error) {
	before := map[string]*DocRec{}
	from := p.seq + 1
	for {
		ops, err := sh.OpsFrom(sess, from, 4096, 8<<20)
		if errors.Is(err, ErrOpsTruncated) {
			if sh.Meta().LCP < from {
				break // nothing above the PIT
			}
			return nil, errPitMissing
		}
		if err != nil {
			return nil, err
		}
		if len(ops) == 0 {
			break
		}
		for i := range ops {
			op := &ops[i]
			if _, seen := before[op.DocID]; !seen {
				before[op.DocID] = op.Prev
			}
		}
		from = ops[len(ops)-1].Seq + 1
	}
	return before, nil
}

// docs is every document of the shard as of the PIT.
func (p *esLocalPit) docs(sess *Session, sh *Shard) ([]DocRec, error) {
	cur, err := shardDocs(sess, sh)
	if err != nil {
		return nil, err
	}
	before, err := p.changedSince(sess, sh)
	if err != nil {
		return nil, err
	}
	touched := before
	if len(touched) == 0 {
		return cur, nil
	}
	var out []DocRec
	for _, d := range cur {
		if _, changed := touched[d.ID]; !changed {
			out = append(out, d)
		}
	}
	for id := range touched {
		if d := before[id]; d != nil {
			out = append(out, *d)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// noMappings reports an index without ES mappings (one created through
// Brief's own API).
func noMappings(m []byte) bool {
	var mm map[string]any
	if len(m) == 0 || decodeJSONNumber(m, &mm) != nil {
		return true
	}
	props, _ := mm["properties"].(map[string]any)
	return len(props) == 0 && mm["dynamic"] == nil
}

// inferMappings is what ES dynamic mapping would have made of recs.
func inferMappings(recs []DocRec) []byte {
	m := map[string]any{}
	for i := range recs {
		var src map[string]any
		if decodeJSONNumber(recs[i].Source, &src) != nil {
			continue
		}
		if nm, _, err := applyDynamic(m, src); err == nil {
			m = nm
		}
	}
	b, _ := json.Marshal(m)
	return b
}

// esCompiled is a request compiled against one index's mapping.
type esCompiled struct {
	env   *esEnv
	query esQuery
	sort  []esSortKey
}

func compileFor(mapping []byte, query []byte, sortJSON []byte, runtime []byte, now int64) (*esCompiled, error) {
	var mappings map[string]any
	if len(mapping) > 0 {
		if err := decodeJSONNumber(mapping, &mappings); err != nil {
			return nil, err
		}
	}
	env := &esEnv{fields: esFieldTable(mappings), now: now}
	if len(runtime) > 0 {
		var rm map[string]any
		if err := decodeJSONNumber(runtime, &rm); err != nil {
			return nil, err
		}
		f, s, err := runtimeFields(rm)
		if err != nil {
			return nil, err
		}
		env.runtime, env.rt = f, s
	}
	var qv any
	if len(query) > 0 {
		if err := decodeJSONNumber(query, &qv); err != nil {
			return nil, err
		}
	}
	q, err := compileQuery(qv)
	if err != nil {
		return nil, err
	}
	var keys []esSortKey
	if len(sortJSON) > 0 {
		var sv any
		if err := decodeJSONNumber(sortJSON, &sv); err != nil {
			return nil, err
		}
		if keys, err = parseSort(sv); err != nil {
			return nil, err
		}
	}
	return &esCompiled{env: env, query: q, sort: keys}, nil
}

type scoredDoc struct {
	d     *esDoc
	score float64
	sv    []any
}

// evalDocs runs a compiled request over recs: the matches (in id order),
// with scores and sort values.
func (c *esCompiled) evalDocs(index string, recs []DocRec, shardIx int) []scoredDoc {
	docs := make([]*esDoc, 0, len(recs))
	for i := range recs {
		var src map[string]any
		if decodeJSONNumber(recs[i].Source, &src) != nil {
			src = map[string]any{}
		}
		docs = append(docs, &esDoc{index: index, rec: &recs[i], src: src, ord: i})
	}
	return c.evalOn(docs, shardIx)
}

func (c *esCompiled) evalOn(docs []*esDoc, shardIx int) []scoredDoc {
	c.env.useDocs(docs)
	return c.evalOn1(docs, shardIx)
}

// useDocs gives the statistics the shard's documents: new statistics,
// or the DFS pass's global ones, which arrive without them (k-NN and
// prefix expansion read the shard's documents).
func (e *esEnv) useDocs(docs []*esDoc) {
	if e.stats == nil {
		e.stats = newESStats(docs)
	} else if e.stats.docs == nil && e.stats.lazy == nil {
		e.stats.docs, e.stats.n = docs, len(docs)
	}
}

// useDocsLazy is useDocs for n documents that make (if needed at all)
// makes.
func (e *esEnv) useDocsLazy(n int, make func() []*esDoc) {
	if e.stats == nil {
		e.stats = newESStats(nil)
		e.stats.n, e.stats.lazy = n, make
	} else if e.stats.docs == nil && e.stats.lazy == nil {
		e.stats.n, e.stats.lazy = n, make
	}
}

func (c *esCompiled) evalOn1(docs []*esDoc, shardIx int) []scoredDoc {
	var out []scoredDoc
	for _, d := range docs {
		if ok, s := c.query.match(c.env, d); ok {
			out = append(out, scoredDoc{d: d, score: s})
		}
	}
	if len(c.sort) > 0 {
		for i := range out {
			out[i].sv = c.env.sortValues(c.sort, out[i].d, out[i].score, shardIx)
		}
	}
	return out
}

// sortScored orders hits by keys (score desc when none), ties by shard doc.
func sortScored(keys []esSortKey, hs []scoredDoc) {
	sort.SliceStable(hs, func(i, j int) bool {
		if len(keys) == 0 {
			if hs[i].score != hs[j].score {
				return hs[i].score > hs[j].score
			}
			return hs[i].d.ord < hs[j].d.ord
		}
		return lessSort(keys, hs[i].sv, hs[j].sv) < 0
	})
}

func esScanShard(sess *Session, ctx context.Context, n *Node, lr *localReplica, q *ESScanRPC) (*ESScanResp, error) {
	n.sweepPits()
	if q.Scroll && q.Next {
		return scrollNextShard(sess, n, lr, q)
	}
	if countsEverything(q) {
		// every document, and none wanted: the store's count, without
		// the corpus (a decoded copy of every source, kept)
		total, err := lr.sh.CountDocs(sess)
		if err != nil {
			return nil, err
		}
		resp := &ESScanResp{Total: total}
		if total > 0 {
			one := 1.0 // match_all's score
			resp.MaxScore = &one
		}
		return resp, nil
	}
	var recs []DocRec
	var view *esIxView
	var err error
	var release func()
	if q.PIT != "" {
		view, release, err = pitViewOf(n, lr, q.PIT)
	} else {
		view, release, err = ixViewOf(ctx, lr.sh, q.Mapping)
	}
	if err == nil {
		defer release()
	}
	if err != nil {
		return nil, err
	}
	query := q.Query
	if len(q.Restrict) > 0 {
		// document- and field-level security: evaluate over the
		// restricted sources (no postings: they index what FLS hides)
		rs, err := parseRestrict(q.Restrict)
		if err != nil {
			return nil, err
		}
		if view != nil {
			if recs, err = view.allRecs(sess); err != nil {
				return nil, err
			}
			view = nil
		}
		recs = rs.restrictRecs(recs)
		query = rs.query(query)
	}
	mapping := q.Mapping
	if noMappings(mapping) {
		if view != nil {
			if recs, err = view.allRecs(sess); err != nil {
				return nil, err
			}
			view = nil
		}
		mapping = inferMappings(recs)
	}
	c, err := compileFor(mapping, query, q.Sort, q.Runtime, q.Now)
	if err != nil {
		return nil, err
	}
	c.env.os = q.OS
	eval := func() []scoredDoc {
		if view != nil {
			return c.evalView(sess, q.Shard.Index, view, q.ShardIx)
		}
		return c.evalDocs(q.Shard.Index, recs, q.ShardIx)
	}
	if len(q.Stats) > 0 {
		var g esGlobalStats
		if json.Unmarshal(q.Stats, &g) == nil {
			c.env.stats = &esStats{ext: &g, df: map[string]int{}, avgLen: map[string]float64{}}
		}
	}
	if q.DFS {
		// the gather pass: evaluate everything, report the statistics
		// of every term and field the query consulted
		c.env.gather = true
		eval()
		st := c.env.stats
		g := esGlobalStats{DocCount: map[string]int{}, DF: map[string]int{}, AvgLen: map[string]float64{}}
		for f, fs := range st.fs {
			g.DocCount[f] = fs.docCount
			g.AvgLen[f] = fs.avg * float64(fs.docCount) // a sum here; the coordinator divides
		}
		for k, n := range st.df {
			g.DF[k] = n
		}
		b, _ := json.Marshal(g)
		return &ESScanResp{Stats: b}, nil
	}
	if resp, ok := exactScan(sess, c, q, view); ok {
		return resp, nil
	}
	hits := eval()
	if view != nil && view.err != nil {
		return nil, view.err
	}
	resp := &ESScanResp{Total: int64(len(hits))}
	for _, h := range hits {
		if resp.MaxScore == nil || h.score > *resp.MaxScore {
			s := h.score
			resp.MaxScore = &s
		}
	}
	if len(q.After) > 0 && len(c.sort) > 0 {
		var after []any
		if err := json.Unmarshal(q.After, &after); err == nil {
			after = normalizeAfter(after)
			kept := hits[:0]
			for _, h := range hits {
				if lessSort(c.sort, h.sv, after) > 0 {
					kept = append(kept, h)
				}
			}
			hits = kept
		}
	}
	if len(q.Aggs) > 0 {
		b, ok := shardAggParts(c, q, hits)
		resp.Aggs, resp.NoAggs = b, !ok
	}
	if q.Scroll && q.PIT != "" {
		sortScored(c.sort, hits)
		if hits, err = keepScrollCursor(n, lr, q, hits); err != nil {
			return nil, err
		}
	} else if q.Size >= 0 {
		sortScored(c.sort, hits)
		if len(hits) > q.Size {
			hits = hits[:q.Size]
		}
	}
	for _, h := range hits {
		eh := ESHit{Doc: *h.d.rec, Score: h.score, Matched: h.d.matched, Inner: innerHitsJSON(h.d)}
		if h.sv != nil {
			eh.Sort, _ = json.Marshal(h.sv)
		}
		resp.Hits = append(resp.Hits, eh)
	}
	return resp, nil
}

// countsEverything: q matches every document of the shard as it is (no
// query, or a bare match_all; no PIT, security restriction, runtime
// fields or search_after) and wants none of them, only their number.
func countsEverything(q *ESScanRPC) bool {
	if q.Size != 0 || q.PIT != "" || len(q.Restrict) > 0 || q.DFS || q.Scroll || len(q.Aggs) > 0 ||
		len(q.After) > 0 || len(q.Runtime) > 0 {
		return false
	}
	qs := bytes.TrimSpace(q.Query)
	if len(qs) == 0 || string(qs) == "null" {
		return true
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(qs, &m) != nil || len(m) != 1 {
		return false
	}
	ma, ok := m["match_all"]
	if !ok {
		return false
	}
	var opts map[string]json.RawMessage
	return json.Unmarshal(ma, &opts) == nil && len(opts) == 0
}
