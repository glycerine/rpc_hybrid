package brief

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"
)

// Paged scrolls (shard side). A scroll's first scan, under the scroll's
// own PIT, evaluates the query once, sorts every match, answers the
// first page and keeps the rest as light references (id, score, sort
// values: no source) in the PIT: the scroll cursor. Each later page
// (ESScanRPC Next) takes the cursor's next references and loads just
// those documents as of the PIT. A scroll thus costs one evaluation,
// and holds no source beyond the page being answered; the PIT keeps
// the documents as they were when the scroll began, as OpenSearch's
// scroll context does.

// esScrollCursor is a scroll's remaining matches on one shard, in the
// search's order.
type esScrollCursor struct {
	mu   sync.Mutex
	refs []ESHit // Doc holds only the ID
	pos  int
	// before: the PIT's changed documents (esIxView.before), read once
	before map[string]*DocRec
}

// keepScrollCursor stores, in the scan's PIT, the matches after the
// first page (hits sorted), and returns that page.
func keepScrollCursor(n *Node, lr *localReplica, q *ESScanRPC, hits []scoredDoc) ([]scoredDoc, error) {
	p, err := n.livePit(lr, q.PIT)
	if err != nil {
		return nil, err
	}
	first := min(max(q.Size, 0), len(hits))
	cur := &esScrollCursor{refs: make([]ESHit, 0, len(hits)-first)}
	for _, h := range hits[first:] {
		eh := ESHit{Doc: DocRec{ID: h.d.rec.ID}, Score: h.score, Matched: h.d.matched, Inner: innerHitsJSON(h.d)}
		if h.sv != nil {
			eh.Sort, _ = json.Marshal(h.sv)
		}
		cur.refs = append(cur.refs, eh)
	}
	n.pits.mu.Lock()
	p.cursor = cur
	n.pits.mu.Unlock()
	return hits[:first], nil
}

// scrollNextShard answers a scroll's next page on this shard: the
// cursor's next q.Size matches, read as of the PIT. Fewer than asked:
// the shard has no more.
func scrollNextShard(sess *Session, n *Node, lr *localReplica, q *ESScanRPC) (*ESScanResp, error) {
	p, err := n.livePit(lr, q.PIT)
	if err != nil {
		return nil, err
	}
	n.pits.mu.Lock()
	if q.KeepMs > 0 {
		p.ttl = time.Duration(q.KeepMs) * time.Millisecond
		p.expiry = time.Now().Add(p.ttl)
	}
	cur := p.cursor
	n.pits.mu.Unlock()
	if cur == nil {
		return nil, errPitMissing
	}
	var rs *osSecRestrict
	if len(q.Restrict) > 0 {
		if rs, err = parseRestrict(q.Restrict); err != nil {
			return nil, err
		}
	}
	cur.mu.Lock()
	defer cur.mu.Unlock()
	view, release, err := pitViewOf(n, lr, q.PIT)
	if err != nil {
		return nil, err
	}
	defer release()
	view.before = cur.before
	resp := &ESScanResp{}
	end := min(cur.pos+max(q.Size, 0), len(cur.refs))
	for _, ref := range cur.refs[cur.pos:end] {
		rec, err := view.recAsOfPit(sess, ref.Doc.ID)
		if err != nil {
			return nil, err
		}
		if rec == nil {
			continue // not in the PIT: cannot happen, it matched there
		}
		d := *rec
		if rs != nil {
			rr := rs.restrictRecs([]DocRec{d})
			if len(rr) == 0 {
				continue
			}
			d = rr[0]
		}
		ref.Doc = d
		resp.Hits = append(resp.Hits, ref)
	}
	cur.before = view.before
	// the references handed out are not needed again
	for i := cur.pos; i < end; i++ {
		cur.refs[i] = ESHit{}
	}
	cur.pos = end
	return resp, nil
}

// recAsOfPit is the document id as of the view's PIT, its source read
// but not decoded (a page sends the stored bytes; decoding, and keeping
// in the source cache, would only cost); nil if it was absent then.
func (v *esIxView) recAsOfPit(sess *Session, id string) (*DocRec, error) {
	if v.before == nil && v.err == nil {
		v.before, v.err = v.pit.changedSince(sess, v.sh)
	}
	if v.err != nil {
		return nil, v.err
	}
	if d, changed := v.before[id]; changed {
		return d, nil
	}
	head, err := v.sh.docHead(sess, id)
	if err != nil || head == nil {
		return nil, err
	}
	if head.Source == nil {
		if !v.sh.rlockDB() {
			return nil, ErrClosed
		}
		err := loadSource(sess.on(v.sh.db), head)
		v.sh.dbmu.RUnlock()
		if err != nil {
			return nil, err
		}
	}
	return head, nil
}

// ---------------- coordinator ----------------

// esScroll is a live scroll. A paged one reads each page from the
// shards' cursors; otherwise (a search whose coordinator must see every
// hit: aggregations it computes, post_filter, collapse, min_score,
// terminate_after) hits holds the first search's hits, as a snapshot.
type esScroll struct {
	paged  *esScrollPaged
	hits   []any
	pos    int
	size   int
	ttl    time.Duration
	expiry time.Time
	total  int64 // every page carries the first search's total and max_score
	max    any
}

// esScrollPaged is a paged scroll's state on its coordinator: its PIT,
// and for each shard the hits it has sent but no page has taken yet (at
// most a page each), in the shard's order.
type esScrollPaged struct {
	mu      sync.Mutex
	expr    string
	opts    resolveOpts
	req     esSearchReq // the request, for later pages
	tok     *pitToken
	targets []shardTarget
	bufs    [][]ESHit
	done    []bool // the shard's cursor is spent
	size    int
	keep    time.Duration
}

type esScrollTable struct {
	mu sync.Mutex
	m  map[string]*esScroll
}

func newESScrollTable() *esScrollTable { return &esScrollTable{m: map[string]*esScroll{}} }

func (a *esAPI) startScroll(q *esReq, r *esSearchReq, keep string) error {
	ttl, err := parseESDuration(keep)
	if err != nil {
		return esErr(400, "illegal_argument_exception", "failed to parse [scroll] with value [%s]", keep)
	}
	if r.windowErr != nil {
		return r.windowErr
	}
	expr, opts := q.vars["index"], q.resolveOpts(false, true)
	tok, err := a.openPitShards(q.ctx, expr, opts, ttl)
	if err != nil {
		return err
	}
	size := r.size
	r.from = 0
	if r.trackTotal != false {
		r.trackTotal = true
	}
	p := &esScrollPaged{expr: expr, opts: opts, tok: tok, size: size, keep: ttl,
		bufs: make([][]ESHit, len(tok.Shards)), done: make([]bool, len(tok.Shards))}
	for _, s := range tok.Shards {
		p.targets = append(p.targets, shardTarget{index: s.Index, shard: s.Shard, node: s.Node, pit: s.ID})
	}
	r.scroll, r.scrollFirst = p, true
	res, err := a.runSearch(q.ctx, expr, opts, r)
	if err != nil {
		a.closePitToken(q.ctx, tok)
		return err
	}
	hobj := res["hits"].(map[string]any)
	s := &esScroll{size: size, ttl: ttl, expiry: time.Now().Add(ttl), max: hobj["max_score"], total: totalOf(hobj["total"])}
	if r.scroll == nil {
		// a snapshot: every hit came back; the PIT is no longer needed
		a.closePitToken(q.ctx, tok)
		all, _ := hobj["hits"].([]any)
		s.hits = all
		page := all[:min(size, len(all))]
		s.pos = len(page)
		hobj["hits"] = page
	} else {
		p.req = *r
		p.req.scrollFirst = false
		// later pages: hits only
		p.req.aggs, p.req.sp, p.req.searchType, p.req.dfsStats = nil, nil, "", nil
		p.req.phaseTook = false
		s.paged = p
	}
	id := base64.RawURLEncoding.EncodeToString([]byte("brief-scroll:" + randomHex(12)))
	a.scroll.mu.Lock()
	dead := a.sweepScrollsLocked(time.Now())
	a.scroll.m[id] = s
	a.scroll.mu.Unlock()
	a.closeScrolls(dead)
	res["_scroll_id"] = id
	return q.ok(osSearchOut(q, res))
}

// totalOf is a rendered hits.total's value.
func totalOf(v any) int64 {
	switch t := v.(type) {
	case map[string]any:
		return totalOf(t["value"])
	case int64:
		return t
	case int:
		return int64(t)
	case float64:
		return int64(t)
	}
	return 0
}

func (a *esAPI) scrollNext(q *esReq) error {
	body, _ := q.bodyMap()
	id := q.vars["id"]
	if s, ok := body["scroll_id"].(string); ok {
		id = s
	}
	if id == "" {
		id = q.param("scroll_id")
	}
	a.scroll.mu.Lock()
	s := a.scroll.m[id]
	now := time.Now()
	dead := a.sweepScrollsLocked(now)
	if s != nil && now.After(s.expiry) {
		s = nil
	}
	var ttl time.Duration
	if s != nil {
		if ka, ok := body["scroll"].(string); ok {
			if d, err := parseESDuration(ka); err == nil {
				s.ttl = d
			}
		} else if ka := q.param("scroll"); ka != "" {
			if d, err := parseESDuration(ka); err == nil {
				s.ttl = d
			}
		}
		s.expiry = now.Add(s.ttl)
		ttl = s.ttl
	}
	a.scroll.mu.Unlock()
	a.closeScrolls(dead)
	if s == nil {
		return esErr(404, "search_context_missing_exception", "No search context found for id [%s]", id)
	}
	var total any = map[string]any{"value": s.total, "relation": "eq"}
	if q.boolParam("rest_total_hits_as_int", false) {
		total = s.total
	}
	if s.paged == nil {
		a.scroll.mu.Lock()
		end := min(s.pos+s.size, len(s.hits))
		page := s.hits[s.pos:end]
		s.pos = end
		a.scroll.mu.Unlock()
		return q.ok(osSearchOut(q, map[string]any{"_scroll_id": id, "took": 0, "timed_out": false,
			"_shards": map[string]any{"total": 1, "successful": 1, "skipped": 0, "failed": 0},
			"hits":    map[string]any{"total": total, "max_score": s.max, "hits": page}}))
	}
	p := s.paged
	p.mu.Lock()
	p.keep = ttl
	r := p.req // runSearch sets fields of its request: a copy per page
	res, err := a.runSearch(q.ctx, p.expr, p.opts, &r)
	p.mu.Unlock()
	if err != nil {
		if e, ok := err.(*esError); ok && e.Type == "search_context_missing_exception" {
			return esErr(404, "search_context_missing_exception", "No search context found for id [%s]", id)
		}
		return err
	}
	hobj := res["hits"].(map[string]any)
	hobj["total"], hobj["max_score"] = total, s.max
	delete(res, "aggregations")
	res["_scroll_id"] = id
	return q.ok(osSearchOut(q, res))
}

// sweepScrollsLocked drops the scrolls expired at now and returns them,
// for closeScrolls once the lock is let go. Opening a scroll sweeps as
// well as continuing one: a client may never continue its scrolls.
func (a *esAPI) sweepScrollsLocked(now time.Time) []*esScroll {
	var dead []*esScroll
	for k, x := range a.scroll.m {
		if now.After(x.expiry) {
			delete(a.scroll.m, k)
			dead = append(dead, x)
		}
	}
	return dead
}

// closeScrolls lets go of scrolls' PITs (the shards also drop them
// once their keep-alive passes).
func (a *esAPI) closeScrolls(ss []*esScroll) {
	for _, s := range ss {
		if s.paged != nil {
			go a.closePitToken(context.Background(), s.paged.tok)
		}
	}
}

func (a *esAPI) clearScroll(q *esReq) error {
	body, _ := q.bodyMap()
	var ids []string
	if id := q.vars["id"]; id != "" {
		ids = strings.Split(id, ",")
	}
	for _, x := range asList(body["scroll_id"]) {
		if s, ok := x.(string); ok {
			ids = append(ids, s)
		}
	}
	freed := 0
	var gone []*esScroll
	a.scroll.mu.Lock()
	for _, id := range ids {
		if id == "_all" {
			freed += len(a.scroll.m)
			for _, s := range a.scroll.m {
				gone = append(gone, s)
			}
			a.scroll.m = map[string]*esScroll{}
			continue
		}
		if s := a.scroll.m[id]; s != nil {
			delete(a.scroll.m, id)
			gone = append(gone, s)
			freed++
		}
	}
	a.scroll.mu.Unlock()
	a.closeScrolls(gone)
	if freed == 0 && len(ids) > 0 {
		return q.json(404, map[string]any{"succeeded": true, "num_freed": 0})
	}
	return q.ok(map[string]any{"succeeded": true, "num_freed": freed})
}

// scrollShards is a paged scroll's shard phase: the first page opens
// each shard's cursor (its first page of hits); later pages refill each
// shard's buffer to a page from its cursor. The page is then the best
// size of the buffered hits, in the coordinator's order (each shard's
// share of it a prefix of its buffer), and only those go on to the
// fetch: the rest wait in the buffers.
func (a *esAPI) scrollShards(ctx context.Context, st *esState, targets []shardTarget, r *esSearchReq) ([]shardResult, error) {
	p := r.scroll
	var results []shardResult
	if r.scrollFirst {
		var err error
		if results, err = a.fanOut(ctx, st, targets, r, p.size); err != nil {
			return nil, err
		}
		for i := range results {
			p.bufs[i] = results[i].resp.Hits
			p.done[i] = len(p.bufs[i]) < p.size
		}
	} else {
		results = make([]shardResult, len(targets))
		errs := make([]error, len(targets))
		var wg sync.WaitGroup
		for i, t := range targets {
			results[i] = shardResult{t: t, ix: i}
			need := p.size - len(p.bufs[i])
			if p.done[i] || need <= 0 {
				continue
			}
			rpc := &ESScanRPC{Shard: ShardKey{t.index, t.shard}, PIT: t.pit, Scroll: true, Next: true, Size: need,
				KeepMs: p.keep.Milliseconds(), OS: r.os, ShardIx: i, Restrict: a.secRestrict(ctx, t.index)}
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				var resp ESScanResp
				if err := a.n.pinnedCall(ctx, targets[i].node, "esscan", rpc, &resp); err != nil {
					errs[i] = err
					return
				}
				p.bufs[i] = append(p.bufs[i], resp.Hits...)
				p.done[i] = len(resp.Hits) < need
			}(i)
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				if strings.Contains(err.Error(), "search_context_missing") {
					return nil, esErr(404, "search_context_missing_exception", "point in time is gone")
				}
				return nil, toESError(err)
			}
		}
	}
	// the page: a merge of the buffers, by sort values (or score), then
	// shard, then position: the coordinator's own order
	svs := make([][][]any, len(p.bufs))
	for i, b := range p.bufs {
		svs[i] = make([][]any, len(b))
		for j := range b {
			if len(b[j].Sort) > 0 {
				json.Unmarshal(b[j].Sort, &svs[i][j])
			}
		}
	}
	took := make([]int, len(p.bufs))
	for n := 0; n < p.size; n++ {
		best := -1
		for i, b := range p.bufs {
			if took[i] == len(b) {
				continue
			}
			if best < 0 || scrollBefore(r.sortKeys, &b[took[i]], svs[i][took[i]], &p.bufs[best][took[best]], svs[best][took[best]]) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		took[best]++
	}
	for i := range results {
		results[i].resp.Hits = p.bufs[i][:took[i]]
		p.bufs[i] = slices.Clone(p.bufs[i][took[i]:])
	}
	return results, nil
}

// scrollBefore: hit x (of a lower-numbered shard than y, or the same)
// comes before y in the search's order.
func scrollBefore(keys []esSortKey, x *ESHit, xsv []any, y *ESHit, ysv []any) bool {
	if len(keys) > 0 {
		return lessSort(keys, xsv, ysv) < 0
	}
	return x.Score > y.Score
}
