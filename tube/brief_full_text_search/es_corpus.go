package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"context"
	"errors"
	"hash/fnv"
	"sort"
	"strings"
	"sync"
)

// The shard-phase corpus cache (DETAILED_DESIGN §20.5). A search used to
// read every document of the replica from the doc store, decode each
// _source, and tokenize every document's queried fields for BM25
// statistics, on every request. esCorpus keeps, per replica:
//
//   - the documents, decoded, in id order, brought up to date before each
//     search from the op log (the ops above the cached seq name the docs
//     to re-read); a rewrite of history (resync, a copy: the shard's Gen
//     or doc epoch moves) or a truncated op log reloads everything;
//   - per (mapping, field), built on first use and dropped when any
//     document changes: each document's tokens (or keyword values) and
//     the field's postings, from which docFreq, the field statistics and
//     phrase-prefix expansion are read, and from which a query's leaves
//     (term, terms, match, match_phrase; bool and constant_score over
//     them) compute a superset of the matching documents, so that only
//     those are evaluated.
//
// The evaluator stays the definition of the semantics: postings only say
// which documents to evaluate (a superset), and the statistics are the
// numbers the full scan computed.

type esCDoc struct {
	rec DocRec
	src map[string]any
}

type esCorpus struct {
	mu    sync.RWMutex
	ok    bool
	gen   uint64
	epoch uint64
	seq   uint64
	byID  map[string]*esCDoc
	docs  []*esCDoc // id order
	dirty bool      // docs needs re-sorting from byID

	ixMu sync.Mutex
	ix   map[string]*esFieldIx // mapping hash + path + kind; dropped on change
}

// esFieldIx is one field's tokens per document (by position in id order)
// and its postings.
type esFieldIx struct {
	toks     [][]string // text: e.tokens of each doc
	post     map[string][]int32
	docCount int
	total    int
	terms    []string // sorted keys of post, for prefixes
}

// esCorpusView is a search's read-locked view of a corpus.
type esCorpusView struct {
	c       *esCorpus
	docs    []*esCDoc
	mapHash string
	local   map[esLocalKey]*esFieldIx // this search's lookups, unlocked
}

// esLocalKey: a view's field lookup (its mapping is the view's).
type esLocalKey struct {
	path string
	text bool
}

func corpusOf(sh *Shard) *esCorpus {
	sh.corpusOnce.Do(func() { sh.corpus = &esCorpus{} })
	return sh.corpus
}

// view brings the corpus up to date and returns it read-locked; release
// must be called.
func (c *esCorpus) view(sh *Shard, mapping []byte) (*esCorpusView, func(), error) {
	if err := c.refresh(sh); err != nil {
		return nil, nil, err
	}
	c.mu.RLock()
	h := fnv.New64a()
	h.Write(mapping)
	return &esCorpusView{c: c, docs: c.docs, mapHash: string(h.Sum(nil))}, c.mu.RUnlock, nil
}

func (c *esCorpus) refresh(sh *Shard) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	gen, epoch, lcp := sh.Gen(), sh.docEpoch.Load(), sh.Meta().LCP
	changed := false
	if c.ok && gen == c.gen && epoch == c.epoch && lcp >= c.seq {
		from := c.seq + 1
		for from <= lcp {
			ops, err := sh.opHeadsFrom(from, 4096, 8<<20)
			if errors.Is(err, ErrOpsTruncated) {
				c.ok = false
				break
			}
			if err != nil {
				return err
			}
			if len(ops) == 0 {
				break
			}
			seen := map[string]bool{}
			for i := range ops {
				id := ops[i].DocID
				if seen[id] {
					continue
				}
				seen[id] = true
				d, err := sh.Get(id)
				if err != nil {
					return err
				}
				c.put(id, d)
				changed = true
			}
			from = ops[len(ops)-1].Seq + 1
			c.seq = ops[len(ops)-1].Seq
		}
		if sh.Gen() != gen || sh.docEpoch.Load() != epoch {
			c.ok = false // rewritten while we read: reload
		}
	} else {
		c.ok = false
	}
	if !c.ok {
		recs, err := shardDocs(sh)
		if err != nil {
			return err
		}
		c.byID = make(map[string]*esCDoc, len(recs))
		c.docs = make([]*esCDoc, 0, len(recs))
		for i := range recs {
			cd := newCDoc(recs[i])
			c.byID[cd.rec.ID] = cd
			c.docs = append(c.docs, cd)
		}
		c.gen, c.epoch, c.seq, c.ok, c.dirty = gen, epoch, lcp, true, false
		changed = true
	}
	if c.dirty {
		c.docs = c.docs[:0]
		for _, d := range c.byID {
			c.docs = append(c.docs, d)
		}
		sort.Slice(c.docs, func(i, j int) bool { return c.docs[i].rec.ID < c.docs[j].rec.ID })
		c.dirty = false
	}
	if changed {
		c.ixMu.Lock()
		c.ix = nil
		c.ixMu.Unlock()
	}
	return nil
}

func newCDoc(r DocRec) *esCDoc {
	var src map[string]any
	if decodeJSONNumber(r.Source, &src) != nil {
		src = map[string]any{}
	}
	return &esCDoc{rec: r, src: src}
}

// put sets (d != nil) or removes a doc. docs is no longer valid: a
// fresh slice is built (searches holding the old one keep it).
func (c *esCorpus) put(id string, d *DocRec) {
	if d == nil {
		if _, ok := c.byID[id]; !ok {
			return
		}
		delete(c.byID, id)
	} else {
		c.byID[id] = newCDoc(*d)
	}
	if !c.dirty {
		c.docs = nil // never append into a slice a reader may hold
	}
	c.dirty = true
}

// recs returns the view's docs as DocRecs, for callers that need them.
func (v *esCorpusView) recs() []DocRec {
	out := make([]DocRec, len(v.docs))
	for i, d := range v.docs {
		out[i] = d.rec
	}
	return out
}

// field returns the index of path under env's mapping (text: tokens;
// otherwise the distinct values as strings), building it on first use.
func (v *esCorpusView) field(e *esEnv, path string, text bool) *esFieldIx {
	if e.rt[path] != nil || e.runtime[path] != nil || strings.HasPrefix(path, "_") {
		return nil
	}
	lk := esLocalKey{path, text}
	if fx := v.local[lk]; fx != nil {
		return fx
	}
	if v.local == nil {
		v.local = map[esLocalKey]*esFieldIx{}
	}
	key := v.mapHash + "\x00" + path
	if text {
		key += "\x00t"
	}
	fx := v.shared(e, key, path, text)
	v.local[lk] = fx
	return fx
}

func (v *esCorpusView) shared(e *esEnv, key, path string, text bool) *esFieldIx {
	c := v.c
	c.ixMu.Lock()
	defer c.ixMu.Unlock()
	if fx := c.ix[key]; fx != nil {
		return fx
	}
	fx := &esFieldIx{post: map[string][]int32{}}
	if text {
		fx.toks = make([][]string, len(v.docs))
	}
	for i, cd := range v.docs {
		d := &esDoc{rec: &cd.rec, src: cd.src}
		if text {
			var t []string
			for _, x := range e.docValues(d, path) {
				t = append(t, analyze(scalarString(x))...)
				t = append(t, "\x00")
			}
			fx.toks[i] = t
			l := realLen(t)
			if l > 0 {
				fx.docCount++
				fx.total += l
			}
			for _, w := range t {
				if w == "\x00" {
					continue
				}
				if p := fx.post[w]; len(p) == 0 || p[len(p)-1] != int32(i) {
					fx.post[w] = append(p, int32(i))
				}
			}
			continue
		}
		seen := map[string]bool{}
		for _, x := range e.docValues(d, path) {
			s := scalarString(x)
			if !seen[s] {
				seen[s] = true
				fx.post[s] = append(fx.post[s], int32(i))
			}
		}
		if len(seen) > 0 {
			fx.docCount++
			fx.total += len(seen)
		}
	}
	fx.terms = make([]string, 0, len(fx.post))
	for t := range fx.post {
		fx.terms = append(fx.terms, t)
	}
	sort.Strings(fx.terms)
	if c.ix == nil || len(c.ix) > 512 {
		c.ix = map[string]*esFieldIx{}
	}
	c.ix[key] = fx
	return fx
}

// prefixed lists the field's terms starting with p, in order.
func (fx *esFieldIx) prefixed(p string) []string {
	i := sort.SearchStrings(fx.terms, p)
	var out []string
	for ; i < len(fx.terms) && strings.HasPrefix(fx.terms[i], p); i++ {
		out = append(out, fx.terms[i])
	}
	return out
}

// ixDoc reports whether d is the view's document at d.ord (so the
// corpus's per-field data applies to it).
func (e *esEnv) ixDoc(d *esDoc) bool {
	v := e.ix
	return v != nil && d.ord >= 0 && d.ord < len(v.docs) && d.rec == &v.docs[d.ord].rec
}

// ---------------- candidate pruning ----------------

// qPruned is a query with a candidate generator: cands returns, in
// ascending order, the positions of a superset of the documents the
// query matches, or false when it cannot narrow them.
type qPruned struct {
	esQuery
	cands func(e *esEnv) ([]int32, bool)
}

func candsOf(q esQuery, e *esEnv) ([]int32, bool) {
	if p, ok := q.(qPruned); ok && e.ix != nil {
		return p.cands(e)
	}
	return nil, false
}

func union32(ls ...[]int32) []int32 {
	switch len(ls) {
	case 0:
		return nil
	case 1:
		return ls[0]
	}
	var all []int32
	for _, l := range ls {
		all = append(all, l...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	out := all[:0]
	for i, x := range all {
		if i == 0 || x != all[i-1] {
			out = append(out, x)
		}
	}
	return out
}

func inter32(a, b []int32) []int32 {
	var out []int32
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			i++
		case a[i] > b[j]:
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}

// termCands: the docs whose field holds one of vals (text tokens, or
// keyword values compared exactly).
func termCands(field string, vals []any, ci bool) func(e *esEnv) ([]int32, bool) {
	return func(e *esEnv) ([]int32, bool) {
		if strings.HasPrefix(field, "_") || strings.Contains(field, "*") || e.rt[field] != nil || e.runtime[field] != nil {
			return nil, false
		}
		f := e.field(field)
		if f == nil {
			if e.unmapped(field) {
				return []int32{}, true
			}
			return nil, false
		}
		var keys []string
		switch {
		case isText(f):
			for _, v := range vals {
				keys = append(keys, scalarString(v))
			}
		case f.Type == "keyword" && f.Normalizer == "" && !ci:
			for _, v := range vals {
				want, ok := queryValue(f, v, e.now)
				if !ok {
					continue
				}
				keys = append(keys, scalarString(want))
			}
		default:
			return nil, false
		}
		fx := e.ix.field(e, field, isText(f))
		if fx == nil {
			return nil, false
		}
		var ls [][]int32
		for _, k := range keys {
			ls = append(ls, fx.post[k])
		}
		return union32(ls...), true
	}
}

// matchCands: the docs a match-family query on one text field can match:
// those with any query term (match), or with every phrase term.
func matchCands(kind, field string, p map[string]any) func(e *esEnv) ([]int32, bool) {
	for k := range p {
		switch k {
		case "query", "operator", "minimum_should_match", "boost", "_name", "lenient", "zero_terms_query",
			"auto_generate_synonyms_phrase_query", "slop", "tie_breaker":
		default:
			return nil // fuzziness, analyzer, ...: no pruning
		}
	}
	if i := strings.Index(field, "^"); i > 0 {
		field = field[:i]
	}
	return func(e *esEnv) ([]int32, bool) {
		if strings.HasPrefix(field, "_") || strings.Contains(field, "*") || e.rt[field] != nil || e.runtime[field] != nil {
			return nil, false
		}
		f := e.field(field)
		if f == nil || !isText(f) {
			return nil, false
		}
		qt := analyze(scalarString(p["query"]))
		if len(qt) == 0 {
			return nil, false
		}
		fx := e.ix.field(e, field, true)
		if fx == nil {
			return nil, false
		}
		switch kind {
		case "match":
			var ls [][]int32
			for _, t := range qt {
				ls = append(ls, fx.post[t])
			}
			return union32(ls...), true
		case "match_phrase", "match_phrase_prefix":
			n := len(qt)
			if kind == "match_phrase_prefix" {
				n-- // the last term is a prefix
			}
			if n <= 0 {
				return nil, false
			}
			out := fx.post[qt[0]]
			for _, t := range qt[1:n] {
				out = inter32(out, fx.post[t])
			}
			return out, true
		}
		return nil, false
	}
}

// boolCands: must and filter clauses intersect; the should clauses,
// when at least one must match and every one can narrow, add their
// union to the intersection.
func boolCands(must, filter, should []esQuery, msm int) func(e *esEnv) ([]int32, bool) {
	return func(e *esEnv) ([]int32, bool) {
		var out []int32
		have := false
		for _, q := range append(append([]esQuery{}, must...), filter...) {
			c, ok := candsOf(q, e)
			if !ok {
				continue
			}
			if !have {
				out, have = c, true
			} else {
				out = inter32(out, c)
			}
		}
		if msm >= 1 && len(should) > 0 {
			var ls [][]int32
			all := true
			for _, q := range should {
				c, ok := candsOf(q, e)
				if !ok {
					all = false
					break
				}
				ls = append(ls, c)
			}
			if all {
				u := union32(ls...)
				if !have {
					out, have = u, true
				} else {
					out = inter32(out, u)
				}
			}
		}
		return out, have
	}
}

// ixViewOf: not yet.
func ixViewOf(ctx context.Context, sh *Shard, mapping []byte) (*esCorpusView, func(), error) {
	return nil, nil, errors.New("ixViewOf: not implemented")
}
