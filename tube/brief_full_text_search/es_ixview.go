package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"context"
	"math"
	"reflect"
	"sort"
	"strings"

	index "github.com/blevesearch/bleve_index_api"
)

// The shard phase reads its index from bleve (DETAILED_DESIGN §20.5).
// A shard of an ES index indexes each document as the engine's field
// index has it (esBleveDoc): a text field's tokens, any other field's
// distinct values. A search's esIxView is a bleve snapshot of the shard,
// from which:
//
//   - a query's leaves (term, terms, match, match_phrase; bool and
//     constant_score over them) compute, from postings, a superset of
//     the documents that match, as bleve document numbers;
//   - the BM25 statistics come: documents with a field and their total
//     length (bleve's field length statistics), a term's document count
//     (its postings), the terms with a prefix (the field's dictionary).
//
// Only the candidates' sources are read from the store, and decoded, for
// the evaluator, which stays the definition of the semantics. A query
// that cannot be narrowed (or that needs every document: DFS gathering,
// _doc order) reads every source, for that search only. Nothing is kept
// between searches: the documents are held once, in the store, and
// indexed once, in bleve.

// esIxView is one search's view of a shard's bleve index.
type esIxView struct {
	sh    *Shard
	r     index.IndexReader // nil: nothing is served from bleve
	fl    esFieldLengther
	em    *esShardMap
	n     int // documents in the view
	local map[esLocalKey]*esFieldIx
}

// esFieldLengther is bleve's (glycerine fork) field length statistics.
type esFieldLengther interface {
	FieldLengthStats(field string) (docs, total uint64, err error)
}

// esLocalKey: a view's field lookup.
type esLocalKey struct {
	path string
	text bool
}

// esFieldIx is one field of a view: its statistics, and its postings
// as they are looked up.
type esFieldIx struct {
	v        *esIxView
	path     string
	text     bool
	docCount int
	total    int
	post     map[string][]int32
}

// ixViewOf waits until the shard's index covers every write committed
// so far (the store and the index then agree; a write racing the search
// may or may not be seen), and returns a view of it; release must be
// called. A shard of an index without an ES definition gives a view that
// serves nothing (every document is read).
func ixViewOf(ctx context.Context, sh *Shard, mapping []byte) (*esIxView, func(), error) {
	v := &esIxView{sh: sh}
	em := sh.esMap.Load()
	if em == nil || sh.esStale.Load() {
		return v, func() {}, nil
	}
	if err := sh.WaitIndexed(ctx, sh.Meta().LCP); err != nil {
		return nil, nil, err
	}
	sh.imu.Lock()
	idx := sh.idx
	sh.imu.Unlock()
	ix, err := idx.Advanced()
	if err != nil {
		return nil, nil, err
	}
	r, err := ix.Reader()
	if err != nil {
		return nil, nil, err
	}
	fl, ok := r.(esFieldLengther)
	if !ok || sh.esStale.Load() {
		r.Close()
		return v, func() {}, nil
	}
	n, err := r.DocCount()
	if err != nil {
		r.Close()
		return nil, nil, err
	}
	v.r, v.fl, v.em, v.n = r, fl, em, int(n)
	return v, func() { r.Close() }, nil
}

// field returns path's index in the view (text: its tokens; otherwise
// its distinct values), or nil when bleve does not hold it as env's
// mapping has it: then the evaluator computes from the documents.
func (v *esIxView) field(e *esEnv, path string, text bool) *esFieldIx {
	if v == nil || v.r == nil || e.rt[path] != nil || e.runtime[path] != nil || strings.HasPrefix(path, "_") {
		return nil
	}
	lk := esLocalKey{path, text}
	if fx, ok := v.local[lk]; ok {
		return fx
	}
	if v.local == nil {
		v.local = map[esLocalKey]*esFieldIx{}
	}
	var fx *esFieldIx
	f, g := e.field(path), v.em.fields[path]
	if f != nil && g != nil && isText(f) == text && reflect.DeepEqual(*f, *g) {
		docs, total, err := v.fl.FieldLengthStats(path)
		if err == nil {
			fx = &esFieldIx{v: v, path: path, text: text, docCount: int(docs), total: int(total), post: map[string][]int32{}}
		}
	}
	v.local[lk] = fx
	return fx
}

// postings returns the bleve document numbers, ascending, of the
// documents with term: exactly those (exact), or a superset (a long
// non-text value's documents share one term). ok is false if bleve
// cannot say.
func (fx *esFieldIx) postings(term string) (docs []int32, exact, ok bool) {
	exact = true
	if !fx.text && len(term) > esKeywordMax {
		term, exact = esLongValue, false
	}
	if p, have := fx.post[term]; have {
		return p, exact, true
	}
	tfr, err := fx.v.r.TermFieldReader(context.Background(), []byte(term), fx.path, false, false, false)
	if err != nil {
		return nil, false, false
	}
	defer tfr.Close()
	n := tfr.Count()
	if n > math.MaxInt32 {
		return nil, false, false
	}
	out := make([]int32, 0, n)
	var tf *index.TermFieldDoc
	for {
		tf, err = tfr.Next(tf)
		if err != nil {
			return nil, false, false
		}
		if tf == nil {
			break
		}
		num := tf.ID.Value()
		if num > math.MaxInt32 {
			return nil, false, false
		}
		out = append(out, int32(num))
	}
	fx.post[term] = out
	return out, exact, true
}

// prefixed lists the field's terms starting with p, in order (at most
// 50, ES's max_expansions).
func (fx *esFieldIx) prefixed(p string) ([]string, bool) {
	fd, err := fx.v.r.FieldDictPrefix(fx.path, []byte(p))
	if err != nil {
		return nil, false
	}
	defer fd.Close()
	var out []string
	for len(out) < 50 {
		de, err := fd.Next()
		if err != nil {
			return nil, false
		}
		if de == nil {
			break
		}
		out = append(out, de.Term)
	}
	return out, true
}

// candDocs reads the candidates' documents (bleve document numbers,
// ascending) from the store, in id order: a document deleted since the
// view is left out.
func (v *esIxView) candDocs(index string, cand []int32) []*esDoc {
	ids := make([]string, 0, len(cand))
	for _, c := range cand {
		id, err := v.r.ExternalID(index_id(uint64(c)))
		if err == nil && id != "" {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	slab := make([]esDoc, 0, len(ids))
	recs := make([]DocRec, 0, len(ids))
	for _, id := range ids {
		d, err := v.sh.Get(id)
		if err != nil || d == nil {
			continue
		}
		recs = append(recs, *d)
	}
	out := make([]*esDoc, len(recs))
	for i := range recs {
		var src map[string]any
		if decodeJSONNumber(recs[i].Source, &src) != nil {
			src = map[string]any{}
		}
		slab = append(slab, esDoc{index: index, rec: &recs[i], src: src, ord: i})
		out[i] = &slab[i]
	}
	return out
}

func index_id(n uint64) index.IndexInternalID { return index.NewIndexInternalID(nil, n) }

// allDocs reads every document of the shard, in id order, decoded: have
// (candidates already read) are used in place of their own, their ord
// becoming their position among all.
func (v *esIxView) allDocs(index string, have []*esDoc) []*esDoc {
	recs, err := shardDocs(v.sh)
	if err != nil {
		return nil
	}
	byID := make(map[string]*esDoc, len(have))
	for _, d := range have {
		byID[d.rec.ID] = d
	}
	slab := make([]esDoc, len(recs))
	out := make([]*esDoc, len(recs))
	for i := range recs {
		if d := byID[recs[i].ID]; d != nil {
			d.ord = i
			out[i] = d
			continue
		}
		var src map[string]any
		if decodeJSONNumber(recs[i].Source, &src) != nil {
			src = map[string]any{}
		}
		slab[i] = esDoc{index: index, rec: &recs[i], src: src, ord: i}
		out[i] = &slab[i]
	}
	return out
}

// needsAll: the request's sort reads each document's position among
// all of the shard's (_doc, _shard_doc).
func (c *esCompiled) needsAll() bool {
	for _, k := range c.sort {
		if k.field == "_doc" || k.field == "_shard_doc" {
			return true
		}
	}
	return false
}

// evalView runs a compiled request over a view: only the candidates its
// postings allow are read and evaluated (not in a DFS gather pass, which
// must see every term the query names).
func (c *esCompiled) evalView(index string, v *esIxView, shardIx int) []scoredDoc {
	c.env.ix = v
	if !c.env.gather && !c.needsAll() && v.r != nil {
		if cand, ok := candsOf(c.query, c.env); ok {
			sub := v.candDocs(index, cand)
			c.env.useDocsLazy(v.n, func() []*esDoc { return v.allDocs(index, sub) })
			return c.evalOn1(sub, shardIx)
		}
	}
	return c.evalOn(v.allDocs(index, nil), shardIx)
}
