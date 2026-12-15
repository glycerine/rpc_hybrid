package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"context"
	"github.com/glycerine/bleve/v2/document"
	"math"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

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
	sh *Shard
	r  index.IndexReader // nil: nothing is served from bleve
	fl esFieldLengther
	em *esShardMap
	n  int // documents in the view
	// seq: the index covered every op up to seq before the view was
	// taken: a document at or below it is in the view as stored
	seq uint64
	// pit: the view is a point in time's pinned snapshot: documents are
	// read as of it (before: the state at the PIT of those changed since,
	// read once a search needs them)
	pit    *esLocalPit
	before map[string]*DocRec
	err    error // reading as of the PIT failed
	local  map[esLocalKey]*esFieldIx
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
	post     map[string]*esPostings
	// pat: the documents holding a term a pattern matches (matching)
	pat map[string][]int32
	// pos: each term's positions in each document (positions)
	pos map[string]*esPositions
}

// esPositions is a term's positions in the field: for each document
// (bleve numbers, ascending) holding it, its positions (1-based,
// counting stop words, ascending) are pos[off[i]:off[i+1]]; an empty
// run means unknown (no term vectors: the document was indexed before
// them; or the field has several values, which a phrase cannot span).
type esPositions struct {
	docs []int32
	off  []int32
	pos  []int32
}

// of is the term's positions in document num, and whether they are
// known; nil, true if the document does not hold the term.
func (p *esPositions) of(num int32) ([]int32, bool) {
	i := sort.Search(len(p.docs), func(i int) bool { return p.docs[i] >= num })
	if i == len(p.docs) || p.docs[i] != num {
		return nil, true
	}
	ps := p.pos[p.off[i]:p.off[i+1]]
	return ps, len(ps) > 0
}

// esPostings is a term's postings: bleve document numbers, ascending,
// with the term's frequency and the field's length in each.
type esPostings struct {
	docs []int32
	freq []int32
	dl   []int32 // -1: too long to recover from the norm
}

// ixViewOf waits until the shard's index covers every write committed
// so far (the store and the index then agree; a write racing the search
// may or may not be seen), and returns a view of it; release must be
// called. A shard of an index without an ES definition gives a view that
// serves nothing (every document is read).
func ixViewOf(ctx context.Context, sh *Shard, mapping []byte) (*esIxView, func(), error) {
	v := &esIxView{sh: sh}
	em := sh.esMap.Load()
	if em == nil {
		return v, func() {}, nil
	}
	r, seq, err := sh.pinIndex(ctx, sh.Meta().LCP)
	if err != nil {
		return nil, nil, err
	}
	if !v.use(r, em) {
		r.Close()
		return v, func() {}, nil
	}
	v.seq = seq
	return v, func() { r.Close() }, nil
}

// use makes r the view's index, if it has field length statistics.
func (v *esIxView) use(r index.IndexReader, em *esShardMap) bool {
	fl, ok := r.(esFieldLengther)
	if !ok {
		return false
	}
	n, err := r.DocCount()
	if err != nil {
		return false
	}
	v.r, v.fl, v.em, v.n = r, fl, em, int(n)
	return true
}

// pinIndex waits until the shard's index covers seq, then returns a
// reader of it and the seq it covers (at least seq: every op up to it,
// none above). The reader must be closed.
func (s *Shard) pinIndex(ctx context.Context, seq uint64) (index.IndexReader, uint64, error) {
	if err := s.WaitIndexed(ctx, seq); err != nil {
		return nil, 0, err
	}
	// indexing holds imu from its batch to recording what it covers
	s.imu.Lock()
	defer s.imu.Unlock()
	covered := s.indexed.Load()
	ix, err := s.idx.Advanced()
	if err != nil {
		return nil, 0, err
	}
	r, err := ix.Reader()
	if err != nil {
		return nil, 0, err
	}
	return r, covered, nil
}

// pitViewOf is the view of the point in time id on lr: its pinned
// snapshot (release does not close it), or a view that serves nothing
// when it has none.
func pitViewOf(n *Node, lr *localReplica, id string) (*esIxView, func(), error) {
	p, err := n.livePit(lr, id)
	if err != nil {
		return nil, nil, err
	}
	v := &esIxView{sh: lr.sh, pit: p, seq: p.seq}
	if em := lr.sh.esMap.Load(); em != nil && p.r != nil {
		v.use(p.r, em)
	}
	return v, func() {}, nil
}

// asOfPit is the document id as of the view's PIT, decoded (nil if it
// was absent then).
func (v *esIxView) asOfPit(sess *Session, id string) (*DocRec, map[string]any) {
	if v.before == nil && v.err == nil {
		v.before, v.err = v.pit.changedSince(sess, v.sh)
	}
	if v.err != nil {
		return nil, nil
	}
	if d, changed := v.before[id]; changed {
		if d == nil {
			return nil, nil
		}
		return d, v.sh.decodedOf(d)
	}
	rec, src, err := v.sh.cachedDoc(sess, id)
	if err != nil {
		v.err = err
		return nil, nil
	}
	return rec, src
}

// allRecs is every document of the view, in id order: as of its PIT, if
// it has one.
func (v *esIxView) allRecs(sess *Session) ([]DocRec, error) {
	if v.pit != nil {
		return v.pit.docs(sess, v.sh)
	}
	return shardDocs(sess, v.sh)
}

// rank sets each doc's ord (docs in id order) to its position among the
// snapshot's ids, from its _id dictionary (sorted; it may still list
// documents deleted since a merge: positions are unique and in id order,
// as _shard_doc needs, not dense). False if it cannot.
func (v *esIxView) rank(docs []*esDoc) bool {
	if v.r == nil {
		return false
	}
	fd, err := v.r.FieldDict("_id")
	if err != nil {
		return false
	}
	defer fd.Close()
	pos, i := 0, 0
	for i < len(docs) {
		de, err := fd.Next()
		if err != nil || de == nil {
			return false
		}
		for i < len(docs) && docs[i].rec.ID < de.Term {
			i++ // not in the dictionary: cannot be
		}
		if i < len(docs) && docs[i].rec.ID == de.Term {
			docs[i].ord = pos
			i++
		}
		pos++
	}
	return true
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
			fx = &esFieldIx{v: v, path: path, text: text, docCount: int(docs), total: int(total), post: map[string]*esPostings{}}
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
	p := fx.read(term)
	if p == nil {
		return nil, false, false
	}
	return p.docs, exact, true
}

// maxNormLen: the longest field whose length the norm (float32 of
// 1/sqrt(length)) gives exactly.
const maxNormLen = 6_000_000

// read reads (once) term's postings, with frequencies and lengths.
func (fx *esFieldIx) read(term string) *esPostings {
	if p, have := fx.post[term]; have {
		return p
	}
	tfr, err := fx.v.r.TermFieldReader(context.Background(), []byte(term), fx.path, true, true, false)
	if err != nil {
		return nil
	}
	defer tfr.Close()
	n := tfr.Count()
	if n > math.MaxInt32 {
		return nil
	}
	p := &esPostings{docs: make([]int32, 0, n), freq: make([]int32, 0, n), dl: make([]int32, 0, n)}
	var tf *index.TermFieldDoc
	for {
		tf, err = tfr.Next(tf)
		if err != nil {
			return nil
		}
		if tf == nil {
			break
		}
		num := tf.ID.Value()
		if num > math.MaxInt32 {
			return nil
		}
		dl := int32(-1)
		if tf.Norm > 0 {
			if l := math.Round(1 / (tf.Norm * tf.Norm)); l <= maxNormLen {
				dl = int32(l)
			}
		}
		p.docs = append(p.docs, int32(num))
		p.freq = append(p.freq, int32(min(tf.Freq, math.MaxInt32)))
		p.dl = append(p.dl, dl)
	}
	fx.post[term] = p
	return p
}

// termStats gives d's frequency of term in a text field and the field's
// length in d, from the view's postings, if the view indexes d as it is
// (ok false: tokenize d). A term d lacks has tf 0 (and dl -1).
func (e *esEnv) termStats(d *esDoc, field, term string) (tf, dl int, ok bool) {
	if d.num == 0 || e.ix == nil {
		return 0, 0, false
	}
	fx := e.ix.field(e, field, true)
	if fx == nil {
		return 0, 0, false
	}
	p := fx.read(term)
	if p == nil {
		return 0, 0, false
	}
	num := d.num - 1
	i := sort.Search(len(p.docs), func(i int) bool { return p.docs[i] >= num })
	if i == len(p.docs) || p.docs[i] != num {
		return 0, -1, true
	}
	if p.dl[i] < 0 {
		return 0, 0, false
	}
	return int(p.freq[i]), int(p.dl[i]), true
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

// matching lists the documents (ascending bleve numbers) holding a
// term of the field that re matches, looking through the terms that
// begin with prefix (re's literal start), once a search. False if it
// cannot tell: a non-text field holding a value too long to be a term.
func (fx *esFieldIx) matching(prefix string, re *regexp.Regexp) ([]int32, bool) {
	key := prefix + "\x00" + re.String()
	if l, ok := fx.pat[key]; ok {
		return l, true
	}
	var fd index.FieldDict
	var err error
	if prefix == "" {
		fd, err = fx.v.r.FieldDict(fx.path)
	} else {
		fd, err = fx.v.r.FieldDictPrefix(fx.path, []byte(prefix))
	}
	if err != nil {
		return nil, false
	}
	defer fd.Close()
	var ls [][]int32
	for {
		de, err := fd.Next()
		if err != nil {
			return nil, false
		}
		if de == nil {
			break
		}
		if de.Term == esStopGap {
			continue
		}
		if !fx.text && de.Term == esLongValue {
			return nil, false
		}
		if !re.MatchString(de.Term) {
			continue
		}
		p := fx.read(de.Term)
		if p == nil {
			return nil, false
		}
		ls = append(ls, p.docs)
	}
	out := union32(ls...)
	if fx.pat == nil {
		fx.pat = map[string][]int32{}
	}
	fx.pat[key] = out
	return out, true
}

// positions reads the term's positions in every document of the field
// holding it, from the index's term vectors, once a search.
func (fx *esFieldIx) positions(term string) *esPositions {
	if p, ok := fx.pos[term]; ok {
		return p
	}
	tfr, err := fx.v.r.TermFieldReader(context.Background(), []byte(term), fx.path, false, false, true)
	if err != nil {
		return nil
	}
	defer tfr.Close()
	n := tfr.Count()
	if n > math.MaxInt32 {
		return nil
	}
	p := &esPositions{docs: make([]int32, 0, n), off: make([]int32, 1, n+1)}
	var tf *index.TermFieldDoc
	for {
		tf, err = tfr.Next(tf)
		if err != nil {
			return nil
		}
		if tf == nil {
			break
		}
		num := tf.ID.Value()
		if num > math.MaxInt32 {
			return nil
		}
		start := len(p.pos)
		for _, v := range tf.Vectors {
			if len(v.ArrayPositions) > 0 || v.Pos > math.MaxInt32 {
				p.pos = p.pos[:start] // several values: unknown
				break
			}
			p.pos = append(p.pos, int32(v.Pos))
		}
		ps := p.pos[start:]
		sort.Slice(ps, func(i, j int) bool { return ps[i] < ps[j] })
		p.docs = append(p.docs, int32(num))
		p.off = append(p.off, int32(len(p.pos)))
	}
	if fx.pos == nil {
		fx.pos = map[string]*esPositions{}
	}
	fx.pos[term] = p
	return p
}

// phraseToks is a document's tokens for checking the phrase qp
// (phraseTerms: it begins and ends with a word) from the index's
// positions: each of qp's words at its positions, "" at every other
// position up to the last of them (a match ends on one of its words, so
// none lies past it), and the field's length. phraseFreq finds in them
// what it finds in the document's tokens. False when the index cannot
// tell: the view does not hold this version of the document, a word's
// positions are unknown, or the field may have been analyzed in chunks
// (a stop word ending a chunk loses its position).
func (e *esEnv) phraseToks(d *esDoc, field string, qp []string) ([]string, int, bool) {
	if d.num == 0 || e.hl != nil || d.rec == nil || d.rec.Source == nil || len(d.rec.Source) > document.AnalyzeChunkBytes {
		return nil, 0, false
	}
	fx := e.ix.field(e, field, true)
	if fx == nil {
		return nil, 0, false
	}
	type termPos struct {
		t  string
		ps []int32
	}
	var got []termPos
	last := int32(0)
	for _, t := range qp {
		if t == esStopGap || slices.ContainsFunc(got, func(x termPos) bool { return x.t == t }) {
			continue
		}
		p := fx.positions(t)
		if p == nil {
			return nil, 0, false
		}
		ps, ok := p.of(d.num - 1)
		if !ok {
			return nil, 0, false
		}
		if ps == nil {
			return []string{}, 0, true // a word missing: no match
		}
		got = append(got, termPos{t, ps})
		last = max(last, ps[len(ps)-1])
	}
	if len(got) == 0 {
		return nil, 0, false
	}
	_, dl, ok := e.termStats(d, field, got[0].t)
	if !ok || dl < 0 {
		return nil, 0, false
	}
	toks := make([]string, last)
	for _, tp := range got {
		for _, p := range tp.ps {
			toks[p-1] = tp.t
		}
	}
	return toks, dl, true
}

// has32 reports whether the ascending list l holds x.
func has32(l []int32, x int32) bool {
	i := sort.Search(len(l), func(i int) bool { return l[i] >= x })
	return i < len(l) && l[i] == x
}

// candDocs reads the candidates' documents (bleve document numbers,
// ascending), decoded (sourceCache), in id order: a document deleted
// since the view is left out.
func (v *esIxView) candDocs(sess *Session, index string, cand []int32) []*esDoc {
	type idNum struct {
		id  string
		num int32
	}
	ids := make([]idNum, 0, len(cand))
	for _, c := range cand {
		id, err := v.r.ExternalID(index_id(uint64(c)))
		if err == nil && id != "" {
			ids = append(ids, idNum{id, c})
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].id < ids[j].id })
	slab := make([]esDoc, 0, len(ids))
	out := make([]*esDoc, 0, len(ids))
	for _, x := range ids {
		var rec *DocRec
		var src map[string]any
		if v.pit != nil {
			rec, src = v.asOfPit(sess, x.id)
		} else {
			var err error
			if rec, src, err = v.sh.cachedDoc(sess, x.id); err != nil {
				rec = nil
			}
		}
		if rec == nil {
			continue
		}
		d := esDoc{index: index, rec: rec, src: src, ord: len(slab)}
		if rec.Seq <= v.seq {
			d.num = x.num + 1 // bleve has this version of it
		}
		slab = append(slab, d)
		out = append(out, &slab[len(slab)-1])
	}
	return out
}

func index_id(n uint64) index.IndexInternalID { return index.NewIndexInternalID(nil, n) }

// allDocs reads every document of the shard, in id order, decoded: have
// (candidates already read) are used in place of their own, their ord
// becoming their position among all.
func (v *esIxView) allDocs(sess *Session, index string, have []*esDoc) []*esDoc {
	recs, err := v.allRecs(sess)
	if err != nil {
		v.err = err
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
		slab[i] = esDoc{index: index, rec: &recs[i], src: v.sh.decodedOf(&recs[i]), ord: i}
		if v.r != nil && recs[i].Seq <= v.seq {
			// bleve has this version of it: its number, so its term
			// statistics are read rather than its text analyzed again
			if iid, err := v.r.InternalID(recs[i].ID); err == nil && len(iid) == 8 {
				if num := iid.Value(); num < math.MaxInt32 {
					slab[i].num = int32(num) + 1
				}
			}
		}
		out[i] = &slab[i]
	}
	return out
}

// needsPos: the request's sort reads each document's position among
// the shard's (_doc, _shard_doc). all: one that only reading every
// document gives (_doc where nested objects take positions of their own).
func (c *esCompiled) needsPos() (pos, all bool) {
	nested := false
	for _, f := range c.env.fields {
		if f.Nested != "" {
			nested = true
		}
	}
	for _, k := range c.sort {
		switch k.field {
		case "_shard_doc":
			pos = true
		case "_doc":
			pos = true
			all = all || nested
		}
	}
	return pos, all
}

// evalView runs a compiled request over a view: only the candidates its
// postings allow are read and evaluated (not in a DFS gather pass, which
// must see every term the query names).
func (c *esCompiled) evalView(sess *Session, index string, v *esIxView, shardIx int) []scoredDoc {
	c.env.ix = v
	pos, all := c.needsPos()
	if !c.env.gather && !all && v.r != nil {
		if cand, ok := candsOf(c.query, c.env); ok {
			sub := v.candDocs(sess, index, cand)
			if pos && !v.rank(sub) {
				docs := v.allDocs(sess, index, nil)
				docsExamined.Add(int64(len(docs)))
				return c.evalOn(docs, shardIx)
			}
			docsExamined.Add(int64(len(sub)))
			c.env.useDocsLazy(v.n, func() []*esDoc { return v.allDocs(sess, index, sub) })
			return c.evalOn1(sub, shardIx)
		}
	}
	docs := v.allDocs(sess, index, nil)
	docsExamined.Add(int64(len(docs)))
	return c.evalOn(docs, shardIx)
}

// docsExamined counts the documents searches evaluate their query on:
// those bleve narrowed them to, or every one of the view.
var docsExamined atomic.Int64
