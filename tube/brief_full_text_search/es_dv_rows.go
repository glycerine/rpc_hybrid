package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"sync/atomic"
)

// dvRows: a shard's matching documents as bleve document numbers (an
// exact set, es_exact.go), aggregated from their doc values
// (es_doc_values.go) without reading their sources: a field's values
// are read once for all of them (a column). A document indexed without
// doc values, or a field kept without them, is read from its source.
// An aggregation dvRows cannot collect (a script; a filter bleve cannot
// answer exactly) fails with errDVRows, and the shard collects from the
// documents instead.

var errDVRows = errors.New("aggregation needs the documents")

// dvSrc is the documents' shared state.
type dvSrc struct {
	// sess is the session of the goroutine that evaluates the query, which
	// made this dvSrc (newDVRows) and is the only one to use it.
	sess  *Session
	v     *esIxView
	env   *esEnv
	index string
	nums  []int32 // the documents, ascending
	cols  map[string]*dvCol
	sets  map[string][]int32 // exact sets of filter queries, by JSON
	docs  map[int]*esDoc     // documents read from their sources
	err   error
}

// dvCol is a field's values of every document: document i's are
// vals[off[i]:off[i+1]].
type dvCol struct {
	off  []int32
	vals []any
}

type dvRows struct {
	s   *dvSrc
	idx []int32 // positions in s.nums; nil: all
}

func newDVRows(sess *Session, v *esIxView, env *esEnv, index string, nums []int32) dvRows {
	return dvRows{s: &dvSrc{sess: sess, v: v, env: env, index: index, nums: nums, cols: map[string]*dvCol{},
		sets: map[string][]int32{}, docs: map[int]*esDoc{}}}
}

func (r dvRows) Len() int {
	if r.idx == nil {
		return len(r.s.nums)
	}
	return len(r.idx)
}

// at is row i's position among all.
func (r dvRows) at(i int) int {
	if r.idx == nil {
		return i
	}
	return int(r.idx[i])
}

func (r dvRows) sub(idx []int) aggRows {
	out := make([]int32, len(idx))
	for k, i := range idx {
		out[k] = int32(r.at(i))
	}
	return dvRows{s: r.s, idx: out}
}

func (r dvRows) docs() []aggDoc                      { return nil }
func (r dvRows) index() string                       { return r.s.index }
func (r dvRows) field(name string) *esField          { return r.s.env.field(name) }
func (r dvRows) fieldAt(_ int, name string) *esField { return r.s.env.field(name) }

func (r dvRows) valuesFn(c *aggCtx, body map[string]any) (func(int) []any, error) {
	if _, ok := body["script"]; ok {
		return nil, errDVRows
	}
	field, _ := body["field"].(string)
	col, err := r.s.column(field)
	if err != nil {
		return nil, err
	}
	missing, hasMissing := body["missing"]
	var dflt []any
	if hasMissing {
		if cv, ok := queryValue(r.s.env.field(field), missing, c.now); ok {
			dflt = []any{cv}
		} else {
			dflt = []any{missing}
		}
	}
	return func(i int) []any {
		k := r.at(i)
		vals := col.vals[col.off[k]:col.off[k+1]:col.off[k+1]]
		if len(vals) == 0 && hasMissing {
			return dflt
		}
		return vals
	}, nil
}

func (r dvRows) matchFn(c *aggCtx, q any, filterAgg bool) (func(int) bool, error) {
	set, err := r.s.set(q)
	if err != nil {
		return nil, err
	}
	return func(i int) bool {
		n := r.s.nums[r.at(i)]
		j := sort.Search(len(set), func(j int) bool { return set[j] >= n })
		return j < len(set) && set[j] == n
	}, nil
}

// set is q's exact set (once per query).
func (s *dvSrc) set(q any) ([]int32, error) {
	b, err := json.Marshal(q)
	if err != nil {
		return nil, errDVRows
	}
	if set, ok := s.sets[string(b)]; ok {
		return set, nil
	}
	set, ok := s.v.exactSet(q, s.env)
	if !ok {
		return nil, errDVRows
	}
	s.sets[string(b)] = set
	return set, nil
}

// column reads field's values of every document.
func (s *dvSrc) column(field string) (*dvCol, error) {
	if col := s.cols[field]; col != nil {
		return col, nil
	}
	if err := s.columns([]string{field}); err != nil {
		return nil, err
	}
	return s.cols[field], nil
}

// columns reads the fields' values of every document, in one pass over
// their doc values.
func (s *dvSrc) columns(fields []string) error {
	var dv []string // the fields read from doc values
	cols := make([]*dvCol, len(fields))
	for k, field := range fields {
		cols[k] = &dvCol{off: make([]int32, 1, len(s.nums)+1)}
		if field != "" && esHasDocValues(s.env.field(field)) && s.env.rt[field] == nil && s.env.runtime[field] == nil {
			dv = append(dv, field)
		}
	}
	var r *esDVReader
	if len(dv) > 0 {
		var err error
		if r, err = s.v.dvReader(dv); err != nil {
			return err
		}
	}
	for i, n := range s.nums {
		loaded := r != nil && r.load(n)
		if r != nil && r.err != nil {
			return r.err
		}
		j := 0 // the next field of dv
		for k, field := range fields {
			col := cols[k]
			ok := false
			if j < len(dv) && dv[j] == field {
				if loaded {
					col.vals, ok = r.values(j, col.vals)
				}
				j++
			}
			if !ok {
				col.vals = col.vals[:col.off[i]]
				if d := s.doc(i); d != nil {
					col.vals = append(col.vals, s.env.docValues(d, field)...)
				}
			}
			col.off = append(col.off, int32(len(col.vals)))
		}
	}
	if s.err != nil {
		return s.err
	}
	for k, field := range fields {
		s.cols[field] = cols[k]
	}
	return nil
}

// specFields lists the fields spec's aggregations read, each once.
func specFields(spec map[string]any, out []string) []string {
	for _, v := range spec {
		m, _ := v.(map[string]any)
		if m == nil || isPipelineAgg(m) {
			continue
		}
		for k, x := range m {
			body, _ := x.(map[string]any)
			if k == "aggs" || k == "aggregations" {
				out = specFields(body, out)
				continue
			}
			if f, ok := body["field"].(string); ok && f != "" && !slices.Contains(out, f) {
				out = append(out, f)
			}
		}
	}
	return out
}

// doc reads document i from its source (as of the view's PIT, if any);
// nil if it is gone.
func (s *dvSrc) doc(i int) *esDoc {
	if d, ok := s.docs[i]; ok {
		return d
	}
	var d *esDoc
	if ds := s.v.candDocs(s.sess, s.index, s.nums[i:i+1]); len(ds) == 1 {
		d = ds[0]
	}
	if s.v.err != nil {
		s.err = s.v.err
	}
	s.docs[i] = d
	return d
}

// exactScan answers a search that wants no hits (size 0) from the view
// alone, when bleve gives its query's matches exactly: their number,
// and their aggregations from doc values. False: evaluate it.
func exactScan(sess *Session, c *esCompiled, q *ESScanRPC, view *esIxView) (*ESScanResp, bool) {
	if view == nil || view.r == nil || q.Size != 0 || len(q.After) > 0 || q.DFS || q.Scroll ||
		len(q.Restrict) > 0 || len(q.Runtime) > 0 {
		return nil, false
	}
	var query any
	if len(q.Query) > 0 && decodeJSONNumber(q.Query, &query) != nil {
		return nil, false
	}
	c.env.ix = view
	set, ok := view.exactSet(query, c.env)
	if !ok {
		return nil, false
	}
	resp := &ESScanResp{Total: int64(len(set))}
	if len(q.Aggs) > 0 {
		var spec map[string]any
		if decodeJSONNumber(q.Aggs, &spec) != nil {
			return nil, false
		}
		rows := newDVRows(sess, view, c.env, q.Shard.Index, set)
		if err := rows.s.columns(specFields(spec, nil)); err != nil {
			return nil, false
		}
		ac := &aggCtx{now: q.Now}
		parts, err := ac.collect(spec, rows, nil)
		if err != nil {
			return nil, false // the documents' collection says why, or does it
		}
		if resp.Aggs, err = json.Marshal(parts); err != nil {
			return nil, false
		}
	}
	exactScans.Add(1)
	return resp, true
}

// exactScans counts the searches a shard answered from bleve alone.
var exactScans atomic.Int64
