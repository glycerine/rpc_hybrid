package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Partial aggregations (DETAILED_DESIGN §20.5).
//
// The bucket aggregations (terms, histograms, ranges, filters, missing)
// and the metrics (avg, sum, min, max, value_count, stats,
// extended_stats, cardinality, percentiles, percentile_ranks,
// median_absolute_deviation) run in two steps: collect, over documents,
// makes an aggPart (a bucket's key, its count and its sub-aggregations'
// parts; a metric's sums, extremes, HyperLogLog++ registers, t-digests);
// render makes the response from a part. Parts of the same aggregation
// over different documents merge (mergeParts), so each shard collects
// over its own matches and the coordinator merges the shards' parts and
// renders once: what crosses the network is the parts, not the
// documents. The coordinator alone also collects and renders, over the
// documents it has, the same code. Other aggregations (top_hits,
// scripts, composite, ...) take documents, as before.

// aggPart is one aggregation's partial result over some documents.
type aggPart struct {
	T string       `json:"t"`           // the aggregation's type
	B []*aggBucket `json:"b,omitempty"` // buckets, in the order first seen

	// numeric metrics: the values' number, sum, sum of squares, extremes
	N   int     `json:"n,omitempty"`
	Sum float64 `json:"s,omitempty"`
	Sq  float64 `json:"q,omitempty"`
	Min float64 `json:"lo,omitempty"` // with N > 0
	Max float64 `json:"hi,omitempty"`

	Count int       `json:"c,omitempty"` // value_count's values
	HLL   *hllWire  `json:"h,omitempty"` // cardinality
	TD    []*tdWire `json:"d,omitempty"` // percentiles: a t-digest per shard
	Xs    []float64 `json:"x,omitempty"` // the values (HDR percentiles, MAD)

	f *esField // the field, as the documents collected give it
}

// aggBucket is one bucket of a bucket aggregation's part.
type aggBucket struct {
	K string              `json:"k"`           // the key, as buckets are told apart
	V any                 `json:"v,omitempty"` // terms: the key's value
	N int                 `json:"n"`           // documents
	S map[string]*aggPart `json:"s,omitempty"` // sub-aggregations

	docs []aggDoc // its documents, when collected from documents
}

// partAggs are the aggregations collected as parts.
var partAggs = map[string]bool{
	"terms": true, "rare_terms": true, "histogram": true, "date_histogram": true, "auto_date_histogram": true,
	"range": true, "date_range": true, "filter": true, "filters": true, "missing": true,
	"avg": true, "sum": true, "min": true, "max": true, "value_count": true, "stats": true, "extended_stats": true,
	"cardinality": true, "percentiles": true, "percentile_ranks": true, "median_absolute_deviation": true,
}

// aggRows are the documents an aggregation collects, by position.
type aggRows interface {
	Len() int
	// valuesFn gives each document's values of an aggregation's field
	// (or script), with missing
	valuesFn(c *aggCtx, body map[string]any) (func(i int) []any, error)
	// matchFn tells whether each document matches a query (filterAgg:
	// a filter aggregation's, which may be a geo_bounding_box)
	matchFn(c *aggCtx, q any, filterAgg bool) (func(i int) bool, error)
	field(name string) *esField          // the field, as the first document having it has it
	fieldAt(i int, name string) *esField // the field, as document i has it
	index() string                       // the first document's index
	sub(idx []int) aggRows               // the documents at idx
	docs() []aggDoc                      // the documents (nil: not at hand)
}

// docRows: decoded documents.
type docRows []aggDoc

func (r docRows) Len() int { return len(r) }

func (r docRows) valuesFn(c *aggCtx, body map[string]any) (func(int) []any, error) {
	fn, _, err := c.valuesFn(body)
	if err != nil {
		return nil, err
	}
	return func(i int) []any { return fn(r[i]) }, nil
}

func (r docRows) matchFn(c *aggCtx, q any, filterAgg bool) (func(int) bool, error) {
	if filterAgg {
		qm, _ := q.(map[string]any)
		m, err := c.aggFilter(qm)
		if err != nil {
			return nil, err
		}
		return func(i int) bool { return m(r[i]) }, nil
	}
	cq, err := compileQuery(q)
	if err != nil {
		return nil, err
	}
	return func(i int) bool {
		ok, _ := cq.match(r[i].env, r[i].d)
		return ok
	}, nil
}

func (r docRows) field(name string) *esField          { return fieldOf(r, name) }
func (r docRows) fieldAt(i int, name string) *esField { return r[i].env.field(name) }
func (r docRows) docs() []aggDoc                      { return r }

func (r docRows) index() string {
	if len(r) == 0 {
		return ""
	}
	return r[0].d.index
}

func (r docRows) sub(idx []int) aggRows {
	out := make(docRows, len(idx))
	for k, i := range idx {
		out[k] = r[i]
	}
	return out
}

// aggParse splits one aggregation definition {type: body, aggs: {...},
// meta: {...}}.
func aggParse(name string, m map[string]any) (typ string, body, sub map[string]any, meta any, err error) {
	for k, v := range m {
		switch k {
		case "aggs", "aggregations":
			sub, _ = v.(map[string]any)
		case "meta":
			meta = v
		default:
			if typ != "" {
				return "", nil, nil, nil, esErr(400, "parsing_exception", "Found two aggregation type definitions in [%s]: [%s] and [%s]", name, typ, k)
			}
			typ = k
			body, _ = v.(map[string]any)
			if body == nil {
				body = map[string]any{}
			}
		}
	}
	if typ == "" {
		return "", nil, nil, nil, esErr(400, "parsing_exception", "Missing definition for aggregation [%s]", name)
	}
	return typ, body, sub, meta, nil
}

// aggSpecEntry is spec[name] as an aggregation definition.
func aggSpecEntry(spec map[string]any, name string) (map[string]any, error) {
	m, ok := spec[name].(map[string]any)
	if !ok {
		return nil, esErr(400, "parsing_exception", "Expected [START_OBJECT] under [%s], but got a [VALUE_STRING]", name)
	}
	return m, nil
}

// collect collects the part aggregations of spec over rows. ordered
// names the sub-aggregations the enclosing terms aggregation orders by
// (a percentiles digest the shard reads before the reduce).
func (c *aggCtx) collect(spec map[string]any, rows aggRows, ordered map[string]bool) (map[string]*aggPart, error) {
	out := map[string]*aggPart{}
	for name := range spec {
		m, err := aggSpecEntry(spec, name)
		if err != nil {
			return nil, err
		}
		if isPipelineAgg(m) {
			continue
		}
		typ, body, sub, _, err := aggParse(name, m)
		if err != nil {
			return nil, err
		}
		if !partAggs[typ] {
			continue
		}
		if ordered[name] && (typ == "percentiles" || typ == "percentile_ranks") {
			nb := map[string]any{shardQueriedKey: true}
			for k, v := range body {
				nb[k] = v
			}
			body = nb
		}
		p, err := c.collectOne(typ, body, sub, rows)
		if err != nil {
			return nil, err
		}
		out[name] = p
	}
	return out, nil
}

// render makes the response of spec's aggregations from their parts
// (parts absent: over no document); docs are the documents, for the
// aggregations collected from them alone.
func (c *aggCtx) render(spec map[string]any, parts map[string]*aggPart, docs []aggDoc) (map[string]any, error) {
	out := map[string]any{}
	for name := range spec {
		m, err := aggSpecEntry(spec, name)
		if err != nil {
			return nil, err
		}
		if isPipelineAgg(m) {
			continue // after the others: siblings here, parents in their bucket agg
		}
		typ, body, sub, meta, err := aggParse(name, m)
		if err != nil {
			return nil, err
		}
		var r map[string]any
		if partAggs[typ] {
			p := parts[name]
			if p == nil {
				p = &aggPart{T: typ}
			}
			if r, err = c.renderOne(typ, body, sub, p); err != nil {
				return nil, err
			}
			if r != nil && meta != nil {
				r["meta"] = meta
			}
		} else if r, err = c.agg(name, m, docs); err != nil {
			return nil, err
		}
		if r != nil {
			out[name] = r
		}
	}
	if err := c.siblingPipelines(spec, out); err != nil {
		return nil, err
	}
	return out, nil
}

// renderSub adds a bucket's sub-aggregations to bm (b nil: an empty
// bucket).
func (c *aggCtx) renderSub(bm map[string]any, sub map[string]any, b *aggBucket) (map[string]any, error) {
	if len(sub) == 0 {
		return bm, nil
	}
	var parts map[string]*aggPart
	var docs []aggDoc
	if b != nil {
		parts, docs = b.S, b.docs
	}
	r, err := c.render(sub, parts, docs)
	if err != nil {
		return nil, err
	}
	for k, v := range r {
		bm[k] = v
	}
	return bm, nil
}

// partField is an aggregation's field: as its documents had it, or as
// the coordinator's mappings have it.
func (c *aggCtx) partField(p *aggPart, field string) *esField {
	if p.f != nil {
		return p.f
	}
	if c.fieldDef != nil && field != "" {
		return c.fieldDef(field)
	}
	return nil
}

// bucket is p's bucket keyed k (nil: none).
func (p *aggPart) bucket(k string) *aggBucket {
	for _, b := range p.B {
		if b.K == k {
			return b
		}
	}
	return nil
}

func (b *aggBucket) count() int {
	if b == nil {
		return 0
	}
	return b.N
}

// buckets collects the buckets of rows grouped (in the order first
// seen), with their sub-aggregations.
func (c *aggCtx) buckets(p *aggPart, groups [][]int, sub map[string]any, rows aggRows, ordered map[string]bool) error {
	for g, b := range p.B {
		sr := rows.sub(groups[g])
		b.N = len(groups[g])
		b.docs = sr.docs()
		if len(sub) > 0 {
			s, err := c.collect(sub, sr, ordered)
			if err != nil {
				return err
			}
			b.S = s
		}
	}
	return nil
}

func (c *aggCtx) collectOne(typ string, body, sub map[string]any, rows aggRows) (*aggPart, error) {
	switch typ {
	case "terms", "rare_terms":
		return c.collectTerms(typ, body, sub, rows)
	case "histogram":
		return c.collectHistogram(body, sub, rows)
	case "date_histogram", "auto_date_histogram":
		return c.collectDateHistogram(typ, body, sub, rows)
	case "range", "date_range":
		return c.collectRange(typ, body, sub, rows)
	case "filter", "missing":
		var match func(int) bool
		if typ == "filter" {
			var err error
			if match, err = rows.matchFn(c, body, true); err != nil {
				return nil, err
			}
		} else {
			field, _ := body["field"].(string)
			fn, err := rows.valuesFn(c, map[string]any{"field": field})
			if err != nil {
				return nil, err
			}
			match = func(i int) bool { return len(fn(i)) == 0 }
		}
		var in []int
		for i := 0; i < rows.Len(); i++ {
			if match(i) {
				in = append(in, i)
			}
		}
		p := &aggPart{T: typ, B: []*aggBucket{{}}}
		return p, c.buckets(p, [][]int{in}, sub, rows, nil)
	case "filters":
		return c.collectFilters(body, sub, rows)
	}
	return c.collectMetric(typ, body, rows)
}

func (c *aggCtx) renderOne(typ string, body, sub map[string]any, p *aggPart) (map[string]any, error) {
	switch typ {
	case "terms":
		return c.renderTerms(body, sub, p)
	case "rare_terms":
		r, err := c.renderTerms(body, sub, p)
		if err != nil {
			return nil, err
		}
		delete(r, "sum_other_doc_count")
		delete(r, "doc_count_error_upper_bound")
		return r, nil
	case "histogram":
		return c.renderHistogram(body, sub, p)
	case "date_histogram", "auto_date_histogram":
		return c.renderDateHistogram(body, sub, p, typ == "auto_date_histogram")
	case "range", "date_range":
		return c.renderRange(typ, body, sub, p)
	case "filter", "missing":
		var b *aggBucket
		if len(p.B) > 0 {
			b = p.B[0]
		}
		return c.renderSub(map[string]any{"doc_count": b.count()}, sub, b)
	case "filters":
		return c.renderFilters(body, sub, p)
	}
	return c.renderMetric(typ, body, p)
}

// ---------------- terms ----------------

func (c *aggCtx) collectTerms(typ string, body, sub map[string]any, rows aggRows) (*aggPart, error) {
	field, _ := body["field"].(string)
	fn, err := rows.valuesFn(c, body)
	if err != nil {
		return nil, err
	}
	f := rows.field(field)
	if f != nil && isText(f) {
		return nil, esErr(400, "illegal_argument_exception", "Fielddata is disabled on [%s] in [%s]. Text fields are not optimised for operations that require per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead.", field, rows.index())
	}
	inc, exc := termFilter(body["include"]), termFilter(body["exclude"])
	if _, ok := body["include"]; ok && inc == nil {
		return nil, esErr(400, "illegal_argument_exception", "invalid [include] for terms aggregation")
	}
	p := &aggPart{T: typ, f: f}
	at := map[string]int{}
	var groups [][]int
	seen := map[string]bool{}
	for i := 0; i < rows.Len(); i++ {
		clear(seen)
		for _, v := range fn(i) {
			k := scalarString(v)
			if seen[k] || inc != nil && !inc(k) || exc != nil && exc(k) {
				continue
			}
			seen[k] = true
			g, ok := at[k]
			if !ok {
				g = len(p.B)
				at[k] = g
				p.B = append(p.B, &aggBucket{K: k, V: v})
				groups = append(groups, nil)
			}
			groups[g] = append(groups[g], i)
		}
	}
	return p, c.buckets(p, groups, sub, rows, termsOrderAggs(body))
}

// termsOrderAggs names the sub-aggregations a terms aggregation orders
// by.
func termsOrderAggs(body map[string]any) map[string]bool {
	orderAggs := map[string]bool{}
	for _, o := range asList(body["order"]) {
		if m, ok := o.(map[string]any); ok {
			for k := range m {
				orderAggs[pathHead(k)] = true
			}
		}
	}
	return orderAggs
}

func (c *aggCtx) renderTerms(body, sub map[string]any, p *aggPart) (map[string]any, error) {
	field, _ := body["field"].(string)
	f := c.partField(p, field)
	size := 10
	if v, ok := body["size"]; ok {
		size, _ = strconv.Atoi(scalarString(v))
	}
	minCount := 1
	if v, ok := body["min_doc_count"]; ok {
		minCount, _ = strconv.Atoi(scalarString(v))
	}
	type bk struct {
		g *aggBucket
		b map[string]any
	}
	var bs []bk
	for _, g := range p.B {
		if g.N < minCount {
			continue
		}
		b := map[string]any{"doc_count": g.N}
		keyOut(f, g.V, b)
		b, err := c.renderSub(b, sub, g)
		if err != nil {
			return nil, err
		}
		bs = append(bs, bk{g, b})
	}
	ord := bucketOrder(body["order"], f)
	sort.SliceStable(bs, func(i, j int) bool { return ord(bs[i].b, bs[j].b) })
	// OpenSearch's error bound for one shard: unbounded (-1) when the order
	// is neither by key nor by count descending and the shard queue filled.
	docCountErr := 0
	shardSize := int(float64(size)*1.5 + 10)
	if v, ok := body["shard_size"]; ok {
		f, _ := numVal(v)
		shardSize = int(f)
	}
	shardSize = max(shardSize, size)
	if kind := termsOrderKind(body["order"]); kind == "other" && len(p.B) > 0 && len(p.B) >= shardSize {
		docCountErr = -1
	}
	other := 0
	if len(bs) > size {
		for _, b := range bs[size:] {
			other += b.g.N
		}
		bs = bs[:size]
	}
	buckets := make([]any, 0, len(bs))
	for _, b := range bs {
		buckets = append(buckets, b.b)
	}
	if err := checkParentPipelines(sub, "terms", minCount); err != nil {
		return nil, err
	}
	buckets, err := c.parentPipelines(sub, buckets)
	if err != nil {
		return nil, err
	}
	return map[string]any{"doc_count_error_upper_bound": docCountErr, "sum_other_doc_count": other, "buckets": buckets}, nil
}

// ---------------- filters ----------------

// filtersOther keys the other bucket of a filters part.
const filtersOther = "\x00other"

func (c *aggCtx) collectFilters(body, sub map[string]any, rows aggRows) (*aggPart, error) {
	p := &aggPart{T: "filters"}
	var groups [][]int
	add := func(k string, q any) ([]int, error) {
		match, err := rows.matchFn(c, q, false)
		if err != nil {
			return nil, err
		}
		var in []int
		for i := 0; i < rows.Len(); i++ {
			if match(i) {
				in = append(in, i)
			}
		}
		p.B = append(p.B, &aggBucket{K: k})
		groups = append(groups, in)
		return in, nil
	}
	switch f := body["filters"].(type) {
	case map[string]any:
		matchedAny := make([]bool, rows.Len())
		for _, k := range sortedKeys(f) {
			in, err := add(k, f[k])
			if err != nil {
				return nil, err
			}
			for _, i := range in {
				matchedAny[i] = true
			}
		}
		if body["other_bucket"] == true || body["other_bucket_key"] != nil {
			var rest []int
			for i, m := range matchedAny {
				if !m {
					rest = append(rest, i)
				}
			}
			p.B = append(p.B, &aggBucket{K: filtersOther})
			groups = append(groups, rest)
		}
	case []any:
		for i, q := range f {
			if _, err := add(strconv.Itoa(i), q); err != nil {
				return nil, err
			}
		}
	default:
		return nil, esErr(400, "parsing_exception", "[filters] must be an object or array")
	}
	return p, c.buckets(p, groups, sub, rows, nil)
}

func (c *aggCtx) renderFilters(body, sub map[string]any, p *aggPart) (map[string]any, error) {
	bucketOf := func(k string) (map[string]any, error) {
		b := p.bucket(k)
		return c.renderSub(map[string]any{"doc_count": b.count()}, sub, b)
	}
	var res map[string]any
	if err := checkParentPipelines(sub, "filters", 0); err != nil {
		return nil, err
	}
	switch f := body["filters"].(type) {
	case map[string]any:
		buckets := map[string]any{}
		for k := range f {
			b, err := bucketOf(k)
			if err != nil {
				return nil, err
			}
			buckets[k] = b
		}
		// the parent pipelines see the keyed filters sorted by key, then
		// the other bucket
		order := sortedKeys(buckets)
		if body["other_bucket"] == true || body["other_bucket_key"] != nil {
			b, err := bucketOf(filtersOther)
			if err != nil {
				return nil, err
			}
			ok := orDefault(scalarString(body["other_bucket_key"]), "_other_")
			buckets[ok] = b
			order = append(order, ok)
		}
		var l []any
		for _, k := range order {
			b := buckets[k].(map[string]any)
			b["key"] = k
			l = append(l, b)
		}
		l, err := c.parentPipelines(sub, l)
		if err != nil {
			return nil, err
		}
		buckets = map[string]any{}
		for _, b := range l {
			bm := b.(map[string]any)
			buckets[bm["key"].(string)] = bm
			delete(bm, "key")
		}
		if body["keyed"] == false {
			var l []any
			for _, k := range sortedKeys(buckets) {
				b := buckets[k].(map[string]any)
				b["key"] = k
				l = append(l, b)
			}
			res = map[string]any{"buckets": l}
		} else {
			res = map[string]any{"buckets": buckets}
		}
	case []any:
		var l []any
		for i := range f {
			b, err := bucketOf(strconv.Itoa(i))
			if err != nil {
				return nil, err
			}
			l = append(l, b)
		}
		l, err := c.parentPipelines(sub, l)
		if err != nil {
			return nil, err
		}
		if l == nil {
			l = []any{}
		}
		res = map[string]any{"buckets": l}
	default:
		return nil, esErr(400, "parsing_exception", "[filters] must be an object or array")
	}
	return res, nil
}

// ---------------- histogram ----------------

func histogramParams(body map[string]any) (interval, offset float64, minCount int, err error) {
	interval, _ = numVal(body["interval"])
	if interval <= 0 {
		return 0, 0, 0, esErr(400, "illegal_argument_exception", "[interval] must be >0 for histogram aggregation [histogram]")
	}
	offset, _ = numVal(body["offset"])
	if v, ok := body["min_doc_count"]; ok {
		minCount, _ = strconv.Atoi(scalarString(v))
	}
	return interval, offset, minCount, nil
}

func (c *aggCtx) collectHistogram(body, sub map[string]any, rows aggRows) (*aggPart, error) {
	fn, err := rows.valuesFn(c, body)
	if err != nil {
		return nil, err
	}
	interval, offset, _, err := histogramParams(body)
	if err != nil {
		return nil, err
	}
	p := &aggPart{T: "histogram"}
	at := map[float64]int{}
	var groups [][]int
	seen := map[float64]bool{}
	for i := 0; i < rows.Len(); i++ {
		clear(seen)
		for _, v := range fn(i) {
			x, ok := numVal(v)
			if !ok {
				continue
			}
			k := math.Floor((x-offset)/interval)*interval + offset
			if seen[k] {
				continue
			}
			seen[k] = true
			g, ok := at[k]
			if !ok {
				g = len(p.B)
				at[k] = g
				p.B = append(p.B, &aggBucket{K: strconv.FormatFloat(k, 'g', -1, 64)})
				groups = append(groups, nil)
			}
			groups[g] = append(groups[g], i)
		}
	}
	return p, c.buckets(p, groups, sub, rows, nil)
}

func (c *aggCtx) renderHistogram(body, sub map[string]any, p *aggPart) (map[string]any, error) {
	interval, offset, minCount, err := histogramParams(body)
	if err != nil {
		return nil, err
	}
	groups := map[float64]*aggBucket{}
	var keys []float64
	for _, b := range p.B {
		k, _ := strconv.ParseFloat(b.K, 64)
		groups[k] = b
		keys = append(keys, k)
	}
	sort.Float64s(keys)
	if eb, ok := body["extended_bounds"].(map[string]any); ok && minCount == 0 {
		if lo, ok := numVal(eb["min"]); ok {
			keys = append([]float64{math.Floor((lo-offset)/interval)*interval + offset}, keys...)
		}
		if hi, ok := numVal(eb["max"]); ok {
			keys = append(keys, math.Floor((hi-offset)/interval)*interval+offset)
		}
		sort.Float64s(keys)
	}
	var buckets []any
	if len(keys) > 0 {
		if n := (keys[len(keys)-1]-keys[0])/interval + 1; n > float64(c.bucketLimit()) {
			return nil, tooManyBuckets(c.bucketLimit())
		}
		for k := keys[0]; k <= keys[len(keys)-1]+interval/2; k += interval {
			in := groups[k]
			n := in.count()
			if n < minCount || minCount > 0 && n == 0 {
				continue
			}
			b, err := c.renderSub(map[string]any{"key": k, "doc_count": n}, sub, in)
			if err != nil {
				return nil, err
			}
			buckets = append(buckets, b)
		}
	}
	if buckets == nil {
		buckets = []any{}
	}
	if err := checkParentPipelines(sub, "histogram", minCount); err != nil {
		return nil, err
	}
	c.histNext = func(k map[string]any) map[string]any {
		x, _ := numVal(k["key"])
		return map[string]any{"key": x + interval}
	}
	buckets, err = c.parentPipelines(sub, buckets)
	c.histNext = nil
	if err != nil {
		return nil, err
	}
	return map[string]any{"buckets": buckets}, nil
}

// ---------------- date_histogram ----------------

type dateHistParams struct {
	loc      *time.Location
	unit     byte
	fixed    time.Duration
	offset   time.Duration
	minCount int
}

func dateHistogramParams(body map[string]any, auto bool) (dateHistParams, error) {
	var h dateHistParams
	loc, err := esLocation(scalarString(body["time_zone"]))
	if err != nil {
		return h, esErr(400, "illegal_argument_exception", "%v", err)
	}
	h.loc = loc
	switch {
	case auto:
		h.unit = 'd'
	case body["calendar_interval"] != nil:
		h.unit, _, err = parseInterval(scalarString(body["calendar_interval"]), true)
	case body["fixed_interval"] != nil:
		_, h.fixed, err = parseInterval(scalarString(body["fixed_interval"]), false)
	case body["interval"] != nil:
		s := scalarString(body["interval"])
		if h.unit, _, err = parseInterval(s, true); err != nil {
			_, h.fixed, err = parseInterval(s, false)
		}
	default:
		return h, esErr(400, "illegal_argument_exception", "Invalid interval specified, must be non-null and non-empty")
	}
	if err != nil {
		return h, esErr(400, "illegal_argument_exception", "%v", err)
	}
	if o := scalarString(body["offset"]); o != "" {
		neg := strings.HasPrefix(o, "-")
		d, _ := parseESDuration(strings.TrimLeft(o, "+-"))
		if neg {
			d = -d
		}
		h.offset = d
	}
	if v, ok := body["min_doc_count"]; ok {
		h.minCount, _ = strconv.Atoi(scalarString(v))
	}
	return h, nil
}

func (c *aggCtx) collectDateHistogram(typ string, body, sub map[string]any, rows aggRows) (*aggPart, error) {
	field, _ := body["field"].(string)
	fn, err := rows.valuesFn(c, body)
	if err != nil {
		return nil, err
	}
	h, err := dateHistogramParams(body, typ == "auto_date_histogram")
	if err != nil {
		return nil, err
	}
	p := &aggPart{T: typ, f: rows.field(field)}
	at := map[int64]int{}
	var groups [][]int
	seen := map[int64]bool{}
	for i := 0; i < rows.Len(); i++ {
		clear(seen)
		for _, v := range fn(i) {
			x, ok := numVal(v)
			if !ok {
				continue
			}
			k := bucketKey(int64(x), h.unit, h.fixed, h.offset, h.loc)
			if seen[k] {
				continue
			}
			seen[k] = true
			g, ok := at[k]
			if !ok {
				g = len(p.B)
				at[k] = g
				p.B = append(p.B, &aggBucket{K: strconv.FormatInt(k, 10)})
				groups = append(groups, nil)
			}
			groups[g] = append(groups[g], i)
		}
	}
	return p, c.buckets(p, groups, sub, rows, nil)
}

func (c *aggCtx) renderDateHistogram(body, sub map[string]any, p *aggPart, auto bool) (map[string]any, error) {
	field, _ := body["field"].(string)
	h, err := dateHistogramParams(body, auto)
	if err != nil {
		return nil, err
	}
	unit, fixed, offset, loc, minCount := h.unit, h.fixed, h.offset, h.loc, h.minCount
	format := scalarString(body["format"])
	if format == "" {
		if f := c.partField(p, field); f != nil {
			format = f.Format
		}
	}
	groups := map[int64]*aggBucket{}
	var keys []int64
	for _, b := range p.B {
		k, _ := strconv.ParseInt(b.K, 10, 64)
		groups[k] = b
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	lo, hi := int64(0), int64(0)
	have := len(keys) > 0
	if have {
		lo, hi = keys[0], keys[len(keys)-1]
	}
	if eb, ok := body["extended_bounds"].(map[string]any); ok && minCount == 0 {
		bound := func(v any, up bool) (int64, bool) {
			if v == nil {
				return 0, false
			}
			if s, ok := v.(string); ok {
				ms, err := dateMath(s, c.now, format, loc, up)
				return ms, err == nil
			}
			ms, ok := toEpochMillis(v, "")
			return ms, ok
		}
		if x, ok := bound(eb["min"], false); ok {
			x = bucketKey(x, unit, fixed, offset, loc)
			if !have || x < lo {
				lo = x
			}
			if !have {
				hi = x
			}
			have = true
		}
		if x, ok := bound(eb["max"], true); ok {
			x = bucketKey(x, unit, fixed, offset, loc)
			if x > hi {
				hi = x
			}
			have = true
		}
	}
	if hb, ok := body["hard_bounds"].(map[string]any); ok {
		if x, ok := toEpochMillis(hb["min"], ""); ok && lo < x {
			lo = bucketKey(x, unit, fixed, offset, loc)
		}
		if x, ok := toEpochMillis(hb["max"], ""); ok && hi > x {
			hi = bucketKey(x, unit, fixed, offset, loc)
		}
	}
	var buckets []any
	if have {
		limit := c.bucketLimit()
		for k, n := lo, 0; k <= hi; k, n = nextBucket(k, unit, fixed, loc), n+1 {
			if n >= limit {
				return nil, tooManyBuckets(limit)
			}
			in := groups[k]
			if minCount > 0 && in.count() < minCount {
				continue
			}
			b := map[string]any{"key_as_string": formatDateAs(k, format, loc), "key": k, "doc_count": in.count()}
			b, err := c.renderSub(b, sub, in)
			if err != nil {
				return nil, err
			}
			buckets = append(buckets, b)
		}
	}
	if buckets == nil {
		buckets = []any{}
	}
	if order, ok := body["order"]; ok {
		less := bucketOrder(order, &esField{Type: "date"})
		sort.SliceStable(buckets, func(i, j int) bool { return less(buckets[i].(map[string]any), buckets[j].(map[string]any)) })
	}
	parent := "date_histogram"
	if auto {
		parent = "auto_date_histogram"
	}
	if err := checkParentPipelines(sub, parent, minCount); err != nil {
		return nil, err
	}
	c.histNext = func(k map[string]any) map[string]any {
		x, _ := metricF(k["key"])
		n := nextBucket(int64(x), unit, fixed, loc)
		return map[string]any{"key": n, "key_as_string": formatDateAs(n, format, loc)}
	}
	buckets, err = c.parentPipelines(sub, buckets)
	c.histNext = nil
	if err != nil {
		return nil, err
	}
	out := map[string]any{"buckets": buckets}
	if auto {
		out["interval"] = "1d"
	}
	if body["keyed"] == true {
		km := map[string]any{}
		for _, b := range buckets {
			bm := b.(map[string]any)
			km[bm["key_as_string"].(string)] = bm
		}
		out["buckets"] = km
	}
	return out, nil
}

// ---------------- range, date_range ----------------

type aggRange struct {
	rm       map[string]any
	from, to float64
	hf, ht   bool
}

// rangesOf is a range aggregation's ranges, sorted as OpenSearch sorts
// them (AbstractRangeBuilder: by from, then to).
func (c *aggCtx) rangesOf(typ string, body map[string]any) ([]aggRange, *time.Location, string, error) {
	format := scalarString(body["format"])
	loc, err := esLocation(scalarString(body["time_zone"]))
	if err != nil {
		return nil, nil, "", esErr(400, "illegal_argument_exception", "%v", err)
	}
	conv := func(v any) (float64, bool) {
		if v == nil {
			return 0, false
		}
		if typ == "date_range" {
			if s, ok := v.(string); ok {
				ms, err := dateMath(s, c.now, format, loc, false)
				return float64(ms), err == nil
			}
		}
		return numVal(v)
	}
	var rs []aggRange
	for _, r := range asList(body["ranges"]) {
		rm, _ := r.(map[string]any)
		from, hasFrom := conv(rm["from"])
		to, hasTo := conv(rm["to"])
		rs = append(rs, aggRange{rm, from, to, hasFrom, hasTo})
	}
	sort.SliceStable(rs, func(i, j int) bool {
		fi, fj, ti, tj := math.Inf(-1), math.Inf(-1), math.Inf(1), math.Inf(1)
		if rs[i].hf {
			fi = rs[i].from
		}
		if rs[j].hf {
			fj = rs[j].from
		}
		if rs[i].ht {
			ti = rs[i].to
		}
		if rs[j].ht {
			tj = rs[j].to
		}
		if fi != fj {
			return fi < fj
		}
		return ti < tj
	})
	return rs, loc, format, nil
}

func (c *aggCtx) collectRange(typ string, body, sub map[string]any, rows aggRows) (*aggPart, error) {
	fn, err := rows.valuesFn(c, body)
	if err != nil {
		return nil, err
	}
	rs, _, _, err := c.rangesOf(typ, body)
	if err != nil {
		return nil, err
	}
	p := &aggPart{T: typ}
	groups := make([][]int, len(rs))
	for ri := range rs {
		p.B = append(p.B, &aggBucket{K: strconv.Itoa(ri)})
	}
	for i := 0; i < rows.Len(); i++ {
		vals := fn(i)
		for ri, r := range rs {
			for _, v := range vals {
				x, ok := numVal(v)
				if ok && (!r.hf || x >= r.from) && (!r.ht || x < r.to) {
					groups[ri] = append(groups[ri], i)
					break
				}
			}
		}
	}
	return p, c.buckets(p, groups, sub, rows, nil)
}

func (c *aggCtx) renderRange(typ string, body, sub map[string]any, p *aggPart) (map[string]any, error) {
	rs, loc, format, err := c.rangesOf(typ, body)
	if err != nil {
		return nil, err
	}
	keyed := body["keyed"] == true
	var buckets []any
	for ri, r := range rs {
		rm, from, hasFrom, to, hasTo := r.rm, r.from, r.hf, r.to, r.ht
		in := p.bucket(strconv.Itoa(ri))
		b := map[string]any{"doc_count": in.count()}
		fs, ts := "*", "*"
		render := func(x float64) string {
			if typ == "date_range" {
				return formatDateAs(int64(x), format, loc)
			}
			return strconv.FormatFloat(x, 'f', 1, 64)
		}
		if hasFrom {
			b["from"] = from
			fs = render(from)
			if typ == "date_range" {
				b["from_as_string"] = fs
			}
		}
		if hasTo {
			b["to"] = to
			ts = render(to)
			if typ == "date_range" {
				b["to_as_string"] = ts
			}
		}
		key := fs + "-" + ts
		if k, ok := rm["key"].(string); ok {
			key = k
		}
		b["key"] = key
		b, err := c.renderSub(b, sub, in)
		if err != nil {
			return nil, err
		}
		buckets = append(buckets, b)
	}
	return c.rangeOut(sub, buckets, keyed)
}

// ---------------- metrics ----------------

func tdigestCompression(body map[string]any) float64 {
	compression := 100.0
	if td, ok := body["tdigest"].(map[string]any); ok {
		if v, ok := numVal(td["compression"]); ok {
			compression = v
		}
	}
	return compression
}

func (c *aggCtx) collectMetric(typ string, body map[string]any, rows aggRows) (*aggPart, error) {
	fn, err := rows.valuesFn(c, body)
	if err != nil {
		return nil, err
	}
	field, _ := body["field"].(string)
	f := rows.field(field)
	p := &aggPart{T: typ, f: f}
	switch typ {
	case "cardinality":
		// HyperLogLog++, as OpenSearch counts (os_aggs_hll.go)
		prec, err := cardinalityPrecision(body)
		if err != nil {
			return nil, err
		}
		h := newHLLPP(prec)
		_, isScript := body["script"]
		for i := 0; i < rows.Len(); i++ {
			var df *esField
			if !isScript {
				df = rows.fieldAt(i, field)
			}
			for _, v := range fn(i) {
				if x, ok := hllHash(df, v); ok {
					h.collect(x)
				}
			}
		}
		p.HLL = h.wire()
		return p, nil
	case "value_count":
		for i := 0; i < rows.Len(); i++ {
			p.Count += len(fn(i))
		}
		return p, nil
	}
	var xs []float64
	for i := 0; i < rows.Len(); i++ {
		for _, v := range fn(i) {
			if x, ok := numVal(v); ok {
				xs = append(xs, fieldNum(f, x))
			}
		}
	}
	p.N = len(xs)
	switch typ {
	case "percentiles", "percentile_ranks":
		if body["hdr"] != nil {
			p.Xs = xs // HdrHistogram's DoubleHistogram (os_aggs_hdr.go)
			return p, nil
		}
		// OpenSearch's t-digest (os_aggs_tdigest.go): the shard's digest
		td := newTDigest(tdigestCompression(body))
		for _, x := range xs {
			td.add(x, 1)
		}
		if body[shardQueriedKey] == true {
			td.mergeNewValues(false, td.compression)
		}
		td.compress()
		p.TD = []*tdWire{td.wire()}
		return p, nil
	case "median_absolute_deviation":
		p.Xs = xs
		return p, nil
	}
	sum, sq, mn, mx := 0.0, 0.0, math.Inf(1), math.Inf(-1)
	for _, x := range xs {
		sum += x
		sq += x * x
		mn = math.Min(mn, x)
		mx = math.Max(mx, x)
	}
	p.Sum, p.Sq = sum, sq
	if p.N > 0 {
		p.Min, p.Max = mn, mx
	}
	return p, nil
}

func (c *aggCtx) renderMetric(typ string, body map[string]any, p *aggPart) (map[string]any, error) {
	field, _ := body["field"].(string)
	f := c.partField(p, field)
	switch typ {
	case "cardinality":
		prec, err := cardinalityPrecision(body)
		if err != nil {
			return nil, err
		}
		h := newHLLPP(prec)
		if p.HLL != nil {
			h = p.HLL.hll()
		}
		return map[string]any{"value": h.cardinality()}, nil
	case "value_count":
		return map[string]any{"value": p.Count}, nil
	}
	asStr := func(x float64) string {
		if isDateField(f) {
			return formatDateAs(int64(x), scalarString(body["format"]), time.UTC)
		}
		return ""
	}
	put := func(m map[string]any, k string, x float64, ok bool) {
		if !ok {
			m[k] = nil
			return
		}
		m[k] = x
		if s := asStr(x); s != "" {
			m[k+"_as_string"] = s
		}
	}
	n := p.N
	sum, mn, mx := p.Sum, math.Inf(1), math.Inf(-1)
	if n > 0 {
		mn, mx = p.Min, p.Max
	}
	out := map[string]any{}
	switch typ {
	case "avg":
		put(out, "value", sum/float64(max(n, 1)), n > 0)
	case "sum":
		out["value"] = sum
	case "min":
		put(out, "value", mn, n > 0)
	case "max":
		put(out, "value", mx, n > 0)
	case "stats", "extended_stats":
		out["count"] = n
		put(out, "min", mn, n > 0)
		put(out, "max", mx, n > 0)
		put(out, "avg", sum/float64(max(n, 1)), n > 0)
		out["sum"] = sum
		if typ == "extended_stats" {
			sigma := 2.0
			if v, ok := body["sigma"]; ok {
				sigma, _ = numVal(v)
				if sigma < 0 {
					return nil, esErr(400, "illegal_argument_exception", "[sigma] must be greater than or equal to 0. Found [%v] in [extended_stats]", sigma)
				}
			}
			extendedStatsOut(out, n, sum, p.Sq, sigma)
		}
	case "percentiles", "percentile_ranks":
		compression := tdigestCompression(body)
		// or HdrHistogram's DoubleHistogram (os_aggs_hdr.go)
		hdr, err := hdrPercentiles(typ, body, p.Xs)
		if err != nil {
			return nil, err
		}
		pctKey, pctList := "percents", []float64{1, 5, 25, 50, 75, 95, 99}
		if typ == "percentile_ranks" {
			pctKey, pctList = "values", nil
			if _, ok := body["values"].([]any); !ok {
				return nil, esErr(400, "illegal_argument_exception", "[values] must not be null: [percentile_ranks]")
			}
		}
		if l, ok := body[pctKey].([]any); ok {
			pctList = nil
			for _, p := range l {
				x, _ := numVal(p)
				pctList = append(pctList, x)
			}
		}
		sort.Float64s(pctList)
		var td *tDigest
		if hdr == nil {
			// the shards' digests, reduced
			td = newTDigest(compression)
			for _, w := range p.TD {
				td.addDigest(w.digest(compression))
			}
		} else {
			for _, p := range pctList {
				if _, err := hdr(p); err != nil {
					return nil, err
				}
			}
		}
		value := func(p float64) any {
			if n == 0 {
				return nil
			}
			if hdr != nil {
				v, _ := hdr(p)
				return v
			}
			var r float64
			if typ == "percentiles" {
				r = td.quantile(p / 100)
			} else {
				r = math.Max(0, math.Min(1, td.cdf(p))) * 100
			}
			if math.IsNaN(r) {
				return nil
			}
			return r
		}
		if body["keyed"] == false {
			l := []any{}
			for _, p := range pctList {
				e := map[string]any{"key": p, "value": value(p)}
				if s := asStr(p); s != "" && typ == "percentile_ranks" {
					e["key_as_string"] = s
				}
				if v, ok := e["value"].(float64); ok && typ == "percentiles" {
					if s := asStr(v); s != "" {
						e["value_as_string"] = s
					}
				}
				l = append(l, e)
			}
			out["values"] = l
		} else {
			vals := map[string]any{}
			for _, p := range pctList {
				k := javaDouble(p)
				vals[k] = value(p)
				if v, ok := vals[k].(float64); ok && typ == "percentiles" {
					if s := asStr(v); s != "" {
						vals[k+"_as_string"] = s
					}
				}
			}
			out["values"] = vals
		}
	case "median_absolute_deviation":
		if len(p.Xs) == 0 {
			out["value"] = nil
			break
		}
		xs := append([]float64(nil), p.Xs...)
		sort.Float64s(xs)
		med := percentile(xs, 50)
		var dev []float64
		for _, x := range xs {
			dev = append(dev, math.Abs(x-med))
		}
		sort.Float64s(dev)
		out["value"] = percentile(dev, 50)
	}
	return out, nil
}

// ---------------- merging ----------------

// mergeParts merges src's parts into dst's (src's documents after
// dst's).
func mergeParts(dst, src map[string]*aggPart) {
	for name, s := range src {
		if d := dst[name]; d != nil {
			d.merge(s)
		} else {
			dst[name] = s
		}
	}
}

func (p *aggPart) merge(o *aggPart) {
	if o.N > 0 {
		if p.N == 0 {
			p.Min, p.Max = o.Min, o.Max
		} else {
			p.Min, p.Max = math.Min(p.Min, o.Min), math.Max(p.Max, o.Max)
		}
	}
	p.N += o.N
	p.Sum += o.Sum
	p.Sq += o.Sq
	p.Count += o.Count
	p.Xs = append(p.Xs, o.Xs...)
	p.TD = append(p.TD, o.TD...)
	if o.HLL != nil {
		if p.HLL == nil {
			p.HLL = o.HLL
		} else {
			h := p.HLL.hll()
			h.merge(o.HLL.hll())
			p.HLL = h.wire()
		}
	}
	if len(o.B) > 0 {
		at := make(map[string]*aggBucket, len(p.B))
		for _, b := range p.B {
			at[b.K] = b
		}
		for _, b := range o.B {
			if have := at[b.K]; have != nil {
				have.N += b.N
				if have.S == nil {
					have.S = b.S
				} else {
					mergeParts(have.S, b.S)
				}
				continue
			}
			p.B = append(p.B, b)
			at[b.K] = b
		}
	}
}

// ---------------- wire forms ----------------

// hllWire is a HyperLogLog++ sketch: its precision, and its encoded
// hashes (linear counting) or its registers.
type hllWire struct {
	P    int     `json:"p"`
	LC   []int32 `json:"l,omitempty"`
	Regs []byte  `json:"r,omitempty"`
}

func (h *hllpp) wire() *hllWire {
	w := &hllWire{P: h.p, Regs: h.regs}
	if h.regs == nil {
		w.LC = make([]int32, 0, len(h.lc))
		for e := range h.lc {
			w.LC = append(w.LC, e)
		}
		sort.Slice(w.LC, func(i, j int) bool { return w.LC[i] < w.LC[j] })
	}
	return w
}

func (w *hllWire) hll() *hllpp {
	h := newHLLPP(w.P)
	if w.Regs != nil {
		h.lc = nil
		h.regs = append([]byte(nil), w.Regs...)
		return h
	}
	for _, e := range w.LC {
		h.lc[e] = struct{}{}
	}
	return h
}

// merge is HyperLogLogPlusPlus.merge: o's hashes or registers added to h.
func (h *hllpp) merge(o *hllpp) {
	if o.regs != nil {
		if h.regs == nil {
			h.upgradeToHll()
		}
		for i, r := range o.regs {
			h.addRunLen(i, int(r))
		}
		return
	}
	for e := range o.lc {
		if h.regs != nil {
			h.addRunLen(hllDecodeIndex(e, h.p), hllDecodeRunLen(e, h.p))
			continue
		}
		h.lc[e] = struct{}{}
		if len(h.lc) > h.lcThreshold {
			h.upgradeToHll()
		}
	}
}

// tdWire is a compressed t-digest: its centroids and the state merging
// it again reads.
type tdWire struct {
	Mean   []float64 `json:"m,omitempty"`
	Weight []float64 `json:"w,omitempty"`
	Total  float64   `json:"t,omitempty"`
	Min    float64   `json:"lo,omitempty"`
	Max    float64   `json:"hi,omitempty"`
	Merges int       `json:"n,omitempty"`
}

func (t *tDigest) wire() *tdWire {
	w := &tdWire{Mean: t.mean, Weight: t.weight, Total: t.totalWeight, Merges: t.mergeCount}
	if t.totalWeight > 0 {
		w.Min, w.Max = t.min, t.max
	}
	return w
}

func (w *tdWire) digest(compression float64) *tDigest {
	t := newTDigest(compression)
	t.mean = append([]float64(nil), w.Mean...)
	t.weight = append([]float64(nil), w.Weight...)
	t.totalWeight, t.mergeCount = w.Total, w.Merges
	if w.Total > 0 {
		t.min, t.max = w.Min, w.Max
	}
	return t
}
