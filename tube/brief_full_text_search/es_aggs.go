package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"encoding/json"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Aggregations, computed exactly over every matching document: by the
// shards, as partial results the coordinator merges (es_aggs_part.go),
// or at the coordinator (DETAILED_DESIGN §20.5).

type aggDoc struct {
	d      *esDoc
	env    *esEnv
	parent *aggDoc // nested: the enclosing doc
}

type aggCtx struct {
	now     int64
	all     func() ([]aggDoc, error) // every doc of the search's targets
	allDocs []aggDoc                 // all's result, once asked for
	// orderedBy names the sub-aggs the enclosing terms agg orders by, for
	// the next aggs call (OpenSearch reads them on the shard).
	orderedBy map[string]bool
	// histNext is, while a histogram runs its parent pipelines, the key
	// fields of the bucket after the one with key fields k (moving_avg's
	// predictions).
	histNext func(k map[string]any) map[string]any
	// fieldDef, rendering shards' parts, is a field as the search's
	// mappings have it
	fieldDef func(field string) *esField
	// maxBuckets is search.max_buckets, where the search's coordinator
	// renders; 0 elsewhere (a histogram then refuses past
	// aggSafetyBuckets)
	maxBuckets int
}

func runAggs(spec map[string]any, docs []aggDoc, now int64, all func() ([]aggDoc, error), maxBuckets int) (map[string]any, error) {
	c := &aggCtx{now: now, all: all, maxBuckets: maxBuckets}
	return c.aggs(spec, docs)
}

func (c *aggCtx) aggs(spec map[string]any, docs []aggDoc) (map[string]any, error) {
	ordered := c.orderedBy
	c.orderedBy = nil
	parts, err := c.collect(spec, docRows(docs), ordered)
	if err != nil {
		return nil, err
	}
	return c.render(spec, parts, docs)
}

// agg evaluates one aggregation definition {type: body, aggs: {...}, meta: {...}}.
func (c *aggCtx) agg(name string, m map[string]any, docs []aggDoc) (map[string]any, error) {
	typ, body, sub, meta, err := aggParse(name, m)
	if err != nil {
		return nil, err
	}
	r, err := c.aggOf(typ, body, sub, docs)
	if err != nil {
		return nil, err
	}
	if r != nil && meta != nil {
		r["meta"] = meta
	}
	return r, nil
}

// withSub adds sub-aggregations of a bucket's docs to b.
func (c *aggCtx) withSub(b map[string]any, sub map[string]any, docs []aggDoc) (map[string]any, error) {
	if len(sub) == 0 {
		return b, nil
	}
	r, err := c.aggs(sub, docs)
	if err != nil {
		return nil, err
	}
	for k, v := range r {
		b[k] = v
	}
	return b, nil
}

// values returns a doc's values for the agg's field/script, with missing.
func (c *aggCtx) valuesFn(body map[string]any) (func(ad aggDoc) []any, *esField, error) {
	field, _ := body["field"].(string)
	var script docScript
	if s, ok := body["script"]; ok {
		f, err := compileDocScript(s)
		if err != nil {
			// the expression subset OSD's scripted fields use (os_aggs_script.go)
			g, gerr := aggDocScript(s)
			if gerr != nil {
				return nil, nil, err
			}
			f, err = g, nil
		}
		script = f
		if vt := scalarString(body["value_type"]); vt == "float" || vt == "double" {
			inner := script
			script = func(e *esEnv, d *esDoc) []any {
				vals := inner(e, d)
				for i, v := range vals {
					if x, ok := numVal(v); ok {
						vals[i] = x
					}
				}
				return vals
			}
		}
	}
	missing, hasMissing := body["missing"]
	var fieldDef *esField
	fn := func(ad aggDoc) []any {
		var vals []any
		switch {
		case script != nil:
			vals = script(ad.env, ad.d)
		case field != "":
			vals = ad.env.docValues(ad.d, field)
		}
		if len(vals) == 0 && hasMissing {
			f := ad.env.field(field)
			if cv, ok := queryValue(f, missing, c.now); ok {
				return []any{cv}
			}
			return []any{missing}
		}
		return vals
	}
	return fn, fieldDef, nil
}

func fieldOf(docs []aggDoc, field string) *esField {
	for _, d := range docs {
		if f := d.env.field(field); f != nil {
			return f
		}
	}
	return nil
}

func numVal(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil
	}
	return 0, false
}

func isDateField(f *esField) bool { return f != nil && (f.Type == "date" || f.Type == "date_nanos") }

// keyOut renders a bucket key per field type (terms keys).
func keyOut(f *esField, v any, b map[string]any) {
	switch {
	case isDateField(f):
		ms, _ := numVal(v)
		b["key"] = int64(ms)
		b["key_as_string"] = formatESDate(int64(ms), time.UTC)
	case f != nil && f.Type == "boolean":
		if v == true {
			b["key"], b["key_as_string"] = 1, "true"
		} else {
			b["key"], b["key_as_string"] = 0, "false"
		}
	case isNumeric(f):
		x, _ := numVal(v)
		if x == math.Trunc(x) && f.Type != "double" && f.Type != "float" && f.Type != "half_float" && f.Type != "scaled_float" {
			b["key"] = int64(x)
		} else {
			b["key"] = x
		}
	default:
		b["key"] = v
	}
}

func (c *aggCtx) aggOf(typ string, body, sub map[string]any, docs []aggDoc) (map[string]any, error) {
	switch typ {
	case "multi_terms":
		return c.multiTerms(body, sub, docs)
	case "significant_terms", "significant_text":
		return c.significantTerms(body, sub, docs)
	case "ip_range":
		return c.ipRange(body, sub, docs)
	case "geohash_grid", "geotile_grid":
		return c.geoGrid(typ, body, sub, docs)
	case "geo_centroid", "geo_bounds":
		return c.geoMetric(typ, body, docs)
	case "weighted_avg":
		vf, _ := body["value"].(map[string]any)
		wf, _ := body["weight"].(map[string]any)
		vfn, _, err := c.valuesFn(vf)
		if err != nil {
			return nil, err
		}
		wfn, _, err := c.valuesFn(wf)
		if err != nil {
			return nil, err
		}
		s, w := 0.0, 0.0
		for _, d := range docs {
			vs, ws := vfn(d), wfn(d)
			if len(vs) == 0 || len(ws) == 0 {
				continue
			}
			x, _ := numVal(vs[0])
			y, _ := numVal(ws[0])
			s += x * y
			w += y
		}
		if w == 0 {
			return map[string]any{"value": nil}, nil
		}
		return map[string]any{"value": s / w}, nil
	case "top_hits":
		return c.topHits(body, docs)
	case "top_metrics":
		return c.topMetrics(body, docs)
	case "global":
		all := docs
		if c.all != nil {
			var err error
			if all, err = c.all(); err != nil {
				return nil, err
			}
		}
		return c.withSub(map[string]any{"doc_count": len(all)}, sub, all)
	case "sampler", "diversified_sampler", "random_sampler":
		b := map[string]any{"doc_count": len(docs)}
		if typ == "random_sampler" {
			b["seed"] = 0
			b["probability"] = 1.0
		}
		return c.withSub(b, sub, docs)
	case "nested":
		path, _ := body["path"].(string)
		var in []aggDoc
		for i := range docs {
			d := docs[i]
			for _, obj := range fieldValues(d.d.src, path) {
				om, ok := obj.(map[string]any)
				if !ok {
					continue
				}
				s := map[string]any{}
				setPath(s, path, om)
				p := d
				in = append(in, aggDoc{d: &esDoc{index: d.d.index, rec: d.d.rec, src: s, ord: d.d.ord}, env: d.env, parent: &p})
			}
		}
		return c.withSub(map[string]any{"doc_count": len(in)}, sub, in)
	case "reverse_nested":
		seen := map[*DocRec]bool{}
		var in []aggDoc
		for _, d := range docs {
			p := d
			if d.parent != nil {
				p = *d.parent
			}
			if !seen[p.d.rec] {
				seen[p.d.rec] = true
				in = append(in, p)
			}
		}
		return c.withSub(map[string]any{"doc_count": len(in)}, sub, in)
	case "composite":
		return c.composite(body, sub, docs)
	case "bucket_sort", "bucket_selector", "bucket_script", "cumulative_sum", "derivative", "max_bucket", "min_bucket",
		"avg_bucket", "sum_bucket", "stats_bucket", "moving_fn", "serial_diff", "percentiles_bucket",
		"moving_avg", "extended_stats_bucket":
		return nil, nil // pipeline aggregations: run by aggs and the bucket aggs (os_aggs_pipeline.go)
	}
	// (cumulative_cardinality too: an x-pack pipeline OpenSearch lacks)
	return nil, causedBy(esErr(400, "parsing_exception", "Unknown aggregation type [%s]", typ).with("line", 1).with("col", 1),
		esErr(400, "named_object_not_found_exception", "[1:1] unknown field [%s]", typ))
}

type bucketAcc struct {
	key  any
	docs []aggDoc
}

// termsOrderKind classifies a terms order: "key", "count_desc" (the
// default) or "other".
func termsOrderKind(v any) string {
	kind := ""
	for _, o := range asList(v) {
		m, _ := o.(map[string]any)
		for k, d := range m {
			switch {
			case k == "_key" || k == "_term":
				if kind == "" {
					kind = "key"
				}
			case k == "_count" && scalarString(d) != "asc":
				if kind == "" {
					kind = "count_desc"
				}
			default:
				if kind == "" {
					kind = "other"
				}
			}
		}
	}
	if kind == "" {
		return "count_desc"
	}
	return kind
}

// termFilter compiles include/exclude: a regexp string or a list of terms.
func termFilter(v any) func(string) bool {
	switch x := v.(type) {
	case string:
		re, err := regexp.Compile("^(?:" + luceneRegexp(x) + ")$")
		if err != nil {
			return nil
		}
		return re.MatchString
	case []any:
		set := map[string]bool{}
		for _, e := range x {
			set[scalarString(e)] = true
		}
		return func(s string) bool { return set[s] }
	}
	return nil
}

// bucketOrder returns a less function for buckets per "order" (default
// _count desc then _key asc).
func bucketOrder(v any, f *esField) func(a, b map[string]any) bool {
	type crit struct {
		key  string
		desc bool
	}
	var cs []crit
	for _, o := range asList(v) {
		if m, ok := o.(map[string]any); ok {
			for k, d := range m {
				cs = append(cs, crit{k, scalarString(d) == "desc"})
			}
		}
	}
	if len(cs) == 0 {
		cs = []crit{{"_count", true}}
	}
	cs = append(cs, crit{"_key", false})
	val := func(b map[string]any, k string) any {
		switch k {
		case "_count":
			return float64(b["doc_count"].(int))
		case "_key", "_term":
			if f != nil && f.Type == "ip" {
				return ipSortKey(scalarString(b["key"]))
			}
			if ks, ok := b["key_as_string"]; ok && !isNumeric(f) {
				return ks
			}
			return normSortVal(toF(b["key"]))
		}
		// a sub-agg: "m", "m.prop", "m.99", "single>m" (os_aggs_pipeline.go)
		if x, ok := resolveBucketPath(b, k); ok && !math.IsNaN(x) {
			return x
		}
		return nil
	}
	return func(a, b map[string]any) bool {
		for _, cr := range cs {
			x, y := val(a, cr.key), val(b, cr.key)
			cmp := cmpSortVal(normSortVal(x), normSortVal(y))
			if x == nil && y != nil {
				cmp = 1
			} else if y == nil && x != nil {
				cmp = -1
			} else if cr.desc {
				cmp = -cmp
			}
			if cmp != 0 {
				return cmp < 0
			}
		}
		return false
	}
}

func toF(v any) any {
	switch x := v.(type) {
	case int:
		return float64(x)
	case int64:
		return float64(x)
	case float64:
		return x
	case nil:
		return nil
	}
	return v
}

func (c *aggCtx) multiTerms(body, sub map[string]any, docs []aggDoc) (map[string]any, error) {
	var fns []func(aggDoc) []any
	for _, t := range asList(body["terms"]) {
		tm, _ := t.(map[string]any)
		fn, _, err := c.valuesFn(tm)
		if err != nil {
			return nil, err
		}
		fns = append(fns, fn)
	}
	size := 10
	if v, ok := body["size"]; ok {
		size, _ = strconv.Atoi(scalarString(v))
	}
	groups := map[string]*bucketAcc{}
	var order []string
	for _, d := range docs {
		var keys [][]any
		keys = [][]any{{}}
		for _, fn := range fns {
			vals := fn(d)
			var next [][]any
			for _, k := range keys {
				for _, v := range vals {
					next = append(next, append(append([]any{}, k...), v))
				}
			}
			keys = next
		}
		for _, k := range keys {
			if len(k) != len(fns) {
				continue
			}
			b, _ := json.Marshal(k)
			ks := string(b)
			if groups[ks] == nil {
				groups[ks] = &bucketAcc{key: k}
				order = append(order, ks)
			}
			groups[ks].docs = append(groups[ks].docs, d)
		}
	}
	var bs []map[string]any
	for _, ks := range order {
		g := groups[ks]
		var parts []string
		for _, x := range g.key.([]any) {
			parts = append(parts, scalarString(x))
		}
		b := map[string]any{"key": g.key, "key_as_string": strings.Join(parts, "|"), "doc_count": len(g.docs)}
		b, err := c.withSub(b, sub, g.docs)
		if err != nil {
			return nil, err
		}
		bs = append(bs, b)
	}
	sort.SliceStable(bs, func(i, j int) bool { return bs[i]["doc_count"].(int) > bs[j]["doc_count"].(int) })
	other := 0
	if len(bs) > size {
		for _, b := range bs[size:] {
			other += b["doc_count"].(int)
		}
		bs = bs[:size]
	}
	buckets := make([]any, 0, len(bs))
	for _, b := range bs {
		buckets = append(buckets, b)
	}
	if err := checkParentPipelines(sub, "multi_terms", 0); err != nil {
		return nil, err
	}
	buckets, err := c.parentPipelines(sub, buckets)
	if err != nil {
		return nil, err
	}
	if buckets == nil {
		buckets = []any{}
	}
	return map[string]any{"doc_count_error_upper_bound": 0, "sum_other_doc_count": other, "buckets": buckets}, nil
}

// extendedStatsOut adds extended_stats' fields to out (InternalExtendedStats).
func extendedStatsOut(out map[string]any, n int, sum, sq, sigma float64) {
	if n == 0 {
		for _, k := range []string{"sum_of_squares", "variance", "variance_population", "variance_sampling",
			"std_deviation", "std_deviation_population", "std_deviation_sampling"} {
			out[k] = nil
		}
		out["std_deviation_bounds"] = map[string]any{"upper": nil, "lower": nil, "upper_population": nil,
			"lower_population": nil, "upper_sampling": nil, "lower_sampling": nil}
		return
	}
	cnt := float64(n)
	nonNeg := func(v float64) float64 {
		if v < 0 {
			return 0
		}
		return v
	}
	vp := nonNeg((sq - sum*sum/cnt) / cnt)
	vs := nonNeg((sq - sum*sum/cnt) / (cnt - 1))
	avg := sum / cnt
	num := func(x float64) any {
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil
		}
		return x
	}
	out["sum_of_squares"] = sq
	out["variance"], out["variance_population"], out["variance_sampling"] = vp, vp, num(vs)
	sp, ss := math.Sqrt(vp), math.Sqrt(vs)
	out["std_deviation"], out["std_deviation_population"], out["std_deviation_sampling"] = sp, sp, num(ss)
	out["std_deviation_bounds"] = map[string]any{
		"upper": avg + sp*sigma, "lower": avg - sp*sigma,
		"upper_population": avg + sp*sigma, "lower_population": avg - sp*sigma,
		"upper_sampling": num(avg + ss*sigma), "lower_sampling": num(avg - ss*sigma)}
}

// shardQueriedKey marks a percentiles body whose digest the shard read.
const shardQueriedKey = "\x00shard_queried"

// cardinalityPrecision is the HyperLogLog++ precision of a cardinality
// agg: CardinalityAggregatorFactory.precision from precision_threshold.
func cardinalityPrecision(body map[string]any) (int, error) {
	v, ok := body["precision_threshold"]
	if !ok || v == nil {
		return hllDefaultPrecision, nil
	}
	x, ok := numVal(v)
	if !ok {
		return 0, esErr(400, "x_content_parse_exception", "[cardinality] precision_threshold doesn't support values of type: VALUE_STRING")
	}
	t := javaLong(x)
	if t < 0 {
		return 0, causedBy(esErr(400, "x_content_parse_exception", "[cardinality] failed to parse field [precision_threshold]"),
			esErr(400, "illegal_argument_exception", "[precisionThreshold] must be greater than or equal to 0. Found [%d] in [cardinality]", t))
	}
	return hllPrecisionFromThreshold(t), nil
}

// fieldNum is x as OpenSearch's doc values hold it: float fields are
// float32.
func fieldNum(f *esField, x float64) float64 {
	if f != nil && (f.Type == "float" || f.Type == "half_float") {
		return float64(float32(x))
	}
	return x
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 1 {
		return sorted[0]
	}
	r := p / 100 * float64(len(sorted)-1)
	lo := int(math.Floor(r))
	hi := min(lo+1, len(sorted)-1)
	return sorted[lo] + (sorted[hi]-sorted[lo])*(r-float64(lo))
}

func (c *aggCtx) topHits(body map[string]any, docs []aggDoc) (map[string]any, error) {
	size := 3
	if v, ok := body["size"]; ok {
		size, _ = strconv.Atoi(scalarString(v))
	}
	from, _ := strconv.Atoi(scalarString(body["from"]))
	keys, err := parseSort(body["sort"])
	if err != nil {
		return nil, err
	}
	type h struct {
		d  aggDoc
		sv []any
	}
	hs := make([]h, len(docs))
	for i, d := range docs {
		hs[i] = h{d: d}
		if len(keys) > 0 {
			hs[i].sv = d.env.sortValues(keys, d.d, 1, 0)
		}
	}
	if len(keys) > 0 {
		sort.SliceStable(hs, func(i, j int) bool { return lessSort(keys, hs[i].sv, hs[j].sv) < 0 })
	}
	sf := sourceFilterOf(nil, body["_source"])
	if _, ok := body["_source"]; !ok {
		sf = nil
	}
	var out []any
	for i := from; i < len(hs) && i < from+size; i++ {
		d := hs[i].d
		ho := map[string]any{"_index": d.d.index, "_id": d.d.rec.ID, "_score": 1.0}
		if len(keys) > 0 {
			ho["_score"] = nil
			ho["sort"] = sortOut(keys, hs[i].sv, d.env)
		}
		if src := sf.apply(d.d.rec.Source); src != nil {
			ho["_source"] = src
		}
		fl, _ := body["fields"].([]any)
		dvf, _ := body["docvalue_fields"].([]any)
		if len(fl) > 0 || len(dvf) > 0 {
			if f := hitFields(d.env, d.d, fl, dvf); len(f) > 0 {
				ho["fields"] = f
			}
		}
		if d.parent != nil {
			if src, err := json.Marshal(d.d.src); err == nil {
				ho["_source"] = sf.apply(src)
			}
		}
		out = append(out, ho)
	}
	if out == nil {
		out = []any{}
	}
	var maxScore any = 1.0
	if len(keys) > 0 || len(docs) == 0 {
		maxScore = nil
	}
	return map[string]any{"hits": map[string]any{"total": map[string]any{"value": len(docs), "relation": "eq"}, "max_score": maxScore, "hits": out}}, nil
}

// float32Fields renders float and half_float doc values as OpenSearch reads
// them: widened from float32.
func float32Fields(env *esEnv, fields map[string]any) {
	for name, vals := range fields {
		f := env.field(name)
		if f == nil || f.Type != "float" && f.Type != "half_float" {
			continue
		}
		l, _ := vals.([]any)
		for i, v := range l {
			if x, ok := v.(float64); ok {
				l[i] = float64(float32(x))
			}
		}
	}
}

func (c *aggCtx) topMetrics(body map[string]any, docs []aggDoc) (map[string]any, error) {
	keys, err := parseSort(body["sort"])
	if err != nil {
		return nil, err
	}
	size := 1
	if v, ok := body["size"]; ok {
		size, _ = strconv.Atoi(scalarString(v))
	}
	var metrics []string
	for _, m := range asList(body["metrics"]) {
		if mm, ok := m.(map[string]any); ok {
			metrics = append(metrics, scalarString(mm["field"]))
		}
	}
	type h struct {
		d  aggDoc
		sv []any
	}
	var hs []h
	for _, d := range docs {
		sv := d.env.sortValues(keys, d.d, 1, 0)
		if len(sv) > 0 && sv[0] == nil {
			continue
		}
		hs = append(hs, h{d, sv})
	}
	sort.SliceStable(hs, func(i, j int) bool { return lessSort(keys, hs[i].sv, hs[j].sv) < 0 })
	var top []any
	for i := 0; i < len(hs) && i < size; i++ {
		ms := map[string]any{}
		for _, m := range metrics {
			vals := hs[i].d.env.docValues(hs[i].d.d, m)
			if len(vals) > 0 {
				ms[m] = vals[0]
			} else {
				ms[m] = nil
			}
		}
		top = append(top, map[string]any{"sort": sortOut(keys, hs[i].sv, hs[i].d.env), "metrics": ms})
	}
	if top == nil {
		top = []any{}
	}
	return map[string]any{"top": top}, nil
}

// rangeOut runs the parent pipelines over range buckets, then keys them.
func (c *aggCtx) rangeOut(sub map[string]any, buckets []any, keyed bool) (map[string]any, error) {
	if err := checkParentPipelines(sub, "range", 0); err != nil {
		return nil, err
	}
	if buckets == nil {
		buckets = []any{}
	}
	buckets, err := c.parentPipelines(sub, buckets)
	if err != nil {
		return nil, err
	}
	if keyed {
		km := map[string]any{}
		for _, b := range buckets {
			bm := b.(map[string]any)
			key := scalarString(bm["key"])
			delete(bm, "key")
			km[key] = bm
		}
		return map[string]any{"buckets": km}, nil
	}
	return map[string]any{"buckets": buckets}, nil
}

func (c *aggCtx) composite(body, sub map[string]any, docs []aggDoc) (map[string]any, error) {
	size := 10
	if v, ok := body["size"]; ok {
		size, _ = strconv.Atoi(scalarString(v))
	}
	type src struct {
		name    string
		fn      func(aggDoc) []any
		desc    bool
		key     func(v any) any
		miss    bool
		boolean bool // render keys as true/false
	}
	var srcs []src
	for _, s := range asList(body["sources"]) {
		sm, _ := s.(map[string]any)
		for name, def := range sm {
			dm, _ := def.(map[string]any)
			for kind, b := range dm {
				bm, _ := b.(map[string]any)
				fn, _, err := c.valuesFn(bm)
				if err != nil {
					return nil, err
				}
				x := src{name: name, fn: fn, desc: scalarString(bm["order"]) == "desc", miss: bm["missing_bucket"] == true, key: func(v any) any { return v }}
				if f := fieldOf(docs, scalarString(bm["field"])); f != nil && f.Type == "boolean" {
					x.boolean = true
				}
				switch kind {
				case "date_histogram":
					loc, _ := esLocation(scalarString(bm["time_zone"]))
					var unit byte
					var fixed time.Duration
					var err error
					if ci := scalarString(bm["calendar_interval"]); ci != "" {
						unit, _, err = parseInterval(ci, true)
					} else {
						_, fixed, err = parseInterval(orDefault(scalarString(bm["fixed_interval"]), scalarString(bm["interval"])), false)
					}
					if err != nil {
						return nil, esErr(400, "illegal_argument_exception", "%v", err)
					}
					x.key = func(v any) any {
						f, _ := numVal(v)
						return float64(bucketKey(int64(f), unit, fixed, 0, loc))
					}
				case "histogram":
					iv, _ := numVal(bm["interval"])
					x.key = func(v any) any {
						f, _ := numVal(v)
						return math.Floor(f/iv) * iv
					}
				case "terms":
				default:
					return nil, esErr(400, "parsing_exception", "unknown composite source [%s]", kind)
				}
				srcs = append(srcs, x)
			}
		}
	}
	groups := map[string]*bucketAcc{}
	for _, d := range docs {
		combos := [][]any{{}}
		for _, s := range srcs {
			vals := s.fn(d)
			if len(vals) == 0 {
				if !s.miss {
					combos = nil
					break
				}
				vals = []any{nil}
			}
			var next [][]any
			for _, cmb := range combos {
				for _, v := range vals {
					kv := v
					if v != nil {
						kv = s.key(v)
					}
					next = append(next, append(append([]any{}, cmb...), normSortVal(kv)))
				}
			}
			combos = next
		}
		for _, cmb := range combos {
			b, _ := json.Marshal(cmb)
			if groups[string(b)] == nil {
				groups[string(b)] = &bucketAcc{key: cmb}
			}
			g := groups[string(b)]
			if len(g.docs) == 0 || g.docs[len(g.docs)-1].d != d.d {
				g.docs = append(g.docs, d)
			}
		}
	}
	var gs []*bucketAcc
	for _, g := range groups {
		gs = append(gs, g)
	}
	keys := make([]esSortKey, len(srcs))
	for i, s := range srcs {
		keys[i] = esSortKey{field: s.name, desc: s.desc, missingFirst: true}
	}
	sort.Slice(gs, func(i, j int) bool { return lessSort(keys, gs[i].key.([]any), gs[j].key.([]any)) < 0 })
	if after, ok := body["after"].(map[string]any); ok {
		av := make([]any, len(srcs))
		for i, s := range srcs {
			av[i] = normSortVal(after[s.name])
		}
		var kept []*bucketAcc
		for _, g := range gs {
			if lessSort(keys, g.key.([]any), av) > 0 {
				kept = append(kept, g)
			}
		}
		gs = kept
	}
	if len(gs) > size {
		gs = gs[:size]
	}
	keyObj := func(k []any) map[string]any {
		m := map[string]any{}
		for i, s := range srcs {
			v := k[i]
			if f, ok := v.(float64); ok && s.boolean {
				m[s.name] = f != 0
			} else if f, ok := v.(float64); ok && f == math.Trunc(f) {
				m[s.name] = int64(f)
			} else {
				m[s.name] = v
			}
		}
		return m
	}
	var buckets []any
	for _, g := range gs {
		b, err := c.withSub(map[string]any{"key": keyObj(g.key.([]any)), "doc_count": len(g.docs)}, sub, g.docs)
		if err != nil {
			return nil, err
		}
		buckets = append(buckets, b)
	}
	if err := checkParentPipelines(sub, "composite", 0); err != nil {
		return nil, err
	}
	buckets, err := c.parentPipelines(sub, buckets)
	if err != nil {
		return nil, err
	}
	if buckets == nil {
		buckets = []any{}
	}
	out := map[string]any{"buckets": buckets}
	if len(gs) > 0 {
		out["after_key"] = keyObj(gs[len(gs)-1].key.([]any))
	}
	return out, nil
}
