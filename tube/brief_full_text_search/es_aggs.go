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

// Aggregations, computed exactly at the coordinator over every matching
// document (DETAILED_DESIGN §20.5).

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
}

func runAggs(spec map[string]any, docs []aggDoc, now int64, all func() ([]aggDoc, error)) (map[string]any, error) {
	c := &aggCtx{now: now, all: all}
	return c.aggs(spec, docs)
}

func (c *aggCtx) aggs(spec map[string]any, docs []aggDoc) (map[string]any, error) {
	ordered := c.orderedBy
	c.orderedBy = nil
	out := map[string]any{}
	for name, v := range spec {
		m, ok := v.(map[string]any)
		if !ok {
			return nil, esErr(400, "parsing_exception", "Expected [START_OBJECT] under [%s], but got a [VALUE_STRING]", name)
		}
		if isPipelineAgg(m) {
			continue // after the others: siblings here, parents in their bucket agg
		}
		if ordered[name] {
			if typ, body := aggTypeOf(m); typ == "percentiles" || typ == "percentile_ranks" {
				nb := map[string]any{shardQueriedKey: true}
				for k, v := range body {
					nb[k] = v
				}
				m = map[string]any{typ: nb, "aggs": m["aggs"]}
			}
		}
		r, err := c.agg(name, m, docs)
		if err != nil {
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

// agg evaluates one aggregation definition {type: body, aggs: {...}, meta: {...}}.
func (c *aggCtx) agg(name string, m map[string]any, docs []aggDoc) (map[string]any, error) {
	var typ string
	var body map[string]any
	var sub map[string]any
	var meta any
	for k, v := range m {
		switch k {
		case "aggs", "aggregations":
			sub, _ = v.(map[string]any)
		case "meta":
			meta = v
		default:
			if typ != "" {
				return nil, esErr(400, "parsing_exception", "Found two aggregation type definitions in [%s]: [%s] and [%s]", name, typ, k)
			}
			typ = k
			body, _ = v.(map[string]any)
			if body == nil {
				body = map[string]any{}
			}
		}
	}
	if typ == "" {
		return nil, esErr(400, "parsing_exception", "Missing definition for aggregation [%s]", name)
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
	case "terms":
		return c.termsAgg(body, sub, docs)
	case "multi_terms":
		return c.multiTerms(body, sub, docs)
	case "significant_terms", "significant_text":
		return c.significantTerms(body, sub, docs)
	case "rare_terms":
		r, err := c.termsAgg(body, sub, docs)
		if err != nil {
			return nil, err
		}
		delete(r, "sum_other_doc_count")
		delete(r, "doc_count_error_upper_bound")
		return r, nil
	case "avg", "sum", "min", "max", "value_count", "stats", "extended_stats", "cardinality", "percentiles",
		"percentile_ranks", "median_absolute_deviation":
		return c.metric(typ, body, docs)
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
	case "filter":
		match, err := c.aggFilter(body)
		if err != nil {
			return nil, err
		}
		var in []aggDoc
		for _, d := range docs {
			if match(d) {
				in = append(in, d)
			}
		}
		return c.withSub(map[string]any{"doc_count": len(in)}, sub, in)
	case "filters":
		return c.filtersAgg(body, sub, docs)
	case "missing":
		field, _ := body["field"].(string)
		var in []aggDoc
		for _, d := range docs {
			if len(d.env.docValues(d.d, field)) == 0 {
				in = append(in, d)
			}
		}
		return c.withSub(map[string]any{"doc_count": len(in)}, sub, in)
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
	case "histogram":
		return c.histogram(body, sub, docs)
	case "date_histogram":
		return c.dateHistogram(body, sub, docs, false)
	case "auto_date_histogram":
		return c.dateHistogram(body, sub, docs, true)
	case "range", "date_range":
		return c.rangeAgg(typ, body, sub, docs)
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

func (c *aggCtx) termsAgg(body, sub map[string]any, docs []aggDoc) (map[string]any, error) {
	field, _ := body["field"].(string)
	fn, _, err := c.valuesFn(body)
	if err != nil {
		return nil, err
	}
	f := fieldOf(docs, field)
	if f != nil && isText(f) {
		return nil, esErr(400, "illegal_argument_exception", "Fielddata is disabled on [%s] in [%s]. Text fields are not optimised for operations that require per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead.", field, docs[0].d.index)
	}
	size := 10
	if v, ok := body["size"]; ok {
		size, _ = strconv.Atoi(scalarString(v))
	}
	minCount := 1
	if v, ok := body["min_doc_count"]; ok {
		minCount, _ = strconv.Atoi(scalarString(v))
	}
	inc, exc := termFilter(body["include"]), termFilter(body["exclude"])
	if _, ok := body["include"]; ok && inc == nil {
		return nil, esErr(400, "illegal_argument_exception", "invalid [include] for terms aggregation")
	}
	groups := map[string]*bucketAcc{}
	var order []string
	for _, d := range docs {
		seen := map[string]bool{}
		for _, v := range fn(d) {
			k := scalarString(v)
			if seen[k] || inc != nil && !inc(k) || exc != nil && exc(k) {
				continue
			}
			seen[k] = true
			g := groups[k]
			if g == nil {
				g = &bucketAcc{key: v}
				groups[k] = g
				order = append(order, k)
			}
			g.docs = append(g.docs, d)
		}
	}
	type bk struct {
		k string
		g *bucketAcc
		b map[string]any
	}
	var bs []bk
	orderAggs := map[string]bool{}
	for _, o := range asList(body["order"]) {
		if m, ok := o.(map[string]any); ok {
			for k := range m {
				orderAggs[pathHead(k)] = true
			}
		}
	}
	for _, k := range order {
		g := groups[k]
		if len(g.docs) < minCount {
			continue
		}
		b := map[string]any{"doc_count": len(g.docs)}
		keyOut(f, g.key, b)
		c.orderedBy = orderAggs
		b, err := c.withSub(b, sub, g.docs)
		if err != nil {
			return nil, err
		}
		bs = append(bs, bk{k, g, b})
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
	if kind := termsOrderKind(body["order"]); kind == "other" && len(groups) > 0 && len(groups) >= shardSize {
		docCountErr = -1
	}
	other := 0
	if len(bs) > size {
		for _, b := range bs[size:] {
			other += len(b.g.docs)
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
	buckets, err = c.parentPipelines(sub, buckets)
	if err != nil {
		return nil, err
	}
	return map[string]any{"doc_count_error_upper_bound": docCountErr, "sum_other_doc_count": other, "buckets": buckets}, nil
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

func (c *aggCtx) metric(typ string, body map[string]any, docs []aggDoc) (map[string]any, error) {
	fn, _, err := c.valuesFn(body)
	if err != nil {
		return nil, err
	}
	field, _ := body["field"].(string)
	f := fieldOf(docs, field)
	if typ == "cardinality" {
		// HyperLogLog++, as OpenSearch counts (os_aggs_hll.go)
		p, err := cardinalityPrecision(body)
		if err != nil {
			return nil, err
		}
		h := newHLLPP(p)
		_, isScript := body["script"]
		for _, d := range docs {
			var df *esField
			if !isScript {
				df = d.env.field(field)
			}
			for _, v := range fn(d) {
				if x, ok := hllHash(df, v); ok {
					h.collect(x)
				}
			}
		}
		return map[string]any{"value": h.cardinality()}, nil
	}
	if typ == "value_count" {
		n := 0
		for _, d := range docs {
			n += len(fn(d))
		}
		return map[string]any{"value": n}, nil
	}
	var xs []float64
	for _, d := range docs {
		for _, v := range fn(d) {
			if x, ok := numVal(v); ok {
				xs = append(xs, fieldNum(f, x))
			}
		}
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
	sum, mn, mx := 0.0, math.Inf(1), math.Inf(-1)
	for _, x := range xs {
		sum += x
		mn = math.Min(mn, x)
		mx = math.Max(mx, x)
	}
	n := len(xs)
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
			sq := 0.0
			for _, x := range xs {
				sq += x * x
			}
			sigma := 2.0
			if v, ok := body["sigma"]; ok {
				sigma, _ = numVal(v)
				if sigma < 0 {
					return nil, esErr(400, "illegal_argument_exception", "[sigma] must be greater than or equal to 0. Found [%v] in [extended_stats]", sigma)
				}
			}
			extendedStatsOut(out, n, sum, sq, sigma)
		}
	case "percentiles", "percentile_ranks":
		// OpenSearch's t-digest (os_aggs_tdigest.go), so the numbers match
		compression := 100.0
		if td, ok := body["tdigest"].(map[string]any); ok {
			if v, ok := numVal(td["compression"]); ok {
				compression = v
			}
		}
		// or HdrHistogram's DoubleHistogram (os_aggs_hdr.go)
		hdr, err := hdrPercentiles(typ, body, xs)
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
			td = tdigestOf(xs, compression, body[shardQueriedKey] == true)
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
		if n == 0 {
			out["value"] = nil
			break
		}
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

func (c *aggCtx) filtersAgg(body, sub map[string]any, docs []aggDoc) (map[string]any, error) {
	run := func(q any) (map[string]any, []aggDoc, error) {
		cq, err := compileQuery(q)
		if err != nil {
			return nil, nil, err
		}
		var in []aggDoc
		for _, d := range docs {
			if ok, _ := cq.match(d.env, d.d); ok {
				in = append(in, d)
			}
		}
		b, err := c.withSub(map[string]any{"doc_count": len(in)}, sub, in)
		return b, in, err
	}
	matchedAny := map[*esDoc]bool{}
	var res map[string]any
	if err := checkParentPipelines(sub, "filters", 0); err != nil {
		return nil, err
	}
	switch f := body["filters"].(type) {
	case map[string]any:
		buckets := map[string]any{}
		for k, q := range f {
			b, in, err := run(q)
			if err != nil {
				return nil, err
			}
			for _, d := range in {
				matchedAny[d.d] = true
			}
			buckets[k] = b
		}
		// the parent pipelines see the keyed filters sorted by key, then
		// the other bucket
		order := sortedKeys(buckets)
		if body["other_bucket"] == true || body["other_bucket_key"] != nil {
			var rest []aggDoc
			for _, d := range docs {
				if !matchedAny[d.d] {
					rest = append(rest, d)
				}
			}
			b, err := c.withSub(map[string]any{"doc_count": len(rest)}, sub, rest)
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
		for _, q := range f {
			b, _, err := run(q)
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

func (c *aggCtx) histogram(body, sub map[string]any, docs []aggDoc) (map[string]any, error) {
	fn, _, err := c.valuesFn(body)
	if err != nil {
		return nil, err
	}
	interval, _ := numVal(body["interval"])
	if interval <= 0 {
		return nil, esErr(400, "illegal_argument_exception", "[interval] must be >0 for histogram aggregation [histogram]")
	}
	offset, _ := numVal(body["offset"])
	minCount := 0
	if v, ok := body["min_doc_count"]; ok {
		minCount, _ = strconv.Atoi(scalarString(v))
	}
	groups := map[float64][]aggDoc{}
	for _, d := range docs {
		seen := map[float64]bool{}
		for _, v := range fn(d) {
			x, ok := numVal(v)
			if !ok {
				continue
			}
			k := math.Floor((x-offset)/interval)*interval + offset
			if !seen[k] {
				seen[k] = true
				groups[k] = append(groups[k], d)
			}
		}
	}
	var keys []float64
	for k := range groups {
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
		for k := keys[0]; k <= keys[len(keys)-1]+interval/2; k += interval {
			in := groups[k]
			if len(in) < minCount || minCount > 0 && len(in) == 0 {
				continue
			}
			b, err := c.withSub(map[string]any{"key": k, "doc_count": len(in)}, sub, in)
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

func (c *aggCtx) dateHistogram(body, sub map[string]any, docs []aggDoc, auto bool) (map[string]any, error) {
	field, _ := body["field"].(string)
	fn, _, err := c.valuesFn(body)
	if err != nil {
		return nil, err
	}
	loc, err := esLocation(scalarString(body["time_zone"]))
	if err != nil {
		return nil, esErr(400, "illegal_argument_exception", "%v", err)
	}
	format := scalarString(body["format"])
	if format == "" {
		if f := fieldOf(docs, field); f != nil {
			format = f.Format
		}
	}
	var unit byte
	var fixed time.Duration
	switch {
	case auto:
		unit = 'd'
	case body["calendar_interval"] != nil:
		unit, _, err = parseInterval(scalarString(body["calendar_interval"]), true)
	case body["fixed_interval"] != nil:
		_, fixed, err = parseInterval(scalarString(body["fixed_interval"]), false)
	case body["interval"] != nil:
		s := scalarString(body["interval"])
		if unit, _, err = parseInterval(s, true); err != nil {
			_, fixed, err = parseInterval(s, false)
		}
	default:
		return nil, esErr(400, "illegal_argument_exception", "Invalid interval specified, must be non-null and non-empty")
	}
	if err != nil {
		return nil, esErr(400, "illegal_argument_exception", "%v", err)
	}
	var offset time.Duration
	if o := scalarString(body["offset"]); o != "" {
		neg := strings.HasPrefix(o, "-")
		d, _ := parseESDuration(strings.TrimLeft(o, "+-"))
		if neg {
			d = -d
		}
		offset = d
	}
	minCount := 0
	if v, ok := body["min_doc_count"]; ok {
		minCount, _ = strconv.Atoi(scalarString(v))
	}
	groups := map[int64][]aggDoc{}
	for _, d := range docs {
		seen := map[int64]bool{}
		for _, v := range fn(d) {
			x, ok := numVal(v)
			if !ok {
				continue
			}
			k := bucketKey(int64(x), unit, fixed, offset, loc)
			if !seen[k] {
				seen[k] = true
				groups[k] = append(groups[k], d)
			}
		}
	}
	var keys []int64
	for k := range groups {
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
		for k, n := lo, 0; k <= hi && n < 100000; k, n = nextBucket(k, unit, fixed, loc), n+1 {
			in := groups[k]
			if minCount > 0 && len(in) < minCount {
				continue
			}
			b := map[string]any{"key_as_string": formatDateAs(k, format, loc), "key": k, "doc_count": len(in)}
			b, err := c.withSub(b, sub, in)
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

func (c *aggCtx) rangeAgg(typ string, body, sub map[string]any, docs []aggDoc) (map[string]any, error) {
	fn, _, err := c.valuesFn(body)
	if err != nil {
		return nil, err
	}
	format := scalarString(body["format"])
	loc, err := esLocation(scalarString(body["time_zone"]))
	if err != nil {
		return nil, esErr(400, "illegal_argument_exception", "%v", err)
	}
	conv := func(v any, up bool) (float64, bool) {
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
	keyed := body["keyed"] == true
	var buckets []any
	type rng struct {
		rm       map[string]any
		from, to float64
		hf, ht   bool
	}
	var rs []rng
	for _, r := range asList(body["ranges"]) {
		rm, _ := r.(map[string]any)
		from, hasFrom := conv(rm["from"], false)
		to, hasTo := conv(rm["to"], false)
		rs = append(rs, rng{rm, from, to, hasFrom, hasTo})
	}
	// OpenSearch sorts the ranges by from, then to (AbstractRangeBuilder)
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
	for _, r := range rs {
		rm, from, hasFrom, to, hasTo := r.rm, r.from, r.hf, r.to, r.ht
		var in []aggDoc
		for _, d := range docs {
			for _, v := range fn(d) {
				x, ok := numVal(v)
				if ok && (!hasFrom || x >= from) && (!hasTo || x < to) {
					in = append(in, d)
					break
				}
			}
		}
		b := map[string]any{"doc_count": len(in)}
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
		b, err := c.withSub(b, sub, in)
		if err != nil {
			return nil, err
		}
		buckets = append(buckets, b)
	}
	return c.rangeOut(sub, buckets, keyed)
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
