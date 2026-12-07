package brief

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Pipeline aggregations (OPENSEARCH_DASH_SPEC §4.5): the parent pipelines
// OSD's "parent pipeline" metrics write inside a histogram (derivative,
// cumulative_sum, moving_fn, serial_diff), the sibling ones its "sibling
// pipeline" metrics write next to a bucket agg (avg_bucket, max_bucket,
// min_bucket, sum_bucket), and bucket_script, bucket_selector and
// bucket_sort, which TSVB and hand-written dashboards use. They run after
// the buckets they read are complete, as OpenSearch's reduce does.

var parentPipelineTypes = map[string]bool{
	"derivative": true, "cumulative_sum": true, "moving_fn": true, "moving_avg": true, "serial_diff": true,
	"cumulative_cardinality": true, "bucket_script": true, "bucket_selector": true, "bucket_sort": true,
}

var siblingPipelineTypes = map[string]bool{
	"avg_bucket": true, "max_bucket": true, "min_bucket": true, "sum_bucket": true, "stats_bucket": true,
	"extended_stats_bucket": true, "percentiles_bucket": true,
}

// histogramPipelineTypes must have a histogram parent with min_doc_count 0.
var histogramPipelineTypes = map[string]bool{
	"derivative": true, "cumulative_sum": true, "moving_fn": true, "moving_avg": true, "serial_diff": true,
	"cumulative_cardinality": true,
}

type pipelineDef struct {
	name, typ string
	body      map[string]any
	paths     map[string]string // var -> buckets_path
}

// aggTypeOf returns an agg definition's type and body.
func aggTypeOf(m map[string]any) (string, map[string]any) {
	for k, v := range m {
		if k == "aggs" || k == "aggregations" || k == "meta" {
			continue
		}
		b, _ := v.(map[string]any)
		if b == nil {
			b = map[string]any{}
		}
		return k, b
	}
	return "", nil
}

func isPipelineAgg(v any) bool {
	m, _ := v.(map[string]any)
	typ, _ := aggTypeOf(m)
	return parentPipelineTypes[typ] || siblingPipelineTypes[typ]
}

// pipelinesOf lists the pipelines of an aggs spec whose types are in kinds,
// in evaluation order: dependencies first, then value-producing pipelines
// before bucket_selector before bucket_sort, then by name.
func pipelinesOf(spec map[string]any, kinds map[string]bool) ([]pipelineDef, error) {
	var ps []pipelineDef
	for name, v := range spec {
		m, _ := v.(map[string]any)
		typ, body := aggTypeOf(m)
		if !kinds[typ] {
			continue
		}
		pd := pipelineDef{name: name, typ: typ, body: body, paths: map[string]string{}}
		switch bp := body["buckets_path"].(type) {
		case string:
			pd.paths["_value"] = bp
		case map[string]any:
			for k, x := range bp {
				pd.paths[k] = scalarString(x)
			}
		case []any:
			for i, x := range bp {
				pd.paths[strconv.Itoa(i)] = scalarString(x)
			}
		case nil:
			if typ != "bucket_sort" {
				return nil, esErr(400, "illegal_argument_exception", "[buckets_path] must be set for aggregation [%s]", name)
			}
		}
		ps = append(ps, pd)
	}
	rank := func(t string) int {
		switch t {
		case "bucket_selector":
			return 1
		case "bucket_sort":
			return 2
		}
		return 0
	}
	sort.Slice(ps, func(i, j int) bool {
		if rank(ps[i].typ) != rank(ps[j].typ) {
			return rank(ps[i].typ) < rank(ps[j].typ)
		}
		return ps[i].name < ps[j].name
	})
	// dependencies first (a pipeline reading another pipeline's output)
	names := map[string]bool{}
	for _, p := range ps {
		names[p.name] = true
	}
	var out []pipelineDef
	done := map[string]bool{}
	for len(out) < len(ps) {
		progress := false
		for _, p := range ps {
			if done[p.name] {
				continue
			}
			ready := true
			for _, path := range p.paths {
				if dep := pathHead(path); dep != p.name && names[dep] && !done[dep] {
					ready = false
				}
			}
			if ready {
				done[p.name] = true
				out = append(out, p)
				progress = true
			}
		}
		if !progress {
			return nil, esErr(400, "illegal_argument_exception", "cyclical dependency found with pipeline aggregations")
		}
	}
	return out, nil
}

// pathHead is the first agg name of a buckets_path.
func pathHead(path string) string {
	if i := strings.IndexAny(path, ">.["); i >= 0 {
		return path[:i]
	}
	return path
}

// checkParentPipelines validates the histogram pipelines under a parent
// bucket agg of type parent with min_doc_count minCount.
func checkParentPipelines(sub map[string]any, parent string, minCount int) error {
	var errs []string
	for _, name := range sortedKeys(sub) {
		m, _ := sub[name].(map[string]any)
		typ, _ := aggTypeOf(m)
		if !histogramPipelineTypes[typ] {
			continue
		}
		switch parent {
		case "histogram", "date_histogram", "auto_date_histogram":
			if parent != "auto_date_histogram" && minCount != 0 {
				errs = append(errs, fmt.Sprintf("parent histogram of %s aggregation [%s] must have min_doc_count of 0", typ, name))
			}
		default:
			errs = append(errs, fmt.Sprintf("%s aggregation [%s] must have a histogram, date_histogram or auto_date_histogram as parent", typ, name))
		}
	}
	if len(errs) == 0 {
		return nil
	}
	var b strings.Builder
	b.WriteString("Validation Failed: ")
	for i, e := range errs {
		fmt.Fprintf(&b, "%d: %s;", i+1, e)
	}
	return esErr(400, "action_request_validation_exception", "%s", b.String())
}

// parentPipelines runs the parent pipelines of sub over a bucket agg's
// final bucket list.
func (c *aggCtx) parentPipelines(sub map[string]any, buckets []any) ([]any, error) {
	if len(sub) == 0 {
		return buckets, nil
	}
	ps, err := pipelinesOf(sub, parentPipelineTypes)
	if err != nil {
		return nil, err
	}
	for _, p := range ps {
		if buckets, err = c.parentPipeline(p, buckets); err != nil {
			return nil, err
		}
	}
	return buckets, nil
}

type gapPolicy string

func gapPolicyOf(body map[string]any) gapPolicy {
	if g := scalarString(body["gap_policy"]); g != "" {
		return gapPolicy(g)
	}
	return "skip"
}

// bucketValue resolves a buckets_path against one bucket (BucketHelpers.
// resolveBucketValue): NaN for a gap under "skip", 0 under "insert_zeros".
func bucketValue(b map[string]any, path string, gp gapPolicy) float64 {
	v, ok := resolveBucketPath(b, path)
	if path == "_count" {
		return v
	}
	dc, _ := metricF(b["doc_count"])
	if !ok || math.IsNaN(v) || math.IsInf(v, 0) || dc == 0 {
		switch gp {
		case "insert_zeros":
			return 0
		case "keep_values":
			if ok && !math.IsNaN(v) && !math.IsInf(v, 0) {
				return v
			}
		}
		return math.NaN()
	}
	return v
}

// resolveBucketPath reads "_count", "_key", "agg", "agg.prop",
// "agg[key]>..." and "single>metric" paths in a bucket.
func resolveBucketPath(b map[string]any, path string) (float64, bool) {
	cur := b
	parts := strings.Split(path, ">")
	for i, part := range parts {
		last := i == len(parts)-1
		name, prop := part, ""
		if !last {
			if j := strings.Index(part, "["); j >= 0 && strings.HasSuffix(part, "]") {
				name, prop = part[:j], part[j+1:len(part)-1]
			}
			next, _ := cur[name].(map[string]any)
			if next == nil {
				return 0, false
			}
			if prop != "" {
				next = bucketByKey(next, prop)
				if next == nil {
					return 0, false
				}
			}
			cur = next
			continue
		}
		switch part {
		case "_count":
			return metricF(cur["doc_count"])
		case "_key":
			return metricF(cur["key"])
		}
		if j := strings.Index(part, "["); j >= 0 && strings.HasSuffix(part, "]") {
			name, prop = part[:j], part[j+1:len(part)-1]
		} else if j := strings.Index(part, "."); j >= 0 {
			if _, ok := cur[part]; !ok {
				name, prop = part[:j], part[j+1:]
			}
		}
		m, _ := cur[name].(map[string]any)
		if m == nil {
			return 0, false
		}
		if prop == "" {
			if v, ok := m["value"]; ok {
				return metricF(v)
			}
			if v, ok := m["doc_count"]; ok {
				return metricF(v)
			}
			return 0, false
		}
		if prop == "_count" {
			return metricF(m["doc_count"])
		}
		if v, ok := m[prop]; ok {
			return metricF(v)
		}
		if vals, ok := m["values"]; ok {
			want, err := strconv.ParseFloat(prop, 64)
			if err != nil {
				return 0, false
			}
			switch x := vals.(type) {
			case map[string]any:
				for k, v := range x {
					if f, err := strconv.ParseFloat(k, 64); err == nil && f == want {
						return metricF(v)
					}
				}
			case []any:
				for _, e := range x {
					em, _ := e.(map[string]any)
					if f, _ := numVal(em["key"]); f == want {
						return metricF(em["value"])
					}
				}
			}
		}
		return 0, false
	}
	return 0, false
}

func metricF(v any) (float64, bool) {
	if v == nil {
		return math.NaN(), true
	}
	switch x := v.(type) {
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	}
	return numVal(v)
}

func bucketByKey(agg map[string]any, key string) map[string]any {
	switch bs := agg["buckets"].(type) {
	case map[string]any:
		m, _ := bs[key].(map[string]any)
		return m
	case []any:
		for _, b := range bs {
			bm, _ := b.(map[string]any)
			if scalarString(bm["key"]) == key || scalarString(bm["key_as_string"]) == key {
				return bm
			}
		}
	}
	return nil
}

// simpleValue renders a pipeline value: NaN and infinities are null.
func simpleValue(v float64) map[string]any {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return map[string]any{"value": nil}
	}
	return map[string]any{"value": v}
}

func (c *aggCtx) parentPipeline(p pipelineDef, buckets []any) ([]any, error) {
	gp := gapPolicyOf(p.body)
	bm := func(b any) map[string]any { m, _ := b.(map[string]any); return m }
	path := p.paths["_value"]
	switch p.typ {
	case "derivative":
		var last *float64
		for _, b := range buckets {
			v := bucketValue(bm(b), path, gp)
			if last != nil {
				bm(b)[p.name] = simpleValue(v - *last)
			}
			last = &v
		}
	case "cumulative_sum":
		sum := 0.0
		for _, b := range buckets {
			v := bucketValue(bm(b), path, "insert_zeros")
			if !math.IsNaN(v) && !math.IsInf(v, 0) {
				sum += v
			}
			bm(b)[p.name] = simpleValue(sum)
		}
	case "serial_diff":
		lag := 1
		if v, ok := p.body["lag"]; ok {
			f, _ := numVal(v)
			lag = int(f)
		}
		if lag <= 0 {
			return nil, esErr(400, "illegal_argument_exception", "[lag] must be a positive integer: [%s]", p.name)
		}
		var window []float64
		for i, b := range buckets {
			v := bucketValue(bm(b), path, gp)
			lagV := math.NaN()
			if i+1 > lag {
				lagV = window[0]
			}
			if !math.IsNaN(v) && !math.IsNaN(lagV) {
				bm(b)[p.name] = simpleValue(v - lagV)
			}
			window = append(window, v)
			if len(window) > lag {
				window = window[1:]
			}
		}
	case "moving_fn", "moving_avg":
		window := 5
		if v, ok := p.body["window"]; ok {
			f, _ := numVal(v)
			window = int(f)
		}
		if window <= 0 {
			return nil, esErr(400, "illegal_argument_exception", "[window] must be a positive, non-zero integer.")
		}
		shift := 0
		if v, ok := p.body["shift"]; ok {
			f, _ := numVal(v)
			shift = int(f)
		}
		fn, err := movingFunction(p.body["script"])
		if p.typ == "moving_avg" {
			fn, err = movingFunction("MovingFunctions.unweightedAvg(values)")
		}
		if err != nil {
			return nil, err
		}
		var values []float64
		for _, b := range buckets {
			if v := bucketValue(bm(b), path, gp); !math.IsNaN(v) {
				values = append(values, v)
			}
		}
		clamp := func(i int) int { return max(0, min(i, len(values))) }
		idx := 0
		for _, b := range buckets {
			if v := bucketValue(bm(b), path, gp); math.IsNaN(v) {
				continue
			}
			from, to := clamp(idx-window+shift), clamp(idx+shift)
			if from > to {
				from = to
			}
			bm(b)[p.name] = simpleValue(fn(values[from:to]))
			idx++
		}
	case "cumulative_cardinality":
		return nil, esErr(400, "illegal_argument_exception", "Brief does not support [cumulative_cardinality]")
	case "bucket_script", "bucket_selector":
		expr, params, err := compileAggScript(p.body["script"])
		if err != nil {
			return nil, esErr(400, "script_exception", "compile error").with("caused_by", map[string]any{"type": "illegal_argument_exception", "reason": err.Error()})
		}
		var kept []any
		for _, b := range buckets {
			vars := map[string]any{}
			for k, v := range params {
				vars[k] = v
			}
			skip := false
			for _, k := range sortedKeys(p.paths) {
				v := bucketValue(bm(b), p.paths[k], gp)
				if gp == "skip" && math.IsNaN(v) {
					skip = true
					break
				}
				vars[k] = v
			}
			if skip {
				kept = append(kept, b)
				continue
			}
			r, err := expr(&aggScriptEnv{params: vars})
			if p.typ == "bucket_selector" {
				if t, _ := r.(bool); err == nil && t {
					kept = append(kept, b)
				}
				continue
			}
			if err == nil && r != nil {
				if f, ok := aggF(r); ok {
					bm(b)[p.name] = simpleValue(f)
				}
			}
			kept = append(kept, b)
		}
		if kept == nil {
			kept = []any{}
		}
		return kept, nil
	case "bucket_sort":
		return bucketSort(p, buckets)
	}
	return buckets, nil
}

func bucketSort(p pipelineDef, buckets []any) ([]any, error) {
	gp := gapPolicyOf(p.body)
	type key struct {
		path string
		desc bool
	}
	var keys []key
	for _, s := range asList(p.body["sort"]) {
		switch x := s.(type) {
		case string:
			keys = append(keys, key{x, false})
		case map[string]any:
			for f, o := range x {
				desc := false
				switch ov := o.(type) {
				case string:
					desc = ov == "desc"
				case map[string]any:
					desc = scalarString(ov["order"]) == "desc"
				}
				keys = append(keys, key{f, desc})
			}
		}
	}
	if len(keys) > 0 {
		type sb struct {
			b    any
			vals []float64
		}
		var bs []sb
		for _, b := range buckets {
			m, _ := b.(map[string]any)
			var vals []float64
			for _, k := range keys {
				vals = append(vals, bucketValue(m, k.path, gp))
			}
			bs = append(bs, sb{b, vals})
		}
		sort.SliceStable(bs, func(i, j int) bool {
			for n, k := range keys {
				x, y := bs[i].vals[n], bs[j].vals[n]
				if math.IsNaN(x) && math.IsNaN(y) || x == y {
					continue
				}
				// missing (NaN) values sort last either way
				if math.IsNaN(x) {
					return false
				}
				if math.IsNaN(y) {
					return true
				}
				return (x < y) != k.desc
			}
			return false
		})
		buckets = buckets[:0:0]
		for _, b := range bs {
			buckets = append(buckets, b.b)
		}
	}
	from := 0
	if v, ok := p.body["from"]; ok {
		f, _ := numVal(v)
		from = int(f)
	}
	size := len(buckets)
	if v, ok := p.body["size"]; ok {
		f, _ := numVal(v)
		size = int(f)
	}
	if from >= len(buckets) {
		return []any{}, nil
	}
	return buckets[from:min(len(buckets), from+size)], nil
}

var reMovingFn = regexp.MustCompile(`^\s*(?:return\s+)?MovingFunctions\.(\w+)\(\s*values\s*(?:,(.*))?\)\s*;?\s*$`)

// movingFunction compiles a moving_fn script calling one of Painless'
// MovingFunctions.
func movingFunction(script any) (func([]float64) float64, error) {
	src := ""
	switch x := script.(type) {
	case string:
		src = x
	case map[string]any:
		src = scalarString(x["source"])
	}
	m := reMovingFn.FindStringSubmatch(src)
	if m == nil {
		return nil, esErr(400, "illegal_argument_exception", "Brief does not support the moving_fn script [%s]", truncate(src, 200))
	}
	var args []float64
	inner := strings.TrimSpace(m[2])
	if inner != "" {
		for _, a := range strings.Split(inner, ",") {
			a = strings.TrimSpace(a)
			if strings.HasPrefix(a, "MovingFunctions.unweightedAvg(values)") {
				args = append(args, math.NaN()) // stdDev's avg: computed per window
				continue
			}
			f, err := strconv.ParseFloat(strings.TrimRight(a, "dDfF"), 64)
			if err != nil {
				return nil, esErr(400, "illegal_argument_exception", "Brief does not support the moving_fn script [%s]", truncate(src, 200))
			}
			args = append(args, f)
		}
	}
	finite := func(xs []float64) []float64 {
		var out []float64
		for _, x := range xs {
			if !math.IsNaN(x) {
				out = append(out, x)
			}
		}
		return out
	}
	unweighted := func(xs []float64) float64 {
		xs = finite(xs)
		if len(xs) == 0 {
			return math.NaN()
		}
		s := 0.0
		for _, x := range xs {
			s += x
		}
		return s / float64(len(xs))
	}
	need := func(n int) error {
		if len(args) != n {
			return esErr(400, "illegal_argument_exception", "MovingFunctions.%s takes %d arguments", m[1], n+1)
		}
		return nil
	}
	switch m[1] {
	case "max", "min":
		isMax := m[1] == "max"
		return func(xs []float64) float64 {
			if len(xs) == 0 {
				return math.NaN()
			}
			r := xs[0]
			for _, x := range xs[1:] {
				if isMax && x > r || !isMax && x < r || math.IsNaN(x) {
					r = x
				}
			}
			return r
		}, nil
	case "sum":
		return func(xs []float64) float64 {
			s := 0.0
			for _, x := range finite(xs) {
				s += x
			}
			return s
		}, nil
	case "unweightedAvg":
		return unweighted, nil
	case "linearWeightedAvg":
		return func(xs []float64) float64 {
			avg, total, cur := 0.0, 1.0, 1.0
			for _, x := range finite(xs) {
				avg += x * cur
				total += cur
				cur++
			}
			if total == 1 {
				return math.NaN()
			}
			return avg / total
		}, nil
	case "stdDev":
		if err := need(1); err != nil {
			return nil, err
		}
		fixed := args[0]
		return func(xs []float64) float64 {
			avg := fixed
			if math.IsNaN(fixed) {
				avg = unweighted(xs)
			}
			if math.IsNaN(avg) {
				return math.NaN()
			}
			sq, n := 0.0, 0.0
			for _, x := range finite(xs) {
				sq += (x - avg) * (x - avg)
				n++
			}
			return math.Sqrt(sq / n)
		}, nil
	case "ewma":
		if err := need(1); err != nil {
			return nil, err
		}
		alpha := args[0]
		return func(xs []float64) float64 {
			avg, first := math.NaN(), true
			for _, x := range finite(xs) {
				if first {
					avg, first = x, false
				} else {
					avg = x*alpha + avg*(1-alpha)
				}
			}
			return avg
		}, nil
	case "holt":
		if err := need(2); err != nil {
			return nil, err
		}
		alpha, beta := args[0], args[1]
		return func(xs []float64) float64 {
			if len(xs) == 0 {
				return math.NaN()
			}
			var s, b, lastS, lastB float64
			n := 0
			for _, x := range finite(xs) {
				if n == 0 {
					s, b = x, 0
				} else {
					s = alpha*x + (1-alpha)*(lastS+lastB)
					b = beta*(s-lastS) + (1-beta)*lastB
				}
				n++
				lastS, lastB = s, b
			}
			if n == 0 {
				return math.NaN()
			}
			return s
		}, nil
	}
	return nil, esErr(400, "illegal_argument_exception", "Brief does not support MovingFunctions.%s", m[1])
}

// siblingPipelines adds the sibling pipelines of spec to out, the results
// of spec's other aggregations at this level.
func (c *aggCtx) siblingPipelines(spec map[string]any, out map[string]any) error {
	ps, err := pipelinesOf(spec, siblingPipelineTypes)
	if err != nil || len(ps) == 0 {
		return err
	}
	for _, p := range ps {
		path := p.paths["_value"]
		gp := gapPolicyOf(p.body)
		i := strings.Index(path, ">")
		if i < 0 {
			return esErr(400, "action_request_validation_exception", "Validation Failed: 1: The first aggregation in buckets_path must be a multi-bucket aggregation for aggregation [%s] found :%s for buckets path: %s;", p.name, "", path)
		}
		agg, _ := out[path[:i]].(map[string]any)
		if agg == nil {
			return esErr(400, "illegal_argument_exception", "No aggregation found for path [%s]", path)
		}
		var buckets []map[string]any
		switch bs := agg["buckets"].(type) {
		case []any:
			for _, b := range bs {
				if m, ok := b.(map[string]any); ok {
					buckets = append(buckets, m)
				}
			}
		case map[string]any:
			for _, k := range sortedKeys(bs) {
				if m, ok := bs[k].(map[string]any); ok {
					m2 := map[string]any{"key": k}
					for kk, vv := range m {
						m2[kk] = vv
					}
					buckets = append(buckets, m2)
				}
			}
		}
		var vals []float64
		var keys []string
		for _, b := range buckets {
			v := bucketValue(b, path[i+1:], gp)
			if math.IsNaN(v) {
				continue
			}
			vals = append(vals, v)
			k := scalarString(b["key_as_string"])
			if _, ok := b["key_as_string"]; !ok {
				k = scalarString(toF(b["key"]))
			}
			keys = append(keys, k)
		}
		r, err := siblingValue(p, vals, keys)
		if err != nil {
			return err
		}
		out[p.name] = r
	}
	return nil
}

func siblingValue(p pipelineDef, vals []float64, keys []string) (map[string]any, error) {
	n := float64(len(vals))
	sum, mn, mx := 0.0, math.Inf(1), math.Inf(-1)
	for _, v := range vals {
		sum += v
		mn = math.Min(mn, v)
		mx = math.Max(mx, v)
	}
	nullable := func(x float64) any {
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil
		}
		return x
	}
	switch p.typ {
	case "avg_bucket":
		return map[string]any{"value": nullable(sum / n)}, nil
	case "sum_bucket":
		return map[string]any{"value": sum}, nil
	case "max_bucket", "min_bucket":
		best := mx
		if p.typ == "min_bucket" {
			best = mn
		}
		ks := []any{}
		for i, v := range vals {
			if v == best {
				ks = append(ks, keys[i])
			}
		}
		return map[string]any{"value": nullable(best), "keys": ks}, nil
	case "stats_bucket", "extended_stats_bucket":
		out := map[string]any{"count": len(vals), "min": nullable(mn), "max": nullable(mx), "avg": nullable(sum / n), "sum": sum}
		if p.typ == "extended_stats_bucket" {
			sigma := 2.0
			if v, ok := p.body["sigma"]; ok {
				sigma, _ = numVal(v)
			}
			sq := 0.0
			for _, v := range vals {
				sq += v * v
			}
			extendedStatsOut(out, len(vals), sum, sq, sigma)
		}
		return out, nil
	case "percentiles_bucket":
		pcts := []float64{1, 5, 25, 50, 75, 95, 99}
		if l, ok := p.body["percents"].([]any); ok {
			pcts = nil
			for _, x := range l {
				f, _ := numVal(x)
				pcts = append(pcts, f)
			}
		}
		sorted := append([]float64{}, vals...)
		sort.Float64s(sorted)
		at := func(pc float64) any {
			if len(sorted) == 0 {
				return nil
			}
			return sorted[int(math.Round(pc/100*float64(len(sorted)-1)))]
		}
		if p.body["keyed"] == false {
			var l []any
			for _, pc := range pcts {
				l = append(l, map[string]any{"key": pc, "value": at(pc)})
			}
			return map[string]any{"values": l}, nil
		}
		m := map[string]any{}
		for _, pc := range pcts {
			m[javaDouble(pc)] = at(pc)
		}
		return map[string]any{"values": m}, nil
	}
	return nil, nil
}

// javaDouble renders like Java's Double.toString for the usual values
// (percentile keys: "50.0", "99.9").
func javaDouble(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e7 {
		return strconv.FormatFloat(f, 'f', 1, 64)
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}
