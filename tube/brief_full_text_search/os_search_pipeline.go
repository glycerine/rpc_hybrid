package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Search pipelines (OpenSearch's /_search/pipeline, OPENSEARCH_DASH_SPEC
// §7, T4), measured against OpenSearch 3.10.1
// (test_vectors/os_search_pipeline/).
//
// A pipeline is stored verbatim, compacted, in the control plane's table
// brief-es under search_pipeline/<id>, like ingest pipelines and
// templates (DETAILED_DESIGN §20.3), so every node sees the same
// pipelines. It is validated when it is put, and parsed again for each
// search that uses it.
//
// A search uses, in this order of precedence:
//   - an inline pipeline in the body ("search_pipeline": {...}), or a
//     pipeline named in the body ("search_pipeline": "<id>");
//   - the search_pipeline parameter ("_none" for none);
//   - the index.search.default_pipeline setting of the target indices,
//     when the indices that set one all name the same pipeline (an index
//     without the setting does not count; "_none" counts as a name).
//
// Request processors (filter_query, script, oversample,
// neural_query_enricher) transform the parsed request after the target
// indices are resolved; response processors (rename_field, sort, split,
// collapse, truncate_hits) transform the rendered response. Phase-results
// processors (normalization-processor, score-ranker-processor) are
// validated and stored; they act only on hybrid queries, which Brief does
// not have, so they never change a result.
//
// verbose_pipeline (parameter or body key) adds processor_results and an
// empty profile; in verbose mode a failing processor is recorded and the
// pipeline goes on, as in OpenSearch.

const spPrefix = "search_pipeline/"

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) {
		for i := range a.routes {
			rt := &a.routes[i]
			if n := len(rt.pattern); n > 0 && rt.pattern[n-1] == "_search" {
				rt.params["search_pipeline"] = true
				rt.params["verbose_pipeline"] = true
			}
		}
		a.route("GET", "/_search/pipeline", "", a.spGet)
		a.route("GET", "/_search/pipeline/{id}", "", a.spGet)
		a.route("PUT", "/_search/pipeline/{id}", "", a.spPut)
		a.route("DELETE", "/_search/pipeline/{id}", "", a.spDelete)
	})
}

// ---------------- CRUD ----------------

func (a *esAPI) spGet(q *esReq) error {
	all, err := a.esList(q.ctx, spPrefix)
	if err != nil {
		return err
	}
	out := map[string]any{}
	for n, b := range all {
		if id := q.vars["id"]; id != "" && !matchAny(strings.Split(id, ","), n) {
			continue
		}
		var v any
		decodeJSONNumber(b, &v)
		out[n] = v
	}
	if len(out) == 0 {
		return q.json(404, map[string]any{})
	}
	return q.ok(out)
}

func (a *esAPI) spPut(q *esReq) error {
	id := q.vars["id"]
	if len(bytes.TrimSpace(q.body)) == 0 {
		return esErr(400, "parse_exception", "request body or source parameter is required")
	}
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	if _, err := parseSearchPipeline(id, body); err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, q.body); err != nil {
		return parseErr(err)
	}
	b := buf.Bytes()
	if err := a.esUpdate(q.ctx, spPrefix+id, func([]byte) ([]byte, error) { return b, nil }); err != nil {
		return err
	}
	return q.ack()
}

func (a *esAPI) spDelete(q *esReq) error {
	id := q.vars["id"]
	all, err := a.esList(q.ctx, spPrefix)
	if err != nil {
		return err
	}
	var hit []string
	for n := range all {
		if esGlob(id, n) {
			hit = append(hit, n)
		}
	}
	if len(hit) == 0 {
		return esErr(404, "resource_not_found_exception", "pipeline [%s] is missing", id)
	}
	for _, n := range hit {
		if err := a.esUpdate(q.ctx, spPrefix+n, func([]byte) ([]byte, error) { return nil, nil }); err != nil {
			return err
		}
	}
	return q.ack()
}

// ---------------- parsing and validation ----------------

type spPipeline struct {
	id               string
	req, resp, phase []*spProc
}

type spProc struct {
	typ, tag      string
	ignoreFailure bool

	query       any         // filter_query
	script      *scriptSpec // script
	factor      float64     // oversample
	prefix      string      // oversample, truncate_hits: context_prefix
	target      int         // truncate_hits: -1 when unset
	field       string      // rename_field, collapse, sort, split
	targetField string      // rename_field, sort, split
	ignoreMiss  bool        // rename_field
	desc        bool        // sort
	sep         string      // split
	keepTrail   bool        // split
}

var spKinds = map[string]map[string]bool{
	"request_processors":       {"filter_query": true, "script": true, "oversample": true, "neural_query_enricher": true},
	"response_processors":      {"rename_field": true, "truncate_hits": true, "collapse": true, "sort": true, "split": true},
	"phase_results_processors": {"normalization-processor": true, "score-ranker-processor": true},
}

// javaType names v's class as OpenSearch's messages do.
func javaType(v any) string {
	switch x := v.(type) {
	case string:
		return "java.lang.String"
	case bool:
		return "java.lang.Boolean"
	case map[string]any:
		return "java.util.HashMap"
	case []any:
		return "java.util.ArrayList"
	case nil:
		return "null"
	case json.Number:
		if _, err := strconv.ParseInt(x.String(), 10, 32); err == nil {
			return "java.lang.Integer"
		}
		if _, err := strconv.ParseInt(x.String(), 10, 64); err == nil {
			return "java.lang.Long"
		}
		return "java.lang.Double"
	case float64:
		if x == math.Trunc(x) && math.Abs(x) < 1<<31 {
			return "java.lang.Integer"
		}
		return "java.lang.Double"
	}
	return fmt.Sprintf("%T", v)
}

func spClassCast(v any, to string) *esError {
	from := javaType(v)
	return esErr(500, "class_cast_exception", "class %s cannot be cast to class %s (%s and %s are in module java.base of loader 'bootstrap')", from, to, from, to)
}

// spCfgErr is ConfigurationUtils' parse_exception.
func spCfgErr(ptype, prop, format string, args ...any) *esError {
	e := esErr(400, "parse_exception", "[%s] "+format, append([]any{prop}, args...)...)
	if ptype != "" {
		e = e.with("processor_type", ptype)
	}
	return e.with("property_name", prop)
}

func parseSearchPipeline(id string, body map[string]any) (*spPipeline, error) {
	p := &spPipeline{id: id}
	if d, ok := body["description"]; ok {
		if _, isStr := d.(string); !isStr {
			return nil, spCfgErr("", "description", "property isn't a string, but of type [%s]", javaType(d))
		}
	}
	var unknown []string
	for k := range body {
		switch k {
		case "description", "version", "request_processors", "response_processors", "phase_results_processors":
		default:
			unknown = append(unknown, k)
		}
	}
	for _, kind := range []string{"request_processors", "response_processors", "phase_results_processors"} {
		v, ok := body[kind]
		if !ok || v == nil {
			continue
		}
		l, isList := v.([]any)
		if !isList {
			return nil, spCfgErr("", kind, "property isn't a list, but of type [%s]", javaType(v))
		}
		for _, el := range l {
			m, isMap := el.(map[string]any)
			if !isMap {
				return nil, spClassCast(el, "java.util.Map")
			}
			types := make([]string, 0, len(m))
			for t := range m {
				types = append(types, t)
			}
			sort.Strings(types)
			for _, t := range types {
				if !spKinds[kind][t] {
					return nil, esErr(400, "illegal_argument_exception", "Invalid processor type %s", t)
				}
				cfg, isMap := m[t].(map[string]any)
				if !isMap {
					return nil, spClassCast(m[t], "java.util.Map")
				}
				pr, err := parseSPProc(t, cfg)
				if err != nil {
					return nil, err
				}
				switch kind {
				case "request_processors":
					p.req = append(p.req, pr)
				case "response_processors":
					p.resp = append(p.resp, pr)
				default:
					p.phase = append(p.phase, pr)
				}
			}
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return nil, esErr(400, "parse_exception", "pipeline [%s] doesn't support one or more provided configuration parameters %s", id, "["+strings.Join(unknown, ", ")+"]")
	}
	return p, nil
}

// spCfg reads a processor's configuration, consuming the keys it reads.
type spCfg struct {
	typ string
	m   map[string]any
}

func (c *spCfg) take(k string) (any, bool) {
	v, ok := c.m[k]
	delete(c.m, k)
	return v, ok && v != nil
}

func (c *spCfg) str(k string, required bool) (string, error) {
	v, ok := c.take(k)
	if !ok {
		if required {
			return "", spCfgErr(c.typ, k, "required property is missing")
		}
		return "", nil
	}
	s, isStr := v.(string)
	if !isStr {
		return "", spCfgErr(c.typ, k, "property isn't a string, but of type [%s]", javaType(v))
	}
	return s, nil
}

func (c *spCfg) boolean(k string) (bool, error) {
	v, ok := c.take(k)
	if !ok {
		return false, nil
	}
	b, isBool := v.(bool)
	if !isBool {
		return false, spCfgErr(c.typ, k, "property isn't a boolean, but of type [%s]", javaType(v))
	}
	return b, nil
}

func parseSPProc(typ string, raw map[string]any) (*spProc, error) {
	m := make(map[string]any, len(raw))
	for k, v := range raw {
		m[k] = v
	}
	pr := &spProc{typ: typ, target: -1}
	// the keys every processor has, read by the pipeline (no processor_type)
	common := &spCfg{m: m}
	var err error
	if pr.tag, err = common.str("tag", false); err != nil {
		return nil, err
	}
	if _, err = common.str("description", false); err != nil {
		return nil, err
	}
	if pr.ignoreFailure, err = common.boolean("ignore_failure"); err != nil {
		return nil, err
	}
	c := &spCfg{typ: typ, m: m}
	switch typ {
	case "filter_query":
		v, ok := c.take("query")
		if !ok {
			return nil, esErr(400, "illegal_argument_exception", "Did not specify the query property in processor of type filter_query")
		}
		if _, isMap := v.(map[string]any); !isMap {
			return nil, spCfgErr(typ, "query", "property isn't a map, but of type [%s]", javaType(v))
		}
		if _, err := compileQuery(v); err != nil {
			return nil, err
		}
		pr.query = v
	case "script":
		sm := map[string]any{}
		for _, k := range []string{"source", "id", "lang", "params", "options"} {
			if v, ok := c.take(k); ok {
				sm[k] = v
			}
		}
		if sm["source"] == nil && sm["id"] == nil {
			return nil, esErr(400, "illegal_argument_exception", "must specify either [source] for an inline script or [id] for a stored script")
		}
		if lang, _ := sm["lang"].(string); lang != "" && lang != "painless" {
			if lang == "expression" {
				return nil, esErr(400, "illegal_argument_exception", "expression engine does not know how to handle script context [search]")
			}
			return nil, esErr(400, "illegal_argument_exception", "script_lang not supported [%s]", lang)
		}
		if id, ok := sm["id"].(string); ok && sm["source"] == nil {
			return nil, esErr(400, "resource_not_found_exception", "unable to find script [%s] in cluster state", id)
		}
		s, serr := parseScript(sm)
		if serr != nil {
			return nil, serr
		}
		if _, err := compilePainlessCached(s.source); err != nil {
			e := unsupportedScript(s.source).with("processor_type", typ)
			return nil, e
		}
		pr.script = s
	case "oversample":
		v, ok := c.take("sample_factor")
		if !ok {
			return nil, spCfgErr(typ, "sample_factor", "required property is missing")
		}
		f, err := strconv.ParseFloat(scalarString(v), 64)
		if err != nil {
			return nil, spCfgErr(typ, "sample_factor", "property cannot be converted to a double [%s]", scalarString(v))
		}
		if f < 1 {
			return nil, spCfgErr(typ, "sample_factor", "Value must be >= 1.0")
		}
		pr.factor = f
		if pr.prefix, err = c.str("context_prefix", false); err != nil {
			return nil, err
		}
	case "truncate_hits":
		if v, ok := c.take("target_size"); ok {
			n, err := strconv.Atoi(scalarString(v))
			if err != nil {
				return nil, spCfgErr(typ, "target_size", "property cannot be converted to an int [%s]", scalarString(v))
			}
			if n < 0 {
				return nil, spCfgErr(typ, "target_size", "Value must be >= 0")
			}
			pr.target = n
		}
		if pr.prefix, err = c.str("context_prefix", false); err != nil {
			return nil, err
		}
	case "rename_field":
		if pr.field, err = c.str("field", true); err != nil {
			return nil, err
		}
		if pr.targetField, err = c.str("target_field", true); err != nil {
			return nil, err
		}
		if pr.ignoreMiss, err = c.boolean("ignore_missing"); err != nil {
			return nil, err
		}
	case "collapse":
		if pr.field, err = c.str("field", true); err != nil {
			return nil, err
		}
	case "sort":
		if pr.field, err = c.str("field", true); err != nil {
			return nil, err
		}
		order, err := c.str("order", false)
		if err != nil {
			return nil, err
		}
		switch order {
		case "", "asc":
		case "desc":
			pr.desc = true
		default:
			return nil, spCfgErr(typ, "order", "Sort direction [%s] not recognized. Valid values are: [asc, desc]", order)
		}
		if pr.targetField, err = c.str("target_field", false); err != nil {
			return nil, err
		}
	case "split":
		if pr.field, err = c.str("field", true); err != nil {
			return nil, err
		}
		if pr.sep, err = c.str("separator", true); err != nil {
			return nil, err
		}
		if pr.keepTrail, err = c.boolean("preserve_trailing"); err != nil {
			return nil, err
		}
		if pr.targetField, err = c.str("target_field", false); err != nil {
			return nil, err
		}
	case "neural_query_enricher":
		// sets model ids of neural queries, which Brief does not have
		if _, err = c.str("default_model_id", false); err != nil {
			return nil, err
		}
		if v, ok := c.take("neural_field_default_id"); ok {
			if _, isMap := v.(map[string]any); !isMap {
				return nil, spCfgErr(typ, "neural_field_default_id", "property isn't a map, but of type [%s]", javaType(v))
			}
		}
	case "normalization-processor":
		if err := spNormalization(c); err != nil {
			return nil, err
		}
	case "score-ranker-processor":
		if v, ok := c.take("combination"); ok {
			if cm, isMap := v.(map[string]any); isMap {
				if t, ok := cm["technique"]; ok && t != "rrf" {
					return nil, esErr(400, "illegal_argument_exception", "provided combination technique is not supported")
				}
			}
		}
	}
	if pr.targetField == "" {
		pr.targetField = pr.field
	}
	if len(m) > 0 {
		var ks []string
		for k := range m {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		return nil, esErr(400, "parse_exception", "processor [%s] doesn't support one or more provided configuration parameters: [%s]", typ, strings.Join(ks, ", "))
	}
	return pr, nil
}

// spNormalization validates the neural-search plugin's
// normalization-processor configuration.
func spNormalization(c *spCfg) error {
	norm := "min_max"
	if v, ok := c.take("normalization"); ok {
		if m, isMap := v.(map[string]any); isMap {
			if t, ok := m["technique"].(string); ok {
				norm = t
			}
		}
	}
	switch norm {
	case "min_max", "l2", "z_score":
	default:
		return esErr(400, "illegal_argument_exception", "provided normalization technique is not supported")
	}
	comb := "arithmetic_mean"
	var params map[string]any
	if v, ok := c.take("combination"); ok {
		if m, isMap := v.(map[string]any); isMap {
			if t, ok := m["technique"].(string); ok {
				comb = t
			}
			params, _ = m["parameters"].(map[string]any)
		}
	}
	switch comb {
	case "arithmetic_mean", "geometric_mean", "harmonic_mean", "rrf":
	default:
		return esErr(400, "illegal_argument_exception", "provided combination technique is not supported")
	}
	supported := "harmonic_mean, geometric_mean, arithmetic_mean"
	if norm == "z_score" {
		supported = "arithmetic_mean"
	}
	if !strings.Contains(supported, comb) {
		return esErr(400, "illegal_argument_exception", "provided combination technique %s is not supported for normalization technique %s. Supported techniques are: %s", comb, norm, supported)
	}
	if w, ok := params["weights"]; ok {
		l, _ := w.([]any)
		var sum float64
		var shown []string
		for _, x := range l {
			n, isNum := x.(json.Number)
			if !isNum {
				return esErr(400, "illegal_argument_exception", "parameter [weights] must be a collection of numbers")
			}
			f, _ := n.Float64()
			sum += f
			shown = append(shown, javaFloat(f))
		}
		if math.Abs(sum-1) > 0.01 {
			return esErr(400, "illegal_argument_exception", "sum of weights for combination must be equal to 1.0, submitted weights: [%s]", strings.Join(shown, ", "))
		}
	}
	return nil
}

// javaFloat renders f as Java's Float.toString does for ordinary values.
func javaFloat(f float64) string {
	s := strconv.FormatFloat(f, 'f', -1, 32)
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}

// ---------------- resolution ----------------

// spReq is a search's pipeline state (esSearchReq.sp).
type spReq struct {
	explicit         bool // named (even _none) or inline: index defaults do not apply
	p                *spPipeline
	verbose          bool
	fromSet, sizeSet bool
	done             bool
	ctx              map[string]any // the pipeline processing context (original_size)
	results          []any          // verbose processor_results
}

// spResolve takes the pipeline a search names: the body's search_pipeline
// and verbose_pipeline keys (removed from body, which is then parsed as
// usual) and, when q is not nil, its parameters.
func (a *esAPI) spResolve(ctx context.Context, q *esReq, body map[string]any) (*spReq, error) {
	sp := &spReq{ctx: map[string]any{}}
	named := ""
	if q != nil {
		named = q.param("search_pipeline")
		if _, ok := q.params["verbose_pipeline"]; ok {
			switch v := q.param("verbose_pipeline"); v {
			case "", "true":
				sp.verbose = true
			case "false":
			default:
				return nil, esErr(400, "illegal_argument_exception", "Failed to parse value [%s] as only [true] or [false] are allowed.", v)
			}
		}
		sp.fromSet = q.param("from") != ""
		sp.sizeSet = q.param("size") != ""
	}
	if body == nil {
		body = map[string]any{}
	}
	_, f := body["from"]
	_, s := body["size"]
	sp.fromSet, sp.sizeSet = sp.fromSet || f, sp.sizeSet || s
	if v, ok := body["verbose_pipeline"]; ok {
		delete(body, "verbose_pipeline")
		b, isBool := v.(bool)
		if !isBool {
			return nil, esErr(400, "illegal_argument_exception", "Failed to parse value [%s] as only [true] or [false] are allowed.", scalarString(v))
		}
		sp.verbose = sp.verbose || b
	}
	inline, hasInline := body["search_pipeline"]
	delete(body, "search_pipeline")
	if hasInline {
		switch x := inline.(type) {
		case map[string]any:
			if named != "" {
				return nil, esErr(400, "illegal_argument_exception", "Both named and inline search pipeline were specified. Please only specify one or the other.")
			}
			p, err := parseSearchPipeline("_ad_hoc_pipeline", x)
			if err != nil {
				return nil, err
			}
			sp.explicit, sp.p = true, p
			return sp, nil
		case string:
			if named == "" {
				named = x
			}
		}
	}
	if named != "" {
		sp.explicit = true
		p, err := a.spLoad(ctx, named)
		if err != nil {
			return nil, err
		}
		sp.p = p
	}
	return sp, nil
}

// spLoad reads a stored pipeline; "_none" is no pipeline.
func (a *esAPI) spLoad(ctx context.Context, id string) (*spPipeline, error) {
	if id == "_none" {
		return nil, nil
	}
	b, _, err := a.esGetRaw(ctx, spPrefix+id)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, esErr(400, "illegal_argument_exception", "Pipeline %s is not defined", id)
	}
	var m map[string]any
	if err := decodeJSONNumber(b, &m); err != nil {
		return nil, err
	}
	return parseSearchPipeline(id, m)
}

// spBegin is runSearch's hook once the target indices are known: it
// picks the index default pipeline when the request named none, and runs
// the request processors on r.
func (a *esAPI) spBegin(ctx context.Context, st *esState, names []string, r *esSearchReq) error {
	if r.sp == nil {
		r.sp = &spReq{ctx: map[string]any{}, fromSet: true, sizeSet: true}
	}
	sp := r.sp
	if sp.done {
		return nil
	}
	sp.done = true
	if !sp.explicit {
		ids := map[string]bool{}
		for _, n := range names {
			if d := st.defs[n]; d != nil {
				if id, ok := d.Settings["index.search.default_pipeline"]; ok && id != "" {
					ids[id] = true
				}
			}
		}
		if len(ids) == 1 {
			for id := range ids {
				p, err := a.spLoad(ctx, id)
				if err != nil {
					return err
				}
				sp.p = p
			}
		}
	}
	if sp.p == nil {
		if sp.verbose {
			return esErr(400, "illegal_argument_exception", "The 'verbose pipeline' option requires a search pipeline to be defined.")
		}
		return nil
	}
	for _, pr := range sp.p.req {
		var in any
		if sp.verbose {
			in = sp.view(r)
		}
		start := time.Now()
		err := pr.request(r, sp)
		if err != nil && !sp.verbose && !pr.ignoreFailure {
			return err
		}
		if sp.verbose {
			var out any
			if err == nil {
				out = sp.view(r)
			}
			sp.record(pr, start, err, in, out)
		}
	}
	return nil
}

// spEnd is runSearch's hook on the rendered response: the response
// processors, then the verbose processor_results.
func (a *esAPI) spEnd(r *esSearchReq, resp map[string]any) (map[string]any, error) {
	if r.sp == nil || r.sp.p == nil {
		return resp, nil
	}
	sp := r.sp
	hobj, _ := resp["hits"].(map[string]any)
	var hits []any
	if hobj != nil {
		hits, _ = hobj["hits"].([]any)
	}
	if len(sp.p.resp) > 0 {
		// processors edit _source as a map; hits carry it as stored bytes
		for _, h := range hits {
			if hm, ok := h.(map[string]any); ok {
				if raw, ok := hm["_source"].(json.RawMessage); ok {
					var m map[string]any
					if decodeJSONNumber(raw, &m) == nil && m != nil {
						hm["_source"] = m
					}
				}
			}
		}
	}
	for _, pr := range sp.p.resp {
		var in any
		if sp.verbose {
			in = spCopy(hits)
		}
		start := time.Now()
		out, err := pr.response(hits, sp)
		if err != nil && !sp.verbose && !pr.ignoreFailure {
			return nil, err
		}
		if err == nil {
			hits = out
		}
		if sp.verbose {
			var o any
			if err == nil {
				o = spCopy(hits)
			}
			sp.record(pr, start, err, in, o)
		}
	}
	if hobj != nil {
		if hits == nil {
			hits = []any{}
		}
		hobj["hits"] = hits
	}
	if sp.verbose {
		if _, ok := resp["profile"]; !ok {
			resp["profile"] = map[string]any{"shards": []any{}}
		}
		resp["processor_results"] = sp.results
		if sp.results == nil {
			resp["processor_results"] = []any{}
		}
	}
	return resp, nil
}

func (sp *spReq) record(pr *spProc, start time.Time, err error, in, out any) {
	m := map[string]any{"processor_name": pr.typ, "duration_millis": time.Since(start).Milliseconds(),
		"status": "success", "input_data": in, "output_data": out}
	if pr.tag != "" {
		m["tag"] = pr.tag
	}
	if err != nil {
		m["status"] = "fail"
		m["error"] = toESError(err).Reason
	}
	sp.results = append(sp.results, osOrdered{m: m, order: []string{"processor_name", "tag", "duration_millis", "status", "error", "input_data", "output_data"}})
}

// view is the search source as a request processor sees it (verbose
// input_data and output_data), in Brief's form of the request.
func (sp *spReq) view(r *esSearchReq) map[string]any {
	m := map[string]any{}
	if sp.verbose {
		m["verbose_pipeline"] = true
	}
	if sp.fromSet {
		m["from"] = r.from
	}
	if sp.sizeSet {
		m["size"] = r.size
	}
	if r.query != nil {
		m["query"] = spCopy(r.query)
	}
	if r.postFilter != nil {
		m["post_filter"] = spCopy(r.postFilter)
	}
	if r.sort != nil {
		m["sort"] = spCopy(r.sort)
	}
	if r.minScore != nil {
		m["min_score"] = *r.minScore
	}
	if r.terminateAfter > 0 {
		m["terminate_after"] = r.terminateAfter
	}
	if r.version {
		m["version"] = true
	}
	if r.seqNoPrimaryTerm {
		m["seq_no_primary_term"] = true
	}
	if r.trackScores {
		m["track_scores"] = true
	}
	return m
}

func spCopy(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var out any
	decodeJSONNumber(b, &out)
	return out
}

func spContextKey(prefix string) string {
	if prefix == "" {
		return "original_size"
	}
	return prefix + ".original_size"
}

// ---------------- request processors ----------------

func (pr *spProc) request(r *esSearchReq, sp *spReq) error {
	switch pr.typ {
	case "filter_query":
		fq := spCopy(pr.query)
		b := map[string]any{"filter": []any{fq}}
		if r.query != nil {
			b["must"] = []any{r.query}
		}
		r.query = map[string]any{"bool": b}
	case "oversample":
		orig := r.size
		if !sp.sizeSet {
			orig = 10
		}
		sp.ctx[spContextKey(pr.prefix)] = orig
		r.size = int(math.Ceil(float64(orig) * pr.factor))
		sp.sizeSet = true
	case "script":
		return pr.runScript(r, sp)
	}
	return nil
}

// the keys of OpenSearch's SearchRequestMap, which is what ctx._source is
// to a search request script
var spScriptKeys = map[string]string{
	"from": "int", "size": "int", "terminate_after": "int", "track_total_hits": "int",
	"explain": "bool", "version": "bool", "seq_no_primary_term": "bool", "track_scores": "bool", "profile": "bool",
	"min_score": "float",
}

var spScriptKeyRe = regexp.MustCompile(`ctx\._source(?:\.([A-Za-z_][A-Za-z_0-9]*)|\[\s*['"]([^'"]*)['"]\s*\])`)

func spScriptErr(src string, cause *esError) *esError {
	e := esErr(400, "script_exception", "runtime error").with("script", src).with("lang", "painless")
	e.Cause = cause
	e.RootCause = []any{map[string]any{"type": cause.Type, "reason": cause.Reason}}
	e.Coord = true
	return e
}

func (pr *spProc) runScript(r *esSearchReq, sp *spReq) error {
	src := pr.script.source
	for _, m := range spScriptKeyRe.FindAllStringSubmatch(src, -1) {
		k := m[1] + m[2]
		if _, ok := spScriptKeys[k]; !ok {
			return spScriptErr(src, esErr(400, "search_request_map_processing_exception", "Unsupported key: %s", k))
		}
	}
	from, size := r.from, r.size
	if !sp.fromSet {
		from = -1
	}
	if !sp.sizeSet {
		size = -1
	}
	var tth any
	switch tt := r.trackTotal.(type) {
	case bool:
		tth = -1
		if tt {
			tth = math.MaxInt32
		}
	default:
		n, _ := strconv.Atoi(scalarString(tt))
		tth = n
	}
	var minScore any
	if r.minScore != nil {
		minScore = *r.minScore
	}
	before := map[string]any{"from": from, "size": size, "terminate_after": r.terminateAfter, "track_total_hits": tth,
		"explain": nil, "version": r.version, "seq_no_primary_term": r.seqNoPrimaryTerm, "track_scores": r.trackScores,
		"profile": false, "min_score": minScore}
	m := map[string]any{}
	for k, v := range before {
		switch x := v.(type) {
		case int:
			m[k] = json.Number(strconv.Itoa(x))
		case float64:
			m[k] = jsonNum(x)
		default:
			m[k] = v
		}
	}
	out, _, ok, serr := painlessUpdateScript(pr.script, m, "none")
	if serr != nil {
		return serr
	}
	if !ok {
		return unsupportedScript(src)
	}
	for k, kind := range spScriptKeys {
		v := out[k]
		if fmt.Sprint(v) == fmt.Sprint(before[k]) {
			continue
		}
		switch kind {
		case "int":
			n, isNum := v.(json.Number)
			i, err := strconv.Atoi(string(n))
			if !isNum || err != nil {
				return spScriptErr(src, spClassCast(v, "java.lang.Integer"))
			}
			switch k {
			case "from":
				r.from, sp.fromSet = i, true
			case "size":
				r.size, sp.sizeSet = i, true
			case "terminate_after":
				r.terminateAfter = i
			case "track_total_hits":
				switch i {
				case -1:
					r.trackTotal = false
				case math.MaxInt32:
					r.trackTotal = true
				default:
					r.trackTotal = n
				}
			}
		case "bool":
			b, isBool := v.(bool)
			if !isBool {
				return spScriptErr(src, spClassCast(v, "java.lang.Boolean"))
			}
			switch k {
			case "version":
				r.version = b
			case "seq_no_primary_term":
				r.seqNoPrimaryTerm = b
			case "track_scores":
				r.trackScores = b
			}
		case "float":
			n, isNum := v.(json.Number)
			f, err := n.Float64()
			if !isNum || err != nil {
				return spScriptErr(src, spClassCast(v, "java.lang.Float"))
			}
			r.minScore = &f
		}
	}
	return nil
}

// ---------------- response processors ----------------

func spHit(h any) (id string, src map[string]any, fields map[string]any) {
	m, _ := h.(map[string]any)
	if m == nil {
		return "", nil, nil
	}
	id = scalarString(m["_id"])
	src, _ = m["_source"].(map[string]any)
	fields, _ = m["fields"].(map[string]any)
	return
}

func (pr *spProc) response(hits []any, sp *spReq) ([]any, error) {
	switch pr.typ {
	case "truncate_hits":
		n := pr.target
		if n < 0 {
			key := spContextKey(pr.prefix)
			v, ok := sp.ctx[key]
			if !ok {
				return nil, esErr(500, "illegal_state_exception", "Must specify target_size unless an earlier processor set %s", key)
			}
			n = v.(int)
		}
		if len(hits) > n {
			hits = hits[:n]
		}
	case "rename_field":
		found := false // as OpenSearch: once one hit has the field, the rest may lack it
		for _, h := range hits {
			id, src, fields := spHit(h)
			if v, ok := src[pr.field]; ok && src != nil {
				found = true
				delete(src, pr.field)
				src[pr.targetField] = v
			}
			if v, ok := fields[pr.field]; ok && fields != nil {
				found = true
				delete(fields, pr.field)
				fields[pr.targetField] = v
			}
			if !found && !pr.ignoreMiss {
				return nil, esErr(400, "illegal_argument_exception", "Document with id %s is missing field %s", id, pr.field)
			}
		}
	case "collapse":
		seen := map[string]bool{}
		var kept []any
		for _, h := range hits {
			id, src, fields := spHit(h)
			var v any
			if fv, ok := fields[pr.field]; ok {
				l, _ := fv.([]any)
				if len(l) > 1 {
					return nil, esErr(500, "illegal_state_exception", "Failed to collapse %s: doc has multiple values for field %s", id, pr.field)
				}
				if len(l) == 1 {
					v = l[0]
				}
			} else if src != nil {
				v = spPath(src, pr.field)
			}
			k := spKey(v)
			if !seen[k] {
				seen[k] = true
				kept = append(kept, h)
			}
		}
		hits = kept
	case "sort":
		for _, h := range hits {
			_, src, fields := spHit(h)
			if fv, ok := fields[pr.field]; ok {
				l, _ := fv.([]any)
				s, err := pr.sorted(l)
				if err != nil {
					return nil, err
				}
				fields[pr.targetField] = s
			}
			if l, ok := src[pr.field].([]any); ok {
				s, err := pr.sorted(l)
				if err != nil {
					return nil, err
				}
				src[pr.targetField] = s
			}
		}
	case "split":
		re, err := regexp.Compile(pr.sep)
		if err != nil {
			return nil, esErr(400, "pattern_syntax_exception", "%v", err)
		}
		for _, h := range hits {
			_, src, _ := spHit(h)
			if s, ok := src[pr.field].(string); ok {
				src[pr.targetField] = spSplit(re, s, pr.keepTrail)
			}
		}
	}
	return hits, nil
}

// spPath is ObjectPath.eval: a dotted path through objects.
func spPath(m map[string]any, path string) any {
	var cur any = m
	for _, p := range strings.Split(path, ".") {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = mm[p]
	}
	return cur
}

// spKey is a collapse key with Java's equality: values of different types
// never collapse together.
func spKey(v any) string {
	b, _ := json.Marshal(v)
	return fmt.Sprintf("%T:%s", v, b)
}

func (pr *spProc) sorted(l []any) ([]any, error) {
	out := append(make([]any, 0, len(l)), l...)
	allStr, allNum := true, true
	for _, v := range out {
		switch v.(type) {
		case nil:
			return nil, esErr(400, "illegal_argument_exception", "field [%s] contains a null value.]", pr.field)
		case string:
			allNum = false
		case json.Number, float64:
			allStr = false
		default:
			return nil, esErr(400, "illegal_argument_exception", "field [%s] of type [%s] is not comparable.]", pr.field, javaType(v))
		}
	}
	if !allStr && !allNum {
		return nil, esErr(500, "class_cast_exception", "field [%s] mixes strings and numbers", pr.field)
	}
	num := func(v any) float64 {
		f, _ := strconv.ParseFloat(scalarString(v), 64)
		return f
	}
	sort.SliceStable(out, func(i, j int) bool {
		var less bool
		if allStr && len(out) > 0 {
			a, b := out[i].(string), out[j].(string)
			if pr.desc {
				return a > b
			}
			less = a < b
		} else {
			a, b := num(out[i]), num(out[j])
			if pr.desc {
				return a > b
			}
			less = a < b
		}
		return less
	})
	return out, nil
}

// spSplit is Java's String.split(regex, preserveTrailing ? -1 : 0).
func spSplit(re *regexp.Regexp, s string, keepTrailing bool) []any {
	parts := re.Split(s, -1)
	if len(parts) == 1 {
		return []any{s}
	}
	if len(parts) > 0 && parts[0] == "" {
		if loc := re.FindStringIndex(s); loc != nil && loc[1] == 0 {
			parts = parts[1:] // a zero-width match at the start makes no leading empty string
		}
	}
	if !keepTrailing {
		for len(parts) > 0 && parts[len(parts)-1] == "" {
			parts = parts[:len(parts)-1]
		}
	}
	out := make([]any, len(parts))
	for i, p := range parts {
		out[i] = p
	}
	return out
}
