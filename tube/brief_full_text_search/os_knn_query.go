package brief

import (
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// The knn query, knn_score and the Painless vector functions (the
// opensearch-knn plugin, os_knn.go). Each shard computes its exact top k
// (or, for a radial search, every vector within min_score or
// max_distance) over the documents it scans, the filter applied first, as
// the plugin's efficient filtering does; the coordinator then merges the
// shards' hits by score and pages them by size, so a search returns up to
// k hits per shard, as OpenSearch's does.

// knnQueryKeys are the knn query's parameters (KNNQueryBuilderParser).
var knnQueryKeys = map[string]bool{"vector": true, "k": true, "min_score": true, "max_distance": true, "filter": true,
	"boost": true, "_name": true, "method_parameters": true, "rescore": true, "expand_nested_docs": true}

// knnQuery is a compiled knn query.
type knnQuery struct {
	field    string
	vec      []float64
	k        int
	minScore *float64
	maxDist  *float64
	filter   esQuery
	boost    float64
	expand   bool

	mu   sync.Mutex
	env  *esEnv
	hits map[*DocRec]knnHit
	tops map[*esDoc]bool // the documents scanned (not nested children)
}

type knnHit struct {
	score float64
	child uintptr // nested: the best child object (0: none)
}

func knnParseErr(field string, cause *esError) *esError {
	e := esErr(400, "x_content_parse_exception", "[1:1] [knn] failed to parse field [%s]", field)
	e.Cause = cause
	if cause.Type == "parsing_exception" { // an OpenSearchException: the root cause
		e.RootCause = []any{map[string]any{"type": cause.Type, "reason": cause.Reason}}
	}
	return e
}

// compileKNN compiles {"<field>": {vector, k, ...}}.
func compileKNN(bm map[string]any) (esQuery, error) {
	keys := sortedKeys(bm)
	if len(keys) > 1 {
		return nil, qErr("[knn] query doesn't support multiple fields, found [%s] and [%s]", keys[0], keys[1])
	}
	if len(keys) == 0 {
		return nil, esErr(400, "illegal_argument_exception", "[knn] requires query vector")
	}
	field := keys[0]
	p, ok := bm[field].(map[string]any)
	if !ok {
		return nil, qErr("[knn] malformed query, expected [START_OBJECT] but found [VALUE]")
	}
	for _, k := range sortedKeys(p) {
		if !knnQueryKeys[k] {
			return nil, esErr(400, "x_content_parse_exception", "[1:1] [knn] unknown field [%s]", k)
		}
	}
	q := &knnQuery{field: field, boost: boostOf(p)}
	if mp, ok := p["method_parameters"].(map[string]any); ok {
		for _, k := range sortedKeys(mp) {
			if k != "ef_search" && k != "nprobes" {
				return nil, knnParseErr("method_parameters", qErr("[knn] unknown method parameter found [%s]", k))
			}
		}
	}
	vv, ok := p["vector"]
	if !ok {
		return nil, esErr(400, "illegal_argument_exception", "[knn] requires query vector")
	}
	for _, x := range asList(vv) {
		f, err := strconv.ParseFloat(scalarString(x), 64)
		if err != nil {
			return nil, knnParseErr("vector", esErr(400, "number_format_exception", "For input string: \"%s\"", scalarString(x)))
		}
		q.vec = append(q.vec, f)
	}
	n := 0
	if v, ok := p["k"]; ok {
		n++
		q.k, _ = strconv.Atoi(scalarString(v))
	}
	if v, ok := p["min_score"]; ok {
		n++
		f, _ := strconv.ParseFloat(scalarString(v), 64)
		q.minScore = &f
	}
	if v, ok := p["max_distance"]; ok {
		n++
		f, _ := strconv.ParseFloat(scalarString(v), 64)
		q.maxDist = &f
	}
	if n != 1 {
		return nil, esErr(400, "illegal_argument_exception", "[knn] requires exactly one of k, distance or score to be set")
	}
	if _, ok := p["k"]; ok && (q.k <= 0 || q.k > 10000) {
		return nil, esErr(400, "illegal_argument_exception", "[knn] requires k to be in the range (0, 10000]")
	}
	if q.minScore != nil && *q.minScore <= 0 {
		return nil, esErr(400, "illegal_argument_exception", "[knn] requires minScore to be greater than 0")
	}
	if fv, ok := p["filter"]; ok {
		f, err := compileQuery(fv)
		if err != nil {
			if ee, ok := err.(*esError); ok {
				return nil, knnParseErr("filter", ee)
			}
			return nil, err
		}
		q.filter = f
	}
	q.expand = p["expand_nested_docs"] == true
	return q, nil
}

// knnQueryVector converts q.vec for f: bytes for byte and binary fields.
func knnFloat32(v []float64) []float32 {
	out := make([]float32, len(v))
	for i, x := range v {
		out[i] = float32(x)
	}
	return out
}

// knnQueryShardError is why a knn query fails a shard of an index with
// env's mapping (os_query_check.go): KNNQueryBuilder.doToQuery's checks.
func knnQueryShardError(bm map[string]any, env *esEnv) qsErr {
	keys := sortedKeys(bm)
	if len(keys) != 1 {
		return qsErr{}
	}
	field := keys[0]
	p, _ := bm[field].(map[string]any)
	fail := func(format string, args ...any) qsErr {
		why := fmt.Sprintf(format, args...)
		return qsErr{reason: "failed to create query: " + why, causeType: "illegal_argument_exception", cause: why}
	}
	ef := env.field(field)
	f := knnFieldOf(ef)
	if f == nil {
		return fail("Field '%s' is not knn_vector type.", field)
	}
	if f.Model != "" {
		return qsErr{}
	}
	if !f.ANN {
		return fail("Field '%s' is not built for ANN search.", field)
	}
	if p["expand_nested_docs"] == true && ef.Nested == "" {
		return fail("Invalid value provided for the [expand_nested_docs] field. [expand_nested_docs] is only supported with a nested field.")
	}
	var vec []float64
	for _, x := range asList(p["vector"]) {
		v, _ := strconv.ParseFloat(scalarString(x), 64)
		vec = append(vec, v)
	}
	if e := knnCheckQueryVector(f, vec); e != "" {
		return fail("%s", e)
	}
	if mp, ok := p["method_parameters"].(map[string]any); ok && f.Engine == "faiss" && f.Method == "hnsw" {
		for _, k := range sortedKeys(mp) {
			if k != "ef_search" {
				kind := "k"
				if p["min_score"] != nil || p["max_distance"] != nil {
					kind = "radial"
				}
				return fail("Parameters not valid for [FAISS]:[hnsw]:[%s] combination: [Validation Failed: 1: Unknown parameter '%s' found;]", kind, k)
			}
		}
	}
	return qsErr{}
}

// knnCheckQueryVector is why vec does not fit f ("" when it does).
func knnCheckQueryVector(f *knnField, vec []float64) string {
	dim := len(vec)
	if f.DataType == "binary" {
		dim *= 8
	}
	if dim != f.Dim {
		return fmt.Sprintf("Query vector has invalid dimension: %d. Dimension should be: %d", dim, f.Dim)
	}
	if f.DataType == "byte" || f.DataType == "binary" {
		for _, x := range vec {
			if x != math.Trunc(x) {
				return fmt.Sprintf("[data_type] field was set as [%s] in index mapping. But, KNN vector values are floats instead of byte integers", f.DataType)
			}
		}
		for _, x := range vec {
			if x < -128 || x > 127 {
				return fmt.Sprintf("[data_type] field was set as [%s] in index mapping. But, KNN vector values are not within in the byte range [-128, 127]", f.DataType)
			}
		}
	}
	if f.Space == "cosinesimil" {
		zero := true
		for _, x := range vec {
			if x != 0 {
				zero = false
			}
		}
		if zero {
			return "Cannot normalize a zero-length vector"
		}
	}
	return ""
}

// knnVectorOf reads one vector value (a JSON array of numbers).
func knnVectorOf(v any, f *knnField) []float32 {
	l, ok := v.([]any)
	if !ok || len(l) == 0 {
		return nil
	}
	out := make([]float32, 0, len(l))
	for _, x := range l {
		fv, err := strconv.ParseFloat(scalarString(x), 64)
		if err != nil {
			return nil
		}
		out = append(out, float32(fv))
	}
	if f != nil && f.DataType == "half_float" {
		for i := range out {
			out[i] = knnHalf(out[i])
		}
	}
	return out
}

// knnPathValue is the value at a dotted path below obj (objects only).
func knnPathValue(obj map[string]any, path string) any {
	if v, ok := obj[path]; ok {
		return v
	}
	for i := 0; i < len(path); i++ {
		if path[i] == '.' {
			if sub, ok := obj[path[:i]].(map[string]any); ok {
				if v := knnPathValue(sub, path[i+1:]); v != nil {
					return v
				}
			}
		}
	}
	return nil
}

// knnChildren is a document's objects under the nested path.
func knnChildren(src map[string]any, nested string) []map[string]any {
	var out []map[string]any
	for _, x := range fieldValues(src, nested) {
		if m, ok := x.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

// knnParentView is d without its nested objects: the knn filter runs on
// the top-level Lucene document, where nested fields have no values.
func knnParentView(e *esEnv, d *esDoc) *esDoc {
	var strip func(obj map[string]any, prefix string) map[string]any
	strip = func(obj map[string]any, prefix string) map[string]any {
		out := make(map[string]any, len(obj))
		for k, v := range obj {
			p := k
			if prefix != "" {
				p = prefix + "." + k
			}
			if f := e.fields[p]; f != nil && f.Type == "nested" {
				continue
			}
			if m, ok := v.(map[string]any); ok {
				v = strip(m, p)
			}
			out[k] = v
		}
		return out
	}
	return &esDoc{index: d.index, rec: d.rec, src: strip(d.src, ""), ord: d.ord}
}

func knnMapID(m map[string]any) uintptr { return reflect.ValueOf(m).Pointer() }

// prepare computes the shard's hits on the first document it sees.
func (q *knnQuery) prepare(e *esEnv) {
	if q.env == e {
		return
	}
	q.env = e
	q.hits = map[*DocRec]knnHit{}
	q.tops = map[*esDoc]bool{}
	ef := e.field(q.field)
	f := knnFieldOf(ef)
	if e.stats == nil {
		return
	}
	for _, d := range e.stats.allDocs() {
		q.tops[d] = true
	}
	if f == nil || f.Model != "" || knnCheckQueryVector(f, q.vec) != "" {
		return
	}
	qv := knnFloat32(q.vec)
	nested := ef.Nested
	if nested != "" && q.k == 0 {
		return // a radial search on a nested field finds nothing (as 3.10.1)
	}
	type cand struct {
		d     *esDoc
		score float64
		child uintptr
	}
	var cands []cand
	for _, d := range e.stats.allDocs() {
		if q.filter != nil {
			if ok, _ := q.filter.match(e, knnParentView(e, d)); !ok {
				continue
			}
		}
		best, child, found := 0.0, uintptr(0), false
		consider := func(v any, id uintptr) {
			dv := knnVectorOf(v, f)
			if len(dv) != len(qv) {
				return
			}
			if q.maxDist != nil {
				// faiss' range search keeps distances strictly within the
				// radius; Lucene's similarity threshold is inclusive
				dist := knnDistance(f.Space, qv, dv)
				if dist > *q.maxDist || f.Engine == "faiss" && dist == *q.maxDist {
					return
				}
			}
			s := knnSpaceScore(f.Space, qv, dv)
			if q.minScore != nil && s < *q.minScore {
				return
			}
			if !found || s > best {
				best, child, found = s, id, true
			}
		}
		if nested != "" {
			rest := strings.TrimPrefix(q.field, nested+".")
			for _, c := range knnChildren(d.src, nested) {
				consider(knnPathValue(c, rest), knnMapID(c))
			}
		} else {
			consider(knnPathValue(d.src, q.field), 0)
		}
		if found {
			cands = append(cands, cand{d, best, child})
		}
	}
	if q.k > 0 {
		sort.SliceStable(cands, func(i, j int) bool { return cands[i].score > cands[j].score })
		if len(cands) > q.k {
			cands = cands[:q.k]
		}
	}
	for _, c := range cands {
		q.hits[c.d.rec] = knnHit{score: c.score, child: c.child}
	}
}

func (q *knnQuery) match(e *esEnv, d *esDoc) (bool, float64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.prepare(e)
	h, ok := q.hits[d.rec]
	if !ok {
		return false, 0
	}
	if h.child == 0 {
		return true, h.score * q.boost
	}
	// a nested field: only within the nested query, on a child
	if q.tops[d] {
		return false, 0
	}
	ef := e.field(q.field)
	f := knnFieldOf(ef)
	for _, c := range knnChildren(d.src, ef.Nested) {
		if !q.expand {
			if knnMapID(c) == h.child {
				return true, h.score * q.boost
			}
			continue
		}
		dv := knnVectorOf(knnPathValue(c, strings.TrimPrefix(q.field, ef.Nested+".")), f)
		if len(dv) != len(q.vec) {
			return false, 0
		}
		return true, knnSpaceScore(f.Space, knnFloat32(q.vec), dv) * q.boost
	}
	return false, 0
}

// ---------------- script_score ----------------

// knnPainlessFuncs are the plugin's Painless functions; dotProduct is not
// in 3.10.1's whitelist for knn_vector doc values (a compile error).
var knnPainlessFuncs = []string{"l2Squared", "l1Norm", "lInfNorm", "cosineSimilarity", "hamming", "dotProduct"}

// knnScriptScore compiles a script_score query whose script is the
// plugin's: lang knn (knn_score), or Painless calling its vector
// functions. ok is false for any other script.
func knnScriptScore(bm map[string]any) (q esQuery, ok bool, err error) {
	sm, _ := bm["script"].(map[string]any)
	if sm == nil {
		return nil, false, nil
	}
	src, _ := sm["source"].(string)
	lang, _ := sm["lang"].(string)
	params, _ := sm["params"].(map[string]any)
	var score func(e *esEnv, d *esDoc, inner float64) (float64, bool)
	switch {
	case lang == "knn":
		if src != "knn_score" {
			return nil, true, esErr(400, "illegal_argument_exception", "Unknown script name %s", src)
		}
		field := scalarString(params["field"])
		space := scalarString(params["space_type"])
		var qv []float64
		for _, x := range asList(params["query_value"]) {
			f, _ := strconv.ParseFloat(scalarString(x), 64)
			qv = append(qv, f)
		}
		score = func(e *esEnv, d *esDoc, _ float64) (float64, bool) {
			f := knnFieldOf(e.field(field))
			dv := knnVectorOf(knnPathValue(d.src, field), f)
			if len(dv) == 0 {
				return 0, true
			}
			q := knnFloat32(qv)
			if space == "cosinesimil" && knnCosine(q, dv) == 0 {
				return 0, true
			}
			return knnSpaceScore(space, q, dv), true
		}
	case lang == "" || lang == "painless":
		uses := false
		for _, fn := range knnPainlessFuncs {
			if strings.Contains(src, fn+"(") {
				uses = true
			}
		}
		if !uses {
			return nil, false, nil
		}
		if strings.Contains(src, "dotProduct(") {
			return nil, true, esErr(400, "script_exception", "compile error").with("lang", "painless").with("script", src)
		}
		expr, ps, cerr := compileAggScript(sm)
		if cerr != nil {
			return nil, true, esErr(400, "script_exception", "compile error").with("lang", "painless").with("script", src)
		}
		score = func(e *esEnv, d *esDoc, inner float64) (float64, bool) {
			r, err := expr(&aggScriptEnv{params: ps, score: inner, doc: func(f string) aggDocField {
				typ := ""
				if fd := e.field(f); fd != nil {
					typ = fd.Type
				}
				return aggDocField{vals: e.docValues(d, f), typ: typ}
			}})
			if err != nil {
				return 0, false
			}
			v, ok := aggF(r)
			return v, ok
		}
	default:
		return nil, false, nil
	}
	inner, err := compileQuery(bm["query"])
	if err != nil {
		return nil, true, err
	}
	boost := boostOf(bm)
	var minScore *float64
	if v, ok := bm["min_score"]; ok {
		f, _ := strconv.ParseFloat(scalarString(v), 64)
		minScore = &f
	}
	return qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		ok, s := inner.match(e, d)
		if !ok {
			return false, 0
		}
		v, ok := score(e, d, s)
		if !ok {
			return false, 0
		}
		v = float64(float32(v))
		if minScore != nil && v < *minScore {
			return false, 0
		}
		return true, v * boost
	}), true, nil
}

// knnScriptShardError is why a knn_score script_score fails a shard.
func knnScriptShardError(bm map[string]any, env *esEnv) qsErr {
	sm, _ := bm["script"].(map[string]any)
	if sm == nil || sm["lang"] != "knn" || sm["source"] != "knn_score" {
		return qsErr{}
	}
	params, _ := sm["params"].(map[string]any)
	field := scalarString(params["field"])
	space := scalarString(params["space_type"])
	fail := func(typ, format string, args ...any) qsErr {
		why := fmt.Sprintf(format, args...)
		return qsErr{reason: "failed to create query: " + why, causeType: typ, cause: why}
	}
	if !contains(knnSpaces, space) {
		return fail("illegal_argument_exception", "Invalid space type. Please refer to the available space types.")
	}
	f := knnFieldOf(env.field(field))
	if f == nil {
		return fail("illegal_argument_exception", "Incompatible field_type for %s space. The field type must be knn_vector.", space)
	}
	n := len(asList(params["query_value"]))
	if f.DataType == "binary" {
		n *= 8
	}
	if n != f.Dim {
		return fail("illegal_state_exception", "Object's length=%d does not match the expected length=%d.", len(asList(params["query_value"])), f.Dim)
	}
	return qsErr{}
}

func init() {
	for _, fn := range knnPainlessFuncs {
		if fn != "dotProduct" {
			aggScriptFuncs[fn] = knnPainlessCall
		}
	}
}

// knnPainlessCall evaluates a vector function for the script parser
// (os_aggs_script.go): (query vector, doc['field']).
func knnPainlessCall(name string, args []any) (any, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("%s takes two arguments", name)
	}
	var q []float32
	for _, x := range asList(args[0]) {
		f, ok := aggF(aggNum(x))
		if !ok {
			return nil, errAggScriptNull
		}
		q = append(q, float32(f))
	}
	df, ok := args[1].(aggDocField)
	if !ok || len(df.vals) == 0 {
		return nil, fmt.Errorf("A document doesn't have a value for a field!")
	}
	var d []float32
	for _, x := range df.vals {
		f, ok := aggF(aggNum(x))
		if !ok {
			return nil, errAggScriptNull
		}
		d = append(d, float32(f))
	}
	if len(q) != len(d) {
		return nil, fmt.Errorf("Number of dimensions mismatch")
	}
	switch name {
	case "l2Squared":
		return float64(knnL2Squared(q, d)), nil
	case "l1Norm":
		return float64(knnL1(q, d)), nil
	case "lInfNorm":
		return float64(knnLInf(q, d)), nil
	case "cosineSimilarity":
		return float64(knnCosine(q, d)), nil
	case "hamming":
		return float64(knnHamming(q, d)), nil
	}
	return nil, fmt.Errorf("unknown function [%s]", name)
}
