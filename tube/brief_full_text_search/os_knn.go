package brief

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
)

// The opensearch-knn server plugin (OPENSEARCH_DASH_SPEC §6): the
// knn_vector field type, the index.knn settings, the knn query and the
// knn_score / Painless vector functions (os_knn_query.go), and the
// /_plugins/_knn API. Brief evaluates queries by scanning, so every k-NN
// search is exact (brute force): the hits are the true top k of each
// shard, scored with OpenSearch's per-space formulas, which is what HNSW
// returns on the small datasets the goldens use
// (test_vectors/os_knn, os_knn_test.go).
//
// This file: mappings and settings (validated and rendered as OpenSearch
// 3.10.1 does), documents (validated, and their vectors rewritten as the
// plugin's derived source returns them), and the REST API.

func init() {
	osRegisterPlugin(osPlugin{Component: "opensearch-knn", Description: "OpenSearch k-NN plugin"})
	esRouteHooks = append(esRouteHooks, func(a *esAPI) { a.knnRoutes() })
}

// ---------------- the mapping ----------------

// knnField is a knn_vector field's mapping, resolved.
type knnField struct {
	Dim      int
	DataType string // float, byte, binary, half_float
	Space    string // l2, cosinesimil, innerproduct, hamming, ...
	Engine   string // faiss or lucene ("" with a model)
	Method   string // hnsw, ivf
	Model    string
	ANN      bool // index.knn: false fields have doc values only
}

// knnFieldOf resolves an esField of type knn_vector (nil otherwise).
func knnFieldOf(f *esField) *knnField {
	if f == nil || f.Type != "knn_vector" {
		return nil
	}
	m := f.Raw
	k := &knnField{DataType: "float", Space: "l2", Engine: "faiss", Method: "hnsw", ANN: m["doc_values"] != true}
	k.Dim, _ = strconv.Atoi(scalarString(m["dimension"]))
	if dt, _ := m["data_type"].(string); dt != "" {
		k.DataType = strings.ToLower(dt)
	}
	if k.DataType == "binary" {
		k.Space = "hamming"
	}
	if s, _ := m["space_type"].(string); s != "" {
		k.Space = s
	}
	if mm, ok := m["method"].(map[string]any); ok {
		if s, _ := mm["space_type"].(string); s != "" {
			k.Space = s
		}
		if e, _ := mm["engine"].(string); e != "" {
			k.Engine = e
		}
		if n, _ := mm["name"].(string); n != "" {
			k.Method = n
		}
	}
	k.Model, _ = m["model_id"].(string)
	return k
}

var knnSpaces = []string{"l2", "cosinesimil", "l1", "linf", "innerproduct", "hamming"}

var knnFieldParams = map[string]bool{"type": true, "dimension": true, "data_type": true, "method": true, "model_id": true,
	"mode": true, "compression_level": true, "space_type": true, "doc_values": true, "store": true, "index": true}

// knnMapperErr wraps cause as index creation reports a mapping error:
// "Failed to parse mapping [_doc]: <cause>". The root cause is the
// wrapper, unless the cause is itself an OpenSearchException
// (mapper_parsing_exception), which ExceptionsHelper unwraps to.
func knnMapperErr(cause *esError) *esError {
	e := esErr(400, "mapper_parsing_exception", "Failed to parse mapping [_doc]: %s", cause.Reason)
	e.Cause = cause
	if cause.Type == "mapper_parsing_exception" {
		e.RootCause = []any{map[string]any{"type": cause.Type, "reason": cause.Reason}}
	}
	return e
}

func knnValidation(format string, args ...any) *esError {
	return esErr(400, "validation_exception", "Validation Failed: 1: %s;", fmt.Sprintf(format, args...))
}

// knnCheckField validates one knn_vector mapping (name is the field's
// simple name) in the order KNNVectorFieldMapper's parser and the
// engines' validators check it, and returns the mapping as OpenSearch
// 3.10.1 renders it. The error is the cause (unwrapped).
func knnCheckField(name string, fm map[string]any, knnIndex bool) (map[string]any, *esError) {
	for _, k := range sortedKeys(fm) {
		if !knnFieldParams[k] {
			return nil, esErr(400, "mapper_parsing_exception", "unknown parameter [%s] on mapper [%s] of type [knn_vector]", k, name)
		}
	}
	if v, ok := fm["mode"]; ok {
		switch s := scalarString(v); s {
		case "in_memory", "on_disk":
		default:
			return nil, esErr(400, "mapper_parsing_exception", "Unknown value [%s] for field [mode] - accepted values are [null, in_memory, on_disk]", s)
		}
	}
	if v, ok := fm["compression_level"]; ok {
		switch s := scalarString(v); s {
		case "1x", "2x", "4x", "8x", "16x", "32x":
		default:
			return nil, esErr(400, "mapper_parsing_exception", "Unknown value [%s] for field [compression_level] - accepted values are [, 1x, 2x, 4x, 8x, 16x, 32x]", s)
		}
	}
	dataType := "float"
	if v, ok := fm["data_type"]; ok {
		dataType = strings.ToLower(scalarString(v))
		switch dataType {
		case "float", "byte", "binary", "half_float":
		default:
			return nil, esErr(400, "illegal_argument_exception", "Invalid value provided for [data_type] field. Supported values are [binary,byte,float,half_float]")
		}
	}
	method, hasMethod := fm["method"].(map[string]any)
	var mName, mEngine, mSpace string
	if hasMethod {
		mName, _ = method["name"].(string)
		if mName == "" {
			return nil, esErr(400, "mapper_parsing_exception", "name needs to be set")
		}
		mEngine, _ = method["engine"].(string)
		switch mEngine {
		case "", "faiss", "lucene", "nmslib":
		default:
			return nil, esErr(400, "mapper_parsing_exception", "Invalid engine: %s", mEngine)
		}
		mSpace, _ = method["space_type"].(string)
	}
	topSpace, _ := fm["space_type"].(string)
	for _, s := range []string{mSpace, topSpace} {
		if s != "" && !contains(knnSpaces, s) {
			return nil, esErr(400, "illegal_argument_exception", "Unable to find space: %s . Valid values are: [%s]", s, strings.Join(knnSpaces, ", "))
		}
	}
	if mSpace != "" && topSpace != "" && mSpace != topSpace {
		return nil, esErr(400, "mapper_parsing_exception", "Cannot specify conflicting space types: \"[%s]\" \"[%s]\"", mSpace, topSpace)
	}
	out := map[string]any{"type": "knn_vector"}
	if model, ok := fm["model_id"]; ok {
		if !knnIndex {
			return nil, esErr(400, "illegal_argument_exception", "Cannot set modelId or method parameters when index.knn setting is false")
		}
		out["model_id"] = model
		return out, nil
	}
	dv, ok := fm["dimension"]
	if !ok {
		return nil, esErr(400, "illegal_argument_exception", "Dimension value missing for vector: %s", name)
	}
	dim, err := strconv.Atoi(scalarString(dv))
	if err != nil {
		return nil, esErr(400, "illegal_argument_exception", "Unable to parse [dimension] from provided value [%s] for vector [%s]", scalarString(dv), name)
	}
	if dim <= 0 {
		return nil, esErr(400, "illegal_argument_exception", "Dimension value must be greater than 0 for vector: %s", name)
	}
	if hasMethod && !knnIndex {
		return nil, esErr(400, "illegal_argument_exception", "Cannot set modelId or method parameters when index.knn setting is false")
	}
	space := mSpace
	if space == "" {
		space = topSpace
	}
	if space != "" {
		switch {
		case space == "hamming" && dataType != "binary":
			return nil, esErr(400, "illegal_argument_exception", "Space type [hamming] is not supported with [%s] data type", dataType)
		case space != "hamming" && dataType == "binary":
			return nil, esErr(400, "illegal_argument_exception", "Space type [%s] is not supported with [binary] data type", space)
		}
	} else if dataType == "binary" {
		space = "hamming"
	} else {
		space = "l2"
	}
	engine := mEngine
	if engine == "" {
		engine = "faiss"
	}
	if hasMethod {
		switch {
		case mName != "hnsw" && !(mName == "ivf" && engine == "faiss"):
			return nil, esErr(400, "illegal_argument_exception", "Invalid method name: %s", mName)
		case engine == "nmslib":
			return nil, esErr(400, "illegal_argument_exception", "nmslib engine is deprecated in OpenSearch  and cannot be used for new index creation in OpenSearch from  3.0.0.")
		case mName == "ivf":
			return nil, knnValidation("\"method\" requires training.")
		}
	}
	if dim > 16000 {
		return nil, knnValidation("Dimension value cannot be greater than 16000 for vector with engine: %s", engine)
	}
	if dataType == "binary" && dim%8 != 0 {
		return nil, knnValidation("Dimension should be multiply of 8 for binary vector data type")
	}
	if hasMethod {
		params, _ := method["parameters"].(map[string]any)
		allowed := map[string]bool{"m": true, "ef_construction": true, "encoder": true}
		if engine == "faiss" {
			allowed["ef_search"] = true
		}
		for _, k := range sortedKeys(params) {
			if !allowed[k] {
				return nil, knnValidation("Unknown parameter '%s' found", k)
			}
		}
		if enc, ok := params["encoder"].(map[string]any); ok && enc["name"] == "sq" && engine == "faiss" {
			ep, _ := enc["parameters"].(map[string]any)
			if _, ok := ep["bits"]; !ok {
				return nil, knnValidation("Parameter [bits] is required for encoder [sq] on indices created with version 3.6.0 or later. Supported values: [16, 1, 2, 4]")
			}
		}
	}
	ok = false
	switch engine {
	case "faiss":
		ok = space == "l2" || space == "innerproduct" || space == "cosinesimil" || space == "hamming"
	case "lucene":
		ok = space == "l2" || space == "innerproduct" || space == "cosinesimil"
	}
	if !ok {
		return nil, knnValidation("\"hnsw\" with \"%s\" configuration does not support space type: \"%s\".", engine, space)
	}

	// the rendering
	if !knnIndex {
		dvOut := true
		if b, ok := fm["doc_values"].(bool); ok {
			dvOut = b
		}
		out["doc_values"] = dvOut
	}
	out["dimension"] = dim
	if dataType != "float" {
		out["data_type"] = strings.ToUpper(dataType)
	}
	if topSpace != "" {
		out["space_type"] = topSpace
	}
	for _, k := range []string{"mode", "compression_level"} {
		if v, ok := fm[k]; ok {
			out[k] = scalarString(v)
		}
	}
	if hasMethod {
		params, _ := method["parameters"].(map[string]any)
		if params == nil {
			params = map[string]any{}
		}
		out["method"] = map[string]any{"name": mName, "engine": engine, "space_type": space, "parameters": params}
	}
	return out, nil
}

func contains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

// knnWalkMappings calls f on every knn_vector mapping under props (full
// dotted path), letting f replace it.
func knnWalkMappings(props map[string]any, prefix string, f func(path, name string, fm map[string]any) (map[string]any, *esError)) *esError {
	for _, name := range sortedKeys(props) {
		fm, ok := props[name].(map[string]any)
		if !ok {
			continue
		}
		p := name
		if prefix != "" {
			p = prefix + "." + name
		}
		if fm["type"] == "knn_vector" {
			nf, err := f(p, name, fm)
			if err != nil {
				return err
			}
			if nf != nil {
				props[name] = nf
			}
			continue
		}
		if sub, ok := fm["properties"].(map[string]any); ok {
			if err := knnWalkMappings(sub, p, f); err != nil {
				return err
			}
		}
	}
	return nil
}

// knnIsTrue reads a boolean setting as OpenSearch's Booleans.parseBoolean.
func knnIsTrue(s map[string]string, k string) bool { return s[k] == "true" }

// knnSettingDefs are the index.knn.* index settings of the plugin (the
// rest are unknown settings). dynamic: updatable on an open index.
var knnSettingDefs = map[string]struct {
	kind    string // bool, int, bytes
	dynamic bool
	min     int
}{
	"index.knn":                                             {"bool", false, 0},
	"index.knn.derived_source.enabled":                      {"bool", false, 0},
	"index.knn.algo_param.ef_search":                        {"int", true, 2},
	"index.knn.advanced.approximate_threshold":              {"int", true, -1},
	"index.knn.advanced.filtered_exact_search_threshold":    {"int", true, math.MinInt32},
	"index.knn.disk.vector.shard_level_rescoring_disabled":  {"bool", true, 0},
	"index.knn.faiss.efficient_filter.disable_exact_search": {"bool", true, 0},
	"index.knn.memory_optimized_search":                     {"bool", false, 0},
	"index.knn.remote_index_build.enabled":                  {"bool", true, 0},
	"index.knn.remote_index_build.size.min":                 {"bytes", true, 0},
}

// knnCheckSettings validates the index.knn.* settings of flat (and
// normalizes the booleans to "true"/"false").
func knnCheckSettings(flat map[string]string) *esError {
	for _, k := range sortedKeysS(flat) {
		if k != "index.knn" && !strings.HasPrefix(k, "index.knn.") {
			continue
		}
		def, ok := knnSettingDefs[k]
		if !ok {
			return esErr(400, "settings_exception", "unknown setting [%s] please check that any required plugins are installed, or check the breaking changes documentation for removed settings", k)
		}
		v := flat[k]
		switch def.kind {
		case "bool":
			if v != "true" && v != "false" {
				return esErr(400, "illegal_argument_exception", "Failed to parse value [%s] as only [true] or [false] are allowed.", v)
			}
		case "int":
			n, err := strconv.Atoi(v)
			if err != nil {
				e := esErr(400, "illegal_argument_exception", "Failed to parse value [%s] for setting [%s]", v, k)
				e.Cause = esErr(400, "number_format_exception", "For input string: \"%s\"", v)
				return e
			}
			if n < def.min {
				return esErr(400, "illegal_argument_exception", "Failed to parse value [%s] for setting [%s] must be >= %d", v, k, def.min)
			}
		}
	}
	return nil
}

// knnPrepareIndex is index creation's hook: it validates the index.knn
// settings and every knn_vector mapping, rewrites the mappings as
// OpenSearch renders them, and adds the settings the plugin adds to a
// k-NN index.
func knnPrepareIndex(def *esIndexDef) *esError {
	if e := knnCheckSettings(def.Settings); e != nil {
		return e
	}
	knnIndex := knnIsTrue(def.Settings, "index.knn")
	props, _ := def.Mappings["properties"].(map[string]any)
	if e := knnWalkMappings(props, "", func(_, name string, fm map[string]any) (map[string]any, *esError) {
		nf, e := knnCheckField(name, fm, knnIndex)
		if e != nil {
			return nil, knnMapperErr(e)
		}
		return nf, nil
	}); e != nil {
		return e
	}
	if knnIndex {
		for k, v := range map[string]string{"index.knn.derived_source.enabled": "true",
			"index.merge.policy.floor_segment": "2mb", "index.merge.policy.max_merge_at_once": "10"} {
			if _, ok := def.Settings[k]; !ok {
				def.Settings[k] = v
			}
		}
	}
	return nil
}

// knnPrepareMappingUpdate is PUT _mapping's hook, before the merge: the
// new knn_vector fields are checked against the index (its errors are the
// causes, unwrapped, as OpenSearch's put mapping reports them) and a
// field already mapped must keep its parameters.
func knnPrepareMappingUpdate(d *esIndexDef, upd map[string]any) error {
	knnIndex := knnIsTrue(d.Settings, "index.knn")
	cur := esFieldTable(d.Mappings)
	props, _ := upd["properties"].(map[string]any)
	if e := knnWalkMappings(props, "", func(path, name string, fm map[string]any) (map[string]any, *esError) {
		nf, e := knnCheckField(name, fm, knnIndex)
		if e != nil {
			return nil, e
		}
		if old := cur[path]; old != nil && old.Type == "knn_vector" {
			var diffs []string
			for _, k := range []string{"dimension", "data_type", "space_type", "mode", "compression_level", "model_id"} {
				ov, nv := old.Raw[k], nf[k]
				if scalarString(ov) == scalarString(nv) {
					continue
				}
				os, ns := scalarString(ov), scalarString(nv)
				if ov == nil {
					os = "undefined"
				}
				if nv == nil {
					ns = "undefined"
				}
				diffs = append(diffs, fmt.Sprintf("\n\tCannot update parameter [%s] from [%s] to [%s]", k, os, ns))
			}
			if len(diffs) > 0 {
				return nil, esErr(400, "illegal_argument_exception", "Mapper for [%s] conflicts with existing mapper:%s", path, strings.Join(diffs, ""))
			}
		}
		return nf, nil
	}); e != nil {
		return e
	}
	return nil
}

// knnCheckSettingsUpdate is PUT _settings' hook for one index.
func knnCheckSettingsUpdate(index, uuid string, flat map[string]string) *esError {
	if e := knnCheckSettings(flat); e != nil {
		return e
	}
	var fixed []string
	for _, k := range sortedKeysS(flat) {
		if def, ok := knnSettingDefs[k]; ok && !def.dynamic {
			fixed = append(fixed, k)
		}
	}
	if len(fixed) > 0 {
		return esErr(400, "illegal_argument_exception", "Can't update non dynamic settings [[%s]] for open indices [[%s/%s]]", strings.Join(fixed, ", "), index, uuid)
	}
	return nil
}

// ---------------- documents ----------------

// knnPrepareSource is the write path's hook for one document of index
// (id as the request gave it): every knn_vector value must parse as the
// plugin's KNNVectorFieldMapper parses it. On a k-NN index with derived
// source (the default) the stored vectors become what OpenSearch returns
// for them: floats as Java renders a float, half_float rounded to 16 bits,
// faiss cosinesimil vectors normalized.
func knnPrepareSource(def *esIndexDef, id string, src map[string]any) *esError {
	if def == nil || src == nil {
		return nil
	}
	props, _ := def.Mappings["properties"].(map[string]any)
	if !knnHasVectors(props) {
		return nil
	}
	derive := knnIsTrue(def.Settings, "index.knn") && def.Settings["index.knn.derived_source.enabled"] != "false"
	var walk func(obj map[string]any, props map[string]any, prefix string) *esError
	walk = func(obj map[string]any, props map[string]any, prefix string) *esError {
		for _, k := range sortedKeys(obj) {
			fm, _ := props[k].(map[string]any)
			if fm == nil {
				continue
			}
			p := k
			if prefix != "" {
				p = prefix + "." + k
			}
			if fm["type"] == "knn_vector" {
				f := knnFieldOf(&esField{Type: "knn_vector", Raw: fm})
				nv, e := knnParseDocVector(p, id, f, obj[k])
				if e != nil {
					return e
				}
				if derive && nv != nil {
					obj[k] = nv
				}
				continue
			}
			sub, _ := fm["properties"].(map[string]any)
			if sub == nil {
				continue
			}
			for _, x := range asList(obj[k]) {
				if xm, ok := x.(map[string]any); ok {
					if e := walk(xm, sub, p); e != nil {
						return e
					}
				}
			}
		}
		return nil
	}
	return walk(src, props, "")
}

func knnHasVectors(props map[string]any) bool {
	for _, v := range props {
		fm, _ := v.(map[string]any)
		if fm["type"] == "knn_vector" {
			return true
		}
		if sub, ok := fm["properties"].(map[string]any); ok && knnHasVectors(sub) {
			return true
		}
	}
	return false
}

// knnDocErr is the plugin's error for a value that does not parse.
func knnDocErr(path, id, preview string, cause *esError) *esError {
	e := esErr(400, "mapper_parsing_exception", "failed to parse field [%s] of type [knn_vector] in document with id '%s'. Preview of field's value: '%s'", path, id, preview)
	e.Cause = cause
	return e
}

// knnJavaPreview renders a value as Java's toString of the parsed JSON.
func knnJavaPreview(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = knnJavaPreview(e)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case map[string]any:
		var parts []string
		for _, k := range sortedKeys(x) {
			parts = append(parts, k+"="+knnJavaPreview(x[k]))
		}
		return "{" + strings.Join(parts, ", ") + "}"
	}
	return scalarString(v)
}

// knnParseDocVector parses a document's vector; it returns the derived
// source's rendering of it (nil for none).
func knnParseDocVector(path, id string, f *knnField, v any) (any, *esError) {
	if v == nil || f.Model != "" {
		return nil, nil
	}
	var vals []float64
	switch x := v.(type) {
	case string:
		b, err := base64.StdEncoding.DecodeString(x)
		if err != nil {
			b, _ = base64.RawStdEncoding.DecodeString(strings.TrimRight(x, "="))
		}
		if len(b)%4 != 0 || err != nil && len(b) == 0 {
			return nil, knnDocErr(path, id, x, esErr(400, "illegal_argument_exception",
				"Base64 encoded vector for field [%s] has invalid byte length [%d], must be a multiple of 4 (float size)", path, len(b)))
		}
		for i := 0; i+4 <= len(b); i += 4 {
			vals = append(vals, float64(math.Float32frombits(binary.BigEndian.Uint32(b[i:]))))
		}
	case map[string]any:
		return nil, knnDocErr(path, id, knnJavaPreview(x), esErr(400, "illegal_argument_exception", "Vector dimension mismatch. Expected: %d, Given: 0", f.Dim))
	case []any:
		for _, e := range x {
			var fv float64
			switch y := e.(type) {
			case json.Number:
				fv, _ = y.Float64()
			case float64:
				fv = y
			case string:
				var err error
				if fv, err = strconv.ParseFloat(strings.TrimSpace(y), 64); err != nil {
					return nil, knnDocErr(path, id, y, esErr(400, "number_format_exception", "For input string: \"%s\"", y))
				}
			default:
				tok := "VALUE_NULL"
				switch e.(type) {
				case []any:
					tok = "START_ARRAY"
				case map[string]any:
					tok = "START_OBJECT"
				case bool:
					tok = "VALUE_TRUE"
				}
				return nil, knnDocErr(path, id, knnJavaPreview(e), esErr(400, "input_coercion_exception",
					"Current token (%s) not numeric, cannot use numeric value accessors", tok))
			}
			if f.DataType == "byte" || f.DataType == "binary" {
				if fv != math.Trunc(fv) {
					return nil, knnDocErr(path, id, knnJavaPreview(e), esErr(400, "illegal_argument_exception",
						"[data_type] field was set as [%s] in index mapping. But, KNN vector values are floats instead of byte integers", f.DataType))
				}
				if fv < -128 || fv > 127 {
					return nil, knnDocErr(path, id, knnJavaPreview(e), esErr(400, "illegal_argument_exception",
						"[data_type] field was set as [%s] in index mapping. But, KNN vector values are not within in the byte range [-128, 127]", f.DataType))
				}
			} else if math.IsNaN(fv) || math.IsInf(fv, 0) {
				return nil, knnDocErr(path, id, knnJavaPreview(e), esErr(400, "illegal_argument_exception", "KNN vector values cannot be NaN or Infinity"))
			}
			vals = append(vals, fv)
		}
	default:
		return nil, knnDocErr(path, id, knnJavaPreview(x), esErr(400, "illegal_argument_exception", "Vector dimension mismatch. Expected: %d, Given: 0", f.Dim))
	}
	if f.DataType == "binary" {
		if len(vals)*8 != f.Dim {
			return nil, knnDocErr(path, id, "null", esErr(400, "illegal_argument_exception",
				"The dimension of the binary vector must be 8 times the length of the provided vector. Expected: %d, Given: %d", f.Dim, len(vals)*8))
		}
	} else if len(vals) != f.Dim {
		return nil, knnDocErr(path, id, "null", esErr(400, "illegal_argument_exception", "Vector dimension mismatch. Expected: %d, Given: %d", f.Dim, len(vals)))
	}
	if f.Space == "cosinesimil" {
		zero := true
		for _, x := range vals {
			if x != 0 {
				zero = false
			}
		}
		if zero {
			return nil, knnDocErr(path, id, "null", esErr(400, "illegal_argument_exception", "zero vector is not supported when space type is [cosinesimil]"))
		}
	}
	out := make([]any, len(vals))
	switch f.DataType {
	case "byte", "binary":
		for i, x := range vals {
			out[i] = json.Number(strconv.Itoa(int(x)))
		}
		return out, nil
	}
	f32 := make([]float32, len(vals))
	for i, x := range vals {
		f32[i] = float32(x)
		if f.DataType == "half_float" {
			f32[i] = knnHalf(f32[i])
		}
	}
	if f.Space == "cosinesimil" && f.Engine == "faiss" && f.ANN {
		knnNormalize(f32)
	}
	for i, x := range f32 {
		out[i] = json.Number(knnJavaFloat(x))
	}
	return out, nil
}

// knnNormalize scales v to unit length in place (faiss' cosinesimil
// stores normalized vectors).
func knnNormalize(v []float32) {
	var n float32
	for _, x := range v {
		n += x * x
	}
	if n == 0 {
		return
	}
	s := float32(math.Sqrt(float64(n)))
	for i := range v {
		v[i] /= s
	}
}

// knnHalf rounds f to the nearest IEEE half precision value (ties to
// even), as a half_float vector stores it.
func knnHalf(f float32) float32 {
	b := math.Float32bits(f)
	sign := b & 0x80000000
	exp := int((b>>23)&0xff) - 127
	mant := b & 0x7fffff
	if exp == 128 { // inf, nan
		return f
	}
	if exp > 15 {
		return math.Float32frombits(sign | 0x7f800000)
	}
	shift := uint(13)
	if exp < -14 { // subnormal half
		shift = uint(13 + (-14 - exp))
		if shift > 24 {
			return math.Float32frombits(sign)
		}
		mant |= 0x800000
		r := knnRoundShift(mant, shift) << shift
		// r holds the significand with its implicit bit; rebuild the float
		v := float64(r) * math.Pow(2, float64(exp-23))
		if sign != 0 {
			v = -v
		}
		return float32(v)
	}
	full := mant | 0x800000
	r := knnRoundShift(full, shift) << shift
	v := float64(r) * math.Pow(2, float64(exp-23))
	if sign != 0 {
		v = -v
	}
	if v > 65504 || v < -65504 {
		return math.Float32frombits(sign | 0x7f800000)
	}
	return float32(v)
}

// knnRoundShift is x >> s rounded to nearest, ties to even.
func knnRoundShift(x uint32, s uint) uint32 {
	q := x >> s
	rem := x & (1<<s - 1)
	half := uint32(1) << (s - 1)
	if rem > half || rem == half && q&1 == 1 {
		q++
	}
	return q
}

// knnJavaFloat renders f as Java's Float.toString does.
func knnJavaFloat(f float32) string {
	if f == 0 {
		if math.Signbit(float64(f)) {
			return "-0.0"
		}
		return "0.0"
	}
	a := math.Abs(float64(f))
	if a >= 1e-3 && a < 1e7 {
		s := strconv.FormatFloat(float64(f), 'f', -1, 32)
		if !strings.Contains(s, ".") {
			s += ".0"
		}
		return s
	}
	s := strconv.FormatFloat(float64(f), 'e', -1, 32) // 1.2345e-05
	mant, exp, _ := strings.Cut(s, "e")
	if !strings.Contains(mant, ".") {
		mant += ".0"
	}
	n, _ := strconv.Atoi(exp)
	return mant + "E" + strconv.Itoa(n)
}

// ---------------- scoring ----------------

// knnSpaceScore is OpenSearch's score of doc vector d for query q in a
// space (KNNVectorSimilarityFunction and SpaceType.scoreTranslation),
// computed in float32 as the engines do.
func knnSpaceScore(space string, q, d []float32) float64 {
	switch space {
	case "l2":
		return float64(1 / (1 + knnL2Squared(q, d)))
	case "l1":
		return float64(1 / (1 + knnL1(q, d)))
	case "linf":
		return float64(1 / (1 + knnLInf(q, d)))
	case "cosinesimil":
		return float64((1 + knnCosine(q, d)) / 2)
	case "innerproduct":
		return knnIPScore(knnDot(q, d))
	case "hamming":
		return float64(1 / (1 + float32(knnHamming(q, d))))
	}
	return 0
}

// knnDistance is the raw distance max_distance bounds: squared l2, 1-cos,
// -inner product, the hamming distance.
func knnDistance(space string, q, d []float32) float64 {
	switch space {
	case "l2":
		return float64(knnL2Squared(q, d))
	case "l1":
		return float64(knnL1(q, d))
	case "linf":
		return float64(knnLInf(q, d))
	case "cosinesimil":
		return float64(1 - knnCosine(q, d))
	case "innerproduct":
		return float64(-knnDot(q, d))
	case "hamming":
		return float64(knnHamming(q, d))
	}
	return 0
}

func knnIPScore(ip float32) float64 {
	if ip >= 0 {
		return float64(ip + 1)
	}
	return float64(1 / (1 - ip))
}

func knnL2Squared(q, d []float32) float32 {
	var s float32
	for i := range q {
		x := q[i] - d[i]
		s += x * x
	}
	return s
}

func knnL1(q, d []float32) float32 {
	var s float32
	for i := range q {
		s += float32(math.Abs(float64(q[i] - d[i])))
	}
	return s
}

func knnLInf(q, d []float32) float32 {
	var s float32
	for i := range q {
		s = max(s, float32(math.Abs(float64(q[i]-d[i]))))
	}
	return s
}

func knnDot(q, d []float32) float32 {
	var s float32
	for i := range q {
		s += q[i] * d[i]
	}
	return s
}

func knnCosine(q, d []float32) float32 {
	var dot, nq, nd float32
	for i := range q {
		dot += q[i] * d[i]
		nq += q[i] * q[i]
		nd += d[i] * d[i]
	}
	if nq == 0 || nd == 0 {
		return 0
	}
	return dot / float32(math.Sqrt(float64(nq)*float64(nd)))
}

// knnHamming counts the differing bits of two packed binary vectors (each
// element a signed byte).
func knnHamming(q, d []float32) int {
	n := 0
	for i := range q {
		n += bits.OnesCount8(uint8(int8(q[i])) ^ uint8(int8(d[i])))
	}
	return n
}

// ---------------- the REST API ----------------

func (a *esAPI) knnRoutes() {
	for _, base := range []string{"/_plugins/_knn", "/_opendistro/_knn"} {
		a.route("GET", base+"/stats", "", a.knnStats)
		a.route("GET", base+"/stats/{stat}", "", a.knnStats)
		a.route("GET", base+"/{nodeId}/stats", "", a.knnStats)
		a.route("GET", base+"/{nodeId}/stats/{stat}", "", a.knnStats)
		a.route("GET", base+"/warmup/{index}", "", func(q *esReq) error { return a.knnCacheOp(q, "Warm up") })
		a.route("POST", base+"/clear_cache/{index}", "", func(q *esReq) error { return a.knnCacheOp(q, "ClearCache") })
		a.route("GET,POST", base+"/models/_search", "size from", a.knnModelsSearch)
		a.route("GET", base+"/models/{modelID}", "", a.knnModelGet)
		a.route("DELETE", base+"/models/{modelID}", "", a.knnModelDelete)
		a.route("POST", base+"/models/_train", "", a.knnTrain)
		a.route("POST", base+"/models/{modelID}/_train", "", a.knnTrain)
	}
}

// knnNodeStats are a node's stats with their values on a node without
// native graphs: Brief searches exactly, so it loads no graph and
// trains no model.
func knnNodeStats() map[string]any {
	zero := json.Number("0")
	return map[string]any{
		"remote_vector_index_build_stats": map[string]any{
			"repository_stats": map[string]any{"read_success_count": zero, "read_failure_count": zero, "successful_read_time_in_millis": zero,
				"write_success_count": zero, "write_failure_count": zero, "successful_write_time_in_millis": zero},
			"client_stats": map[string]any{"status_request_failure_count": zero, "index_build_terminal_exception": zero,
				"status_request_success_count": zero, "index_build_success_count": zero, "index_build_failure_count": zero,
				"build_request_failure_count": zero, "index_build_merge_abort_exception": zero, "build_request_success_count": zero,
				"waiting_time_in_ms": zero},
			"build_stats": map[string]any{"remote_index_build_flush_time_in_millis": zero, "remote_index_build_current_merge_operations": zero,
				"remote_index_build_current_flush_operations": zero, "remote_index_build_current_merge_size": zero,
				"remote_index_build_current_flush_size": zero, "remote_index_build_merge_time_in_millis": zero},
		},
		"max_distance_query_with_filter_requests": zero, "graph_memory_usage_percentage": json.Number("0.0"),
		"graph_query_requests": zero, "graph_memory_usage": zero, "cache_capacity_reached": false,
		"load_success_count": zero, "training_memory_usage": zero, "indices_in_cache": map[string]any{},
		"script_query_errors": zero, "hit_count": zero, "knn_query_requests": zero, "total_load_time": zero,
		"miss_count": zero, "min_score_query_requests": zero, "knn_query_with_filter_requests": zero,
		"training_memory_usage_percentage": json.Number("0.0"), "max_distance_query_requests": zero,
		"lucene_initialized": true, "graph_index_requests": zero, "faiss_initialized": true, "load_exception_count": zero,
		"training_errors": zero, "min_score_query_with_filter_requests": zero, "eviction_count": zero,
		"nmslib_initialized": false, "script_compilations": zero, "script_query_requests": zero,
		"graph_stats": map[string]any{
			"merge":   map[string]any{"current": zero, "total": zero, "total_time_in_millis": zero, "current_docs": zero, "total_docs": zero, "total_size_in_bytes": zero, "current_size_in_bytes": zero},
			"refresh": map[string]any{"total": zero, "total_time_in_millis": zero},
		},
		"graph_query_errors": zero, "indexing_from_model_degraded": false, "graph_index_errors": zero,
		"training_requests": zero, "script_compilation_errors": zero,
	}
}

var knnClusterStats = []string{"circuit_breaker_triggered", "model_index_status"}

// knnStats is GET /_plugins/_knn[/{nodeId}]/stats[/{stat}].
func (a *esAPI) knnStats(q *esReq) error {
	node := knnNodeStats()
	want := map[string]bool{}
	if s := q.vars["stat"]; s != "" {
		for _, x := range strings.Split(s, ",") {
			if _, ok := node[x]; !ok && !contains(knnClusterStats, x) {
				return esErr(400, "illegal_argument_exception", "request [%s] contains unrecognized stat: [%s]", q.r.URL.Path, x)
			}
			want[x] = true
		}
	}
	keep := func(k string) bool { return len(want) == 0 || want[k] }
	nodes := map[string]any{}
	live := a.liveNodes(q.ctx)
	if id := q.vars["nodeId"]; id == "_local" {
		live = nil
		for _, ni := range a.liveNodes(q.ctx) {
			if ni.ID == a.n.ID() {
				live = append(live, ni)
			}
		}
	}
	for _, ni := range live {
		m := map[string]any{}
		for k, v := range knnNodeStats() {
			if keep(k) {
				m[k] = v
			}
		}
		nodes[esNodeID(ni.ID)] = m
	}
	out := map[string]any{
		"_nodes":       map[string]any{"total": len(live), "successful": len(live), "failed": 0},
		"cluster_name": a.cfg.ClusterName,
		"nodes":        nodes,
	}
	if keep("circuit_breaker_triggered") {
		out["circuit_breaker_triggered"] = false
	}
	if keep("model_index_status") {
		out["model_index_status"] = nil
	}
	return q.ok(out)
}

// knnCacheOp is warmup and clear_cache: Brief holds no native graphs, so
// both succeed on every shard of k-NN indices.
func (a *esAPI) knnCacheOp(q *esReq, what string) error {
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, false))
	if err != nil {
		return err
	}
	shards := 0
	for _, n := range names {
		if d := st.defs[n]; d == nil || !knnIsTrue(d.Settings, "index.knn") {
			return esErr(500, "k_n_n_invalid_indices_exception", "%s request rejected. One or more indices have 'index.knn' set to false.", what)
		}
		shards += st.indices[n].Shards
	}
	return q.ok(map[string]any{"_shards": map[string]any{"total": shards, "successful": shards, "failed": 0}})
}

const knnModelIndex = ".opensearch-knn-models"

// The model API: Brief cannot train native (faiss IVF / PQ) models, so the
// model index never exists and training is refused as OpenSearch refuses
// it without capacity.
func (a *esAPI) knnModelsSearch(q *esReq) error { return indexNotFound(knnModelIndex) }

func (a *esAPI) knnModelGet(q *esReq) error {
	return esErr(404, "resource_not_found_exception", "Model [%s] does not exist", q.vars["modelID"])
}

func (a *esAPI) knnModelDelete(q *esReq) error {
	return esErr(404, "resource_not_found_exception", "Cannot delete model [%s]. Model index [%s] does not exist", q.vars["modelID"], knnModelIndex)
}

func (a *esAPI) knnTrain(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	if body["method"] == nil && body["mode"] == nil && body["compression_level"] == nil {
		return esErr(400, "illegal_argument_exception", "At least \"[method]\", \"[mode]\" or \"[compression_level]\" needs to be set")
	}
	return esErr(400, "validation_exception", "Validation Failed: 1: Cluster does not have capacity to train;")
}
