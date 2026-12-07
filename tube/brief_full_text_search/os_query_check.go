package brief

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// Mapping-aware query checks. Brief compiles a query once, without the
// mapping; OpenSearch builds each shard's Lucene query against the shard's
// mapping, and some queries fail there with a query_shard_exception that
// fails the shard. queryShardError finds those failures for one index's
// mapping; the search fails the index's shards with it (all of them
// failing: 400 search_phase_execution_exception; some: a 200 that lists
// them under _shards.failures). Covered: geo_bounding_box on an unmapped
// field (without ignore_unmapped) or a non-geo field.

// queryShardError is the reason the query fails a shard of an index with
// env's mapping, or "".
func queryShardError(q any, env *esEnv) string {
	m, _ := q.(map[string]any)
	for name, body := range m {
		bm, _ := body.(map[string]any)
		switch name {
		case "bool":
			for _, k := range []string{"must", "should", "filter", "must_not"} {
				switch x := bm[k].(type) {
				case []any:
					for _, c := range x {
						if r := queryShardError(c, env); r != "" {
							return r
						}
					}
				case map[string]any:
					if r := queryShardError(x, env); r != "" {
						return r
					}
				}
			}
		case "constant_score":
			return queryShardError(bm["filter"], env)
		case "nested", "function_score", "script_score":
			if r := queryShardError(bm["query"], env); r != "" {
				return r
			}
			if fs, ok := bm["functions"].([]any); ok {
				for _, f := range fs {
					if fm, ok := f.(map[string]any); ok {
						if r := queryShardError(fm["filter"], env); r != "" {
							return r
						}
					}
				}
			}
		case "dis_max":
			qs, _ := bm["queries"].([]any)
			for _, c := range qs {
				if r := queryShardError(c, env); r != "" {
					return r
				}
			}
		case "boosting":
			for _, k := range []string{"positive", "negative"} {
				if r := queryShardError(bm[k], env); r != "" {
					return r
				}
			}
		case "geo_bounding_box":
			return geoQueryShardError(name, bm, env)
		}
	}
	return ""
}

func geoQueryShardError(query string, bm map[string]any, env *esEnv) string {
	field := ""
	for k := range bm {
		switch k {
		case "ignore_unmapped", "validation_method", "type", "_name", "boost":
			continue
		}
		field = k
	}
	if field == "" {
		return ""
	}
	f := env.field(field)
	if f == nil {
		if bm["ignore_unmapped"] == true || scalarString(bm["ignore_unmapped"]) == "true" {
			return ""
		}
		return fmt.Sprintf("failed to find geo field [%s]", field)
	}
	if f.Type == "geo_point" || f.Type == "geo_shape" {
		return ""
	}
	return fmt.Sprintf("type [%s] for field [%s] is not supported for [%s] queries. Must be one of [geo_point] or [geo_shape]",
		javaFieldType(f.Type), field, query)
}

// javaFieldType names a field type as OpenSearch's error text does: the
// mapper's FieldType class and an object hash (Brief's hash is stable).
func javaFieldType(t string) string {
	class := map[string]string{
		"keyword": "KeywordFieldMapper$KeywordFieldType", "text": "TextFieldMapper$TextFieldType",
		"date": "DateFieldMapper$DateFieldType", "boolean": "BooleanFieldMapper$BooleanFieldType",
		"ip": "IpFieldMapper$IpFieldType",
	}[t]
	switch t {
	case "long", "integer", "short", "byte", "double", "float", "half_float", "unsigned_long":
		class = "NumberFieldMapper$NumberFieldType"
	}
	if class == "" {
		class = strings.ToUpper(t[:1]) + t[1:] + "FieldMapper$" + strings.ToUpper(t[:1]) + t[1:] + "FieldType"
	}
	h := sha256.Sum256([]byte(t))
	return "org.opensearch.index.mapper." + class + "@" + strings.TrimLeft(hex.EncodeToString(h[:4]), "0")
}

// shardCheckFailures runs the mapping-aware checks for each target index
// with explicit mappings. It returns the targets that may run, the
// failures (one per failing index, as OpenSearch groups them) and the
// number of shards they fail.
func (a *esAPI) shardCheckFailures(st *esState, targets []shardTarget, r *esSearchReq) ([]shardTarget, []any, int) {
	if r.query == nil && r.postFilter == nil {
		return targets, nil, 0
	}
	reasons := map[string]string{}
	var order []string
	for _, t := range targets {
		if _, done := reasons[t.index]; done {
			continue
		}
		reasons[t.index] = ""
		d := st.defs[t.index]
		if d == nil {
			continue
		}
		mb, _ := json.Marshal(d.Mappings)
		if noMappings(mb) {
			continue // dynamic: Brief infers the mapping from the hits
		}
		var rb []byte
		if r.runtime != nil {
			rb, _ = json.Marshal(r.runtime)
		}
		c, err := compileFor(mb, nil, nil, rb, r.now)
		if err != nil {
			continue
		}
		reason := queryShardError(r.query, c.env)
		if reason == "" {
			reason = queryShardError(r.postFilter, c.env)
		}
		if reason != "" {
			reasons[t.index] = reason
			order = append(order, t.index)
		}
	}
	if len(order) == 0 {
		return targets, nil, 0
	}
	var keep []shardTarget
	failed := 0
	for _, t := range targets {
		if reasons[t.index] != "" {
			failed++
			continue
		}
		keep = append(keep, t)
	}
	var failures []any
	for _, ix := range order {
		uuid := "_na_"
		if m := st.indices[ix]; m != nil {
			uuid = m.UUID
		}
		failures = append(failures, map[string]any{"shard": 0, "index": ix, "node": esNodeID(a.n.ID()),
			"reason": map[string]any{"type": "query_shard_exception", "reason": reasons[ix], "index": ix, "index_uuid": uuid}})
	}
	return keep, failures, failed
}

// allShardsFailedErr is OpenSearch's search failure when every shard failed.
func allShardsFailedErr(failures []any) *esError {
	first := failures[0].(map[string]any)["reason"].(map[string]any)
	var roots []any
	for _, f := range failures {
		roots = append(roots, f.(map[string]any)["reason"])
	}
	cause := esErr(400, "query_shard_exception", "%s", first["reason"]).with("index", first["index"]).with("index_uuid", first["index_uuid"])
	e := esErr(400, "search_phase_execution_exception", "all shards failed").
		with("phase", "query").with("grouped", true).with("failed_shards", failures)
	e.Cause = cause
	e.RootCause = roots
	return e
}
