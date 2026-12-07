package brief

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// A monitor's search input is stored as OpenSearch re-renders it: parsed
// into a SearchSourceBuilder and written back with every default spelled
// out ("term":{"f":"v"} becomes "term":{"f":{"value":"v","boost":1.0}},
// "aggs" becomes "aggregations", and so on). alertCanonSource does the same
// for the queries and aggregations OSD's alerting UI and hand-written
// monitors use; anything else is kept as given. Pinned by
// test_vectors/os_alerting/canonical.json.

// jd is a Java double as JSON: 1.0, 2.5.
func jd(v any) json.Number {
	f, ok := aggF(aggNum(v))
	if !ok {
		if s, ok := v.(string); ok {
			if g, err := strconv.ParseFloat(s, 64); err == nil {
				f = g
			}
		}
	}
	return json.Number(javaDouble(f))
}

func canonBoost(m map[string]any) json.Number {
	if b, ok := m["boost"]; ok {
		return jd(b)
	}
	return "1.0"
}

// canonOrdered copies a map in sorted key order (an unknown object).
func canonOrdered(v any) any {
	switch x := v.(type) {
	case map[string]any:
		j := newJmap()
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			j.set(k, canonOrdered(x[k]))
		}
		return j
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = canonOrdered(e)
		}
		return out
	}
	return v
}

// alertCanonSource re-renders a search source.
func alertCanonSource(src map[string]any) *jmap {
	out := newJmap()
	for _, k := range []string{"from", "size", "timeout", "terminate_after"} {
		if v, ok := src[k]; ok {
			out.set(k, v)
		}
	}
	if q, ok := src["query"]; ok {
		out.set("query", alertCanonQuery(q))
	}
	for _, k := range []string{"min_score", "version", "seq_no_primary_term", "explain", "stored_fields", "docvalue_fields", "script_fields"} {
		if v, ok := src[k]; ok {
			out.set(k, canonOrdered(v))
		}
	}
	if v, ok := src["_source"]; ok {
		out.set("_source", canonSourceFilter(v))
	}
	if v, ok := src["sort"]; ok {
		out.set("sort", canonSort(v))
	}
	if v, ok := src["track_scores"]; ok {
		out.set("track_scores", v)
	}
	if v, ok := src["track_total_hits"]; ok {
		switch x := v.(type) {
		case bool:
			if x {
				out.set("track_total_hits", 2147483647)
			} else {
				out.set("track_total_hits", -1)
			}
		default:
			out.set("track_total_hits", v)
		}
	}
	for _, k := range []string{"search_after", "slice", "post_filter", "highlight"} {
		if v, ok := src[k]; ok {
			if k == "post_filter" {
				out.set(k, alertCanonQuery(v))
			} else {
				out.set(k, canonOrdered(v))
			}
		}
	}
	aggs, ok := src["aggregations"]
	if !ok {
		aggs, ok = src["aggs"]
	}
	if ok {
		out.set("aggregations", canonAggs(aggs))
	}
	known := map[string]bool{"from": true, "size": true, "timeout": true, "terminate_after": true, "query": true, "min_score": true,
		"version": true, "seq_no_primary_term": true, "explain": true, "stored_fields": true, "docvalue_fields": true,
		"script_fields": true, "_source": true, "sort": true, "track_scores": true, "track_total_hits": true, "search_after": true,
		"slice": true, "post_filter": true, "highlight": true, "aggregations": true, "aggs": true}
	var rest []string
	for k := range src {
		if !known[k] {
			rest = append(rest, k)
		}
	}
	sort.Strings(rest)
	for _, k := range rest {
		out.set(k, canonOrdered(src[k]))
	}
	return out
}

func canonSourceFilter(v any) any {
	switch x := v.(type) {
	case bool:
		return jmapOf("includes", []any{}, "excludes", []any{})
	case string:
		return jmapOf("includes", []any{x})
	case []any:
		return jmapOf("includes", x)
	case map[string]any:
		j := newJmap()
		for _, k := range []string{"includes", "excludes"} {
			if e, ok := x[k]; ok {
				if s, ok := e.(string); ok {
					e = []any{s}
				}
				j.set(k, e)
			}
		}
		return j
	}
	return v
}

func canonSort(v any) any {
	l, ok := v.([]any)
	if !ok {
		l = []any{v}
	}
	out := make([]any, 0, len(l))
	for _, e := range l {
		switch x := e.(type) {
		case string:
			ord := "asc"
			if x == "_score" {
				ord = "desc"
			}
			out = append(out, jmapOf(x, jmapOf("order", ord)))
		case map[string]any:
			for _, f := range sortedKeys(x) {
				switch o := x[f].(type) {
				case string:
					out = append(out, jmapOf(f, jmapOf("order", strings.ToLower(o))))
				default:
					out = append(out, jmapOf(f, canonOrdered(o)))
				}
			}
		default:
			out = append(out, e)
		}
	}
	return out
}

// fieldBody returns a single-field query's field and its object form
// (a bare value v becomes {key: v}).
func fieldBody(q map[string]any, key string) (string, map[string]any, bool) {
	for _, f := range sortedKeys(q) {
		if f == "boost" || f == "_name" {
			continue
		}
		if m, ok := q[f].(map[string]any); ok {
			return f, m, true
		}
		return f, map[string]any{key: q[f]}, true
	}
	return "", nil, false
}

func setIf(j *jmap, m map[string]any, keys ...string) {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			j.set(k, v)
		}
	}
}

func upperStr(v any, def string) string {
	if s, ok := v.(string); ok && s != "" {
		return strings.ToUpper(s)
	}
	return def
}

func boolOr(v any, def bool) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	return def
}

// alertCanonQuery re-renders one query.
func alertCanonQuery(v any) any {
	q, ok := v.(map[string]any)
	if !ok || len(q) != 1 {
		return canonOrdered(v)
	}
	var typ string
	for k := range q {
		typ = k
	}
	body, _ := q[typ].(map[string]any)
	if body == nil {
		return canonOrdered(v)
	}
	var r any
	switch typ {
	case "match_all", "match_none":
		r = jmapOf("boost", canonBoost(body))
	case "term":
		f, m, ok := fieldBody(body, "value")
		if !ok {
			return canonOrdered(v)
		}
		j := jmapOf("value", m["value"])
		if b, _ := m["case_insensitive"].(bool); b {
			j.set("case_insensitive", true)
		}
		j.set("boost", canonBoost(m))
		r = jmapOf(f, j)
	case "terms":
		j := newJmap()
		for _, f := range sortedKeys(body) {
			if f != "boost" && f != "_name" {
				j.set(f, body[f])
			}
		}
		j.set("boost", canonBoost(body))
		r = j
	case "range":
		f, m, ok := fieldBody(body, "")
		if !ok {
			return canonOrdered(v)
		}
		var from, to any
		incL, incU := true, true
		if x, ok := m["from"]; ok {
			from = x
			incL = boolOr(m["include_lower"], true)
		}
		if x, ok := m["to"]; ok {
			to = x
			incU = boolOr(m["include_upper"], true)
		}
		if x, ok := m["gte"]; ok {
			from, incL = x, true
		}
		if x, ok := m["gt"]; ok {
			from, incL = x, false
		}
		if x, ok := m["lte"]; ok {
			to, incU = x, true
		}
		if x, ok := m["lt"]; ok {
			to, incU = x, false
		}
		j := jmapOf("from", from, "to", to, "include_lower", incL, "include_upper", incU)
		setIf(j, m, "time_zone", "format", "relation")
		j.set("boost", canonBoost(m))
		r = jmapOf(f, j)
	case "match":
		f, m, ok := fieldBody(body, "query")
		if !ok {
			return canonOrdered(v)
		}
		j := jmapOf("query", m["query"], "operator", upperStr(m["operator"], "OR"))
		setIf(j, m, "analyzer")
		if fz, ok := m["fuzziness"]; ok {
			j.set("fuzziness", fmt.Sprint(fz))
		}
		j.set("prefix_length", intOr(m["prefix_length"], 0)).set("max_expansions", intOr(m["max_expansions"], 50))
		if ms, ok := m["minimum_should_match"]; ok {
			j.set("minimum_should_match", fmt.Sprint(ms))
		}
		setIf(j, m, "fuzzy_rewrite")
		j.set("fuzzy_transpositions", boolOr(m["fuzzy_transpositions"], true)).set("lenient", boolOr(m["lenient"], false)).
			set("zero_terms_query", upperStr(m["zero_terms_query"], "NONE")).
			set("auto_generate_synonyms_phrase_query", boolOr(m["auto_generate_synonyms_phrase_query"], true)).
			set("boost", canonBoost(m))
		r = jmapOf(f, j)
	case "match_phrase":
		f, m, ok := fieldBody(body, "query")
		if !ok {
			return canonOrdered(v)
		}
		j := jmapOf("query", m["query"])
		setIf(j, m, "analyzer")
		j.set("slop", intOr(m["slop"], 0)).set("zero_terms_query", upperStr(m["zero_terms_query"], "NONE")).set("boost", canonBoost(m))
		r = jmapOf(f, j)
	case "exists":
		r = jmapOf("field", body["field"], "boost", canonBoost(body))
	case "ids":
		vals := body["values"]
		if vals == nil {
			vals = []any{}
		}
		r = jmapOf("values", vals, "boost", canonBoost(body))
	case "wildcard":
		f, m, ok := fieldBody(body, "wildcard")
		if !ok {
			return canonOrdered(v)
		}
		w := m["wildcard"]
		if w == nil {
			w = m["value"]
		}
		j := jmapOf("wildcard", w)
		setIf(j, m, "rewrite")
		if b, _ := m["case_insensitive"].(bool); b {
			j.set("case_insensitive", true)
		}
		j.set("boost", canonBoost(m))
		r = jmapOf(f, j)
	case "prefix":
		f, m, ok := fieldBody(body, "value")
		if !ok {
			return canonOrdered(v)
		}
		j := jmapOf("value", m["value"])
		setIf(j, m, "rewrite")
		if b, _ := m["case_insensitive"].(bool); b {
			j.set("case_insensitive", true)
		}
		j.set("boost", canonBoost(m))
		r = jmapOf(f, j)
	case "bool":
		j := newJmap()
		for _, k := range []string{"must", "filter", "must_not", "should"} {
			c, ok := body[k]
			if !ok {
				continue
			}
			l, isList := c.([]any)
			if !isList {
				l = []any{c}
			}
			if len(l) == 0 {
				continue
			}
			out := make([]any, len(l))
			for i, e := range l {
				out[i] = alertCanonQuery(e)
			}
			j.set(k, out)
		}
		j.set("adjust_pure_negative", boolOr(body["adjust_pure_negative"], true))
		if ms, ok := body["minimum_should_match"]; ok {
			j.set("minimum_should_match", fmt.Sprint(ms))
		}
		j.set("boost", canonBoost(body))
		r = j
	case "query_string":
		j := jmapOf("query", body["query"])
		setIf(j, body, "default_field")
		flds := body["fields"]
		if flds == nil {
			flds = []any{}
		}
		j.set("fields", flds).set("type", strOr(body["type"], "best_fields")).
			set("default_operator", strings.ToLower(strOr(body["default_operator"], "or")))
		setIf(j, body, "analyzer", "quote_analyzer")
		j.set("max_determinized_states", intOr(body["max_determinized_states"], 10000)).
			set("enable_position_increments", boolOr(body["enable_position_increments"], true)).
			set("fuzziness", fmt.Sprint(anyOr(body["fuzziness"], "AUTO"))).
			set("fuzzy_prefix_length", intOr(body["fuzzy_prefix_length"], 0)).
			set("fuzzy_max_expansions", intOr(body["fuzzy_max_expansions"], 50)).
			set("phrase_slop", intOr(body["phrase_slop"], 0))
		setIf(j, body, "analyze_wildcard", "minimum_should_match", "time_zone")
		j.set("escape", boolOr(body["escape"], false)).
			set("auto_generate_synonyms_phrase_query", boolOr(body["auto_generate_synonyms_phrase_query"], true)).
			set("fuzzy_transpositions", boolOr(body["fuzzy_transpositions"], true)).
			set("boost", canonBoost(body))
		r = j
	case "multi_match":
		j := jmapOf("query", body["query"])
		var fl []any
		if l, ok := body["fields"].([]any); ok {
			for _, f := range l {
				s := fmt.Sprint(f)
				if !strings.Contains(s, "^") {
					s += "^1.0"
				}
				fl = append(fl, s)
			}
		}
		if fl == nil {
			fl = []any{}
		}
		j.set("fields", fl).set("type", strOr(body["type"], "best_fields")).set("operator", upperStr(body["operator"], "OR"))
		setIf(j, body, "analyzer")
		j.set("slop", intOr(body["slop"], 0))
		if fz, ok := body["fuzziness"]; ok {
			j.set("fuzziness", fmt.Sprint(fz))
		}
		j.set("prefix_length", intOr(body["prefix_length"], 0)).set("max_expansions", intOr(body["max_expansions"], 50))
		setIf(j, body, "minimum_should_match", "tie_breaker")
		j.set("zero_terms_query", upperStr(body["zero_terms_query"], "NONE")).
			set("auto_generate_synonyms_phrase_query", boolOr(body["auto_generate_synonyms_phrase_query"], true)).
			set("fuzzy_transpositions", boolOr(body["fuzzy_transpositions"], true)).
			set("boost", canonBoost(body))
		r = j
	default:
		return canonOrdered(v)
	}
	return jmapOf(typ, r)
}

func intOr(v any, def int64) any {
	if v == nil {
		return def
	}
	if n, ok := jsonInt(v); ok {
		return n
	}
	return v
}

func strOr(v any, def string) string {
	if s, ok := v.(string); ok && s != "" {
		return s
	}
	return def
}

func anyOr(v, def any) any {
	if v == nil {
		return def
	}
	return v
}

// canonAggs re-renders an aggregations object.
func canonAggs(v any) any {
	m, ok := v.(map[string]any)
	if !ok {
		return v
	}
	out := newJmap()
	for _, name := range sortedKeysStable(m) {
		def, ok := m[name].(map[string]any)
		if !ok {
			out.set(name, canonOrdered(m[name]))
			continue
		}
		j := newJmap()
		var sub any
		for _, k := range sortedKeys(def) {
			switch k {
			case "aggs", "aggregations":
				sub = def[k]
			case "meta":
			default:
				j.set(k, canonAgg(k, def[k]))
			}
		}
		if meta, ok := def["meta"]; ok {
			j.set("meta", canonOrdered(meta))
		}
		if sub != nil {
			j.set("aggregations", canonAggs(sub))
		}
		out.set(name, j)
	}
	return out
}

// sortedKeysStable: aggregation names keep their given order where known;
// map[string]any lost it, so the names are sorted.
func sortedKeysStable(m map[string]any) []string { return sortedKeys(m) }

func canonAgg(typ string, v any) any {
	b, ok := v.(map[string]any)
	if !ok {
		return v
	}
	switch typ {
	case "terms":
		j := newJmap()
		setIf(j, b, "field", "script", "missing", "value_type")
		j.set("size", intOr(b["size"], 10))
		setIf(j, b, "shard_size")
		j.set("min_doc_count", intOr(b["min_doc_count"], 1)).set("shard_min_doc_count", intOr(b["shard_min_doc_count"], 0)).
			set("show_term_doc_count_error", boolOr(b["show_term_doc_count_error"], false))
		setIf(j, b, "execution_hint", "collect_mode", "include", "exclude")
		j.set("order", canonOrder(b["order"]))
		return j
	case "composite":
		j := jmapOf("size", intOr(b["size"], 10))
		var srcs []any
		if l, ok := b["sources"].([]any); ok {
			for _, s := range l {
				sm, _ := s.(map[string]any)
				for _, name := range sortedKeys(sm) {
					def, _ := sm[name].(map[string]any)
					for _, st := range sortedKeys(def) {
						sb, _ := def[st].(map[string]any)
						sj := newJmap()
						setIf(sj, sb, "field", "script", "value_type")
						sj.set("missing_bucket", boolOr(sb["missing_bucket"], false))
						if st == "date_histogram" || st == "histogram" {
							setIf(sj, sb, "interval", "fixed_interval", "calendar_interval", "time_zone", "offset", "format")
						}
						sj.set("order", strOr(sb["order"], "asc"))
						srcs = append(srcs, jmapOf(name, jmapOf(st, sj)))
					}
				}
			}
		}
		j.set("sources", srcs)
		setIf(j, b, "after")
		return j
	case "date_histogram":
		j := jmapOf("field", b["field"])
		setIf(j, b, "format", "time_zone", "interval", "fixed_interval", "calendar_interval")
		j.set("offset", intOr(b["offset"], 0)).set("order", canonOrderOne(b["order"])).set("keyed", boolOr(b["keyed"], false)).
			set("min_doc_count", intOr(b["min_doc_count"], 0))
		setIf(j, b, "extended_bounds", "hard_bounds", "missing")
		return j
	case "histogram":
		j := jmapOf("field", b["field"], "interval", jd(b["interval"]), "offset", jd(anyOr(b["offset"], 0)))
		j.set("order", canonOrderOne(b["order"])).set("keyed", boolOr(b["keyed"], false)).set("min_doc_count", intOr(b["min_doc_count"], 0))
		setIf(j, b, "extended_bounds", "hard_bounds", "missing")
		return j
	case "range":
		j := jmapOf("field", b["field"])
		var rs []any
		if l, ok := b["ranges"].([]any); ok {
			for _, r := range l {
				rm, _ := r.(map[string]any)
				rj := newJmap()
				setIf(rj, rm, "key")
				if x, ok := rm["from"]; ok {
					rj.set("from", jd(x))
				}
				if x, ok := rm["to"]; ok {
					rj.set("to", jd(x))
				}
				rs = append(rs, rj)
			}
		}
		j.set("ranges", rs).set("keyed", boolOr(b["keyed"], false))
		return j
	case "filter":
		return alertCanonQuery(b)
	case "top_hits":
		j := jmapOf("from", intOr(b["from"], 0), "size", intOr(b["size"], 3), "version", boolOr(b["version"], false),
			"seq_no_primary_term", boolOr(b["seq_no_primary_term"], false), "explain", boolOr(b["explain"], false))
		if s, ok := b["_source"]; ok {
			j.set("_source", canonSourceFilter(s))
		}
		if s, ok := b["sort"]; ok {
			j.set("sort", canonSort(s))
		}
		return j
	}
	return canonOrdered(b)
}

func canonOrderOne(v any) any {
	if m, ok := v.(map[string]any); ok {
		for _, k := range sortedKeys(m) {
			return jmapOf(k, strings.ToLower(fmt.Sprint(m[k])))
		}
	}
	return jmapOf("_key", "asc")
}

func canonOrder(v any) any {
	var l []any
	switch x := v.(type) {
	case map[string]any:
		for _, k := range sortedKeys(x) {
			l = append(l, jmapOf(k, strings.ToLower(fmt.Sprint(x[k]))))
		}
	case []any:
		for _, e := range x {
			if m, ok := e.(map[string]any); ok {
				for _, k := range sortedKeys(m) {
					l = append(l, jmapOf(k, strings.ToLower(fmt.Sprint(m[k]))))
				}
			}
		}
	}
	if len(l) == 0 {
		return []any{jmapOf("_count", "desc"), jmapOf("_key", "asc")}
	}
	// a single non-_key order gets _key asc as a tie-breaker
	if len(l) == 1 {
		if k := l[0].(*jmap).keys[0]; k != "_key" {
			l = append(l, jmapOf("_key", "asc"))
		}
	}
	return l
}
