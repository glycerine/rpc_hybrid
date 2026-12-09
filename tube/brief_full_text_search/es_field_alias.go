package brief

import "strings"

// Field aliases. A mapping's {"type":"alias","path":"target"} field stands
// for its target wherever a search names a field. A search resolves them
// once, before it runs: resolveFieldAliases rewrites the request's query,
// post_filter, aggregations, sort and collapse to name the targets, so
// every path after (exact sets, shard aggregations from doc values, the
// scan over sources) sees only real fields, and an alias costs nothing
// to index or store. What reads a field by the name the request gave it
// (docvalue_fields, fields, scripts' doc['alias']) reads the target's
// values too: esFieldTable gives an alias its target's type and source.
// query_string's field:value text is resolved as it is parsed.

// aliasQueryKey is the hidden query_string key carrying the aliases.
const aliasQueryKey = "__field_aliases"

// mappingFieldNames adds a mapping's alias paths (to their targets) to
// aliases and its other field paths to concrete.
func mappingFieldNames(mappings map[string]any, aliases map[string]string, concrete map[string]bool) {
	var walk func(prefix string, props map[string]any)
	walk = func(prefix string, props map[string]any) {
		for name, v := range props {
			fm, ok := v.(map[string]any)
			if !ok {
				continue
			}
			p := prefix + name
			if fm["type"] == "alias" {
				if t, _ := fm["path"].(string); t != "" {
					aliases[p] = t
				}
				continue
			}
			concrete[p] = true
			if sub, ok := fm["properties"].(map[string]any); ok {
				walk(p+".", sub)
			}
			if fields, ok := fm["fields"].(map[string]any); ok {
				for f := range fields {
					concrete[p+"."+f] = true
				}
			}
		}
	}
	if props, ok := mappings["properties"].(map[string]any); ok {
		walk("", props)
	}
}

// searchFieldAliases returns the aliases of the searched indices' mappings.
// A name that is an alias in one index and a field (or another alias's
// name for a different target) in another is left alone: each index
// would need its own rewrite.
func searchFieldAliases(mappings []map[string]any) map[string]string {
	aliases := map[string]string{}
	concrete := map[string]bool{}
	conflict := map[string]bool{}
	for _, m := range mappings {
		al := map[string]string{}
		mappingFieldNames(m, al, concrete)
		for a, t := range al {
			if old, ok := aliases[a]; ok && old != t {
				conflict[a] = true
			}
			aliases[a] = t
		}
	}
	for a := range aliases {
		if concrete[a] || conflict[a] {
			delete(aliases, a)
		}
	}
	if len(aliases) == 0 {
		return nil
	}
	return aliases
}

// resolveFieldAliases rewrites r to name aliases' targets.
func (r *esSearchReq) resolveFieldAliases(al map[string]string) {
	if len(al) == 0 {
		return
	}
	if r.query != nil {
		r.query = aliasRewrite(r.query, al, "")
	}
	if r.postFilter != nil {
		r.postFilter = aliasRewrite(r.postFilter, al, "")
	}
	if r.aggs != nil {
		r.aggs, _ = aliasRewrite(r.aggs, al, "aggs").(map[string]any)
	}
	if r.sort != nil {
		r.sort = aliasRewrite(r.sort, al, "sort")
	}
	for i := range r.sortKeys {
		if t, ok := al[r.sortKeys[i].field]; ok {
			r.sortKeys[i].field = t
		}
	}
	if t, ok := al[r.collapse]; ok {
		r.collapse = t
	}
}

// aliasFieldKeyed are the queries (and sort) whose keys are field names.
var aliasFieldKeyed = map[string]bool{
	"term": true, "terms": true, "range": true, "match": true, "match_phrase": true,
	"match_phrase_prefix": true, "match_bool_prefix": true, "prefix": true, "wildcard": true,
	"regexp": true, "fuzzy": true, "terms_set": true, "intervals": true, "span_term": true,
	"geo_distance": true, "geo_bounding_box": true, "geo_shape": true, "geo_polygon": true,
	"sort": true,
}

// aliasName resolves a field name, keeping a ^boost suffix.
func aliasName(s string, al map[string]string) string {
	name, boost, hasBoost := strings.Cut(s, "^")
	if t, ok := al[name]; ok {
		if hasBoost {
			return t + "^" + boost
		}
		return t
	}
	return s
}

// aliasRewrite returns v with alias field names resolved; parent is the
// key v is under.
func aliasRewrite(v any, al map[string]string, parent string) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, c := range x {
			nk := k
			if aliasFieldKeyed[parent] {
				if t, ok := al[k]; ok {
					nk = t
				}
			}
			switch k {
			case "script", "buckets_path", "_source", "docvalue_fields", "highlight":
				out[nk] = c // by the names the request gave
				continue
			case "field", "default_field":
				if s, ok := c.(string); ok {
					out[nk] = aliasName(s, al)
					continue
				}
			case "fields":
				if l, ok := c.([]any); ok {
					nl := make([]any, len(l))
					for i, e := range l {
						if s, ok := e.(string); ok {
							e = aliasName(s, al)
						}
						nl[i] = e
					}
					out[nk] = nl
					continue
				}
			}
			c = aliasRewrite(c, al, k)
			if k == "query_string" || k == "simple_query_string" {
				if m, ok := c.(map[string]any); ok {
					m[aliasQueryKey] = al
				}
			}
			out[nk] = c
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			if s, ok := e.(string); ok && parent == "sort" {
				out[i] = aliasName(s, al)
				continue
			}
			out[i] = aliasRewrite(e, al, parent)
		}
		return out
	}
	return v
}

// queryAliases returns the aliases a query_string carries.
func queryAliases(m map[string]any) map[string]string {
	switch x := m[aliasQueryKey].(type) {
	case map[string]string:
		return x
	case map[string]any:
		out := make(map[string]string, len(x))
		for k, v := range x {
			if s, ok := v.(string); ok {
				out[k] = s
			}
		}
		return out
	}
	return nil
}
