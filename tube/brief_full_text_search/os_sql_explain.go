package brief

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"sort"
	"strings"
)

// _explain of the SQL plugin (os_sql.go): the physical plan the v2 engine
// would run, a ProjectOperator over an OpenSearchIndexScan whose request
// carries the search source the plugin pushes down (query, _source, sort,
// the composite aggregation), rendered as OpenSearch's SearchSourceBuilder
// prints it. A query with no LIMIT pages through a point in time, so its
// request names one (an opaque id here).

func (a *esAPI) osSQLExplain(q *esReq) error {
	if err := sqlRejectParams(q); err != nil {
		return err
	}
	m, err := sqlParseBody(q.body)
	if err != nil {
		return a.sqlFail(q, err, false)
	}
	qs, ok := m["query"].(string)
	if !ok {
		return a.sqlFail(q, sqlPayloadErr(), false)
	}
	var params []any
	if p, ok := m["parameters"]; ok {
		raw, _ := json.Marshal(p)
		if params, err = sqlParams(raw); err != nil {
			return a.sqlFail(q, err, false)
		}
	}
	stmt, err := parseSQL(qs, params)
	if err != nil {
		return a.sqlFail(q, err, false)
	}
	sel, ok := stmt.(*sqlSelect)
	if !ok {
		return a.sqlFail(q, &sqlError{status: 400, typ: "UnsupportedOperationException", details: "Explain of a metadata query is not supported"}, false)
	}
	p, _, err := a.sqlAnalyze(q.ctx, qs, sel)
	if err != nil {
		return a.sqlFail(q, err, false)
	}
	names := make([]string, len(p.cols))
	for i, c := range p.cols {
		names[i] = c.name
		if c.alias != "" {
			names[i] = c.alias
		}
	}
	scan := obsObj{{"name", "OpenSearchIndexScan"},
		{"description", obsObj{{"request", p.explainRequest()}}}, {"children", []any{}}}
	root := obsObj{{"root", obsObj{{"name", "ProjectOperator"},
		{"description", obsObj{{"fields", "[" + strings.Join(names, ", ") + "]"}}},
		{"children", []any{scan}}}}}
	q.w.Header().Set("Content-Type", osJSONContentType)
	q.w.WriteHeader(200)
	_, err = q.w.Write(sqlPretty(root))
	return err
}

func (p *sqlPlan) explainRequest() string {
	src := obsObj{}
	pit := false
	switch {
	case p.aggMode:
		src = append(src, obsKV{"from", 0}, obsKV{"size", 0})
	case p.s.limit >= 0:
		src = append(src, obsKV{"from", p.s.offset}, obsKV{"size", p.s.limit})
	default:
		src = append(src, obsKV{"from", p.s.offset}, obsKV{"size", sqlSizeLimit})
		pit = true
	}
	src = append(src, obsKV{"timeout", "1m"})
	if p.filter != nil {
		src = append(src, obsKV{"query", p.filter.explain()})
	}
	if !p.aggMode {
		var inc []any
		seen := map[string]bool{}
		for _, it := range p.items {
			for _, f := range sqlFieldRefs(it) {
				if !seen[f] {
					seen[f] = true
					inc = append(inc, f)
				}
			}
		}
		if len(inc) > 0 {
			src = append(src, obsKV{"_source", obsObj{{"includes", inc}}})
		}
		var sorts []any
		for _, k := range p.order {
			if k.dv == nil {
				continue
			}
			order, missing := "asc", "_first"
			if k.desc {
				order = "desc"
			}
			if !k.nullsFirst {
				missing = "_last"
			}
			sorts = append(sorts, obsObj{{k.dv.dv, obsObj{{"order", order}, {"missing", missing}}}})
		}
		if len(sorts) > 0 {
			src = append(src, obsKV{"sort", sorts})
		}
	} else {
		aggs := obsObj{}
		for _, a := range p.b.aggList {
			aggs = append(aggs, obsKV{a.text, a.explain()})
		}
		if len(p.groups) == 0 {
			src = append(src, obsKV{"aggregations", aggs})
		} else {
			var sources []any
			for _, g := range p.groups {
				var terms obsObj
				if g.field != nil {
					terms = obsObj{{"field", g.field.dv}}
				} else {
					terms = obsObj{{"script", obsObj{{"source", g.text}, {"lang", "opensearch_compounded_script"}}}}
				}
				terms = append(terms, obsKV{"missing_bucket", true}, obsKV{"missing_order", "first"}, obsKV{"order", "asc"})
				sources = append(sources, obsObj{{g.text, obsObj{{"terms", terms}}}})
			}
			comp := obsObj{{"composite", obsObj{{"size", 1000}, {"sources", sources}}}}
			if len(aggs) > 0 {
				comp = append(comp, obsKV{"aggregations", aggs})
			}
			src = append(src, obsKV{"aggregations", obsObj{{"composite_buckets", comp}}})
		}
	}
	pitStr := "pitId=null, cursorKeepAlive=null"
	if pit {
		b := make([]byte, 48)
		rand.Read(b)
		pitStr = "pitId=" + base64.StdEncoding.EncodeToString(b) + ", cursorKeepAlive=1m"
	}
	return "OpenSearchQueryRequest(indexName=" + p.s.table + ", sourceBuilder=" + sqlCompactJSON(src) +
		", " + pitStr + ", searchAfter=null, searchResponse=null)"
}

func (a *sqlAgg) explain() obsObj {
	if a.star {
		return obsObj{{"value_count", obsObj{{"field", "_index"}}}}
	}
	field := a.arg.text
	if f := a.arg.field; f != nil {
		field = f.dv
	}
	kind := a.fn
	switch {
	case a.fn == "count" && a.distinct:
		kind = "cardinality"
	case a.fn == "count":
		kind = "value_count"
	}
	return obsObj{{kind, obsObj{{"field", field}}}}
}

// sqlFieldRefs lists the columns an expression reads.
func sqlFieldRefs(b *sqlBound) []string {
	if b.field != nil {
		return []string{b.field.path}
	}
	var out []string
	var walk func(e sqlExpr)
	walk = func(e sqlExpr) {
		switch x := e.(type) {
		case *sqlCol:
			out = append(out, strings.Join(x.parts, "."))
		case *sqlFunc:
			for _, a := range x.args {
				walk(a)
			}
		case *sqlBin:
			walk(x.l)
			walk(x.r)
		case *sqlNot:
			walk(x.x)
		case *sqlNeg:
			walk(x.x)
		case *sqlCastE:
			walk(x.x)
		case *sqlCase:
			if x.operand != nil {
				walk(x.operand)
			}
			for _, w := range x.whens {
				walk(w[0])
				walk(w[1])
			}
			if x.els != nil {
				walk(x.els)
			}
		}
	}
	if b.src != nil {
		walk(b.src)
	}
	return out
}

func (f *sqlFilter) explain() any {
	switch f.kind {
	case '&', '|':
		var kids []any
		for _, k := range f.kids {
			kids = append(kids, k.explain())
		}
		key := "filter"
		if f.kind == '|' {
			key = "should"
		}
		return sqlBoolDSL(key, kids)
	case '!':
		return sqlBoolDSL("must_not", []any{f.kids[0].explain()})
	case 's':
		return obsObj{{"script", obsObj{{"script", obsObj{{"source", f.expr.text}, {"lang", "opensearch_compounded_script"}}}, {"boost", sqlOne}}}}
	}
	return sqlCanonDSL(f.dsl)
}

func sqlBoolDSL(key string, kids []any) obsObj {
	return obsObj{{"bool", obsObj{{key, kids}, {"adjust_pure_negative", true}, {"boost", sqlOne}}}}
}

var sqlMatchDefaults = obsObj{{"operator", "OR"}, {"prefix_length", 0}, {"max_expansions", 50},
	{"fuzzy_transpositions", true}, {"lenient", false}, {"zero_terms_query", "NONE"},
	{"auto_generate_synonyms_phrase_query", true}}

// sqlCanonDSL prints a pushed-down query as OpenSearch's query builders do.
func sqlCanonDSL(d map[string]any) any {
	for kind, body := range d {
		bm, _ := body.(map[string]any)
		switch kind {
		case "bool":
			out := obsObj{}
			for _, k := range []string{"must", "filter", "must_not", "should"} {
				if kids, ok := bm[k].([]any); ok {
					var ck []any
					for _, c := range kids {
						cm, _ := c.(map[string]any)
						ck = append(ck, sqlCanonDSL(cm))
					}
					out = append(out, obsKV{k, ck})
				}
			}
			out = append(out, obsKV{"adjust_pure_negative", true}, obsKV{"boost", sqlOne})
			return obsObj{{"bool", out}}
		case "exists":
			return obsObj{{"exists", obsObj{{"field", bm["field"]}, {"boost", sqlOne}}}}
		}
		field := sortedKeysS(bm)[0]
		fb, _ := bm[field].(map[string]any)
		switch kind {
		case "term":
			return obsObj{{"term", obsObj{{field, obsObj{{"value", fb["value"]}, {"boost", sqlOne}}}}}}
		case "range":
			var from, to any
			il, iu := true, true
			for k, v := range fb {
				switch k {
				case "gt":
					from, il = v, false
				case "gte":
					from = v
				case "lt":
					to, iu = v, false
				case "lte":
					to = v
				}
			}
			return obsObj{{"range", obsObj{{field, obsObj{{"from", from}, {"to", to}, {"include_lower", il}, {"include_upper", iu}, {"boost", sqlOne}}}}}}
		case "wildcard":
			return obsObj{{"wildcard", obsObj{{field, obsObj{{"wildcard", fb["wildcard"]}, {"case_insensitive", true}, {"boost", sqlOne}}}}}}
		case "match":
			out := obsObj{{"query", fb["query"]}}
			for _, kv := range sqlMatchDefaults {
				v := kv.v
				if o, ok := fb[kv.k]; ok {
					v = o
				}
				out = append(out, obsKV{kv.k, v})
			}
			return obsObj{{"match", obsObj{{field, append(out, obsKV{"boost", sqlOne})}}}}
		}
		// other relevance queries: their options as given
		out := obsObj{}
		keys := sortedKeysS(fb)
		sort.Strings(keys)
		for _, k := range keys {
			out = append(out, obsKV{k, fb[k]})
		}
		if fb == nil {
			return obsObj{{kind, body}}
		}
		return obsObj{{kind, obsObj{{field, append(out, obsKV{"boost", sqlOne})}}}}
	}
	return obsObj{}
}

var sqlOne = json.Number("1.0")
