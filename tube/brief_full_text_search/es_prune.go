package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"sort"
	"strings"
)

// ---------------- candidate pruning ----------------

// qPruned is a query with a candidate generator: cands returns, in
// ascending order, the bleve document numbers (of the search's view) of
// a superset of the documents the query matches, or false when it
// cannot narrow them.
type qPruned struct {
	esQuery
	cands func(e *esEnv) ([]int32, bool)
}

func candsOf(q esQuery, e *esEnv) ([]int32, bool) {
	if p, ok := q.(qPruned); ok && e.ix != nil {
		return p.cands(e)
	}
	return nil, false
}

func union32(ls ...[]int32) []int32 {
	switch len(ls) {
	case 0:
		return nil
	case 1:
		return ls[0]
	}
	var all []int32
	for _, l := range ls {
		all = append(all, l...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	out := all[:0]
	for i, x := range all {
		if i == 0 || x != all[i-1] {
			out = append(out, x)
		}
	}
	return out
}

func inter32(a, b []int32) []int32 {
	var out []int32
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			i++
		case a[i] > b[j]:
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}

// termCands: the docs whose field holds one of vals (text tokens, or
// keyword values compared exactly).
func termCands(field string, vals []any, ci bool) func(e *esEnv) ([]int32, bool) {
	return func(e *esEnv) ([]int32, bool) {
		if strings.HasPrefix(field, "_") || strings.Contains(field, "*") || e.rt[field] != nil || e.runtime[field] != nil {
			return nil, false
		}
		f := e.field(field)
		if f == nil {
			if e.unmapped(field) {
				return []int32{}, true
			}
			return nil, false
		}
		var keys []string
		switch {
		case isText(f):
			for _, v := range vals {
				keys = append(keys, scalarString(v))
			}
		case f.Type == "keyword" && f.Normalizer == "" && !ci:
			for _, v := range vals {
				want, ok := queryValue(f, v, e.now)
				if !ok {
					continue
				}
				keys = append(keys, scalarString(want))
			}
		default:
			return nil, false
		}
		fx := e.ix.field(e, field, isText(f))
		if fx == nil {
			return nil, false
		}
		var ls [][]int32
		for _, k := range keys {
			p, _, ok := fx.postings(k)
			if !ok {
				return nil, false
			}
			ls = append(ls, p)
		}
		return union32(ls...), true
	}
}

// matchCands: the docs a match-family query on one text field can match:
// those with any query term (match), or with every phrase term.
func matchCands(kind, field string, p map[string]any) func(e *esEnv) ([]int32, bool) {
	for k := range p {
		switch k {
		case "query", "operator", "minimum_should_match", "boost", "_name", "lenient", "zero_terms_query",
			"auto_generate_synonyms_phrase_query", "slop", "tie_breaker",
			"fields", "type": // multi_match's: each field is pruned alone
		default:
			return nil // fuzziness, analyzer, ...: no pruning
		}
	}
	if i := strings.Index(field, "^"); i > 0 {
		field = field[:i]
	}
	if strings.Contains(field, "*") {
		return globMatchCands(kind, field, p)
	}
	return func(e *esEnv) ([]int32, bool) {
		if strings.HasPrefix(field, "_") || e.rt[field] != nil || e.runtime[field] != nil {
			return nil, false
		}
		f := e.field(field)
		if f == nil || !isText(f) {
			return nil, false
		}
		qt := f.searchAnalyzer().queryTerms(scalarString(p["query"]))
		if len(qt) == 0 {
			return nil, false
		}
		fx := e.ix.field(e, field, true)
		if fx == nil {
			return nil, false
		}
		switch kind {
		case "match":
			var ls [][]int32
			for _, t := range qt {
				p, _, ok := fx.postings(t)
				if !ok {
					return nil, false
				}
				ls = append(ls, p)
			}
			return union32(ls...), true
		case "match_phrase", "match_phrase_prefix":
			n := len(qt)
			if kind == "match_phrase_prefix" {
				n-- // the last term is a prefix
			}
			if n <= 0 {
				return nil, false
			}
			out, _, ok := fx.postings(qt[0])
			if !ok {
				return nil, false
			}
			for _, t := range qt[1:n] {
				p, _, ok := fx.postings(t)
				if !ok {
					return nil, false
				}
				out = inter32(out, p)
			}
			return out, true
		}
		return nil, false
	}
}

// globMatchCands narrows a match on a field pattern ("*", as a search
// naming no field gets, or "title.*"): a document matches if one of the
// fields the pattern names does (matchQuery), so its candidates are the
// union of theirs. A text field's are matchCands'; a keyword field's (no
// normalizer) those holding the query's text as a value; a field of
// another type is left out if the text is no value of its type (the
// match is lenient there and cannot match), and otherwise nothing is
// narrowed.
func globMatchCands(kind, pattern string, p map[string]any) func(e *esEnv) ([]int32, bool) {
	return func(e *esEnv) ([]int32, bool) {
		text := scalarString(p["query"])
		var ls [][]int32
		for path, f := range e.fields {
			if !esGlob(pattern, path) || !globbable(f) {
				continue
			}
			if e.rt[path] != nil || e.runtime[path] != nil || strings.HasPrefix(path, "_") {
				return nil, false
			}
			switch {
			case isText(f):
				c, ok := matchCands(kind, path, p)(e)
				if !ok {
					return nil, false
				}
				ls = append(ls, c)
			case f.Type == "keyword" && f.Normalizer == "" && kind != "match_phrase_prefix" && kind != "match_bool_prefix":
				fx := e.ix.field(e, path, false)
				if fx == nil {
					return nil, false
				}
				c, exact, ok := fx.postings(text)
				if !ok || !exact {
					return nil, false
				}
				ls = append(ls, c)
			default:
				if _, ok := queryValue(f, text, e.now); ok {
					return nil, false
				}
			}
		}
		return union32(ls...), true
	}
}

// boolCands: must and filter clauses intersect; the should clauses,
// when at least one must match and every one can narrow, add their
// union to the intersection.
func boolCands(must, filter, should []esQuery, msm int) func(e *esEnv) ([]int32, bool) {
	return func(e *esEnv) ([]int32, bool) {
		var out []int32
		have := false
		for _, q := range append(append([]esQuery{}, must...), filter...) {
			c, ok := candsOf(q, e)
			if !ok {
				continue
			}
			if !have {
				out, have = c, true
			} else {
				out = inter32(out, c)
			}
		}
		if msm >= 1 && len(should) > 0 {
			var ls [][]int32
			all := true
			for _, q := range should {
				c, ok := candsOf(q, e)
				if !ok {
					all = false
					break
				}
				ls = append(ls, c)
			}
			if all {
				u := union32(ls...)
				if !have {
					out, have = u, true
				} else {
					out = inter32(out, u)
				}
			}
		}
		return out, have
	}
}
