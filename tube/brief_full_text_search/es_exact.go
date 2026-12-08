package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"context"
	"math"
	"sort"
	"strconv"
	"strings"

	bsearch "github.com/glycerine/bleve/v2/search"
	"github.com/glycerine/bleve/v2/search/searcher"
)

// Exact sets (DETAILED_DESIGN §20.5): the documents a query matches,
// from a view's postings alone, for a query bleve answers exactly:
// match_all and match_none; term and terms on a keyword field (no
// normalizer, case sensitive, a value of at most esKeywordMax bytes);
// range on a number or date; bool and constant_score over these (a
// should clause only where it is optional, or one must match). A search
// that wants no hits (size 0) then needs no document's source: its count
// is the set's, its aggregations come from doc values (es_dv_rows.go).

// exactSet returns the view's documents q (query JSON) matches, as
// bleve document numbers, ascending; false if bleve cannot say exactly.
func (v *esIxView) exactSet(q any, e *esEnv) ([]int32, bool) {
	if v.r == nil {
		return nil, false
	}
	if q == nil {
		return v.allNums()
	}
	m, ok := q.(map[string]any)
	if !ok || len(m) != 1 {
		if ok && len(m) == 0 {
			return v.allNums()
		}
		return nil, false
	}
	for name, body := range m {
		bm, _ := body.(map[string]any)
		switch name {
		case "match_all":
			if !onlyKeys(bm, "boost", "_name") {
				return nil, false
			}
			return v.allNums()
		case "match_none":
			return []int32{}, true
		case "term":
			field, p, err := fieldSpec(name, body, "value")
			if err != nil || !onlyKeys(p, "value", "boost", "_name", "case_insensitive") || p["case_insensitive"] == true {
				return nil, false
			}
			return v.keywordSet(e, field, []any{p["value"]})
		case "terms":
			var field string
			var vals []any
			for k, x := range bm {
				if k == "boost" || k == "_name" {
					continue
				}
				l, ok := x.([]any)
				if !ok || field != "" {
					return nil, false
				}
				field, vals = k, l
			}
			if field == "" {
				return nil, false
			}
			return v.keywordSet(e, field, vals)
		case "range":
			field, p, err := fieldSpec(name, body, "")
			if err != nil {
				return nil, false
			}
			return v.rangeSet(e, field, p)
		case "constant_score":
			if !onlyKeys(bm, "filter", "boost", "_name") {
				return nil, false
			}
			return v.exactSet(bm["filter"], e)
		case "bool":
			return v.boolSet(e, bm)
		}
	}
	return nil, false
}

// onlyKeys: m has no key but these.
func onlyKeys(m map[string]any, keys ...string) bool {
	for k := range m {
		ok := false
		for _, w := range keys {
			if k == w {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	return true
}

// allNums is every document of the view.
func (v *esIxView) allNums() ([]int32, bool) {
	dr, err := v.r.DocIDReaderAll()
	if err != nil {
		return nil, false
	}
	defer dr.Close()
	out := make([]int32, 0, v.n)
	for {
		id, err := dr.Next()
		if err != nil {
			return nil, false
		}
		if id == nil {
			break
		}
		n := id.Value()
		if n > math.MaxInt32 {
			return nil, false
		}
		out = append(out, int32(n))
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, true
}

// keywordSet: the documents whose keyword field holds one of vals.
func (v *esIxView) keywordSet(e *esEnv, field string, vals []any) ([]int32, bool) {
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
	if f.Type != "keyword" || f.Normalizer != "" {
		return nil, false
	}
	fx := v.field(e, field, false)
	if fx == nil {
		return nil, false
	}
	var ls [][]int32
	for _, x := range vals {
		want, ok := queryValue(f, x, e.now)
		if !ok {
			continue
		}
		p, exact, ok := fx.postings(scalarString(want))
		if !ok || !exact {
			return nil, false
		}
		ls = append(ls, p)
	}
	if len(ls) == 0 {
		return []int32{}, true
	}
	return union32(ls...), true
}

// rangeSet: the documents with a value of a number or date field
// within p's bounds, as rangeQuery bounds it.
func (v *esIxView) rangeSet(e *esEnv, field string, p map[string]any) ([]int32, bool) {
	if !onlyKeys(p, "gt", "gte", "lt", "lte", "from", "to", "include_lower", "include_upper", "format", "time_zone", "boost", "_name") {
		return nil, false
	}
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
	if !isNumeric(f) || v.field(e, field, false) == nil {
		return nil, false
	}
	format, _ := p["format"].(string)
	tz, _ := p["time_zone"].(string)
	loc, err := esLocation(tz)
	if err != nil {
		return nil, false
	}
	isDate := f.Type == "date" || f.Type == "date_nanos"
	lo, hi := math.Inf(-1), math.Inf(1)
	loIn, hiIn := true, true
	inclLower, hasLower := p["include_lower"].(bool)
	inclUpper, hasUpper := p["include_upper"].(bool)
	for k, bv := range p {
		if bv == nil {
			continue
		}
		var upper, incl bool
		switch k {
		case "gt":
		case "gte", "from":
			incl = true
		case "lt":
			upper = true
		case "lte", "to":
			upper, incl = true, true
		default:
			continue
		}
		if upper && hasUpper {
			incl = inclUpper
		}
		if !upper && hasLower {
			incl = inclLower
		}
		var y float64
		if isDate {
			var ms int64
			if s, isStr := bv.(string); isStr {
				// gt and lte round up, gte and lt round down
				roundUp := upper == incl
				ms, err = dateMath(s, e.now, orDefault(format, f.Format), loc, roundUp)
				if err != nil {
					return nil, false
				}
				if roundUp {
					ms = roundUpPartialDate(s, ms, orDefault(format, f.Format), loc)
				}
			} else {
				ms, _ = toEpochMillis(bv, format)
			}
			y = float64(ms)
		} else {
			if y, err = strconv.ParseFloat(scalarString(bv), 64); err != nil {
				return []int32{}, true // as rangeQuery: nothing matches
			}
		}
		if upper {
			if y < hi || y == hi && !incl {
				hi, hiIn = y, incl
			}
		} else if y > lo || y == lo && !incl {
			lo, loIn = y, incl
		}
	}
	return v.numericRange(field+esNumericSuffix, lo, hi, loIn, hiIn)
}

// numericRange: the documents with a number in [lo, hi] (bounds
// inclusive or not; infinite: none) in a numeric field.
func (v *esIxView) numericRange(field string, lo, hi float64, loIn, hiIn bool) ([]int32, bool) {
	var min, max *float64
	if !math.IsInf(lo, -1) {
		min = &lo
	}
	if !math.IsInf(hi, 1) {
		max = &hi
	}
	ctx := context.Background()
	s, err := searcher.NewNumericRangeSearcher(ctx, v.r, min, max, &loIn, &hiIn, field, 1, bsearch.SearcherOptions{})
	if err != nil {
		return nil, false
	}
	defer s.Close()
	sctx := &bsearch.SearchContext{DocumentMatchPool: bsearch.NewDocumentMatchPool(s.DocumentMatchPoolSize(), 0)}
	var out []int32
	for {
		dm, err := s.Next(sctx)
		if err != nil {
			return nil, false
		}
		if dm == nil {
			break
		}
		n := dm.IndexInternalID.Value()
		sctx.DocumentMatchPool.Put(dm)
		if n > math.MaxInt32 {
			return nil, false
		}
		out = append(out, int32(n))
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, true
}

// boolSet: a bool query's documents: its must and filter clauses' sets
// intersected, should's united where one must match, less must_not's.
func (v *esIxView) boolSet(e *esEnv, m map[string]any) ([]int32, bool) {
	var must, should, mustNot [][]int32
	nMustFilter, nShould := 0, 0
	for k, x := range m {
		var dst *[][]int32
		switch k {
		case "must", "filter":
			dst = &must
		case "should":
			dst = &should
		case "must_not":
			dst = &mustNot
		case "minimum_should_match", "boost", "_name", "adjust_pure_negative":
			continue
		default:
			return nil, false
		}
		for _, q := range asList(x) {
			set, ok := v.exactSet(q, e)
			if !ok {
				return nil, false
			}
			*dst = append(*dst, set)
			switch k {
			case "must", "filter":
				nMustFilter++
			case "should":
				nShould++
			}
		}
	}
	msm := 0
	if nShould > 0 && nMustFilter == 0 {
		msm = 1
	}
	if x, ok := m["minimum_should_match"]; ok {
		msm = minShouldMatch(scalarString(x), nShould)
	}
	if msm > 1 {
		return nil, false
	}
	var out []int32
	switch {
	case len(must) > 0:
		out = must[0]
		for _, s := range must[1:] {
			out = inter32(out, s)
		}
		if msm == 1 {
			out = inter32(out, union32(should...))
		}
	case msm == 1:
		out = union32(should...)
	default:
		all, ok := v.allNums()
		if !ok {
			return nil, false
		}
		out = all
	}
	if len(mustNot) > 0 {
		out = minus32(out, union32(mustNot...))
	}
	if out == nil {
		out = []int32{}
	}
	return out, true
}

// minus32: a less b (both ascending).
func minus32(a, b []int32) []int32 {
	out := make([]int32, 0, len(a))
	j := 0
	for _, x := range a {
		for j < len(b) && b[j] < x {
			j++
		}
		if j < len(b) && b[j] == x {
			continue
		}
		out = append(out, x)
	}
	return out
}
