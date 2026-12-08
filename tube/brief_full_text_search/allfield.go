package brief

import (
	"encoding/json"
	"reflect"
	"strings"

	"github.com/glycerine/bleve/v2"
	"github.com/glycerine/bleve/v2/mapping"
	"github.com/glycerine/bleve/v2/search/query"
)

// The composite _all field indexes every field's terms a second time,
// for searches that name no field: about a quarter of what indexing
// allocates. Elasticsearch dropped it in 6.0. Brief keeps it as an index
// option, off unless asked for (IndexSpec.AllField: settings all_field
// natively, index.brief.all_field by the ES API), recorded in the
// index's mapping as a disabled _all sub-document, which bleve honors.
// Without it, a search that names no field (or names _all) looks in
// each of the index's own fields instead (allFieldless).

// withAllField records in the mapping raw whether documents get an _all
// field: on, bleve's default; off, a disabled _all in the default and
// every type mapping that does not say already.
func withAllField(raw []byte, on bool) ([]byte, error) {
	if on {
		return raw, nil
	}
	im := bleve.NewIndexMapping()
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, im); err != nil {
			return nil, err
		}
	}
	dms := []*mapping.DocumentMapping{im.DefaultMapping}
	for _, dm := range im.TypeMapping {
		dms = append(dms, dm)
	}
	changed := false
	for _, dm := range dms {
		if dm == nil || dm.Properties["_all"] != nil {
			continue
		}
		dm.AddSubDocumentMapping("_all", &mapping.DocumentMapping{Enabled: false})
		changed = true
	}
	if !changed {
		return raw, nil
	}
	return json.Marshal(im)
}

// allFieldOff reports whether the mapping keeps documents out of _all.
func allFieldOff(im *mapping.IndexMappingImpl) bool {
	if im == nil || im.DefaultMapping == nil {
		return false
	}
	all := im.DefaultMapping.Properties["_all"]
	return all != nil && !all.Enabled
}

// allFieldless rewrites q so that each part naming no field (or _all)
// looks in every one of fields instead, any of them matching. It copies
// what it changes: q may be shared.
func allFieldless(q query.Query, fields []string) (query.Query, error) {
	switch x := q.(type) {
	case *query.QueryStringQuery:
		p, err := x.Parse()
		if err != nil {
			return nil, err
		}
		return allFieldless(p, fields)
	case *query.BooleanQuery:
		c := cloneQuery(x).(*query.BooleanQuery)
		for _, p := range []*query.Query{&c.Must, &c.Should, &c.MustNot, &c.Filter} {
			if *p != nil {
				r, err := allFieldless(*p, fields)
				if err != nil {
					return nil, err
				}
				*p = r
			}
		}
		return c, nil
	case *query.ConjunctionQuery:
		c := cloneQuery(x).(*query.ConjunctionQuery)
		c.Conjuncts = append([]query.Query(nil), x.Conjuncts...)
		for i, s := range c.Conjuncts {
			r, err := allFieldless(s, fields)
			if err != nil {
				return nil, err
			}
			c.Conjuncts[i] = r
		}
		return c, nil
	case *query.DisjunctionQuery:
		c := cloneQuery(x).(*query.DisjunctionQuery)
		c.Disjuncts = append([]query.Query(nil), x.Disjuncts...)
		for i, s := range c.Disjuncts {
			r, err := allFieldless(s, fields)
			if err != nil {
				return nil, err
			}
			c.Disjuncts[i] = r
		}
		return c, nil
	case query.FieldableQuery:
		if f := x.Field(); f != "" && f != "_all" {
			return q, nil
		}
		var each []query.Query
		for _, f := range fields {
			c := cloneQuery(x).(query.FieldableQuery)
			c.SetField(f)
			each = append(each, c)
		}
		if len(each) == 0 {
			return query.NewMatchNoneQuery(), nil
		}
		return query.NewDisjunctionQuery(each), nil
	}
	return q, nil
}

// cloneQuery is a shallow copy of a query struct.
func cloneQuery(q query.Query) query.Query {
	v := reflect.ValueOf(q)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return q
	}
	n := reflect.New(v.Elem().Type())
	n.Elem().Set(v.Elem())
	return n.Interface().(query.Query)
}

// searchFields are the fields a fieldless search looks in: the index's,
// less bleve's own (_id, _all, ...).
func searchFields(all []string) []string {
	var out []string
	for _, f := range all {
		if !strings.HasPrefix(f, "_") {
			out = append(out, f)
		}
	}
	return out
}
