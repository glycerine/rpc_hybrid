package brief

import "testing"

// TestOS_FloatDocValueFields: a float field's docvalue_fields are its
// float32 doc value widened (1.1 -> 1.100000023841858), while fields reads
// _source (1.1) and wins when both name the field; the sort value and
// range bounds stay as given. Pinned to OpenSearch 3.10.1 and ES 9.5.0,
// which agree; the same holds inside top_hits.
func TestOS_FloatDocValueFields(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/fq", `{"mappings":{"properties":{"f":{"type":"float"},"d":{"type":"double"},"k":{"type":"keyword"}}}}`)
	e.must(200, "POST", "/fq/_bulk?refresh=true", "{\"index\":{\"_id\":\"a\"}}\n{\"f\":1.1,\"d\":1.1,\"k\":\"x\"}\n{\"index\":{\"_id\":\"b\"}}\n{\"f\":2.2,\"d\":2.2,\"k\":\"y\"}\n")
	cases := []struct{ body, want string }{
		{`{"sort":[{"f":"asc"}],"docvalue_fields":["f","d"]}`, `{"d":[1.1],"f":[1.100000023841858]}`},
		{`{"sort":[{"f":"asc"}],"fields":["f"]}`, `{"f":[1.1]}`},
		{`{"sort":[{"f":"asc"}],"fields":["f"],"docvalue_fields":["f"]}`, `{"f":[1.1]}`},
	}
	for _, c := range cases {
		r := e.must(200, "POST", "/fq/_search", c.body)
		if got := js(get(r, "hits.hits.0.fields")); got != c.want {
			t.Fatalf("%s: fields %s, want %s", c.body, got, c.want)
		}
		if got := js(get(r, "hits.hits.0.sort")); got != `[1.1]` {
			t.Fatalf("%s: sort %s", c.body, got)
		}
	}
	for q, want := range map[string]float64{`{"term":{"f":1.1}}`: 1, `{"range":{"f":{"gt":1.1}}}`: 1, `{"range":{"f":{"lte":1.1}}}`: 1} {
		if got := get(e.must(200, "POST", "/fq/_search", `{"query":`+q+`}`), "hits.total.value"); got != want {
			t.Fatalf("%s: %v hits, want %v", q, got, want)
		}
	}
	th := func(extra string) string {
		r := e.must(200, "POST", "/fq/_search", `{"size":0,"aggs":{"t":{"terms":{"field":"k","order":{"_key":"asc"}},"aggs":{"h":{"top_hits":{"size":1,`+extra+`}}}}}}`)
		return js(get(r, "aggregations.t.buckets.0.h.hits.hits.0.fields"))
	}
	if got := th(`"docvalue_fields":["f"]`); got != `{"f":[1.100000023841858]}` {
		t.Fatalf("top_hits docvalue_fields %s", got)
	}
	if got := th(`"fields":["f"]`); got != `{"f":[1.1]}` {
		t.Fatalf("top_hits fields %s", got)
	}
}
