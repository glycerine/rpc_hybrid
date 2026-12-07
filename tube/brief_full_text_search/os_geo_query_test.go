package brief

import "testing"

// TestOS_GeoBoundingBoxQuery: the coordinate map's collar filter as a
// query, pinned to OpenSearch 3.10.1: a constant score of the boost (1 by
// default), 0 in filter context; corners as objects or "lat,lon" strings.
func TestOS_GeoBoundingBoxQuery(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/gq", `{"mappings":{"properties":{"loc":{"type":"geo_point"}}}}`)
	e.must(200, "POST", "/gq/_bulk?refresh=true", `{"index":{"_id":"in"}}
{"loc":{"lat":40.7,"lon":-74}}
{"index":{"_id":"out"}}
{"loc":{"lat":10,"lon":10}}
{"index":{"_id":"none"}}
{"x":1}
`)
	cases := []struct {
		q     string
		score float64
	}{
		{`{"geo_bounding_box":{"loc":{"top_left":{"lat":41,"lon":-75},"bottom_right":{"lat":40,"lon":-73}}}}`, 1},
		{`{"geo_bounding_box":{"boost":2,"loc":{"top_left":"41,-75","bottom_right":"40,-73"}}}`, 2},
		{`{"bool":{"filter":{"geo_bounding_box":{"loc":{"top_left":{"lat":41,"lon":-75},"bottom_right":{"lat":40,"lon":-73}}}}}}`, 0},
	}
	for _, c := range cases {
		r := e.must(200, "POST", "/gq/_search", `{"query":`+c.q+`}`)
		hits, _ := get(r, "hits.hits").([]any)
		if len(hits) != 1 || get(r, "hits.hits.0._id") != "in" || get(r, "hits.hits.0._score") != c.score {
			t.Fatalf("%s: %v", c.q, r)
		}
	}
	r := e.must(200, "POST", "/gq/_search", `{"query":{"geo_bounding_box":{"ignore_unmapped":true,"nope":{"top_left":{"lat":41,"lon":-75},"bottom_right":{"lat":40,"lon":-73}}}}}`)
	if hits, _ := get(r, "hits.hits").([]any); len(hits) != 0 {
		t.Fatalf("unmapped: %v", r)
	}
}
