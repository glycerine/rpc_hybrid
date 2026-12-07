package brief

import (
	"strings"
	"testing"
)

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

// TestOS_GeoBoundingBoxQueryMappingErrors: a geo_bounding_box query on a
// field the mapping lacks, or that is not a geo field, fails every shard
// (OpenSearch 3.10.1): 400 search_phase_execution_exception "all shards
// failed", grouped, one failure per index, query_shard_exception as the
// root cause. ignore_unmapped turns the unmapped case into no hits.
func TestOS_GeoBoundingBoxQueryMappingErrors(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/gq2", `{"settings":{"number_of_shards":2},"mappings":{"properties":{"loc":{"type":"geo_point"},"k":{"type":"keyword"}}}}`)
	e.must(201, "PUT", "/gq2/_doc/a?refresh=true", `{"loc":{"lat":40.7,"lon":-74},"k":"x"}`)
	box := `{"top_left":{"lat":41,"lon":-75},"bottom_right":{"lat":40,"lon":-73}}`
	for _, c := range []struct{ q, reason string }{
		{`{"bool":{"filter":[{"geo_bounding_box":{"nope":` + box + `}}]}}`, "failed to find geo field [nope]"},
		{`{"geo_bounding_box":{"nope":` + box + `}}`, "failed to find geo field [nope]"},
		{`{"geo_bounding_box":{"k":` + box + `}}`, "for field [k] is not supported for [geo_bounding_box] queries. Must be one of [geo_point] or [geo_shape]"},
	} {
		er := e.mustErr(400, "search_phase_execution_exception", "POST", "/gq2/_search", `{"query":`+c.q+`}`)
		if er["reason"] != "all shards failed" || er["phase"] != "query" || er["grouped"] != true {
			t.Fatalf("%s: %v", c.q, er)
		}
		rc, _ := get(map[string]any{"e": er}, "e.caused_by").(map[string]any)
		if rc == nil || rc["type"] != "query_shard_exception" || !strings.HasSuffix(rc["reason"].(string), c.reason) || rc["index"] != "gq2" {
			t.Fatalf("%s: caused_by %v", c.q, er)
		}
		fs, _ := er["failed_shards"].([]any)
		if len(fs) != 1 || get(map[string]any{"f": fs[0]}, "f.reason.type") != "query_shard_exception" || get(map[string]any{"f": fs[0]}, "f.shard") != float64(0) {
			t.Fatalf("%s: failed_shards %v", c.q, er)
		}
	}
	r := e.do("POST", "/gq2/_search", `{"query":{"geo_bounding_box":{"nope":`+box+`}}}`)
	if get(r.body, "error.root_cause.0.type") != "query_shard_exception" {
		t.Fatalf("root_cause %v", r.body)
	}
}

// TestOS_GeoBoundingBoxQueryPartialShardFailure: when only some target
// indices lack the geo field, OpenSearch answers 200 with the others'
// hits and lists the failed index (grouped, shard 0) under _shards.
func TestOS_GeoBoundingBoxQueryPartialShardFailure(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/gqa", `{"mappings":{"properties":{"loc":{"type":"geo_point"}}}}`)
	e.must(200, "PUT", "/gqb", `{"settings":{"number_of_shards":2},"mappings":{"properties":{"x":{"type":"keyword"}}}}`)
	e.must(201, "PUT", "/gqa/_doc/1?refresh=true", `{"loc":{"lat":40.7,"lon":-74}}`)
	r := e.must(200, "POST", "/gqa,gqb/_search", `{"query":{"geo_bounding_box":{"loc":{"top_left":{"lat":41,"lon":-75},"bottom_right":{"lat":40,"lon":-73}}}}}`)
	sh := js(get(r, "_shards"))
	for _, want := range []string{`"total":3`, `"successful":1`, `"failed":2`, `"reason":"failed to find geo field [loc]"`, `"index":"gqb"`, `"shard":0`} {
		if !strings.Contains(sh, want) {
			t.Fatalf("_shards %s lacks %s", sh, want)
		}
	}
	if get(r, "hits.hits.0._id") != "1" || get(r, "hits.total.value") != float64(1) {
		t.Fatalf("%v", r)
	}
}
