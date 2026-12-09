package brief

import (
	"fmt"
	"strings"
	"testing"
)

// search.max_buckets (default 65535): a search whose aggregations would
// make more buckets fails with OpenSearch's 503 too_many_buckets_exception
// (recorded from 3.10.1: OSD's TSVB hourly table over four months), and
// a histogram's empty buckets are refused before they are made.
func TestOS_MaxBuckets(t *testing.T) {
	e := newES(t)
	e.os = true
	var bulk strings.Builder
	for i := 0; i < 20; i++ {
		fmt.Fprintf(&bulk, "{\"index\":{\"_index\":\"mb\",\"_id\":\"%d\"}}\n{\"t\":\"2026-12-01T%02d:00:00Z\",\"k\":\"k%02d\"}\n", i, i, i)
	}
	e.must(200, "PUT", "/mb", `{"mappings":{"properties":{"t":{"type":"date"},"k":{"type":"keyword"}}}}`)
	e.must(200, "POST", "/_bulk?refresh=true", bulk.String())

	d := e.must(200, "GET", "/_cluster/settings?include_defaults=true&flat_settings=true", "")
	if v := d["defaults"].(map[string]any)["search.max_buckets"]; v != "65535" {
		t.Errorf("default search.max_buckets %v, want 65535", v)
	}
	tooMany := func(body string, max int) {
		t.Helper()
		// OpenSearch's root_cause is empty here, so not mustErr
		r := e.do("POST", "/mb/_search", body)
		er, _ := r.body["error"].(map[string]any)
		if r.status != 503 || er == nil || er["type"] != "search_phase_execution_exception" {
			t.Fatalf("%s: %d %s", body, r.status, r.raw)
		}
		c, _ := er["caused_by"].(map[string]any)
		want := fmt.Sprintf("Trying to create too many buckets. Must be less than or equal to: [%d] but was [%d]. This limit can be set by changing the [search.max_buckets] cluster level setting.", max, max+1)
		if c == nil || c["type"] != "too_many_buckets_exception" || c["reason"] != want || fmt.Sprint(c["max_buckets"]) != fmt.Sprint(max) {
			t.Errorf("%s: caused_by %v", body, c)
		}
	}
	// a minute histogram over 100 days, empty buckets kept: 144001 buckets
	tooMany(`{"size":0,"aggs":{"h":{"date_histogram":{"field":"t","fixed_interval":"1m","min_doc_count":0,
		"extended_bounds":{"min":"2026-10-01T00:00:00Z","max":"2027-01-09T00:00:00Z"}}}}}`, 65535)
	// the same over a day is fine
	e.must(200, "POST", "/mb/_search", `{"size":0,"aggs":{"h":{"date_histogram":{"field":"t","fixed_interval":"1m","min_doc_count":0}}}}`)

	e.must(200, "PUT", "/_cluster/settings", `{"persistent":{"search.max_buckets":10}}`)
	tooMany(`{"size":0,"aggs":{"k":{"terms":{"field":"k","size":20}}}}`, 10)
	// buckets of sub-aggregations count too: 6 terms + 6 hours
	tooMany(`{"size":0,"aggs":{"k":{"terms":{"field":"k","size":6},"aggs":{"h":{"date_histogram":{"field":"t","fixed_interval":"1h"}}}}}}`, 10)
	e.must(200, "POST", "/mb/_search", `{"size":0,"aggs":{"k":{"terms":{"field":"k","size":5}},"f":{"filter":{"match_all":{}}}}}`)
	e.must(200, "PUT", "/_cluster/settings", `{"persistent":{"search.max_buckets":null}}`)
}
