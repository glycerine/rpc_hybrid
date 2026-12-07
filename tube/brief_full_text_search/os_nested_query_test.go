package brief

import (
	"testing"
)

// TestOS_NestedQueryMappingErrors: a nested query whose path the mapping
// lacks, or maps as a plain object, fails the index's shards, as in
// OpenSearch 3.10.1:
//
//	query_shard_exception "failed to create query: [nested] failed to find
//	nested object under path [nope]", caused by illegal_state_exception
//	"[nested] failed to find nested object under path [nope]"
//
// ("... nested object under path [obj] is not of nested type" for an
// object). Every shard failing is a 400 search_phase_execution_exception;
// an index whose mapping has the path still answers (a 200 listing the
// other's failure). ignore_unmapped turns the unmapped case into no hits.
func TestOS_NestedQueryMappingErrors(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/nst-a", `{"mappings":{"properties":{"refs":{"type":"nested","properties":{"id":{"type":"keyword"}}},"obj":{"properties":{"id":{"type":"keyword"}}},"k":{"type":"keyword"}}}}`)
	e.must(200, "PUT", "/nst-b", `{"mappings":{"properties":{"x":{"type":"keyword"}}}}`)
	e.must(201, "PUT", "/nst-a/_doc/1?refresh=true", `{"refs":[{"id":"r1"}],"obj":{"id":"o1"},"k":"v"}`)
	e.must(201, "PUT", "/nst-b/_doc/1?refresh=true", `{"x":"y"}`)

	missing := "[nested] failed to find nested object under path [nope]"
	for _, c := range []struct{ q, cause string }{
		{`{"nested":{"path":"nope","query":{"match_all":{}}}}`, missing},
		{`{"bool":{"filter":[{"nested":{"path":"nope","query":{"match_all":{}}}}]}}`, missing},
		{`{"nested":{"path":"obj","query":{"term":{"obj.id":"o1"}}}}`, "[nested] nested object under path [obj] is not of nested type"},
		{`{"nested":{"path":"k","query":{"match_all":{}}}}`, "[nested] failed to find nested object under path [k]"},
	} {
		er := e.mustErr(400, "search_phase_execution_exception", "POST", "/nst-a/_search", `{"query":`+c.q+`}`)
		if er["reason"] != "all shards failed" || er["phase"] != "query" || er["grouped"] != true {
			t.Fatalf("%s: %v", c.q, er)
		}
		want := "failed to create query: " + c.cause
		cb, _ := er["caused_by"].(map[string]any)
		if cb == nil || cb["type"] != "query_shard_exception" || cb["reason"] != want || cb["index"] != "nst-a" {
			t.Fatalf("%s: caused_by %v", c.q, er)
		}
		if get(cb, "caused_by.type") != "illegal_state_exception" || get(cb, "caused_by.reason") != c.cause {
			t.Fatalf("%s: caused_by.caused_by %v", c.q, cb)
		}
		fs, _ := er["failed_shards"].([]any)
		if len(fs) != 1 {
			t.Fatalf("%s: failed_shards %v", c.q, er)
		}
		f := map[string]any{"f": fs[0]}
		if get(f, "f.reason.reason") != want || get(f, "f.reason.caused_by.type") != "illegal_state_exception" ||
			get(f, "f.reason.caused_by.reason") != c.cause {
			t.Fatalf("%s: failed_shards %v", c.q, er)
		}
		rc := e.do("POST", "/nst-a/_search", `{"query":`+c.q+`}`)
		if get(rc.body, "error.root_cause.0.type") != "query_shard_exception" || get(rc.body, "error.root_cause.0.reason") != want ||
			get(rc.body, "error.root_cause.0.caused_by") != nil {
			t.Fatalf("%s: root_cause %v", c.q, rc.body)
		}
	}

	// ignore_unmapped: no hits, no failure
	r := e.must(200, "POST", "/nst-a/_search", `{"query":{"nested":{"path":"nope","ignore_unmapped":true,"query":{"match_all":{}}}}}`)
	if hits, _ := get(r, "hits.hits").([]any); len(hits) != 0 || get(r, "_shards.failed") != float64(0) {
		t.Fatalf("ignore_unmapped: %v", r)
	}

	// the mapped index answers; the other's shard failure is listed
	r = e.must(200, "POST", "/nst-a,nst-b/_search", `{"query":{"nested":{"path":"refs","query":{"term":{"refs.id":"r1"}}}}}`)
	if get(r, "hits.total.value") != float64(1) || get(r, "hits.hits.0._index") != "nst-a" || get(r, "_shards.failed") != float64(1) {
		t.Fatalf("partial: %v", r)
	}
	if get(r, "_shards.failures.0.index") != "nst-b" ||
		get(r, "_shards.failures.0.reason.reason") != "failed to create query: [nested] failed to find nested object under path [refs]" ||
		get(r, "_shards.failures.0.reason.caused_by.type") != "illegal_state_exception" {
		t.Fatalf("partial failures: %v", r)
	}
}
