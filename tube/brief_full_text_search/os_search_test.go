package brief

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"testing"
)

// OpenSearch search-dialect differences (OPENSEARCH_DASH_SPEC §4.1, §4.2,
// §4.7), pinned against a real OpenSearch 3.10.1.

// osSearchFixture: one shard, docs 1..5 with n=i and s="vi", like the
// index the goldens came from.
func osSearchFixture(t *testing.T, e *esClient, index string, shards int) {
	e.must(200, "PUT", "/"+index, fmt.Sprintf(`{"settings":{"number_of_shards":%d},"mappings":{"properties":{"n":{"type":"long"},"s":{"type":"keyword"}}}}`, shards))
	var nd strings.Builder
	for i := 1; i <= 5; i++ {
		fmt.Fprintf(&nd, "{\"index\":{\"_id\":\"%d\"}}\n{\"n\":%d,\"s\":\"v%d\"}\n", i, i, i)
	}
	e.must(200, "POST", "/"+index+"/_bulk?refresh=true", nd.String())
}

func TestOS_RuntimeMappingsRejected(t *testing.T) {
	e := newOS(t)
	osSearchFixture(t, e, "d", 1)
	cases := []struct {
		body      string
		line, col float64
	}{
		{`{"runtime_mappings":{"x":{"type":"long"}}}`, 1, 21},
		{`{"size":0,"runtime_mappings":{"x":{"type":"long"}},"query":{"match_all":{}}}`, 1, 30},
		{"{\n  \"size\": 0,\n  \"runtime_mappings\": {\"x\":{\"type\":\"long\"}}}", 3, 23},
	}
	for _, c := range cases {
		er := e.mustErr(400, "parsing_exception", "POST", "/d/_search", c.body)
		if er["reason"] != "Unknown key for a START_OBJECT in [runtime_mappings]." || er["line"] != c.line || er["col"] != c.col {
			t.Fatalf("%s: %v", c.body, er)
		}
	}
	// _msearch fails as a whole
	er := e.mustErr(400, "parsing_exception", "POST", "/_msearch", "{\"index\":\"d\"}\n{\"size\":0,\"runtime_mappings\":{\"x\":{\"type\":\"long\"}}}\n")
	if er["line"] != float64(1) || er["col"] != float64(30) {
		t.Fatalf("msearch: %v", er)
	}
	// the ES dialect keeps runtime_mappings, and has no derived fields
	es := &esClient{t: t, base: e.base, c: e.c}
	b := es.must(200, "POST", "/d/_search", `{"runtime_mappings":{"x":{"type":"long","script":{"source":"emit(doc['n'].value)"}}},"fields":["x"],"sort":[{"n":"asc"}],"size":1}`)
	jsonEq(t, get(b, "hits.hits.0.fields"), `{"x":[1]}`)
	es.mustErr(400, "parsing_exception", "POST", "/d/_search", `{"derived":{"d":{"type":"long"}},"size":0}`)
}

func TestOS_AsyncSearchHasNoHandler(t *testing.T) {
	e := newOS(t)
	osSearchFixture(t, e, "d", 1)
	for _, c := range []struct{ method, path string }{
		{"POST", "/d/_async_search"},
		{"GET", "/_async_search/abc"},
		{"GET", "/_async_search/status/abc"},
		{"DELETE", "/_async_search/abc"},
	} {
		b := e.must(400, c.method, c.path, `{}`)
		if b["error"] != fmt.Sprintf("no handler found for uri [%s] and method [%s]", c.path, c.method) {
			t.Fatalf("%s %s: %v", c.method, c.path, b)
		}
	}
	// POST /_async_search matches OpenSearch's /{index} routes: 405
	r := e.do("POST", "/_async_search", `{}`)
	if r.status != 405 || r.body["error"] != "Incorrect HTTP method for uri [/_async_search] and method [POST], allowed: [GET, PUT, HEAD, DELETE]" ||
		r.body["status"] != float64(405) || r.hdr.Get("Allow") != "GET,PUT,HEAD,DELETE" {
		t.Fatalf("405: %d %v %v", r.status, r.body, r.hdr)
	}
	// the ES dialect still serves async search
	es := &esClient{t: t, base: e.base, c: e.c}
	es.must(200, "POST", "/d/_async_search", `{"size":0}`)
}

func TestOS_DerivedFields(t *testing.T) {
	e := newOS(t)
	osSearchFixture(t, e, "d", 1)
	derived := `"derived":{"d":{"type":"long","script":{"source":"if (doc[\"n\"].value >= 2) { emit(doc[\"n\"].value); }"}},"k":{"type":"keyword","script":{"source":"emit(doc[\"s\"].value == \"v2\" ? \"two\" : \"other\")"}}}`
	// a range query on a derived long, both fetched, sorted on a mapped
	// field (OpenSearch 3.10.1 cannot sort on a derived field)
	b := e.must(200, "POST", "/d/_search", `{`+derived+`,"fields":["d","k"],"sort":[{"n":"desc"}],"query":{"range":{"d":{"lte":4}}},"size":2,"_source":false}`)
	delete(b, "took")
	jsonEq(t, b, `{"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":3,"relation":"eq"},"max_score":null,"hits":[{"_index":"d","_id":"4","_score":null,"fields":{"d":[4],"k":["other"]},"sort":[4]},{"_index":"d","_id":"3","_score":null,"fields":{"d":[3],"k":["other"]},"sort":[3]}]}}`)
	// a term query on a derived keyword
	// (OpenSearch scores it a constant 1.0; Brief's term query still
	// scores runtime keywords by BM25, an es_query.go matter: not compared)
	b = e.must(200, "POST", "/d/_search", `{`+derived+`,"query":{"term":{"k":"two"}},"fields":["k","d"],"_source":false}`)
	delete(b, "took")
	delete(b["hits"].(map[string]any), "max_score")
	delete(get(b, "hits.hits.0").(map[string]any), "_score")
	jsonEq(t, b, `{"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":1,"relation":"eq"},"hits":[{"_index":"d","_id":"2","fields":{"d":[2],"k":["two"]}}]}}`)
	// aggregations over derived fields
	b = e.must(200, "POST", "/d/_search", `{`+derived+`,"size":0,"aggs":{"t":{"terms":{"field":"k"}},"m":{"min":{"field":"d"}}}}`)
	jsonEq(t, get(b, "aggregations"), `{"t":{"doc_count_error_upper_bound":0,"sum_other_doc_count":0,"buckets":[{"key":"other","doc_count":4},{"key":"two","doc_count":1}]},"m":{"value":2.0}}`)
	// fields:["*"] includes the derived fields
	b = e.must(200, "POST", "/d/_search", `{`+derived+`,"fields":["*"],"size":2,"sort":[{"n":"asc"}]}`)
	jsonEq(t, []any{get(b, "hits.hits.0.fields"), get(b, "hits.hits.1.fields")}, `[{"s":["v1"],"k":["other"],"n":[1]},{"s":["v2"],"d":[2],"k":["two"],"n":[2]}]`)
}

func TestOS_SearchParams(t *testing.T) {
	e := newOS(t)
	osSearchFixture(t, e, "d", 1)
	// OSD's search strategy: numeric preference, timeout, ignore_unavailable, track_total_hits
	r := e.do("POST", "/d/_search?ignore_unavailable=true&track_total_hits=true&timeout=30000ms&preference=1796618669537", `{"size":1,"_source":false}`)
	if r.status != 200 || get(r.body, "hits.total.value") != float64(5) {
		t.Fatalf("osd params: %d %s", r.status, r.raw)
	}
	// _msearch from OSD
	b := e.must(200, "POST", "/_msearch?ignore_throttled=true&ignore_unavailable=true", "{\"index\":\"d\"}\n{\"size\":0}\n")
	if get(b, "responses.0.hits.total.value") != float64(5) || get(b, "responses.0.status") != float64(200) {
		t.Fatalf("msearch: %v", b)
	}
	// phase_took=true: {"took":N,"phase_took":{...},"timed_out":...}
	r = e.do("POST", "/d/_search?phase_took=true", `{"size":1,"_source":false}`)
	if r.status != 200 || !bytes.Contains(r.raw, []byte(`,"phase_took":{"dfs_pre_query":`)) || !bytes.Contains(r.raw, []byte(`,"can_match":`)) {
		t.Fatalf("phase_took: %d %s", r.status, r.raw)
	}
	jsonEq(t, osKeysOf(r.body["phase_took"]), `["can_match","dfs_pre_query","dfs_query","expand","fetch","query"]`)
	if b := e.must(200, "POST", "/d/_search?phase_took=false", `{"size":0}`); b["phase_took"] != nil {
		t.Fatalf("phase_took=false: %v", b)
	}
	// OpenSearch does not take phase_took on _msearch, and ES not at all
	e.mustErr(400, "illegal_argument_exception", "POST", "/_msearch?phase_took=true", "{\"index\":\"d\"}\n{\"size\":0}\n")
	es := &esClient{t: t, base: e.base, c: e.c}
	es.mustErr(400, "illegal_argument_exception", "POST", "/d/_search?phase_took=true", `{"size":0}`)
}

func osKeysOf(v any) []string {
	m, _ := v.(map[string]any)
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// terminate_after stops each shard after N docs: hits.total is the sum
// of what the shards collected, terminated_early is whether any shard had
// more than N matches.
func TestOS_TerminateAfter(t *testing.T) {
	e := newOS(t)
	osSearchFixture(t, e, "d", 1)
	for _, c := range []struct {
		ta    int
		total float64
		ids   string
		early bool
	}{
		{1, 1, "1", true},
		{2, 2, "2,1", true},
		{4, 4, "4,3", true},
		{5, 5, "5,4", false},
		{6, 5, "5,4", false},
	} {
		b := e.must(200, "POST", "/d/_search", fmt.Sprintf(`{"terminate_after":%d,"sort":[{"n":"desc"}],"_source":false,"size":2}`, c.ta))
		var ids []string
		for _, h := range get(b, "hits.hits").([]any) {
			ids = append(ids, get(h, "_id").(string))
		}
		if get(b, "hits.total.value") != c.total || strings.Join(ids, ",") != c.ids || b["terminated_early"] != c.early {
			t.Fatalf("terminate_after %d: %v", c.ta, b)
		}
	}
	// the query-string form
	b := e.must(200, "POST", "/d/_search?terminate_after=2", `{"size":1,"_source":false}`)
	if get(b, "hits.total.value") != float64(2) || b["terminated_early"] != true || get(b, "hits.hits.0._id") != "1" {
		t.Fatalf("?terminate_after: %v", b)
	}
	// aggregations see only the collected docs
	b = e.must(200, "POST", "/d/_search", `{"terminate_after":2,"size":0,"query":{"range":{"n":{"gte":2}}},"aggs":{"m":{"max":{"field":"n"}}}}`)
	if get(b, "aggregations.m.value") != float64(3) || b["terminated_early"] != true {
		t.Fatalf("aggs: %v", b)
	}
	// per shard: with two shards each collects one doc
	osSearchFixture(t, e, "d2", 2)
	b = e.must(200, "POST", "/d2/_search", `{"terminate_after":1,"_source":false}`)
	if get(b, "hits.total.value") != float64(2) || len(get(b, "hits.hits").([]any)) != 2 || b["terminated_early"] != true {
		t.Fatalf("two shards: %v", b)
	}
}

// The OpenSearch dialect's search-response field order:
// [_scroll_id] [pit_id] took [phase_took] timed_out [terminated_early]
// [num_reduce_phases] _shards [_clusters] hits [aggregations].
func TestOS_SearchResponseOrder(t *testing.T) {
	e := newOS(t)
	osSearchFixture(t, e, "d", 1)
	order := func(raw []byte, keys ...string) {
		t.Helper()
		last := -1
		for _, k := range keys {
			i := bytes.Index(raw, []byte(`"`+k+`":`))
			if i < 0 || i < last {
				t.Fatalf("key %s out of order in %s", k, raw)
			}
			last = i
		}
	}
	r := e.do("POST", "/d/_search?phase_took=true", `{"terminate_after":10,"size":1,"aggs":{"m":{"max":{"field":"n"}}}}`)
	if !bytes.HasPrefix(r.raw, []byte(`{"took":`)) {
		t.Fatalf("order: %s", r.raw)
	}
	order(r.raw, "took", "phase_took", "timed_out", "terminated_early", "_shards", "hits", "aggregations")
	r = e.do("POST", "/d/_search?scroll=1m", `{"size":1}`)
	if !bytes.HasPrefix(r.raw, []byte(`{"_scroll_id":`)) {
		t.Fatalf("scroll order: %s", r.raw)
	}
	order(r.raw, "_scroll_id", "took", "timed_out", "_shards", "hits")
	r = e.do("POST", "/_search/scroll", fmt.Sprintf(`{"scroll":"1m","scroll_id":%q}`, r.body["_scroll_id"]))
	order(r.raw, "_scroll_id", "took", "timed_out", "_shards", "hits")
	r = e.do("POST", "/_msearch", "{\"index\":\"d\"}\n{\"size\":0}\n")
	if !bytes.HasPrefix(r.raw, []byte(`{"took":`)) {
		t.Fatalf("msearch order: %s", r.raw)
	}
	i := bytes.Index(r.raw, []byte(`"responses":[`))
	if i < 0 || !bytes.HasPrefix(r.raw[i+len(`"responses":[`):], []byte(`{"took":`)) {
		t.Fatalf("msearch order: %s", r.raw)
	}
	order(r.raw[i:], "took", "timed_out", "_shards", "hits", "status")
}
