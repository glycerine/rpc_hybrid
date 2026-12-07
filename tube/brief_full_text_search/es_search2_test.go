package brief

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
)

// Search behaviour beyond single request/response goldens: points in
// time, scroll, async search, and the Painless scripts Kibana sends.

func TestES_PointInTime(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/p", `{"settings":{"number_of_shards":4},"mappings":{"properties":{"k":{"type":"keyword"},"v":{"type":"long"}}}}`)
	var nd strings.Builder
	for i := 0; i < 30; i++ {
		fmt.Fprintf(&nd, "{\"index\":{\"_id\":\"d%02d\"}}\n{\"k\":\"orig\",\"v\":%d}\n", i, i)
	}
	e.must(200, "POST", "/p/_bulk?refresh=true", nd.String())
	pit := e.must(200, "POST", "/p/_pit?keep_alive=1m", "")["id"].(string)
	if pit == "" {
		t.Fatal("no pit id")
	}
	// change the index after the PIT: add, delete, update
	nd.Reset()
	for i := 30; i < 40; i++ {
		fmt.Fprintf(&nd, "{\"index\":{\"_id\":\"d%02d\"}}\n{\"k\":\"new\",\"v\":%d}\n", i, i)
	}
	for i := 0; i < 5; i++ {
		fmt.Fprintf(&nd, "{\"delete\":{\"_id\":\"d%02d\"}}\n", i)
	}
	for i := 5; i < 10; i++ {
		fmt.Fprintf(&nd, "{\"update\":{\"_id\":\"d%02d\"}}\n{\"doc\":{\"k\":\"changed\"}}\n", i)
	}
	e.must(200, "POST", "/p/_bulk?refresh=true", nd.String())
	if n := e.must(200, "POST", "/p/_count", "")["count"].(float64); n != 35 {
		t.Fatalf("live count %v", n)
	}
	// the PIT still sees the 30 originals, unchanged
	b := e.must(200, "POST", "/_search", fmt.Sprintf(`{"size":100,"pit":{"id":%q,"keep_alive":"1m"},"sort":["_shard_doc"]}`, pit))
	hs := get(b, "hits.hits").([]any)
	if get(b, "hits.total.value") != float64(30) || len(hs) != 30 {
		t.Fatalf("pit total %v hits %d", get(b, "hits.total.value"), len(hs))
	}
	for _, h := range hs {
		if get(h, "_source.k") != "orig" {
			t.Fatalf("pit sees a later write: %v", h)
		}
	}
	if b["pit_id"] == nil {
		t.Fatal("no pit_id in response")
	}
	// search_after on _shard_doc pages through the snapshot exactly once
	seen := map[string]bool{}
	var after []any
	for page := 0; page < 10; page++ {
		req := map[string]any{"size": 7, "pit": map[string]any{"id": pit, "keep_alive": "1m"}, "sort": []any{map[string]any{"v": "asc"}, "_shard_doc"}}
		if after != nil {
			req["search_after"] = after
		}
		rb, _ := json.Marshal(req)
		hs := get(e.must(200, "POST", "/_search", string(rb)), "hits.hits").([]any)
		if len(hs) == 0 {
			break
		}
		for _, h := range hs {
			id := get(h, "_id").(string)
			if seen[id] {
				t.Fatalf("%s seen twice", id)
			}
			seen[id] = true
		}
		after = get(hs[len(hs)-1], "sort").([]any)
	}
	if len(seen) != 30 {
		t.Fatalf("paged %d docs, want 30", len(seen))
	}
	// an index in the path is not allowed with a PIT
	e.mustErr(400, "action_request_validation_exception", "POST", "/p/_search", fmt.Sprintf(`{"pit":{"id":%q}}`, pit))
	// close; then the PIT is gone
	b = e.must(200, "DELETE", "/_pit", fmt.Sprintf(`{"id":%q}`, pit))
	if b["succeeded"] != true || b["num_freed"].(float64) < 1 {
		t.Fatalf("close %v", b)
	}
	e.mustErr(404, "search_context_missing_exception", "POST", "/_search", fmt.Sprintf(`{"pit":{"id":%q}}`, pit))
	e.mustErr(400, "action_request_validation_exception", "POST", "/p/_pit", "")
}

func TestES_Scroll(t *testing.T) {
	e := newES(t)
	var nd strings.Builder
	for i := 0; i < 25; i++ {
		fmt.Fprintf(&nd, "{\"index\":{\"_index\":\"sc\",\"_id\":\"%d\"}}\n{\"i\":%d}\n", i, i)
	}
	e.must(200, "POST", "/_bulk?refresh=true", nd.String())
	b := e.must(200, "POST", "/sc/_search?scroll=1m", `{"size":10,"sort":["i"]}`)
	id := b["_scroll_id"].(string)
	got := len(get(b, "hits.hits").([]any))
	for _, want := range []int{10, 5, 0} {
		b = e.must(200, "POST", "/_search/scroll", fmt.Sprintf(`{"scroll":"1m","scroll_id":%q}`, id))
		if n := len(get(b, "hits.hits").([]any)); n != want {
			t.Fatalf("page has %d hits, want %d", n, want)
		}
		got += want
		if get(b, "hits.total.value") != float64(25) {
			t.Fatalf("total %v", b["hits"])
		}
	}
	if got != 25 {
		t.Fatal(got)
	}
	b = e.must(200, "DELETE", "/_search/scroll", fmt.Sprintf(`{"scroll_id":[%q]}`, id))
	if b["num_freed"].(float64) != 1 {
		t.Fatal(b)
	}
	e.mustErr(404, "search_context_missing_exception", "POST", "/_search/scroll", fmt.Sprintf(`{"scroll_id":%q}`, id))
}

func TestES_AsyncSearch(t *testing.T) {
	e := newES(t)
	e.must(200, "POST", "/_bulk?refresh=true", "{\"index\":{\"_index\":\"as\",\"_id\":\"1\"}}\n{\"a\":1}\n{\"index\":{\"_index\":\"as\",\"_id\":\"2\"}}\n{\"a\":2}\n")
	b := e.must(200, "POST", "/as/_async_search?wait_for_completion_timeout=0ms&keep_on_completion=true", `{"query":{"match_all":{}}}`)
	id, _ := b["id"].(string)
	if id == "" {
		t.Fatalf("no id: %v", b)
	}
	b = e.must(200, "GET", "/_async_search/"+id+"?wait_for_completion_timeout=10s", "")
	if b["is_running"] != false || get(b, "response.hits.total.value") != float64(2) {
		t.Fatalf("async get %v", b)
	}
	b = e.must(200, "GET", "/_async_search/status/"+id, "")
	if b["completion_status"] != float64(200) {
		t.Fatalf("status %v", b)
	}
	e.must(200, "DELETE", "/_async_search/"+id, "")
	e.mustErr(404, "resource_not_found_exception", "GET", "/_async_search/"+id, "")
	// a quick search without keep_on_completion answers inline, no id
	b = e.must(200, "POST", "/as/_async_search?wait_for_completion_timeout=10s", `{"size":0}`)
	if b["id"] != nil || get(b, "response.hits.total.value") != float64(2) {
		t.Fatalf("inline async %v", b)
	}
}

// The scripts below are Kibana 9.5.0's, verbatim from the capture.
const (
	painlessClaimSort = `
          String taskType = doc['task.taskType'].value;
          if (doc['task.priority'].size() != 0) {
            return doc['task.priority'].value;
          } else if (params.priority_map.containsKey(taskType)) {
            return params.priority_map[taskType];
          } else {
            return 50;
          }
        `
	painlessLockAcquire = `
              // Get the current time on the ES server.
              long now = System.currentTimeMillis();

              // If creating the document, or if the lock is expired,
              // or if the current document is owned by the same token, then update it.
              if (ctx.op == 'create' ||
                  Instant.parse(ctx._source.expiresAt).toEpochMilli() < now ||
                  ctx._source.token == params.token) {
                def instantNow = Instant.ofEpochMilli(now);
                ctx._source.createdAt = instantNow.toString();
                ctx._source.expiresAt = instantNow.plusMillis(params.ttl).toString();
                ctx._source.metadata = params.metadata;
                ctx._source.token = params.token;
              } else {
                ctx.op = 'noop';
              }
            `
	painlessLockRelease = `
            if (ctx._source.token == params.token) {
              ctx.op = 'delete';
            } else {
              ctx.op = 'noop';
            }
          `
	painlessCounters = `
        for (int i = 0; i < params.counterFieldNames.length; i++) {
          def counterFieldName = params.counterFieldNames[i];
          def count = params.counts[i];

          if (ctx._source[params.type][counterFieldName] == null) {
            ctx._source[params.type][counterFieldName] = count;
          }
          else {
            ctx._source[params.type][counterFieldName] += count;
          }
        }
        ctx._source.updated_at = params.time;
      `
)

func TestES_PainlessKnownScripts(t *testing.T) {
	e := newES(t)
	// task manager: sort by priority, from the doc or the priority map
	e.must(200, "PUT", "/tm", `{"mappings":{"properties":{"task":{"properties":{"taskType":{"type":"keyword"},"priority":{"type":"integer"}}}}}}`)
	e.must(200, "POST", "/tm/_bulk?refresh=true", `{"index":{"_id":"a"}}
{"task":{"taskType":"x"}}
{"index":{"_id":"b"}}
{"task":{"taskType":"y","priority":10}}
{"index":{"_id":"c"}}
{"task":{"taskType":"z"}}
`)
	sb, _ := json.Marshal(map[string]any{"sort": []any{map[string]any{"_script": map[string]any{"type": "number", "order": "desc",
		"script": map[string]any{"lang": "painless", "source": painlessClaimSort, "params": map[string]any{"priority_map": map[string]any{"x": 1}}}}}}})
	hs := get(e.must(200, "POST", "/tm/_search", string(sb)), "hits.hits").([]any)
	var order []string
	for _, h := range hs {
		order = append(order, get(h, "_id").(string))
	}
	if strings.Join(order, ",") != "c,b,a" { // 50 (default), 10, 1
		t.Fatalf("claim sort order %v", order)
	}
	// the lock manager: acquire (scripted upsert), re-acquire by the
	// holder, refuse another token, release
	lock := func(token string) map[string]any {
		b, _ := json.Marshal(map[string]any{"scripted_upsert": true, "upsert": map[string]any{},
			"script": map[string]any{"lang": "painless", "source": painlessLockAcquire, "params": map[string]any{"token": token, "ttl": 30000, "metadata": map[string]any{}}}})
		r := e.do("POST", "/locks/_update/l1", string(b))
		if r.status >= 300 {
			t.Fatalf("lock %s: %d %v", token, r.status, r.body)
		}
		return r.body
	}
	if b := lock("t1"); b["result"] != "created" {
		t.Fatalf("acquire %v", b)
	}
	if b := lock("t1"); b["result"] != "updated" {
		t.Fatalf("re-acquire %v", b)
	}
	if b := lock("t2"); b["result"] != "noop" {
		t.Fatalf("contended acquire %v", b)
	}
	if get(e.must(200, "GET", "/locks/_doc/l1", ""), "_source.token") != "t1" {
		t.Fatal("lock holder changed")
	}
	release := func(token string) string {
		b, _ := json.Marshal(map[string]any{"script": map[string]any{"lang": "painless", "source": painlessLockRelease, "params": map[string]any{"token": token}}})
		return e.must(200, "POST", "/locks/_update/l1", string(b))["result"].(string)
	}
	if r := release("t2"); r != "noop" {
		t.Fatalf("release by non-holder: %s", r)
	}
	if r := release("t1"); r != "deleted" {
		t.Fatalf("release: %s", r)
	}
	// usage counters: upsert, then increment
	for i := 0; i < 3; i++ {
		b, _ := json.Marshal(map[string]any{"_source": true, "upsert": map[string]any{"type": "usage-counter", "usage-counter": map[string]any{"count": 1}},
			"script": map[string]any{"lang": "painless", "source": painlessCounters,
				"params": map[string]any{"counterFieldNames": []any{"count"}, "counts": []any{1}, "time": "2026-12-07T03:09:01.361Z", "type": "usage-counter"}}})
		r := e.do("POST", "/counters/_update/c1", string(b))
		if r.status >= 300 {
			t.Fatalf("counter: %d %v", r.status, r.body)
		}
		if got := get(r.body, "get._source.usage-counter.count"); got != float64(i+1) {
			t.Fatalf("count after %d updates: %v (%v)", i+1, got, r.body)
		}
	}
	// anything else is refused, never guessed
	er := e.mustErr(400, "script_exception", "POST", "/counters/_update/c1", `{"script":{"source":"ctx._source.x = Math.random()"}}`)
	if !strings.Contains(js(er), "unsupported painless") {
		t.Fatalf("unknown script error %v", er)
	}
	e.mustErr(400, "script_exception", "POST", "/tm/_search", `{"sort":[{"_script":{"type":"number","script":{"source":"doc['x'].value * 2"}}}]}`)
	e.mustErr(400, "script_exception", "POST", "/tm/_search", `{"runtime_mappings":{"r":{"type":"long","script":{"source":"emit(42)"}}}}`)
}

// TestES_RuntimeFieldFromSource: a runtime field without a script reads
// the _source value of the same name.
func TestES_RuntimeFieldFromSource(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/rt", `{"mappings":{"dynamic":false,"properties":{"a":{"type":"keyword"}}}}`)
	e.must(200, "POST", "/rt/_bulk?refresh=true", "{\"index\":{\"_id\":\"1\"}}\n{\"a\":\"x\",\"u\":\"q\"}\n{\"index\":{\"_id\":\"2\"}}\n{\"a\":\"y\",\"u\":\"r\"}\n")
	b := e.must(200, "POST", "/rt/_search", `{"runtime_mappings":{"u":{"type":"keyword"}},"query":{"term":{"u":"r"}},"fields":["u"]}`)
	hs := get(b, "hits.hits").([]any)
	if len(hs) != 1 || get(hs[0], "_id") != "2" {
		t.Fatalf("runtime query %v", b)
	}
	if v, _ := get(hs[0], "fields.u").([]any); len(v) != 1 || v[0] != "r" {
		t.Fatalf("runtime fields %v", hs[0])
	}
	var ids []string
	for _, h := range get(e.must(200, "POST", "/rt/_search", `{"runtime_mappings":{"u":{"type":"keyword"}},"sort":[{"u":"desc"}]}`), "hits.hits").([]any) {
		ids = append(ids, get(h, "_id").(string))
	}
	if !sort.StringsAreSorted([]string{ids[1], ids[0]}) || ids[0] != "2" {
		t.Fatalf("runtime sort %v", ids)
	}
}

// TestES_PainlessActionPolicyUsage: Kibana's alerting telemetry search,
// verbatim (testdata/kibana_ap_usage_search.json), with its four
// params._source runtime fields feeding terms, avg, filter and
// cardinality aggregations. On an empty index ES 9.5.0 answers with empty
// aggregations (capture); with documents, the values follow the scripts.
func TestES_PainlessActionPolicyUsage(t *testing.T) {
	e := newES(t)
	var req map[string]any
	readJSON(t, "testdata/kibana_ap_usage_search.json", &req)
	body := js(req)
	e.must(200, "PUT", "/.kibana_alerting_cases", `{"mappings":{"dynamic":false,"properties":{"type":{"type":"keyword"},"alerting_action_policy":{"dynamic":false,"properties":{"tags":{"type":"keyword"}}}}}}`)
	b := e.must(200, "POST", "/.kibana_alerting_cases/_search", body)
	want := `{"avg_group_by_fields_count":{"value":null},"count_agent_builder_assisted":{"doc_count":0},"count_by_throttle_interval":{"buckets":[],"doc_count_error_upper_bound":0,"sum_other_doc_count":0},"count_with_group_by":{"doc_count":0},"count_with_matcher":{"doc_count":0},"unique_workflow_count":{"value":0}}`
	if got := js(b["aggregations"]); got != want {
		t.Fatalf("empty index aggs\n got %s\nwant %s", got, want)
	}
	e.must(200, "POST", "/.kibana_alerting_cases/_bulk?refresh=true", `{"index":{"_id":"1"}}
{"type":"alerting_action_policy","alerting_action_policy":{"tags":["agent-builder-assisted"],"matcher":{"x":1},"groupBy":["a","b"],"throttle":{"interval":"1h"},"destinations":[{"id":"w1"},{"id":"w2"}]}}
{"index":{"_id":"2"}}
{"type":"alerting_action_policy","alerting_action_policy":{"groupBy":[],"throttle":{"interval":"1h"},"destinations":[{"id":"w2"},{"id":null}]}}
{"index":{"_id":"3"}}
{"type":"alerting_action_policy","alerting_action_policy":{"throttle":{"interval":"5m"}}}
{"index":{"_id":"4"}}
{"type":"other","alerting_action_policy":{"matcher":{}}}
`)
	a := e.must(200, "POST", "/.kibana_alerting_cases/_search", body)["aggregations"]
	for path, want := range map[string]any{
		"avg_group_by_fields_count.value":                1.0, // (2+0)/2
		"count_agent_builder_assisted.doc_count":         1.0,
		"count_with_group_by.doc_count":                  1.0,
		"count_with_matcher.doc_count":                   1.0,
		"unique_workflow_count.value":                    2.0,
		"count_by_throttle_interval.buckets.0.key":       "1h",
		"count_by_throttle_interval.buckets.0.doc_count": 2.0,
		"count_by_throttle_interval.buckets.1.key":       "5m",
	} {
		if got := get(a, path); got != want {
			t.Fatalf("%s = %v, want %v (aggs %s)", path, got, want, js(a))
		}
	}
}

// TestES_NoHandler: an unknown route is ES's plain-string error (capture:
// POST /_security/user/_has_privileges with security off).
func TestES_NoHandler(t *testing.T) {
	e := newES(t)
	r := e.do("POST", "/_security/user/_has_privileges", `{"cluster":["monitor"]}`)
	if r.status != 400 || js(r.body) != `{"error":"no handler found for uri [/_security/user/_has_privileges] and method [POST]","status":400}` {
		t.Fatalf("%d %s", r.status, r.raw)
	}
}
