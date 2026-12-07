package brief

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// The saved-objects repository contract (OPENSEARCH_DASH_SPEC §3.5) and
// OSD's Painless (§5), in the OpenSearch dialect. Expected values were
// pinned against a real OpenSearch 3.10.1. The differential tests also
// run against a real OpenSearch when BRIEF_OS_URL is set (for example
// http://127.0.0.1:9278), and require the same transcript from both.

// osDo is one HTTP round trip: status and decoded JSON body.
type osDo func(method, path, body string) (int, map[string]any)

func briefDo(e *esClient) osDo {
	return func(method, path, body string) (int, map[string]any) {
		r := e.do(method, path, body)
		return r.status, r.body
	}
}

func realOSDo(t *testing.T, base string) osDo {
	return func(method, path, body string) (int, map[string]any) {
		req, err := http.NewRequest(method, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("x-opensearch-product-origin", "opensearch-dashboards")
		if strings.Contains(path, "_bulk") {
			req.Header.Set("Content-Type", "application/x-ndjson")
		} else if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		var m map[string]any
		json.Unmarshal(raw, &m)
		return resp.StatusCode, m
	}
}

// osDifferential runs scenario on Brief (newOS) and checks its transcript
// against want, once with the script registry and once with the
// interpreter alone; with BRIEF_OS_URL set it also runs it on that OpenSearch
// and requires the same transcript.
func osDifferential(t *testing.T, scenario func(t *testing.T, do osDo, index string) []string, want []string) {
	t.Helper()
	index := fmt.Sprintf("docs-brief-%d", time.Now().UnixNano())
	got := scenario(t, briefDo(newOS(t)), index)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("brief transcript:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	// the same, with the scripts run by the interpreter (tier 2) alone
	scriptRegistryOff.Store(true)
	defer scriptRegistryOff.Store(false)
	interp := scenario(t, briefDo(newOS(t)), index)
	scriptRegistryOff.Store(false)
	if strings.Join(interp, "\n") != strings.Join(want, "\n") {
		t.Fatalf("brief transcript, interpreter only:\n%s\nwant:\n%s", strings.Join(interp, "\n"), strings.Join(want, "\n"))
	}
	base := os.Getenv("BRIEF_OS_URL")
	if base == "" {
		return
	}
	do := realOSDo(t, base)
	do("DELETE", "/"+index, "")
	defer do("DELETE", "/"+index, "")
	real := scenario(t, do, index)
	if strings.Join(real, "\n") != strings.Join(got, "\n") {
		t.Fatalf("brief and OpenSearch differ.\nbrief:\n%s\nopensearch:\n%s", strings.Join(got, "\n"), strings.Join(real, "\n"))
	}
}

// osJS is a compact JSON rendering with sorted keys.
func osJS(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

const osSOMappings = `{"mappings":{"properties":{"type":{"type":"keyword"},"namespace":{"type":"keyword"},"namespaces":{"type":"keyword"},"workspaces":{"type":"keyword"},"originId":{"type":"keyword"},"updated_at":{"type":"date"}}}}`

func osScriptBody(src string, params map[string]any, extra map[string]any) string {
	b := map[string]any{"script": osScript(src, params)}
	for k, v := range extra {
		b[k] = v
	}
	return osJS(b)
}

// incrementCounter, through _update (missing field, existing field, an
// upsert of a missing doc) and through _update_by_query.
func TestOS_IncrementCounterDifferential(t *testing.T) {
	scenario := func(t *testing.T, do osDo, ix string) []string {
		var out []string
		note := func(f string, a ...any) { out = append(out, fmt.Sprintf(f, a...)) }
		if s, b := do("PUT", "/"+ix, osSOMappings); s != 200 {
			t.Fatalf("create index %d %v", s, b)
		}
		do("PUT", "/"+ix+"/_doc/cnt:1?refresh=true", `{"type":"cnt","cnt":{"title":"t"},"updated_at":"2026-01-01T00:00:00.000Z"}`)
		upsert := map[string]any{"type": "cnt", "cnt": map[string]any{"hits": 5}, "updated_at": "2026-01-02T00:00:00.000Z"}
		incr := func(id string, n int, time string) {
			s, b := do("POST", "/"+ix+"/_update/"+id+"?refresh=wait_for&_source=true",
				osScriptBody(osdIncrementCounterScript, map[string]any{"count": n, "time": time, "type": "cnt", "counterFieldName": "hits"},
					map[string]any{"upsert": upsert}))
			g, _ := b["get"].(map[string]any)
			note("update %s: %d %v found=%v seq=%v term=%v _source=%s", id, s, b["result"], get(g, "found"),
				g["_seq_no"] != nil, g["_primary_term"] != nil, osJS(g["_source"]))
		}
		incr("cnt:1", 1, "2026-01-02T00:00:00.000Z") // a missing counter field
		incr("cnt:1", 2, "2026-01-03T00:00:00.000Z") // an existing one
		incr("cnt:2", 1, "2026-01-02T00:00:00.000Z") // a missing doc: the upsert, as is
		s, b := do("POST", "/"+ix+"/_update_by_query?refresh=true&conflicts=proceed",
			osScriptBody(osdIncrementCounterScript, map[string]any{"count": 10, "time": "2026-01-04T00:00:00.000Z", "type": "cnt", "counterFieldName": "hits"},
				map[string]any{"conflicts": "proceed", "query": map[string]any{"ids": map[string]any{"values": []any{"cnt:1", "cnt:2"}}}}))
		note("ubq: %d total=%v updated=%v deleted=%v noops=%v conflicts=%v failures=%v", s, b["total"], b["updated"], b["deleted"], b["noops"], b["version_conflicts"], osJS(b["failures"]))
		for _, id := range []string{"cnt:1", "cnt:2"} {
			s, b := do("GET", "/"+ix+"/_doc/"+id, "")
			note("get %s: %d %s", id, s, osJS(b["_source"]))
		}
		return out
	}
	osDifferential(t, scenario, []string{
		`update cnt:1: 200 updated found=true seq=true term=true _source={"cnt":{"hits":1,"title":"t"},"type":"cnt","updated_at":"2026-01-02T00:00:00.000Z"}`,
		`update cnt:1: 200 updated found=true seq=true term=true _source={"cnt":{"hits":3,"title":"t"},"type":"cnt","updated_at":"2026-01-03T00:00:00.000Z"}`,
		`update cnt:2: 201 created found=true seq=true term=true _source={"cnt":{"hits":5},"type":"cnt","updated_at":"2026-01-02T00:00:00.000Z"}`,
		`ubq: 200 total=2 updated=2 deleted=0 noops=0 conflicts=0 failures=[]`,
		`get cnt:1: 200 {"cnt":{"hits":13,"title":"t"},"type":"cnt","updated_at":"2026-01-04T00:00:00.000Z"}`,
		`get cnt:2: 200 {"cnt":{"hits":15},"type":"cnt","updated_at":"2026-01-04T00:00:00.000Z"}`,
	})
}

// deleteByNamespace and deleteByWorkspace through _update_by_query with
// conflicts=proceed, and the namespace script through _update: removal
// down to empty deletes the doc; ctx.op = "noop" counts as a noop.
func TestOS_DeleteByNamespaceDifferential(t *testing.T) {
	scenario := func(t *testing.T, do osDo, ix string) []string {
		var out []string
		note := func(f string, a ...any) { out = append(out, fmt.Sprintf(f, a...)) }
		do("PUT", "/"+ix, osSOMappings)
		bulk := ""
		for id, src := range map[string]string{
			"n:1": `{"type":"x","namespaces":["s1"]}`,
			"n:2": `{"type":"x","namespaces":["s1","s2"]}`,
			"n:3": `{"type":"x","namespaces":["s2"]}`,
			"n:4": `{"type":"x","namespace":"s1"}`,
			"w:1": `{"type":"x","workspaces":["w1"]}`,
			"w:2": `{"type":"x","workspaces":["w1","w2"]}`,
			"w:3": `{"type":"x"}`,
			"u:1": `{"type":"x","namespaces":["s2","s3"]}`,
		} {
			bulk += fmt.Sprintf(`{"index":{"_index":%q,"_id":%q}}`+"\n%s\n", ix, id, src)
		}
		if s, b := do("POST", "/_bulk?refresh=true", bulk); s != 200 || b["errors"] != false {
			t.Fatalf("bulk %d %v", s, b)
		}
		ubq := func(script string, params map[string]any, ids ...string) {
			s, b := do("POST", "/"+ix+"/_update_by_query?refresh=true&conflicts=proceed",
				osScriptBody(script, params, map[string]any{"conflicts": "proceed", "query": map[string]any{"ids": map[string]any{"values": ids}}}))
			note("ubq: %d total=%v updated=%v deleted=%v noops=%v conflicts=%v failures=%v", s, b["total"], b["updated"], b["deleted"], b["noops"], b["version_conflicts"], osJS(b["failures"]))
		}
		ubq(osdDeleteByNamespaceScript, map[string]any{"namespace": "s1"}, "n:1", "n:2", "n:3", "n:4")
		ubq(osdDeleteByWorkspaceScript, map[string]any{"workspace": "w1"}, "w:1", "w:2", "w:3")
		ubq(`ctx.op = "noop"`, nil, "n:2", "n:3")
		update := func(id, ns string) {
			s, b := do("POST", "/"+ix+"/_update/"+id+"?refresh=wait_for", osScriptBody(osdDeleteByNamespaceScript, map[string]any{"namespace": ns}, nil))
			note("update %s: %d %v", id, s, b["result"])
		}
		update("u:1", "zz") // nothing removed: still reindexed
		update("u:1", "s2")
		update("u:1", "s3") // down to empty: deleted
		for _, id := range []string{"n:1", "n:2", "n:3", "n:4", "w:1", "w:2", "w:3", "u:1"} {
			s, b := do("GET", "/"+ix+"/_doc/"+id, "")
			note("get %s: %d %v %s v%v", id, s, b["found"], osJS(b["_source"]), b["_version"])
		}
		return out
	}
	osDifferential(t, scenario, []string{
		`ubq: 200 total=4 updated=2 deleted=2 noops=0 conflicts=0 failures=[]`,
		`ubq: 200 total=3 updated=1 deleted=2 noops=0 conflicts=0 failures=[]`,
		`ubq: 200 total=2 updated=0 deleted=0 noops=2 conflicts=0 failures=[]`,
		`update u:1: 200 updated`,
		`update u:1: 200 updated`,
		`update u:1: 200 deleted`,
		`get n:1: 404 false null v<nil>`,
		`get n:2: 200 true {"namespaces":["s2"],"type":"x"} v2`,
		`get n:3: 200 true {"namespaces":["s2"],"type":"x"} v2`,
		`get n:4: 404 false null v<nil>`,
		`get w:1: 404 false null v<nil>`,
		`get w:2: 200 true {"type":"x","workspaces":["w2"]} v2`,
		`get w:3: 404 false null v<nil>`,
		`get u:1: 404 false null v<nil>`,
	})
}

// _update with _source_includes (OSD's update) and _source=true: the
// response carries get{_seq_no,_primary_term,found,_source(filtered)},
// also on a noop; without a _source parameter there is no get.
func TestOS_UpdateReturnsGet(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/.kibana_1", osSOMappings)
	e.must(201, "PUT", "/.kibana_1/_create/x:1?refresh=wait_for", `{"type":"x","namespaces":["default"],"x":{"title":"a"},"originId":"o1"}`)
	e.must(201, "PUT", "/.kibana_1/_doc/x:2?refresh=wait_for", `{"type":"x","x":{"title":"a"}}`)
	b := e.must(200, "POST", "/.kibana_1/_update/x:1?refresh=wait_for&_source_includes=namespace,namespaces,originId", `{"doc":{"x":{"title":"b"}}}`)
	if b["result"] != "updated" || get(b, "get._seq_no") != b["_seq_no"] || get(b, "get._primary_term") != b["_primary_term"] || get(b, "get.found") != true {
		t.Fatalf("update %v", b)
	}
	jsonEq(t, get(b, "get._source"), `{"originId":"o1","namespaces":["default"]}`)
	// a noop still has get
	b = e.must(200, "POST", "/.kibana_1/_update/x:1?refresh=wait_for&_source_includes=namespace,namespaces,originId", `{"doc":{"x":{"title":"b"}}}`)
	if b["result"] != "noop" || get(b, "get.found") != true {
		t.Fatalf("noop %v", b)
	}
	jsonEq(t, get(b, "get._source"), `{"originId":"o1","namespaces":["default"]}`)
	// no matching field: an empty _source, not a missing one
	b = e.must(200, "POST", "/.kibana_1/_update/x:2?_source_includes=originId", `{"doc":{"x":{"title":"b"}}}`)
	jsonEq(t, get(b, "get._source"), `{}`)
	b = e.must(200, "POST", "/.kibana_1/_update/x:1?_source=true", `{"doc":{"x":{"title":"c"}}}`)
	jsonEq(t, get(b, "get._source"), `{"type":"x","namespaces":["default"],"x":{"title":"c"},"originId":"o1"}`)
	// no _source parameter: no get
	b = e.must(200, "POST", "/.kibana_1/_update/x:1", `{"doc":{"x":{"title":"d"}}}`)
	if _, ok := b["get"]; ok {
		t.Fatalf("get without _source: %v", b)
	}
	// a script delete with _source: get without _source
	b = e.must(200, "POST", "/.kibana_1/_update/x:2?_source=true", `{"script":{"source":"ctx.op = \"delete\"","lang":"painless"}}`)
	if b["result"] != "deleted" || get(b, "get.found") != true || get(b, "get._seq_no") == nil {
		t.Fatalf("script delete %v", b)
	}
	if _, ok := b["get"].(map[string]any)["_source"]; ok {
		t.Fatalf("deleted doc's get has _source: %v", b)
	}
}

// OSD's bulkUpdate: _bulk?_source_includes=originId with update actions.
// Every successful update item (noop too) carries get._source, which
// OSD destructures (repository.ts:1551); a failed item has none.
func TestOS_BulkUpdateGetSource(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/.kibana_1", osSOMappings)
	e.must(201, "PUT", "/.kibana_1/_create/x:1?refresh=wait_for", `{"type":"x","namespaces":["default"],"originId":"o1"}`)
	e.must(201, "PUT", "/.kibana_1/_create/x:2?refresh=wait_for", `{"type":"x"}`)
	b := e.must(200, "POST", "/_bulk?refresh=wait_for&_source_includes=originId", `{"update":{"_index":".kibana_1","_id":"x:1"}}
{"doc":{"updated_at":"2026-01-01T00:00:00.000Z"}}
{"update":{"_index":".kibana_1","_id":"x:1"}}
{"doc":{"updated_at":"2026-01-01T00:00:00.000Z"}}
{"update":{"_index":".kibana_1","_id":"x:2"}}
{"doc":{"updated_at":"2026-01-01T00:00:00.000Z"}}
{"update":{"_index":".kibana_1","_id":"x:404"}}
{"doc":{"updated_at":"2026-01-01T00:00:00.000Z"}}
`)
	items := b["items"].([]any)
	if b["errors"] != true || len(items) != 4 {
		t.Fatalf("bulk %v", b)
	}
	for i, want := range []string{`{"originId":"o1"}`, `{"originId":"o1"}`, `{}`} {
		it := get(items[i], "update").(map[string]any)
		if it["status"] != 200.0 || get(it, "get.found") != true || get(it, "get._seq_no") != it["_seq_no"] || get(it, "get._primary_term") != it["_primary_term"] {
			t.Fatalf("item %d: %v", i, it)
		}
		jsonEq(t, get(it, "get._source"), want)
	}
	if get(items, "0.update.result") != "updated" || get(items, "1.update.result") != "noop" {
		t.Fatalf("results %v", items)
	}
	if it := get(items[3], "update").(map[string]any); it["status"] != 404.0 || get(it, "error.type") != "document_missing_exception" || it["get"] != nil {
		t.Fatalf("missing item %v", it)
	}
	// without _source in the URL: no get
	b = e.must(200, "POST", "/_bulk", `{"update":{"_index":".kibana_1","_id":"x:1"}}
{"doc":{"updated_at":"2026-01-02T00:00:00.000Z"}}
`)
	if get(b, "items.0.update.get") != nil || get(b, "items.0.update.result") != "updated" {
		t.Fatalf("no _source: %v", b)
	}
}

// The repository table of OPENSEARCH_DASH_SPEC §3.5, with OSD's exact
// parameters, in the OpenSearch dialect.
func TestOS_SavedObjectsRepositoryContract(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/.kibana_1", osSOMappings)
	e.must(200, "POST", "/_aliases", `{"actions":[{"add":{"alias":".kibana","index":".kibana_1"}}]}`)

	// create: _create, and _doc with if_seq_no/if_primary_term (overwrite)
	b := e.must(201, "PUT", "/.kibana/_create/config:3.11.0?refresh=wait_for", `{"type":"config","config":{"buildNum":1},"references":[],"updated_at":"2026-01-01T00:00:00.000Z"}`)
	if b["result"] != "created" || b["_index"] != ".kibana_1" || b["_seq_no"] == nil || b["_primary_term"] == nil {
		t.Fatalf("create %v", b)
	}
	seq, term := b["_seq_no"].(float64), b["_primary_term"].(float64)
	er := e.mustErr(409, "version_conflict_engine_exception", "PUT", "/.kibana/_create/config:3.11.0?refresh=wait_for", `{"type":"config"}`)
	if !strings.Contains(er["reason"].(string), "document already exists") {
		t.Fatalf("conflict %v", er)
	}
	b = e.must(200, "PUT", fmt.Sprintf("/.kibana/_doc/config:3.11.0?refresh=wait_for&if_seq_no=%v&if_primary_term=%v", seq, term),
		`{"type":"config","config":{"buildNum":2},"references":[],"updated_at":"2026-01-02T00:00:00.000Z"}`)
	if b["result"] != "updated" || b["_seq_no"].(float64) <= seq || b["_primary_term"] != term {
		t.Fatalf("overwrite %v", b)
	}
	er = e.mustErr(409, "version_conflict_engine_exception", "PUT", fmt.Sprintf("/.kibana/_doc/config:3.11.0?refresh=wait_for&if_seq_no=%v&if_primary_term=%v", seq, term), `{"type":"config"}`)
	if !strings.Contains(er["reason"].(string), fmt.Sprintf("required seqNo [%v], primary term [%v]", seq, term)) {
		t.Fatalf("occ %v", er)
	}
	e.must(201, "PUT", "/.kibana/_doc/index-pattern:p1?refresh=wait_for", `{"type":"index-pattern","namespaces":["default"],"references":[],"updated_at":"2026-01-03T00:00:00.000Z"}`)

	// get (404 allowed)
	b = e.must(200, "GET", "/.kibana/_doc/config:3.11.0", "")
	if b["found"] != true || b["_seq_no"] == nil || b["_primary_term"] == nil || get(b, "_source.config.buildNum") != 2.0 || b["_index"] != ".kibana_1" {
		t.Fatalf("get %v", b)
	}
	r := e.do("GET", "/.kibana/_doc/config:nope", "")
	if r.status != 404 {
		t.Fatalf("get missing %d", r.status)
	}
	jsonEq(t, r.body, `{"_index":".kibana_1","_id":"config:nope","found":false}`)

	// find: rest_total_hits_as_int, _source list, seq_no_primary_term, sort
	b = e.must(200, "POST", "/.kibana/_search?size=10&from=0&_source=type,namespaces,config.buildNum&rest_total_hits_as_int=true",
		`{"seq_no_primary_term":true,"query":{"bool":{"filter":[{"bool":{"should":[{"term":{"type":"config"}},{"term":{"type":"index-pattern"}}],"minimum_should_match":1}}]}},"sort":[{"updated_at":{"order":"desc","unmapped_type":"date"}}]}`)
	if get(b, "hits.total") != 2.0 {
		t.Fatalf("hits.total must be an integer: %v", get(b, "hits.total"))
	}
	hits := get(b, "hits.hits").([]any)
	if len(hits) != 2 || get(hits[0], "_id") != "index-pattern:p1" || get(hits[0], "_seq_no") == nil || get(hits[0], "_primary_term") == nil || get(hits[0], "sort.0") == nil {
		t.Fatalf("find hits %v", hits)
	}
	jsonEq(t, get(hits[1], "_source"), `{"type":"config","config":{"buildNum":2}}`)

	// bulkCreate's preflight: _mget with _source lists
	b = e.must(200, "POST", "/_mget", `{"docs":[{"_id":"index-pattern:p1","_index":".kibana","_source":["type","namespaces"]},{"_id":"x:nope","_index":".kibana","_source":["type","namespaces"]}]}`)
	docs := b["docs"].([]any)
	if len(docs) != 2 || get(docs[0], "found") != true || get(docs[0], "_seq_no") == nil || get(docs[0], "_primary_term") == nil {
		t.Fatalf("mget %v", b)
	}
	jsonEq(t, get(docs[0], "_source"), `{"type":"index-pattern","namespaces":["default"]}`)
	jsonEq(t, docs[1], `{"_index":".kibana_1","_id":"x:nope","found":false}`)

	// delete (404 allowed): result not_found
	b = e.must(200, "DELETE", "/.kibana/_doc/index-pattern:p1?refresh=wait_for", "")
	if b["result"] != "deleted" {
		t.Fatalf("delete %v", b)
	}
	r = e.do("DELETE", "/.kibana/_doc/index-pattern:p1?refresh=wait_for", "")
	if r.status != 404 || r.body["result"] != "not_found" || r.body["_index"] != ".kibana_1" {
		t.Fatalf("delete missing %d %v", r.status, r.body)
	}
}
