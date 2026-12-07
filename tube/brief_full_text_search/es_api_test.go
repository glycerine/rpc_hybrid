package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Elasticsearch wire compatibility, tiers T0 and T1 (DETAILED_DESIGN §20.8,
// OPENSEARCH_DASH_SPEC §2.6, §3.6 and §3.7). Expected statuses, error types and reason
// strings are the ones Kibana branches on; where the spec says "verify",
// the value was checked against the real ES 9.5.0 capture.

type esClient struct {
	t    *testing.T
	base string
	c    *testCluster
	os   bool // send OpenSearch-Dashboards' headers, expect the OpenSearch dialect
}

// newOS is newES speaking as OpenSearch-Dashboards 3.x: no Elasticsearch
// media types, so Brief answers in the OpenSearch dialect.
func newOS(t *testing.T, ids ...string) *esClient {
	e := newES(t, ids...)
	e.os = true
	return e
}

func newES(t *testing.T, ids ...string) *esClient {
	if len(ids) == 0 {
		ids = []string{"a", "b", "c"}
	}
	c := newTestCluster(t, ids...)
	srv := httptest.NewServer(NewESHandler(c.any(), ESConfig{}))
	t.Cleanup(srv.Close)
	return &esClient{t: t, base: srv.URL, c: c}
}

type esResp struct {
	status int
	hdr    http.Header
	raw    []byte
	body   map[string]any
}

func (e *esClient) do(method, path, body string) esResp {
	e.t.Helper()
	req, err := http.NewRequest(method, e.base+path, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	if e.os {
		// OSD 3.x (opensearch-js 2.13): default_headers.ts
		req.Header.Set("x-opensearch-product-origin", "opensearch-dashboards")
		if strings.Contains(path, "_bulk") || strings.Contains(path, "_msearch") {
			req.Header.Set("Content-Type", "application/x-ndjson")
		} else if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
	} else if strings.Contains(path, "_bulk") || strings.Contains(path, "_msearch") {
		req.Header.Set("Content-Type", "application/vnd.elasticsearch+x-ndjson; compatible-with=9")
	} else {
		req.Header.Set("Content-Type", "application/vnd.elasticsearch+json; compatible-with=9")
	}
	if !e.os {
		// Kibana 9.5.0's own headers (from the capture), on every request
		req.Header.Set("Accept", "application/vnd.elasticsearch+json; compatible-with=9,text/plain")
		req.Header.Set("X-Elastic-Product-Origin", "kibana")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	r := esResp{status: resp.StatusCode, hdr: resp.Header, raw: raw}
	if len(raw) > 0 && raw[0] == '{' {
		if err := json.Unmarshal(raw, &r.body); err != nil {
			e.t.Fatalf("%s %s: bad json %q", method, path, raw)
		}
	}
	if e.os {
		if resp.Header.Get("X-Elastic-Product") != "" || !strings.HasPrefix(resp.Header.Get("X-OpenSearch-Version"), "OpenSearch/") {
			e.t.Fatalf("%s %s: status %d: OpenSearch dialect headers wrong: %v", method, path, resp.StatusCode, resp.Header)
		}
	} else if resp.Header.Get("X-Elastic-Product") != "Elasticsearch" {
		e.t.Fatalf("%s %s: status %d without X-Elastic-Product", method, path, resp.StatusCode)
	}
	return r
}

// must checks the status and returns the decoded body.
func (e *esClient) must(code int, method, path, body string) map[string]any {
	e.t.Helper()
	r := e.do(method, path, body)
	if r.status != code {
		e.t.Fatalf("%s %s: status %d, want %d: %s", method, path, r.status, code, r.raw)
	}
	return r.body
}

// mustErr checks the status and the error type.
func (e *esClient) mustErr(code int, typ, method, path, body string) map[string]any {
	e.t.Helper()
	b := e.must(code, method, path, body)
	er, _ := b["error"].(map[string]any)
	if er == nil || er["type"] != typ {
		e.t.Fatalf("%s %s: error %v, want type %s", method, path, b["error"], typ)
	}
	if rc, _ := er["root_cause"].([]any); len(rc) == 0 {
		e.t.Fatalf("%s %s: error without root_cause: %v", method, path, er)
	}
	return er
}

// get walks a decoded body by dotted path ("a.b.0.c").
func get(v any, path string) any {
	for _, p := range strings.Split(path, ".") {
		switch x := v.(type) {
		case map[string]any:
			v = x[p]
		case []any:
			var i int
			if _, err := fmt.Sscan(p, &i); err != nil || i >= len(x) {
				return nil
			}
			v = x[i]
		default:
			return nil
		}
	}
	return v
}

func jsonEq(t *testing.T, got any, want string) {
	t.Helper()
	var w any
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatal(err)
	}
	gb, _ := json.Marshal(got)
	var g any
	json.Unmarshal(gb, &g)
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("got %s\nwant %s", gb, want)
	}
}

// ---------------- T0 ----------------

func TestES_RootAndPing(t *testing.T) {
	e := newES(t)
	b := e.must(200, "GET", "/", "")
	if get(b, "version.number") != "9.5.0" || get(b, "version.build_flavor") != "default" || b["tagline"] != "You Know, for Search" {
		t.Fatalf("root %v", b)
	}
	for _, k := range []string{"name", "cluster_name", "cluster_uuid", "version.minimum_wire_compatibility_version", "version.lucene_version"} {
		if get(b, k) == nil {
			t.Fatalf("root lacks %s", k)
		}
	}
	r := e.do("HEAD", "/", "")
	if r.status != 200 || len(r.raw) != 0 {
		t.Fatalf("HEAD / %d %q", r.status, r.raw)
	}
	// ES 9.5.0's response types for Kibana's Accept headers (capture)
	for accept, want := range map[string]string{
		"application/vnd.elasticsearch+json; compatible-with=9,text/plain": "application/vnd.elasticsearch+json",
		"application/vnd.elasticsearch+json; compatible-with=9":            "application/vnd.elasticsearch+json;compatible-with=9",
		"*/*": "application/json",
	} {
		if got := esContentType(accept); got != want {
			t.Fatalf("Accept %q: content type %q, want %q", accept, got, want)
		}
	}
	if ct := e.do("GET", "/", "").hdr.Get("Content-Type"); ct != "application/vnd.elasticsearch+json" {
		t.Fatalf("content type %q", ct)
	}
}

// Every response carries X-Elastic-Product, including 400s and 404s; and
// X-Opaque-Id is echoed. (esClient.do checks the product header.)
func TestES_ProductHeaderOnErrorsToo(t *testing.T) {
	e := newES(t)
	e.do("GET", "/nosuch", "")
	e.do("GET", "/nosuch/_doc/1", "")
	e.do("GET", "/_nosuchapi", "")
	e.do("PUT", "/BAD", "")
	e.do("POST", "/_search", "{bad json")
	req, _ := http.NewRequest("GET", e.base+"/", nil)
	req.Header.Set("X-Opaque-Id", "abc-123")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.Header.Get("X-Opaque-Id") != "abc-123" {
		t.Fatal("X-Opaque-Id not echoed")
	}
}

func TestES_FilterPath(t *testing.T) {
	doc := `{"took":3,"nodes":{"n1":{"version":"9.5.0","ip":"1.2.3.4","http":{"publish_address":"1.2.3.4:9200"},"os":{"timestamp":5}},
	         "n2":{"version":"9.5.0","ip":"5.6.7.8","http":{"publish_address":"5.6.7.8:9200"},"os":{"timestamp":6}}},
	         "items":[{"index":{"_id":"1","status":201}},{"index":{"_id":"2","status":409,"error":{"type":"x"}}}]}`
	cases := []struct{ fp, want string }{
		{"nodes.*.version", `{"nodes":{"n1":{"version":"9.5.0"},"n2":{"version":"9.5.0"}}}`},
		{"nodes.*.version,nodes.*.ip", `{"nodes":{"n1":{"version":"9.5.0","ip":"1.2.3.4"},"n2":{"version":"9.5.0","ip":"5.6.7.8"}}}`},
		{"nodes.*.http.publish_address", `{"nodes":{"n1":{"http":{"publish_address":"1.2.3.4:9200"}},"n2":{"http":{"publish_address":"5.6.7.8:9200"}}}}`},
		{"**.timestamp", `{"nodes":{"n1":{"os":{"timestamp":5}},"n2":{"os":{"timestamp":6}}}}`},
		{"nosuch", `{}`},
		{"took", `{"took":3}`},
		{"items.*.error", `{"items":[{"index":{"error":{"type":"x"}}}]}`},
		{"-nodes,-items", `{"took":3}`},
		{"-nodes.*.ip,-nodes.*.os,-nodes.*.http,-items,-took", `{"nodes":{"n1":{"version":"9.5.0"},"n2":{"version":"9.5.0"}}}`},
	}
	for _, c := range cases {
		var v any
		json.Unmarshal([]byte(doc), &v)
		jsonEq(t, applyFilterPath(v, c.fp), c.want)
	}
}

func TestES_NodesAndClock(t *testing.T) {
	e := newES(t)
	b := e.must(200, "GET", "/_nodes/_all/_none?filter_path=nodes.*.version,nodes.*.http.publish_address,nodes.*.ip", "")
	nodes, _ := b["nodes"].(map[string]any)
	if len(nodes) != 3 {
		t.Fatalf("nodes %v", b)
	}
	for id, n := range nodes {
		m := n.(map[string]any)
		if m["version"] != "9.5.0" || m["ip"] == nil || get(m, "http.publish_address") == nil || len(m) != 3 {
			t.Fatalf("node %s: %v", id, m)
		}
		if len(id) != 22 {
			t.Fatalf("node id %q is not 22 chars", id)
		}
	}
	before := time.Now().UnixMilli()
	b = e.must(200, "GET", "/_nodes/_all/stats/os?filter_path=nodes.*.timestamp", "")
	after := time.Now().UnixMilli()
	for _, n := range b["nodes"].(map[string]any) {
		ts := int64(n.(map[string]any)["timestamp"].(float64))
		if ts < before || ts > after {
			t.Fatalf("timestamp %d outside [%d,%d]", ts, before, after)
		}
	}
	e.must(200, "GET", "/_nodes", "")
}

func TestES_XpackLicenseSettings(t *testing.T) {
	e := newES(t)
	b := e.must(200, "GET", "/_xpack", "")
	if get(b, "license.type") != "basic" || get(b, "license.status") != "active" || get(b, "features.security.enabled") != false {
		t.Fatalf("xpack %v", b)
	}
	e.must(200, "GET", "/_xpack/usage?filter_path=x", "")
	b = e.must(200, "GET", "/_license", "")
	if get(b, "license.status") != "active" {
		t.Fatalf("license %v", b)
	}
	b = e.must(200, "GET", "/_cluster/settings?flat_settings=true", "")
	jsonEq(t, map[string]any{"persistent": b["persistent"], "transient": b["transient"]}, `{"persistent":{},"transient":{}}`)
	b = e.must(200, "GET", "/_cluster/settings?include_defaults=true&flat_settings=true", "")
	if b["defaults"] == nil {
		t.Fatal("no defaults")
	}
}

func TestES_UnknownParameter(t *testing.T) {
	e := newES(t)
	er := e.mustErr(400, "illegal_argument_exception", "GET", "/?bogus=1", "")
	if er["reason"] != "request [/] contains unrecognized parameter: [bogus]" {
		t.Fatalf("reason %q", er["reason"])
	}
}

func TestES_ClusterHealth(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/logs", `{"settings":{"number_of_shards":2}}`)
	b := e.must(200, "GET", "/_cluster/health?wait_for_status=green&timeout=5s", "")
	if b["status"] != "green" || b["timed_out"] != false || b["number_of_nodes"].(float64) != 3 || b["active_primary_shards"].(float64) != 2 {
		t.Fatalf("health %v", b)
	}
	e.must(200, "GET", "/_cluster/health/logs", "")
	e.c.kill("c")
	eventuallyFor(t, 10*time.Second, "yellow", func() bool {
		return e.do("GET", "/_cluster/health", "").body["status"] == "yellow"
	})
	start := time.Now()
	r := e.do("GET", "/_cluster/health?wait_for_status=green&timeout=300ms", "")
	if r.status != 408 || r.body["timed_out"] != true || r.body["status"] != "yellow" || time.Since(start) < 250*time.Millisecond {
		t.Fatalf("wait for green: %d %v after %v", r.status, r.body, time.Since(start))
	}
	e.must(200, "GET", "/_cluster/health?wait_for_status=yellow&timeout=1s", "")
}

// ---------------- T1: indexes ----------------

const kibanaIndexBody = `{"mappings":{"dynamic":"strict","_meta":{"migrationMappingPropertyHashes":{"a":"x"},"indexTypesMap":{".kibana":["config"]},"big":9007199254740991},
  "properties":{"type":{"type":"keyword"},"config":{"dynamic":false,"properties":{"buildNum":{"type":"keyword"}}},
  "namespaces":{"type":"keyword"},"updated_at":{"type":"date"},"title":{"type":"text","fields":{"raw":{"type":"keyword"}}},
  "references":{"type":"nested","properties":{"id":{"type":"keyword"},"type":{"type":"keyword"}}},
  "count":{"type":"integer"},"blob":{"type":"object","enabled":false}}},
  "settings":{"index":{"number_of_shards":"1","auto_expand_replicas":"0-1","refresh_interval":"1s","priority":10,"hidden":true,"mapping.total_fields.limit":1500}},
  "aliases":{".kibana_9.5.0":{"is_hidden":true}}}`

func TestES_CreateAndGetIndex(t *testing.T) {
	e := newES(t)
	b := e.must(200, "PUT", "/.kibana_9.5.0_001?wait_for_active_shards=all&timeout=300s", kibanaIndexBody)
	jsonEq(t, b, `{"acknowledged":true,"shards_acknowledged":true,"index":".kibana_9.5.0_001"}`)
	er := e.mustErr(400, "resource_already_exists_exception", "PUT", "/.kibana_9.5.0_001", kibanaIndexBody)
	if !strings.HasPrefix(er["reason"].(string), "index [.kibana_9.5.0_001/") || !strings.HasSuffix(er["reason"].(string), "] already exists") {
		t.Fatalf("reason %q", er["reason"])
	}
	e.mustErr(400, "invalid_index_name_exception", "PUT", "/.kibana_9.5.0", "") // an alias
	for _, bad := range []string{"UPPER", "_x", "-x", "+x", "a*b", "a%3Fb", "a,b", "a%23b", "a%20b", "..", strings.Repeat("x", 256)} {
		e.mustErr(400, "invalid_index_name_exception", "PUT", "/"+bad, "")
	}
	// by alias: keyed by the concrete name; settings are strings
	b = e.must(200, "GET", "/.kibana_9.5.0", "")
	idx := b[".kibana_9.5.0_001"].(map[string]any)
	if get(idx, "settings.index.number_of_shards") != "1" || get(idx, "settings.index.hidden") != "true" ||
		get(idx, "settings.index.provided_name") != ".kibana_9.5.0_001" || get(idx, "settings.index.uuid") == nil ||
		get(idx, "settings.index.mapping.total_fields.limit") != "1500" || get(idx, "settings.index.priority") != "10" {
		t.Fatalf("settings %v", idx["settings"])
	}
	jsonEq(t, get(idx, "mappings._meta"), `{"migrationMappingPropertyHashes":{"a":"x"},"indexTypesMap":{".kibana":["config"]},"big":9007199254740991}`)
	jsonEq(t, get(idx, "aliases"), `{".kibana_9.5.0":{"is_hidden":true}}`)
	if get(idx, "mappings.dynamic") != "strict" || get(idx, "mappings.properties.title.fields.raw.type") != "keyword" {
		t.Fatalf("mappings %v", idx["mappings"])
	}
	// missing
	e.mustErr(404, "index_not_found_exception", "GET", "/nosuch", "")
	jsonEq(t, e.must(200, "GET", "/nosuch,other?ignore_unavailable=true", ""), `{}`)
	b = e.must(200, "GET", "/nosuch,.kibana_9.5.0_001?ignore_unavailable=true", "")
	if len(b) != 1 {
		t.Fatalf("mixed: %v", b)
	}
	if r := e.do("HEAD", "/.kibana_9.5.0_001", ""); r.status != 200 {
		t.Fatal(r.status)
	}
	if r := e.do("HEAD", "/nosuch", ""); r.status != 404 {
		t.Fatal(r.status)
	}
	// hidden indices are not matched by wildcards unless asked
	e.must(200, "PUT", "/visible-1", "")
	if b := e.must(200, "GET", "/*", ""); b["visible-1"] == nil || b[".kibana_9.5.0_001"] != nil {
		t.Fatalf("GET /*: %v", keys(b))
	}
	if b := e.must(200, "GET", "/.kib*?expand_wildcards=all", ""); b[".kibana_9.5.0_001"] == nil {
		t.Fatalf("GET /.kib* all: %v", keys(b))
	}
	// delete
	e.must(200, "DELETE", "/visible-1", "")
	e.mustErr(404, "index_not_found_exception", "GET", "/visible-1", "")
}

func keys(m map[string]any) []string {
	var r []string
	for k := range m {
		r = append(r, k)
	}
	return r
}

func TestES_CreateRaceExactlyOneWins(t *testing.T) {
	e := newES(t)
	var wins, exists atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := e.do("PUT", "/race", `{"settings":{"number_of_shards":1}}`)
			switch {
			case r.status == 200:
				wins.Add(1)
			case r.status == 400 && get(r.body, "error.type") == "resource_already_exists_exception":
				exists.Add(1)
			default:
				t.Errorf("status %d %s", r.status, r.raw)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 || exists.Load() != 11 {
		t.Fatalf("wins %d exists %d", wins.Load(), exists.Load())
	}
}

func TestES_Aliases(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/k_001", "")
	e.must(200, "PUT", "/k_002", "")
	e.must(200, "PUT", "/k_tmp", "")
	b := e.must(200, "POST", "/_aliases?timeout=300s", `{"actions":[{"add":{"index":"k_001","alias":"k","is_hidden":true}}]}`)
	jsonEq(t, b, `{"acknowledged":true,"errors":false}`)
	// the upgrade swap: atomic remove (must_exist) + add + remove_index
	e.must(200, "POST", "/_aliases", `{"actions":[{"remove":{"index":"k_001","alias":"k","must_exist":true}},
		{"add":{"index":"k_002","alias":"k","is_hidden":true}},{"remove_index":{"index":"k_tmp"}}]}`)
	b = e.must(200, "GET", "/_alias/k", "")
	jsonEq(t, b, `{"k_002":{"aliases":{"k":{"is_hidden":true}}}}`)
	e.mustErr(404, "index_not_found_exception", "GET", "/k_tmp", "")
	// a second instance doing the same swap: must_exist fails, nothing changes
	r := e.do("POST", "/_aliases", `{"actions":[{"add":{"index":"k_001","alias":"other"}},{"remove":{"index":"k_001","alias":"k","must_exist":true}},
		{"add":{"index":"k_002","alias":"k"}}]}`)
	if r.status != 404 || get(r.body, "error.type") != "aliases_not_found_exception" {
		t.Fatalf("must_exist: %d %s", r.status, r.raw)
	}
	if r := e.do("GET", "/_alias/other", ""); r.status != 404 {
		t.Fatalf("partial application: alias other exists: %s", r.raw)
	}
	// ES's non-standard 404 body for a missing alias
	r = e.do("GET", "/_alias/nope", "")
	if r.status != 404 {
		t.Fatal(r.status)
	}
	jsonEq(t, r.body, `{"error":"alias [nope] missing","status":404}`)
	if r := e.do("HEAD", "/_alias/k", ""); r.status != 200 {
		t.Fatal(r.status)
	}
	e.must(200, "GET", "/k_002/_alias", "")
	e.must(200, "GET", "/k_002/_alias/k", "")
	// single-alias forms
	e.must(200, "PUT", "/k_001/_alias/solo", "")
	e.must(200, "GET", "/_alias/solo", "")
	e.must(200, "DELETE", "/k_001/_alias/solo", "")
	// one write index among several
	e.must(200, "POST", "/_aliases", `{"actions":[{"add":{"index":"k_001","alias":"w"}},{"add":{"index":"k_002","alias":"w"}}]}`)
	e.mustErr(400, "illegal_argument_exception", "PUT", "/w/_doc/1", `{"a":1}`)
	e.must(200, "POST", "/_aliases", `{"actions":[{"add":{"index":"k_002","alias":"w","is_write_index":true}}]}`)
	b = e.must(201, "PUT", "/w/_doc/1", `{"a":1}`)
	if b["_index"] != "k_002" {
		t.Fatalf("_index %v, want the concrete write index", b["_index"])
	}
	// require_alias with a concrete name
	e.mustErr(404, "index_not_found_exception", "PUT", "/k_002/_doc/2?require_alias=true", `{"a":1}`)
	e.mustErr(404, "index_not_found_exception", "PUT", "/fresh/_doc/2?require_alias=true", `{"a":1}`)
	if r := e.do("HEAD", "/fresh", ""); r.status != 404 {
		t.Fatal("require_alias auto-created the index")
	}
}

func TestES_MappingsStrictDynamicAndUpdates(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/k", kibanaIndexBody)
	er := e.mustErr(400, "strict_dynamic_mapping_exception", "PUT", "/k/_doc/1", `{"type":"config","nope":1}`)
	if er["reason"] != "[1:22] mapping set to strict, dynamic introduction of [nope] within [_doc] is not allowed" &&
		!strings.Contains(er["reason"].(string), "mapping set to strict, dynamic introduction of [nope] within [_doc] is not allowed") {
		t.Fatalf("reason %q", er["reason"])
	}
	// dynamic:false object: unknown sub-fields are kept, not mapped
	e.must(201, "PUT", "/k/_doc/2", `{"type":"config","config":{"buildNum":"1","anything":{"x":1}},"blob":{"q":[1,2]}}`)
	b := e.must(200, "GET", "/k/_doc/2", "")
	if get(b, "_source.config.anything.x") != float64(1) {
		t.Fatalf("source %v", b)
	}
	// mapping update: add a field, then a type change is refused
	e.must(200, "PUT", "/k/_mapping", `{"properties":{"newf":{"type":"keyword"}},"_meta":{"only":"this"}}`)
	b = e.must(200, "GET", "/k/_mapping", "")
	if get(b, "k.mappings.properties.newf.type") != "keyword" || get(b, "k.mappings.properties.type.type") != "keyword" {
		t.Fatalf("mapping %v", b)
	}
	jsonEq(t, get(b, "k.mappings._meta"), `{"only":"this"}`) // replaced, not merged
	er = e.mustErr(400, "illegal_argument_exception", "PUT", "/k/_mapping", `{"properties":{"type":{"type":"text"}}}`)
	if er["reason"] != "mapper [type] cannot be changed from type [keyword] to [text]" {
		t.Fatalf("reason %q", er["reason"])
	}
	e.must(201, "PUT", "/k/_doc/3", `{"type":"x","newf":"v"}`)
	// dynamic:true (an auto-created index): fields are added to the mapping
	e.must(201, "PUT", "/dyn/_doc/1", `{"msg":"hello world","n":5,"f":1.5,"ok":true,"@timestamp":"2026-12-06T10:00:00Z","o":{"k":"v"}}`)
	b = e.must(200, "GET", "/dyn/_mapping", "")
	jsonEq(t, get(b, "dyn.mappings.properties"), `{"msg":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},
		"n":{"type":"long"},"f":{"type":"float"},"ok":{"type":"boolean"},"@timestamp":{"type":"date"},
		"o":{"properties":{"k":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}}}}}`)
	e.must(200, "GET", "/dyn/_settings", "")
	e.must(200, "GET", "/_mapping", "")
}

func TestES_DocumentAPIs(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/d", `{"settings":{"number_of_shards":2}}`)
	b := e.must(201, "PUT", "/d/_create/a?refresh=wait_for", `{"x":1,"o":{"p":1,"q":[1,2]}}`)
	if b["result"] != "created" || b["_version"].(float64) != 1 || b["_index"] != "d" || b["_primary_term"] == nil || b["_seq_no"] == nil || get(b, "_shards.successful") == nil {
		t.Fatalf("create %v", b)
	}
	seq, term := b["_seq_no"].(float64), b["_primary_term"].(float64)
	er := e.mustErr(409, "version_conflict_engine_exception", "PUT", "/d/_create/a", `{"x":2}`)
	if !strings.HasPrefix(er["reason"].(string), "[a]: version conflict, document already exists") {
		t.Fatalf("reason %q", er["reason"])
	}
	// real-time get
	b = e.must(200, "GET", "/d/_doc/a", "")
	if b["found"] != true || b["_seq_no"].(float64) != seq || b["_primary_term"].(float64) != term || b["_version"].(float64) != 1 || get(b, "_source.x") != float64(1) {
		t.Fatalf("get %v", b)
	}
	jsonEq(t, e.must(200, "GET", "/d/_doc/a?_source=false", "")["_source"], `null`)
	b = e.must(200, "GET", "/d/_doc/a?_source_includes=o.p", "")
	jsonEq(t, b["_source"], `{"o":{"p":1}}`)
	b = e.must(200, "GET", "/d/_source/a", "")
	jsonEq(t, b, `{"x":1,"o":{"p":1,"q":[1,2]}}`)
	// missing doc: 404 with a non-error body
	r := e.do("GET", "/d/_doc/zz", "")
	if r.status != 404 {
		t.Fatal(r.status)
	}
	jsonEq(t, r.body, `{"_index":"d","_id":"zz","found":false}`)
	e.mustErr(404, "index_not_found_exception", "GET", "/nosuch/_doc/zz", "")
	if r := e.do("HEAD", "/d/_doc/a", ""); r.status != 200 {
		t.Fatal(r.status)
	}
	// OCC
	e.mustErr(400, "action_request_validation_exception", "PUT", fmt.Sprintf("/d/_doc/a?if_seq_no=%v", seq), `{"x":3}`)
	er = e.mustErr(409, "version_conflict_engine_exception", "PUT", fmt.Sprintf("/d/_doc/a?if_seq_no=%v&if_primary_term=%v", seq+100, term), `{"x":3}`)
	if !strings.Contains(er["reason"].(string), "required seqNo [") {
		t.Fatalf("reason %q", er["reason"])
	}
	b = e.must(200, "PUT", fmt.Sprintf("/d/_doc/a?if_seq_no=%v&if_primary_term=%v", seq, term), `{"x":3,"o":{"p":1,"q":[1,2]}}`)
	if b["result"] != "updated" || b["_version"].(float64) != 2 {
		t.Fatalf("index %v", b)
	}
	e.mustErr(409, "version_conflict_engine_exception", "PUT", "/d/_doc/nope?if_seq_no=1&if_primary_term=1", `{"x":3}`)
	// auto id
	b = e.must(201, "POST", "/d/_doc", `{"x":9}`)
	if id, _ := b["_id"].(string); len(id) < 10 {
		t.Fatalf("auto id %v", b["_id"])
	}
	// update: partial merge, arrays replaced, noop, upserts, missing
	b = e.must(200, "POST", "/d/_update/a", `{"doc":{"o":{"q":[9]},"y":1}}`)
	if b["result"] != "updated" {
		t.Fatalf("update %v", b)
	}
	jsonEq(t, e.must(200, "GET", "/d/_doc/a", "")["_source"], `{"x":3,"y":1,"o":{"p":1,"q":[9]}}`)
	b = e.must(200, "POST", "/d/_update/a", `{"doc":{"y":1}}`)
	if b["result"] != "noop" {
		t.Fatalf("noop %v", b)
	}
	e.mustErr(404, "document_missing_exception", "POST", "/d/_update/m", `{"doc":{"y":1}}`)
	e.must(201, "POST", "/d/_update/m", `{"doc":{"y":1},"doc_as_upsert":true}`)
	e.must(201, "POST", "/d/_update/n", `{"doc":{"y":1},"upsert":{"y":0,"z":1}}`)
	jsonEq(t, e.must(200, "GET", "/d/_doc/n", "")["_source"], `{"y":0,"z":1}`)
	b = e.must(200, "POST", "/d/_update/n", `{"doc":{"y":5},"_source":true}`)
	if get(b, "get._source.y") != float64(5) || get(b, "get.found") != true {
		t.Fatalf("update _source %v", b)
	}
	// delete
	b = e.must(200, "DELETE", "/d/_doc/n", "")
	if b["result"] != "deleted" {
		t.Fatal(b)
	}
	r = e.do("DELETE", "/d/_doc/n", "")
	if r.status != 404 || r.body["result"] != "not_found" {
		t.Fatalf("delete missing %d %v", r.status, r.body)
	}
	// mget: order, missing, per-doc _source
	b = e.must(200, "POST", "/_mget", `{"docs":[{"_index":"d","_id":"zz"},{"_index":"d","_id":"a","_source":["y"]},{"_index":"nosuch","_id":"a"}]}`)
	docs := b["docs"].([]any)
	if len(docs) != 3 || get(docs[0], "found") != false || get(docs[1], "_id") != "a" || get(docs[2], "error.type") != "index_not_found_exception" {
		t.Fatalf("mget %v", b)
	}
	jsonEq(t, get(docs[1], "_source"), `{"y":1}`)
	b = e.must(200, "POST", "/d/_mget", `{"ids":["a","m"]}`)
	if len(b["docs"].([]any)) != 2 {
		t.Fatal(b)
	}
	e.must(200, "POST", "/d/_refresh", "")
	e.must(200, "GET", "/d/_count", "")
}

func TestES_Bulk(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/bk", `{"mappings":{"dynamic":"strict","properties":{"a":{"type":"long"}}}}`)
	body := `{"index":{"_index":"bk","_id":"1"}}
{"a":1}
{"create":{"_index":"bk","_id":"1"}}
{"a":2}
{"update":{"_index":"bk","_id":"1"}}
{"doc":{"a":3}}
{"index":{"_id":"2"}}
{"zz":1}
{"delete":{"_index":"bk","_id":"9"}}
{"delete":{"_index":"bk","_id":"1"}}
`
	b := e.must(200, "POST", "/bk/_bulk?refresh=true", body)
	if b["errors"] != true {
		t.Fatalf("errors flag %v", b)
	}
	items := b["items"].([]any)
	want := []struct {
		op     string
		status float64
		etype  string
	}{{"index", 201, ""}, {"create", 409, "version_conflict_engine_exception"}, {"update", 200, ""},
		{"index", 400, "strict_dynamic_mapping_exception"}, {"delete", 404, ""}, {"delete", 200, ""}}
	if len(items) != len(want) {
		t.Fatalf("items %v", items)
	}
	for i, w := range want {
		it := items[i].(map[string]any)[w.op].(map[string]any)
		if it["status"].(float64) != w.status || (w.etype != "" && get(it, "error.type") != w.etype) {
			t.Fatalf("item %d: %v", i, it)
		}
	}
	// filter_path drops successful items' contents
	b = e.must(200, "POST", "/_bulk?filter_path=items.*.error", `{"index":{"_index":"bk","_id":"5"}}
{"a":1}
{"index":{"_index":"bk","_id":"6"}}
{"bad":1}
`)
	if len(b["items"].([]any)) != 1 {
		t.Fatalf("filtered %v", b)
	}
	er := e.mustErr(400, "illegal_argument_exception", "POST", "/_bulk", "{\"index\":{\"_index\":\"bk\"}}\n{\"a\":1}\n{\"bogus\":{}}\n{}\n")
	if !strings.Contains(er["reason"].(string), "Malformed action/metadata line [3]") {
		t.Fatalf("reason %q", er["reason"])
	}
}

// Write blocks: every write path is refused with Kibana's exact reason
// format; reads go on; unblocking restores writes.
func TestES_WriteBlock(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/wb", "")
	e.must(201, "PUT", "/wb/_doc/1", `{"a":1}`)
	jsonEq(t, e.must(200, "PUT", "/wb/_settings", `{"index":{"blocks.write":true}}`), `{"acknowledged":true}`)
	reason := "index [wb] blocked by: [FORBIDDEN/8/index write (api)];"
	for _, w := range [][3]string{{"PUT", "/wb/_doc/2", `{"a":1}`}, {"PUT", "/wb/_create/3", `{"a":1}`},
		{"POST", "/wb/_update/1", `{"doc":{"a":2}}`}, {"DELETE", "/wb/_doc/1", ""}} {
		er := e.mustErr(403, "cluster_block_exception", w[0], w[1], w[2])
		if er["reason"] != reason {
			t.Fatalf("%v: reason %q", w, er["reason"])
		}
	}
	b := e.must(200, "POST", "/_bulk", "{\"index\":{\"_index\":\"wb\",\"_id\":\"4\"}}\n{\"a\":1}\n")
	if get(b, "items.0.index.status") != float64(403) || get(b, "items.0.index.error.type") != "cluster_block_exception" {
		t.Fatalf("bulk %v", b)
	}
	e.must(200, "GET", "/wb/_doc/1", "")
	if get(e.must(200, "GET", "/wb/_settings", ""), "wb.settings.index.blocks.write") != "true" {
		t.Fatal("block not in settings")
	}
	e.must(200, "PUT", "/wb/_settings", `{"index.blocks.write":false}`)
	e.must(201, "PUT", "/wb/_doc/2", `{"a":1}`)
	b = e.must(200, "PUT", "/wb/_block/write", "")
	if get(b, "indices.0.blocked") != true {
		t.Fatal(b)
	}
	e.mustErr(403, "cluster_block_exception", "PUT", "/wb/_doc/5", `{"a":1}`)
}

// After PUT _settings {blocks.write} returns, no write succeeds -- even
// with writers already in flight (DETAILED_DESIGN §20.6).
func TestES_WriteBlockIsLinearizable(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/lin", `{"settings":{"number_of_shards":2}}`)
	var blockedAt atomic.Int64 // unix nanos when the block call returned
	var lateOK atomic.Int64
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				start := time.Now().UnixNano()
				r := e.do("PUT", fmt.Sprintf("/lin/_doc/%d-%d", g, i), `{"a":1}`)
				if r.status < 300 {
					if b := blockedAt.Load(); b != 0 && start > b {
						lateOK.Add(1)
					}
				}
			}
		}(g)
	}
	time.Sleep(150 * time.Millisecond)
	e.must(200, "PUT", "/lin/_settings", `{"index.blocks.write":true}`)
	blockedAt.Store(time.Now().UnixNano())
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
	if n := lateOK.Load(); n != 0 {
		t.Fatalf("%d writes started after the block returned and succeeded", n)
	}
}

func TestES_ByQueryAndTasks(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/q", `{"mappings":{"properties":{"t":{"type":"keyword"},"n":{"type":"long"}}}}`)
	var nd strings.Builder
	for i := 0; i < 30; i++ {
		fmt.Fprintf(&nd, "{\"index\":{\"_id\":\"%d\"}}\n{\"t\":\"%s\",\"n\":%d}\n", i, []string{"x", "y", "z"}[i%3], i)
	}
	e.must(200, "POST", "/q/_bulk?refresh=true", nd.String())
	b := e.must(200, "POST", "/q/_delete_by_query?conflicts=proceed&refresh=true", `{"query":{"term":{"t":"z"}}}`)
	if b["deleted"].(float64) != 10 || b["total"].(float64) != 10 || b["version_conflicts"].(float64) != 0 {
		t.Fatalf("dbq %v", b)
	}
	if c := e.must(200, "POST", "/q/_count", `{"query":{"match_all":{}}}`)["count"].(float64); c != 20 {
		t.Fatalf("count %v", c)
	}
	// update_by_query without a script re-indexes in place
	b = e.must(200, "POST", "/q/_update_by_query?conflicts=proceed&wait_for_completion=false&refresh=true", `{"query":{"term":{"t":"x"}}}`)
	task, _ := b["task"].(string)
	if !strings.Contains(task, ":") {
		t.Fatalf("task id %v", b)
	}
	b = e.must(200, "GET", "/_tasks/"+task+"?wait_for_completion=true&timeout=10s", "")
	if b["completed"] != true || get(b, "response.updated") != float64(10) || get(b, "task.action") != "indices:data/write/update/byquery" {
		t.Fatalf("task %v", b)
	}
	e.mustErr(404, "resource_not_found_exception", "GET", "/_tasks/nonode:123", "")
	b = e.must(200, "POST", "/q/_update_by_query?refresh=true", `{"query":{"term":{"t":"y"}}}`)
	if b["updated"].(float64) != 10 {
		t.Fatalf("ubq %v", b)
	}
	if b := e.must(200, "GET", "/q/_doc/1", ""); b["_version"].(float64) != 2 {
		t.Fatalf("ubq did not rewrite: %v", b)
	}
}

// Templates, component templates, ILM, pipelines and cluster settings are
// stored and echoed; a matching index template shapes an auto-created
// index.
func TestES_ResourceStoreAndTemplates(t *testing.T) {
	e := newES(t)
	e.mustErr(404, "resource_not_found_exception", "GET", "/_index_template/t1", "")
	e.must(200, "PUT", "/_component_template/c1?create=true", `{"template":{"mappings":{"properties":{"host":{"type":"keyword"}}}}}`)
	e.must(200, "PUT", "/_index_template/t1?create=true", `{"index_patterns":["evt-*"],"priority":100,"composed_of":["c1"],
		"template":{"settings":{"index":{"hidden":true}},"mappings":{"dynamic":"strict","properties":{"@timestamp":{"type":"date"}}}}}`)
	e.mustErr(400, "illegal_argument_exception", "PUT", "/_index_template/t1?create=true", `{"index_patterns":["x-*"]}`)
	b := e.must(200, "GET", "/_index_template/t1", "")
	if get(b, "index_templates.0.name") != "t1" || get(b, "index_templates.0.index_template.priority") != float64(100) {
		t.Fatalf("template %v", b)
	}
	if r := e.do("HEAD", "/_index_template/t1", ""); r.status != 200 {
		t.Fatal(r.status)
	}
	e.must(200, "GET", "/_component_template/c1", "")
	b = e.must(200, "POST", "/_index_template/_simulate/t1", "")
	if get(b, "template.mappings.properties.host.type") != "keyword" {
		t.Fatalf("simulate %v", b)
	}
	// auto-create through the template: strict, with the composed mapping
	e.must(201, "PUT", "/evt-1/_doc/1", `{"@timestamp":"2026-12-06T00:00:00Z","host":"h"}`)
	e.mustErr(400, "strict_dynamic_mapping_exception", "PUT", "/evt-1/_doc/2", `{"other":1}`)
	if get(e.must(200, "GET", "/evt-1/_settings", ""), "evt-1.settings.index.hidden") != "true" {
		t.Fatal("template settings not applied")
	}
	e.must(200, "PUT", "/_ilm/policy/p1", `{"policy":{"phases":{"hot":{"actions":{}}}}}`)
	if get(e.must(200, "GET", "/_ilm/policy/p1", ""), "p1.policy.phases.hot") == nil {
		t.Fatal("ilm echo")
	}
	e.must(200, "PUT", "/_ingest/pipeline/pp", `{"processors":[{"set":{"field":"x","value":1}}]}`)
	e.must(200, "GET", "/_ingest/pipeline/pp", "")
	e.mustErr(400, "illegal_argument_exception", "PUT", "/evt-1/_doc/3?pipeline=pp", `{"@timestamp":"2026-12-06T00:00:00Z"}`)
	e.must(200, "PUT", "/_cluster/settings", `{"persistent":{"x.y":"1"}}`)
	if get(e.must(200, "GET", "/_cluster/settings?flat_settings=true", ""), "persistent") == nil {
		t.Fatal("cluster settings")
	}
	e.must(200, "DELETE", "/_index_template/t1", "")
	e.mustErr(404, "resource_not_found_exception", "GET", "/_index_template/t1", "")
}

func TestES_DataStreams(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/_index_template/ds", `{"index_patterns":["logs-app-*"],"data_stream":{},"priority":200,
		"template":{"mappings":{"properties":{"@timestamp":{"type":"date"},"msg":{"type":"keyword"}}}}}`)
	e.must(200, "PUT", "/_data_stream/logs-app-default", "")
	e.mustErr(400, "resource_already_exists_exception", "PUT", "/_data_stream/logs-app-default", "")
	b := e.must(200, "GET", "/_data_stream/logs-app-default", "")
	bi, _ := get(b, "data_streams.0.indices.0.index_name").(string)
	if get(b, "data_streams.0.name") != "logs-app-default" || !strings.HasPrefix(bi, ".ds-logs-app-default-") || !strings.HasSuffix(bi, "-000001") {
		t.Fatalf("data stream %v", b)
	}
	e.must(201, "POST", "/logs-app-default/_doc", `{"@timestamp":"2026-12-06T00:00:00Z","msg":"m"}`)
	e.mustErr(400, "illegal_argument_exception", "PUT", "/logs-app-default/_doc/x", `{"@timestamp":"2026-12-06T00:00:00Z","msg":"m"}`)
	e.must(201, "POST", "/logs-app-other/_doc", `{"@timestamp":"2026-12-06T00:00:00Z","msg":"m"}`) // auto-created
	b = e.must(200, "POST", "/logs-app-*/_search", `{"query":{"match_all":{}}}`)
	if get(b, "hits.total.value") != float64(2) {
		t.Fatalf("search over data streams %v", b)
	}
	e.must(200, "GET", "/_data_stream/logs-app-*", "")
}
