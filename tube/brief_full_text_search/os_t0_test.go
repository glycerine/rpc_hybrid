package brief

import (
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"
)

// OpenSearch dialect, tier T0 (OPENSEARCH_DASH_SPEC §1.2, §1.4, §2.1, §2.2,
// §2.4, §2.5, §2.6). Expected bodies were checked against a real
// OpenSearch 3.10.1 with curl.

// osRaw sends a request with exactly the headers given (plus OSD's
// product-origin header), so Content-Type handling can be pinned.
func osRaw(t *testing.T, e *esClient, method, path, body string, hdr map[string]string) esResp {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, e.base+path, rd)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("x-opensearch-product-origin", "opensearch-dashboards")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	r := esResp{status: resp.StatusCode, hdr: resp.Header, raw: raw}
	if len(raw) > 0 && raw[0] == '{' {
		json.Unmarshal(raw, &r.body)
	}
	if resp.Header.Get("X-Elastic-Product") != "" || resp.Header.Get("X-OpenSearch-Version") != "OpenSearch/"+OSVersion+" (opensearch)" {
		t.Fatalf("%s %s: OpenSearch headers wrong: %v", method, path, resp.Header)
	}
	return r
}

// topKeys lists the keys of a JSON object in wire order.
func topKeys(t *testing.T, raw []byte) []string {
	t.Helper()
	d := json.NewDecoder(strings.NewReader(string(raw)))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		t.Fatalf("not an object: %s", raw)
	}
	var keys []string
	for d.More() {
		tok, err := d.Token()
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, tok.(string))
		var skip json.RawMessage
		if err := d.Decode(&skip); err != nil {
			t.Fatal(err)
		}
	}
	return keys
}

func eqStrings(t *testing.T, what string, got, want []string) {
	t.Helper()
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("%s:\n got %v\nwant %v", what, got, want)
	}
}

const osJSONType = "application/json; charset=UTF-8"

func TestOS_Root(t *testing.T) {
	e := newOS(t)
	r := e.do("GET", "/", "")
	if r.status != 200 {
		t.Fatalf("status %d", r.status)
	}
	if ct := r.hdr.Get("Content-Type"); ct != osJSONType {
		t.Fatalf("content type %q", ct)
	}
	eqStrings(t, "root keys", topKeys(t, r.raw), []string{"name", "cluster_name", "cluster_uuid", "version", "tagline"})
	var v struct {
		Version json.RawMessage `json:"version"`
	}
	json.Unmarshal(r.raw, &v)
	eqStrings(t, "version keys", topKeys(t, v.Version), []string{"distribution", "number", "build_type", "build_hash",
		"build_date", "build_snapshot", "lucene_version", "minimum_wire_compatibility_version", "minimum_index_compatibility_version"})
	jsonEq(t, map[string]any{
		"distribution": get(r.body, "version.distribution"), "number": get(r.body, "version.number"),
		"lucene": get(r.body, "version.lucene_version"), "wire": get(r.body, "version.minimum_wire_compatibility_version"),
		"index": get(r.body, "version.minimum_index_compatibility_version"), "snap": get(r.body, "version.build_snapshot"),
		"tagline": r.body["tagline"],
	}, `{"distribution":"opensearch","number":"3.11.0","lucene":"10.6.0","wire":"2.19.0","index":"2.0.0","snap":false,
	     "tagline":"The OpenSearch Project: https://opensearch.org/"}`)
	if !regexp.MustCompile(`^[0-9a-f]{40}$`).MatchString(get(r.body, "version.build_hash").(string)) {
		t.Fatalf("build_hash %v", get(r.body, "version.build_hash"))
	}
	if !regexp.MustCompile(`^[A-Za-z0-9_-]{22}$`).MatchString(r.body["cluster_uuid"].(string)) {
		t.Fatalf("cluster_uuid %v", r.body["cluster_uuid"])
	}

	h := e.do("HEAD", "/", "")
	if h.status != 200 || len(h.raw) != 0 || h.hdr.Get("Content-Type") != osJSONType {
		t.Fatalf("HEAD /: %d %q %v", h.status, h.raw, h.hdr)
	}
}

// The same server answers Kibana in the ES dialect (§2.6 item 4).
func TestOS_RootDialectSelection(t *testing.T) {
	e := newOS(t)
	req, _ := http.NewRequest("GET", e.base+"/", nil)
	req.Header.Set("Accept", "application/vnd.elasticsearch+json;compatible-with=9")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var b map[string]any
	json.NewDecoder(resp.Body).Decode(&b)
	if resp.Header.Get("X-Elastic-Product") != "Elasticsearch" || resp.Header.Get("X-OpenSearch-Version") != "" ||
		get(b, "version.number") != ESDefaultVersion || get(b, "version.build_flavor") != "default" || get(b, "version.distribution") != nil {
		t.Fatalf("ES dialect: %v %v", resp.Header, b)
	}
}

func TestOS_NodesVersionPoll(t *testing.T) {
	e := newOS(t, "a")
	b := e.must(200, "GET", "/_nodes?filter_path=nodes.*.version,nodes.*.http.publish_address,nodes.*.ip", "")
	nodes := b["nodes"].(map[string]any)
	if len(b) != 1 || len(nodes) != 1 {
		t.Fatalf("want exactly one node: %v", b)
	}
	for _, n := range nodes {
		n := n.(map[string]any)
		if n["version"] != OSVersion || len(n) != 3 {
			t.Fatalf("node %v", n)
		}
		pub, _ := get(n, "http.publish_address").(string)
		if strings.Contains(pub, "://") || !regexp.MustCompile(`^[^/:]+(/[^:]+)?:[0-9]+$`).MatchString(pub) {
			t.Fatalf("publish_address %q", pub)
		}
		if !strings.HasPrefix(pub, n["ip"].(string)+":") {
			t.Fatalf("ip %v vs publish_address %q", n["ip"], pub)
		}
	}
}

// The unfiltered _nodes has OpenSearch's per-node field set and the
// cluster_manager role.
func TestOS_NodesFull(t *testing.T) {
	e := newOS(t)
	r := e.do("GET", "/_nodes", "")
	if r.status != 200 {
		t.Fatalf("status %d", r.status)
	}
	eqStrings(t, "top keys", topKeys(t, r.raw), []string{"_nodes", "cluster_name", "nodes"})
	jsonEq(t, r.body["_nodes"], `{"total":3,"successful":3,"failed":0}`)
	var b struct {
		Nodes map[string]json.RawMessage `json:"nodes"`
	}
	json.Unmarshal(r.raw, &b)
	if len(b.Nodes) != 3 {
		t.Fatalf("nodes %d", len(b.Nodes))
	}
	for id, raw := range b.Nodes {
		if !regexp.MustCompile(`^[A-Za-z0-9_-]{22}$`).MatchString(id) {
			t.Fatalf("node id %q", id)
		}
		eqStrings(t, "node keys", topKeys(t, raw), []string{"name", "transport_address", "host", "ip", "version",
			"build_type", "build_hash", "total_indexing_buffer_in_bytes", "roles", "attributes", "settings", "os",
			"process", "jvm", "thread_pool", "transport", "http", "plugins", "modules", "ingest", "aggregations", "search_pipelines"})
		var n map[string]any
		json.Unmarshal(raw, &n)
		roles, _ := json.Marshal(n["roles"])
		if string(roles) != `["cluster_manager","data","ingest"]` {
			t.Fatalf("roles %s", roles)
		}
		if n["version"] != OSVersion || n["build_flavor"] != nil {
			t.Fatalf("node %v", n)
		}
		var hp struct {
			HTTP json.RawMessage `json:"http"`
		}
		json.Unmarshal(raw, &hp)
		eqStrings(t, "http keys", topKeys(t, hp.HTTP), []string{"bound_address", "publish_address", "max_content_length_in_bytes"})
		if pub := get(n, "http.publish_address").(string); strings.Contains(pub, "://") {
			t.Fatalf("publish_address %q", pub)
		}
	}
	// _nodes/stats too
	s := e.must(200, "GET", "/_nodes/stats", "")
	for _, n := range s["nodes"].(map[string]any) {
		roles, _ := json.Marshal(get(n, "roles"))
		if string(roles) != `["cluster_manager","data","ingest"]` {
			t.Fatalf("stats roles %s", roles)
		}
	}
	cs := e.must(200, "GET", "/_cluster/stats", "")
	jsonEq(t, get(cs, "nodes.versions"), `["3.11.0"]`)
}

func TestOS_ClusterHealth(t *testing.T) {
	e := newOS(t)
	r := e.do("GET", "/_cluster/health", "")
	if r.status != 200 {
		t.Fatalf("status %d %s", r.status, r.raw)
	}
	// OpenSearch 3.10.1's order (ClusterHealthResponse.toXContent)
	eqStrings(t, "health keys", topKeys(t, r.raw), []string{"cluster_name", "status", "timed_out", "number_of_nodes",
		"number_of_data_nodes", "discovered_master", "discovered_cluster_manager", "active_primary_shards", "active_shards",
		"relocating_shards", "initializing_shards", "unassigned_shards", "delayed_unassigned_shards", "number_of_pending_tasks",
		"number_of_in_flight_fetch", "task_max_waiting_in_queue_millis", "active_shards_percent_as_number"})
	if r.body["discovered_master"] != true || r.body["discovered_cluster_manager"] != true {
		t.Fatalf("health %v", r.body)
	}
	e.must(200, "PUT", "/t0h", "")
	b := e.must(200, "GET", "/_cluster/health?level=indices&filter_path=indices.t0h.status,discovered_cluster_manager", "")
	if get(b, "discovered_cluster_manager") != true || get(b, "indices.t0h.status") == nil {
		t.Fatalf("filtered %v", b)
	}
}

func TestOS_CatNodesAndHealth(t *testing.T) {
	e := newOS(t, "a")
	r := e.do("GET", "/_cat/nodes?v", "")
	head := strings.Fields(strings.SplitN(string(r.raw), "\n", 2)[0])
	eqStrings(t, "_cat/nodes header", head, []string{"ip", "heap.percent", "ram.percent", "cpu", "load_1m", "load_5m",
		"load_15m", "node.role", "node.roles", "cluster_manager", "name"})
	rows := e.do("GET", "/_cat/nodes?format=json", "")
	var nodes []map[string]any
	if err := json.Unmarshal(rows.raw, &nodes); err != nil || len(nodes) != 1 {
		t.Fatalf("%s", rows.raw)
	}
	if nodes[0]["cluster_manager"] != "*" || nodes[0]["node.role"] != "dim" || nodes[0]["node.roles"] != "cluster_manager,data,ingest" ||
		nodes[0]["master"] != nil {
		t.Fatalf("row %v", nodes[0])
	}
	// the aliases of cluster_manager, and format is case-insensitive
	al := e.do("GET", "/_cat/nodes?h=ip,m,cm,master,cluster_manager&format=JSON", "")
	var a []map[string]any
	json.Unmarshal(al.raw, &a)
	if len(a) != 1 {
		t.Fatalf("%s", al.raw)
	}
	eqStrings(t, "aliased keys", topKeys(t, []byte(strings.Trim(string(al.raw), "[]\n"))), []string{"ip", "m", "cm", "master", "cluster_manager"})
	if a[0]["m"] != "*" || a[0]["cm"] != "*" || a[0]["master"] != "*" || a[0]["cluster_manager"] != "*" {
		t.Fatalf("aliases %v", a[0])
	}

	hv := e.do("GET", "/_cat/health?v", "")
	head = strings.Fields(strings.SplitN(string(hv.raw), "\n", 2)[0])
	eqStrings(t, "_cat/health header", head, []string{"epoch", "timestamp", "cluster", "status", "node.total", "node.data",
		"discovered_cluster_manager", "shards", "pri", "relo", "init", "unassign", "pending_tasks", "max_task_wait_time", "active_shards_percent"})
	hj := e.do("GET", "/_cat/health?format=json&h=discovered_master,dm,discovered_cluster_manager,dcm,st", "")
	jsonEq(t, decodeArr(t, hj.raw), `[{"discovered_master":"true","dm":"true","discovered_cluster_manager":"true","dcm":"true","st":"green"}]`)
	full := decodeArr(t, e.do("GET", "/_cat/health?format=json", "").raw)
	for _, k := range []string{"epoch", "node.total", "shards", "pri"} {
		if _, ok := full[0].(map[string]any)[k].(string); !ok {
			t.Fatalf("_cat/health %s is not a string: %v", k, full[0])
		}
	}
}

func decodeArr(t *testing.T, raw []byte) []any {
	t.Helper()
	var a []any
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatalf("%s: %v", raw, err)
	}
	return a
}

// §1.4: the no-handler 400 has no status field, and the query string is
// stripped from the uri.
func TestOS_NoHandler(t *testing.T) {
	e := newOS(t)
	for _, c := range []struct{ method, path, want string }{
		{"GET", "/_nope/x?a=b&c=d", `{"error":"no handler found for uri [/_nope/x] and method [GET]"}`},
		{"GET", "/_nope/x", `{"error":"no handler found for uri [/_nope/x] and method [GET]"}`},
		{"POST", "/_nope/x", `{"error":"no handler found for uri [/_nope/x] and method [POST]"}`},
	} {
		r := e.do(c.method, c.path, "")
		if r.status != 400 || strings.TrimSpace(string(r.raw)) != c.want || r.hdr.Get("Content-Type") != osJSONType {
			t.Fatalf("%s %s: %d %s %v", c.method, c.path, r.status, r.raw, r.hdr)
		}
	}
	// routing comes before the Content-Type check
	r := osRaw(t, e, "POST", "/_nope/x", "{}", map[string]string{"Content-Type": "text/plain"})
	if r.status != 400 || strings.TrimSpace(string(r.raw)) != `{"error":"no handler found for uri [/_nope/x] and method [POST]"}` {
		t.Fatalf("%d %s", r.status, r.raw)
	}
}

// §1.4: a known path with the wrong method is a 405 with an Allow header.
// Method order and the uri (query string kept) as OpenSearch 3.10.1.
func TestOS_WrongMethod(t *testing.T) {
	e := newOS(t)
	for _, c := range []struct{ method, path, allow, want string }{
		{"DELETE", "/_nodes?x=1", "GET", `{"error":"Incorrect HTTP method for uri [/_nodes?x=1] and method [DELETE], allowed: [GET]","status":405}`},
		{"POST", "/_cluster/health", "GET", `{"error":"Incorrect HTTP method for uri [/_cluster/health] and method [POST], allowed: [GET]","status":405}`},
		{"PUT", "/_search", "GET,POST", `{"error":"Incorrect HTTP method for uri [/_search] and method [PUT], allowed: [GET, POST]","status":405}`},
		{"DELETE", "/_bulk", "PUT,POST", `{"error":"Incorrect HTTP method for uri [/_bulk] and method [DELETE], allowed: [PUT, POST]","status":405}`},
		{"GET", "/_bulk", "PUT,POST", `{"error":"Incorrect HTTP method for uri [/_bulk] and method [GET], allowed: [PUT, POST]","status":405}`},
		{"PATCH", "/_cluster/settings", "GET,PUT", `{"error":"Incorrect HTTP method for uri [/_cluster/settings] and method [PATCH], allowed: [GET, PUT]","status":405}`},
		{"GET", "/t0x/_update/1", "POST", `{"error":"Incorrect HTTP method for uri [/t0x/_update/1] and method [GET], allowed: [POST]","status":405}`},
		{"PATCH", "/t0x/_doc/1", "GET,PUT,POST,HEAD,DELETE", `{"error":"Incorrect HTTP method for uri [/t0x/_doc/1] and method [PATCH], allowed: [GET, PUT, POST, HEAD, DELETE]","status":405}`},
		{"POST", "/_unknown", "GET,PUT,HEAD,DELETE", `{"error":"Incorrect HTTP method for uri [/_unknown] and method [POST], allowed: [GET, PUT, HEAD, DELETE]","status":405}`},
		{"PATCH", "/t0x", "GET,PUT,HEAD,DELETE", `{"error":"Incorrect HTTP method for uri [/t0x] and method [PATCH], allowed: [GET, PUT, HEAD, DELETE]","status":405}`},
	} {
		r := e.do(c.method, c.path, "")
		if r.status != 405 || r.hdr.Get("Allow") != c.allow || strings.TrimSpace(string(r.raw)) != c.want {
			t.Fatalf("%s %s: %d Allow=%q %s", c.method, c.path, r.status, r.hdr.Get("Allow"), r.raw)
		}
	}
}

// §1.4: GET /_unknown reaches GET /{index}, which rejects the name.
func TestOS_UnderscoreIndexName(t *testing.T) {
	e := newOS(t)
	const want = `{"error":{"root_cause":[{"type":"invalid_index_name_exception","reason":"Invalid index name [_unknown], must not start with '_'.","index":"_unknown","index_uuid":"_na_"}],"type":"invalid_index_name_exception","reason":"Invalid index name [_unknown], must not start with '_'.","index":"_unknown","index_uuid":"_na_"},"status":400}`
	for _, m := range []string{"GET", "DELETE"} {
		r := e.do(m, "/_unknown", "")
		if r.status != 400 {
			t.Fatalf("%s: %d %s", m, r.status, r.raw)
		}
		jsonEq(t, r.body, want)
	}
	if r := e.do("HEAD", "/_unknown", ""); r.status != 400 {
		t.Fatalf("HEAD: %d", r.status)
	}
	er := e.mustErr(400, "invalid_index_name_exception", "PUT", "/_unknown", "")
	if er["reason"] != "Invalid index name [_unknown], must not start with '_', '-', or '+'" {
		t.Fatalf("PUT: %v", er)
	}
	er = e.mustErr(400, "invalid_index_name_exception", "GET", "/_unknown/_search", "")
	if er["reason"] != "Invalid index name [_unknown], must not start with '_'." {
		t.Fatalf("_search: %v", er)
	}
}

// §1.2: request Content-Type checks, pinned to OpenSearch 3.10.1. A body
// with no Content-Type gets "[]", not "is missing": Netty hands
// RestController an empty list rather than null.
func TestOS_RequestContentType(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/t0ct", "")
	notSupported := func(v string) string {
		return `{"error":"Content-Type header [` + v + `] is not supported","status":406}`
	}
	for _, c := range []struct {
		ct   string // "-" means no Content-Type header
		body string
		code int
		want string
	}{
		{"text/plain", "{}", 406, notSupported("text/plain")},
		{"application/x-www-form-urlencoded", "{}", 406, notSupported("application/x-www-form-urlencoded")}, // curl -d
		{"application/foo", "{}", 406, notSupported("application/foo")},
		{"-", "{}", 406, notSupported("")},
		{"application/json", "{}", 200, ""},
		{"application/json; charset=UTF-8", "{}", 200, ""},
		{"application/x-ndjson", "{}", 200, ""},
		{"application/vnd.opensearch+json", "{}", 200, ""},
		{"application/vnd.opensearch+json; compatible-with=7", "{}", 200, ""},
		{"application/vnd.opensearch+json;compatible-with=3", "{}", 200, ""},
		{"application/vnd.opensearch+x-ndjson", "{}", 200, ""},
		{"text/plain", "", 200, ""}, // no body: no check
		{"-", "", 200, ""},
	} {
		h := map[string]string{}
		if c.ct != "-" {
			h["Content-Type"] = c.ct
		}
		r := osRaw(t, e, "POST", "/t0ct/_count", c.body, h)
		if r.status != c.code || c.want != "" && strings.TrimSpace(string(r.raw)) != c.want {
			t.Fatalf("Content-Type %q body %q: %d %s", c.ct, c.body, r.status, r.raw)
		}
		if r.hdr.Get("Content-Type") != osJSONType {
			t.Fatalf("response type %q", r.hdr.Get("Content-Type"))
		}
	}
	r := osRaw(t, e, "POST", "/t0ct/_count", "{}", map[string]string{"Content-Type": "garbage"})
	if r.status != 400 || get(r.body, "error.type") != "content_type_header_exception" ||
		get(r.body, "error.caused_by.type") != "illegal_argument_exception" ||
		get(r.body, "error.caused_by.reason") != "invalid Content-Type header [garbage]" {
		t.Fatalf("garbage: %d %s", r.status, r.raw)
	}
	// an unknown Accept is ignored
	r = osRaw(t, e, "POST", "/t0ct/_count", "{}", map[string]string{"Content-Type": "application/json", "Accept": "application/foo"})
	if r.status != 200 || r.hdr.Get("Content-Type") != osJSONType {
		t.Fatalf("accept: %d %v", r.status, r.hdr)
	}
	// bulk with OSD's ndjson
	e.must(200, "POST", "/_bulk", "{\"index\":{\"_index\":\"t0ct\",\"_id\":\"1\"}}\n{\"a\":1}\n")
}

// §1.4: the two ES-only error type names have OpenSearch spellings.
func TestOS_ErrorTypeNames(t *testing.T) {
	for _, c := range []struct{ es, os string }{
		{"es_rejected_execution_exception", "rejected_execution_exception"},
		{"master_not_discovered_exception", "cluster_manager_not_discovered_exception"},
		{"index_not_found_exception", "index_not_found_exception"},
	} {
		e := esErr(429, c.es, "x")
		e.Cause = esErr(429, c.es, "y")
		b := osError(e).body()
		if get(b, "error.type") != c.os || get(b, "error.root_cause.0.type") != c.os || get(b, "error.caused_by.type") != c.os {
			t.Fatalf("%s: %v", c.es, b)
		}
		if e.Type != c.es || e.Cause.Type != c.es {
			t.Fatal("osError changed its argument")
		}
	}
}

// The ES dialect keeps its own shapes for the same requests.
func TestOS_ESDialectUnchanged(t *testing.T) {
	e := newES(t)
	r := e.do("GET", "/_nope/x?a=b", "")
	if r.status != 400 || r.body["status"] != float64(400) || r.body["error"] != "no handler found for uri [/_nope/x?a=b] and method [GET]" {
		t.Fatalf("%d %s", r.status, r.raw)
	}
	if ct := r.hdr.Get("Content-Type"); strings.Contains(ct, "charset") {
		t.Fatalf("ES content type %q", ct)
	}
	b := e.must(200, "GET", "/_cluster/health", "")
	if _, ok := b["discovered_cluster_manager"]; ok {
		t.Fatalf("ES health %v", b)
	}
	n := e.must(200, "GET", "/_nodes", "")
	for _, v := range n["nodes"].(map[string]any) {
		if get(v, "version") != ESDefaultVersion {
			t.Fatalf("ES node %v", v)
		}
	}
}
