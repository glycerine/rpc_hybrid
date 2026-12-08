package brief

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strings"
	"time"
)

// The OpenSearch dialect, tier T0 (OPENSEARCH_DASH_SPEC §1.2, §1.4, §2.1,
// §2.2, §2.4, §2.5): identity, request Content-Type checks, the router's
// error shapes, and the cluster_manager renames. Shapes were checked
// against a real OpenSearch 3.10.1.

// osJSONContentType is the response type OpenSearch sends for JSON.
const osJSONContentType = "application/json; charset=UTF-8"

// osKV and osObj give a JSON object whose keys keep their order, for the
// responses whose field order OpenSearch fixes.
type osKV struct {
	K string
	V any
}

type osObj []osKV

func (o osObj) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	b.WriteByte('{')
	for i, kv := range o {
		if i > 0 {
			b.WriteByte(',')
		}
		if err := enc.Encode(kv.K); err != nil {
			return nil, err
		}
		b.Truncate(b.Len() - 1) // Encode's newline
		b.WriteByte(':')
		if err := enc.Encode(kv.V); err != nil {
			return nil, err
		}
		b.Truncate(b.Len() - 1)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// ---------------- errors ----------------

// osErrorTypes are the error types whose names differ in OpenSearch (§1.4).
var osErrorTypes = map[string]string{
	"es_rejected_execution_exception": "rejected_execution_exception",
	"master_not_discovered_exception": "cluster_manager_not_discovered_exception",
}

// osError returns e with OpenSearch's type names, leaving e unchanged.
func osError(e *esError) *esError {
	if e == nil {
		return nil
	}
	c := *e
	if t, ok := osErrorTypes[c.Type]; ok {
		c.Type = t
	}
	c.Cause = osError(e.Cause)
	return &c
}

// osUnrouted answers a request no route serves, as OpenSearch's
// RestController does: a 405 with Allow when another method serves the
// path; the error of GET /{index} (and friends) for a name starting with
// '_', which OpenSearch's router matches and the handler rejects; else
// the bare no-handler 400.
func (a *esAPI) osUnrouted(q *esReq, segs []string) error {
	r := q.r
	method := r.Method
	if method == http.MethodHead {
		method = http.MethodGet
	}
	// OpenSearch's path trie prefers a literal segment to a wildcard, so
	// the routes Brief matches strictly hide the relaxed ones.
	allowed := map[string]bool{}
	var hit *esRoute
	for _, relaxed := range []bool{false, true} {
		for i := range a.routes {
			rt := &a.routes[i]
			if _, ok := rt.matchX(segs, relaxed); !ok {
				continue
			}
			if relaxed && rt.method == method && hit == nil {
				hit = rt
			}
			allowed[rt.method] = true
			if rt.method == http.MethodGet && osHasHead(rt.pattern) {
				allowed[http.MethodHead] = true
			}
		}
		if len(allowed) > 0 {
			break
		}
	}
	if hit != nil {
		name := ""
		for i, p := range hit.pattern {
			if p == "{index}" {
				name = segs[i]
				break
			}
		}
		reason := "must not start with '_'."
		if r.Method == http.MethodPut && len(segs) == 1 {
			reason = "must not start with '_', '-', or '+'"
		}
		return esErr(400, "invalid_index_name_exception", "Invalid index name [%s], %s", name, reason).
			with("index", name).with("index_uuid", "_na_")
	}
	if len(allowed) > 0 && !allowed[r.Method] {
		var ms []string
		if len(segs) > 1 && (segs[0] == "_plugins" || segs[0] == "_opendistro") && segs[1] == "_security" {
			ms = osSecMethodOrder(allowed)
		} else {
			ms = osMethodOrder(allowed)
		}
		e := &esError{Status: 405, Type: "method_not_allowed", Plain: true, Allow: strings.Join(ms, ","),
			Reason: fmt.Sprintf("Incorrect HTTP method for uri [%s] and method [%s], allowed: [%s]",
				r.URL.RequestURI(), r.Method, strings.Join(ms, ", "))}
		return e
	}
	return &esError{Status: 400, Type: "illegal_argument_exception", Plain: true, NoStatus: true,
		Reason: fmt.Sprintf("no handler found for uri [%s] and method [%s]", r.URL.Path, r.Method)}
}

// osHasHead: the GET routes OpenSearch also registers for HEAD, which it
// lists in a 405's allowed methods.
func osHasHead(pattern []string) bool {
	switch strings.Join(pattern, "/") {
	case "", "{index}", "{index}/_doc/{id}", "{index}/_source/{id}", "_alias", "_alias/{name}",
		"{index}/_alias", "{index}/_alias/{name}", "_index_template/{name}", "_template/{name}",
		"_component_template/{name}":
		return true
	}
	return false
}

// osMethodOrder lists methods in the order OpenSearch prints them.
// osSecMethodOrder is the order the Security plugin's REST API lists
// allowed methods in (DELETE, PATCH, GET, PUT as 3.10.1 answers).
func osSecMethodOrder(set map[string]bool) []string {
	var out []string
	for _, m := range []string{"DELETE", "PATCH", "GET", "PUT", "POST", "HEAD"} {
		if set[m] {
			out = append(out, m)
		}
	}
	return out
}

func osMethodOrder(set map[string]bool) []string {
	var out []string
	for _, m := range []string{"GET", "PUT", "POST", "HEAD", "DELETE"} {
		if set[m] {
			out = append(out, m)
			delete(set, m)
		}
	}
	return append(out, sortedStrings(set)...)
}

// osCheckContentType: a request with a body must name a media type Brief
// parses (§1.2). OpenSearch also takes SMILE, YAML and CBOR; Brief does
// not, and answers those as unsupported.
func osCheckContentType(r *http.Request, body []byte) error {
	if len(body) == 0 {
		return nil
	}
	raw := strings.Join(r.Header.Values("Content-Type"), ",")
	mt := strings.ToLower(strings.TrimSpace(strings.SplitN(raw, ";", 2)[0]))
	switch mt {
	case "application/json", "application/x-ndjson", "application/vnd.opensearch+json", "application/vnd.opensearch+x-ndjson":
		return nil
	}
	if raw != "" && !strings.Contains(mt, "/") {
		e := esErr(400, "content_type_header_exception", "java.lang.IllegalArgumentException: invalid Content-Type header [%s]", raw)
		e.Cause = esErr(400, "illegal_argument_exception", "invalid Content-Type header [%s]", raw)
		return e
	}
	return &esError{Status: 406, Type: "not_acceptable", Plain: true,
		Reason: fmt.Sprintf("Content-Type header [%s] is not supported", raw)}
}

// ---------------- identity ----------------

func (a *esAPI) osRoot(q *esReq) error {
	return q.ok(osObj{
		{"name", a.n.ID()},
		{"cluster_name", a.cfg.ClusterName},
		{"cluster_uuid", a.clusterUUID()},
		{"version", osObj{
			{"distribution", "opensearch"},
			{"number", OSVersion},
			{"build_type", "tar"},
			{"build_hash", "0000000000000000000000000000000000000000"},
			{"build_date", "2026-12-01T00:00:00.000Z"},
			{"build_snapshot", false},
			{"lucene_version", "10.6.0"},
			{"minimum_wire_compatibility_version", "2.19.0"},
			{"minimum_index_compatibility_version", "2.0.0"},
		}},
		{"tagline", "The OpenSearch Project: https://opensearch.org/"},
	})
}

// osRoles are the roles every Brief node has, in OpenSearch's names.
var osRoles = []string{"cluster_manager", "data", "ingest"}

// osHostAddr parses a node's HTTP address ("http://h:p" or "h:p") into
// its ip and OpenSearch's publish_address: host:port with no scheme, or
// name/ip:port when the host is a name.
func osHostAddr(addr string) (ip, pub string) {
	addr = strings.TrimPrefix(strings.TrimPrefix(addr, "http://"), "https://")
	if i := strings.IndexByte(addr, '/'); i >= 0 {
		addr = addr[:i]
	}
	if addr == "" {
		return "127.0.0.1", "127.0.0.1:9200"
	}
	h, p, err := net.SplitHostPort(addr)
	if err != nil || h == "" {
		return "127.0.0.1", "127.0.0.1:9200"
	}
	if net.ParseIP(h) != nil {
		return h, net.JoinHostPort(h, p)
	}
	ip = h
	if ips, err := net.LookupIP(h); err == nil && len(ips) > 0 {
		ip = ips[0].String()
	}
	return ip, h + "/" + net.JoinHostPort(ip, p)
}

func (a *esAPI) osNodeObj(ni NodeInfo) osObj {
	ip, pub := osHostAddr(ni.HTTP)
	tAddr := ni.Addr
	if tAddr == "" {
		tAddr = ip + ":9300"
	}
	hash := "0000000000000000000000000000000000000000"
	return osObj{
		{"name", ni.ID},
		{"transport_address", tAddr},
		{"host", ip},
		{"ip", ip},
		{"version", OSVersion},
		{"build_type", "tar"},
		{"build_hash", hash},
		{"total_indexing_buffer_in_bytes", 107374182},
		{"roles", osRoles},
		{"attributes", map[string]any{"domain": ni.Domain}},
		{"settings", map[string]any{"cluster": map[string]any{"name": a.cfg.ClusterName}, "node": map[string]any{"name": ni.ID}}},
		{"os", osObj{{"refresh_interval_in_millis", 1000}, {"name", "Linux"}, {"available_processors", 1}, {"allocated_processors", 1}}},
		{"process", osObj{{"refresh_interval_in_millis", 1000}, {"id", 1}, {"mlockall", false}}},
		{"jvm", map[string]any{"version": "21", "mem": map[string]any{"heap_max_in_bytes": 1 << 30}}},
		{"thread_pool", map[string]any{}},
		{"transport", osObj{{"bound_address", []string{tAddr}}, {"publish_address", tAddr}, {"profiles", map[string]any{}}}},
		{"http", osObj{{"bound_address", []string{pub}}, {"publish_address", pub}, {"max_content_length_in_bytes", a.cfg.MaxBody}}},
		{"plugins", []any{}},
		{"modules", []any{}},
		{"ingest", map[string]any{"processors": []any{}}},
		{"aggregations", map[string]any{}},
		{"search_pipelines", map[string]any{"request_processors": []any{}, "response_processors": []any{}, "phase_results_processors": []any{}}},
	}
}

func (a *esAPI) osNodes(q *esReq) error {
	nodes := map[string]any{}
	for _, ni := range a.liveNodes(q.ctx) {
		nodes[esNodeID(ni.ID)] = a.osNodeObj(ni)
	}
	return q.ok(osObj{
		{"_nodes", osObj{{"total", len(nodes)}, {"successful", len(nodes)}, {"failed", 0}}},
		{"cluster_name", a.cfg.ClusterName},
		{"nodes", nodes},
	})
}

// osHealthOrder is the field order of OpenSearch's cluster health
// (ClusterHealthResponse.toXContent); OpenSearch has no
// unassigned_primary_shards.
var osHealthOrder = []string{"cluster_name", "status", "timed_out", "number_of_nodes", "number_of_data_nodes",
	"discovered_master", "discovered_cluster_manager", "active_primary_shards", "active_shards", "relocating_shards",
	"initializing_shards", "unassigned_shards", "delayed_unassigned_shards", "number_of_pending_tasks",
	"number_of_in_flight_fetch", "task_max_waiting_in_queue_millis", "active_shards_percent_as_number", "indices"}

// osHealth reorders healthOf's map as OpenSearch's response (§2.4).
func osHealth(h map[string]any) osObj {
	h["discovered_master"] = true
	h["discovered_cluster_manager"] = true
	var o osObj
	for _, k := range osHealthOrder {
		if v, ok := h[k]; ok {
			o = append(o, osKV{k, v})
		}
	}
	return o
}

// ---------------- _cat ----------------

// osCatRows renders rows (keyed by column name) through osCat, the
// RestTable renderer in os_cat.go; def columns show without ?h.
func (q *esReq) osCatRows(rows []map[string]any, cols []osT0Col) error {
	t := &osCatTable{}
	for _, c := range cols {
		t.cols = append(t.cols, osCatCol{name: c.name, aliases: c.aliases, hidden: !c.def})
	}
	for _, r := range rows {
		row := make([]any, len(cols))
		for i, c := range cols {
			row[i] = r[c.name]
		}
		t.rows = append(t.rows, row)
	}
	return q.osCat(t)
}

// osT0Col is a _cat column with OpenSearch's aliases; def marks the
// columns shown without ?h.
type osT0Col struct {
	name    string
	aliases []string
	def     bool
}

// osPlainCols are columns without aliases, all shown by default.
func osPlainCols(names []string) []osT0Col {
	out := make([]osT0Col, len(names))
	for i, n := range names {
		out[i] = osT0Col{name: n, def: true}
	}
	return out
}

var osCatNodesCols = []osT0Col{
	{"id", []string{"nodeId"}, false},
	{"pid", []string{"p"}, false},
	{"ip", []string{"i"}, true},
	{"port", []string{"po"}, false},
	{"http_address", []string{"http"}, false},
	{"version", []string{"v"}, false},
	{"heap.percent", []string{"hp", "heapPercent"}, true},
	{"ram.percent", []string{"rp", "ramPercent"}, true},
	{"cpu", nil, true},
	{"load_1m", []string{"l"}, true},
	{"load_5m", []string{"l"}, true},
	{"load_15m", []string{"l"}, true},
	{"node.role", []string{"r", "role", "nodeRole"}, true},
	{"node.roles", []string{"rs", "all roles"}, true},
	{"cluster_manager", []string{"cm", "m", "master"}, true},
	{"name", []string{"n"}, true},
}

func (a *esAPI) osCatNodes(q *esReq) error {
	var rows []map[string]any
	for _, ni := range a.liveNodes(q.ctx) {
		ip, pub := osHostAddr(ni.HTTP)
		port := ""
		if _, p, err := net.SplitHostPort(ni.Addr); err == nil {
			port = p
		}
		cm := "-"
		if ni.ID == a.n.ID() {
			cm = "*"
		}
		id := esNodeID(ni.ID)
		if !q.boolParam("full_id", false) {
			id = id[:4]
		}
		rows = append(rows, map[string]any{"id": id, "pid": "1", "ip": ip, "port": port, "http_address": pub,
			"version": OSVersion, "heap.percent": "0", "ram.percent": "0", "cpu": "0", "load_1m": "0.00",
			"load_5m": "0.00", "load_15m": "0.00", "node.role": "dim", "node.roles": strings.Join(osRoles, ","),
			"cluster_manager": cm, "name": ni.ID})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i]["name"].(string) < rows[j]["name"].(string) })
	return q.osCatRows(rows, osCatNodesCols)
}

var osCatHealthCols = []osT0Col{
	{"epoch", []string{"t", "time"}, true},
	{"timestamp", []string{"ts", "hms", "hhmmss"}, true},
	{"cluster", []string{"cl"}, true},
	{"status", []string{"st"}, true},
	{"node.total", []string{"nt", "nodeTotal"}, true},
	{"node.data", []string{"nd", "nodeData"}, true},
	{"discovered_cluster_manager", []string{"dcm", "dm", "discovered_master"}, true},
	{"shards", []string{"t", "sh", "shards.total", "shardsTotal"}, true},
	{"pri", []string{"p", "shards.primary", "shardsPrimary"}, true},
	{"relo", []string{"r", "shards.relocating", "shardsRelocating"}, true},
	{"init", []string{"i", "shards.initializing", "shardsInitializing"}, true},
	{"unassign", []string{"u", "shards.unassigned", "shardsUnassigned"}, true},
	{"pending_tasks", []string{"pt", "pendingTasks"}, true},
	{"max_task_wait_time", []string{"mtwt", "maxTaskWaitTime"}, true},
	{"active_shards_percent", []string{"asp", "activeShardsPercent"}, true},
}

func (a *esAPI) osCatHealth(q *esReq) error {
	h := a.healthOf(q.ctx, nil)
	now := time.Now()
	return q.osCatRows([]map[string]any{{
		"epoch": now.Unix(), "timestamp": now.UTC().Format("15:04:05"), "cluster": a.cfg.ClusterName,
		"status": h["status"], "node.total": h["number_of_nodes"], "node.data": h["number_of_data_nodes"],
		"discovered_cluster_manager": "true", "shards": h["active_shards"], "pri": h["active_primary_shards"],
		"relo": h["relocating_shards"], "init": h["initializing_shards"], "unassign": h["unassigned_shards"],
		"pending_tasks": h["number_of_pending_tasks"], "max_task_wait_time": "-",
		"active_shards_percent": fmt.Sprintf("%.1f%%", h["active_shards_percent_as_number"]),
	}}, osCatHealthCols)
}
