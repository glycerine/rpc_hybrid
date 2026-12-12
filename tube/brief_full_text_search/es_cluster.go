package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Routes, tier T0 (handshake, cluster introspection) and the index and
// resource administration APIs (OPENSEARCH_DASH_SPEC §2, §3, §7).

const resolveParams = "ignore_unavailable allow_no_indices expand_wildcards"

func (a *esAPI) register() {
	// T0
	a.route("GET", "/", "", a.root)
	a.route("GET", "/_nodes", "flat_settings", a.nodes)
	a.route("GET", "/_nodes/{node}", "flat_settings", a.nodes)
	a.route("GET", "/_nodes/{node}/{metric}", "flat_settings", a.nodes)
	a.route("GET", "/_nodes/stats", "level types", a.nodeStats)
	a.route("GET", "/_nodes/stats/{metric}", "level types", a.nodeStats)
	a.route("GET", "/_nodes/{node}/stats", "level types", a.nodeStats)
	a.route("GET", "/_nodes/{node}/stats/{metric}", "level types", a.nodeStats)
	a.route("GET", "/_nodes/usage", "", a.nodeUsage)
	a.route("GET", "/_xpack", "categories accept_enterprise local", a.xpack)
	a.route("GET", "/_xpack/usage", "", a.xpackUsage)
	a.route("GET", "/_license", "local accept_enterprise", a.license)
	a.route("GET", "/_cluster/settings", "flat_settings include_defaults", a.clusterSettings)
	a.route("PUT", "/_cluster/settings", "flat_settings", a.putClusterSettings)
	a.route("GET", "/_cluster/health", "wait_for_status level local wait_for_active_shards wait_for_nodes wait_for_events wait_for_no_relocating_shards wait_for_no_initializing_shards "+resolveParams, a.health)
	a.route("GET", "/_cluster/health/{index}", "wait_for_status level local wait_for_active_shards wait_for_nodes wait_for_events wait_for_no_relocating_shards wait_for_no_initializing_shards "+resolveParams, a.health)
	a.route("GET,POST", "/_cluster/allocation/explain", "include_disk_info include_yes_decisions index shard primary current_node", a.allocExplain)
	a.route("GET", "/_cluster/stats", "", a.clusterStats)
	a.route("GET", "/_cluster/state", "local", a.clusterState)
	a.route("GET", "/_cluster/state/{metric}", "local "+resolveParams, a.clusterState)
	a.route("GET", "/_cluster/pending_tasks", "local", func(q *esReq) error { return q.ok(map[string]any{"tasks": []any{}}) })
	a.route("GET", "/_cat/indices", "format h s v bytes health pri expand_wildcards help local time cluster_manager_timeout include_unloaded_segments", a.catIndices)
	a.route("GET", "/_cat/indices/{index}", "format h s v bytes health pri expand_wildcards help local time cluster_manager_timeout include_unloaded_segments", a.catIndices)
	a.route("GET", "/_cat/aliases", "format h s v", a.catAliases)
	a.route("GET", "/_cat/aliases/{name}", "format h s v", a.catAliases)
	// no remote clusters: OSD's query_enhancements asks
	a.route("GET", "/_remote/info", "", func(q *esReq) error { return q.ok(map[string]any{}) })
	a.route("GET", "/_cat/health", "format h s v ts", a.catHealth)
	a.route("GET", "/_cat/nodes", "format h s v full_id", a.catNodes)
	a.route("GET", "/_cat/shards", "format h s v bytes help local time cluster_manager_timeout", a.catShards)
	a.route("GET", "/_cat/shards/{index}", "format h s v bytes help local time cluster_manager_timeout", a.catShards)

	// indices
	a.route("PUT", "/{index}", "wait_for_active_shards include_type_name", a.putIndex)
	a.route("GET", "/{index}", "flat_settings include_defaults features local "+resolveParams, a.getIndex)
	a.route("DELETE", "/{index}", resolveParams, a.deleteIndex)
	a.route("POST", "/{index}/_refresh", resolveParams, a.refresh)
	a.route("GET,POST", "/_refresh", resolveParams, a.refresh)
	a.route("POST", "/{index}/_flush", resolveParams+" force wait_if_ongoing", a.refresh)
	a.route("GET", "/{index}/_mapping", "local "+resolveParams, a.getMapping)
	a.route("GET", "/_mapping", "local "+resolveParams, a.getMapping)
	a.route("GET", "/{index}/_mapping/field/{fields}", "include_defaults local "+resolveParams, a.getFieldMapping)
	a.route("GET", "/_mapping/field/{fields}", "include_defaults local "+resolveParams, a.getFieldMapping)
	a.route("PUT,POST", "/{index}/_mapping", "write_index_only "+resolveParams, a.putMapping)
	a.route("GET", "/{index}/_settings", "flat_settings include_defaults local "+resolveParams, a.getSettings)
	a.route("GET", "/_settings", "flat_settings include_defaults local "+resolveParams, a.getSettings)
	a.route("GET", "/{index}/_settings/{name}", "flat_settings include_defaults local "+resolveParams, a.getSettings)
	a.route("PUT", "/{index}/_settings", "flat_settings preserve_existing reopen "+resolveParams, a.putSettings)
	a.route("PUT", "/{index}/_block/{block}", resolveParams, a.addBlock)
	a.route("GET", "/{index}/_stats", "level "+resolveParams+" fields completion_fields fielddata_fields groups include_segment_file_sizes", a.indexStats)
	a.route("GET", "/{index}/_stats/{metric}", "level "+resolveParams, a.indexStats)
	a.route("GET", "/_stats", "level "+resolveParams, a.indexStats)
	a.route("GET", "/_stats/{metric}", "level "+resolveParams, a.indexStats)
	a.route("GET", "/_resolve/index/{name}", resolveParams+" mode", a.resolveIndex)
	a.route("GET", "/_resolve/cluster/{name}", resolveParams+" ignore_throttled", a.resolveCluster)
	a.route("POST", "/{index}/_split/{target}", "wait_for_active_shards", a.split)
	a.route("PUT", "/{index}/_split/{target}", "wait_for_active_shards", a.split)

	// aliases
	a.route("POST", "/_aliases", "", a.postAliases)
	a.route("GET", "/_alias", "local "+resolveParams, a.getAlias)
	a.route("GET", "/_alias/{name}", "local "+resolveParams, a.getAlias)
	a.route("GET", "/{index}/_alias", "local "+resolveParams, a.getAlias)
	a.route("GET", "/{index}/_alias/{name}", "local "+resolveParams, a.getAlias)
	a.route("GET", "/_aliases", "local "+resolveParams, a.getAlias)
	a.route("PUT,POST", "/{index}/_alias/{name}", "", a.putAlias)
	a.route("PUT,POST", "/{index}/_aliases/{name}", "", a.putAlias)
	a.route("DELETE", "/{index}/_alias/{name}", "", a.deleteAlias)
	a.route("DELETE", "/{index}/_aliases/{name}", "", a.deleteAlias)

	// resources stored and echoed
	a.resource("index_template", "/_index_template", "index_templates", "index_template")
	a.resource("component_template", "/_component_template", "component_templates", "component_template")
	a.route("POST", "/_index_template/_simulate/{name}", "create cause include_defaults", a.simulateTemplate)
	a.route("POST", "/_index_template/_simulate", "create cause include_defaults", a.simulateTemplate)
	a.route("POST", "/_index_template/_simulate_index/{name}", "include_defaults", a.simulateIndex)
	a.legacyTemplates()
	a.ilmRoutes()
	a.pipelineRoutes()
	a.dataStreamRoutes()

	// documents (es_doc.go)
	docParams := "refresh routing timeout version version_type wait_for_active_shards if_seq_no if_primary_term op_type pipeline require_alias require_data_stream include_source_on_error"
	a.route("PUT,POST", "/{index}/_doc/{id}", docParams, a.indexDoc)
	a.route("POST", "/{index}/_doc", docParams, a.indexDoc)
	a.route("PUT,POST", "/{index}/_create/{id}", docParams, a.createDoc)
	getParams := "_source _source_includes _source_excludes _source_include _source_exclude realtime refresh routing preference stored_fields version version_type"
	a.route("GET", "/{index}/_doc/{id}", getParams, a.getDoc)
	a.route("GET", "/{index}/_source/{id}", getParams, a.getSource)
	a.route("DELETE", "/{index}/_doc/{id}", "refresh routing timeout version version_type wait_for_active_shards if_seq_no if_primary_term", a.deleteDoc)
	a.route("POST", "/{index}/_update/{id}", "refresh routing timeout wait_for_active_shards if_seq_no if_primary_term retry_on_conflict require_alias _source _source_includes _source_excludes lang include_source_on_error", a.updateDoc)
	a.route("GET,POST", "/_mget", getParams, a.mget)
	a.route("GET,POST", "/{index}/_mget", getParams, a.mget)
	bulkParams := "refresh routing wait_for_active_shards pipeline require_alias require_data_stream _source _source_includes _source_excludes list_executed_pipelines include_source_on_error brief_files"
	a.route("POST,PUT", "/_bulk", bulkParams, a.bulk)
	a.route("POST,PUT", "/{index}/_bulk", bulkParams, a.bulk)
	byq := "conflicts refresh wait_for_completion scroll_size max_docs requests_per_second slices scroll search_timeout search_type q df default_operator analyzer analyze_wildcard lenient from routing preference stats terminate_after sort version wait_for_active_shards pipeline _source _source_includes _source_excludes " + resolveParams
	a.route("POST", "/{index}/_update_by_query", byq, a.updateByQuery)
	a.route("POST", "/{index}/_delete_by_query", byq, a.deleteByQuery)
	a.route("POST", "/_reindex", "refresh wait_for_completion requests_per_second slices max_docs timeout wait_for_active_shards scroll require_alias", a.reindexHandler)
	a.route("GET", "/_tasks/{task}", "wait_for_completion", a.getTask)
	a.route("GET", "/_tasks", "actions detailed group_by nodes parent_task_id wait_for_completion", a.listTasks)
	a.route("POST", "/_tasks/{task}/_cancel", "actions nodes parent_task_id wait_for_completion", a.cancelTask)

	// search (es_search.go)
	sp := "allow_partial_search_results analyzer analyze_wildcard batched_reduce_size ccs_minimize_roundtrips default_operator df docvalue_fields explain from ignore_throttled include_named_queries_score lenient max_concurrent_shard_requests pre_filter_shard_size preference q request_cache rest_total_hits_as_int routing scroll search_type seq_no_primary_term size sort _source _source_includes _source_excludes stats stored_fields suggest_field suggest_mode suggest_size suggest_text terminate_after track_scores track_total_hits typed_keys version force_synthetic_source " + resolveParams
	a.route("GET,POST", "/_search", sp, a.search)
	a.route("GET,POST", "/{index}/_search", sp, a.search)
	a.route("GET,POST", "/_count", "q df analyzer default_operator lenient min_score terminate_after routing preference "+resolveParams, a.count)
	a.route("GET,POST", "/{index}/_count", "q df analyzer default_operator lenient min_score terminate_after routing preference "+resolveParams, a.count)
	msp := "max_concurrent_searches max_concurrent_shard_requests pre_filter_shard_size rest_total_hits_as_int search_type typed_keys ccs_minimize_roundtrips " + resolveParams
	a.route("GET,POST", "/_msearch", msp, a.msearch)
	a.route("GET,POST", "/{index}/_msearch", msp, a.msearch)
	a.route("POST", "/{index}/_pit", "keep_alive preference routing allow_partial_search_results max_concurrent_shard_requests "+resolveParams, a.openPIT)
	a.route("DELETE", "/_pit", "", a.closePIT)
	a.route("GET,POST", "/_search/scroll", "scroll scroll_id rest_total_hits_as_int", a.scrollNext)
	a.route("GET,POST", "/_search/scroll/{id}", "scroll rest_total_hits_as_int", a.scrollNext)
	a.route("DELETE", "/_search/scroll", "", a.clearScroll)
	a.route("DELETE", "/_search/scroll/{id}", "", a.clearScroll)
	a.route("GET,POST", "/{index}/_field_caps", "fields include_unmapped include_empty_fields filters types "+resolveParams, a.fieldCaps)
	a.route("GET,POST", "/_field_caps", "fields include_unmapped include_empty_fields filters types "+resolveParams, a.fieldCaps)
	a.route("GET,POST", "/{index}/_terms_enum", "", a.termsEnum)
	asp := sp + " wait_for_completion_timeout keep_alive keep_on_completion return_intermediate_results"
	a.route("POST", "/_async_search", asp, a.asyncSubmit)
	a.route("POST", "/{index}/_async_search", asp, a.asyncSubmit)
	a.route("GET", "/_async_search/{id}", "wait_for_completion_timeout keep_alive typed_keys return_intermediate_results rest_total_hits_as_int", a.asyncGet)
	a.route("GET", "/_async_search/status/{id}", "keep_alive", a.asyncStatus)
	a.route("DELETE", "/_async_search/{id}", "", a.asyncDelete)

	// features Brief does not offer, answered the way an ES without them
	// (or with them unused) would
	// wired streams: Brief keeps only the enabled flag of each root stream
	a.route("GET", "/_streams/status", "", func(q *esReq) error {
		out := map[string]any{}
		for _, s := range esRootStreams {
			b, _, err := a.esGetRaw(q.ctx, "streams/"+s)
			if err != nil {
				return err
			}
			out[s] = map[string]any{"enabled": b != nil}
		}
		return q.ok(out)
	})
	for _, op := range []string{"_enable", "_disable"} {
		on := op == "_enable"
		a.route("POST", "/_streams/{name}/"+op, "timeout master_timeout", func(q *esReq) error {
			name := q.vars["name"]
			if !slices.Contains(esRootStreams, name) {
				return esErr(400, "illegal_argument_exception", "unknown root stream [%s]", name)
			}
			if err := a.esUpdate(q.ctx, "streams/"+name, func([]byte) ([]byte, error) {
				if on {
					return []byte(`{"enabled":true}`), nil
				}
				return nil, nil
			}); err != nil {
				return err
			}
			return q.ack()
		})
	}
	// ES|QL views: stored; Brief does not run ES|QL
	a.route("PUT", "/_query/view/{name}", "", func(q *esReq) error {
		body, err := q.bodyMap()
		if err != nil {
			return err
		}
		if _, ok := body["query"].(string); !ok {
			return esErr(400, "action_request_validation_exception", "Validation Failed: 1: query is missing;")
		}
		b, _ := json.Marshal(body)
		if err := a.esUpdate(q.ctx, "esql_view/"+q.vars["name"], func([]byte) ([]byte, error) { return b, nil }); err != nil {
			return err
		}
		return q.ack()
	})
	a.route("DELETE", "/_query/view/{name}", "", func(q *esReq) error {
		if err := a.esUpdate(q.ctx, "esql_view/"+q.vars["name"], func([]byte) ([]byte, error) { return nil, nil }); err != nil {
			return err
		}
		return q.ack()
	})
	a.route("GET", "/_inference", "", func(q *esReq) error { return q.ok(map[string]any{"endpoints": []any{}}) })
	a.route("GET", "/_inference/{id}", "", func(q *esReq) error { return q.ok(map[string]any{"endpoints": []any{}}) })
	a.route("GET", "/_ml/anomaly_detectors/{id}", "allow_no_match", func(q *esReq) error { return q.ok(map[string]any{"count": 0, "jobs": []any{}}) })
	a.route("POST", "/_monitoring/bulk", "system_id system_api_version interval", func(q *esReq) error {
		return q.ok(map[string]any{"took": 0, "ignored": true, "errors": false})
	})
	a.route("GET", "/_ilm/status", "", func(q *esReq) error { return q.ok(map[string]any{"operation_mode": "RUNNING"}) })
	a.route("GET", "/_features", "", func(q *esReq) error { return q.ok(map[string]any{"features": []any{}}) })
	for _, h := range esRouteHooks {
		h(a)
	}
}

// ---------------- T0 ----------------

func (a *esAPI) clusterUUID() string { return esNodeID("cluster:" + a.cfg.ClusterName) }

func (a *esAPI) root(q *esReq) error {
	if q.os {
		return a.osRoot(q)
	}
	return q.ok(map[string]any{
		"name":         a.n.ID(),
		"cluster_name": a.cfg.ClusterName,
		"cluster_uuid": a.clusterUUID(),
		"version": map[string]any{
			"number": a.cfg.Version, "build_flavor": "default", "build_type": "tar",
			"build_hash": "0000000000000000000000000000000000000000", "build_date": "2026-12-01T00:00:00.000Z",
			"build_snapshot": false, "lucene_version": "10.2.0",
			"minimum_wire_compatibility_version": "8.19.0", "minimum_index_compatibility_version": "8.0.0",
		},
		"tagline": "You Know, for Search",
	})
}

func hostIP(addr string) (string, string) {
	if addr == "" {
		return "127.0.0.1", "127.0.0.1:9200"
	}
	h, _, err := net.SplitHostPort(addr)
	if err != nil || h == "" {
		h = "127.0.0.1"
	}
	return h, addr
}

func (a *esAPI) liveNodes(ctx context.Context) []NodeInfo {
	st := a.n.Status(ctx)
	live := map[string]bool{}
	for _, id := range st.Live {
		live[id] = true
	}
	var out []NodeInfo
	for _, ni := range st.Nodes {
		if live[ni.ID] {
			out = append(out, ni)
		}
	}
	if len(out) == 0 {
		out = append(out, a.n.cfg.Info)
	}
	return out
}

func (a *esAPI) nodeObj(ni NodeInfo) map[string]any {
	ip, pub := hostIP(ni.HTTP)
	return map[string]any{
		"name": ni.ID, "transport_address": ni.Addr, "host": ip, "ip": ip, "version": a.cfg.Version,
		"build_flavor": "default", "build_type": "tar", "build_hash": "0000000000000000000000000000000000000000",
		"roles":      []string{"data", "ingest", "master"},
		"attributes": map[string]any{"domain": ni.Domain},
		"http":       map[string]any{"publish_address": pub, "bound_address": []string{pub}},
		"settings":   map[string]any{"node": map[string]any{"name": ni.ID}},
		"os":         map[string]any{"name": "Linux", "available_processors": 1},
		"process":    map[string]any{"id": 1},
		"jvm":        map[string]any{"version": "21", "mem": map[string]any{"heap_max_in_bytes": 1 << 30}},
		"plugins":    []any{}, "modules": []any{},
		"ingest": map[string]any{"processors": []any{}},
	}
}

func (a *esAPI) nodes(q *esReq) error {
	if q.os {
		return a.osNodes(q)
	}
	nodes := map[string]any{}
	for _, ni := range a.liveNodes(q.ctx) {
		nodes[esNodeID(ni.ID)] = a.nodeObj(ni)
	}
	return q.ok(map[string]any{"_nodes": map[string]any{"total": len(nodes), "successful": len(nodes), "failed": 0},
		"cluster_name": a.cfg.ClusterName, "nodes": nodes})
}

func (a *esAPI) nodeStats(q *esReq) error {
	nodes := map[string]any{}
	for _, ni := range a.liveNodes(q.ctx) {
		ip, _ := hostIP(ni.HTTP)
		roles := []string{"data", "ingest", "master"}
		if q.os {
			ip, _ = osHostAddr(ni.HTTP)
			roles = osRoles
		}
		nodes[esNodeID(ni.ID)] = map[string]any{
			"timestamp": time.Now().UnixMilli(), "name": ni.ID, "host": ip, "ip": ip, "transport_address": ni.Addr,
			"roles": roles,
			"os":    map[string]any{"timestamp": time.Now().UnixMilli(), "cpu": map[string]any{"percent": 0}},
			"jvm":   map[string]any{"mem": map[string]any{"heap_used_percent": 0, "heap_used_in_bytes": 0, "heap_max_in_bytes": 1 << 30}},
			"fs":    map[string]any{"total": map[string]any{"total_in_bytes": 0, "free_in_bytes": 0, "available_in_bytes": 0}},
		}
	}
	return q.ok(map[string]any{"_nodes": map[string]any{"total": len(nodes), "successful": len(nodes), "failed": 0},
		"cluster_name": a.cfg.ClusterName, "nodes": nodes})
}

func (a *esAPI) nodeUsage(q *esReq) error {
	nodes := map[string]any{}
	for _, ni := range a.liveNodes(q.ctx) {
		nodes[esNodeID(ni.ID)] = map[string]any{"timestamp": time.Now().UnixMilli(), "since": time.Now().UnixMilli(),
			"rest_actions": map[string]any{}, "aggregations": map[string]any{}}
	}
	return q.ok(map[string]any{"_nodes": map[string]any{"total": len(nodes), "successful": len(nodes), "failed": 0},
		"cluster_name": a.cfg.ClusterName, "nodes": nodes})
}

// xpack advertises only what Brief implements: a basic license, security
// off, and every license-gated feature Brief lacks disabled, so
// Elasticsearch clients skip those APIs. (OpenSearch has no _xpack; the
// route is served in both dialects, OPENSEARCH_DASH_SPEC §0.2.)
func (a *esAPI) xpack(q *esReq) error {
	f := func(av, en bool) map[string]any { return map[string]any{"available": av, "enabled": en} }
	return q.ok(map[string]any{
		"build":   map[string]any{"hash": "0000000000000000000000000000000000000000", "date": "2026-12-01T00:00:00.000Z"},
		"license": map[string]any{"uid": a.clusterUUID(), "type": "basic", "mode": "basic", "status": "active"},
		"features": map[string]any{
			"security": f(true, false), "ml": f(false, false), "watcher": f(false, false), "graph": f(false, false),
			"monitoring": f(true, true), "rollup": f(true, true), "transform": f(true, false), "ilm": f(true, true),
			"slm": f(true, false), "data_streams": f(true, true), "searchable_snapshots": f(false, false),
			"enrich": f(true, false), "eql": f(true, false), "esql": f(true, false), "sql": f(true, false),
			"spatial": f(true, true), "voting_only": f(true, true), "ccr": f(false, false), "logstash": f(false, false),
			"aggregate_metric": f(true, true), "analytics": f(true, true), "frozen_indices": f(true, true),
			"archive": f(false, false), "enterprise_search": f(false, false), "universal_profiling": f(false, false),
			"data_tiers": f(true, true), "ilm_cloud": f(false, false),
		},
		"tagline": "You know, for X",
	})
}

func (a *esAPI) xpackUsage(q *esReq) error {
	return q.ok(map[string]any{"security": map[string]any{"available": true, "enabled": false}})
}

func (a *esAPI) license(q *esReq) error {
	return q.ok(map[string]any{"license": map[string]any{
		"status": "active", "uid": a.clusterUUID(), "type": "basic", "issue_date": "2026-01-01T00:00:00.000Z",
		"issue_date_in_millis": 1767225600000, "max_nodes": 1000, "max_resource_units": nil,
		"issued_to": a.cfg.ClusterName, "issuer": "elasticsearch", "start_date_in_millis": -1,
	}})
}

type clusterSettingsRec struct {
	Persistent map[string]string `json:"persistent"`
	Transient  map[string]string `json:"transient"`
}

func (a *esAPI) loadClusterSettings(ctx context.Context) (*clusterSettingsRec, error) {
	b, _, err := a.esGetRaw(ctx, "cluster/settings")
	if err != nil {
		return nil, err
	}
	r := &clusterSettingsRec{Persistent: map[string]string{}, Transient: map[string]string{}}
	if b != nil {
		json.Unmarshal(b, r)
	}
	return r, nil
}

func (a *esAPI) clusterSettings(q *esReq) error {
	r, err := a.loadClusterSettings(q.ctx)
	if err != nil {
		return err
	}
	flat := q.boolParam("flat_settings", false)
	shape := func(m map[string]string) any {
		if flat {
			return m
		}
		return nestSettings(m)
	}
	out := map[string]any{"persistent": shape(r.Persistent), "transient": shape(r.Transient)}
	if q.boolParam("include_defaults", false) {
		out["defaults"] = shape(map[string]string{"action.auto_create_index": "true", "action.destructive_requires_name": "true",
			"cluster.routing.allocation.enable": "all", "cluster.name": a.cfg.ClusterName,
			"cluster.max_shards_per_node": "1000", "search.max_buckets": strconv.Itoa(esDefaultMaxBuckets), "http.max_content_length": "100mb"})
	}
	return q.ok(out)
}

func (a *esAPI) putClusterSettings(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	flatOf := func(v any) map[string]string {
		m, _ := v.(map[string]any)
		out := map[string]string{}
		var walk func(p string, v any)
		walk = func(p string, v any) {
			if mm, ok := v.(map[string]any); ok {
				for k, c := range mm {
					np := k
					if p != "" {
						np = p + "." + k
					}
					walk(np, c)
				}
				return
			}
			out[p] = scalarString(v)
		}
		walk("", m)
		return out
	}
	echo := func(v any) map[string]string { // what the response repeats: the request's settings, resets left out
		m := flatOf(v)
		for k, s := range m {
			if s == "" {
				delete(m, k)
			}
		}
		return m
	}
	err = a.esUpdate(q.ctx, "cluster/settings", func(cur []byte) ([]byte, error) {
		r := &clusterSettingsRec{Persistent: map[string]string{}, Transient: map[string]string{}}
		if cur != nil {
			json.Unmarshal(cur, r)
		}
		for k, v := range flatOf(body["persistent"]) {
			if v == "" {
				delete(r.Persistent, k)
			} else {
				r.Persistent[k] = v
			}
		}
		for k, v := range flatOf(body["transient"]) {
			if v == "" {
				delete(r.Transient, k)
			} else {
				r.Transient[k] = v
			}
		}
		return json.Marshal(r)
	})
	if err != nil {
		return err
	}
	return q.ok(map[string]any{"acknowledged": true, "persistent": nestSettings(echo(body["persistent"])), "transient": nestSettings(echo(body["transient"]))})
}

// health maps replication state to ES colors: green = every shard has its
// whole copyset in sync; yellow = every shard has a live primary; red
// otherwise (OPENSEARCH_DASH_SPEC §2.4).
func (a *esAPI) healthOf(ctx context.Context, only map[string]bool) map[string]any {
	st := a.n.Status(ctx)
	live := map[string]bool{}
	for _, id := range st.Live {
		live[id] = true
	}
	v := a.n.curView()
	if fresh, err := loadView(ctx, a.n.cfg.CP); err == nil {
		v = fresh
	}
	rank := map[string]int{"green": 0, "yellow": 1, "red": 2}
	color := "green"
	worse := func(c string) {
		if rank[c] > rank[color] {
			color = c
		}
	}
	primaries, active, unassigned, initializing := 0, 0, 0, 0
	indices := map[string]any{}
	for name, meta := range v.catalog {
		if meta.State == IndexDeleting || only != nil && !only[name] {
			continue
		}
		ic := "green"
		if meta.State != IndexReady {
			ic = "red"
			unassigned += meta.Shards
		} else {
			for s := 0; s < meta.Shards; s++ {
				cs, cfg := v.shardCfg(ShardKey{name, s})
				switch {
				case cfg == nil || !live[cfg.Primary]:
					ic = "red"
					unassigned++
				default:
					primaries++
					n := 0
					for _, m := range cfg.InSync {
						if live[m] {
							n++
						}
					}
					active += n
					if cs != nil && n < len(cs.Members) {
						if ic == "green" {
							ic = "yellow"
						}
						initializing += len(cs.Members) - n
					}
				}
			}
		}
		if rank[ic] > rank["green"] {
			worse(ic)
		}
		indices[name] = map[string]any{"status": ic, "number_of_shards": meta.Shards, "number_of_replicas": max(meta.Replicas-1, 0)}
	}
	if only != nil {
		for name := range only {
			if v.catalog[name] == nil {
				worse("red")
			}
		}
	}
	pct := 100.0
	if total := active + unassigned + initializing; total > 0 {
		pct = 100 * float64(active) / float64(total)
	}
	return map[string]any{
		"cluster_name": a.cfg.ClusterName, "status": color, "timed_out": false,
		"number_of_nodes": len(st.Live), "number_of_data_nodes": len(st.Live),
		"active_primary_shards": primaries, "active_shards": active, "relocating_shards": 0,
		"initializing_shards": initializing, "unassigned_shards": unassigned, "unassigned_primary_shards": 0,
		"delayed_unassigned_shards": 0, "number_of_pending_tasks": 0, "number_of_in_flight_fetch": 0,
		"task_max_waiting_in_queue_millis": 0, "active_shards_percent_as_number": pct,
		"indices": indices,
	}
}

func (a *esAPI) health(q *esReq) error {
	timeout, err := q.durParam("timeout", 30*time.Second)
	if err != nil {
		return err
	}
	want := q.param("wait_for_status")
	rank := map[string]int{"green": 0, "yellow": 1, "red": 2}
	if _, ok := rank[want]; want != "" && !ok {
		return esErr(400, "illegal_argument_exception", "unknown cluster health status [%s]", want)
	}
	deadline := time.Now().Add(timeout)
	for {
		var only map[string]bool
		if expr := q.vars["index"]; expr != "" {
			st, err := a.state(q.ctx)
			if err != nil {
				return err
			}
			names, err := st.resolve(expr, resolveOpts{open: true, hidden: true, ignoreUnavailable: true, allowNoIndices: true})
			if err != nil {
				return err
			}
			only = map[string]bool{}
			for _, n := range names {
				only[n] = true
			}
			if len(names) == 0 && !strings.Contains(expr, "*") {
				only[expr] = true // missing: red until it exists
			}
		}
		h := a.healthOf(q.ctx, only)
		if q.param("level") != "indices" && q.param("level") != "shards" {
			delete(h, "indices")
		}
		var out any = h
		if q.os {
			out = osHealth(h)
		}
		if want == "" || rank[h["status"].(string)] <= rank[want] {
			return q.ok(out)
		}
		if time.Now().After(deadline) {
			h["timed_out"] = true
			if q.os {
				out = osHealth(h)
			}
			return q.json(408, out)
		}
		select {
		case <-q.ctx.Done():
			return q.ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (a *esAPI) allocExplain(q *esReq) error {
	body, _ := q.bodyMap()
	idx := q.param("index")
	if s, ok := body["index"].(string); ok {
		idx = s
	}
	return q.ok(map[string]any{"index": idx, "shard": 0, "primary": true, "current_state": "started",
		"can_allocate": "yes", "allocate_explanation": "Brief places whole shards on copysets; see GET /_cat/shards"})
}

func (a *esAPI) clusterStats(q *esReq) error {
	h := a.healthOf(q.ctx, nil)
	v := a.n.curView()
	version := a.cfg.Version
	if q.os {
		version = OSVersion
	}
	return q.ok(map[string]any{"cluster_name": a.cfg.ClusterName, "cluster_uuid": a.clusterUUID(), "status": h["status"],
		"timestamp": time.Now().UnixMilli(),
		"indices":   map[string]any{"count": len(v.catalog), "docs": map[string]any{"count": 0}, "shards": map[string]any{"total": h["active_shards"]}},
		"nodes":     map[string]any{"count": map[string]any{"total": h["number_of_nodes"]}, "versions": []string{version}}})
}

func (a *esAPI) clusterState(q *esReq) error {
	return q.ok(map[string]any{"cluster_name": a.cfg.ClusterName, "cluster_uuid": a.clusterUUID(),
		"master_node": esNodeID(a.n.ID()), "metadata": map[string]any{"cluster_uuid": a.clusterUUID()}})
}

// ---------------- _cat ----------------

func (q *esReq) cat(rows []map[string]any, cols []string) error {
	if q.os {
		return q.osCatRows(rows, osPlainCols(cols))
	}
	if q.param("format") == "json" {
		return q.ok(rows)
	}
	var sb strings.Builder
	if q.boolParam("v", false) {
		sb.WriteString(strings.Join(cols, " ") + "\n")
	}
	for _, r := range rows {
		var parts []string
		for _, c := range cols {
			parts = append(parts, fmt.Sprint(r[c]))
		}
		sb.WriteString(strings.Join(parts, " ") + "\n")
	}
	q.w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	q.w.WriteHeader(200)
	_, err := q.w.Write([]byte(sb.String()))
	return err
}

func (a *esAPI) catIndices(q *esReq) error {
	if q.os {
		return a.osCatIndices(q) // os_list.go
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	o := q.resolveOpts(false, true)
	names, err := st.resolve(q.vars["index"], o)
	if err != nil {
		return err
	}
	h := a.healthOf(q.ctx, nil)["indices"].(map[string]any)
	var rows []map[string]any
	for _, n := range names {
		m := st.indices[n]
		color := "green"
		if hi, ok := h[n].(map[string]any); ok {
			color = hi["status"].(string)
		}
		rows = append(rows, map[string]any{"health": color, "status": "open", "index": n, "uuid": m.UUID,
			"pri": strconv.Itoa(m.Shards), "rep": "1", "docs.count": "0", "docs.deleted": "0", "store.size": "0b", "pri.store.size": "0b"})
	}
	return q.cat(rows, []string{"health", "status", "index", "uuid", "pri", "rep", "docs.count", "docs.deleted", "store.size", "pri.store.size"})
}

func (a *esAPI) catAliases(q *esReq) error {
	set, _, err := a.loadAliases(q.ctx)
	if err != nil {
		return err
	}
	var pats []string // _cat/aliases/{name}: comma-separated globs
	if n := q.vars["name"]; n != "" {
		pats = strings.Split(n, ",")
	}
	var rows []map[string]any
	for _, al := range sortedKeys(set) {
		if pats != nil && !matchAny(pats, al) {
			continue
		}
		for _, idx := range sortedKeys(set[al]) {
			w := "-"
			if set[al][idx]["is_write_index"] == true {
				w = "true"
			}
			rows = append(rows, map[string]any{"alias": al, "index": idx, "filter": "-", "routing.index": "-", "routing.search": "-", "is_write_index": w})
		}
	}
	return q.cat(rows, []string{"alias", "index", "filter", "routing.index", "routing.search", "is_write_index"})
}

func (a *esAPI) catHealth(q *esReq) error {
	if q.os {
		return a.osCatHealth(q)
	}
	h := a.healthOf(q.ctx, nil)
	return q.cat([]map[string]any{{"epoch": time.Now().Unix(), "cluster": a.cfg.ClusterName, "status": h["status"],
		"node.total": h["number_of_nodes"], "shards": h["active_shards"], "pri": h["active_primary_shards"]}},
		[]string{"epoch", "cluster", "status", "node.total", "shards", "pri"})
}

func (a *esAPI) catNodes(q *esReq) error {
	if q.os {
		return a.osCatNodes(q)
	}
	var rows []map[string]any
	for _, ni := range a.liveNodes(q.ctx) {
		ip, _ := hostIP(ni.HTTP)
		rows = append(rows, map[string]any{"ip": ip, "name": ni.ID, "id": esNodeID(ni.ID), "node.role": "dim", "master": "-"})
	}
	return q.cat(rows, []string{"ip", "name", "id", "node.role", "master"})
}

func (a *esAPI) catShards(q *esReq) error {
	if q.os {
		return a.osCatShards(q) // os_list.go
	}
	v := a.n.curView()
	var rows []map[string]any
	for _, name := range sortedKeys(v.catalog) {
		m := v.catalog[name]
		for s := 0; s < m.Shards; s++ {
			_, cfg := v.shardCfg(ShardKey{name, s})
			if cfg == nil {
				rows = append(rows, map[string]any{"index": name, "shard": s, "prirep": "p", "state": "UNASSIGNED", "node": ""})
				continue
			}
			for _, r := range cfg.InSync {
				pr := "r"
				if r == cfg.Primary {
					pr = "p"
				}
				rows = append(rows, map[string]any{"index": name, "shard": s, "prirep": pr, "state": "STARTED", "node": r})
			}
		}
	}
	return q.cat(rows, []string{"index", "shard", "prirep", "state", "node"})
}

// ---------------- indices ----------------

func (a *esAPI) putIndex(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	name := q.vars["index"]
	def := &esIndexDef{Mappings: map[string]any{}, Settings: map[string]string{}}
	tpl, _, err := a.matchTemplate(q.ctx, name)
	if err != nil {
		return err
	}
	var aliases map[string]any
	if tpl != nil && tpl["data_stream"] == nil {
		def.Mappings, _ = tpl["mappings"].(map[string]any)
		if s, ok := tpl["settings"].(map[string]any); ok {
			def.Settings = flattenSettings(s)
		}
		aliases, _ = tpl["aliases"].(map[string]any)
	}
	if def.Mappings == nil {
		def.Mappings = map[string]any{}
	}
	if aliases == nil {
		aliases = map[string]any{}
	}
	if m, ok := body["mappings"].(map[string]any); ok {
		if def.Mappings, err = mergeMappings(def.Mappings, m, false); err != nil {
			return err
		}
	}
	if s, ok := body["settings"].(map[string]any); ok {
		for k, v := range flattenSettings(s) {
			def.Settings[k] = v
		}
	}
	if al, ok := body["aliases"].(map[string]any); ok {
		for k, v := range al {
			aliases[k] = v
		}
	}
	for k := range body {
		switch k {
		case "mappings", "settings", "aliases":
		default:
			return esErr(400, "parsing_exception", "unknown key [%s] for create index", k)
		}
	}
	if err := a.createIndex(q.ctx, name, def, aliases); err != nil {
		return err
	}
	return q.ok(map[string]any{"acknowledged": true, "shards_acknowledged": true, "index": name})
}

// indexSettingsOut renders an index's settings as GET returns them:
// strings, nested unless flat_settings.
func indexSettingsOut(m *IndexMeta, d *esIndexDef, flat, os bool) any {
	s := map[string]string{}
	for k, v := range d.Settings {
		s[k] = v
	}
	s["index.number_of_shards"] = strconv.Itoa(m.Shards)
	if s["index.number_of_replicas"] == "" {
		s["index.number_of_replicas"] = "1"
	}
	s["index.uuid"] = m.UUID
	s["index.provided_name"] = m.Name
	s["index.creation_date"] = strconv.FormatInt(m.Created.UnixMilli(), 10)
	s["index.version.created"] = "9009000"
	if os {
		osIndexSettings(s)
	}
	if flat {
		return s
	}
	return nestSettings(s)
}

func (a *esAPI) aliasesOf(st *esState, index string) map[string]any {
	out := map[string]any{}
	for al, idx := range st.aliases {
		if props, ok := idx[index]; ok {
			out[al] = props
		}
	}
	return out
}

func (a *esAPI) getIndex(q *esReq) error {
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, true))
	if err != nil {
		return err
	}
	features := map[string]bool{"aliases": true, "mappings": true, "settings": true}
	if f := q.param("features"); f != "" {
		features = map[string]bool{}
		for _, x := range strings.Split(f, ",") {
			features[x] = true
		}
	}
	out := map[string]any{}
	for _, n := range names {
		m, d := st.indices[n], st.defs[n]
		e := map[string]any{}
		if features["aliases"] {
			e["aliases"] = a.aliasesOf(st, n)
		}
		if features["mappings"] {
			e["mappings"] = canonicalMappings(d.Mappings)
		}
		if features["settings"] {
			e["settings"] = map[string]any{"index": indexSettingsOut(m, d, false, q.os).(map[string]any)["index"]}
			if q.boolParam("flat_settings", false) {
				e["settings"] = indexSettingsOut(m, d, true, q.os)
			}
		}
		if d.DataStream != "" {
			e["data_stream"] = d.DataStream
		}
		out[n] = e
	}
	return q.ok(out)
}

func (a *esAPI) deleteIndex(q *esReq) error {
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	expr := q.vars["index"]
	if expr == "_all" || expr == "*" {
		return esErr(400, "illegal_argument_exception", "Wildcard expressions or all indices are not allowed")
	}
	o := q.resolveOpts(false, true)
	for _, part := range strings.Split(expr, ",") {
		if st.aliases[part] != nil {
			return esErr(400, "illegal_argument_exception", "The provided expression [%s] matches an alias, specify the corresponding concrete indices instead.", part)
		}
	}
	names, err := st.resolve(expr, o)
	if err != nil {
		return err
	}
	for _, n := range names {
		for sn, ds := range st.streams {
			if len(ds.Indices) > 0 && ds.Indices[len(ds.Indices)-1] == n {
				return esErr(400, "illegal_argument_exception", "index [%s] is the write index for data stream [%s] and cannot be deleted", n, sn)
			}
		}
	}
	for _, n := range names {
		if err := a.deleteIndexES(q.ctx, n); err != nil {
			return err
		}
	}
	return q.ack()
}

func (a *esAPI) refresh(q *esReq) error {
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, true))
	if err != nil {
		return err
	}
	n := 0
	for _, x := range names {
		n += st.indices[x].Shards
	}
	// Every acknowledged write is already visible to the scan executor
	// (DETAILED_DESIGN §20.5): refresh has nothing to wait for.
	return q.ok(map[string]any{"_shards": map[string]any{"total": n, "successful": n, "failed": 0}})
}

func (a *esAPI) getMapping(q *esReq) error {
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, true))
	if err != nil {
		return err
	}
	out := map[string]any{}
	for _, n := range names {
		out[n] = map[string]any{"mappings": canonicalMappings(st.defs[n].Mappings)}
	}
	return q.ok(out)
}

func (a *esAPI) getFieldMapping(q *esReq) error {
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, true))
	if err != nil {
		return err
	}
	pats := strings.Split(q.vars["fields"], ",")
	out := map[string]any{}
	for _, n := range names {
		fm := map[string]any{}
		for p, f := range esFieldTable(st.defs[n].Mappings) {
			for _, pat := range pats {
				if esGlob(pat, p) {
					leaf := p[strings.LastIndex(p, ".")+1:]
					fm[p] = map[string]any{"full_name": p, "mapping": map[string]any{leaf: f.Raw}}
				}
			}
		}
		out[n] = map[string]any{"mappings": fm}
	}
	return q.ok(out)
}

func (a *esAPI) putMapping(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, false))
	if err != nil {
		return err
	}
	for _, n := range names {
		err := a.updateIndexDef(q.ctx, n, func(d *esIndexDef) error {
			if err := knnPrepareMappingUpdate(d, body); err != nil { // os_knn.go
				return err
			}
			m, err := mergeMappings(d.Mappings, body, true)
			if err != nil {
				return err
			}
			if e := checkAnalyzers(m); e != nil { // es_analyzer.go
				return e
			}
			if limit := d.Settings["index.mapping.total_fields.limit"]; limit != "" {
				if l, err := strconv.Atoi(limit); err == nil && len(esFieldTable(m)) > l {
					return esErr(400, "illegal_argument_exception", "Limit of total fields [%d] has been exceeded", l)
				}
			}
			d.Mappings = m
			return nil
		})
		if err != nil {
			return err
		}
	}
	return q.ack()
}

func (a *esAPI) getSettings(q *esReq) error {
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, true))
	if err != nil {
		return err
	}
	flat := q.boolParam("flat_settings", false)
	out := map[string]any{}
	for _, n := range names {
		s := indexSettingsOut(st.indices[n], st.defs[n], true, q.os).(map[string]string)
		if pat := q.vars["name"]; pat != "" {
			for k := range s {
				keep := false
				for _, p := range strings.Split(pat, ",") {
					if esGlob(p, k) || esGlob("index."+p, k) {
						keep = true
					}
				}
				if !keep {
					delete(s, k)
				}
			}
		}
		var shaped any = s
		if !flat {
			shaped = nestSettings(s)
		}
		e := map[string]any{"settings": shaped}
		if q.boolParam("include_defaults", false) {
			e["defaults"] = map[string]any{}
		}
		out[n] = e
	}
	return q.ok(out)
}

func (a *esAPI) putSettings(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	if s, ok := body["settings"].(map[string]any); ok && len(body) == 1 {
		body = s
	}
	flat := flattenSettings(body)
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, false))
	if err != nil {
		return err
	}
	for k := range flat {
		switch k {
		case "index.number_of_shards", "index.uuid", "index.creation_date", "index.provided_name":
			return esErr(400, "illegal_argument_exception", "final %s setting [%s], not updateable", q.vars["index"], k)
		}
	}
	if e := checkTranslogSettings(flat); e != nil {
		return e
	}
	for _, n := range names {
		if e := knnCheckSettingsUpdate(n, st.indices[n].UUID, flat); e != nil { // os_knn.go
			return e
		}
	}
	for _, n := range names {
		if err := a.setSettings(q.ctx, n, flat); err != nil {
			return err
		}
	}
	return q.ack()
}

// checkTranslogSettings validates index.translog.durability (request or
// async, any case) and index.translog.sync_interval (>= 100ms) with
// OpenSearch 3.10.1's errors. Brief applies them (IndexMeta.SyncPolicy).
func checkTranslogSettings(flat map[string]string) error {
	if v, ok := flat["index.translog.durability"]; ok && v != "" {
		switch strings.ToUpper(v) {
		case "REQUEST", "ASYNC":
		default:
			return esErr(400, "illegal_argument_exception", "No enum constant org.opensearch.index.translog.Translog.Durability.%s", strings.ToUpper(v))
		}
	}
	if v, ok := flat["index.translog.sync_interval"]; ok && v != "" {
		d, err := parseESDuration(v)
		if err != nil {
			return esErr(400, "illegal_argument_exception", "failed to parse setting [index.translog.sync_interval] with value [%s] as a time value: unit is missing or unrecognized", v)
		}
		if d < 100*time.Millisecond {
			return esErr(400, "illegal_argument_exception", "failed to parse value [%s] for setting [index.translog.sync_interval], must be >= [100ms]", v)
		}
	}
	return nil
}

// setSettings updates an index's settings; a change of the write block
// goes through the linearized protocol (DETAILED_DESIGN §20.6).
func (a *esAPI) setSettings(ctx context.Context, name string, flat map[string]string) error {
	var blockTo *bool
	for _, k := range []string{"index.blocks.write", "index.blocks.read_only", "index.blocks.read_only_allow_delete"} {
		if v, ok := flat[k]; ok {
			b := v == "true"
			if blockTo == nil || b {
				blockTo = &b
			}
		}
	}
	err := a.updateIndexDef(ctx, name, func(d *esIndexDef) error {
		for k, v := range flat {
			if v == "" {
				delete(d.Settings, k)
			} else {
				d.Settings[k] = v
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if blockTo != nil {
		var cur IndexMeta
		if _, err := GetRecord(ctx, a.n.cfg.CP, TableCatalog, name, &cur); err != nil {
			return err
		}
		return a.n.SetWriteBlock(ctx, name, esDef(&cur).blocked())
	}
	return nil
}

func (a *esAPI) addBlock(q *esReq) error {
	block := q.vars["block"]
	key := map[string]string{"write": "index.blocks.write", "read_only": "index.blocks.read_only",
		"read_only_allow_delete": "index.blocks.read_only_allow_delete", "read": "index.blocks.read", "metadata": "index.blocks.metadata"}[block]
	if key == "" {
		return esErr(400, "illegal_argument_exception", "No enum constant for block [%s]", block)
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, false))
	if err != nil {
		return err
	}
	var res []any
	for _, n := range names {
		if err := a.setSettings(q.ctx, n, map[string]string{key: "true"}); err != nil {
			return err
		}
		res = append(res, map[string]any{"name": n, "blocked": true})
	}
	return q.ok(map[string]any{"acknowledged": true, "shards_acknowledged": true, "indices": res})
}

func (a *esAPI) indexStats(q *esReq) error {
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, true))
	if err != nil {
		return err
	}
	if m := q.vars["metric"]; m != "" {
		for _, x := range strings.Split(m, ",") {
			switch x {
			case "_all", "docs", "store", "indexing", "search", "get", "refresh", "flush", "merge", "segments", "fielddata", "query_cache", "request_cache", "completion", "translog", "warmer", "bulk", "shard_stats", "dense_vector", "sparse_vector", "mappings":
			default:
				return esErr(400, "illegal_argument_exception", "request [%s] contains unrecognized metric: [%s]", q.r.URL.Path, x)
			}
		}
	}
	indices := map[string]any{}
	totalDocs, totalShards := 0, 0
	for _, n := range names {
		cnt, err := a.countDocs(q.ctx, st, n)
		if err != nil {
			return err
		}
		totalDocs += cnt
		totalShards += st.indices[n].Shards
		part := map[string]any{"docs": map[string]any{"count": cnt, "deleted": 0}, "store": map[string]any{"size_in_bytes": 0},
			"indexing": map[string]any{"index_total": 0}, "search": map[string]any{"query_total": 0}}
		indices[n] = map[string]any{"uuid": st.indices[n].UUID, "health": "green", "status": "open", "primaries": part, "total": part}
	}
	all := map[string]any{"docs": map[string]any{"count": totalDocs, "deleted": 0}, "store": map[string]any{"size_in_bytes": 0}}
	return q.ok(map[string]any{"_shards": map[string]any{"total": totalShards, "successful": totalShards, "failed": 0},
		"_all": map[string]any{"primaries": all, "total": all}, "indices": indices})
}

func (a *esAPI) resolveIndex(q *esReq) error {
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	o := q.resolveOpts(false, true)
	idx := []any{}
	als := []any{}
	dss := []any{}
	names, err := st.resolve(q.vars["name"], o)
	if err != nil {
		return err
	}
	for _, n := range names {
		attrs := []string{"open"}
		if st.defs[n].hidden() {
			attrs = append(attrs, "hidden")
		}
		e := map[string]any{"name": n, "attributes": attrs}
		var al []string
		for a2, ix := range st.aliases {
			if ix[n] != nil {
				al = append(al, a2)
			}
		}
		sort.Strings(al)
		if len(al) > 0 {
			e["aliases"] = al
		}
		if ds := st.defs[n].DataStream; ds != "" {
			e["data_stream"] = ds
		}
		idx = append(idx, e)
	}
	for _, part := range strings.Split(q.vars["name"], ",") {
		for al, ix := range st.aliases {
			if esGlob(part, al) && (o.hidden || !st.aliasHidden(al)) {
				als = append(als, map[string]any{"name": al, "indices": sortedKeys(ix)})
			}
		}
		for name, ds := range st.streams {
			if esGlob(part, name) && (o.hidden || !ds.Hidden) {
				dss = append(dss, map[string]any{"name": name, "backing_indices": ds.Indices, "timestamp_field": "@timestamp"})
			}
		}
	}
	return q.ok(map[string]any{"indices": idx, "aliases": als, "data_streams": dss})
}

func (a *esAPI) resolveCluster(q *esReq) error {
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, _ := st.resolve(q.vars["name"], resolveOpts{open: true, ignoreUnavailable: true, allowNoIndices: true})
	return q.ok(map[string]any{"(local)": map[string]any{"connected": true, "skip_unavailable": false, "matching_indices": len(names) > 0,
		"version": map[string]any{"number": a.cfg.Version, "build_flavor": "default", "minimum_wire_compatibility_version": "8.19.0", "minimum_index_compatibility_version": "8.0.0"}}})
}

// ---------------- aliases ----------------

func (a *esAPI) postAliases(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	acts, _ := body["actions"].([]any)
	if len(acts) == 0 {
		return esErr(400, "action_request_validation_exception", "Validation Failed: 1: no actions;")
	}
	if err := a.applyAliasActions(q.ctx, acts); err != nil {
		return osAliasErr(q, err)
	}
	if q.os {
		return q.ok(map[string]any{"acknowledged": true}) // OpenSearch has no "errors" here
	}
	return q.ok(map[string]any{"acknowledged": true, "errors": false})
}

func (a *esAPI) getAlias(q *esReq) error {
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	var names []string
	if expr := q.vars["index"]; expr != "" {
		if names, err = st.resolve(expr, q.resolveOpts(false, true)); err != nil {
			return err
		}
	} else {
		names = sortedKeys(st.defs)
	}
	pats := []string{"*"}
	if n := q.vars["name"]; n != "" {
		pats = strings.Split(n, ",")
	}
	out := map[string]any{}
	found := map[string]bool{}
	for _, n := range names {
		als := map[string]any{}
		for al, ix := range st.aliases {
			props, ok := ix[n]
			if !ok {
				continue
			}
			for _, p := range pats {
				if esGlob(p, al) {
					als[al] = props
					found[p] = true
				}
			}
		}
		if len(als) > 0 || q.vars["name"] == "" {
			out[n] = map[string]any{"aliases": als}
		}
	}
	if q.vars["name"] != "" {
		var missing []string
		for _, p := range pats {
			if !found[p] && !strings.Contains(p, "*") {
				missing = append(missing, p)
			}
		}
		if len(missing) > 0 {
			// the non-standard body OpenSearch and ES give this API (OPENSEARCH_DASH_SPEC §3.1 row 6)
			msg := fmt.Sprintf("alias [%s] missing", strings.Join(missing, ","))
			if len(missing) > 1 {
				msg = fmt.Sprintf("aliases [%s] missing", strings.Join(missing, ","))
			}
			if len(out) == 0 {
				return q.json(404, map[string]any{"error": msg, "status": 404})
			}
			out["error"], out["status"] = msg, 404
			return q.json(404, out)
		}
	}
	return q.ok(out)
}

func (a *esAPI) putAlias(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	add := map[string]any{"index": q.vars["index"], "alias": q.vars["name"]}
	for k, v := range body {
		add[k] = v
	}
	if err := a.applyAliasActions(q.ctx, []any{map[string]any{"add": add}}); err != nil {
		return osAliasErr(q, err)
	}
	return q.ack()
}

func (a *esAPI) deleteAlias(q *esReq) error {
	err := a.applyAliasActions(q.ctx, []any{map[string]any{"remove": map[string]any{"index": q.vars["index"], "alias": q.vars["name"], "must_exist": true}}})
	if err != nil {
		return err
	}
	return q.ack()
}

// ---------------- stored resources ----------------

// resource registers PUT/GET/HEAD/DELETE for a stored kind at base, with
// GET listing as {listKey:[{"name":..., itemKey:{...}}]}.
func (a *esAPI) resource(kind, base, listKey, itemKey string) {
	get := func(q *esReq) error {
		all, err := a.esList(q.ctx, kind+"/")
		if err != nil {
			return err
		}
		name := q.vars["name"]
		var items []any
		for _, n := range sortedKeysS(all) {
			if name != "" && !matchAny(strings.Split(name, ","), n) {
				continue
			}
			var v any
			decodeJSONNumber(all[n], &v)
			items = append(items, map[string]any{"name": n, itemKey: v})
		}
		if name != "" && len(items) == 0 && !strings.Contains(name, "*") {
			return esErr(404, "resource_not_found_exception", "%s [%s] not found", strings.ReplaceAll(kind, "_", " "), name)
		}
		if items == nil {
			items = []any{}
		}
		return q.ok(map[string]any{listKey: items})
	}
	put := func(q *esReq) error {
		body, err := q.bodyMap()
		if err != nil {
			return err
		}
		name := q.vars["name"]
		create := q.boolParam("create", false)
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		err = a.esUpdate(q.ctx, kind+"/"+name, func(cur []byte) ([]byte, error) {
			if cur != nil && create {
				return nil, esErr(400, "illegal_argument_exception", "%s [%s] already exists", strings.ReplaceAll(kind, "_", " "), name)
			}
			return b, nil
		})
		if err != nil {
			return err
		}
		return q.ack()
	}
	del := func(q *esReq) error {
		name := q.vars["name"]
		found := false
		err := a.esUpdate(q.ctx, kind+"/"+name, func(cur []byte) ([]byte, error) {
			found = cur != nil
			return nil, nil
		})
		if err != nil {
			return err
		}
		if !found {
			return esErr(404, "resource_not_found_exception", "%s [%s] missing", strings.ReplaceAll(kind, "_", " "), name)
		}
		return q.ack()
	}
	a.route("GET", base, "local flat_settings include_defaults", get)
	a.route("GET", base+"/{name}", "local flat_settings include_defaults", get)
	a.route("PUT,POST", base+"/{name}", "create cause order", put)
	a.route("DELETE", base+"/{name}", "", del)
}

func matchAny(pats []string, s string) bool {
	for _, p := range pats {
		if esGlob(p, s) {
			return true
		}
	}
	return false
}

// esRootStreams are ES 9.5.0's root wired streams (capture).
var esRootStreams = []string{"logs", "logs.ecs", "logs.otel"}

func (a *esAPI) simulateTemplate(q *esReq) error {
	var t map[string]any
	if name := q.vars["name"]; name != "" && len(bytes.TrimSpace(q.body)) == 0 {
		b, _, err := a.esGetRaw(q.ctx, "index_template/"+name)
		if err != nil {
			return err
		}
		if b == nil {
			return esErr(404, "resource_not_found_exception", "unable to simulate template [%s] that does not exist", name)
		}
		decodeJSONNumber(b, &t)
	} else {
		var err error
		if t, err = q.bodyMap(); err != nil {
			return err
		}
	}
	resolved, err := a.composeTemplate(q.ctx, t)
	if err != nil {
		return err
	}
	return q.ok(map[string]any{"template": simulatedTemplate(resolved, t["data_stream"] != nil), "overlapping": []any{}})
}

func flattenAny(v any) map[string]string {
	m, _ := v.(map[string]any)
	out := map[string]string{}
	for k, x := range m {
		out[k] = scalarString(x)
	}
	return out
}

func (a *esAPI) simulateIndex(q *esReq) error {
	tpl, _, err := a.matchTemplate(q.ctx, q.vars["name"])
	if err != nil {
		return err
	}
	if tpl == nil {
		tpl = map[string]any{"settings": map[string]any{}, "mappings": map[string]any{}, "aliases": map[string]any{}}
	}
	return q.ok(map[string]any{"template": simulatedTemplate(tpl, tpl["data_stream"] != nil), "overlapping": []any{}})
}

// simulatedTemplate is a composed template as ES's simulation shows it:
// canonical mappings, the data stream timestamp mapper, and the settings
// a new index would get (capture).
func simulatedTemplate(t map[string]any, dataStream bool) map[string]any {
	out := map[string]any{}
	for k, v := range t {
		out[k] = v
	}
	delete(out, "data_stream")
	m, _ := out["mappings"].(map[string]any)
	m = canonicalMappings(m)
	if m == nil {
		m = map[string]any{}
	}
	if dataStream {
		m["_data_stream_timestamp"] = map[string]any{"enabled": true}
	}
	out["mappings"] = m
	s := flattenAny(out["settings"])
	if len(s) > 0 || dataStream {
		if _, ok := s["index.number_of_shards"]; !ok {
			s["index.number_of_shards"] = "1"
		}
		tier := "data_content"
		if dataStream {
			tier = "data_hot"
		}
		s["index.routing.allocation.include._tier_preference"] = tier
	}
	out["settings"] = nestSettings(s)
	return out
}

func (a *esAPI) legacyTemplates() {
	get := func(q *esReq) error {
		all, err := a.esList(q.ctx, "template/")
		if err != nil {
			return err
		}
		out := map[string]any{}
		for n, b := range all {
			if q.vars["name"] != "" && !matchAny(strings.Split(q.vars["name"], ","), n) {
				continue
			}
			var v any
			decodeJSONNumber(b, &v)
			out[n] = v
		}
		if q.vars["name"] != "" && len(out) == 0 { // a wildcard too (capture)
			return q.json(404, map[string]any{})
		}
		return q.ok(out)
	}
	a.route("GET", "/_template", "flat_settings local", get)
	a.route("GET", "/_template/{name}", "flat_settings local", get)
	a.route("PUT,POST", "/_template/{name}", "create order", func(q *esReq) error {
		body, err := q.bodyMap()
		if err != nil {
			return err
		}
		b, _ := json.Marshal(body)
		if err := a.esUpdate(q.ctx, "template/"+q.vars["name"], func([]byte) ([]byte, error) { return b, nil }); err != nil {
			return err
		}
		return q.ack()
	})
	a.route("DELETE", "/_template/{name}", "", func(q *esReq) error {
		if err := a.esUpdate(q.ctx, "template/"+q.vars["name"], func([]byte) ([]byte, error) { return nil, nil }); err != nil {
			return err
		}
		return q.ack()
	})
}

func (a *esAPI) ilmRoutes() {
	get := func(q *esReq) error {
		all, err := a.esList(q.ctx, "ilm/")
		if err != nil {
			return err
		}
		for n, b := range esBuiltinILM { // stored policies replace built-ins
			if _, ok := all[n]; !ok {
				all[n] = b
			}
		}
		var names []string
		if q.vars["name"] != "" {
			names = strings.Split(q.vars["name"], ",")
		}
		out := map[string]any{}
		for n, b := range all {
			if names != nil && !matchAny(names, n) {
				continue
			}
			var v map[string]any
			decodeJSONNumber(b, &v)
			out[n] = map[string]any{"version": 1, "modified_date": "2026-12-01T00:00:00.000Z", "policy": v["policy"],
				"in_use_by": map[string]any{"indices": []any{}, "data_streams": []any{}, "composable_templates": []any{}}}
		}
		if q.vars["name"] != "" && len(out) == 0 {
			return esErr(404, "resource_not_found_exception", "Lifecycle policy not found: %s", q.vars["name"])
		}
		return q.ok(out)
	}
	a.route("GET", "/_ilm/policy", "", get)
	a.route("GET", "/_ilm/policy/{name}", "", get)
	a.route("PUT", "/_ilm/policy/{name}", "", func(q *esReq) error {
		body, err := q.bodyMap()
		if err != nil {
			return err
		}
		b, _ := json.Marshal(body)
		if err := a.esUpdate(q.ctx, "ilm/"+q.vars["name"], func([]byte) ([]byte, error) { return b, nil }); err != nil {
			return err
		}
		return q.ack()
	})
	a.route("DELETE", "/_ilm/policy/{name}", "", func(q *esReq) error {
		if err := a.esUpdate(q.ctx, "ilm/"+q.vars["name"], func([]byte) ([]byte, error) { return nil, nil }); err != nil {
			return err
		}
		return q.ack()
	})
	a.route("GET", "/{index}/_ilm/explain", "only_errors only_managed", func(q *esReq) error {
		return q.ok(map[string]any{"indices": map[string]any{}})
	})
}

func (a *esAPI) pipelineRoutes() {
	get := func(q *esReq) error {
		all, err := a.esList(q.ctx, "pipeline/")
		if err != nil {
			return err
		}
		out := map[string]any{}
		for n, b := range all {
			if q.vars["name"] != "" && !matchAny(strings.Split(q.vars["name"], ","), n) {
				continue
			}
			var v any
			decodeJSONNumber(b, &v)
			out[n] = v
		}
		if len(out) == 0 && (q.vars["name"] != "" || q.os) { // OpenSearch: none at all is a 404 too
			return q.json(404, map[string]any{})
		}
		return q.ok(out)
	}
	a.route("GET", "/_ingest/pipeline", "summary", get)
	a.route("GET", "/_ingest/pipeline/{name}", "summary", get)
	a.route("PUT", "/_ingest/pipeline/{name}", "if_version", func(q *esReq) error {
		body, err := q.bodyMap()
		if err != nil {
			return err
		}
		b, _ := json.Marshal(body)
		if err := a.esUpdate(q.ctx, "pipeline/"+q.vars["name"], func([]byte) ([]byte, error) { return b, nil }); err != nil {
			return err
		}
		return q.ack()
	})
	a.route("DELETE", "/_ingest/pipeline/{name}", "", func(q *esReq) error {
		if err := a.esUpdate(q.ctx, "pipeline/"+q.vars["name"], func([]byte) ([]byte, error) { return nil, nil }); err != nil {
			return err
		}
		return q.ack()
	})
}

func (a *esAPI) dataStreamRoutes() {
	get := func(q *esReq) error {
		st, err := a.state(q.ctx)
		if err != nil {
			return err
		}
		pat := q.vars["name"]
		if pat == "" || pat == "_all" {
			pat = "*"
		}
		var out []any
		for _, name := range sortedKeys(st.streams) {
			ds := st.streams[name]
			if !matchAny(strings.Split(pat, ","), name) {
				continue
			}
			var idx []any
			for _, n := range ds.Indices {
				uuid := ""
				if m := st.indices[n]; m != nil {
					uuid = m.UUID
				}
				idx = append(idx, map[string]any{"index_name": n, "index_uuid": uuid})
			}
			entry := map[string]any{"name": name, "timestamp_field": map[string]any{"name": "@timestamp"},
				"indices": idx, "generation": ds.Generation, "status": "GREEN", "template": ds.Template,
				"hidden": ds.Hidden, "system": false, "allow_custom_routing": false, "replicated": false}
			if q.os {
				entry = osDataStream(entry)
			}
			out = append(out, entry)
		}
		if len(out) == 0 && !strings.Contains(pat, "*") {
			return indexNotFound(pat)
		}
		if out == nil {
			out = []any{}
		}
		return q.ok(map[string]any{"data_streams": out})
	}
	a.route("GET", "/_data_stream", "expand_wildcards include_defaults verbose", get)
	a.route("GET", "/_data_stream/{name}", "expand_wildcards include_defaults verbose", get)
	a.route("PUT", "/_data_stream/{name}", "", func(q *esReq) error {
		if e := validESIndexName(q.vars["name"]); e != nil {
			return e
		}
		if err := a.createDataStreamAs(q.ctx, q.vars["name"], q.os); err != nil {
			return err
		}
		return q.ack()
	})
	a.route("DELETE", "/_data_stream/{name}", "expand_wildcards", func(q *esReq) error {
		st, err := a.state(q.ctx)
		if err != nil {
			return err
		}
		ds := st.streams[q.vars["name"]]
		if ds == nil {
			return indexNotFound(q.vars["name"])
		}
		for _, n := range ds.Indices {
			if err := a.deleteIndexES(q.ctx, n); err != nil && !strings.Contains(err.Error(), "index_not_found") {
				return err
			}
		}
		if err := a.esUpdate(q.ctx, "data_stream/"+q.vars["name"], func([]byte) ([]byte, error) { return nil, nil }); err != nil {
			return err
		}
		return q.ack()
	})
	a.route("GET", "/_data_stream/{name}/_stats", "expand_wildcards", func(q *esReq) error {
		return q.ok(map[string]any{"_shards": map[string]any{"total": 0, "successful": 0, "failed": 0}, "data_stream_count": 0,
			"backing_indices": 0, "total_store_size_bytes": 0, "data_streams": []any{}})
	})
	a.route("POST", "/{index}/_rollover", "dry_run wait_for_active_shards lazy", a.rollover)
	a.route("POST", "/{index}/_rollover/{new}", "dry_run wait_for_active_shards lazy", a.rollover)
}

// rollover starts a data stream's next generation (conditions ignored:
// always roll; OPENSEARCH_DASH_SPEC §7).
func (a *esAPI) rollover(q *esReq) error {
	name := q.vars["index"]
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	ds := st.streams[name]
	if ds == nil {
		return esErr(400, "illegal_argument_exception", "rollover target [%s] does not point to a data stream", name)
	}
	old := ds.Indices[len(ds.Indices)-1]
	gen := ds.Generation + 1
	next := dsBackingIndex(name, gen, q.os)
	def := st.defs[old]
	nd := &esIndexDef{Mappings: def.Mappings, Settings: map[string]string{"index.hidden": "true"}, DataStream: name}
	if err := a.createIndex(q.ctx, next, nd, nil); err != nil {
		return err
	}
	err = a.esUpdate(q.ctx, "data_stream/"+name, func(cur []byte) ([]byte, error) {
		var d esDataStream
		if cur == nil || json.Unmarshal(cur, &d) != nil {
			return nil, indexNotFound(name)
		}
		d.Indices = append(d.Indices, next)
		d.Generation = gen
		return json.Marshal(&d)
	})
	if err != nil {
		return err
	}
	return q.ok(map[string]any{"acknowledged": true, "shards_acknowledged": true, "old_index": old, "new_index": next,
		"rolled_over": true, "dry_run": false, "conditions": map[string]any{}})
}

var errNoTask = errors.New("no task")

// esBuiltinILM are the x-pack default lifecycle policies of ES 9.5.0 that
// Kibana reads (es_builtin_ilm.json, from real ES), by name.
var esBuiltinILM = func() map[string][]byte {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(esBuiltinILMJSON, &m); err != nil {
		panic(err)
	}
	out := map[string][]byte{}
	for k, v := range m {
		out[k] = v
	}
	return out
}()

//go:embed es_builtin_ilm.json
var esBuiltinILMJSON []byte

// osAliasErr gives an alias action's refusal OpenSearch's wording, on
// an OpenSearch request (Elasticsearch 8 has data streams in it, and no
// index fields).
func osAliasErr(q *esReq, err error) error {
	e, ok := err.(*esError)
	if !ok || e.Type != "invalid_alias_name_exception" {
		return err
	}
	if !q.os {
		delete(e.Extra, "index")
		delete(e.Extra, "index_uuid")
		return e
	}
	e.Reason = fmt.Sprintf("Invalid alias name [%s], an index exists with the same name as the alias", e.Extra["index"])
	return e
}
