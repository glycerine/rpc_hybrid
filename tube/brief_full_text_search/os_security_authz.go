package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf16"
)

// Authorization (opensearch-security's privileges evaluator): each route
// is an OpenSearch action; cluster actions need a cluster_permissions
// entry of one of the user's roles, index actions an index_permissions
// entry whose index_patterns match every index the request names (after
// wildcard and alias resolution). Action groups expand recursively;
// patterns take * and ?, /regex/, and ${user_name} / ${attr.internal.X}.
// Multi-tenancy rewrites a dashboards user's requests to .kibana into the
// selected tenant's index.

// osSecSpec says how a route is authorized.
type osSecSpec struct {
	kind   byte   // C cluster, I index, W index write (may auto-create), N index action without index, A aliases body, S security API
	action string // OpenSearch action name
	v      string // the route variable holding the index expression (I, W)
}

// osSecRouteTable maps Brief's routes to OpenSearch's action names: the
// names OpenSearch 3.10.1 reports in its 403s for the same requests.
// Columns: methods, pattern, kind, action[, index variable].
const osSecRouteTable = `
GET / C cluster:monitor/main
GET /_nodes C cluster:monitor/nodes/info
GET /_nodes/{node} C cluster:monitor/nodes/info
GET /_nodes/{node}/{metric} C cluster:monitor/nodes/info
GET /_nodes/stats C cluster:monitor/nodes/stats
GET /_nodes/stats/{metric} C cluster:monitor/nodes/stats
GET /_nodes/{node}/stats C cluster:monitor/nodes/stats
GET /_nodes/{node}/stats/{metric} C cluster:monitor/nodes/stats
GET /_nodes/usage C cluster:monitor/nodes/usage
GET /_cluster/health C cluster:monitor/health
GET /_cluster/health/{index} C cluster:monitor/health
GET /_cluster/state C cluster:monitor/state
GET /_cluster/state/{metric} C cluster:monitor/state
GET /_cluster/stats C cluster:monitor/stats
GET /_cluster/pending_tasks C cluster:monitor/task
GET /_cluster/settings C cluster:monitor/state
PUT /_cluster/settings C cluster:admin/settings/update
GET,POST /_cluster/allocation/explain C cluster:monitor/allocation/explain
GET /_cat/aliases I indices:admin/aliases/get
GET /_cat/aliases/{name} I indices:admin/aliases/get
GET /_remote/info C cluster:monitor/remote/info
GET /_cat/cluster_manager C cluster:monitor/state
GET /_cat/master C cluster:monitor/state
GET /_cat/health C cluster:monitor/health
GET /_cat/indices I indices:monitor/settings/get
GET /_cat/indices/{index} I indices:monitor/settings/get
GET /_cat/nodes C cluster:monitor/state
GET /_cat/plugins C cluster:monitor/state
GET /_cat/recovery I indices:monitor/recovery
GET /_cat/recovery/{index} I indices:monitor/recovery
GET /_cat/shards C cluster:monitor/shards
GET /_cat/shards/{index} C cluster:monitor/shards
GET /_cat/snapshots C cluster:admin/snapshot/get
GET /_cat/snapshots/{repo} C cluster:admin/snapshot/get
GET /_cat/templates C cluster:monitor/state
GET /_cat/templates/{name} C cluster:monitor/state
GET /_cat/count I indices:data/read/search
GET /_cat/count/{index} I indices:data/read/search
GET /_alias I indices:admin/aliases/get
GET /_aliases I indices:admin/aliases/get
GET /_alias/{name} I indices:admin/aliases/get
POST /_aliases A indices:admin/aliases
GET /{index}/_alias I indices:admin/aliases/get
GET /{index}/_alias/{name} I indices:admin/aliases/get
PUT,POST,DELETE /{index}/_alias/{name} I indices:admin/aliases
PUT,POST,DELETE /{index}/_aliases/{name} I indices:admin/aliases
GET,POST /_search I indices:data/read/search
GET,POST /{index}/_search I indices:data/read/search
GET,POST /_count I indices:data/read/search
GET,POST /{index}/_count I indices:data/read/search
GET,POST /{index}/_terms_enum I indices:data/read/search
POST /_async_search I indices:data/read/search
POST /{index}/_async_search I indices:data/read/search
GET,DELETE /_async_search/{id} N indices:data/read/search
GET /_async_search/status/{id} N indices:data/read/search
GET,POST /_msearch C indices:data/read/msearch
GET,POST /{index}/_msearch C indices:data/read/msearch
GET,POST /_mget C indices:data/read/mget
GET,POST /{index}/_mget C indices:data/read/mget
POST,PUT /_bulk C indices:data/write/bulk
POST,PUT /{index}/_bulk C indices:data/write/bulk
PUT,POST /{index}/_doc/{id} W indices:data/write/index
POST /{index}/_doc W indices:data/write/index
PUT,POST /{index}/_create/{id} W indices:data/write/index
POST /{index}/_update/{id} W indices:data/write/update
GET /{index}/_doc/{id} I indices:data/read/get
GET /{index}/_source/{id} I indices:data/read/get
DELETE /{index}/_doc/{id} I indices:data/write/delete
POST /{index}/_update_by_query I indices:data/write/update/byquery
POST /{index}/_delete_by_query I indices:data/write/delete/byquery
POST /_reindex C indices:data/write/reindex
GET /{index} I indices:admin/get
PUT /{index} I indices:admin/create
DELETE /{index} I indices:admin/delete
GET /{index}/_mapping I indices:admin/mappings/get
PUT,POST /{index}/_mapping I indices:admin/mapping/put
GET /_mapping I indices:admin/mappings/get
GET /{index}/_mapping/field/{fields} I indices:admin/mappings/fields/get
GET /_mapping/field/{fields} I indices:admin/mappings/fields/get
GET /{index}/_settings I indices:monitor/settings/get
GET /{index}/_settings/{name} I indices:monitor/settings/get
PUT /{index}/_settings I indices:admin/settings/update
GET /_settings I indices:monitor/settings/get
GET /{index}/_stats I indices:monitor/stats
GET /{index}/_stats/{metric} I indices:monitor/stats
GET /_stats I indices:monitor/stats
GET /_stats/{metric} I indices:monitor/stats
GET,POST /{index}/_refresh I indices:admin/refresh
GET,POST /_refresh I indices:admin/refresh
GET,POST /{index}/_flush I indices:admin/flush
GET,POST /_flush I indices:admin/flush
POST /{index}/_rollover I indices:admin/rollover
POST /{index}/_rollover/{new} I indices:admin/rollover
PUT /{index}/_block/{block} I indices:admin/block/add
PUT,POST /{index}/_split/{target} I indices:admin/resize
GET,POST /{index}/_field_caps I indices:data/read/field_caps
GET,POST /_field_caps I indices:data/read/field_caps
GET /_resolve/index/{name} I indices:admin/resolve/index name
GET /_resolve/cluster/{name} I indices:admin/resolve/cluster name
POST /{index}/_search/point_in_time I indices:data/read/point_in_time/create
POST /{index}/_pit I indices:data/read/point_in_time/create
DELETE /_search/point_in_time N indices:data/read/point_in_time/delete
DELETE /_search/point_in_time/_all N indices:data/read/point_in_time/delete
GET /_search/point_in_time/_all N indices:data/read/point_in_time/readall
DELETE /_pit N indices:data/read/point_in_time/delete
GET,POST /_search/scroll C indices:data/read/scroll
GET,POST /_search/scroll/{id} C indices:data/read/scroll
DELETE /_search/scroll C indices:data/read/scroll/clear
DELETE /_search/scroll/{id} C indices:data/read/scroll/clear
GET /_template C indices:admin/template/get
GET /_template/{name} C indices:admin/template/get
PUT,POST /_template/{name} C indices:admin/template/put
DELETE /_template/{name} C indices:admin/template/delete
GET /_index_template C indices:admin/index_template/get
GET /_index_template/{name} C indices:admin/index_template/get
PUT,POST /_index_template/{name} C indices:admin/index_template/put
DELETE /_index_template/{name} C indices:admin/index_template/delete
POST /_index_template/_simulate C indices:admin/index_template/simulate
POST /_index_template/_simulate/{name} C indices:admin/index_template/simulate
POST /_index_template/_simulate_index/{name} C indices:admin/index_template/simulate_index
GET /_component_template C cluster:admin/component_template/get
GET /_component_template/{name} C cluster:admin/component_template/get
PUT,POST /_component_template/{name} C cluster:admin/component_template/put
DELETE /_component_template/{name} C cluster:admin/component_template/delete
GET /_ingest/pipeline C cluster:admin/ingest/pipeline/get
GET /_ingest/pipeline/{name} C cluster:admin/ingest/pipeline/get
PUT /_ingest/pipeline/{name} C cluster:admin/ingest/pipeline/put
DELETE /_ingest/pipeline/{name} C cluster:admin/ingest/pipeline/delete
GET /_data_stream I indices:admin/data_stream/get name
GET /_data_stream/{name} I indices:admin/data_stream/get name
PUT /_data_stream/{name} I indices:admin/data_stream/create name
DELETE /_data_stream/{name} I indices:admin/data_stream/delete name
GET /_data_stream/{name}/_stats I indices:monitor/data_stream/stats name
GET /_snapshot C cluster:admin/repository/get
GET /_snapshot/{repo} C cluster:admin/repository/get
PUT,POST /_snapshot/{repo} C cluster:admin/repository/put
DELETE /_snapshot/{repo} C cluster:admin/repository/delete
POST /_snapshot/{repo}/_verify C cluster:admin/repository/verify
GET /_snapshot/{repo}/{snap} C cluster:admin/snapshot/get
PUT,POST /_snapshot/{repo}/{snap} C cluster:admin/snapshot/create
DELETE /_snapshot/{repo}/{snap} C cluster:admin/snapshot/delete
POST /_snapshot/{repo}/{snap}/_restore C cluster:admin/snapshot/restore
GET /_snapshot/{repo}/{snap}/_status C cluster:admin/snapshot/status
GET /_snapshot/{repo}/_status C cluster:admin/snapshot/status
GET /_snapshot/_status C cluster:admin/snapshot/status
GET /_tasks C cluster:monitor/tasks/lists
GET /_tasks/{task} C cluster:monitor/task/get
POST /_tasks/{task}/_cancel C cluster:admin/tasks/cancel
GET,POST /_analyze I indices:admin/analyze
GET,POST /{index}/_analyze I indices:admin/analyze
GET,POST /{index}/_validate/query I indices:admin/validate/query
GET /_features C cluster:admin/features/get
GET /_license C cluster:monitor/xpack/license/get
GET /_xpack C cluster:monitor/xpack/info
GET /_xpack/usage C cluster:monitor/xpack/usage
GET /_ilm/status C cluster:admin/ilm/get
GET /_ilm/policy C cluster:admin/ilm/get
GET /_ilm/policy/{name} C cluster:admin/ilm/get
PUT /_ilm/policy/{name} C cluster:admin/ilm/put
DELETE /_ilm/policy/{name} C cluster:admin/ilm/delete
GET /{index}/_ilm/explain I indices:admin/ilm/explain
GET /_ml/anomaly_detectors/{id} C cluster:monitor/xpack/ml/job/get
GET /_inference C cluster:monitor/xpack/inference/get
GET /_inference/{id} C cluster:monitor/xpack/inference/get
POST /_monitoring/bulk C cluster:admin/xpack/monitoring/bulk
GET /_streams/status C cluster:monitor/streams/status
POST /_streams/{name}/_enable C cluster:admin/streams/toggle
POST /_streams/{name}/_disable C cluster:admin/streams/toggle
PUT /_query/view/{name} C cluster:admin/views/create
DELETE /_query/view/{name} C cluster:admin/views/delete
GET /_search/pipeline C cluster:admin/search/pipeline/get
GET /_script_context C cluster:admin/script_context/get
PUT /_plugins/_ism/policies/{policyID} C cluster:admin/opendistro/ism/policy/write
GET /_plugins/_ism/policies/{policyID} C cluster:admin/opendistro/ism/policy/get
GET /_plugins/_ism/policies C cluster:admin/opendistro/ism/policy/search
DELETE /_plugins/_ism/policies/{policyID} C cluster:admin/opendistro/ism/policy/delete
POST /_plugins/_ism/add/{target} C cluster:admin/opendistro/ism/managedindex/add
POST /_plugins/_ism/remove/{target} C cluster:admin/opendistro/ism/managedindex/remove
POST /_plugins/_ism/change_policy/{target} C cluster:admin/opendistro/ism/managedindex/change
POST /_plugins/_ism/retry/{target} C cluster:admin/opendistro/ism/managedindex/retry
GET /_plugins/_ism/explain C cluster:admin/opendistro/ism/managedindex/explain
GET /_plugins/_ism/explain/{target} C cluster:admin/opendistro/ism/managedindex/explain
GET /_plugins/_observability/object C cluster:admin/opensearch/observability/get
GET /_plugins/_observability/object/{objectId} C cluster:admin/opensearch/observability/get
POST /_plugins/_observability/object C cluster:admin/opensearch/observability/create
PUT /_plugins/_observability/object/{objectId} C cluster:admin/opensearch/observability/update
DELETE /_plugins/_observability/object C cluster:admin/opensearch/observability/delete
DELETE /_plugins/_observability/object/{objectId} C cluster:admin/opensearch/observability/delete
GET /_cat/segments I indices:monitor/segments
GET /_cat/segments/{index} I indices:monitor/segments
GET /_cat/pit_segments C indices:monitor/point_in_time/segments
GET /_cat/pit_segments/_all C indices:monitor/point_in_time/segments
GET /_cat/segment_replication I indices:monitor/segment_replication
GET /_cat/segment_replication/{index} I indices:monitor/segment_replication
GET /_cat/allocation C cluster:monitor/state
GET /_cat/allocation/{nodes} C cluster:monitor/state
GET /_cat/thread_pool C cluster:monitor/state
GET /_cat/thread_pool/{pools} C cluster:monitor/state
GET /_cat/fielddata C cluster:monitor/nodes/stats
GET /_cat/fielddata/{fields} C cluster:monitor/nodes/stats
GET /_cat/pending_tasks C cluster:monitor/task
GET /_cat/repositories C cluster:admin/repository/get
GET /_cat/tasks C cluster:monitor/tasks/lists
GET /_cat/nodeattrs C cluster:monitor/state
GET /_list C cluster:monitor/state
GET /_list/indices I indices:monitor/settings/get
GET /_list/indices/{index} I indices:monitor/settings/get
GET /_list/shards I indices:monitor/stats
GET /_list/shards/{index} I indices:monitor/stats
GET /_search/pipeline/{id} C cluster:admin/search/pipeline/get
PUT /_search/pipeline/{id} C cluster:admin/search/pipeline/put
DELETE /_search/pipeline/{id} C cluster:admin/search/pipeline/delete
POST /_plugins/_alerting/monitors C cluster:admin/opendistro/alerting/monitor/write
GET,HEAD /_plugins/_alerting/monitors/{monitorID} C cluster:admin/opendistro/alerting/monitor/get
PUT /_plugins/_alerting/monitors/{monitorID} C cluster:admin/opendistro/alerting/monitor/write
DELETE /_plugins/_alerting/monitors/{monitorID} C cluster:admin/opendistro/alerting/monitor/delete
GET,POST /_plugins/_alerting/monitors/_search C cluster:admin/opendistro/alerting/monitor/search
GET /_plugins/_alerting/findings/_search C cluster:admin/opensearch/alerting/findings/get
POST /_plugins/_alerting/monitors/{monitorID}/_execute C cluster:admin/opendistro/alerting/monitor/execute
POST /_plugins/_alerting/monitors/_execute C cluster:admin/opendistro/alerting/monitor/execute
GET /_plugins/_alerting/monitors/alerts C cluster:admin/opendistro/alerting/alerts/get
POST /_plugins/_alerting/monitors/{monitorID}/_acknowledge/alerts C cluster:admin/opendistro/alerting/alerts/ack
GET /_plugins/_alerting/destinations C cluster:admin/opendistro/alerting/destination/get
POST /_plugins/_alerting/workflows C cluster:admin/opensearch/alerting/workflow/write
PUT /_plugins/_alerting/workflows/{workflowID} C cluster:admin/opensearch/alerting/workflow/write
GET /_plugins/_alerting/workflows/{workflowID} C cluster:admin/opensearch/alerting/workflow/get
DELETE /_plugins/_alerting/workflows/{workflowID} C cluster:admin/opensearch/alerting/workflow/delete
POST /_plugins/_alerting/workflows/{workflowID}/_execute C cluster:admin/opensearch/alerting/workflow/execute
GET /_plugins/_alerting/workflows/alerts C cluster:admin/opensearch/alerting/workflow_alerts/get
POST /_plugins/_asynchronous_search C cluster:admin/opendistro/asynchronous_search/submit
POST /{index}/_plugins/_asynchronous_search C cluster:admin/opendistro/asynchronous_search/submit
POST /{index}/_opendistro/_asynchronous_search C cluster:admin/opendistro/asynchronous_search/submit
GET,POST,PUT,DELETE,PATCH /_plugins/_asynchronous_search/stats C cluster:admin/opendistro/asynchronous_search/stats
GET,POST,PUT,PATCH /_plugins/_asynchronous_search/{id} C cluster:admin/opendistro/asynchronous_search/get
DELETE /_plugins/_asynchronous_search/{id} C cluster:admin/opendistro/asynchronous_search/delete
POST /_plugins/_async_query C cluster:admin/opensearch/ql/async_query/create
GET,POST,PUT,PATCH /_plugins/_async_query/{queryId} C cluster:admin/opensearch/ql/async_query/result
DELETE /_plugins/_async_query/{queryId} C cluster:admin/opensearch/ql/async_query/delete
GET /_plugins/_query/_datasources C cluster:admin/opensearch/ql/datasources/read
GET /_plugins/_query/_datasources/{name} C cluster:admin/opensearch/ql/datasources/read
DELETE /_plugins/_query/_datasources/{name} C cluster:admin/opensearch/ql/datasources/delete
GET /_plugins/_knn/stats C cluster:admin/knn_stats_action
GET /_plugins/_knn/stats/{stat} C cluster:admin/knn_stats_action
GET /_plugins/_knn/{nodeId}/stats C cluster:admin/knn_stats_action
GET /_plugins/_knn/{nodeId}/stats/{stat} C cluster:admin/knn_stats_action
GET /_plugins/_knn/warmup/{index} C cluster:admin/knn_warmup_action
POST /_plugins/_knn/clear_cache/{index} C cluster:admin/knn_clear_cache_action
GET,POST /_plugins/_knn/models/_search C cluster:admin/knn_search_model_action
GET /_plugins/_knn/models/{modelID} C cluster:admin/knn_get_model_action
DELETE /_plugins/_knn/models/{modelID} C cluster:admin/knn_delete_model_action
POST /_plugins/_knn/models/_train C cluster:admin/knn_training_model_action
POST /_plugins/_knn/models/{modelID}/_train C cluster:admin/knn_training_model_action
POST /_plugins/_ml/model_groups/_register C cluster:admin/opensearch/ml/model_groups/register
GET,POST /_plugins/_ml/model_groups/_search C cluster:admin/opensearch/ml/model_groups/search
GET /_plugins/_ml/model_groups/{id} C cluster:admin/opensearch/ml/model_groups/get
PUT /_plugins/_ml/model_groups/{id} C cluster:admin/opensearch/ml/model_groups/update
DELETE /_plugins/_ml/model_groups/{id} C cluster:admin/opensearch/ml/model_groups/delete
POST /_plugins/_ml/connectors/_create C cluster:admin/opensearch/ml/connectors/create
GET,POST /_plugins/_ml/connectors/_search C cluster:admin/opensearch/ml/connectors/search
GET /_plugins/_ml/connectors/{id} C cluster:admin/opensearch/ml/connectors/get
PUT /_plugins/_ml/connectors/{id} C cluster:admin/opensearch/ml/connectors/update
DELETE /_plugins/_ml/connectors/{id} C cluster:admin/opensearch/ml/connectors/delete
POST /_plugins/_ml/models/_register C cluster:admin/opensearch/ml/register_model
POST /_plugins/_ml/models/_upload C cluster:admin/opensearch/ml/register_model
GET,POST /_plugins/_ml/models/_search C cluster:admin/opensearch/ml/models/search
GET /_plugins/_ml/models/{id} C cluster:admin/opensearch/ml/models/get
PUT /_plugins/_ml/models/{id} C cluster:admin/opensearch/ml/models/update
DELETE /_plugins/_ml/models/{id} C cluster:admin/opensearch/ml/models/delete
POST /_plugins/_ml/models/{id}/_deploy C cluster:admin/opensearch/ml/deploy_model
POST /_plugins/_ml/models/{id}/_load C cluster:admin/opensearch/ml/deploy_model
POST /_plugins/_ml/models/{id}/_undeploy C cluster:admin/opensearch/ml/undeploy_model
POST /_plugins/_ml/models/{id}/_unload C cluster:admin/opensearch/ml/undeploy_model
POST /_plugins/_ml/models/_undeploy C cluster:admin/opensearch/ml/undeploy_model
POST /_plugins/_ml/models/_unload C cluster:admin/opensearch/ml/undeploy_model
POST /_plugins/_ml/models/{id}/_predict C cluster:admin/opensearch/ml/predict
POST /_plugins/_ml/_predict/{algorithm}/{id} C cluster:admin/opensearch/ml/predict
GET,POST /_plugins/_ml/tasks/_search C cluster:admin/opensearch/ml/tasks/search
GET /_plugins/_ml/tasks/{id} C cluster:admin/opensearch/ml/tasks/get
DELETE /_plugins/_ml/tasks/{id} C cluster:admin/opensearch/ml/tasks/delete
GET /_plugins/_ml/profile C cluster:admin/opensearch/ml/profile/nodes
GET /_plugins/_ml/profile/models C cluster:admin/opensearch/ml/profile/nodes
GET /_plugins/_ml/profile/models/{model_id} C cluster:admin/opensearch/ml/profile/nodes
GET /_plugins/_ml/profile/tasks C cluster:admin/opensearch/ml/profile/nodes
GET /_plugins/_ml/profile/tasks/{task_id} C cluster:admin/opensearch/ml/profile/nodes
GET /_plugins/_ml/stats C cluster:admin/opensearch/ml/stats/nodes
GET /_plugins/_ml/stats/{stat} C cluster:admin/opensearch/ml/stats/nodes
GET /_plugins/_ml/{nodeId}/stats C cluster:admin/opensearch/ml/stats/nodes
GET /_plugins/_ml/{nodeId}/stats/{stat} C cluster:admin/opensearch/ml/stats/nodes
POST /_plugins/_notifications/configs C cluster:admin/opensearch/notifications/configs/create
PUT /_plugins/_notifications/configs/{configID} C cluster:admin/opensearch/notifications/configs/update
GET /_plugins/_notifications/configs/{configID} C cluster:admin/opensearch/notifications/configs/get
GET /_plugins/_notifications/configs C cluster:admin/opensearch/notifications/configs/get
DELETE /_plugins/_notifications/configs/{configID} C cluster:admin/opensearch/notifications/configs/delete
DELETE /_plugins/_notifications/configs C cluster:admin/opensearch/notifications/configs/delete
GET /_plugins/_notifications/features C cluster:admin/opensearch/notifications/features
GET /_plugins/_notifications/channels C cluster:admin/opensearch/notifications/channels/get
GET,POST /_plugins/_notifications/feature/test/{configID} C cluster:admin/opensearch/notifications/feature/send
POST /_plugins/_ppl C cluster:admin/opensearch/ppl
POST /_plugins/_ppl/_explain C cluster:admin/opensearch/ppl
GET /_plugins/_ppl/_grammar C cluster:admin/opensearch/ppl
POST /_plugins/_sql C cluster:admin/opensearch/ql/sql
POST /_plugins/_sql/_explain C cluster:admin/opensearch/ql/sql
POST /_plugins/_sql/close C cluster:admin/opensearch/ql/sql
GET,POST /_plugins/_sql/stats C cluster:admin/opensearch/ql/stats
PUT /_plugins/_query/settings C cluster:admin/settings/update
POST /_plugins/_reports/definition C cluster:admin/opendistro/reports/definition/create
GET /_plugins/_reports/definition/{reportDefinitionId} C cluster:admin/opendistro/reports/definition/get
PUT /_plugins/_reports/definition/{reportDefinitionId} C cluster:admin/opendistro/reports/definition/update
DELETE /_plugins/_reports/definition/{reportDefinitionId} C cluster:admin/opendistro/reports/definition/delete
GET /_plugins/_reports/definitions C cluster:admin/opendistro/reports/definition/list
POST /_plugins/_reports/on_demand/{reportDefinitionId} C cluster:admin/opendistro/reports/definition/on_demand
PUT /_plugins/_reports/on_demand C cluster:admin/opendistro/reports/menu/download
GET,POST /_plugins/_reports/instance/{reportInstanceId} C cluster:admin/opendistro/reports/instance/get
GET /_plugins/_reports/instances C cluster:admin/opendistro/reports/instance/list
GET /_plugins/_reports/_local/stats C cluster:admin/opendistro/reports/instance/list
`

var osSecRoutes = func() map[string]osSecSpec {
	m := map[string]osSecSpec{}
	for _, line := range strings.Split(osSecRouteTable, "\n") {
		f := strings.Fields(line)
		if len(f) < 4 {
			continue
		}
		sp := osSecSpec{kind: f[2][0], action: f[3], v: "index"}
		if len(f) > 4 {
			sp.v = f[4]
		}
		for _, meth := range strings.Split(f[0], ",") {
			m[meth+" "+osSecCanon(f[1])] = sp
		}
	}
	return m
}()

// osSecCanon canonicalizes a pattern: /_opendistro/_ism is /_plugins/_ism.
func osSecCanon(p string) string {
	p = "/" + strings.Trim(p, "/")
	if strings.HasPrefix(p, "/_opendistro/") {
		p = "/_plugins/" + strings.TrimPrefix(p, "/_opendistro/")
	}
	return p
}

// osSecRouteAction is the OpenSearch action of a route; ok is false for
// a route the table does not name (authorized as a cluster action only
// '*' grants).
func osSecRouteAction(method string, pattern []string) (string, bool) {
	sp, ok := osSecSpecFor(method, pattern)
	return sp.action, ok
}

func osSecSpecFor(method string, pattern []string) (osSecSpec, bool) {
	if len(pattern) >= 2 && (pattern[0] == "_plugins" || pattern[0] == "_opendistro") && pattern[1] == "_security" {
		return osSecSpec{kind: 'S'}, true
	}
	key := strings.Join(pattern, "/")
	sp, ok := osSecRoutes[method+" "+osSecCanon(key)]
	if !ok {
		return osSecSpec{kind: 'C', action: "cluster:admin/brief/" + key}, false
	}
	return sp, true
}

// ---------------- matching ----------------

// osSecMatch is OpenSearch's WildcardMatcher: * and ?, or a /regex/.
func osSecMatch(p, s string) bool {
	if len(p) > 1 && strings.HasPrefix(p, "/") && strings.HasSuffix(p, "/") {
		re, err := regexp.Compile("^(?:" + p[1:len(p)-1] + ")$")
		return err == nil && re.MatchString(s)
	}
	if !strings.ContainsAny(p, "*?") {
		return p == s
	}
	return osSecGlob(p, s)
}

func osSecGlob(p, s string) bool {
	for len(p) > 0 {
		switch p[0] {
		case '*':
			for len(p) > 0 && p[0] == '*' {
				p = p[1:]
			}
			if p == "" {
				return true
			}
			for i := 0; i <= len(s); i++ {
				if osSecGlob(p, s[i:]) {
					return true
				}
			}
			return false
		case '?':
			if s == "" {
				return false
			}
			p, s = p[1:], s[1:]
		default:
			if s == "" || p[0] != s[0] {
				return false
			}
			p, s = p[1:], s[1:]
		}
	}
	return s == ""
}

// osSecSubst replaces the user variables of an index or tenant pattern.
func osSecSubst(p string, u *osSecUser) string {
	if !strings.Contains(p, "${") {
		return p
	}
	p = strings.ReplaceAll(p, "${user_name}", u.name)
	p = strings.ReplaceAll(p, "${user.name}", u.name)
	for k, v := range u.attrs {
		p = strings.ReplaceAll(p, "${attr.internal."+k+"}", v)
	}
	return p
}

// expand resolves action groups, recursively.
func (sn *osSecSnap) expand(perms []string) []string {
	groups := sn.of("actiongroups")
	var out []string
	seen := map[string]bool{}
	var walk func(p string)
	walk = func(p string) {
		if seen[p] {
			return
		}
		seen[p] = true
		if g := groups[p]; g != nil {
			for _, x := range osSecStrings(g["allowed_actions"]) {
				walk(x)
			}
			return
		}
		out = append(out, p)
	}
	for _, p := range perms {
		walk(p)
	}
	return out
}

func osSecAnyMatch(pats []string, s string) bool {
	for _, p := range pats {
		if osSecMatch(p, s) {
			return true
		}
	}
	return false
}

func (sn *osSecSnap) clusterAllowed(u *osSecUser, action string) bool {
	roles := sn.of("roles")
	for _, rn := range u.roles {
		if r := roles[rn]; r != nil && osSecAnyMatch(sn.expand(osSecStrings(r["cluster_permissions"])), action) {
			return true
		}
	}
	return false
}

func (sn *osSecSnap) indexAllowed(u *osSecUser, action, index string) bool {
	roles := sn.of("roles")
	for _, rn := range u.roles {
		r := roles[rn]
		if r == nil {
			continue
		}
		for _, x := range osSecArr(r["index_permissions"]) {
			ip, _ := x.(map[string]any)
			if ip == nil {
				continue
			}
			hit := false
			for _, p := range osSecStrings(ip["index_patterns"]) {
				if osSecMatch(osSecSubst(p, u), index) {
					hit = true
					break
				}
			}
			if hit && osSecAnyMatch(sn.expand(osSecStrings(ip["allowed_actions"])), action) {
				return true
			}
		}
	}
	return false
}

// ---------------- tenants ----------------

func (sn *osSecSnap) kibana() map[string]any {
	d, _ := sn.of("config")["dynamic"]["kibana"].(map[string]any)
	if d == nil {
		d = map[string]any{}
	}
	return d
}

func osSecBool(m map[string]any, k string, def bool) bool {
	if v, ok := m[k].(bool); ok {
		return v
	}
	return def
}

func osSecStr(m map[string]any, k, def string) string {
	if v, ok := m[k].(string); ok {
		return v
	}
	return def
}

// tenantsOf is the user's tenants: name -> writable.
func (sn *osSecSnap) tenantsOf(u *osSecUser) map[string]bool {
	out := map[string]bool{}
	roles := sn.of("roles")
	names := []string{}
	for n := range sn.of("tenants") {
		names = append(names, n)
	}
	for _, rn := range u.roles {
		r := roles[rn]
		if r == nil {
			continue
		}
		for _, x := range osSecArr(r["tenant_permissions"]) {
			tp, _ := x.(map[string]any)
			if tp == nil {
				continue
			}
			acts := sn.expand(osSecStrings(tp["allowed_actions"]))
			write := osSecAnyMatch(acts, "kibana:saved_objects/x/write")
			read := write || osSecAnyMatch(acts, "kibana:saved_objects/x/read")
			if !read {
				continue
			}
			for _, p := range osSecStrings(tp["tenant_patterns"]) {
				p = osSecSubst(p, u)
				for _, n := range names {
					if osSecMatch(p, n) {
						out[n] = out[n] || write
					}
				}
			}
		}
	}
	if _, ok := out["global_tenant"]; !ok {
		for _, rn := range u.roles {
			if rn == "kibana_user" || rn == "all_access" {
				out["global_tenant"] = true
			}
		}
	}
	if osSecBool(sn.kibana(), "private_tenant_enabled", true) {
		out[u.name] = true
	}
	return out
}

// osSecTenantIndex is the index of a tenant's saved objects:
// <kibana index>_<Java String.hashCode of the tenant>_<the tenant
// lowercased, without characters other than a-z and 0-9>.
func osSecTenantIndex(kibana, tenant string) string {
	var h int32
	for _, c := range utf16.Encode([]rune(tenant)) {
		h = 31*h + int32(c)
	}
	var b strings.Builder
	for _, c := range strings.ToLower(tenant) {
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteRune(c)
		}
	}
	return kibana + "_" + strconv.Itoa(int(h)) + "_" + b.String()
}

func osSecIsWrite(action string) bool {
	return strings.HasPrefix(action, "indices:data/write") || action == "indices:admin/create" || action == "indices:admin/mapping/put"
}

// tenantRewrite redirects a dashboards user's request for the .kibana
// index to the index of the tenant it selected (securitytenant header).
// handled means the request was for a tenant: target is its index, and
// the tenant grants (or err denies) the access.
func (s *osSecurity) tenantRewrite(ctx context.Context, sn *osSecSnap, u *osSecUser, action, expr string) (target string, handled bool, err error) {
	kib := sn.kibana()
	index := osSecStr(kib, "index", ".kibana")
	if !osSecBool(kib, "multitenancy_enabled", true) || u.name == osSecStr(kib, "server_username", "kibanaserver") ||
		!u.tenantSet || u.tenant == "" || expr != index {
		return "", false, nil
	}
	tenant := u.tenant
	switch tenant {
	case "global_tenant", "__global__":
		return "", false, nil
	case "__user__", "private":
		if !osSecBool(kib, "private_tenant_enabled", true) {
			return "", false, nil
		}
		tenant = u.name
	}
	rw, ok := sn.tenantsOf(u)[tenant]
	write := osSecIsWrite(action)
	if !ok || (write && !rw) {
		return "", true, osSecDenied(action, u)
	}
	name := osSecTenantIndex(index, tenant)
	if write {
		if err := s.ensureTenantIndex(ctx, name); err != nil {
			return "", true, err
		}
	}
	return name, true, nil
}

// ensureTenantIndex creates a tenant's index on its first write as the
// Security plugin does: <name>_1 with the alias <name>.
func (s *osSecurity) ensureTenantIndex(ctx context.Context, name string) error {
	st, err := s.a.state(ctx)
	if err != nil {
		return err
	}
	if st.aliases[name] != nil || st.defs[name] != nil {
		return nil
	}
	def := &esIndexDef{Settings: map[string]string{"index.number_of_shards": "1", "index.auto_expand_replicas": "0-1"}, Mappings: map[string]any{}}
	err = s.a.createIndex(ctx, name+"_1", def, map[string]any{name: map[string]any{}})
	var ee *esError
	if errors.As(err, &ee) && ee.Type == "resource_already_exists_exception" {
		return nil
	}
	return err
}

// ---------------- the evaluator ----------------

// osSecProtected: an action on the security index that is refused to
// everyone (its documents hold the password hashes); metadata reads pass.
func osSecProtected(action string) bool {
	if strings.HasPrefix(action, "indices:monitor/") {
		return false
	}
	switch action {
	case "indices:admin/get", "indices:admin/mappings/get", "indices:admin/aliases/get", "indices:admin/resolve/index",
		"indices:admin/mappings/fields/get", "indices:data/read/field_caps":
		return false
	}
	return true
}

func (s *osSecurity) authorize(q *esReq, sn *osSecSnap, u *osSecUser, rt *esRoute) error {
	sp, _ := osSecSpecFor(rt.method, rt.pattern)
	switch sp.kind {
	case 'S':
		return nil
	case 'C':
		if !sn.clusterAllowed(u, sp.action) {
			return osSecDenied(sp.action, u)
		}
		return nil
	case 'N':
		if !sn.clusterAllowed(u, sp.action) && !sn.indexAllowed(u, sp.action, "*") {
			return osSecDenied(sp.action, u)
		}
		return nil
	case 'A':
		return s.checkAliasActions(q, sn, u, sp.action)
	}
	expr := q.vars[sp.v]
	target, handled, err := s.tenantRewrite(q.ctx, sn, u, sp.action, expr)
	if handled {
		if err == nil {
			q.vars[sp.v] = target
		}
		return err
	}
	if expr == "" {
		expr = "_all"
	}
	return s.checkIndices(q, sn, u, sp.action, expr, sp.kind == 'W')
}

// checkIndices requires the action on every index expr names: the
// indices a wildcard expands to, an alias's or data stream's indices, and
// a missing name itself (with indices:admin/create too when the write
// would create it).
func (s *osSecurity) checkIndices(q *esReq, sn *osSecSnap, u *osSecUser, action, expr string, autoCreate bool) error {
	st, err := s.a.state(q.ctx)
	if err != nil {
		return err
	}
	o := q.resolveOpts(true, true)
	o.ignoreUnavailable, o.allowNoIndices = true, true
	deny := func() error { return osSecDenied(action, u) }
	for _, part := range strings.Split(expr, ",") {
		part = strings.TrimSpace(part)
		if part == "" || strings.HasPrefix(part, "-") {
			continue
		}
		if part == "_all" {
			part = "*"
		}
		if strings.ContainsAny(part, "*?") {
			names, _ := st.resolve(part, o)
			for _, n := range names {
				if n == osSecIndex {
					if osSecProtected(action) {
						return deny()
					}
					continue
				}
				if !sn.indexAllowed(u, action, n) {
					return deny()
				}
			}
			continue
		}
		var members []string
		switch {
		case st.aliases[part] != nil:
			for n := range st.aliases[part] {
				members = append(members, n)
			}
		case st.streams[part] != nil:
			members = st.streams[part].Indices
		case st.defs[part] != nil:
			members = []string{part}
		}
		if part == osSecIndex || osSecContains(members, osSecIndex) {
			if osSecProtected(action) {
				return deny()
			}
			continue
		}
		if sn.indexAllowed(u, action, part) {
			if len(members) == 0 && autoCreate && !sn.indexAllowed(u, "indices:admin/create", part) {
				return osSecDenied("indices:admin/create", u)
			}
			continue
		}
		if len(members) == 0 {
			return deny()
		}
		for _, n := range members {
			if !sn.indexAllowed(u, action, n) {
				return deny()
			}
		}
	}
	return nil
}

func osSecContains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

// checkAliasActions: POST /_aliases needs the action on each index its
// actions name.
func (s *osSecurity) checkAliasActions(q *esReq, sn *osSecSnap, u *osSecUser, action string) error {
	var body struct {
		Actions []map[string]map[string]any `json:"actions"`
	}
	d := json.NewDecoder(bytes.NewReader(q.body))
	if d.Decode(&body) != nil {
		if !sn.clusterAllowed(u, action) && !sn.indexAllowed(u, action, "*") {
			return osSecDenied(action, u)
		}
		return nil
	}
	var names []string
	for _, a := range body.Actions {
		for _, m := range a {
			if s, ok := m["index"].(string); ok {
				names = append(names, s)
			}
			names = append(names, osSecStrings(m["indices"])...)
		}
	}
	if len(names) == 0 {
		names = []string{"_all"}
	}
	return s.checkIndices(q, sn, u, action, strings.Join(names, ","), false)
}

// ---------------- per-item checks of multi-document requests ----------------

func (a *esAPI) secCtx(q *esReq) (*osSecSnap, *osSecUser) {
	if a.sec == nil {
		return nil, nil
	}
	u := osSecUserOf(q.ctx)
	if u == nil {
		return nil, nil
	}
	sn, err := a.sec.load(q.ctx)
	if err != nil {
		return nil, nil
	}
	return sn, u
}

// secItem checks one item of an mget or msearch: it returns the target
// to use (a tenant's index for .kibana) or the item's 403.
func (a *esAPI) secItem(q *esReq, action, expr string) (string, error) {
	sn, u := a.secCtx(q)
	if u == nil {
		return expr, nil
	}
	target, handled, err := a.sec.tenantRewrite(q.ctx, sn, u, action, expr)
	if handled {
		return target, err
	}
	if expr == "" {
		expr = "_all"
	}
	if err := a.sec.checkIndices(q, sn, u, action, expr, false); err != nil {
		return expr, err
	}
	return expr, nil
}

// secBulk checks the items of a bulk request per target index, as the
// shard-level bulk check does: an index needs indices:data/write/bulk[s]
// and the action of each of its items; otherwise all of its items fail.
func (a *esAPI) secBulk(q *esReq, items []*esWriteItem, ops []string) {
	sn, u := a.secCtx(q)
	if u == nil {
		return
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return
	}
	type group struct {
		acts  []string
		items []*esWriteItem
	}
	groups := map[string]*group{}
	var order []string
	for i, it := range items {
		if it.err != nil || it.target == "" {
			continue
		}
		act := "indices:data/write/index"
		switch ops[i] {
		case "update":
			act = "indices:data/write/update"
		case "delete":
			act = "indices:data/write/delete"
		}
		target, handled, err := a.sec.tenantRewrite(q.ctx, sn, u, act, it.target)
		if handled {
			if err != nil {
				it.err = toESError(err)
			} else {
				it.target = target
			}
			continue
		}
		idx := it.target
		if w, _, err := st.writeTarget(it.target, false); err == nil && w != "" {
			idx = w
		}
		g := groups[idx]
		if g == nil {
			g = &group{}
			groups[idx] = g
			order = append(order, idx)
		}
		if !osSecContains(g.acts, act) {
			g.acts = append(g.acts, act)
		}
		g.items = append(g.items, it)
	}
	for _, idx := range order {
		g := groups[idx]
		ok := idx != osSecIndex && sn.indexAllowed(u, "indices:data/write/bulk[s]", idx)
		for _, act := range g.acts {
			ok = ok && sn.indexAllowed(u, act, idx)
		}
		if ok {
			continue
		}
		e := osSecDenied(strings.Join(append([]string{"indices:data/write/bulk[s]"}, g.acts...), ", "), u)
		for _, it := range g.items {
			it.err = e
		}
	}
}
