package brief

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The OpenSearch ML Commons plugin (opensearch-ml), OPENSEARCH_DASH_SPEC §6:
// /_plugins/_ml/..., the API behind OSD's Machine Learning app
// (mlCommonsDashboards) and the base of neural search and the assistant.
//
// Brief serves what connector-based (remote) models need:
//   - model groups: register, update, get, search, delete;
//   - connectors: create (with ML Commons' validation and its trusted
//     endpoint regexes), get, search, update, delete; credentials are
//     stored encrypted (AES-GCM under the master key in .plugins-ml-config)
//     and never returned;
//   - models: register (remote, by connector_id or inline connector),
//     deploy/undeploy with tasks, get, search, update, delete;
//   - predict for remote models (os_ml_predict.go);
//   - tasks: get, search, delete; profile and stats.
//
// Brief cannot run local model files, so it behaves as an OpenSearch with
// plugins.ml_commons.local_model.enabled=false: registering a pre-trained
// or uploaded model is OpenSearch's own 400 for that setting.
//
// State lives where ML Commons keeps it, as documents in its system
// indices, with the plugin's own mappings, reached through Brief's
// document API as the plugin reaches OpenSearch's. Deployment of a remote
// model is a state in its document: any node can call the remote
// endpoint. Shapes, statuses and reasons are pinned against OpenSearch
// 3.10.1 (os_ml_test.go, test_vectors/os_ml/).

const (
	osMLGroupIndex     = ".plugins-ml-model-group"
	osMLConnectorIndex = ".plugins-ml-connector"
	osMLModelIndex     = ".plugins-ml-model"
	osMLTaskIndex      = ".plugins-ml-task"
	osMLConfigIndex    = ".plugins-ml-config"
)

// osMLMappings are ML Commons 3.10.1's index mappings
// (opensearch-ml-common.jar: index-mappings/*.json, placeholders filled).
var osMLMappings = map[string]string{
	osMLGroupIndex:     `{"_meta":{"schema_version":4},"properties":{"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"description":{"type":"text"},"latest_version":{"type":"integer"},"model_group_id":{"type":"keyword"},"tenant_id":{"type":"keyword"},"backend_roles":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"access":{"type":"keyword"},"owner":{"type":"nested","properties":{"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"backend_roles":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"roles":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"custom_attribute_names":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}},"created_time":{"type":"date","format":"strict_date_time||epoch_millis"},"last_updated_time":{"type":"date","format":"strict_date_time||epoch_millis"},"all_shared_principals":{"type":"keyword"}}}`,
	osMLConnectorIndex: `{"_meta":{"schema_version":5},"properties":{"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"version":{"type":"keyword"},"description":{"type":"text"},"protocol":{"type":"keyword"},"parameters":{"type":"flat_object"},"credential":{"type":"flat_object"},"client_config":{"type":"flat_object"},"tenant_id":{"type":"keyword"},"provisioned_by":{"type":"keyword"},"actions":{"type":"flat_object"},"backend_roles":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"access":{"type":"keyword"},"owner":{"type":"nested","properties":{"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"backend_roles":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"roles":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"custom_attribute_names":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}},"created_time":{"type":"date","format":"strict_date_time||epoch_millis"},"last_updated_time":{"type":"date","format":"strict_date_time||epoch_millis"}}}`,
	osMLModelIndex:     `{"_meta":{"schema_version":14},"properties":{"algorithm":{"type":"keyword"},"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"version":{"type":"long"},"model_version":{"type":"keyword"},"model_group_id":{"type":"keyword"},"model_content":{"type":"binary"},"chunk_number":{"type":"long"},"total_chunks":{"type":"long"},"model_id":{"type":"keyword"},"description":{"type":"text"},"model_format":{"type":"keyword"},"model_state":{"type":"keyword"},"model_content_size_in_bytes":{"type":"long"},"planning_worker_node_count":{"type":"integer"},"current_worker_node_count":{"type":"integer"},"planning_worker_nodes":{"type":"keyword"},"deploy_to_all_nodes":{"type":"boolean"},"is_hidden":{"type":"boolean"},"tenant_id":{"type":"keyword"},"provisioned_by":{"type":"keyword"},"model_config":{"properties":{"model_type":{"type":"keyword"},"embedding_dimension":{"type":"integer"},"framework_type":{"type":"keyword"},"pooling_mode":{"type":"keyword"},"normalize_result":{"type":"boolean"},"model_max_length":{"type":"integer"},"all_config":{"type":"text"},"additional_config":{"type":"flat_object"}}},"deploy_setting":{"type":"flat_object"},"is_enabled":{"type":"boolean"},"is_controller_enabled":{"type":"boolean"},"rate_limiter":{"type":"flat_object"},"model_content_hash_value":{"type":"keyword"},"auto_redeploy_retry_times":{"type":"integer"},"created_time":{"type":"date","format":"strict_date_time||epoch_millis"},"last_updated_time":{"type":"date","format":"strict_date_time||epoch_millis"},"last_registered_time":{"type":"date","format":"strict_date_time||epoch_millis"},"last_deployed_time":{"type":"date","format":"strict_date_time||epoch_millis"},"last_undeployed_time":{"type":"date","format":"strict_date_time||epoch_millis"},"interface":{"type":"flat_object"},"guardrails":{"properties":{"input_guardrail":{"properties":{"regex":{"type":"text"},"stop_words":{"properties":{"index_name":{"type":"text"},"source_fields":{"type":"text"}}}}},"output_guardrail":{"properties":{"regex":{"type":"text"},"stop_words":{"properties":{"index_name":{"type":"text"},"source_fields":{"type":"text"}}}}}}},"connector":{"properties":{"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"version":{"type":"keyword"},"description":{"type":"text"},"protocol":{"type":"keyword"},"parameters":{"type":"flat_object"},"credential":{"type":"flat_object"},"client_config":{"type":"flat_object"},"actions":{"type":"flat_object"}}},"user":{"type":"nested","properties":{"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"backend_roles":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"roles":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"custom_attribute_names":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}}}}`,
	osMLTaskIndex:      `{"_meta":{"schema_version":5},"properties":{"model_id":{"type":"keyword"},"task_type":{"type":"keyword"},"function_name":{"type":"keyword"},"state":{"type":"keyword"},"input_type":{"type":"keyword"},"progress":{"type":"float"},"output_index":{"type":"keyword"},"worker_node":{"type":"keyword"},"create_time":{"type":"date","format":"strict_date_time||epoch_millis"},"last_update_time":{"type":"date","format":"strict_date_time||epoch_millis"},"error":{"type":"text"},"tenant_id":{"type":"keyword"},"is_async":{"type":"boolean"},"remote_job":{"type":"flat_object"},"user":{"type":"nested","properties":{"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"backend_roles":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"roles":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"custom_attribute_names":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}},"response":{"type":"flat_object"}}}`,
	osMLConfigIndex:    `{"_meta":{"schema_version":5},"properties":{"master_key":{"type":"keyword"},"config_type":{"type":"keyword"},"tenant_id":{"type":"keyword"},"ml_configuration":{"type":"flat_object"},"create_time":{"type":"date","format":"strict_date_time||epoch_millis"},"last_updated_time":{"type":"date","format":"strict_date_time||epoch_millis"}}}`,
}

// osMLProtocols are the connector protocols ML Commons 3.10.1 accepts, in
// the order of its error message.
var osMLProtocols = []string{"aws_sigv4", "http", "google_cloud", "mcp_sse", "mcp_streamable_http"}

// osMLTrustedDefault is plugins.ml_commons.trusted_connector_endpoints_regex
// by default.
var osMLTrustedDefault = []string{
	`^https://runtime\.sagemaker\.[a-z]{2,4}-[a-z]+(-[a-z]+)?-[0-9]+\.amazonaws\.com/.*$`,
	`^https://api\.sagemaker\.[a-z]{2,4}-[a-z]+(-[a-z]+)?-[0-9]+\.amazonaws\.com/.*$`,
	`^https://api\.openai\.com/.*$`,
	`^https://api\.cohere\.ai/.*$`,
	`^https://api\.deepseek\.com/.*$`,
	`^https://generativelanguage\.googleapis\.com/.*$`,
	`^https://([a-z0-9][a-z0-9-]*-)?aiplatform\.googleapis\.com/.*$`,
	`^https://bedrock-runtime\.[a-z]{2,4}-[a-z]+(-[a-z]+)?-[0-9]+\.amazonaws\.com/.*$`,
	`^https://bedrock-agent-runtime\.[a-z]{2,4}-[a-z]+(-[a-z]+)?-[0-9]+\.amazonaws\.com/.*$`,
	`^https://bedrock\.[a-z]{2,4}-[a-z]+(-[a-z]+)?-[0-9]+\.amazonaws\.com/.*$`,
	`^https://textract\.[a-z]{2,4}-[a-z]+(-[a-z]+)?-[0-9]+\.amazonaws\.com$`,
	`^https://comprehend\.[a-z]{2,4}-[a-z]+(-[a-z]+)?-[0-9]+\.amazonaws\.com$`,
	`^https://rekognition(-fips)?\.[a-z]{2,4}-[a-z]+(-[a-z]+)?-[0-9]+\.amazonaws\.com$`,
}

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) { a.mlRoutes() })
	osRegisterPlugin(osPlugin{Component: "opensearch-ml", Description: "machine learning plugin for opensearch"})
}

func (a *esAPI) mlRoutes() {
	const b = "/_plugins/_ml"
	r := func(methods, path, params string, h func(q *esReq) error) {
		a.route(methods, b+path, params, osObsOnly(h))
	}
	r("POST", "/model_groups/_register", "", a.mlGroupRegister)
	r("GET,POST", "/model_groups/_search", "source source_content_type", a.mlSearch(osMLGroupIndex))
	r("GET", "/model_groups/{id}", "", a.mlGroupGet)
	r("PUT", "/model_groups/{id}", "", a.mlGroupUpdate)
	r("DELETE", "/model_groups/{id}", "", a.mlGroupDelete)

	r("POST", "/connectors/_create", "", a.mlConnectorCreate)
	r("GET,POST", "/connectors/_search", "source source_content_type", a.mlSearch(osMLConnectorIndex))
	r("GET", "/connectors/{id}", "", a.mlConnectorGet)
	r("PUT", "/connectors/{id}", "", a.mlConnectorUpdate)
	r("DELETE", "/connectors/{id}", "", a.mlConnectorDelete)

	r("POST", "/models/_register", "deploy", a.mlModelRegister)
	r("POST", "/models/_upload", "deploy", a.mlModelRegister)
	r("GET,POST", "/models/_search", "source source_content_type", a.mlSearch(osMLModelIndex))
	r("GET", "/models/{id}", "", a.mlModelGet)
	r("PUT", "/models/{id}", "", a.mlModelUpdate)
	r("DELETE", "/models/{id}", "", a.mlModelDelete)
	r("POST", "/models/{id}/_deploy", "", a.mlModelDeploy)
	r("POST", "/models/{id}/_load", "", a.mlModelDeploy)
	r("POST", "/models/{id}/_undeploy", "", a.mlModelUndeploy)
	r("POST", "/models/{id}/_unload", "", a.mlModelUndeploy)
	r("POST", "/models/_undeploy", "", a.mlModelUndeploy)
	r("POST", "/models/_unload", "", a.mlModelUndeploy)
	r("POST", "/models/{id}/_predict", "", a.mlPredict)
	r("POST", "/_predict/{algorithm}/{id}", "", a.mlPredict)

	r("GET,POST", "/tasks/_search", "source source_content_type", a.mlSearch(osMLTaskIndex))
	r("GET", "/tasks/{id}", "", a.mlTaskGet)
	r("DELETE", "/tasks/{id}", "", a.mlTaskDelete)

	r("GET", "/profile", "view", a.mlProfile)
	r("GET", "/profile/models", "view", a.mlProfile)
	r("GET", "/profile/models/{model_id}", "view", a.mlProfile)
	r("GET", "/profile/tasks", "view", a.mlProfile)
	r("GET", "/profile/tasks/{task_id}", "view", a.mlProfile)

	r("GET", "/stats", "", a.mlStats)
	r("GET", "/stats/{stat}", "", a.mlStats)
	r("GET", "/{nodeId}/stats", "", a.mlStats)
	r("GET", "/{nodeId}/stats/{stat}", "", a.mlStats)
}

// ---------------- errors and bodies ----------------

func mlStatusErr(code int, format string, args ...any) *esError {
	return esErr(code, "status_exception", format, args...)
}

func mlIllegal(format string, args ...any) *esError {
	return esErr(400, "illegal_argument_exception", format, args...)
}

func mlEmpty(q *esReq) bool { return len(bytes.TrimSpace(q.body)) == 0 }

// mlBody parses the request's JSON object; an empty body is nil. A
// truncated body gets Jackson's error, as the plugin's parser reports it.
func mlBody(q *esReq) (map[string]any, error) {
	if mlEmpty(q) {
		return nil, nil
	}
	d := json.NewDecoder(bytes.NewReader(q.body))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			msg := fmt.Sprintf("Unexpected end-of-input within/between Object entries\n at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); byte offset: #%d]", len(q.body))
			e := esErr(400, "unexpected_end_of_input_exception", "%s", msg)
			e.Cause = esErr(400, "unexpected_end_of_input_exception", "%s", msg)
			return nil, e
		}
		return nil, esErr(400, "json_parse_exception", "%v", err)
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, esErr(400, "parsing_exception", "Failed to parse object: expecting token of type [START_OBJECT] but found [%s]", obsFromAny(v).tokenName())
	}
	return m, nil
}

// mlStr is a JSON value as the plugin's parser reads a text field.
func mlStr(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	}
	return scalarString(v)
}

func mlNow() int64 { return time.Now().UnixMilli() }

// ---------------- the indices, through the document API ----------------

// mlEnsure creates one of the plugin's indices, with its mapping, unless
// it exists.
func (a *esAPI) mlEnsure(ctx context.Context, index string) error {
	code, _, err := a.obsCall(ctx, "HEAD", "/"+index, nil)
	if err != nil || code == 200 {
		return err
	}
	var mp map[string]any
	if err := json.Unmarshal([]byte(osMLMappings[index]), &mp); err != nil {
		return err
	}
	expand := "0-1"
	if index == osMLConfigIndex {
		expand = "0-all"
	}
	code, m, err := a.obsCall(ctx, "PUT", "/"+index, map[string]any{
		"settings": map[string]any{"index": map[string]any{"number_of_shards": 1, "number_of_replicas": 0, "auto_expand_replicas": expand}},
		"mappings": mp,
	})
	if err != nil {
		return err
	}
	if code != 200 && obsGet(m, "error.type") != "resource_already_exists_exception" {
		return obsCallErr(code, m)
	}
	return nil
}

func mlDocPath(index, id string) string { return "/" + index + "/_doc/" + url.PathEscape(id) }

// mlGet reads a document's _source; nil when it (or its index) is missing.
func (a *esAPI) mlGet(ctx context.Context, index, id string) (map[string]any, error) {
	if id == "" {
		return nil, nil
	}
	code, m, err := a.obsCall(ctx, "GET", mlDocPath(index, id), nil)
	if err != nil {
		return nil, err
	}
	if code == 404 || m["found"] == false {
		return nil, nil
	}
	if code != 200 {
		return nil, obsCallErr(code, m)
	}
	src, _ := m["_source"].(map[string]any)
	return src, nil
}

// mlPut writes a whole document (creating the index), refreshed, and
// returns the index response.
func (a *esAPI) mlPut(ctx context.Context, index, id string, doc any) (map[string]any, error) {
	if err := a.mlEnsure(ctx, index); err != nil {
		return nil, err
	}
	code, m, err := a.obsCall(ctx, "PUT", mlDocPath(index, id)+"?refresh=true", doc)
	if err != nil {
		return nil, err
	}
	if code != 200 && code != 201 {
		return nil, obsCallErr(code, m)
	}
	return m, nil
}

// mlPatch merges fields into a document, refreshed.
func (a *esAPI) mlPatch(ctx context.Context, index, id string, fields any) (map[string]any, error) {
	code, m, err := a.obsCall(ctx, "POST", "/"+index+"/_update/"+url.PathEscape(id)+"?refresh=true", map[string]any{"doc": fields})
	if err != nil {
		return nil, err
	}
	if code != 200 {
		return nil, obsCallErr(code, m)
	}
	return m, nil
}

// mlDelete deletes a document, refreshed, and returns the delete response
// (result not_found for a missing one, as the plugin passes it on).
func (a *esAPI) mlDelete(ctx context.Context, index, id string) (map[string]any, error) {
	if err := a.mlEnsure(ctx, index); err != nil {
		return nil, err
	}
	code, m, err := a.obsCall(ctx, "DELETE", mlDocPath(index, id)+"?refresh=true", nil)
	if err != nil {
		return nil, err
	}
	if code != 200 && !(code == 404 && m["result"] == "not_found") {
		return nil, obsCallErr(code, m)
	}
	if m["result"] == "not_found" {
		// OpenSearch's delete of a missing doc is still a replicated write
		m["_shards"] = map[string]any{"total": 1, "successful": 1, "failed": 0}
		m["forced_refresh"] = true
		if m["_version"] == nil {
			m["_version"] = 1
		}
		if m["_seq_no"] == nil {
			m["_seq_no"], m["_primary_term"] = 0, 1
		}
	}
	return m, nil
}

type mlHit struct {
	id  string
	src map[string]any
}

// mlFind searches one of the plugin's indices; a missing index has no hits.
func (a *esAPI) mlFind(ctx context.Context, index string, query any, size int, sort any) ([]mlHit, error) {
	body := map[string]any{"query": query, "size": size}
	if sort != nil {
		body["sort"] = sort
	}
	code, m, err := a.obsCall(ctx, "POST", "/"+index+"/_search", body)
	if err != nil {
		return nil, err
	}
	if code == 404 {
		return nil, nil
	}
	if code != 200 {
		return nil, obsCallErr(code, m)
	}
	var out []mlHit
	hits, _ := obsGet(m, "hits.hits").([]any)
	for _, h := range hits {
		hm, _ := h.(map[string]any)
		id, _ := hm["_id"].(string)
		src, _ := hm["_source"].(map[string]any)
		out = append(out, mlHit{id, src})
	}
	return out, nil
}

// ---------------- settings ----------------

// mlSetting is a cluster setting's value (transient over persistent).
func (a *esAPI) mlSetting(ctx context.Context, key string) (string, bool) {
	r, err := a.loadClusterSettings(ctx)
	if err != nil {
		return "", false
	}
	if v, ok := r.Transient[key]; ok {
		return v, true
	}
	v, ok := r.Persistent[key]
	return v, ok
}

func (a *esAPI) mlTrusted(ctx context.Context) []string {
	v, ok := a.mlSetting(ctx, "plugins.ml_commons.trusted_connector_endpoints_regex")
	if !ok {
		return osMLTrustedDefault
	}
	var l []string
	if strings.HasPrefix(strings.TrimSpace(v), "[") && json.Unmarshal([]byte(v), &l) == nil {
		return l
	}
	return []string{v}
}

// ---------------- per-node state: master key cache, counters ----------------

type osMLNodeState struct {
	mu       sync.Mutex
	key      []byte
	requests int64
	failures int64
	algos    map[string]map[string]int64 // algorithm -> action -> count
	models   map[string]map[string]int64 // model -> action -> count
	predict  map[string][]float64        // model -> predict request ms
	infer    map[string][]float64        // model -> remote inference ms
}

var osMLStates sync.Map // *esAPI -> *osMLNodeState

func (a *esAPI) mlState() *osMLNodeState {
	if s, ok := osMLStates.Load(a); ok {
		return s.(*osMLNodeState)
	}
	s, _ := osMLStates.LoadOrStore(a, &osMLNodeState{algos: map[string]map[string]int64{}, models: map[string]map[string]int64{},
		predict: map[string][]float64{}, infer: map[string][]float64{}})
	return s.(*osMLNodeState)
}

// count records an ML action request, as ML Commons' stats do.
func (a *esAPI) mlCount(action, model string, failed bool) {
	s := a.mlState()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests++
	if failed {
		s.failures++
	}
	if s.algos["remote"] == nil {
		s.algos["remote"] = map[string]int64{}
	}
	s.algos["remote"][action]++
	if model != "" {
		if s.models[model] == nil {
			s.models[model] = map[string]int64{}
		}
		s.models[model][action]++
	}
}

// ---------------- credentials ----------------

// mlMasterKey is the 256-bit key in .plugins-ml-config/master_key, created
// on first use as ML Commons does.
func (a *esAPI) mlMasterKey(ctx context.Context) ([]byte, error) {
	s := a.mlState()
	s.mu.Lock()
	k := s.key
	s.mu.Unlock()
	if k != nil {
		return k, nil
	}
	for try := 0; try < 3; try++ {
		src, err := a.mlGet(ctx, osMLConfigIndex, "master_key")
		if err != nil {
			return nil, err
		}
		if src != nil {
			k, err := base64.StdEncoding.DecodeString(mlStr(src["master_key"]))
			if err != nil || len(k) != 32 {
				return nil, esErr(500, "m_l_exception", "invalid ML master key")
			}
			s.mu.Lock()
			s.key = k
			s.mu.Unlock()
			return k, nil
		}
		if err := a.mlEnsure(ctx, osMLConfigIndex); err != nil {
			return nil, err
		}
		nk := make([]byte, 32)
		rand.Read(nk)
		code, m, err := a.obsCall(ctx, "PUT", mlDocPath(osMLConfigIndex, "master_key")+"?op_type=create&refresh=true",
			obsObj{{"master_key", base64.StdEncoding.EncodeToString(nk)}, {"create_time", mlNow()}})
		if err != nil {
			return nil, err
		}
		if code != 200 && code != 201 && code != 409 {
			return nil, obsCallErr(code, m)
		}
	}
	return nil, esErr(500, "m_l_exception", "ML master key not available")
}

func (a *esAPI) mlEncrypt(ctx context.Context, plain string) (string, error) {
	k, err := a.mlMasterKey(ctx)
	if err != nil {
		return "", err
	}
	blk, _ := aes.NewCipher(k)
	g, _ := cipher.NewGCM(blk)
	nonce := make([]byte, g.NonceSize())
	rand.Read(nonce)
	return base64.StdEncoding.EncodeToString(g.Seal(nonce, nonce, []byte(plain), nil)), nil
}

func (a *esAPI) mlDecrypt(ctx context.Context, enc string) (string, error) {
	k, err := a.mlMasterKey(ctx)
	if err != nil {
		return "", err
	}
	b, err := base64.StdEncoding.DecodeString(enc)
	blk, _ := aes.NewCipher(k)
	g, _ := cipher.NewGCM(blk)
	if err != nil || len(b) < g.NonceSize() {
		return "", esErr(500, "m_l_exception", "Failed to decrypt connector credential")
	}
	p, err := g.Open(nil, b[:g.NonceSize()], b[g.NonceSize():], nil)
	if err != nil {
		return "", esErr(500, "m_l_exception", "Failed to decrypt connector credential")
	}
	return string(p), nil
}

// ---------------- model groups ----------------

var osMLAccessFields = []string{"access_mode", "backend_roles", "add_all_backend_roles"}

func mlNoAccessControl(m map[string]any) error {
	for _, f := range osMLAccessFields {
		if _, ok := m[f]; ok {
			return mlIllegal("You cannot specify model access control parameters because the Security plugin or model access control is disabled on your cluster.")
		}
	}
	return nil
}

// mlGroupByName is the id of the model group with this name, or "".
func (a *esAPI) mlGroupByName(ctx context.Context, name string) (string, map[string]any, error) {
	hits, err := a.mlFind(ctx, osMLGroupIndex, map[string]any{"term": map[string]any{"name.keyword": name}}, 1, nil)
	if err != nil || len(hits) == 0 {
		return "", nil, err
	}
	return hits[0].id, hits[0].src, nil
}

// mlNewGroup stores a new model group.
func (a *esAPI) mlNewGroup(ctx context.Context, name, desc string) (string, error) {
	id := obsAutoID()
	now := mlNow()
	doc := obsObj{{"name", name}}
	if desc != "" {
		doc = append(doc, obsKV{"description", desc})
	}
	doc = append(doc, obsKV{"latest_version", 0}, obsKV{"access", "public"}, obsKV{"created_time", now}, obsKV{"last_updated_time", now})
	_, err := a.mlPut(ctx, osMLGroupIndex, id, doc)
	return id, err
}

func (a *esAPI) mlGroupRegister(q *esReq) error {
	if mlEmpty(q) {
		return esErr(400, "parse_exception", "Model group request has empty body")
	}
	m, err := mlBody(q)
	if err != nil {
		return err
	}
	if err := mlNoAccessControl(m); err != nil {
		return err
	}
	name := mlStr(m["name"])
	if m["name"] == nil {
		return esErr(500, "null_pointer_exception", "model group name must not be null")
	}
	if id, _, err := a.mlGroupByName(q.ctx, name); err != nil {
		return err
	} else if id != "" {
		return mlIllegal("The name you provided is already being used by a model group with ID: %s.", id)
	}
	id, err := a.mlNewGroup(q.ctx, name, mlStr(m["description"]))
	if err != nil {
		return err
	}
	return q.ok(obsObj{{"model_group_id", id}, {"status", "CREATED"}})
}

func mlGroupMissing(id string) *esError {
	return mlStatusErr(404, "Failed to find model group with the provided model group id: %s", id)
}

func (a *esAPI) mlGroupGet(q *esReq) error {
	id := q.vars["id"]
	src, err := a.mlGet(q.ctx, osMLGroupIndex, id)
	if err != nil {
		return err
	}
	if src == nil {
		return mlGroupMissing(id)
	}
	return q.ok(src)
}

func (a *esAPI) mlGroupUpdate(q *esReq) error {
	if mlEmpty(q) {
		return esErr(500, "i_o_exception", "Model group request has empty body")
	}
	m, err := mlBody(q)
	if err != nil {
		return err
	}
	if err := mlNoAccessControl(m); err != nil {
		return err
	}
	id := q.vars["id"]
	src, err := a.mlGet(q.ctx, osMLGroupIndex, id)
	if err != nil {
		return err
	}
	if src == nil {
		return mlGroupMissing(id)
	}
	patch := map[string]any{}
	if m["name"] != nil {
		name := mlStr(m["name"])
		if other, _, err := a.mlGroupByName(q.ctx, name); err != nil {
			return err
		} else if other != "" && other != id {
			return mlIllegal("The name you provided is already being used by another model with ID: %s. Please provide a different name", other)
		}
		patch["name"] = name
	}
	if m["description"] != nil {
		patch["description"] = mlStr(m["description"])
	}
	patch["last_updated_time"] = mlNow()
	if _, err := a.mlPatch(q.ctx, osMLGroupIndex, id, patch); err != nil {
		return err
	}
	return q.ok(obsObj{{"status", "Updated"}})
}

func (a *esAPI) mlGroupDelete(q *esReq) error {
	id := q.vars["id"]
	hits, err := a.mlFind(q.ctx, osMLModelIndex, map[string]any{"term": map[string]any{"model_group_id": id}}, 1, nil)
	if err != nil {
		return err
	}
	if len(hits) > 0 {
		return mlStatusErr(409, "Cannot delete the model group when it has associated model versions")
	}
	r, err := a.mlDelete(q.ctx, osMLGroupIndex, id)
	if err != nil {
		return err
	}
	return q.ok(r)
}

// ---------------- search ----------------

// mlSourceSpec reads a search's _source into includes/excludes; off when
// _source is false.
func mlSourceSpec(v any) (incl, excl []string, off bool) {
	strs := func(x any) []string {
		switch y := x.(type) {
		case string:
			return []string{y}
		case []any:
			var out []string
			for _, e := range y {
				out = append(out, mlStr(e))
			}
			return out
		}
		return nil
	}
	switch x := v.(type) {
	case bool:
		return nil, nil, !x
	case string, []any:
		return strs(x), nil, false
	case map[string]any:
		incl = append(strs(x["includes"]), strs(x["include"])...)
		excl = append(strs(x["excludes"]), strs(x["exclude"])...)
	}
	return incl, excl, false
}

var osMLEmptySearch = map[string]any{"took": 0, "timed_out": false,
	"_shards": map[string]any{"total": 0, "successful": 0, "skipped": 0, "failed": 0},
	"hits":    map[string]any{"total": map[string]any{"value": 0, "relation": "eq"}, "max_score": nil, "hits": []any{}}}

// mlSearch is the plugin's search over one of its indices: the request's
// query DSL on the index, with credentials excluded from _source and
// hidden models filtered out.
func (a *esAPI) mlSearch(index string) func(q *esReq) error {
	return func(q *esReq) error {
		if mlEmpty(q) && q.param("source") != "" {
			q.body = []byte(q.param("source"))
		}
		if mlEmpty(q) {
			return esErr(400, "parse_exception", "request body or source parameter is required")
		}
		body, err := mlBody(q)
		if err != nil {
			return err
		}
		hide := ""
		switch index {
		case osMLConnectorIndex:
			hide = "credential"
		case osMLModelIndex:
			hide = "connector.credential"
			query := body["query"]
			if query == nil {
				query = map[string]any{"match_all": map[string]any{}}
			}
			body["query"] = map[string]any{"bool": map[string]any{"must": []any{query}, "filter": []any{
				map[string]any{"bool": map[string]any{"should": []any{
					map[string]any{"term": map[string]any{"is_hidden": false}},
					map[string]any{"bool": map[string]any{"must_not": []any{map[string]any{"exists": map[string]any{"field": "is_hidden"}}}}},
				}, "minimum_should_match": 1}}}}}
		}
		if hide != "" {
			incl, excl, off := mlSourceSpec(body["_source"])
			for _, f := range incl {
				if f == hide {
					return mlIllegal("The same entry [%s] cannot be both included and excluded in _source.", hide)
				}
			}
			if !off {
				src := map[string]any{"excludes": append(excl, hide)}
				if len(incl) > 0 {
					src["includes"] = incl
				}
				body["_source"] = src
			}
		}
		// the plugin's searches always ask for versions and seq_no
		body["version"] = true
		body["seq_no_primary_term"] = true
		code, m, err := a.obsCall(q.ctx, "POST", "/"+index+"/_search", body)
		if err != nil {
			return err
		}
		if code == 404 && obsGet(m, "error.type") == "index_not_found_exception" {
			return q.ok(osMLEmptySearch)
		}
		if code != 200 {
			return obsCallErr(code, m)
		}
		return q.ok(m)
	}
}

// ---------------- connectors ----------------

// mlParseConnector validates a connector body and returns the document to
// store (credentials encrypted). standalone: a connector of its own, which
// also needs a version and credentials; else a model's inline connector.
func (a *esAPI) mlParseConnector(ctx context.Context, m map[string]any, standalone bool) (obsObj, error) {
	rawActions, _ := m["actions"].([]any)
	var actions []any
	for _, ra := range rawActions {
		am, _ := ra.(map[string]any)
		at := strings.ToUpper(mlStr(am["action_type"]))
		switch at {
		case "PREDICT", "EXECUTE", "BATCH_PREDICT", "CANCEL_BATCH_PREDICT", "BATCH_PREDICT_STATUS":
		case "":
			return nil, mlIllegal("action type can't be null")
		default:
			return nil, mlIllegal("No enum constant org.opensearch.ml.common.connector.ConnectorAction.ActionType.%s", at)
		}
		act := obsObj{{"action_type", at}}
		if am["method"] != nil {
			act = append(act, obsKV{"method", mlStr(am["method"])})
		}
		if am["url"] != nil {
			act = append(act, obsKV{"url", mlStr(am["url"])})
		}
		if h, ok := am["headers"].(map[string]any); ok {
			hs := obsObj{}
			for _, k := range sortedKeys(h) {
				hs = append(hs, obsKV{k, mlStr(h[k])})
			}
			act = append(act, obsKV{"headers", hs})
		}
		for _, f := range []string{"request_body", "pre_process_function", "post_process_function"} {
			if am[f] != nil {
				act = append(act, obsKV{f, mlStr(am[f])})
			}
		}
		if am["url"] == nil {
			return nil, mlIllegal("url can't be null")
		}
		if am["method"] == nil {
			return nil, mlIllegal("method can't be null")
		}
		actions = append(actions, act)
	}
	if m["name"] == nil {
		return nil, mlIllegal("Connector name is null")
	}
	if standalone && m["version"] == nil {
		return nil, mlIllegal("Connector version is null")
	}
	proto := mlStr(m["protocol"])
	if m["protocol"] == nil {
		return nil, mlIllegal("Connector protocol is null")
	}
	if err := mlCheckProtocol(proto); err != nil {
		return nil, err
	}
	cred, _ := m["credential"].(map[string]any)
	if standalone && len(cred) == 0 {
		return nil, mlIllegal("Connector credential is null or empty list")
	}
	if len(actions) == 0 {
		return nil, mlIllegal("No actions configured for this connector")
	}
	if err := a.mlCheckTrusted(ctx, actions); err != nil {
		return nil, err
	}
	doc := obsObj{{"name", mlStr(m["name"])}}
	if m["version"] != nil {
		doc = append(doc, obsKV{"version", mlStr(m["version"])})
	}
	if m["description"] != nil {
		doc = append(doc, obsKV{"description", mlStr(m["description"])})
	}
	doc = append(doc, obsKV{"protocol", proto})
	if p, ok := m["parameters"].(map[string]any); ok {
		doc = append(doc, obsKV{"parameters", mlStringMap(p)})
	} else if standalone {
		doc = append(doc, obsKV{"parameters", obsObj{}})
	}
	if len(cred) > 0 {
		enc, err := a.mlEncryptMap(ctx, cred)
		if err != nil {
			return nil, err
		}
		doc = append(doc, obsKV{"credential", enc})
	}
	doc = append(doc, obsKV{"actions", actions})
	if cc, ok := m["client_config"].(map[string]any); ok {
		doc = append(doc, obsKV{"client_config", cc})
	}
	return doc, nil
}

func mlCheckProtocol(p string) error {
	for _, ok := range osMLProtocols {
		if p == ok {
			return nil
		}
	}
	return mlIllegal("Unsupported connector protocol. Please use one of [%s]", strings.Join(osMLProtocols, ", "))
}

func (a *esAPI) mlCheckTrusted(ctx context.Context, actions []any) error {
	var res []*regexp.Regexp
	for _, p := range a.mlTrusted(ctx) {
		if re, err := regexp.Compile("^(?:" + p + ")$"); err == nil {
			res = append(res, re)
		}
	}
	for _, act := range actions {
		u := ""
		for _, kv := range act.(obsObj) {
			if kv.k == "url" {
				u, _ = kv.v.(string)
			}
		}
		ok := false
		for _, re := range res {
			if re.MatchString(u) {
				ok = true
				break
			}
		}
		if !ok {
			return mlIllegal("Connector URL is not matching the trusted connector endpoint regex")
		}
	}
	return nil
}

// mlStringMap renders a parameter map as the plugin's Map<String,String>.
func mlStringMap(p map[string]any) obsObj {
	out := obsObj{}
	for _, k := range sortedKeys(p) {
		out = append(out, obsKV{k, mlStr(p[k])})
	}
	return out
}

func (a *esAPI) mlEncryptMap(ctx context.Context, cred map[string]any) (obsObj, error) {
	out := obsObj{}
	for _, k := range sortedKeys(cred) {
		e, err := a.mlEncrypt(ctx, mlStr(cred[k]))
		if err != nil {
			return nil, err
		}
		out = append(out, obsKV{k, e})
	}
	return out, nil
}

func (a *esAPI) mlConnectorCreate(q *esReq) error {
	if mlEmpty(q) {
		return esErr(500, "i_o_exception", "Create Connector request has empty body")
	}
	m, err := mlBody(q)
	if err != nil {
		return err
	}
	if err := mlNoAccessControl(m); err != nil {
		return err
	}
	doc, err := a.mlParseConnector(q.ctx, m, true)
	if err != nil {
		return err
	}
	now := mlNow()
	doc = append(doc, obsKV{"created_time", now}, obsKV{"last_updated_time", now})
	id := obsAutoID()
	if _, err := a.mlPut(q.ctx, osMLConnectorIndex, id, doc); err != nil {
		return err
	}
	return q.ok(obsObj{{"connector_id", id}})
}

func mlConnectorMissing(id string) *esError {
	return mlStatusErr(404, "Failed to find connector with the provided connector id: %s", id)
}

func (a *esAPI) mlConnectorGet(q *esReq) error {
	id := q.vars["id"]
	src, err := a.mlGet(q.ctx, osMLConnectorIndex, id)
	if err != nil {
		return err
	}
	if src == nil {
		return mlConnectorMissing(id)
	}
	delete(src, "credential")
	return q.ok(src)
}

// mlModelsUsing lists the models (oldest first) whose connector_id is id,
// only the deployed ones if deployed.
func (a *esAPI) mlModelsUsing(ctx context.Context, id string, deployed bool) ([]string, error) {
	// connector_id is not in the plugin's mapping: dynamic text+keyword
	query := map[string]any{"term": map[string]any{"connector_id.keyword": id}}
	if deployed {
		query = map[string]any{"bool": map[string]any{"filter": []any{query,
			map[string]any{"terms": map[string]any{"model_state": []any{"DEPLOYED", "DEPLOYING", "PARTIALLY_DEPLOYED"}}}}}}
	}
	hits, err := a.mlFind(ctx, osMLModelIndex, query, 10000, []any{map[string]any{"created_time": "asc"}})
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, h := range hits {
		ids = append(ids, h.id)
	}
	return ids, nil
}

func (a *esAPI) mlConnectorUpdate(q *esReq) error {
	if mlEmpty(q) {
		return esErr(400, "parse_exception", "Failed to update connector: Request body is empty")
	}
	m, err := mlBody(q)
	if err != nil {
		return err
	}
	id := q.vars["id"]
	src, err := a.mlGet(q.ctx, osMLConnectorIndex, id)
	if err != nil {
		return err
	}
	if src == nil {
		return mlConnectorMissing(id)
	}
	if m["protocol"] != nil {
		if err := mlCheckProtocol(mlStr(m["protocol"])); err != nil {
			return err
		}
	}
	if ids, err := a.mlModelsUsing(q.ctx, id, true); err != nil {
		return err
	} else if len(ids) > 0 {
		return mlStatusErr(400, "%d models are still using this connector, please undeploy the models first: [%s]", len(ids), strings.Join(ids, ", "))
	}
	doc, err := a.mlMergeConnector(q.ctx, src, m)
	if err != nil {
		return err
	}
	doc["last_updated_time"] = mlNow()
	r, err := a.mlPut(q.ctx, osMLConnectorIndex, id, doc)
	if err != nil {
		return err
	}
	return q.ok(r)
}

// mlMergeConnector applies an update to a stored connector: given fields
// replace stored ones; credentials are encrypted.
func (a *esAPI) mlMergeConnector(ctx context.Context, src, m map[string]any) (map[string]any, error) {
	doc := map[string]any{}
	for k, v := range src {
		doc[k] = v
	}
	for _, f := range []string{"name", "description", "version", "protocol"} {
		if m[f] != nil {
			doc[f] = mlStr(m[f])
		}
	}
	if p, ok := m["parameters"].(map[string]any); ok {
		doc["parameters"] = mlStringMap(p)
	}
	if c, ok := m["credential"].(map[string]any); ok {
		enc, err := a.mlEncryptMap(ctx, c)
		if err != nil {
			return nil, err
		}
		doc["credential"] = enc
	}
	if acts, ok := m["actions"].([]any); ok {
		pm := map[string]any{"name": "x", "protocol": "http", "actions": acts}
		parsed, err := a.mlParseConnector(ctx, pm, false)
		if err != nil {
			return nil, err
		}
		for _, kv := range parsed {
			if kv.k == "actions" {
				doc["actions"] = kv.v
			}
		}
	}
	if cc, ok := m["client_config"].(map[string]any); ok {
		doc["client_config"] = cc
	}
	return doc, nil
}

func (a *esAPI) mlConnectorDelete(q *esReq) error {
	id := q.vars["id"]
	ids, err := a.mlModelsUsing(q.ctx, id, false)
	if err != nil {
		return err
	}
	if len(ids) > 0 {
		return mlStatusErr(409, "%d models are still using this connector, please delete or update the models first: [%s]", len(ids), strings.Join(ids, ", "))
	}
	r, err := a.mlDelete(q.ctx, osMLConnectorIndex, id)
	if err != nil {
		return err
	}
	return q.ok(r)
}

// ---------------- tasks ----------------

func (a *esAPI) mlNodeIDs(ctx context.Context) []string {
	var out []string
	for _, ni := range a.liveNodes(ctx) {
		out = append(out, esNodeID(ni.ID))
	}
	sort.Strings(out)
	return out
}

// mlNewTask stores a task in state CREATED.
func (a *esAPI) mlNewTask(ctx context.Context, modelID, typ, fn string, async bool, nodes []string) (string, error) {
	id := obsAutoID()
	now := mlNow()
	doc := obsObj{}
	if modelID != "" {
		doc = append(doc, obsKV{"model_id", modelID})
	}
	doc = append(doc, obsKV{"task_type", typ}, obsKV{"function_name", fn}, obsKV{"state", "CREATED"},
		obsKV{"worker_node", nodes}, obsKV{"create_time", now}, obsKV{"last_update_time", now}, obsKV{"is_async", async})
	_, err := a.mlPut(ctx, osMLTaskIndex, id, doc)
	return id, err
}

func (a *esAPI) mlTaskGet(q *esReq) error {
	src, err := a.mlGet(q.ctx, osMLTaskIndex, q.vars["id"])
	if err != nil {
		return err
	}
	if src == nil {
		return mlStatusErr(404, "Failed to find task")
	}
	return q.ok(src)
}

func (a *esAPI) mlTaskDelete(q *esReq) error {
	id := q.vars["id"]
	src, err := a.mlGet(q.ctx, osMLTaskIndex, id)
	if err != nil {
		return err
	}
	if src == nil {
		return mlStatusErr(404, "Failed to find task")
	}
	r, err := a.mlDelete(q.ctx, osMLTaskIndex, id)
	if err != nil {
		return err
	}
	return q.ok(r)
}

// ---------------- models ----------------

const osMLLocalDisabled = `Local Model is currently disabled. To enable it, update the setting "plugins.ml_commons.local_model.enabled" to true.`

func (a *esAPI) mlModelRegister(q *esReq) error {
	if mlEmpty(q) {
		return esErr(400, "parse_exception", "request body is required")
	}
	m, err := mlBody(q)
	if err != nil {
		return err
	}
	fn := strings.ToUpper(mlStr(m["function_name"]))
	if m["name"] == nil {
		return mlIllegal("model name is null")
	}
	name := mlStr(m["name"])
	desc := mlStr(m["description"])
	if fn != "REMOTE" {
		return a.mlRegisterLocal(q, m, fn)
	}
	if err := mlNoAccessControl(m); err != nil {
		return err
	}
	connID := mlStr(m["connector_id"])
	cm, _ := m["connector"].(map[string]any)
	var inline obsObj
	switch {
	case connID != "":
		c, err := a.mlGet(q.ctx, osMLConnectorIndex, connID)
		if err != nil {
			return err
		}
		if c == nil {
			return mlStatusErr(404, "Failed to find connector:%s", connID)
		}
	case cm != nil:
		inline, err = a.mlParseConnector(q.ctx, cm, false)
		if err != nil {
			return err
		}
	default:
		return mlIllegal("You must provide connector content when creating a remote model without connector id!")
	}
	gid := mlStr(m["model_group_id"])
	var group map[string]any
	if gid != "" {
		if group, err = a.mlGet(q.ctx, osMLGroupIndex, gid); err != nil {
			return err
		}
		if group == nil {
			// OpenSearch has already made the register task, and fails it
			tid, err := a.mlNewTask(q.ctx, "", "REGISTER_MODEL", "REMOTE", false, []string{esNodeID(a.n.ID())})
			if err != nil {
				return err
			}
			if _, err := a.mlPatch(q.ctx, osMLTaskIndex, tid, map[string]any{"state": "FAILED", "error": "Model group not found", "last_update_time": mlNow()}); err != nil {
				return err
			}
			return esErr(500, "m_l_resource_not_found_exception", "Model Group Response is empty for %s", gid)
		}
	} else {
		if gid, group, err = a.mlGroupByName(q.ctx, name); err != nil {
			return err
		}
		if gid == "" {
			if gid, err = a.mlNewGroup(q.ctx, name, desc); err != nil {
				return err
			}
			group = map[string]any{"latest_version": 0}
		}
	}
	ver, _ := strconv.Atoi(mlStr(group["latest_version"]))
	ver++
	if _, err := a.mlPatch(q.ctx, osMLGroupIndex, gid, map[string]any{"latest_version": ver, "last_updated_time": mlNow()}); err != nil {
		return err
	}
	local := []string{esNodeID(a.n.ID())}
	tid, err := a.mlNewTask(q.ctx, "", "REGISTER_MODEL", "REMOTE", false, local)
	if err != nil {
		return err
	}
	now := mlNow()
	doc := obsObj{{"name", name}, {"model_group_id", gid}, {"algorithm", "REMOTE"}, {"model_version", strconv.Itoa(ver)}}
	if desc != "" {
		doc = append(doc, obsKV{"description", desc})
	}
	doc = append(doc, obsKV{"model_state", "REGISTERED"}, obsKV{"created_time", now}, obsKV{"last_updated_time", now}, obsKV{"is_hidden", false})
	for _, f := range []string{"interface", "rate_limiter", "guardrails", "model_config"} {
		if m[f] != nil {
			doc = append(doc, obsKV{f, m[f]})
		}
	}
	if m["is_enabled"] != nil {
		doc = append(doc, obsKV{"is_enabled", m["is_enabled"]})
	}
	if connID != "" {
		doc = append(doc, obsKV{"connector_id", connID})
	} else {
		doc = append(doc, obsKV{"connector", inline})
	}
	mid := obsAutoID()
	if _, err := a.mlPut(q.ctx, osMLModelIndex, mid, doc); err != nil {
		return err
	}
	if _, err := a.mlPatch(q.ctx, osMLTaskIndex, tid, map[string]any{"state": "COMPLETED", "model_id": mid, "last_update_time": mlNow()}); err != nil {
		return err
	}
	a.mlCount("register", "", false)
	if q.boolParam("deploy", false) {
		src, err := a.mlGet(q.ctx, osMLModelIndex, mid)
		if err != nil {
			return err
		}
		if _, err := a.mlDeploy(q.ctx, mid, src); err != nil {
			return err
		}
	}
	return q.ok(obsObj{{"task_id", tid}, {"status", "CREATED"}, {"model_id", mid}})
}

// mlRegisterLocal answers a pre-trained or uploaded model: Brief runs no
// local models, so it is OpenSearch with local models disabled. With
// local_model.enabled set true explicitly, the register task fails as
// OpenSearch's does for a model it cannot fetch.
func (a *esAPI) mlRegisterLocal(q *esReq, m map[string]any, fn string) error {
	if m["url"] != nil {
		return mlIllegal("To upload custom model user needs to enable allow_registering_model_via_url settings. Otherwise please use OpenSearch pre-trained models.")
	}
	if v, ok := a.mlSetting(q.ctx, "plugins.ml_commons.local_model.enabled"); !ok || v != "true" {
		return mlStatusErr(400, "%s", osMLLocalDisabled)
	}
	if fn == "" {
		fn = "TEXT_EMBEDDING"
	}
	tid, err := a.mlNewTask(q.ctx, "", "REGISTER_MODEL", fn, true, []string{esNodeID(a.n.ID())})
	if err != nil {
		return err
	}
	if _, err := a.mlPatch(q.ctx, osMLTaskIndex, tid, map[string]any{"state": "FAILED", "last_update_time": mlNow(),
		"error": "This model is not in the pre-trained model list, please check your parameters."}); err != nil {
		return err
	}
	return q.ok(obsObj{{"task_id", tid}, {"status", "CREATED"}})
}

func mlModelMissing() *esError { return mlStatusErr(404, "Failed to find model") }

func mlDeployed(state string) bool {
	return state == "DEPLOYED" || state == "DEPLOYING" || state == "PARTIALLY_DEPLOYED"
}

// mlRewrite stores a model document with changes: set fields, and drop
// fields whose value is nil.
func (a *esAPI) mlRewrite(ctx context.Context, id string, src map[string]any, set map[string]any) (map[string]any, map[string]any, error) {
	doc := map[string]any{}
	for k, v := range src {
		doc[k] = v
	}
	for k, v := range set {
		if v == nil {
			delete(doc, k)
		} else {
			doc[k] = v
		}
	}
	r, err := a.mlPut(ctx, osMLModelIndex, id, doc)
	return doc, r, err
}

// mlDeploy deploys a remote model to every live node: a DEPLOY_MODEL task,
// the model through DEPLOYING to DEPLOYED. A remote model is a connector,
// so deploying it is its state.
func (a *esAPI) mlDeploy(ctx context.Context, id string, src map[string]any) (string, error) {
	nodes := a.mlNodeIDs(ctx)
	tid, err := a.mlNewTask(ctx, id, "DEPLOY_MODEL", mlStr(src["algorithm"]), true, nodes)
	if err != nil {
		return "", err
	}
	src, _, err = a.mlRewrite(ctx, id, src, map[string]any{"model_state": "DEPLOYING", "planning_worker_node_count": len(nodes),
		"planning_worker_nodes": nodes, "deploy_to_all_nodes": true, "last_updated_time": mlNow()})
	if err != nil {
		return "", err
	}
	now := mlNow()
	if _, _, err = a.mlRewrite(ctx, id, src, map[string]any{"model_state": "DEPLOYED", "current_worker_node_count": len(nodes),
		"auto_redeploy_retry_times": 0, "last_deployed_time": now, "last_updated_time": now}); err != nil {
		return "", err
	}
	if _, err := a.mlPatch(ctx, osMLTaskIndex, tid, map[string]any{"state": "COMPLETED", "last_update_time": mlNow()}); err != nil {
		return "", err
	}
	a.mlCount("deploy", id, false)
	return tid, nil
}

func (a *esAPI) mlModelDeploy(q *esReq) error {
	id := q.vars["id"]
	src, err := a.mlGet(q.ctx, osMLModelIndex, id)
	if err != nil {
		return err
	}
	if src == nil {
		return mlModelMissing()
	}
	if mlStr(src["algorithm"]) != "REMOTE" {
		return mlStatusErr(400, "%s", osMLLocalDisabled)
	}
	tid, err := a.mlDeploy(q.ctx, id, src)
	if err != nil {
		return err
	}
	return q.ok(obsObj{{"task_id", tid}, {"task_type", "DEPLOY_MODEL"}, {"status", "COMPLETED"}})
}

func (a *esAPI) mlModelUndeploy(q *esReq) error {
	var ids []string
	single := q.vars["id"]
	if single != "" {
		ids = []string{single}
	} else {
		m, err := mlBody(q)
		if err != nil {
			return err
		}
		if l, ok := m["model_ids"].([]any); ok {
			for _, x := range l {
				ids = append(ids, mlStr(x))
			}
		} else {
			hits, err := a.mlFind(q.ctx, osMLModelIndex, map[string]any{"terms": map[string]any{"model_state": []any{"DEPLOYED", "DEPLOYING", "PARTIALLY_DEPLOYED"}}}, 10000, nil)
			if err != nil {
				return err
			}
			for _, h := range hits {
				ids = append(ids, h.id)
			}
		}
	}
	stats := obsObj{}
	for _, id := range ids {
		src, err := a.mlGet(q.ctx, osMLModelIndex, id)
		if err != nil {
			return err
		}
		if src == nil {
			if single != "" {
				return mlModelMissing()
			}
			continue
		}
		res := "not_found"
		if mlDeployed(mlStr(src["model_state"])) {
			res = "undeployed"
		}
		if _, _, err := a.mlRewrite(q.ctx, id, src, map[string]any{"model_state": "UNDEPLOYED", "planning_worker_node_count": 0,
			"current_worker_node_count": 0, "planning_worker_nodes": nil, "last_updated_time": mlNow()}); err != nil {
			return err
		}
		a.mlCount("undeploy", id, false)
		stats = append(stats, obsKV{id, res})
	}
	out := obsObj{}
	if len(stats) > 0 {
		for _, n := range a.mlNodeIDs(q.ctx) {
			out = append(out, obsKV{n, obsObj{{"stats", stats}}})
		}
	}
	return q.ok(out)
}

// mlHideCredential drops an inline connector's credentials.
func mlHideCredential(src map[string]any) map[string]any {
	if c, ok := src["connector"].(map[string]any); ok {
		delete(c, "credential")
	}
	return src
}

func (a *esAPI) mlModelGet(q *esReq) error {
	id := q.vars["id"]
	src, err := a.mlGet(q.ctx, osMLModelIndex, id)
	if err != nil {
		return err
	}
	if src == nil {
		return mlStatusErr(404, "Failed to find model with the provided model id: %s", id)
	}
	return q.ok(mlHideCredential(src))
}

func (a *esAPI) mlModelUpdate(q *esReq) error {
	if mlEmpty(q) {
		return esErr(400, "parse_exception", "Model update request has empty body")
	}
	m, err := mlBody(q)
	if err != nil {
		return err
	}
	id := q.vars["id"]
	src, err := a.mlGet(q.ctx, osMLModelIndex, id)
	if err != nil {
		return err
	}
	if src == nil {
		return mlModelMissing()
	}
	set := map[string]any{}
	if g := mlStr(m["model_group_id"]); g != "" {
		gs, err := a.mlGet(q.ctx, osMLGroupIndex, g)
		if err != nil {
			return err
		}
		if gs == nil {
			return mlStatusErr(404, "Failed to find the model group with the provided model group id in the update model input, MODEL_GROUP_ID: %s", g)
		}
		set["model_group_id"] = g
	}
	if c := mlStr(m["connector_id"]); c != "" {
		cs, err := a.mlGet(q.ctx, osMLConnectorIndex, c)
		if err != nil {
			return err
		}
		if cs == nil {
			return mlStatusErr(404, "Failed to find connector:%s", c)
		}
		set["connector_id"] = c
	}
	for _, f := range []string{"name", "description"} {
		if m[f] != nil {
			set[f] = mlStr(m[f])
		}
	}
	for _, f := range []string{"is_enabled", "rate_limiter", "guardrails", "interface", "model_config"} {
		if m[f] != nil {
			set[f] = m[f]
		}
	}
	if cm, ok := m["connector"].(map[string]any); ok {
		old, _ := src["connector"].(map[string]any)
		if old == nil {
			old = map[string]any{}
		}
		merged, err := a.mlMergeConnector(q.ctx, old, cm)
		if err != nil {
			return err
		}
		set["connector"] = merged
	}
	set["model_id"] = id
	set["last_updated_time"] = mlNow()
	_, r, err := a.mlRewrite(q.ctx, id, src, set)
	if err != nil {
		return err
	}
	return q.ok(r)
}

func (a *esAPI) mlModelDelete(q *esReq) error {
	id := q.vars["id"]
	src, err := a.mlGet(q.ctx, osMLModelIndex, id)
	if err != nil {
		return err
	}
	if src == nil {
		return mlModelMissing()
	}
	if mlDeployed(mlStr(src["model_state"])) {
		return mlStatusErr(400, "Model cannot be deleted in deploying or deployed state. Try undeploy model first then delete")
	}
	r, err := a.mlDelete(q.ctx, osMLModelIndex, id)
	if err != nil {
		return err
	}
	return q.ok(r)
}
