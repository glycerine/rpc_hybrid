package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"time"
)

// Remote inference for ML Commons connector models (os_ml.go), as
// RemoteConnectorExecutor does it: the connector's predict action becomes
// an HTTP request, with ${parameters.x} and ${credential.x} substituted
// into its url, headers and request_body; the remote's JSON answer comes
// back as inference_results, through a built-in post-process function
// when the action names one. Also the profile and stats APIs.

var osMLHTTPClient = &http.Client{Timeout: 60 * time.Second}

var osMLPlaceholder = regexp.MustCompile(`\$\{(parameters|credential)\.([^}]+)\}`)

// mlParams merges the connector's parameters with the request's; a
// non-string value is its JSON.
func mlParams(conn map[string]any, req map[string]any) map[string]string {
	out := map[string]string{}
	if p, ok := conn["parameters"].(map[string]any); ok {
		for k, v := range p {
			out[k] = mlStr(v)
		}
	}
	for k, v := range req {
		switch v.(type) {
		case string:
			out[k] = v.(string)
		default:
			b, _ := json.Marshal(v)
			out[k] = string(b)
		}
	}
	return out
}

// mlSubst fills ${parameters.x}, ${parameters.x.toString()} and
// ${credential.x}; unknown placeholders stay.
func mlSubst(s string, params, cred map[string]string) string {
	return osMLPlaceholder.ReplaceAllStringFunc(s, func(m string) string {
		sm := osMLPlaceholder.FindStringSubmatch(m)
		src := params
		if sm[1] == "credential" {
			src = cred
		}
		name := sm[2]
		if strings.HasSuffix(name, ".toString()") {
			if v, ok := src[strings.TrimSuffix(name, ".toString()")]; ok {
				b, _ := json.Marshal(v)
				return string(b[1 : len(b)-1])
			}
		}
		if v, ok := src[name]; ok {
			return v
		}
		return m
	})
}

func (a *esAPI) mlPredict(q *esReq) error {
	if mlEmpty(q) {
		return esErr(400, "parse_exception", "request body is required")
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
	if mlStr(src["algorithm"]) != "REMOTE" {
		return mlStatusErr(400, "%s", osMLLocalDisabled)
	}
	if mlStr(src["model_state"]) != "DEPLOYED" {
		if v, ok := a.mlSetting(q.ctx, "plugins.ml_commons.model_auto_deploy.enable"); ok && v == "false" {
			return mlStatusErr(400, "Model not ready yet. Please deploy the model first.")
		}
		if _, err := a.mlDeploy(q.ctx, id, src); err != nil {
			return err
		}
	}
	start := time.Now()
	out, inferMs, err := a.mlInvoke(q.ctx, src, m)
	a.mlRecordPredict(id, float64(time.Since(start).Microseconds())/1000, inferMs, err != nil)
	if err != nil {
		return err
	}
	return q.ok(out)
}

// mlRecordPredict keeps the per-model timings the profile API reports.
func (a *esAPI) mlRecordPredict(id string, ms, inferMs float64, failed bool) {
	a.mlCount("predict", id, failed)
	s := a.mlState()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.predict[id] = mlKeep(append(s.predict[id], ms))
	if inferMs >= 0 {
		s.infer[id] = mlKeep(append(s.infer[id], inferMs))
	}
}

// mlKeep bounds a timing window (ML Commons: monitoring_request_count).
func mlKeep(l []float64) []float64 {
	if len(l) > 100 {
		return l[len(l)-100:]
	}
	return l
}

// mlConnector is the model's connector, inline or stored, with its
// credentials decrypted.
func (a *esAPI) mlConnector(ctx context.Context, src map[string]any) (map[string]any, map[string]string, error) {
	conn, _ := src["connector"].(map[string]any)
	if conn == nil {
		cid := mlStr(src["connector_id"])
		c, err := a.mlGet(ctx, osMLConnectorIndex, cid)
		if err != nil {
			return nil, nil, err
		}
		if c == nil {
			return nil, nil, mlStatusErr(404, "Failed to find connector:%s", cid)
		}
		conn = c
	}
	cred := map[string]string{}
	if cm, ok := conn["credential"].(map[string]any); ok {
		for k, v := range cm {
			p, err := a.mlDecrypt(ctx, mlStr(v))
			if err != nil {
				return nil, nil, err
			}
			cred[k] = p
		}
	}
	return conn, cred, nil
}

// mlInvoke runs the predict action of a remote model; inferMs is the
// remote call's time, or -1 when it was not made or failed.
func (a *esAPI) mlInvoke(ctx context.Context, src map[string]any, body map[string]any) (any, float64, error) {
	conn, cred, err := a.mlConnector(ctx, src)
	if err != nil {
		return nil, -1, err
	}
	if p := mlStr(conn["protocol"]); p != "http" {
		// aws_sigv4 / google_cloud need request signing, mcp_* a session
		return nil, -1, mlIllegal("Brief does not run connectors of protocol [%s]; only http", p)
	}
	var action map[string]any
	acts, _ := conn["actions"].([]any)
	for _, x := range acts {
		if am, ok := x.(map[string]any); ok && mlStr(am["action_type"]) == "PREDICT" {
			action = am
			break
		}
	}
	if action == nil {
		return nil, -1, mlIllegal("no predict action found")
	}
	reqParams, _ := body["parameters"].(map[string]any)
	params := mlParams(conn, reqParams)
	payload := ""
	if rb := mlStr(action["request_body"]); rb != "" {
		payload = mlSubst(rb, params, cred)
		if !json.Valid([]byte(payload)) {
			return nil, -1, mlIllegal("Invalid payload: %s", payload)
		}
		if ms := osMLPlaceholder.FindAllStringSubmatch(payload, -1); len(ms) > 0 {
			var names []string
			for _, m := range ms {
				if m[1] == "parameters" {
					names = append(names, m[2])
				}
			}
			if len(names) > 0 {
				return nil, -1, mlIllegal("Some parameter placeholder not filled in payload: %s", strings.Join(names, ", "))
			}
		}
	}
	method := strings.ToUpper(mlStr(action["method"]))
	u := mlSubst(mlStr(action["url"]), params, cred)
	var rd io.Reader
	if payload != "" && method != "GET" {
		rd = strings.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return nil, -1, mlIllegal("Encountered error when trying to create uri from endpoint in ml connector. Please update the endpoint in connection configuration: %v", err)
	}
	hasCT := false
	if h, ok := action["headers"].(map[string]any); ok {
		for k, v := range h {
			req.Header.Set(k, mlSubst(mlStr(v), params, cred))
			if strings.EqualFold(k, "Content-Type") {
				hasCT = true
			}
		}
	}
	if !hasCT {
		req.Header.Set("Content-Type", "application/json")
	}
	t0 := time.Now()
	resp, err := osMLHTTPClient.Do(req)
	if err != nil {
		return nil, -1, mlStatusErr(500, "Error communicating with remote model: %v", err)
	}
	defer resp.Body.Close()
	rb, _ := io.ReadAll(resp.Body)
	inferMs := float64(time.Since(t0).Microseconds()) / 1000
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, -1, mlStatusErr(resp.StatusCode, "Error from remote service: %s", rb)
	}
	d := json.NewDecoder(bytes.NewReader(rb))
	d.UseNumber()
	var data any
	if err := d.Decode(&data); err != nil {
		msg := mlJacksonToken(rb)
		e := mlIllegal("Invalid JSON format: %s", msg)
		e.Cause = esErr(400, "stream_read_exception", "%s", msg)
		return nil, -1, e
	}
	output, err := mlPostProcess(mlStr(action["post_process_function"]), data)
	if err != nil {
		return nil, -1, err
	}
	return obsObj{{"inference_results", []any{obsObj{{"output", output}, {"status_code", resp.StatusCode}}}}}, inferMs, nil
}

// mlJacksonToken is Jackson's message for a body that does not start a
// JSON value.
func mlJacksonToken(b []byte) string {
	s := strings.TrimSpace(string(b))
	end := strings.IndexFunc(s, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_')
	})
	if end < 0 {
		end = len(s)
	}
	if end == 0 && s != "" {
		end = 1
	}
	return fmt.Sprintf("Unrecognized token '%s': was expecting (JSON String, Number, Array, Object or token 'null', 'true' or 'false')\n at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); byte offset: #UNKNOWN]", s[:end])
}

func mlTensor(v any) (obsObj, bool) {
	l, ok := v.([]any)
	if !ok {
		return nil, false
	}
	for _, x := range l {
		if _, ok := x.(json.Number); !ok {
			return nil, false
		}
	}
	return obsObj{{"name", "sentence_embedding"}, {"data_type", "FLOAT32"}, {"shape", []any{len(l)}}, {"data", l}}, true
}

// mlPostProcess turns the remote's answer into model tensors: the
// built-in embedding post-process functions, else the answer as
// dataAsMap.
func mlPostProcess(fn string, data any) ([]any, error) {
	bad := func() error {
		return mlIllegal("Wrong input for post process function %s", fn)
	}
	var vecs []any
	switch fn {
	case "":
		if _, ok := data.(map[string]any); !ok {
			data = map[string]any{"response": data}
		}
		return []any{obsObj{{"name", "response"}, {"dataAsMap", data}}}, nil
	case "connector.post_process.openai.embedding":
		l, ok := obsGet(data, "data").([]any)
		if !ok {
			return nil, bad()
		}
		for _, e := range l {
			vecs = append(vecs, obsGet(e, "embedding"))
		}
	case "connector.post_process.cohere.embedding":
		l, ok := obsGet(data, "embeddings").([]any)
		if !ok {
			return nil, bad()
		}
		vecs = l
	case "connector.post_process.bedrock.embedding":
		vecs = []any{obsGet(data, "embedding")}
	case "connector.post_process.default.embedding":
		l, ok := data.([]any)
		if !ok {
			return nil, bad()
		}
		if _, isVec := mlTensor(l); isVec {
			vecs = []any{l}
		} else {
			vecs = l
		}
	default:
		return nil, mlIllegal("Brief does not run post_process_function %q: only the built-in embedding functions", fn)
	}
	var out []any
	for _, v := range vecs {
		t, ok := mlTensor(v)
		if !ok {
			return nil, bad()
		}
		out = append(out, t)
	}
	return out, nil
}

// ---------------- profile ----------------

func mlStatsOf(l []float64) obsObj {
	s := append([]float64(nil), l...)
	sort.Float64s(s)
	sum := 0.0
	for _, x := range s {
		sum += x
	}
	pct := func(p float64) float64 {
		if len(s) == 1 {
			return s[0]
		}
		r := p / 100 * float64(len(s)-1)
		i := int(math.Floor(r))
		if i+1 >= len(s) {
			return s[len(s)-1]
		}
		return s[i] + (r-float64(i))*(s[i+1]-s[i])
	}
	return obsObj{{"count", len(s)}, {"max", s[len(s)-1]}, {"min", s[0]}, {"average", sum / float64(len(s))},
		{"p50", pct(50)}, {"p90", pct(90)}, {"p99", pct(99)}}
}

// mlProfile reports the deployed models (and running tasks: Brief's
// deploys complete before they answer, so there are none) per node.
func (a *esAPI) mlProfile(q *esReq) error {
	path := q.r.URL.Path
	wantModels := !strings.Contains(path, "/profile/tasks")
	query := any(map[string]any{"terms": map[string]any{"model_state": []any{"DEPLOYED", "PARTIALLY_DEPLOYED", "DEPLOYING"}}})
	if id := q.vars["model_id"]; id != "" {
		query = map[string]any{"bool": map[string]any{"filter": []any{query, map[string]any{"ids": map[string]any{"values": []any{id}}}}}}
	}
	var hits []mlHit
	if wantModels {
		var err error
		if hits, err = a.mlFind(q.ctx, osMLModelIndex, query, 10000, []any{map[string]any{"created_time": "asc"}}); err != nil {
			return err
		}
	}
	if len(hits) == 0 {
		return q.ok(obsObj{})
	}
	local := esNodeID(a.n.ID())
	s := a.mlState()
	nodeEntry := func(id string, src map[string]any) obsObj {
		e := obsObj{{"model_state", mlStr(src["model_state"])},
			{"predictor", fmt.Sprintf("org.opensearch.ml.engine.algorithms.remote.RemoteModel@%x", mlHash(id))}}
		return e
	}
	statsFor := func(node, id string) obsObj {
		if node != local {
			return nil
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		var out obsObj
		if l := s.infer[id]; len(l) > 0 {
			out = append(out, obsKV{"model_inference_stats", mlStatsOf(l)})
		}
		if l := s.predict[id]; len(l) > 0 {
			out = append(out, obsKV{"predict_request_stats", mlStatsOf(l)})
		}
		return out
	}
	workers := func(src map[string]any) []string {
		var out []string
		if l, ok := src["planning_worker_nodes"].([]any); ok {
			for _, x := range l {
				out = append(out, mlStr(x))
			}
		}
		return out
	}
	if q.param("view") == "model" {
		models := obsObj{}
		for _, h := range hits {
			ws := workers(h.src)
			nodes := obsObj{}
			for _, n := range ws {
				nodes = append(nodes, obsKV{n, append(nodeEntry(h.id, h.src), statsFor(n, h.id)...)})
			}
			models = append(models, obsKV{h.id, obsObj{{"target_worker_nodes", ws}, {"worker_nodes", ws}, {"nodes", nodes}}})
		}
		return q.ok(obsObj{{"models", models}})
	}
	byNode := map[string]obsObj{}
	var order []string
	for _, h := range hits {
		ws := workers(h.src)
		for _, n := range ws {
			if _, ok := byNode[n]; !ok {
				order = append(order, n)
			}
			e := append(nodeEntry(h.id, h.src), obsKV{"target_worker_nodes", ws}, obsKV{"worker_nodes", ws})
			byNode[n] = append(byNode[n], obsKV{h.id, append(e, statsFor(n, h.id)...)})
		}
	}
	nodes := obsObj{}
	for _, n := range order {
		nodes = append(nodes, obsKV{n, obsObj{{"models", byNode[n]}}})
	}
	return q.ok(obsObj{{"nodes", nodes}})
}

func mlHash(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h = (h ^ uint32(s[i])) * 16777619
	}
	return h
}

// ---------------- stats ----------------

var osMLClusterStats = []string{"ml_model_index_status", "ml_controller_index_status", "ml_connector_index_status",
	"ml_task_index_status", "ml_connector_count", "ml_config_index_status", "ml_model_count"}

var osMLNodeStats = []string{"ml_deployed_model_count", "ml_circuit_breaker_trigger_count", "ml_jvm_heap_usage",
	"ml_request_count", "ml_executing_task_count", "ml_failure_count"}

func (a *esAPI) mlStats(q *esReq) error {
	want := map[string]bool{}
	if st := q.vars["stat"]; st != "" {
		for _, s := range strings.Split(st, ",") {
			ok := false
			for _, k := range append(append([]string{}, osMLClusterStats...), osMLNodeStats...) {
				if k == s {
					ok = true
				}
			}
			if !ok {
				return mlIllegal("Wrong ML cluster level stat")
			}
			want[s] = true
		}
	}
	all := len(want) == 0
	out := obsObj{}
	status := func(index string) string {
		code, _, err := a.obsCall(q.ctx, "HEAD", "/"+index, nil)
		if err != nil || code != 200 {
			return "non-existent"
		}
		return "green"
	}
	count := func(index string, query any) int64 {
		code, m, err := a.obsCall(q.ctx, "POST", "/"+index+"/_count", map[string]any{"query": query})
		if err != nil || code != 200 {
			return 0
		}
		n, _ := m["count"].(json.Number).Int64()
		return n
	}
	noChunks := map[string]any{"bool": map[string]any{"must_not": []any{map[string]any{"exists": map[string]any{"field": "chunk_number"}}}}}
	for _, k := range osMLClusterStats {
		if !all && !want[k] {
			continue
		}
		switch k {
		case "ml_model_index_status":
			out = append(out, obsKV{k, status(osMLModelIndex)})
		case "ml_controller_index_status":
			out = append(out, obsKV{k, status(".plugins-ml-controller")})
		case "ml_connector_index_status":
			out = append(out, obsKV{k, status(osMLConnectorIndex)})
		case "ml_task_index_status":
			out = append(out, obsKV{k, status(osMLTaskIndex)})
		case "ml_config_index_status":
			out = append(out, obsKV{k, status(osMLConfigIndex)})
		case "ml_connector_count":
			out = append(out, obsKV{k, count(osMLConnectorIndex, map[string]any{"match_all": map[string]any{}})})
		case "ml_model_count":
			out = append(out, obsKV{k, count(osMLModelIndex, noChunks)})
		}
	}
	nodeWant := all
	for _, k := range osMLNodeStats {
		if want[k] {
			nodeWant = true
		}
	}
	if nodeWant {
		deployed := count(osMLModelIndex, map[string]any{"term": map[string]any{"model_state": "DEPLOYED"}})
		local := esNodeID(a.n.ID())
		only := q.vars["nodeId"]
		nodes := obsObj{}
		for _, n := range a.mlNodeIDs(q.ctx) {
			if only != "" && only != "_all" && only != n && !(only == "_local" && n == local) {
				continue
			}
			nodes = append(nodes, obsKV{n, a.mlNodeStats(n == local, deployed, all, want)})
		}
		out = append(out, obsKV{"nodes", nodes})
	}
	return q.ok(out)
}

func (a *esAPI) mlNodeStats(local bool, deployed int64, all bool, want map[string]bool) obsObj {
	s := a.mlState()
	s.mu.Lock()
	defer s.mu.Unlock()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	heap := int64(0)
	if ms.Sys > 0 {
		heap = int64(100 * ms.HeapAlloc / ms.Sys)
	}
	var reqs, fails int64
	if local {
		reqs, fails = s.requests, s.failures
	}
	vals := map[string]any{"ml_deployed_model_count": deployed, "ml_circuit_breaker_trigger_count": 0, "ml_jvm_heap_usage": heap,
		"ml_request_count": reqs, "ml_executing_task_count": 0, "ml_failure_count": fails}
	out := obsObj{}
	for _, k := range osMLNodeStats {
		if all || want[k] {
			out = append(out, obsKV{k, vals[k]})
		}
	}
	// OpenSearch adds the per-algorithm and per-model counters to every
	// node answer; a stat filter empties the algorithm part only
	algos := obsObj{}
	models := obsObj{}
	if local {
		for _, alg := range sortedKeys(s.algos) {
			if !all {
				break
			}
			acts := obsObj{}
			for _, act := range sortedKeys(s.algos[alg]) {
				acts = append(acts, obsKV{act, obsObj{{"ml_action_request_count", s.algos[alg][act]}}})
			}
			algos = append(algos, obsKV{alg, acts})
		}
		for _, id := range sortedKeys(s.models) {
			acts := obsObj{}
			for _, act := range sortedKeys(s.models[id]) {
				acts = append(acts, obsKV{act, obsObj{{"ml_action_request_count", s.models[id][act]}}})
			}
			models = append(models, obsKV{id, acts})
		}
	}
	return append(out, obsKV{"algorithms", algos}, obsKV{"models", models})
}
