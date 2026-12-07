package brief

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// ML Commons behaviour beyond the recorded scenario (os_ml_test.go):
// credentials at rest, the default trusted endpoints, Brief's local-model
// stance, the built-in post-process functions, and plugin registration.

func osMLTrust(t *testing.T, e *esClient) {
	t.Helper()
	e.must(200, "PUT", "/_cluster/settings", `{"transient":{"plugins.ml_commons.trusted_connector_endpoints_regex":["^http://127\\.0\\.0\\.1:.*$"]}}`)
}

func TestOS_MLCredentialsNeverReturned(t *testing.T) {
	e := newOSMLNode(t)
	remote := newOSMLRemote(t)
	osMLTrust(t, e)
	conn := fmt.Sprintf(`{"name":"c","version":1,"protocol":"http","credential":{"key":"TOPSECRET-1"},
		"actions":[{"action_type":"predict","method":"POST","url":"%s/v1/chat","headers":{"Authorization":"${credential.key}"},"request_body":"{}"}]}`, remote.srv.URL)
	cid := e.must(200, "POST", "/_plugins/_ml/connectors/_create", conn)["connector_id"].(string)
	mid := e.must(200, "POST", "/_plugins/_ml/models/_register", `{"name":"m","function_name":"remote","connector":`+
		strings.Replace(conn, "TOPSECRET-1", "TOPSECRET-2", 1)+`}`)["model_id"].(string)
	for _, r := range []esResp{
		e.do("GET", "/_plugins/_ml/connectors/"+cid, ""),
		e.do("POST", "/_plugins/_ml/connectors/_search", `{"query":{"match_all":{}}}`),
		e.do("GET", "/_plugins/_ml/models/"+mid, ""),
		e.do("POST", "/_plugins/_ml/models/_search", `{"query":{"match_all":{}}}`),
		e.do("GET", "/.plugins-ml-connector/_doc/"+cid, ""),
		e.do("GET", "/.plugins-ml-model/_doc/"+mid, ""),
	} {
		if r.status != 200 || strings.Contains(string(r.raw), "TOPSECRET") {
			t.Fatalf("%d %s", r.status, r.raw)
		}
	}
	// the plugin APIs drop credentials; the index holds them encrypted
	if strings.Contains(string(e.do("GET", "/_plugins/_ml/connectors/"+cid, "").raw), `"credential":`) {
		t.Fatal("credential returned")
	}
	src := get(e.must(200, "GET", "/.plugins-ml-connector/_doc/"+cid, ""), "_source.credential.key")
	if s, _ := src.(string); len(s) < 40 {
		t.Fatalf("stored credential %v", src)
	}
	if k := get(e.must(200, "GET", "/.plugins-ml-config/_doc/master_key", ""), "_source.master_key"); k == nil {
		t.Fatal("no master key")
	}
	// and the remote gets them decrypted
	e.must(200, "POST", "/_plugins/_ml/models/"+mid+"/_predict", `{"parameters":{}}`)
	reqs := remote.take()
	if len(reqs) != 1 || reqs[0].Header.Get("Authorization") != "TOPSECRET-2" {
		t.Fatalf("%+v", reqs)
	}
}

func TestOS_MLTrustedEndpointsDefault(t *testing.T) {
	e := newOSMLNode(t)
	// OpenSearch's default list: public model providers only
	er := e.mustErr(400, "illegal_argument_exception", "POST", "/_plugins/_ml/connectors/_create",
		`{"name":"c","version":1,"protocol":"http","credential":{"k":"v"},"actions":[{"action_type":"predict","method":"POST","url":"http://127.0.0.1:1/x"}]}`)
	if er["reason"] != "Connector URL is not matching the trusted connector endpoint regex" {
		t.Fatal(er)
	}
	e.must(200, "POST", "/_plugins/_ml/connectors/_create",
		`{"name":"c","version":1,"protocol":"http","credential":{"k":"v"},"actions":[{"action_type":"predict","method":"POST","url":"https://api.openai.com/v1/embeddings"}]}`)
}

func TestOS_MLLocalModels(t *testing.T) {
	e := newOSMLNode(t)
	body := `{"name":"huggingface/sentence-transformers/all-MiniLM-L6-v2","version":"1.0.2","model_format":"TORCH_SCRIPT"}`
	er := e.mustErr(400, "status_exception", "POST", "/_plugins/_ml/models/_register", body)
	if !strings.HasPrefix(er["reason"].(string), "Local Model is currently disabled.") {
		t.Fatal(er)
	}
	// enabled explicitly: the register task fails, as OpenSearch's does for
	// a model it cannot fetch
	e.must(200, "PUT", "/_cluster/settings", `{"persistent":{"plugins.ml_commons.local_model.enabled":true}}`)
	r := e.must(200, "POST", "/_plugins/_ml/models/_register", body)
	if r["status"] != "CREATED" || r["model_id"] != nil {
		t.Fatal(r)
	}
	task := e.must(200, "GET", "/_plugins/_ml/tasks/"+r["task_id"].(string), "")
	if task["state"] != "FAILED" || task["function_name"] != "TEXT_EMBEDDING" ||
		task["error"] != "This model is not in the pre-trained model list, please check your parameters." {
		t.Fatal(task)
	}
}

func TestOS_MLPostProcess(t *testing.T) {
	e := newOSMLNode(t)
	osMLTrust(t, e)
	answers := map[string]string{
		"/cohere":  `{"id":"x","embeddings":[[1,2],[3,4.5]]}`,
		"/bedrock": `{"embedding":[0.25,-1],"inputTextTokenCount":2}`,
		"/default": `[[1,2,3]]`,
		"/flat":    `[7,8]`,
		"/array":   `[{"a":1}]`,
	}
	var lastBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := make([]byte, r.ContentLength)
		r.Body.Read(b)
		lastBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(answers[r.URL.Path]))
	}))
	t.Cleanup(srv.Close)
	reg := func(path, post, reqBody string) string {
		pp := ""
		if post != "" {
			pp = fmt.Sprintf(`,"post_process_function":%q`, post)
		}
		b := fmt.Sprintf(`{"name":"m%s","function_name":"remote","connector":{"name":"c","protocol":"http",
			"actions":[{"action_type":"predict","method":"POST","url":"%s%s","request_body":%q%s}]}}`, path, srv.URL, path, reqBody, pp)
		return e.must(200, "POST", "/_plugins/_ml/models/_register", b)["model_id"].(string)
	}
	out := func(id, params string) any {
		return get(e.must(200, "POST", "/_plugins/_ml/models/"+id+"/_predict", `{"parameters":`+params+`}`), "inference_results.0.output")
	}
	tensor := func(data string) string {
		return fmt.Sprintf(`{"name":"sentence_embedding","data_type":"FLOAT32","shape":[%d],"data":[%s]}`, strings.Count(data, ",")+1, data)
	}
	jsonEq(t, out(reg("/cohere", "connector.post_process.cohere.embedding", `{"texts":${parameters.texts}}`), `{"texts":["a","b"]}`),
		"["+tensor("1,2")+","+tensor("3,4.5")+"]")
	if lastBody != `{"texts":["a","b"]}` {
		t.Fatal(lastBody)
	}
	jsonEq(t, out(reg("/bedrock", "connector.post_process.bedrock.embedding", `{"inputText":"${parameters.inputText}"}`), `{"inputText":"hi"}`),
		"["+tensor("0.25,-1")+"]")
	jsonEq(t, out(reg("/default", "connector.post_process.default.embedding", `{}`), `{}`), "["+tensor("1,2,3")+"]")
	jsonEq(t, out(reg("/flat", "connector.post_process.default.embedding", `{}`), `{}`), "["+tensor("7,8")+"]")
	// a JSON array answer without post-processing is under "response"
	jsonEq(t, out(reg("/array", "", `{}`), `{}`), `[{"name":"response","dataAsMap":{"response":[{"a":1}]}}]`)
	// ${parameters.x.toString()} is the JSON-escaped text
	reg2 := reg("/array", "", `{"q":"${parameters.q.toString()}"}`)
	out(reg2, `{"q":"say \"hi\""}`)
	if lastBody != `{"q":"say \"hi\""}` {
		t.Fatal(lastBody)
	}
	// a script post-process function is not run: an error, not wrong output
	id := reg("/array", `return params.response;`, `{}`)
	er := e.mustErr(400, "illegal_argument_exception", "POST", "/_plugins/_ml/models/"+id+"/_predict", `{"parameters":{}}`)
	if !strings.Contains(er["reason"].(string), "post_process_function") {
		t.Fatal(er)
	}
	// a wrong answer for the function
	id = reg("/bedrock", "connector.post_process.openai.embedding", `{}`)
	e.mustErr(400, "illegal_argument_exception", "POST", "/_plugins/_ml/models/"+id+"/_predict", `{"parameters":{}}`)
}

func TestOS_MLPluginAndDialect(t *testing.T) {
	e := newOSMLNode(t)
	var rows []map[string]any
	json.Unmarshal(e.do("GET", "/_cat/plugins?format=json", "").raw, &rows)
	found := false
	for _, r := range rows {
		if r["component"] == "opensearch-ml" {
			found = true
		}
	}
	if !found {
		t.Fatalf("_cat/plugins: %v", rows)
	}
	// before any ML index exists: empty searches, 404s
	for _, p := range []string{"models", "model_groups", "connectors", "tasks"} {
		r := e.must(200, "POST", "/_plugins/_ml/"+p+"/_search", `{"query":{"match_all":{}}}`)
		if get(r, "hits.total.value") != 0.0 {
			t.Fatal(p, r)
		}
	}
	e.mustErr(404, "status_exception", "GET", "/_plugins/_ml/models/nope", "")
	e.must(200, "GET", "/_plugins/_ml/stats", "")
	// the source parameter instead of a body
	e.must(200, "GET", `/_plugins/_ml/models/_search?source={"query":{"match_all":{}}}&source_content_type=application/json`, "")
	// Elasticsearch has no such plugin
	k := newES(t)
	r := k.do("GET", "/_plugins/_ml/stats", "")
	if r.status != 400 || !strings.Contains(string(r.raw), "no handler found") {
		t.Fatalf("%d %s", r.status, r.raw)
	}
}

func TestOS_MLHiddenModels(t *testing.T) {
	e := newOSMLNode(t)
	osMLTrust(t, e)
	mid := e.must(200, "POST", "/_plugins/_ml/models/_register", `{"name":"vis","function_name":"remote","connector":
		{"name":"c","protocol":"http","actions":[{"action_type":"predict","method":"POST","url":"http://127.0.0.1:1/"}]}}`)["model_id"].(string)
	// a hidden model (as the plugin writes for system models)
	e.must(201, "PUT", "/.plugins-ml-model/_doc/hidden1?refresh=true", `{"name":"hid","algorithm":"REMOTE","is_hidden":true,"model_state":"REGISTERED"}`)
	r := e.must(200, "POST", "/_plugins/_ml/models/_search", `{"query":{"match_all":{}}}`)
	hits := get(r, "hits.hits").([]any)
	if len(hits) != 1 || get(hits[0], "_id") != mid {
		t.Fatal(r)
	}
}
