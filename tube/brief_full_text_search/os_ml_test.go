package brief

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestOS_MLDifferential runs the ML Commons scenario of
// test_vectors/os_ml/cases.json (model groups, connectors, remote models,
// deploy/undeploy, predict, tasks, profile, stats) against Brief and
// requires what real OpenSearch 3.10.1 with the ml plugin answered to the
// same requests, and what it sent to the remote model endpoint.
//
// The remote model endpoint is a local httptest server (osMLRemote); the
// reference OpenSearch runs with host networking, so it reaches the same
// kind of server on 127.0.0.1.
//
// Responses are normalized before comparison (osMLRun.norm): generated
// ids become ${var} (for saved ones) or <idN> by first appearance, node
// ids <node>, epoch-millisecond times <time>, the remote URL ${remote}.
//
// To re-record the goldens against a real OpenSearch (it creates and then
// deletes ml-t-* objects there, and sets and clears transient ml_commons
// settings):
//
//	OS_ML_RECORD=http://127.0.0.1:9278 go test -count=1 -run TestOS_MLDifferential .
func TestOS_MLDifferential(t *testing.T) {
	var cases []osMLStep
	readJSON(t, "test_vectors/os_ml/cases.json", &cases)
	if rec := os.Getenv("OS_ML_RECORD"); rec != "" {
		osMLRecord(t, rec, cases)
	}
	var golden map[string]osMLGolden
	readJSON(t, "test_vectors/os_ml/golden.json", &golden)

	e := newOSMLNode(t)
	remote := newOSMLRemote(t)
	run := newOSMLRun(remote.srv.URL, func(method, path, body string) (int, []byte) {
		r := e.do(method, path, body)
		return r.status, r.raw
	})
	run.nodeIDs = osMLNodeIDs(t, run.call)
	for _, c := range cases {
		remote.take()
		res := run.step(t, c)
		reqs := remote.take()
		if c.NoCompare {
			continue
		}
		want, ok := golden[c.Name]
		if !ok {
			t.Errorf("%s: no golden; record with OS_ML_RECORD", c.Name)
			continue
		}
		if res.Status != want.Status {
			t.Errorf("%s: %s %s: status %d, want %d\n got: %s\nwant: %s", c.Name, c.Method, c.Path, res.Status, want.Status,
				trunc(js(res.Body), 2000), trunc(js(want.Body), 2000))
			continue
		}
		if d := osAggsDiff(c.Name, res.Body, want.Body, 0); len(d) > 0 {
			t.Errorf("%s: %s %s differs from OpenSearch:\n  %s\n got: %s\nwant: %s", c.Name, c.Method, c.Path,
				strings.Join(d, "\n  "), trunc(js(res.Body), 3000), trunc(js(want.Body), 3000))
		}
		got := run.normRemote(reqs)
		if d := osAggsDiff(c.Name+".remote", got, osMLAnyList(want.Remote), 0); len(d) > 0 {
			t.Errorf("%s: remote requests differ from OpenSearch's:\n  %s\n got: %s\nwant: %s", c.Name,
				strings.Join(d, "\n  "), js(got), js(want.Remote))
		}
	}
}

// newOSMLNode is a one-node Brief (copysets of one), as the reference
// OpenSearch is one node: worker-node lists then compare.
func newOSMLNode(t *testing.T) *esClient {
	c := &testCluster{t: t, net: NewMemNetwork(), cp: NewMemControlPlane(), mem: NewMemMembership(),
		nodes: map[NodeID]*Node{}, infos: map[NodeID]NodeInfo{}}
	c.tweak = func(cfg *NodeConfig) { cfg.Planner.R = 1 }
	c.add(NodeInfo{ID: "a", Domain: "rack0"})
	t.Cleanup(c.close)
	srv := httptest.NewServer(NewESHandler(c.any(), ESConfig{}))
	t.Cleanup(srv.Close)
	return &esClient{t: t, base: srv.URL, c: c, os: true}
}

type osMLStep struct {
	Name      string            `json:"name"`
	Method    string            `json:"method"`
	Path      string            `json:"path"`
	Body      json.RawMessage   `json:"body,omitempty"`
	Save      map[string]string `json:"save,omitempty"`
	Until     *osMLUntil        `json:"until,omitempty"`
	Ignore    []string          `json:"ignore,omitempty"`
	NoCompare bool              `json:"nocompare,omitempty"`
}

type osMLUntil struct {
	Path string `json:"path"`
	Eq   any    `json:"eq"`
}

type osMLGolden struct {
	Status int   `json:"status"`
	Body   any   `json:"body"`
	Remote []any `json:"remote"`
}

func osMLAnyList(l []any) any {
	if l == nil {
		return []any{}
	}
	return l
}

// ---------------- the fake remote model endpoint ----------------

type osMLRemoteReq struct {
	Method string
	Path   string
	Header http.Header
	Body   string
}

type osMLRemote struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []osMLRemoteReq
}

// newOSMLRemote serves canned model responses: an OpenAI embedding list,
// an OpenAI chat completion, a 401 error, a plain-text body, and an echo
// of anything else.
func newOSMLRemote(t testing.TB) *osMLRemote {
	r := &osMLRemote{}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		b, _ := io.ReadAll(q.Body)
		r.mu.Lock()
		r.reqs = append(r.reqs, osMLRemoteReq{Method: q.Method, Path: q.URL.RequestURI(), Header: q.Header.Clone(), Body: string(b)})
		r.mu.Unlock()
		code := 200
		var out any
		switch {
		case strings.HasPrefix(q.URL.Path, "/v1/embeddings"):
			out = map[string]any{"object": "list", "data": []any{
				map[string]any{"object": "embedding", "index": 0, "embedding": []any{0.1, -0.2, 0.3}},
				map[string]any{"object": "embedding", "index": 1, "embedding": []any{0.4, 0.5, -0.6}}},
				"model": "m1", "usage": map[string]any{"prompt_tokens": 4, "total_tokens": 4}}
		case strings.HasPrefix(q.URL.Path, "/v1/chat"):
			out = map[string]any{"id": "c1", "choices": []any{map[string]any{"index": 0,
				"message": map[string]any{"role": "assistant", "content": "hello there"}, "finish_reason": "stop"}}}
		case strings.HasPrefix(q.URL.Path, "/err"):
			code = 401
			out = map[string]any{"error": map[string]any{"message": "bad key", "type": "invalid_request_error"}}
		case strings.HasPrefix(q.URL.Path, "/text"):
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(200)
			w.Write([]byte("plain words"))
			return
		default:
			out = map[string]any{"echo": string(b), "path": q.URL.RequestURI()}
		}
		ob, _ := json.Marshal(out)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		w.Write(ob)
	}))
	t.Cleanup(r.srv.Close)
	return r
}

func (r *osMLRemote) take() []osMLRemoteReq {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.reqs
	r.reqs = nil
	return out
}

// ---------------- running a scenario ----------------

type osMLRun struct {
	remote  string
	call    func(method, path, body string) (int, []byte)
	vars    map[string]string
	nodeIDs []string
	ids     map[string]string // generated id -> <idN>
}

func newOSMLRun(remote string, call func(method, path, body string) (int, []byte)) *osMLRun {
	return &osMLRun{remote: remote, call: call, vars: map[string]string{}, ids: map[string]string{}}
}

func osMLNodeIDs(t testing.TB, call func(method, path, body string) (int, []byte)) []string {
	_, raw := call("GET", "/_nodes/_local", "")
	var m map[string]any
	json.Unmarshal(raw, &m)
	var out []string
	if ns, ok := m["nodes"].(map[string]any); ok {
		for id := range ns {
			out = append(out, id)
		}
	}
	if len(out) == 0 {
		t.Fatalf("no node ids: %s", raw)
	}
	return out
}

func (r *osMLRun) subst(s string) string {
	s = strings.ReplaceAll(s, "${remote}", r.remote)
	for k, v := range r.vars {
		s = strings.ReplaceAll(s, "${"+k+"}", v)
	}
	return s
}

type osMLResult struct {
	Status int
	Body   any
}

func (r *osMLRun) step(t *testing.T, c osMLStep) osMLResult {
	t.Helper()
	body := ""
	if len(c.Body) > 0 {
		var s string
		if json.Unmarshal(c.Body, &s) == nil {
			body = s
		} else {
			body = string(c.Body)
		}
	}
	path, body := r.subst(c.Path), r.subst(body)
	var code int
	var raw []byte
	var v any
	for try := 0; ; try++ {
		code, raw = r.call(c.Method, path, body)
		v = nil
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &v); err != nil {
				v = string(raw)
			}
		}
		if c.Until == nil || fmt.Sprint(get(v, c.Until.Path)) == fmt.Sprint(c.Until.Eq) {
			break
		}
		if try > 100 {
			t.Errorf("%s: %s never became %v: %s", c.Name, c.Until.Path, c.Until.Eq, raw)
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	for k, p := range c.Save {
		s, _ := get(v, p).(string)
		if s == "" {
			t.Fatalf("%s: no %s in %s", c.Name, p, raw)
		}
		r.vars[k] = s
	}
	// ignore first: ids inside ignored parts must not take <idN> numbers
	for _, p := range c.Ignore {
		osMLIgnore(v, strings.Split(p, "."))
	}
	return osMLResult{Status: code, Body: r.norm(v)}
}

var osMLIDRe = regexp.MustCompile(`[A-Za-z0-9_-]+`)

// normStr replaces the run's variable parts of a string.
func (r *osMLRun) normStr(s string) string {
	s = strings.ReplaceAll(s, r.remote, "${remote}")
	// longest first: an id may prefix another (model chunks)
	keys := make([]string, 0, len(r.vars))
	for k := range r.vars {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return len(r.vars[keys[i]]) > len(r.vars[keys[j]]) })
	for _, k := range keys {
		s = strings.ReplaceAll(s, r.vars[k], "${"+k+"}")
	}
	for _, n := range r.nodeIDs {
		s = strings.ReplaceAll(s, n, "<node>")
	}
	return osMLIDRe.ReplaceAllStringFunc(s, func(w string) string {
		if len(w) != 20 || !strings.ContainsAny(w, "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ") {
			return w
		}
		if a, ok := r.ids[w]; ok {
			return a
		}
		a := fmt.Sprintf("<id%d>", len(r.ids)+1)
		r.ids[w] = a
		return a
	})
}

var osMLTimeKeys = map[string]bool{"created_time": true, "last_updated_time": true, "create_time": true, "last_update_time": true,
	"last_registered_time": true, "last_deployed_time": true, "last_undeployed_time": true}

func (r *osMLRun) norm(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for _, k := range sortedKeys(x) {
			c := x[k]
			switch {
			case osMLTimeKeys[k]:
				if _, ok := c.(float64); ok {
					c = "<time>"
				}
			case k == "took":
				c = "<took>"
			case k == "_seq_no" || k == "_primary_term":
				c = "<n>"
			case k == "sort":
				c = r.norm(c)
				if l, ok := c.([]any); ok {
					for i, x := range l {
						if f, ok := x.(float64); ok && f > 1e11 {
							l[i] = "<time>" // a sort on a time field
						}
					}
				}
			default:
				c = r.norm(c)
			}
			out[r.normStr(k)] = c
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, c := range x {
			out[i] = r.norm(c)
		}
		return out
	case string:
		return r.normStr(x)
	}
	return v
}

// osMLIgnore replaces the value at a dotted path ("*" matches any key)
// with "<ignored>".
func osMLIgnore(v any, p []string) {
	m, ok := v.(map[string]any)
	if !ok || len(p) == 0 {
		return
	}
	for k := range m {
		if p[0] != "*" && p[0] != k {
			continue
		}
		if len(p) == 1 {
			m[k] = "<ignored>"
		} else {
			osMLIgnore(m[k], p[1:])
		}
	}
}

// osMLRemoteHeaders are the headers compared on remote requests.
var osMLRemoteHeaders = []string{"Authorization", "Content-Type", "X-Ml-Test"}

func (r *osMLRun) normRemote(reqs []osMLRemoteReq) []any {
	out := []any{}
	for _, q := range reqs {
		h := map[string]any{}
		for _, k := range osMLRemoteHeaders {
			if v := q.Header.Get(k); v != "" {
				h[k] = r.normStr(v)
			}
		}
		var b any
		if q.Body != "" {
			if err := json.Unmarshal([]byte(q.Body), &b); err != nil {
				b = q.Body
			}
		}
		out = append(out, map[string]any{"method": q.Method, "path": r.normStr(q.Path), "headers": h, "body": r.norm(b)})
	}
	return out
}

// ---------------- recording ----------------

func osMLHTTP(base string) func(method, path, body string) (int, []byte) {
	return func(method, path, body string) (int, []byte) {
		var rd io.Reader
		if body != "" {
			rd = bytes.NewReader([]byte(body))
		}
		req, err := http.NewRequest(method, base+path, rd)
		if err != nil {
			panic(err)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0, []byte(err.Error())
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, raw
	}
}

// osMLRefCleanup removes ml-t-* objects a failed recording left behind.
func osMLRefCleanup(call func(method, path, body string) (int, []byte)) {
	q := `{"size":1000,"query":{"prefix":{"name.keyword":"ml-t-"}}}`
	ids := func(path string) []string {
		_, raw := call("POST", path, q)
		var m map[string]any
		json.Unmarshal(raw, &m)
		var out []string
		hits, _ := get(m, "hits.hits").([]any)
		for _, h := range hits {
			out = append(out, h.(map[string]any)["_id"].(string))
		}
		return out
	}
	for _, id := range ids("/_plugins/_ml/models/_search") {
		call("POST", "/_plugins/_ml/models/"+id+"/_undeploy", "")
		call("DELETE", "/_plugins/_ml/models/"+id, "")
	}
	for _, id := range ids("/_plugins/_ml/connectors/_search") {
		call("DELETE", "/_plugins/_ml/connectors/"+id, "")
	}
	for _, id := range ids("/_plugins/_ml/model_groups/_search") {
		call("DELETE", "/_plugins/_ml/model_groups/"+id, "")
	}
}

func osMLRecord(t *testing.T, base string, cases []osMLStep) {
	call := osMLHTTP(base)
	start := time.Now().UnixMilli()
	osMLRefCleanup(call)
	remote := newOSMLRemote(t)
	// the reference reaches the remote by 127.0.0.1 as Brief's test does
	run := newOSMLRun(remote.srv.URL, call)
	run.nodeIDs = osMLNodeIDs(t, call)
	golden := map[string]osMLGolden{}
	for _, c := range cases {
		remote.take()
		res := run.step(t, c)
		time.Sleep(50 * time.Millisecond) // let async remote calls land
		reqs := remote.take()
		if c.NoCompare {
			continue
		}
		rem := []any{}
		for _, x := range run.normRemote(reqs) {
			rem = append(rem, x)
		}
		golden[c.Name] = osMLGolden{Status: res.Status, Body: res.Body, Remote: rem}
	}
	osMLRefCleanup(call)
	// the tasks of the recording (the reference keeps tasks of deleted models)
	_, raw := call("POST", "/_plugins/_ml/tasks/_search", fmt.Sprintf(`{"size":1000,"query":{"range":{"create_time":{"gte":%d}}}}`, start))
	var tm map[string]any
	json.Unmarshal(raw, &tm)
	if hits, ok := get(tm, "hits.hits").([]any); ok {
		for _, h := range hits {
			call("DELETE", "/_plugins/_ml/tasks/"+h.(map[string]any)["_id"].(string), "")
		}
	}
	b, _ := json.MarshalIndent(golden, "", " ")
	if err := os.WriteFile("test_vectors/os_ml/golden.json", append(b, '\n'), 0644); err != nil {
		t.Fatal(err)
	}
	t.Logf("recorded %d goldens from %s", len(golden), base)
}
