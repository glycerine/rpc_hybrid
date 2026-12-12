package brief

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// The asynchronous-search plugin (/_plugins/_asynchronous_search) and the
// SQL plugin's /_plugins/_async_query family as OpenSearch 3.10.1 answers
// them with no external data source configured (OPENSEARCH_DASH_SPEC §6).
//
// Goldens: test_vectors/os_async/golden.json, from the cases in
// cases.json. To re-record them against a real OpenSearch with the
// plugins (it creates and deletes the index async-g there):
//
//	OS_ASYNC_RECORD=http://127.0.0.1:9278 go test -count=1 -run TestOS_AsyncGolden .
//
// Values that differ run to run (ids, times, took, uuids, node ids,
// counters) are normalized; "_ttl_10s" keeps expiration minus start in
// tens of seconds.

type osAsyncCase struct {
	Name   string `json:"name"`
	Method string `json:"method"`
	Path   string `json:"path"`
	Body   string `json:"body"`
	CType  string `json:"ctype"`
	Save   bool   `json:"save"`
	Cmp    string `json:"cmp"`      // full (default), type, status, raw, state_error (the state; an error, of any type)
	Sleep  int    `json:"sleep_ms"` // before the request: lets the plugin finish persisting
}

type osAsyncGolden struct {
	Status int      `json:"status"`
	Body   any      `json:"body,omitempty"`
	Keys   []string `json:"keys,omitempty"`
	Raw    string   `json:"raw,omitempty"`
	CType  string   `json:"ctype,omitempty"`
}

type osAsyncHTTP struct {
	status int
	hdr    http.Header
	raw    []byte
}

func osAsyncDo(t *testing.T, base, method, path, body, ctype string) osAsyncHTTP {
	t.Helper()
	req, err := http.NewRequest(method, base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("x-opensearch-product-origin", "opensearch-dashboards")
	switch {
	case ctype != "":
		req.Header.Set("Content-Type", ctype)
	case strings.Contains(path, "_bulk"):
		req.Header.Set("Content-Type", "application/x-ndjson")
	case body != "":
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return osAsyncHTTP{status: resp.StatusCode, hdr: resp.Header, raw: raw}
}

func osAsyncSetup(t *testing.T, base string) {
	osAsyncDo(t, base, "DELETE", "/async-g", "", "")
	r := osAsyncDo(t, base, "PUT", "/async-g", `{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":{"properties":{"n":{"type":"integer"},"s":{"type":"keyword"}}}}`, "")
	if r.status != 200 {
		t.Fatalf("create async-g: %d %s", r.status, r.raw)
	}
	var bulk strings.Builder
	for i := 1; i <= 3; i++ {
		fmt.Fprintf(&bulk, "{\"index\":{\"_index\":\"async-g\",\"_id\":\"%d\"}}\n{\"n\":%d,\"s\":\"x%d\"}\n", i, i, i)
	}
	if r := osAsyncDo(t, base, "POST", "/_bulk?refresh=true", bulk.String(), ""); r.status != 200 || bytes.Contains(r.raw, []byte(`"errors":true`)) {
		t.Fatalf("bulk: %d %s", r.status, r.raw)
	}
}

// osAsyncRun runs the cases against base, returning what each gave.
func osAsyncRun(t *testing.T, base string, cases []osAsyncCase) map[string]osAsyncGolden {
	out := map[string]osAsyncGolden{}
	id := ""
	for _, c := range cases {
		path := c.Path
		if id != "" {
			path = strings.ReplaceAll(path, "$ID", id)
		}
		time.Sleep(time.Duration(c.Sleep) * time.Millisecond)
		r := osAsyncDo(t, base, c.Method, path, c.Body, c.CType)
		raw := r.raw
		if c.Save {
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			s, _ := m["id"].(string)
			if s == "" {
				t.Fatalf("%s: no id: %s", c.Name, raw)
			}
			id = s
		}
		if id != "" {
			raw = bytes.ReplaceAll(raw, []byte(id), []byte("$ID"))
		}
		g := osAsyncGolden{Status: r.status}
		if c.Cmp == "raw" {
			g.Raw = string(raw)
			g.CType = r.hdr.Get("Content-Type")
		} else if len(raw) > 0 {
			d := json.NewDecoder(bytes.NewReader(raw))
			d.UseNumber()
			var v any
			if err := d.Decode(&v); err != nil {
				t.Fatalf("%s: bad json %q", c.Name, raw)
			}
			g.Body = osAsyncNorm(normalizeJSONNumbers(v))
			g.Keys = osAsyncTopKeys(raw)
		}
		out[c.Name] = g
	}
	return out
}

// normalizeJSONNumbers turns json.Numbers into float64.
func normalizeJSONNumbers(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			x[k] = normalizeJSONNumbers(e)
		}
	case []any:
		for i, e := range x {
			x[i] = normalizeJSONNumbers(e)
		}
	case json.Number:
		f, _ := x.Float64()
		return f
	}
	return v
}

func osAsyncTopKeys(raw []byte) []string {
	d := json.NewDecoder(bytes.NewReader(raw))
	var keys []string
	depth := 0
	wantKey := false
	for {
		tok, err := d.Token()
		if err != nil {
			return keys
		}
		if dl, ok := tok.(json.Delim); ok {
			switch dl {
			case '{', '[':
				depth++
				wantKey = depth == 1 && dl == '{'
			case '}', ']':
				depth--
				wantKey = depth == 1
			}
			continue
		}
		if depth != 1 {
			continue
		}
		if wantKey {
			keys = append(keys, tok.(string))
			wantKey = false
		} else {
			wantKey = true
		}
	}
}

func osAsyncNorm(v any) any {
	m, ok := v.(map[string]any)
	if !ok {
		return v
	}
	if _, isAsync := m["state"]; isAsync {
		if _, ok := m["id"].(string); ok {
			m["id"] = "<id>"
		}
		s, ok1 := m["start_time_in_millis"].(float64)
		x, ok2 := m["expiration_time_in_millis"].(float64)
		if ok1 && ok2 {
			m["_ttl_10s"] = math.Round((x - s) / 10000)
		}
	}
	if n, ok := m["_nodes"].(map[string]any); ok {
		for _, k := range []string{"total", "successful"} {
			if f, _ := n[k].(float64); f > 0 {
				n[k] = 1.0
			}
		}
		if nodes, ok := m["nodes"].(map[string]any); ok && len(nodes) > 0 {
			var first any
			for _, k := range sortedKeysS(nodes) {
				first = nodes[k]
				break
			}
			m["nodes"] = map[string]any{"<node>": osAsyncZero(first)}
		}
	}
	osAsyncWalk(m)
	return m
}

func osAsyncZero(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			x[k] = osAsyncZero(e)
		}
	case float64:
		return 0.0
	}
	return v
}

func osAsyncWalk(v any) {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			switch {
			case strings.HasSuffix(k, "_in_millis"):
				x[k] = "<ms>"
			case k == "took":
				x[k] = 0.0
			case k == "index_uuid" && e != "_na_":
				x[k] = "<uuid>"
			case k == "node":
				x[k] = "<node>"
			case k == "cluster_name":
				x[k] = "<cluster>"
			default:
				osAsyncWalk(e)
			}
		}
	case []any:
		for _, e := range x {
			osAsyncWalk(e)
		}
	}
}

func osAsyncCases(t *testing.T) []osAsyncCase {
	var cases []osAsyncCase
	readJSON(t, "test_vectors/os_async/cases.json", &cases)
	return cases
}

func TestOS_AsyncGolden(t *testing.T) {
	cases := osAsyncCases(t)
	if rec := os.Getenv("OS_ASYNC_RECORD"); rec != "" {
		osAsyncSetup(t, rec)
		got := osAsyncRun(t, rec, cases)
		osAsyncDo(t, rec, "DELETE", "/async-g", "", "")
		b, _ := json.MarshalIndent(got, "", " ")
		if err := os.WriteFile("test_vectors/os_async/golden.json", append(b, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var golden map[string]osAsyncGolden
	readJSON(t, "test_vectors/os_async/golden.json", &golden)

	e := newOS(t)
	osAsyncSetup(t, e.base)
	got := osAsyncRun(t, e.base, cases)
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			want, ok := golden[c.Name]
			if !ok {
				t.Skip("no golden: record with OS_ASYNC_RECORD")
			}
			g := got[c.Name]
			gb, wb := js(g.Body), js(want.Body)
			if g.Status != want.Status {
				t.Fatalf("status %d, want %d\n got: %s%s\nwant: %s%s", g.Status, want.Status, gb, g.Raw, wb, want.Raw)
			}
			switch c.Cmp {
			case "status":
			case "raw":
				if g.Raw != want.Raw || g.CType != want.CType {
					t.Fatalf("raw differs\n got (%s): %q\nwant (%s): %q", g.CType, g.Raw, want.CType, want.Raw)
				}
			case "type":
				if a, b := get(g.Body, "error.type"), get(want.Body, "error.type"); a != b {
					t.Fatalf("error type %v, want %v: %s", a, b, gb)
				}
			case "state_error":
				if a, b := get(g.Body, "state"), get(want.Body, "state"); a != b || get(g.Body, "error.type") == nil {
					t.Fatalf("state %v, want %v with an error: %s", a, b, gb)
				}
			default:
				if !reflect.DeepEqual(g.Body, want.Body) {
					t.Fatalf("body differs\n got: %s\nwant: %s", gb, wb)
				}
				// Brief's filter_path does not keep key order
				if !strings.Contains(c.Path, "filter_path") && !reflect.DeepEqual(g.Keys, want.Keys) {
					t.Fatalf("key order %v, want %v", g.Keys, want.Keys)
				}
			}
		})
	}
}

// ---------------- lifecycle ----------------

// osAsyncGate makes every async search wait for release (or its own
// cancellation) before it runs.
type osAsyncGate struct {
	mu sync.Mutex
	ch chan struct{}
}

func newOSAsyncGate(t *testing.T) *osAsyncGate {
	g := &osAsyncGate{ch: make(chan struct{})}
	osAsyncSetHook(func(ctx context.Context) {
		g.mu.Lock()
		ch := g.ch
		g.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
		}
	})
	t.Cleanup(func() { osAsyncSetHook(nil); g.release() })
	return g
}

// release lets the waiting searches run; later ones wait for the next.
func (g *osAsyncGate) release() {
	g.mu.Lock()
	close(g.ch)
	g.ch = make(chan struct{})
	g.mu.Unlock()
}

// open lets every search run from now on.
func (g *osAsyncGate) open() {
	osAsyncSetHook(nil)
	g.release()
}

func osAsyncEnv(t *testing.T, ids ...NodeID) (*testCluster, []*esClient, []*esAPI) {
	names := []string{"a", "b", "c"}
	c := newTestCluster(t, names...)
	if len(ids) == 0 {
		ids = []NodeID{"a"}
	}
	var es []*esClient
	var as []*esAPI
	for _, id := range ids {
		a := NewESHandler(c.node(id), ESConfig{}).(*esAPI)
		srv := httptest.NewServer(a)
		t.Cleanup(srv.Close)
		es = append(es, &esClient{t: t, base: srv.URL, c: c, os: true})
		as = append(as, a)
	}
	osAsyncSetup(t, es[0].base)
	return c, es, as
}

func osAsyncStats(e *esClient, a *esAPI) map[string]any {
	e.t.Helper()
	b := e.must(200, "GET", "/_plugins/_asynchronous_search/stats", "")
	s, _ := get(b, "nodes."+esNodeID(a.n.ID())+".asynchronous_search_stats").(map[string]any)
	if s == nil {
		e.t.Fatalf("stats: no entry for the local node: %v", b)
	}
	return s
}

func osAsyncWantStats(t *testing.T, s map[string]any, want map[string]float64) {
	t.Helper()
	for k, v := range want {
		if s[k] != v {
			t.Fatalf("stats %s = %v, want %v (%v)", k, s[k], v, s)
		}
	}
}

func TestOS_AsyncRunningLifecycle(t *testing.T) {
	_, es, as := osAsyncEnv(t)
	e, a := es[0], as[0]
	g := newOSAsyncGate(t)

	// wait 0: only the envelope
	r := e.do("POST", "/_plugins/_asynchronous_search?index=async-g&wait_for_completion_timeout=0ms&keep_on_completion=true", `{"size":0}`)
	if r.status != 200 || r.body["state"] != "RUNNING" || r.body["response"] != nil {
		t.Fatalf("submit wait 0: %d %s", r.status, r.raw)
	}
	if k := osAsyncTopKeys(r.raw); !reflect.DeepEqual(k, []string{"id", "state", "start_time_in_millis", "expiration_time_in_millis"}) {
		t.Fatalf("keys %v", k)
	}
	kept := r.body["id"].(string)
	if ttl := r.body["expiration_time_in_millis"].(float64) - r.body["start_time_in_millis"].(float64); ttl != 86400000 {
		t.Fatalf("default keep_alive: %v", ttl)
	}

	// wait 50ms: RUNNING with the partial response
	b := e.must(200, "POST", "/_plugins/_asynchronous_search?index=async-g&wait_for_completion_timeout=50ms", `{"size":0}`)
	plain := b["id"].(string)
	osAsyncCheckPartial(t, b, 1)
	b = e.must(200, "GET", "/_plugins/_asynchronous_search/"+kept, "")
	osAsyncCheckPartial(t, b, 1)
	osAsyncWantStats(t, osAsyncStats(e, a), map[string]float64{"submitted": 2, "initialized": 2, "running_current": 2})

	// keep_alive moves the expiration of a running search
	before := time.Now().UnixMilli()
	b = e.must(200, "GET", "/_plugins/_asynchronous_search/"+kept+"?keep_alive=2h", "")
	if x := int64(b["expiration_time_in_millis"].(float64)); x < before+7200000 || x > time.Now().UnixMilli()+7200000 {
		t.Fatalf("keep_alive 2h: expiration %d", x)
	}

	// a waiting GET sees the completion: PERSISTING when kept, then
	// STORE_RESIDENT from the store
	go func() { time.Sleep(50 * time.Millisecond); g.release() }()
	b = e.must(200, "GET", "/_plugins/_asynchronous_search/"+kept+"?wait_for_completion_timeout=10s", "")
	if b["state"] != "PERSISTING" || get(b, "response.hits.total.value") != 3.0 {
		t.Fatalf("after completion: %v", b)
	}
	b = e.must(200, "GET", "/_plugins/_asynchronous_search/"+kept, "")
	if b["state"] != "STORE_RESIDENT" || get(b, "response.hits.total.value") != 3.0 || get(b, "response._shards.successful") != 1.0 {
		t.Fatalf("stored: %v", b)
	}
	if x := int64(b["expiration_time_in_millis"].(float64)); x < before+7200000 {
		t.Fatalf("stored expiration lost the keep_alive: %d", x)
	}
	// the one not kept is gone once complete
	e.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+plain, "")
	osAsyncWantStats(t, osAsyncStats(e, a), map[string]float64{"running_current": 0, "search_completed": 2, "persisted": 1})

	// not kept, waited on: CLOSED with the response, then gone
	b = e.must(200, "POST", "/_plugins/_asynchronous_search?index=async-g&wait_for_completion_timeout=10ms", `{"size":0}`)
	id := b["id"].(string)
	go func() { time.Sleep(50 * time.Millisecond); g.release() }()
	b = e.must(200, "GET", "/_plugins/_asynchronous_search/"+id+"?wait_for_completion_timeout=10s", "")
	if b["state"] != "CLOSED" || get(b, "response.hits.total.value") != 3.0 {
		t.Fatalf("waited, not kept: %v", b)
	}
	e.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+id, "")

	// DELETE cancels a running search; nothing is stored after
	b = e.must(200, "POST", "/_plugins/_asynchronous_search?index=async-g&wait_for_completion_timeout=10ms&keep_on_completion=true", `{"size":0}`)
	id = b["id"].(string)
	if r := e.must(200, "DELETE", "/_plugins/_asynchronous_search/"+id, ""); r["acknowledged"] != true {
		t.Fatalf("delete running: %v", r)
	}
	e.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+id, "")
	g.release()
	time.Sleep(50 * time.Millisecond)
	e.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+id, "")
	osAsyncWantStats(t, osAsyncStats(e, a), map[string]float64{"cancelled": 1})

	// a search failing after the wait: a waiting GET gets CLOSED with
	// the error; failures are never stored, even kept
	b = e.must(200, "POST", "/_plugins/_asynchronous_search?index=async-nope&wait_for_completion_timeout=10ms&keep_on_completion=true", `{}`)
	id = b["id"].(string)
	if b["state"] != "RUNNING" {
		t.Fatalf("failing search before release: %v", b)
	}
	go func() { time.Sleep(50 * time.Millisecond); g.release() }()
	b = e.must(200, "GET", "/_plugins/_asynchronous_search/"+id+"?wait_for_completion_timeout=10s", "")
	if b["state"] != "CLOSED" || get(b, "error.type") != "index_not_found_exception" || b["response"] != nil {
		t.Fatalf("failed: %v", b)
	}
	e.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+id, "")
	osAsyncWantStats(t, osAsyncStats(e, a), map[string]float64{"search_failed": 1, "search_completed": 3, "submitted": 5, "initialized": 5})
}

// osAsyncCheckPartial checks the RUNNING shape 3.10.1 gives once the
// search has started: the shards known, none done, no total.
func osAsyncCheckPartial(t *testing.T, b map[string]any, shards float64) {
	t.Helper()
	if b["state"] != "RUNNING" {
		t.Fatalf("state %v: %v", b["state"], b)
	}
	resp, _ := b["response"].(map[string]any)
	want := map[string]any{"timed_out": false, "num_reduce_phases": 0.0,
		"_shards": map[string]any{"total": shards, "successful": 0.0, "skipped": 0.0, "failed": 0.0},
		"hits":    map[string]any{"max_score": nil, "hits": []any{}}}
	if resp == nil || resp["took"] == nil {
		t.Fatalf("partial response: %v", b)
	}
	delete(resp, "took")
	if !reflect.DeepEqual(resp, want) {
		t.Fatalf("partial response %s, want %s", js(resp), js(want))
	}
}

// Completed results live in .opendistro-asynchronous-search-response, so
// any coordinator serves them; a running search's GET and DELETE work
// from any coordinator too.
func TestOS_AsyncCrossNode(t *testing.T) {
	c, es, _ := osAsyncEnv(t, "a", "b")
	ea, eb := es[0], es[1]

	b := ea.must(200, "POST", "/_plugins/_asynchronous_search?index=async-g&keep_on_completion=true", `{"query":{"match_all":{}}}`)
	id := b["id"].(string)
	if b["state"] != "PERSISTING" {
		t.Fatalf("submit kept: %v", b)
	}
	g := eb.must(200, "GET", "/_plugins/_asynchronous_search/"+id, "")
	if g["state"] != "STORE_RESIDENT" || !reflect.DeepEqual(g["response"], b["response"]) || g["start_time_in_millis"] != b["start_time_in_millis"] {
		t.Fatalf("on b: %v\nsubmitted: %v", g, b)
	}
	// the stored document
	d := eb.must(200, "GET", "/"+osAsyncIndex+"/_doc/"+id, "")
	src, _ := d["_source"].(map[string]any)
	if d["found"] != true || src["start_time_millis"] != b["start_time_in_millis"] || src["expiration_time_millis"] != b["expiration_time_in_millis"] {
		t.Fatalf("stored doc: %v", d)
	}
	if _, isStr := src["response"].(string); !isStr || src["error"] != nil || src["user"] != nil {
		t.Fatalf("stored doc fields: %v", src)
	}
	eb.must(200, "DELETE", "/_plugins/_asynchronous_search/"+id, "")
	ea.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+id, "")

	gate := newOSAsyncGate(t)
	// running on a: b sees RUNNING, extends it, then sees it stored
	b = ea.must(200, "POST", "/_plugins/_asynchronous_search?index=async-g&wait_for_completion_timeout=10ms&keep_on_completion=true", `{"size":0}`)
	id = b["id"].(string)
	osAsyncCheckPartial(t, eb.must(200, "GET", "/_plugins/_asynchronous_search/"+id, ""), 1)
	before := time.Now().UnixMilli()
	x := eb.must(200, "GET", "/_plugins/_asynchronous_search/"+id+"?keep_alive=3h", "")
	if v := int64(x["expiration_time_in_millis"].(float64)); v < before+3*3600000 {
		t.Fatalf("keep_alive on b: %v", x)
	}
	go func() { time.Sleep(50 * time.Millisecond); gate.release() }()
	x = eb.must(200, "GET", "/_plugins/_asynchronous_search/"+id+"?wait_for_completion_timeout=10s", "")
	if (x["state"] != "STORE_RESIDENT" && x["state"] != "PERSISTING") || get(x, "response.hits.total.value") != 3.0 {
		t.Fatalf("after completion, on b: %v", x)
	}
	if v := int64(x["expiration_time_in_millis"].(float64)); v < before+3*3600000 {
		t.Fatalf("b's keep_alive lost when a stored it: %v", x)
	}
	ea.must(200, "DELETE", "/_plugins/_asynchronous_search/"+id, "")

	// running on a, deleted on b: never stored
	b = ea.must(200, "POST", "/_plugins/_asynchronous_search?index=async-g&wait_for_completion_timeout=10ms&keep_on_completion=true", `{"size":0}`)
	id = b["id"].(string)
	eb.must(200, "DELETE", "/_plugins/_asynchronous_search/"+id, "")
	eb.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+id, "")
	gate.release()
	time.Sleep(100 * time.Millisecond)
	ea.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+id, "")
	eb.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+id, "")

	// running on a, a dies: the search is lost
	b = ea.must(200, "POST", "/_plugins/_asynchronous_search?index=async-g&wait_for_completion_timeout=10ms&keep_on_completion=true", `{"size":0}`)
	id = b["id"].(string)
	c.kill("a")
	deadline := time.Now().Add(20 * time.Second)
	for {
		r := eb.do("GET", "/_plugins/_asynchronous_search/"+id, "")
		if r.status == 404 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("search of a dead coordinator still served: %d %s", r.status, r.raw)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func TestOS_AsyncExpiry(t *testing.T) {
	_, es, as := osAsyncEnv(t)
	e, a := es[0], as[0]
	gate := newOSAsyncGate(t)

	// a running search past its keep_alive is gone (and cancelled)
	b := e.must(200, "POST", "/_plugins/_asynchronous_search?index=async-g&wait_for_completion_timeout=10ms&keep_on_completion=true", `{"size":0}`)
	id := b["id"].(string)
	e.must(200, "GET", "/_plugins/_asynchronous_search/"+id+"?keep_alive=1ms", "")
	time.Sleep(20 * time.Millisecond)
	e.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+id, "")
	gate.open()
	time.Sleep(50 * time.Millisecond)
	e.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+id, "")

	// a stored result past its expiration stays readable until the
	// cleanup deletes it, as in 3.10.1
	b = e.must(200, "POST", "/_plugins/_asynchronous_search?index=async-g&keep_on_completion=true&keep_alive=1m", `{"size":0}`)
	id = b["id"].(string)
	keep := e.must(200, "POST", "/_plugins/_asynchronous_search?index=async-g&keep_on_completion=true", `{"size":0}`)["id"].(string)
	e.must(200, "GET", "/_plugins/_asynchronous_search/"+id+"?keep_alive=1ms", "")
	time.Sleep(20 * time.Millisecond)
	if b := e.must(200, "GET", "/_plugins/_asynchronous_search/"+id, ""); b["state"] != "STORE_RESIDENT" {
		t.Fatalf("expired, before cleanup: %v", b)
	}
	if err := osAsyncSvcOf(a).reap(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.mustErr(404, "resource_not_found_exception", "GET", "/_plugins/_asynchronous_search/"+id, "")
	e.must(200, "GET", "/_plugins/_asynchronous_search/"+keep, "")
}

// The id is the plugin's: URL-safe base64 (padded) of the node id, the
// task id, the context id and the context's number, as stream strings.
func TestOS_AsyncID(t *testing.T) {
	_, es, as := osAsyncEnv(t)
	e, a := es[0], as[0]
	var nums []string
	for i := 0; i < 2; i++ {
		id := e.must(200, "POST", "/_plugins/_asynchronous_search?index=async-g", `{"size":0}`)["id"].(string)
		raw, err := base64.URLEncoding.DecodeString(id)
		if err != nil {
			t.Fatalf("id %q: %v", id, err)
		}
		var parts []string
		for len(raw) > 0 {
			n := int(raw[0])
			if n >= 0x80 || 1+n > len(raw) {
				t.Fatalf("id %q: bad string", id)
			}
			parts = append(parts, string(raw[1:1+n]))
			raw = raw[1+n:]
		}
		if len(parts) != 4 || parts[0] != esNodeID(a.n.ID()) || len(parts[2]) != 20 {
			t.Fatalf("id parts %q", parts)
		}
		nums = append(nums, parts[3])
	}
	if nums[0] == nums[1] {
		t.Fatalf("context numbers repeat: %v", nums)
	}
}

func TestOS_AsyncCatPlugins(t *testing.T) {
	e := newOS(t)
	r := e.do("GET", "/_cat/plugins?format=json&h=component,description", "")
	var rows []map[string]any
	if err := json.Unmarshal(r.raw, &rows); err != nil {
		t.Fatalf("%s", r.raw)
	}
	found := false
	for _, row := range rows {
		if row["component"] == "opensearch-asynchronous-search" {
			found = row["description"] == "Provides support for asynchronous search"
		}
	}
	if !found {
		t.Fatalf("opensearch-asynchronous-search not listed: %s", r.raw)
	}
}
