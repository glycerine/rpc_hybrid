package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type apiClient struct {
	t    *testing.T
	base string
}

func newAPI(t *testing.T, c *testCluster) *apiClient {
	srv := httptest.NewServer(NewNativeHandler(c.any()))
	t.Cleanup(srv.Close)
	return &apiClient{t: t, base: srv.URL}
}

// do sends a request and decodes the JSON reply into a generic map.
func (a *apiClient) do(method, path, body string) (int, map[string]any) {
	a.t.Helper()
	req, err := http.NewRequest(method, a.base+path, strings.NewReader(body))
	if err != nil {
		a.t.Fatal(err)
	}
	if strings.Contains(path, "_bulk") {
		req.Header.Set("Content-Type", "application/x-ndjson")
	} else if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		a.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var m map[string]any
	if len(raw) > 0 && raw[0] == '{' {
		if err := json.Unmarshal(raw, &m); err != nil {
			a.t.Fatalf("%s %s: bad json %q", method, path, raw)
		}
	} else {
		m = map[string]any{"_raw": string(raw)}
	}
	return resp.StatusCode, m
}

func (a *apiClient) must(code int, method, path, body string) map[string]any {
	a.t.Helper()
	got, m := a.do(method, path, body)
	if got != code {
		a.t.Fatalf("%s %s: status %d want %d: %v", method, path, got, code, m)
	}
	return m
}

func num(v any) int { f, _ := v.(float64); return int(f) }

func itoa(i int) string { b, _ := json.Marshal(i); return string(b) }

func TestHTTP_ClusterEndpoints(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	c.createIndex("h", 2)
	m := api.must(200, "GET", "/_cluster/health", "")
	if m["status"] != "green" || num(m["number_of_nodes"]) != 3 || num(m["copysets"]) != 1 {
		t.Fatalf("%v", m)
	}
	_, m = api.do("GET", "/_cat/nodes", "")
	for _, id := range []string{"a", "b", "c"} {
		if !strings.Contains(m["_raw"].(string), `"`+id+`"`) {
			t.Fatalf("cat nodes missing %s: %v", id, m)
		}
	}
	eventually(t, "six shard replicas listed", func() bool {
		_, m := api.do("GET", "/_cat/shards", "")
		var shards []ReplicaStatus
		return json.Unmarshal([]byte(m["_raw"].(string)), &shards) == nil && len(shards) == 6
	})
	_, m = api.do("GET", "/_cat/copysets", "")
	if !strings.Contains(m["_raw"].(string), "h/0") {
		t.Fatalf("cat copysets: %v", m)
	}
	c.kill("c")
	eventually(t, "health turns yellow", func() bool {
		_, m := api.do("GET", "/_cluster/health", "")
		return m["status"] == "yellow"
	})
	api.must(404, "GET", "/_nothing_here", "")
	api.must(404, "PATCH", "/h", "")
}

func TestHTTP_ErrorBodyShape(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	m := api.must(404, "GET", "/missing/_doc/1", "")
	e, ok := m["error"].(map[string]any)
	if !ok || e["type"] == nil || e["reason"] == nil || num(m["status"]) != 404 {
		t.Fatalf("%v", m)
	}
	_ = bytes.MinRead
}

// POST /_brief/drain/{node} starts a drain, DELETE cancels it (§19.4).
func TestHTTP_Drain(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	api.must(400, "POST", "/_brief/drain/zz", "") // not a known node
	api.must(200, "POST", "/_brief/drain/a", "")
	if v, _ := loadView(context.Background(), c.cp); !v.drain["a"] {
		t.Fatal("drain record not written")
	}
	api.must(200, "DELETE", "/_brief/drain/a", "")
	if v, _ := loadView(context.Background(), c.cp); v.drain["a"] {
		t.Fatal("drain record not removed")
	}
}
