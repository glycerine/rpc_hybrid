package brief

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The Security plugin (opensearch-security): HTTP Basic authentication
// against internal users, the security REST API, role-based authorization
// and multi-tenancy (os_security*.go).
//
// TestOS_SecurityGolden replays test_vectors/os_security/cases.json, in
// order, against Brief with security enabled and the demo configuration of
// OpenSearch 3.10.1's docker image (the internal users of
// internal_users.json, admin's password osSecTestAdminPass), and requires
// the status and body real OpenSearch gave (golden.json). To re-record
// against a fresh opensearchproject/opensearch:3.10.1 started with
// OPENSEARCH_INITIAL_ADMIN_PASSWORD=Brief-Sec-Test-1! (security on, HTTPS
// with demo certificates):
//
//	OS_SEC_RECORD=https://127.0.0.1:9279 go test -count=1 -run TestOS_SecurityGolden .
//
// The recorder first removes what an earlier recording left behind.

const osSecTestAdminPass = "Brief-Sec-Test-1!"

type osSecCase struct {
	Name    string            `json:"name"`
	User    string            `json:"user"` // "admin", "name:password", or "" (no Authorization)
	Method  string            `json:"method"`
	Path    string            `json:"path"`
	Body    string            `json:"body"`
	Headers map[string]string `json:"headers"`
	Ignore  []string          `json:"ignore"`  // dotted paths dropped before comparing; * matches any key
	Compare string            `json:"compare"` // "" (whole body), "status", "error" (type and reason)
}

type osSecGolden struct {
	Status   int    `json:"status"`
	Body     any    `json:"body,omitempty"`
	Text     string `json:"text,omitempty"`
	WWWAuth  string `json:"www_authenticate,omitempty"`
	CTypeTxt bool   `json:"text_plain,omitempty"`
}

type osSecHTTPResp struct {
	status int
	hdr    http.Header
	raw    []byte
	body   any
}

func osSecDo(t *testing.T, cl *http.Client, base string, c osSecCase) osSecHTTPResp {
	t.Helper()
	var rd io.Reader
	if c.Body != "" {
		rd = strings.NewReader(c.Body)
	}
	req, err := http.NewRequest(c.Method, base+c.Path, rd)
	if err != nil {
		t.Fatal(err)
	}
	if c.Body != "" {
		ct := "application/json"
		if strings.Contains(c.Path, "_bulk") || strings.Contains(c.Path, "_msearch") {
			ct = "application/x-ndjson"
		}
		req.Header.Set("Content-Type", ct)
	}
	switch {
	case c.User == "admin":
		req.SetBasicAuth("admin", osSecTestAdminPass)
	case c.User != "":
		u, p, _ := strings.Cut(c.User, ":")
		req.SetBasicAuth(u, p)
	}
	for k, v := range c.Headers {
		req.Header.Set(k, v)
	}
	resp, err := cl.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	r := osSecHTTPResp{status: resp.StatusCode, hdr: resp.Header, raw: raw}
	if len(raw) > 0 && (raw[0] == '{' || raw[0] == '[') {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		d.Decode(&r.body)
	}
	return r
}

func osSecCases(t *testing.T) []osSecCase {
	var cs []osSecCase
	readJSON(t, "test_vectors/os_security/cases.json", &cs)
	return cs
}

// osSecTestConfig is the demo configuration: the image's internal users
// with admin's password set, on top of Brief's built-in demo roles.
func osSecTestConfig(t *testing.T) *SecurityConfig {
	var users map[string]map[string]any
	readJSON(t, "test_vectors/os_security/internal_users.json", &users)
	// the demo installer sets plugins.security.compliance.salt
	return &SecurityConfig{AdminPassword: osSecTestAdminPass, Users: users, ComplianceSalt: "ZYh9%S*Rdkn@KSVO"}
}

// newOSSec is a three-node cluster serving the OpenSearch API with
// security on.
func newOSSec(t *testing.T) (*testCluster, string) {
	c := newTestCluster(t, "a", "b", "c")
	srv := httptest.NewServer(NewESHandler(c.any(), ESConfig{Security: osSecTestConfig(t)}))
	t.Cleanup(srv.Close)
	return c, srv.URL
}

func osSecRecord(t *testing.T, base string, cases []osSecCase) {
	osSecRecordTo(t, base, cases, "test_vectors/os_security/golden.json", osSecClean)
}

// osSecClean removes what an earlier recording of os_security left.
func osSecClean(do func(method, path, body string)) {
	// a connection per request: after a no-handler 400, OpenSearch 3.10.1
	// answers the next request on the same connection with 401
	api := "/_plugins/_security/api/"
	for _, u := range []string{"alice", "nobody", "carol", "bob", "eve", "dave"} {
		do("DELETE", api+"internalusers/"+u, "")
	}
	for _, r := range []string{"r_logs", "r_bulk", "r2", "r3", "bad"} {
		do("DELETE", api+"rolesmapping/"+r, "")
		do("DELETE", api+"roles/"+r, "")
	}
	for _, g := range []string{"ag1", "ag2"} {
		do("DELETE", api+"actiongroups/"+g, "")
	}
	for _, x := range []string{"team1", "t2"} {
		do("DELETE", api+"tenants/"+x, "")
	}
	do("PUT", api+"rolesmapping/all_access", `{"backend_roles":["admin"],"description":"Maps admin to all_access"}`)
	for _, ix := range []string{"logs-1", "other", "logs-new", "newidx", "logs-2", ".kibana_*"} {
		do("DELETE", "/"+ix+"?expand_wildcards=all", "")
	}
}

// osSecRecordTo replays cases against OpenSearch at base, after clean,
// and writes what it answered to golden.
func osSecRecordTo(t *testing.T, base string, cases []osSecCase, goldenPath string, clean func(do func(method, path, body string))) {
	// a connection per request: after a no-handler 400, OpenSearch 3.10.1
	// answers the next request on the same connection with 401
	cl := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, DisableKeepAlives: true}}
	clean(func(method, path, body string) {
		osSecDo(t, cl, base, osSecCase{User: "admin", Method: method, Path: path, Body: body})
	})
	golden := map[string]osSecGolden{}
	for _, c := range cases {
		r := osSecDo(t, cl, base, c)
		g := osSecGolden{Status: r.status, WWWAuth: r.hdr.Get("WWW-Authenticate")}
		if r.body != nil {
			g.Body = r.body
		} else {
			g.Text = string(r.raw)
			g.CTypeTxt = strings.HasPrefix(r.hdr.Get("Content-Type"), "text/plain")
		}
		golden[c.Name] = g
	}
	b, _ := json.MarshalIndent(golden, "", " ")
	if err := os.WriteFile(goldenPath, append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

// osSecDrop removes path (dotted, * for any key or element) from v.
func osSecDrop(v any, path []string) {
	if len(path) == 0 {
		return
	}
	switch x := v.(type) {
	case map[string]any:
		for k, c := range x {
			if path[0] == "*" || path[0] == k {
				if len(path) == 1 {
					delete(x, k)
				} else {
					osSecDrop(c, path[1:])
				}
			}
		}
	case []any:
		for i, c := range x {
			if path[0] == "*" || path[0] == fmt.Sprint(i) {
				osSecDrop(c, path[1:])
			}
		}
	}
}

func osSecNorm(v any, ignore []string) any {
	v = normalizeJSON(v)
	for _, p := range ignore {
		osSecDrop(v, strings.Split(p, "."))
	}
	return v
}

func TestOS_SecurityGolden(t *testing.T) {
	cases := osSecCases(t)
	if rec := os.Getenv("OS_SEC_RECORD"); rec != "" {
		osSecRecord(t, rec, cases)
	}
	osSecReplay(t, cases, "test_vectors/os_security/golden.json")
}

// osSecReplay runs cases against Brief with security on and compares
// each answer with golden's.
func osSecReplay(t *testing.T, cases []osSecCase, goldenPath string) {
	var golden map[string]osSecGolden
	readJSON(t, goldenPath, &golden)
	_, base := newOSSec(t)
	cl := &http.Client{}
	for _, c := range cases {
		want, ok := golden[c.Name]
		if !ok {
			t.Fatalf("%s: no golden; record with OS_SEC_RECORD", c.Name)
		}
		r := osSecDo(t, cl, base, c)
		if r.status != want.Status {
			t.Errorf("%s: %s %s: status %d, want %d\n got: %s\nwant: %s", c.Name, c.Method, c.Path, r.status, want.Status,
				trunc(string(r.raw), 1500), trunc(js(want.Body)+want.Text, 1500))
			continue
		}
		if g := r.hdr.Get("WWW-Authenticate"); g != want.WWWAuth {
			t.Errorf("%s: WWW-Authenticate %q, want %q", c.Name, g, want.WWWAuth)
		}
		if !strings.HasPrefix(r.hdr.Get("X-OpenSearch-Version"), "OpenSearch/") {
			t.Errorf("%s: no X-OpenSearch-Version", c.Name)
		}
		switch c.Compare {
		case "status":
			continue
		case "error":
			if g, w := get(r.body, "error.type"), get(want.Body, "error.type"); g != w {
				t.Errorf("%s: error.type %v, want %v: %s", c.Name, g, w, trunc(string(r.raw), 1000))
			}
			if g, w := get(r.body, "error.reason"), get(want.Body, "error.reason"); g != w {
				t.Errorf("%s: error.reason\n got %v\nwant %v", c.Name, g, w)
			}
			continue
		}
		if want.Body == nil {
			if string(r.raw) != want.Text {
				t.Errorf("%s: body %q, want %q", c.Name, r.raw, want.Text)
			}
			if want.CTypeTxt && !strings.HasPrefix(r.hdr.Get("Content-Type"), "text/plain") {
				t.Errorf("%s: Content-Type %q, want text/plain", c.Name, r.hdr.Get("Content-Type"))
			}
			continue
		}
		g, w := osSecNorm(r.body, c.Ignore), osSecNorm(want.Body, c.Ignore)
		if !reflect.DeepEqual(g, w) {
			t.Errorf("%s: %s %s: body differs\n got: %s\nwant: %s", c.Name, c.Method, c.Path, trunc(js(g), 3000), trunc(js(w), 3000))
		}
	}
}

// Security is off unless configured: no authentication, no
// /_plugins/_security routes, and _cat/plugins does not list it.
func TestOS_SecurityOffByDefault(t *testing.T) {
	e := newOS(t)
	e.must(200, "GET", "/", "")
	r := e.do("GET", "/_plugins/_security/authinfo", "")
	if r.status != 400 || !strings.Contains(fmt.Sprint(r.body["error"]), "no handler found") {
		t.Fatalf("authinfo without security: %d %s", r.status, r.raw)
	}
	r = e.do("GET", "/_cat/plugins?format=json", "")
	if strings.Contains(string(r.raw), "opensearch-security") {
		t.Fatalf("_cat/plugins lists security when it is off: %s", r.raw)
	}
}

// With security on, _cat/plugins lists opensearch-security on each node.
func TestOS_SecurityCatPlugins(t *testing.T) {
	_, base := newOSSec(t)
	r := osSecDo(t, &http.Client{}, base, osSecCase{User: "admin", Method: "GET", Path: "/_cat/plugins?format=json"})
	if r.status != 200 || strings.Count(string(r.raw), `"opensearch-security"`) != 3 {
		t.Fatalf("_cat/plugins: %d %s", r.status, r.raw)
	}
}

// Every route Brief serves maps to an OpenSearch action name, so that no
// route falls to the catch-all that only cluster-wide '*' grants.
func TestOS_SecurityRouteActions(t *testing.T) {
	c := newTestCluster(t, "a")
	a := NewESHandler(c.any(), ESConfig{Security: osSecTestConfig(t)}).(*esAPI)
	var missing []string
	for _, rt := range a.routes {
		if _, ok := osSecRouteAction(rt.method, rt.pattern); !ok {
			missing = append(missing, rt.method+" /"+strings.Join(rt.pattern, "/"))
		}
	}
	if len(missing) > 0 {
		t.Fatalf("routes without an action:\n%s", strings.Join(missing, "\n"))
	}
}

// The tenant index names are OpenSearch's: .kibana_<String.hashCode>_<name
// lowercased, other than [a-z0-9] removed>.
func TestOS_SecurityTenantIndexName(t *testing.T) {
	for tenant, want := range map[string]string{
		"admin_tenant": ".kibana_-152937574_admintenant",
		"team1":        ".kibana_110233972_team1",
		"alice":        ".kibana_92903040_alice",
	} {
		if g := osSecTenantIndex(".kibana", tenant); g != want {
			t.Errorf("%s: %s, want %s", tenant, g, want)
		}
	}
}

// A change made through one node's API takes effect on another node
// without a restart.
func TestOS_SecurityLiveAcrossNodes(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	cfg := osSecTestConfig(t)
	cfg.Reload = 50 * time.Millisecond
	s1 := httptest.NewServer(NewESHandler(c.node("a"), ESConfig{Security: cfg}))
	t.Cleanup(s1.Close)
	s2 := httptest.NewServer(NewESHandler(c.node("b"), ESConfig{Security: cfg}))
	t.Cleanup(s2.Close)
	cl := &http.Client{}
	who := osSecCase{User: "zed:Zed-Passw0rd!xy", Method: "GET", Path: "/_plugins/_security/authinfo"}
	if r := osSecDo(t, cl, s2.URL, who); r.status != 401 {
		t.Fatalf("zed before creation: %d", r.status)
	}
	if r := osSecDo(t, cl, s1.URL, osSecCase{User: "admin", Method: "PUT", Path: "/_plugins/_security/api/internalusers/zed",
		Body: `{"password":"Zed-Passw0rd!xy","backend_roles":["readall"]}`}); r.status != 201 {
		t.Fatalf("create zed: %d %s", r.status, r.raw)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		r := osSecDo(t, cl, s2.URL, who)
		if r.status == 200 {
			if get(r.body, "roles.0") != "readall" {
				t.Fatalf("zed roles: %s", r.raw)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("zed not visible on node b: %d %s", r.status, r.raw)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// a role change is enforced on the other node too
	osSecDo(t, cl, s1.URL, osSecCase{User: "admin", Method: "PUT", Path: "/x1/_doc/1?refresh=true", Body: `{"a":1}`})
	if r := osSecDo(t, cl, s2.URL, osSecCase{User: "zed:Zed-Passw0rd!xy", Method: "GET", Path: "/x1/_search"}); r.status != 200 {
		t.Fatalf("readall search: %d %s", r.status, r.raw)
	}
	osSecDo(t, cl, s1.URL, osSecCase{User: "admin", Method: "PUT", Path: "/_plugins/_security/api/internalusers/zed",
		Body: `{"password":"Zed-Passw0rd!xy","backend_roles":[]}`})
	deadline = time.Now().Add(5 * time.Second)
	for {
		r := osSecDo(t, cl, s2.URL, osSecCase{User: "zed:Zed-Passw0rd!xy", Method: "GET", Path: "/x1/_search"})
		if r.status == 403 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("revocation not enforced on node b: %d %s", r.status, r.raw)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The security index itself is not readable through the document APIs,
// not even by all_access: its contents are only served by the REST API.
func TestOS_SecurityIndexProtected(t *testing.T) {
	_, base := newOSSec(t)
	cl := &http.Client{}
	osSecDo(t, cl, base, osSecCase{User: "admin", Method: "GET", Path: "/_plugins/_security/authinfo"})
	for _, p := range []string{"/.opendistro_security/_search", "/.opendistro_security/_doc/internalusers", "/.opendistro*/_search?expand_wildcards=all"} {
		r := osSecDo(t, cl, base, osSecCase{User: "admin", Method: "GET", Path: p})
		if r.status != 403 || get(r.body, "error.type") != "security_exception" {
			t.Errorf("%s: %d %s", p, r.status, trunc(string(r.raw), 500))
		}
	}
	r := osSecDo(t, cl, base, osSecCase{User: "admin", Method: "DELETE", Path: "/.opendistro_security"})
	if r.status != 403 {
		t.Errorf("delete security index: %d %s", r.status, r.raw)
	}
}

// The tenancy rewrite on Brief: a tenant's saved objects live in its own
// index, created on first use as <name>_1 with alias <name>.
func TestOS_SecurityTenantRewrite(t *testing.T) {
	_, base := newOSSec(t)
	cl := &http.Client{}
	h := map[string]string{"securitytenant": "admin_tenant"}
	r := osSecDo(t, cl, base, osSecCase{User: "admin", Method: "POST", Path: "/_bulk?refresh=true", Headers: h,
		Body: "{\"index\":{\"_index\":\".kibana\",\"_id\":\"config:1\"}}\n{\"type\":\"config\"}\n"})
	if r.status != 200 || get(r.body, "items.0.index._index") != ".kibana_-152937574_admintenant_1" {
		t.Fatalf("bulk into tenant: %d %s", r.status, r.raw)
	}
	r = osSecDo(t, cl, base, osSecCase{User: "admin", Method: "POST", Path: "/_mget", Headers: h,
		Body: `{"docs":[{"_index":".kibana","_id":"config:1"}]}`})
	if get(r.body, "docs.0.found") != true {
		t.Fatalf("mget from tenant: %d %s", r.status, r.raw)
	}
	// kibanaserver addresses .kibana itself
	r = osSecDo(t, cl, base, osSecCase{User: "kibanaserver:kibanaserver", Method: "GET", Path: "/.kibana/_doc/config:1", Headers: h})
	if r.status != 404 {
		t.Fatalf("kibanaserver is not rewritten: %d %s", r.status, r.raw)
	}
}

// Brief's native API under /_brief/ is behind authentication too, and
// needs cluster-wide rights.
func TestOS_SecurityNativeAPI(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	srv := httptest.NewServer(NewHTTPHandlerES(c.any(), ESConfig{Security: osSecTestConfig(t)}))
	t.Cleanup(srv.Close)
	cl := &http.Client{}
	if r := osSecDo(t, cl, srv.URL, osSecCase{Method: "GET", Path: "/_brief/"}); r.status != 401 {
		t.Fatalf("native without auth: %d %s", r.status, r.raw)
	}
	if r := osSecDo(t, cl, srv.URL, osSecCase{User: "readall:readall", Method: "GET", Path: "/_brief/"}); r.status != 403 {
		t.Fatalf("native as readall: %d %s", r.status, r.raw)
	}
	if r := osSecDo(t, cl, srv.URL, osSecCase{User: "admin", Method: "GET", Path: "/_brief/"}); r.status != 200 {
		t.Fatalf("native as admin: %d %s", r.status, r.raw)
	}
}

// LoadSecurityConfig reads the bootstrap file of brief serve -security.
func TestOS_SecurityLoadConfig(t *testing.T) {
	p := t.TempDir() + "/sec.json"
	os.WriteFile(p, []byte(`{"admin_password":"Pw-Long-enough-1!","internalusers":{"ops":{"password":"Ops-Passw0rd!xy","backend_roles":["readall"]}},"roles":{"r":{"cluster_permissions":["cluster_monitor"]}}}`), 0o600)
	cfg, err := LoadSecurityConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AdminPassword != "Pw-Long-enough-1!" || cfg.Users["ops"] == nil || cfg.Config["roles"]["r"] == nil {
		t.Fatalf("loaded %+v", cfg)
	}
	if _, err := LoadSecurityConfig(p + ".missing"); err == nil {
		t.Fatal("missing file accepted")
	}
	os.WriteFile(p, []byte(`{"roles":{}}`), 0o600)
	if _, err := LoadSecurityConfig(p); err == nil {
		t.Fatal("a config without any user to log in with was accepted")
	}
}

// OpenSearch-Dashboards boots as its server user (kibanaserver, role
// kibana_server): replaying the full image's captured boot against Brief
// with security on gives the captured statuses, none of them 401 or 403.
func TestOS_SecurityDashboardsBoot(t *testing.T) {
	_, base := newOSSec(t)
	b, err := os.ReadFile("test_vectors/capture/os3.10.1/osd_full_boot.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var x struct {
			Method  string `json:"method"`
			Path    string `json:"path"`
			Query   string `json:"query"`
			ReqBody any    `json:"reqBody"`
			Status  int    `json:"status"`
		}
		if err := json.Unmarshal([]byte(line), &x); err != nil {
			t.Fatal(err)
		}
		c := osSecCase{User: "kibanaserver:kibanaserver", Method: x.Method, Path: x.Path}
		if x.Query != "" {
			c.Path += "?" + x.Query
		}
		if seen[c.Method+c.Path] {
			continue
		}
		seen[c.Method+c.Path] = true
		if x.ReqBody != nil {
			c.Body = js(x.ReqBody)
		}
		r := osSecDo(t, &http.Client{}, base, c)
		if r.status != x.Status {
			t.Errorf("%s %s: %d, want %d: %s", c.Method, c.Path, r.status, x.Status, trunc(string(r.raw), 400))
		}
	}
	// the login page's calls, as the user logging in
	for _, p := range []string{"/_plugins/_security/authinfo", "/_plugins/_security/dashboardsinfo", "/_plugins/_security/api/account"} {
		if r := osSecDo(t, &http.Client{}, base, osSecCase{User: "kibanaro:kibanaro", Method: "GET", Path: p}); r.status != 200 {
			t.Errorf("%s as kibanaro: %d %s", p, r.status, r.raw)
		}
	}
}
