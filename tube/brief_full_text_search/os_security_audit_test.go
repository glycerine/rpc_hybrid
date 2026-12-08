package brief

import (
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"
)

// TestOS_SecurityAuditConfigGolden replays test_vectors/os_security_audit:
// the audit configuration API (GET /_plugins/_security/api/audit, PUT
// .../audit/config, PATCH .../audit) as OpenSearch 3.10.1 answered with
// the demo configuration. Re-record as TestOS_SecurityGolden:
//
//	OS_SEC_RECORD=https://127.0.0.1:9279 go test -count=1 -run TestOS_SecurityAuditConfigGolden .
func TestOS_SecurityAuditConfigGolden(t *testing.T) {
	var cases []osSecCase
	readJSON(t, "test_vectors/os_security_audit/cases.json", &cases)
	const golden = "test_vectors/os_security_audit/golden.json"
	if rec := os.Getenv("OS_SEC_RECORD"); rec != "" {
		osSecRecordTo(t, rec, cases, golden, func(do func(method, path, body string)) {})
	}
	osSecReplay(t, cases, golden)
}

// osAuditEvents polls the audit log (as admin) until want(events) holds,
// and returns the events.
func osAuditEvents(t *testing.T, base string, want func([]map[string]any) bool) []map[string]any {
	t.Helper()
	cl := &http.Client{}
	var evs []map[string]any
	for deadline := time.Now().Add(10 * time.Second); ; {
		osSecDo(t, cl, base, osSecCase{User: "admin", Method: "POST", Path: "/security-auditlog-*/_refresh?ignore_unavailable=true&allow_no_indices=true"})
		r := osSecDo(t, cl, base, osSecCase{User: "admin", Method: "POST", Path: "/security-auditlog-*/_search?ignore_unavailable=true&allow_no_indices=true",
			Body: `{"size":1000,"sort":[{"@timestamp":"asc"}]}`})
		evs = evs[:0]
		if hs, ok := get(r.body, "hits.hits").([]any); ok {
			for _, h := range hs {
				evs = append(evs, get(h, "_source").(map[string]any))
			}
		}
		if want(evs) || time.Now().After(deadline) {
			return evs
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func osAuditOf(evs []map[string]any, cat string) []map[string]any {
	var out []map[string]any
	for _, e := range evs {
		if e["audit_category"] == cat {
			out = append(out, e)
		}
	}
	return out
}

// The audit log: with the demo audit configuration a failed login, a
// missing privilege, an index admin action and a security configuration
// write are each one event in security-auditlog-YYYY.MM.dd, with
// OpenSearch 3.10.1's fields; AUTHENTICATED and GRANTED_PRIVILEGES are
// logged once enabled, never for an ignored user (kibanaserver), and
// nothing is logged with audit disabled.
func TestOS_SecurityAuditEvents(t *testing.T) {
	_, base := newOSSec(t)
	cl := &http.Client{}
	do := func(user, method, path, body string) osSecHTTPResp {
		return osSecDo(t, cl, base, osSecCase{User: user, Method: method, Path: path, Body: body})
	}
	api := "/_plugins/_security/api/"
	if r := do("admin:wrong", "GET", "/aud-1/_search?q=x", ""); r.status != 401 {
		t.Fatalf("bad login: %d", r.status)
	}
	do("admin", "PUT", "/aud-1", `{}`)
	do("admin", "PUT", api+"roles/r_aud", `{"index_permissions":[{"index_patterns":["aud-1"],"allowed_actions":["read"]}]}`)
	do("admin", "PUT", api+"internalusers/audu", `{"password":"Aud-User-Pass-1!","opendistro_security_roles":["r_aud"]}`)
	if r := do("audu:Aud-User-Pass-1!", "POST", "/aud-1/_mget", `{"ids":["1"]}`); r.status != 403 {
		t.Fatalf("mget: %d %s", r.status, r.raw)
	}
	evs := osAuditEvents(t, base, func(evs []map[string]any) bool {
		return len(osAuditOf(evs, "FAILED_LOGIN")) > 0 && len(osAuditOf(evs, "MISSING_PRIVILEGES")) > 0 &&
			len(osAuditOf(evs, "INDEX_EVENT")) > 0 && len(osAuditOf(evs, "COMPLIANCE_INTERNAL_CONFIG_WRITE")) >= 2
	})
	common := []string{"@timestamp", "audit_category", "audit_cluster_name", "audit_format_version", "audit_node_host_address",
		"audit_node_host_name", "audit_node_id", "audit_node_name", "audit_request_origin", "audit_request_remote_address", "audit_request_effective_user"}
	has := func(e map[string]any, keys ...string) {
		t.Helper()
		for _, k := range append(common, keys...) {
			if _, ok := e[k]; !ok {
				t.Errorf("%s: no %s: %v", e["audit_category"], k, e)
			}
		}
		if fmt.Sprint(e["audit_format_version"]) != "4" || e["audit_request_origin"] != "REST" {
			t.Errorf("event %v", e)
		}
	}
	fl := osAuditOf(evs, "FAILED_LOGIN")
	if len(fl) != 1 {
		t.Fatalf("FAILED_LOGIN events %v", evs)
	}
	has(fl[0], "audit_request_layer", "audit_rest_request_method", "audit_rest_request_path", "audit_rest_request_params", "audit_rest_request_headers", "audit_request_effective_user_is_admin")
	if fl[0]["audit_request_effective_user"] != "admin" || fl[0]["audit_request_layer"] != "REST" || fl[0]["audit_rest_request_path"] != "/aud-1/_search" ||
		jsonStr(fl[0]["audit_rest_request_params"]) != `{"q":"x"}` || get(fl[0], "audit_rest_request_headers.authorization") != nil {
		t.Errorf("FAILED_LOGIN %v", fl[0])
	}
	mp := osAuditOf(evs, "MISSING_PRIVILEGES")
	if len(mp) != 1 {
		t.Fatalf("MISSING_PRIVILEGES events %v", mp)
	}
	has(mp[0], "audit_request_layer", "audit_request_privilege", "audit_request_auth_method")
	if mp[0]["audit_request_effective_user"] != "audu" || mp[0]["audit_request_privilege"] != "indices:data/read/mget" || mp[0]["audit_request_layer"] != "TRANSPORT" || mp[0]["audit_request_auth_method"] != "basic" {
		t.Errorf("MISSING_PRIVILEGES %v", mp[0])
	}
	// (the polling's _refresh is an index admin action too)
	var ie []map[string]any
	for _, e := range osAuditOf(evs, "INDEX_EVENT") {
		if e["audit_request_privilege"] == "indices:admin/create" {
			ie = append(ie, e)
		}
	}
	if len(ie) != 1 || jsonStr(ie[0]["audit_trace_indices"]) != `["aud-1"]` {
		t.Errorf("INDEX_EVENT %v", ie)
	} else {
		has(ie[0], "audit_request_layer", "audit_request_privilege")
	}
	cw := osAuditOf(evs, "COMPLIANCE_INTERNAL_CONFIG_WRITE")
	docs := map[string]bool{}
	for _, e := range cw {
		has(e, "audit_trace_doc_id", "audit_trace_indices", "audit_compliance_operation")
		docs[fmt.Sprint(e["audit_trace_doc_id"])] = true
		if jsonStr(e["audit_trace_indices"]) != `[".opendistro_security"]` || e["audit_request_effective_user"] != "admin" {
			t.Errorf("COMPLIANCE_INTERNAL_CONFIG_WRITE %v", e)
		}
	}
	if !docs["roles"] || !docs["internalusers"] {
		t.Errorf("config writes %v", cw)
	}
	if n := len(osAuditOf(evs, "AUTHENTICATED")) + len(osAuditOf(evs, "GRANTED_PRIVILEGES")); n != 0 {
		t.Errorf("disabled categories logged %d events", n)
	}

	// enable AUTHENTICATED and GRANTED_PRIVILEGES
	if r := do("admin", "PATCH", api+"audit", `[{"op":"replace","path":"/config/audit/disabled_categories","value":[]}]`); r.status != 200 {
		t.Fatalf("patch: %d %s", r.status, r.raw)
	}
	do("audu:Aud-User-Pass-1!", "GET", "/aud-1/_search", "")
	do("kibanaserver:kibanaserver", "GET", "/aud-1/_search", "")
	evs = osAuditEvents(t, base, func(evs []map[string]any) bool {
		return len(osAuditOf(evs, "AUTHENTICATED")) > 0 && len(osAuditOf(evs, "GRANTED_PRIVILEGES")) > 0
	})
	for _, cat := range []string{"AUTHENTICATED", "GRANTED_PRIVILEGES"} {
		found := false
		for _, e := range osAuditOf(evs, cat) {
			switch e["audit_request_effective_user"] {
			case "kibanaserver":
				t.Errorf("%s logged for an ignored user: %v", cat, e)
			case "audu":
				found = true
			}
		}
		if !found {
			t.Errorf("no %s for audu", cat)
		}
	}

	// audit off: nothing more
	do("admin", "PATCH", api+"audit", `[{"op":"replace","path":"/config/enabled","value":false}]`)
	time.Sleep(200 * time.Millisecond)
	before := len(osAuditOf(osAuditEvents(t, base, func([]map[string]any) bool { return true }), "FAILED_LOGIN"))
	do("audu:wrong", "GET", "/aud-1/_search", "")
	time.Sleep(300 * time.Millisecond)
	if after := len(osAuditOf(osAuditEvents(t, base, func([]map[string]any) bool { return true }), "FAILED_LOGIN")); after != before {
		t.Errorf("audit off: FAILED_LOGIN %d -> %d", before, after)
	}
}
