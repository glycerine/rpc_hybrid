package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

// The Security plugin's audit log: events written to the day's
// security-auditlog-YYYY.MM.dd index (the internal_opensearch sink), in
// audit_format_version 4, configured by the "audit" document of the
// security index (GET /_plugins/_security/api/audit, PUT .../audit/config,
// PATCH .../audit).
//
// Brief logs FAILED_LOGIN and AUTHENTICATED (REST layer),
// MISSING_PRIVILEGES, GRANTED_PRIVILEGES and INDEX_EVENT (transport
// layer: the action the request maps to), and
// COMPLIANCE_INTERNAL_CONFIG_WRITE (a security configuration write).
// Events are written in the background. Not logged: BAD_HEADERS,
// SSL_EXCEPTION, the COMPLIANCE_DOC_* and *_SETTINGS_CHANGED categories,
// and COMPLIANCE_INTERNAL_CONFIG_READ.

var osAuditCategoryNames = []string{"BAD_HEADERS", "FAILED_LOGIN", "MISSING_PRIVILEGES", "GRANTED_PRIVILEGES",
	"OPENDISTRO_SECURITY_INDEX_ATTEMPT", "SSL_EXCEPTION", "AUTHENTICATED", "INDEX_EVENT", "COMPLIANCE_DOC_READ",
	"COMPLIANCE_DOC_WRITE", "COMPLIANCE_EXTERNAL_CONFIG", "COMPLIANCE_INTERNAL_CONFIG_READ",
	"COMPLIANCE_INTERNAL_CONFIG_WRITE", "CLUSTER_SETTINGS_CHANGED", "INDEX_SETTINGS_CHANGED"}

// osAuditDemo is the audit configuration of OpenSearch's demo install,
// the one a new security index is seeded with.
func osAuditDemo() map[string]any {
	return osAuditJSON(`{"enabled":true,"audit":{"enable_rest":true,"disabled_rest_categories":[],"enable_transport":true,
"disabled_transport_categories":[],"resolve_bulk_requests":false,"log_request_body":true,"resolve_indices":true,
"exclude_sensitive_headers":true,"ignore_users":["kibanaserver"],"ignore_requests":[],"ignore_headers":[],"ignore_url_params":[],
"disabled_categories":["AUTHENTICATED","GRANTED_PRIVILEGES","CLUSTER_SETTINGS_CHANGED","INDEX_SETTINGS_CHANGED"]},
"compliance":{"enabled":true,"internal_config":true,"external_config":false,"read_metadata_only":true,"read_watched_fields":{},
"read_ignore_users":["kibanaserver"],"write_metadata_only":true,"write_log_diffs":false,"write_watched_indices":[],
"write_ignore_users":["kibanaserver"]}}`)
}

// osAuditDefaults are the plugin's defaults for what a PUT leaves out.
func osAuditDefaults() map[string]any {
	return osAuditJSON(`{"enabled":true,"audit":{"enable_rest":true,"disabled_rest_categories":[],"enable_transport":true,
"disabled_transport_categories":[],"resolve_bulk_requests":false,"log_request_body":true,"resolve_indices":true,
"exclude_sensitive_headers":true,"ignore_users":["kibanaserver"],"ignore_requests":[],"ignore_headers":[],"ignore_url_params":[],
"disabled_categories":["AUTHENTICATED","GRANTED_PRIVILEGES"]},
"compliance":{"enabled":true,"internal_config":false,"external_config":false,"read_metadata_only":false,"read_watched_fields":{},
"read_ignore_users":["kibanaserver"],"write_metadata_only":false,"write_log_diffs":false,"write_watched_indices":[],
"write_ignore_users":["kibanaserver"]}}`)
}

func osAuditJSON(s string) map[string]any {
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		panic(err)
	}
	return m
}

// auditConfig is the stored audit configuration, or the demo's.
func (sn *osSecSnap) auditConfig() map[string]any {
	if c := sn.of("audit")["config"]; c != nil {
		return c
	}
	return osAuditDemo()
}

// osAuditNormalize validates a PUT body (or a patched config) and fills
// in the defaults; r is the plugin's 400.
func osAuditNormalize(body map[string]any) (map[string]any, *osSecResp) {
	def := osAuditDefaults()
	parseErr := osSecBad("Could not parse content of request.")
	for k, v := range body {
		switch k {
		case "enabled":
			if _, ok := v.(bool); !ok {
				return nil, osSecBad("Wrong datatype", k, "Boolean expected")
			}
		case "audit", "compliance":
			if _, ok := v.(map[string]any); !ok {
				return nil, osSecBad("Wrong datatype", k, "Object expected")
			}
		default:
			return nil, osSecBad("Invalid configuration", "invalid_keys", map[string]any{"keys": k})
		}
	}
	out := map[string]any{"enabled": def["enabled"]}
	if v, ok := body["enabled"]; ok {
		out["enabled"] = v
	}
	valid := map[string]bool{}
	for _, c := range osAuditCategoryNames {
		valid[c] = true
	}
	for _, sec := range []string{"audit", "compliance"} {
		d := def[sec].(map[string]any)
		given, _ := body[sec].(map[string]any)
		m := map[string]any{}
		for k, dv := range d {
			m[k] = dv
		}
		for k, v := range given {
			dv, known := d[k]
			if !known {
				return nil, parseErr
			}
			switch dv.(type) {
			case bool:
				if _, ok := v.(bool); !ok {
					return nil, parseErr
				}
			case []any:
				l, ok := v.([]any)
				if !ok {
					return nil, parseErr
				}
				for _, e := range l {
					s, ok := e.(string)
					if !ok {
						return nil, parseErr
					}
					if strings.HasSuffix(k, "_categories") && !valid[strings.ToUpper(s)] {
						return nil, parseErr
					}
				}
			case map[string]any:
				if _, ok := v.(map[string]any); !ok {
					return nil, parseErr
				}
			}
			m[k] = v
		}
		out[sec] = m
	}
	return out, nil
}

// GET /_plugins/_security/api/audit
func (a *esAPI) secAuditGet(q *esReq, sn *osSecSnap, u *osSecUser) error {
	return q.ok(map[string]any{"_readonly": []any{}, "config": sn.auditConfig()})
}

// PUT /_plugins/_security/api/audit/config
func (a *esAPI) secAuditPut(q *esReq, sn *osSecSnap, u *osSecUser) error {
	body, r := osSecBody(q)
	if r != nil {
		return r
	}
	cfg, r := osAuditNormalize(body)
	if r != nil {
		return r
	}
	if err := a.secAuditStore(q.ctx, cfg); err != nil {
		return err
	}
	return osSecMsg(200, "OK", "'config' updated.")
}

// PATCH /_plugins/_security/api/audit
func (a *esAPI) secAuditPatch(q *esReq, sn *osSecSnap, u *osSecUser) error {
	var ops []map[string]any
	d := json.NewDecoder(bytes.NewReader(q.body))
	d.UseNumber()
	if err := d.Decode(&ops); err != nil {
		return osSecMsg(400, "BAD_REQUEST", "Wrong request body")
	}
	var doc any = map[string]any{"config": toPlain(sn.auditConfig())}
	for _, op := range ops {
		var err error
		if doc, err = osSecApplyOp(doc, op); err != nil {
			return err
		}
	}
	c, _ := obsGet(doc, "config").(map[string]any)
	if c == nil {
		return osSecMsg(400, "BAD_REQUEST", "Wrong request body")
	}
	cfg, r := osAuditNormalize(c)
	if r != nil {
		return r
	}
	if err := a.secAuditStore(q.ctx, cfg); err != nil {
		return err
	}
	return osSecMsg(200, "OK", "Resource updated.")
}

func (a *esAPI) secAuditStore(ctx context.Context, cfg map[string]any) error {
	err := a.sec.update(ctx, "audit", func(cur map[string]map[string]any) (bool, error) {
		cur["config"] = cfg
		return true, nil
	})
	if err != nil {
		return err
	}
	_, err = a.sec.reload(ctx)
	return err
}

// ---------------- events ----------------

type osAuditEvent struct {
	category string
	layer    string // "REST", "TRANSPORT", or "" (compliance)
	user     string
	action   string // the privilege (transport)
	path     string // the REST path (ignore_requests)
	fields   map[string]any
}

var osAuditTask atomic.Int64

// auditOn reports whether cfg logs ev.
func osAuditOn(cfg map[string]any, ev *osAuditEvent) bool {
	if cfg["enabled"] != true {
		return false
	}
	au, _ := cfg["audit"].(map[string]any)
	co, _ := cfg["compliance"].(map[string]any)
	in := func(l any, s string) bool {
		for _, x := range osSecArr(l) {
			if p, ok := x.(string); ok && (strings.EqualFold(p, s) || osSecMatch(p, s)) {
				return true
			}
		}
		return false
	}
	if strings.HasPrefix(ev.category, "COMPLIANCE_") {
		if co["enabled"] != true {
			return false
		}
		if ev.category == "COMPLIANCE_INTERNAL_CONFIG_WRITE" && (co["internal_config"] != true || in(co["write_ignore_users"], ev.user)) {
			return false
		}
		return !in(au["disabled_categories"], ev.category)
	}
	switch ev.layer {
	case "REST":
		if au["enable_rest"] != true || in(au["disabled_rest_categories"], ev.category) {
			return false
		}
	case "TRANSPORT":
		if au["enable_transport"] != true || in(au["disabled_transport_categories"], ev.category) {
			return false
		}
	}
	if in(au["disabled_categories"], ev.category) || in(au["ignore_users"], ev.user) {
		return false
	}
	if (ev.action != "" && in(au["ignore_requests"], ev.action)) || (ev.path != "" && in(au["ignore_requests"], ev.path)) {
		return false
	}
	return true
}

// audit writes ev, in the background, if the configuration logs it.
func (s *osSecurity) audit(sn *osSecSnap, r *http.Request, ev *osAuditEvent) {
	if sn == nil {
		return
	}
	cfg := sn.auditConfig()
	if !osAuditOn(cfg, ev) {
		return
	}
	a := s.a
	now := time.Now().UTC()
	ni := a.n.cfg.Info
	host, _ := hostIP(ni.HTTP)
	e := map[string]any{
		"@timestamp":              now.Format("2006-01-02T15:04:05.000+00:00"),
		"audit_category":          ev.category,
		"audit_cluster_name":      a.cfg.ClusterName,
		"audit_format_version":    4,
		"audit_node_host_address": host,
		"audit_node_host_name":    host,
		"audit_node_id":           string(ni.ID),
		"audit_node_name":         string(ni.ID),
		"audit_request_origin":    "REST",
	}
	if ev.user != "" {
		e["audit_request_effective_user"] = ev.user
	}
	if r != nil {
		ra := r.RemoteAddr
		if h, _, err := net.SplitHostPort(ra); err == nil {
			ra = h
		}
		e["audit_request_remote_address"] = ra
	}
	if ev.layer != "" {
		e["audit_request_layer"] = ev.layer
	}
	au, _ := cfg["audit"].(map[string]any)
	switch ev.layer {
	case "REST":
		e["audit_request_effective_user_is_admin"] = false
		if r != nil {
			if ua := r.UserAgent(); ua != "" {
				e["audit_request_user_agent"] = ua
			}
			e["audit_rest_request_method"] = r.Method
			e["audit_rest_request_path"] = r.URL.Path
			if ps := osAuditParams(r, osSecStrings(au["ignore_url_params"])); len(ps) > 0 {
				e["audit_rest_request_params"] = ps
			}
			e["audit_rest_request_headers"] = osAuditHeaders(r, au["exclude_sensitive_headers"] == true, osSecStrings(au["ignore_headers"]))
		}
	case "TRANSPORT":
		e["audit_request_auth_method"] = "basic"
		e["audit_request_privilege"] = ev.action
		e["audit_request_id"] = alertUUID()
		e["audit_trace_task_id"] = fmt.Sprintf("%s:%d", ni.ID, osAuditTask.Add(1))
	}
	for k, v := range ev.fields {
		e[k] = v
	}
	index := "security-auditlog-" + now.Format("2006.01.02")
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		// a visible index, as OpenSearch's (plugin indices are hidden)
		a.plgWrite(ctx, &plgIndex{name: index, settings: map[string]string{"index.hidden": "false", "index.auto_expand_replicas": "0-1"},
			mappings: map[string]any{"properties": map[string]any{"@timestamp": map[string]any{"type": "date"}}}},
			OpIndex, alertUUID(), e, nil, nil)
	}()
}

func osAuditParams(r *http.Request, ignore []string) map[string]any {
	out := map[string]any{}
	for k, v := range r.URL.Query() {
		skip := false
		for _, p := range ignore {
			if osSecMatch(p, k) {
				skip = true
			}
		}
		if !skip && len(v) > 0 {
			out[k] = v[0]
		}
	}
	return out
}

// osAuditHeaders are the request's headers, lower-cased, without the
// credentials when excluding sensitive headers.
func osAuditHeaders(r *http.Request, excludeSensitive bool, ignore []string) map[string]any {
	out := map[string]any{}
	for k, v := range r.Header {
		lk := strings.ToLower(k)
		if excludeSensitive && (lk == "authorization" || lk == "cookie" || lk == "proxy-authorization") {
			continue
		}
		skip := false
		for _, p := range ignore {
			if osSecMatch(strings.ToLower(p), lk) {
				skip = true
			}
		}
		if skip {
			continue
		}
		l := make([]any, len(v))
		for i, s := range v {
			l[i] = s
		}
		out[lk] = l
	}
	if r.Host != "" {
		out["host"] = []any{r.Host}
	}
	if r.ContentLength > 0 {
		out["content-length"] = []any{fmt.Sprint(r.ContentLength)}
	}
	return out
}

var osAuditDeniedAction = regexp.MustCompile(`^no permissions for \[([^\]]+)\]`)

// auditGate logs what the gate decided: a granted or missing privilege,
// and an index admin action.
func (s *osSecurity) auditGate(q *esReq, sn *osSecSnap, u *osSecUser, rt *esRoute, err error) {
	sp, _ := osSecSpecFor(rt.method, rt.pattern)
	if ee, ok := err.(*esError); ok && ee.Status == 403 && ee.Type == "security_exception" {
		action := sp.action
		if m := osAuditDeniedAction.FindStringSubmatch(ee.Reason); m != nil {
			action = m[1]
		}
		s.audit(sn, q.r, &osAuditEvent{category: "MISSING_PRIVILEGES", layer: "TRANSPORT", user: u.name, action: action, path: q.r.URL.Path})
		return
	}
	if err != nil {
		return
	}
	s.audit(sn, q.r, &osAuditEvent{category: "AUTHENTICATED", layer: "REST", user: u.name, path: q.r.URL.Path})
	if sp.action == "" {
		return
	}
	s.audit(sn, q.r, &osAuditEvent{category: "GRANTED_PRIVILEGES", layer: "TRANSPORT", user: u.name, action: sp.action, path: q.r.URL.Path})
	if strings.HasPrefix(sp.action, "indices:admin/") {
		var fields map[string]any
		if ix := q.vars[sp.v]; ix != "" {
			l := []any{}
			for _, p := range strings.Split(ix, ",") {
				l = append(l, p)
			}
			sort.Slice(l, func(i, j int) bool { return l[i].(string) < l[j].(string) })
			fields = map[string]any{"audit_trace_indices": l}
		}
		s.audit(sn, q.r, &osAuditEvent{category: "INDEX_EVENT", layer: "TRANSPORT", user: u.name, action: sp.action, path: q.r.URL.Path, fields: fields})
	}
}

// auditConfigWrite logs a write of the security configuration document
// typ (COMPLIANCE_INTERNAL_CONFIG_WRITE).
func (s *osSecurity) auditConfigWrite(ctx context.Context, typ string, created bool, version int64) {
	u := osSecUserOf(ctx)
	if u == nil {
		return
	}
	sn, err := s.load(ctx)
	if err != nil {
		return
	}
	op := "UPDATE"
	if created {
		op = "CREATE"
	}
	s.audit(sn, nil, &osAuditEvent{category: "COMPLIANCE_INTERNAL_CONFIG_WRITE", user: u.name, fields: map[string]any{
		"audit_compliance_doc_version": version, "audit_compliance_operation": op, "audit_trace_doc_id": typ,
		"audit_trace_indices": []any{osSecIndex}, "audit_trace_resolved_indices": []any{osSecIndex}, "audit_trace_shard_id": 0,
		"audit_request_remote_address": u.remoteHost()}})
}

func (u *osSecUser) remoteHost() string {
	if h, _, err := net.SplitHostPort(u.remote); err == nil {
		return h
	}
	return u.remote
}
