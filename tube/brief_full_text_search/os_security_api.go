package brief

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

// The security REST API (/_plugins/_security, and /_opendistro/_security):
// authinfo, whoami, health, dashboardsinfo, api/account,
// api/permissionsinfo, CRUD and JSON-patch of api/internalusers, roles,
// rolesmapping, actiongroups and tenants, api/securityconfig and
// api/tenancy/config. Bodies and messages are the plugin's.

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) {
		if a.sec != nil {
			a.secRoutes()
		}
	})
}

// osSecResp is a response of the security API that is not an
// Elasticsearch-shaped error: {"status":"...","message":"..."} and kin.
type osSecResp struct {
	code int
	body any
}

func (r *osSecResp) Error() string { return fmt.Sprint(r.body) }

func osSecMsg(code int, status, format string, args ...any) *osSecResp {
	return &osSecResp{code, map[string]any{"status": status, "message": fmt.Sprintf(format, args...)}}
}

func osSecBad(reason string, extra ...any) *osSecResp {
	b := map[string]any{"status": "error", "reason": reason}
	for i := 0; i+1 < len(extra); i += 2 {
		b[extra[i].(string)] = extra[i+1]
	}
	return &osSecResp{400, b}
}

// osSecKinds name each type in "not found" messages.
var osSecKinds = map[string]string{"internalusers": "user", "roles": "role", "rolesmapping": "rolesmapping",
	"actiongroups": "actiongroup", "tenants": "tenant"}

var osSecAPITypes = []string{"internalusers", "roles", "rolesmapping", "actiongroups", "tenants"}

type osSecHandler func(q *esReq, sn *osSecSnap, u *osSecUser) error

func (a *esAPI) secRoutes() {
	for _, base := range []string{"/_plugins/_security", "/_opendistro/_security"} {
		a.secRoute("GET,POST", base+"/authinfo", "", a.secAuthinfo)
		a.secRoute("GET,POST", base+"/whoami", "", func(q *esReq, sn *osSecSnap, u *osSecUser) error {
			return q.ok(map[string]any{"dn": nil, "is_admin": false, "is_node_certificate_request": false})
		})
		a.route("GET", base+"/health", "mode", func(q *esReq) error {
			return q.ok(map[string]any{"message": nil, "mode": "strict", "status": "UP",
				"settings": map[string]any{"plugins.security.cache.ttl_minutes": 60}})
		})
		a.secRoute("GET", base+"/dashboardsinfo", "", a.secDashboardsinfo)
		a.secRoute("GET", base+"/api/account", "", a.secAccountGet)
		a.secRoute("PUT", base+"/api/account", "", a.secAccountPut)
		a.secRoute("GET", base+"/api/permissionsinfo", "", a.secPermissionsinfo)
		a.secRoute("GET", base+"/api/securityconfig", "", a.secAdmin("config", func(q *esReq, sn *osSecSnap, u *osSecUser) error {
			return q.ok(map[string]any{"config": sn.of("config")})
		}))
		a.secRoute("GET", base+"/api/audit", "", a.secAdmin("audit", a.secAuditGet))
		a.secRoute("PATCH", base+"/api/audit", "", a.secAdmin("audit", a.secAuditPatch))
		a.secRoute("PUT", base+"/api/audit/config", "", a.secAdmin("audit", a.secAuditPut))
		a.secRoute("GET", base+"/api/tenancy/config", "", a.secAdmin("tenants", a.secTenancyGet))
		a.secRoute("PUT", base+"/api/tenancy/config", "", a.secAdmin("tenants", a.secTenancyPut))
		for _, typ := range osSecAPITypes {
			typ := typ
			p := base + "/api/" + typ
			a.secRoute("GET", p, "", a.secAdmin(typ, func(q *esReq, sn *osSecSnap, u *osSecUser) error { return a.secList(q, sn, typ) }))
			a.secRoute("PATCH", p, "", a.secAdmin(typ, func(q *esReq, sn *osSecSnap, u *osSecUser) error { return a.secPatch(q, typ, "") }))
			a.secRoute("DELETE", p+"/{name}", "", a.secAdmin(typ, func(q *esReq, sn *osSecSnap, u *osSecUser) error { return a.secDelete(q, typ) }))
			a.secRoute("PATCH", p+"/{name}", "", a.secAdmin(typ, func(q *esReq, sn *osSecSnap, u *osSecUser) error {
				return a.secPatch(q, typ, q.vars["name"])
			}))
			a.secRoute("GET", p+"/{name}", "", a.secAdmin(typ, func(q *esReq, sn *osSecSnap, u *osSecUser) error { return a.secGet(q, sn, typ) }))
			a.secRoute("PUT", p+"/{name}", "", a.secAdmin(typ, func(q *esReq, sn *osSecSnap, u *osSecUser) error { return a.secPut(q, sn, typ) }))
			a.route("POST", p+"/{name}", "", func(q *esReq) error {
				return &esError{Status: 405, Type: "method_not_allowed", Plain: true, Allow: "DELETE,PATCH,GET,PUT",
					Reason: fmt.Sprintf("Incorrect HTTP method for uri [%s] and method [%s], allowed: [DELETE, PATCH, GET, PUT]", q.r.URL.RequestURI(), q.r.Method)}
			})
		}
	}
}

// secRoute registers a security API route; the gate has authenticated
// the user (os_security.go).
func (a *esAPI) secRoute(methods, path, params string, h osSecHandler) {
	a.route(methods, path, params, func(q *esReq) error {
		u := osSecUserOf(q.ctx)
		if u == nil {
			return esErr(500, "security_exception", "no authenticated user")
		}
		sn, err := a.sec.load(q.ctx)
		if err != nil {
			return err
		}
		err = h(q, sn, u)
		if r, ok := err.(*osSecResp); ok {
			return q.json(r.code, r.body)
		}
		return err
	})
}

// secAdmin requires access to the REST API: a role named in
// plugins.security.restapi.roles_enabled (all_access,
// security_rest_api_access), or the restapi:admin/<endpoint> permission.
func (a *esAPI) secAdmin(endpoint string, h osSecHandler) osSecHandler {
	return func(q *esReq, sn *osSecSnap, u *osSecUser) error {
		if !sn.apiAccess(u, endpoint) {
			return osSecMsg(403, "FORBIDDEN", "No permission to access REST API: User %s with Security roles [%s] does not have any role privileged for admin access. No client TLS certificate found in request",
				u.name, strings.Join(u.roles, ", "))
		}
		return h(q, sn, u)
	}
}

func (sn *osSecSnap) apiAccess(u *osSecUser, endpoint string) bool {
	for _, r := range u.roles {
		if r == "all_access" || r == "security_rest_api_access" {
			return true
		}
	}
	return endpoint != "" && sn.clusterAllowed(u, "restapi:admin/"+endpoint)
}

// ---------------- identity ----------------

func (a *esAPI) secAuthinfo(q *esReq, sn *osSecSnap, u *osSecUser) error {
	return q.ok(map[string]any{
		"user": u.String(), "user_name": u.name, "user_requested_tenant": u.requestedTenant(),
		"remote_address": u.remote, "backend_roles": osSecAnyList(u.backendRoles),
		"custom_attribute_names": osSecAnyList(u.attrNames()), "roles": osSecAnyList(u.roles),
		"tenants": sn.tenantsOf(u), "principal": nil, "peer_certificates": "0", "sso_logout_url": nil,
	})
}

func osSecAnyList(l []string) []any {
	out := make([]any, len(l))
	for i, s := range l {
		out[i] = s
	}
	return out
}

const (
	osSecPwRegexText = `(?=.*[A-Z])(?=.*[^a-zA-Z\d])(?=.*[0-9])(?=.*[a-z]).{8,}`
	osSecPwMessage   = "Password should be at least 8 characters long and contain at least one uppercase letter, one lowercase letter, one digit, and one special character."
)

// osSecStrongPassword is osSecPwRegexText (Go's regexp has no lookahead).
func osSecStrongPassword(pw string) bool {
	var up, low, dig, other bool
	n := 0
	for _, c := range pw {
		n++
		switch {
		case c >= 'A' && c <= 'Z':
			up = true
		case c >= 'a' && c <= 'z':
			low = true
		case c >= '0' && c <= '9':
			dig = true
		default:
			other = true
		}
	}
	return n >= 8 && up && low && dig && other
}

func (a *esAPI) secDashboardsinfo(q *esReq, sn *osSecSnap, u *osSecUser) error {
	k := sn.kibana()
	list := func(key string) any {
		if v, ok := k[key].([]any); ok {
			return v
		}
		return []any{}
	}
	return q.ok(map[string]any{
		"user_name": u.name, "not_fail_on_forbidden_enabled": false,
		"opensearch_dashboards_mt_enabled":  osSecBool(k, "multitenancy_enabled", true),
		"opensearch_dashboards_index":       osSecStr(k, "index", ".kibana"),
		"opensearch_dashboards_server_user": osSecStr(k, "server_username", "kibanaserver"),
		"multitenancy_enabled":              osSecBool(k, "multitenancy_enabled", true),
		"preferred_tenants":                 list("preferred_tenants"),
		"private_tenant_enabled":            osSecBool(k, "private_tenant_enabled", true),
		"default_tenant":                    osSecStr(k, "default_tenant", ""),
		"sign_in_options":                   list("sign_in_options"),
		"password_validation_error_message": osSecPwMessage,
		"password_validation_regex":         osSecPwRegexText,
		"resource_sharing_enabled":          false, "api_tokens_enabled": false, "max_duration_seconds": 7776000,
	})
}

func (a *esAPI) secTenancyGet(q *esReq, sn *osSecSnap, u *osSecUser) error {
	k := sn.kibana()
	list := func(key string) any {
		if v, ok := k[key].([]any); ok {
			return v
		}
		return []any{}
	}
	return q.ok(map[string]any{"default_tenant": osSecStr(k, "default_tenant", ""),
		"private_tenant_enabled": osSecBool(k, "private_tenant_enabled", true),
		"multitenancy_enabled":   osSecBool(k, "multitenancy_enabled", true),
		"sign_in_options":        list("sign_in_options"), "preferred_tenants": list("preferred_tenants")})
}

func (a *esAPI) secTenancyPut(q *esReq, sn *osSecSnap, u *osSecUser) error {
	body, r := osSecBody(q)
	if r != nil {
		return r
	}
	for k, v := range body {
		switch k {
		case "multitenancy_enabled", "private_tenant_enabled":
			if _, ok := v.(bool); !ok {
				return osSecBad("Wrong datatype", k, "Boolean expected")
			}
		case "default_tenant":
			if _, ok := v.(string); !ok {
				return osSecBad("Wrong datatype", k, "String expected")
			}
		default:
			return osSecBad("Invalid configuration", "invalid_keys", map[string]any{"keys": k})
		}
	}
	err := a.sec.update(q.ctx, "config", func(cur map[string]map[string]any) (bool, error) {
		dyn := cur["dynamic"]
		if dyn == nil {
			dyn = map[string]any{}
			cur["dynamic"] = dyn
		}
		k, _ := dyn["kibana"].(map[string]any)
		if k == nil {
			k = map[string]any{}
		}
		for key, v := range body {
			k[key] = v
		}
		dyn["kibana"] = k
		return true, nil
	})
	if err != nil {
		return err
	}
	sn, err = a.sec.reload(q.ctx)
	if err != nil {
		return err
	}
	return a.secTenancyGet(q, sn, u)
}

// osSecEndpoints are the API endpoints permissionsinfo lists as disabled
// for a user without REST API access.
var osSecEndpoints = []string{"VALIDATE", "ACTIONGROUPS", "CACHE", "RATELIMITERS", "INTERNALUSERS", "AUTHTOKEN",
	"RESOURCE_SHARING", "ROLESMAPPING", "NODESDN", "MIGRATE", "APITOKENS", "ACCOUNT", "PERMISSIONSINFO", "TENANTS",
	"ROLLBACK_VERSION", "ROLES", "ALLOWLIST", "VIEW_VERSION", "SYSTEMINFO", "SSL", "CONFIG", "AUDIT"}

func (a *esAPI) secPermissionsinfo(q *esReq, sn *osSecSnap, u *osSecUser) error {
	access := sn.apiAccess(u, "")
	dis := map[string]any{}
	if !access {
		for _, e := range osSecEndpoints {
			dis[e] = []any{"GET", "POST", "PUT", "DELETE", "OPTIONS", "HEAD", "PATCH", "TRACE", "CONNECT"}
		}
	}
	return q.ok(map[string]any{"user": u.String(), "user_name": u.name, "has_api_access": access, "disabled_endpoints": dis})
}

// ---------------- account ----------------

func (a *esAPI) secAccountGet(q *esReq, sn *osSecSnap, u *osSecUser) error {
	return q.ok(map[string]any{"user_name": u.name, "is_reserved": u.reserved, "is_hidden": u.hidden,
		"is_internal_user": true, "user_requested_tenant": u.requestedTenant(),
		"backend_roles": osSecAnyList(u.backendRoles), "custom_attribute_names": osSecAnyList(u.attrNames()),
		"tenants": sn.tenantsOf(u), "roles": osSecAnyList(u.roles)})
}

func (a *esAPI) secAccountPut(q *esReq, sn *osSecSnap, u *osSecUser) error {
	body, r := osSecBody(q)
	if r != nil {
		return r
	}
	var bad []string
	for k := range body {
		if k != "current_password" && k != "password" && k != "hash" {
			bad = append(bad, k)
		}
	}
	if len(bad) > 0 {
		sort.Strings(bad)
		return osSecBad("Invalid configuration", "invalid_keys", map[string]any{"keys": strings.Join(bad, ",")})
	}
	cur, ok := body["current_password"].(string)
	if !ok {
		return osSecBad("Invalid configuration", "missing_mandatory_keys", map[string]any{"keys": "current_password"})
	}
	if u.reserved {
		return osSecMsg(403, "FORBIDDEN", "Resource '%s' is reserved.", u.name)
	}
	e := sn.of("internalusers")[u.name]
	old, _ := e["hash"].(string)
	if e == nil || bcrypt.CompareHashAndPassword([]byte(old), []byte(cur)) != nil {
		return osSecMsg(400, "BAD_REQUEST", "Could not validate your current password.")
	}
	hash, r := osSecNewHash(body)
	if r != nil {
		return r
	}
	if hash == "" {
		return osSecBad("Invalid configuration", "missing_mandatory_keys", map[string]any{"keys": "password"})
	}
	err := a.sec.update(q.ctx, "internalusers", func(c map[string]map[string]any) (bool, error) {
		if c[u.name] == nil {
			return false, osSecMsg(404, "NOT_FOUND", "user '%s' not found.", u.name)
		}
		c[u.name]["hash"] = hash
		return true, nil
	})
	if err != nil {
		return err
	}
	return osSecMsg(200, "OK", "'%s' updated.", u.name)
}

// osSecNewHash is the hash of a body's "password" (checked for strength)
// or its "hash"; "" when it has neither.
func osSecNewHash(body map[string]any) (string, *osSecResp) {
	if pw, ok := body["password"].(string); ok && pw != "" {
		if !osSecStrongPassword(pw) {
			return "", osSecBad("Weak password")
		}
		if len(pw) > 72 {
			return "", osSecBad("Password is too long")
		}
		h, err := bcrypt.GenerateFromPassword([]byte(pw), 12)
		if err != nil {
			return "", osSecBad(err.Error())
		}
		return string(h), nil
	}
	if h, ok := body["hash"].(string); ok {
		return h, nil
	}
	return "", nil
}

// ---------------- entries ----------------

// osSecBody parses a JSON object body; an empty body or object is
// refused as the plugin does.
func osSecBody(q *esReq) (map[string]any, *osSecResp) {
	if len(bytes.TrimSpace(q.body)) == 0 {
		return nil, osSecBad("Request body required for this action.")
	}
	var m map[string]any
	d := json.NewDecoder(bytes.NewReader(q.body))
	d.UseNumber()
	if err := d.Decode(&m); err != nil {
		return nil, osSecBad("Could not parse content of request.")
	}
	if len(m) == 0 {
		return nil, osSecBad("Request body required for this action.")
	}
	return m, nil
}

func osSecList(v any) []any {
	out := []any{}
	for _, x := range osSecArr(v) {
		out = append(out, x)
	}
	return out
}

// osSecArr is v as a JSON array (nil and non-arrays: empty).
func osSecArr(v any) []any {
	l, _ := v.([]any)
	return l
}

// osSecRender is an entry in the API's shape, with its defaults.
func osSecRender(typ string, e map[string]any) map[string]any {
	out := map[string]any{"hidden": false, "reserved": false, "static": false}
	if d, ok := e["description"].(string); ok && d != "" {
		out["description"] = d
	}
	switch typ {
	case "internalusers":
		attrs, _ := e["attributes"].(map[string]any)
		if attrs == nil {
			attrs = map[string]any{}
		}
		out["attributes"] = attrs
		out["backend_roles"] = osSecList(e["backend_roles"])
		out["opendistro_security_roles"] = osSecList(e["opendistro_security_roles"])
		h, _ := e["hash"].(string)
		out["hash"] = h
	case "roles":
		out["cluster_permissions"] = osSecList(e["cluster_permissions"])
		ips := []any{}
		for _, x := range osSecArr(e["index_permissions"]) {
			ip, _ := x.(map[string]any)
			if ip == nil {
				continue
			}
			o := map[string]any{"index_patterns": osSecList(ip["index_patterns"]), "allowed_actions": osSecList(ip["allowed_actions"]),
				"fls": osSecList(ip["fls"]), "masked_fields": osSecList(ip["masked_fields"])}
			if d, ok := ip["dls"].(string); ok && d != "" {
				o["dls"] = d
			}
			ips = append(ips, o)
		}
		out["index_permissions"] = ips
		tps := []any{}
		for _, x := range osSecArr(e["tenant_permissions"]) {
			if tp, ok := x.(map[string]any); ok {
				tps = append(tps, map[string]any{"tenant_patterns": osSecList(tp["tenant_patterns"]), "allowed_actions": osSecList(tp["allowed_actions"])})
			}
		}
		out["tenant_permissions"] = tps
	case "rolesmapping":
		delete(out, "static")
		for _, k := range []string{"backend_roles", "and_backend_roles", "hosts", "users"} {
			out[k] = osSecList(e[k])
		}
	case "actiongroups":
		out["allowed_actions"] = osSecList(e["allowed_actions"])
		if t, ok := e["type"].(string); ok && t != "" {
			out["type"] = t
		}
	}
	return out
}

// osSecView is an entry as GET shows it: no password hash.
func osSecView(typ string, e map[string]any) map[string]any {
	v := cloneMap(e)
	if typ == "internalusers" {
		v["hash"] = ""
	}
	return v
}

func osSecFlag(e map[string]any, k string) bool {
	b, _ := e[k].(bool)
	return b
}

func (a *esAPI) secList(q *esReq, sn *osSecSnap, typ string) error {
	out := map[string]any{}
	for name, e := range sn.of(typ) {
		if !osSecFlag(e, "hidden") {
			out[name] = osSecView(typ, e)
		}
	}
	return q.ok(out)
}

func (a *esAPI) secGet(q *esReq, sn *osSecSnap, typ string) error {
	name := q.vars["name"]
	e := sn.of(typ)[name]
	if e == nil || osSecFlag(e, "hidden") {
		return osSecMsg(404, "NOT_FOUND", "%s '%s' not found.", osSecKinds[typ], name)
	}
	return q.ok(map[string]any{name: osSecView(typ, e)})
}

// osSecFields are the keys a PUT body may have, with their JSON types.
var osSecFields = map[string]map[string]string{
	"internalusers": {"password": "string", "hash": "string", "backend_roles": "array", "attributes": "object",
		"description": "string", "opendistro_security_roles": "array"},
	"roles":        {"cluster_permissions": "array", "index_permissions": "array", "tenant_permissions": "array", "description": "string"},
	"rolesmapping": {"backend_roles": "array", "and_backend_roles": "array", "hosts": "array", "users": "array", "description": "string"},
	"actiongroups": {"allowed_actions": "array", "type": "string", "description": "string"},
	"tenants":      {"description": "string"},
}

// osSecCheckBody validates a body's keys and their types.
func osSecCheckBody(typ string, body map[string]any) *osSecResp {
	fields := osSecFields[typ]
	var bad []string
	for k := range body {
		if fields[k] == "" {
			bad = append(bad, k)
		}
	}
	if len(bad) > 0 {
		sort.Strings(bad)
		extra := []any{"invalid_keys", map[string]any{"keys": strings.Join(bad, ",")}}
		if typ == "rolesmapping" {
			extra = append(extra, "specify_one_of", map[string]any{"keys": "backend_roles,hosts,and_backend_roles,users"})
		}
		return osSecBad("Invalid configuration", extra...)
	}
	var wrong []any
	for _, k := range sortedKeysS(body) {
		v := body[k]
		ok := true
		want := ""
		switch fields[k] {
		case "string":
			_, ok = v.(string)
			want = "String expected"
		case "array":
			_, ok = v.([]any)
			want = "Array expected"
		case "object":
			_, ok = v.(map[string]any)
			want = "Object expected"
		}
		if !ok {
			wrong = append(wrong, k, want)
		}
	}
	if len(wrong) > 0 {
		return osSecBad("Wrong datatype", wrong...)
	}
	return nil
}

// osSecKnownActions are the action names a role may grant without a
// wildcard: those of Brief's routes and of the default configuration.
var osSecKnownActions = func() map[string]bool {
	m := map[string]bool{"indices:data/write/bulk[s]": true, "indices:data/read/mget[shard]": true, "indices:admin/auto_create": true}
	for _, sp := range osSecRoutes {
		m[sp.action] = true
	}
	d := osSecDefaults()
	for _, typ := range []string{"roles", "actiongroups"} {
		for _, v := range d[typ] {
			e, _ := v.(map[string]any)
			for _, p := range osSecStrings(e["cluster_permissions"]) {
				m[p] = true
			}
			for _, p := range osSecStrings(e["allowed_actions"]) {
				m[p] = true
			}
			for _, x := range osSecArr(e["index_permissions"]) {
				ip, _ := x.(map[string]any)
				for _, p := range osSecStrings(ip["allowed_actions"]) {
					m[p] = true
				}
			}
		}
	}
	return m
}()

func (sn *osSecSnap) validPermission(p string, groups map[string]map[string]any) bool {
	return strings.ContainsAny(p, "*?") || groups[p] != nil || osSecKnownActions[p]
}

// osSecCheckRole validates a role's permissions.
func (sn *osSecSnap) checkRole(body map[string]any, groups map[string]map[string]any) *osSecResp {
	var bad []any
	for i, p := range osSecArr(body["cluster_permissions"]) {
		s, _ := p.(string)
		if !sn.validPermission(s, groups) {
			bad = append(bad, fmt.Sprintf("/cluster_permissions/%d: %s", i, osSecQuote(p)))
		}
	}
	for i, x := range osSecArr(body["index_permissions"]) {
		ip, _ := x.(map[string]any)
		acts, ok := ip["allowed_actions"].([]any)
		if !ok && ip["allowed_actions"] != nil {
			bad = append(bad, fmt.Sprintf("/index_permissions/%d/allowed_actions: expected an array of permissions", i))
			continue
		}
		for j, p := range acts {
			s, _ := p.(string)
			if !sn.validPermission(s, groups) {
				bad = append(bad, fmt.Sprintf("/index_permissions/%d/allowed_actions/%d: %s", i, j, osSecQuote(p)))
			}
		}
	}
	if len(bad) > 0 {
		return osSecBad("Unknown or invalid role permissions", "invalid_permissions", bad)
	}
	return nil
}

func osSecQuote(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// prepare validates a new or changed entry and returns it as stored.
// old is the stored entry (nil when new); cur the entries of every type.
func (sn *osSecSnap) prepare(typ, name string, body, old map[string]any) (map[string]any, *osSecResp) {
	if r := osSecCheckBody(typ, body); r != nil {
		return nil, r
	}
	if typ == "internalusers" {
		if i := strings.IndexAny(name, ":"); i >= 0 {
			return nil, osSecMsg(400, "BAD_REQUEST", "A restricted character(s) was detected in the account name. Please remove: '%c'", name[i])
		}
	}
	if old != nil {
		if r := osSecImmutable(name, old); r != nil {
			return nil, r
		}
	}
	switch typ {
	case "internalusers":
		for _, r := range osSecStrings(body["opendistro_security_roles"]) {
			if sn.of("roles")[r] == nil {
				return nil, osSecMsg(404, "NOT_FOUND", "role '%s' not found.", r)
			}
		}
	case "roles":
		if r := sn.checkRole(body, sn.of("actiongroups")); r != nil {
			return nil, r
		}
	case "rolesmapping":
		if e := sn.of("roles")[name]; e == nil || osSecFlag(e, "hidden") {
			return nil, osSecMsg(404, "NOT_FOUND", "role '%s' not found.", name)
		}
	case "actiongroups":
		for _, p := range osSecStrings(body["allowed_actions"]) {
			if p == name {
				return nil, osSecMsg(400, "BAD_REQUEST", "%s cannot be an allowed_action of itself", name)
			}
		}
		if t, ok := body["type"].(string); ok && t != "cluster" && t != "index" && t != "kibana" {
			return nil, osSecMsg(400, "BAD_REQUEST", "Invalid action group type: %s. Supported types are: cluster, index.", t)
		}
	}
	e := osSecRender(typ, body)
	if typ == "internalusers" {
		hash, r := osSecNewHash(body)
		if r != nil {
			return nil, r
		}
		if hash == "" && old != nil {
			hash, _ = old["hash"].(string)
		}
		if hash == "" {
			return nil, osSecBad("Please specify either 'hash' or 'password' when creating a new internal user.")
		}
		e["hash"] = hash
	}
	return e, nil
}

func osSecImmutable(name string, old map[string]any) *osSecResp {
	if osSecFlag(old, "static") {
		return osSecMsg(403, "FORBIDDEN", "Resource '%s' is static.", name)
	}
	if osSecFlag(old, "reserved") {
		return osSecMsg(403, "FORBIDDEN", "Resource '%s' is reserved.", name)
	}
	return nil
}

func (a *esAPI) secPut(q *esReq, sn *osSecSnap, typ string) error {
	name := q.vars["name"]
	body, r := osSecBody(q)
	if r != nil {
		return r
	}
	old := sn.of(typ)[name]
	if old != nil && osSecFlag(old, "hidden") {
		return osSecMsg(404, "NOT_FOUND", "%s '%s' not found.", osSecKinds[typ], name)
	}
	e, r := sn.prepare(typ, name, body, old)
	if r != nil {
		return r
	}
	created := false
	err := a.sec.update(q.ctx, typ, func(cur map[string]map[string]any) (bool, error) {
		if o := cur[name]; o != nil {
			if r := osSecImmutable(name, o); r != nil {
				return false, r
			}
		}
		created = cur[name] == nil
		cur[name] = e
		return true, nil
	})
	if err != nil {
		return err
	}
	if created {
		return osSecMsg(201, "CREATED", "'%s' created.", name)
	}
	return osSecMsg(200, "OK", "'%s' updated.", name)
}

func (a *esAPI) secDelete(q *esReq, typ string) error {
	name := q.vars["name"]
	err := a.sec.update(q.ctx, typ, func(cur map[string]map[string]any) (bool, error) {
		o := cur[name]
		if o == nil || osSecFlag(o, "hidden") {
			return false, osSecMsg(404, "NOT_FOUND", "%s '%s' not found.", osSecKinds[typ], name)
		}
		if r := osSecImmutable(name, o); r != nil {
			return false, r
		}
		delete(cur, name)
		return true, nil
	})
	if err != nil {
		return err
	}
	return osSecMsg(200, "OK", "'%s' deleted.", name)
}

// ---------------- PATCH (RFC 6902) ----------------

func (a *esAPI) secPatch(q *esReq, typ, single string) error {
	var ops []map[string]any
	d := json.NewDecoder(bytes.NewReader(q.body))
	d.UseNumber()
	if err := d.Decode(&ops); err != nil {
		return osSecMsg(400, "BAD_REQUEST", "Wrong request body")
	}
	var msg *osSecResp
	err := a.sec.update(q.ctx, typ, func(cur map[string]map[string]any) (bool, error) {
		sn, err := a.sec.load(q.ctx)
		if err != nil {
			return false, err
		}
		// the documents as the API shows them, without the meta keys
		view := map[string]any{}
		for name, e := range cur {
			if osSecFlag(e, "hidden") {
				continue
			}
			v := osSecView(typ, e)
			delete(v, "hash")
			view[name] = v
		}
		var doc any = view
		if single != "" {
			if view[single] == nil {
				return false, osSecMsg(404, "NOT_FOUND", "%s '%s' not found.", osSecKinds[typ], single)
			}
			doc = view[single]
		}
		for _, op := range ops {
			if doc, err = osSecApplyOp(doc, op); err != nil {
				return false, err
			}
		}
		patched, _ := doc.(map[string]any)
		if patched == nil {
			return false, osSecMsg(400, "BAD_REQUEST", "Wrong request body")
		}
		if single != "" {
			patched = cloneMap(view)
			patched[single] = doc
		}
		names := map[string]bool{}
		for n := range view {
			names[n] = true
		}
		for n := range patched {
			names[n] = true
		}
		changed := false
		for _, name := range sortedStrings(names) {
			nv, ov := patched[name], view[name]
			if osSecSameJSON(nv, ov) {
				continue
			}
			changed = true
			if old := cur[name]; old != nil {
				if r := osSecImmutable(name, old); r != nil {
					return false, r
				}
			}
			if nv == nil {
				delete(cur, name)
				continue
			}
			body, ok := nv.(map[string]any)
			if !ok {
				return false, osSecMsg(400, "BAD_REQUEST", "Wrong request body")
			}
			body = cloneMap(body)
			for _, k := range []string{"hidden", "reserved", "static"} {
				delete(body, k)
			}
			if h, ok := body["hash"].(string); ok && h == "" {
				delete(body, "hash")
			}
			e, r := sn.prepare(typ, name, body, nil)
			if r != nil {
				if old := cur[name]; old != nil && typ == "internalusers" && r.body.(map[string]any)["reason"] != nil &&
					strings.HasPrefix(fmt.Sprint(r.body.(map[string]any)["reason"]), "Please specify") {
					e, r = osSecRender(typ, body), nil
					e["hash"] = old["hash"]
				}
				if r != nil {
					return false, r
				}
			}
			cur[name] = e
		}
		if !changed {
			msg = osSecMsg(200, "OK", "No updates required")
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	if msg != nil {
		return msg
	}
	if single != "" {
		return osSecMsg(200, "OK", "'%s' updated.", single)
	}
	return osSecMsg(200, "OK", "Resource updated.")
}

func osSecMissing(f string) *osSecResp {
	return osSecMsg(400, "BAD_REQUEST", "Missing field \"%s\"", f)
}

// osSecApplyOp applies one JSON-patch operation to doc.
func osSecApplyOp(doc any, op map[string]any) (any, error) {
	kind, _ := op["op"].(string)
	path, ok := op["path"].(string)
	if !ok {
		return nil, osSecMsg(400, "BAD_REQUEST", "Wrong request body")
	}
	doc = osSecDeepCopy(doc)
	switch kind {
	case "add", "replace", "test":
		val, ok := op["value"]
		if !ok {
			return nil, osSecMsg(400, "BAD_REQUEST", "Wrong request body")
		}
		if kind == "test" {
			cur, err := osSecPtrGet(doc, path)
			if err != nil {
				return nil, err
			}
			if !osSecSameJSON(cur, val) {
				return nil, osSecMsg(400, "BAD_REQUEST", "Test operation failed")
			}
			return doc, nil
		}
		return osSecPtrSet(doc, path, osSecDeepCopy(val), kind == "replace")
	case "remove":
		return osSecPtrRemove(doc, path)
	case "move", "copy":
		from, _ := op["from"].(string)
		val, err := osSecPtrGet(doc, from)
		if err != nil {
			return nil, err
		}
		if kind == "move" {
			if doc, err = osSecPtrRemove(doc, from); err != nil {
				return nil, err
			}
		}
		return osSecPtrSet(doc, path, osSecDeepCopy(val), false)
	}
	return nil, osSecMsg(400, "BAD_REQUEST", "Wrong request body")
}

func osSecDeepCopy(v any) any {
	b, _ := json.Marshal(v)
	var out any
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	d.Decode(&out)
	return out
}

func osSecPtr(path string) []string {
	if path == "" {
		return nil
	}
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	for i, p := range parts {
		parts[i] = strings.ReplaceAll(strings.ReplaceAll(p, "~1", "/"), "~0", "~")
	}
	return parts
}

// osSecPtrParent walks to the container of the last token.
func osSecPtrParent(doc any, toks []string) (any, error) {
	cur := doc
	for _, t := range toks {
		switch x := cur.(type) {
		case map[string]any:
			c, ok := x[t]
			if !ok {
				return nil, osSecMissing(t)
			}
			cur = c
		case []any:
			i, err := strconv.Atoi(t)
			if err != nil || i < 0 || i >= len(x) {
				return nil, osSecMissing(t)
			}
			cur = x[i]
		default:
			return nil, osSecMissing(t)
		}
	}
	return cur, nil
}

func osSecPtrGet(doc any, path string) (any, error) {
	return osSecPtrParent(doc, osSecPtr(path))
}

func osSecPtrSet(doc any, path string, val any, mustExist bool) (any, error) {
	toks := osSecPtr(path)
	if len(toks) == 0 {
		return val, nil
	}
	parent, err := osSecPtrParent(doc, toks[:len(toks)-1])
	if err != nil {
		return nil, err
	}
	last := toks[len(toks)-1]
	switch x := parent.(type) {
	case map[string]any:
		if _, ok := x[last]; mustExist && !ok {
			return nil, osSecMissing(last)
		}
		x[last] = val
		return doc, nil
	case []any:
		if last == "-" && !mustExist {
			return osSecPtrReplaceArr(doc, toks[:len(toks)-1], append(x, val))
		}
		i, err := strconv.Atoi(last)
		if err != nil || i < 0 || i > len(x) || (mustExist && i == len(x)) {
			return nil, osSecMissing(last)
		}
		if mustExist {
			x[i] = val
			return doc, nil
		}
		nx := append(append(append([]any{}, x[:i]...), val), x[i:]...)
		return osSecPtrReplaceArr(doc, toks[:len(toks)-1], nx)
	}
	return nil, osSecMissing(last)
}

// osSecPtrReplaceArr stores a grown or shrunk array back at toks.
func osSecPtrReplaceArr(doc any, toks []string, arr []any) (any, error) {
	if len(toks) == 0 {
		return arr, nil
	}
	parent, err := osSecPtrParent(doc, toks[:len(toks)-1])
	if err != nil {
		return nil, err
	}
	last := toks[len(toks)-1]
	switch x := parent.(type) {
	case map[string]any:
		x[last] = arr
	case []any:
		i, _ := strconv.Atoi(last)
		x[i] = arr
	}
	return doc, nil
}

func osSecPtrRemove(doc any, path string) (any, error) {
	toks := osSecPtr(path)
	if len(toks) == 0 {
		return nil, osSecMsg(400, "BAD_REQUEST", "Wrong request body")
	}
	parent, err := osSecPtrParent(doc, toks[:len(toks)-1])
	if err != nil {
		return nil, err
	}
	last := toks[len(toks)-1]
	switch x := parent.(type) {
	case map[string]any:
		if _, ok := x[last]; !ok {
			return nil, osSecMissing(last)
		}
		delete(x, last)
		return doc, nil
	case []any:
		i, err := strconv.Atoi(last)
		if err != nil || i < 0 || i >= len(x) {
			return nil, osSecMissing(last)
		}
		return osSecPtrReplaceArr(doc, toks[:len(toks)-1], append(append([]any{}, x[:i]...), x[i+1:]...))
	}
	return nil, osSecMissing(last)
}
