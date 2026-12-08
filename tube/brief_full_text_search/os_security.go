package brief

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"
)

// The Security plugin (opensearch-security), as far as OpenSearch-
// Dashboards' securityDashboards plugin needs it: HTTP Basic
// authentication against internal users, the security REST API under
// /_plugins/_security (os_security_api.go), and authorization of every
// request by the roles mapped to its user, with multi-tenancy
// (os_security_authz.go).
//
// Security is off unless ESConfig.Security is set; then the plugin's
// configuration lives in the hidden .opendistro_security index, one
// document per configuration type as in OpenSearch (the type's JSON,
// base64-encoded, under a field named after the type). A node re-reads it
// when its copy is older than SecurityConfig.Reload, so a change made
// through any node takes effect everywhere without a restart.
//
// Brief speaks plain HTTP: there is no TLS, no client-certificate (admin
// DN) authentication, and no LDAP, JWT, SAML, OpenID or proxy
// authentication. Field- and document-level security are stored but not
// enforced.

const osSecIndex = ".opendistro_security"

// osSecTypes are the configuration types, the documents of osSecIndex.
var osSecTypes = []string{"config", "internalusers", "roles", "rolesmapping", "actiongroups", "tenants", "audit"}

// os_security_defaults.json is OpenSearch 3.10.1's demo configuration
// (roles, action groups, role mappings, tenants and config) as its security
// REST API serves it, so the static and reserved entries
// (all_access, kibana_user, readall, read, crud, ...) are the same. It has
// no users: those come from SecurityConfig.
//
//go:embed os_security_defaults.json
var osSecDefaultsJSON []byte

// SecurityConfig turns on the Security plugin and bootstraps it.
type SecurityConfig struct {
	// AdminPassword, if set, is the password of the reserved internal user
	// "admin" (backend role "admin", which the default role mapping maps
	// to all_access). It is (re)applied at every start.
	AdminPassword string

	// Users are internal users in internal_users.yml's shape
	// (hash or password, backend_roles, attributes, description,
	// opendistro_security_roles, reserved). They are (re)applied at every
	// start, so the file is authoritative for the users it lists.
	Users map[string]map[string]any

	// Config seeds the other types (roles, rolesmapping, actiongroups,
	// tenants) over the defaults, when the security index is created.
	Config map[string]map[string]any

	// Reload bounds how stale a node's copy of the configuration may be;
	// default one second.
	Reload time.Duration

	// ComplianceSalt salts the hash of masked fields
	// (plugins.security.compliance.salt; its first 16 bytes). Default
	// OpenSearch's default, e1ukloTsQlOgPquJ.
	ComplianceSalt string
}

// LoadSecurityConfig reads the bootstrap file of "brief serve -security":
// a JSON object with "admin_password", "reload", "compliance_salt", and
// "internalusers", "roles",
// "rolesmapping", "actiongroups", "tenants" in the shape of the security
// REST API (users may give "password" instead of "hash").
func LoadSecurityConfig(path string) (*SecurityConfig, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	cfg := &SecurityConfig{Config: map[string]map[string]any{}}
	for k, v := range raw {
		switch k {
		case "admin_password":
			if err := json.Unmarshal(v, &cfg.AdminPassword); err != nil {
				return nil, fmt.Errorf("%s: admin_password: %w", path, err)
			}
		case "compliance_salt":
			if err := json.Unmarshal(v, &cfg.ComplianceSalt); err != nil {
				return nil, fmt.Errorf("%s: compliance_salt: %w", path, err)
			}
			if len(cfg.ComplianceSalt) < 16 {
				return nil, fmt.Errorf("%s: compliance_salt: needs at least 16 bytes", path)
			}
		case "reload":
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return nil, fmt.Errorf("%s: reload: %w", path, err)
			}
			if cfg.Reload, err = time.ParseDuration(s); err != nil {
				return nil, fmt.Errorf("%s: reload: %w", path, err)
			}
		case "internalusers":
			if err := decodeJSONNumber(v, &cfg.Users); err != nil {
				return nil, fmt.Errorf("%s: internalusers: %w", path, err)
			}
		case "roles", "rolesmapping", "actiongroups", "tenants":
			var m map[string]any
			if err := decodeJSONNumber(v, &m); err != nil {
				return nil, fmt.Errorf("%s: %s: %w", path, k, err)
			}
			cfg.Config[k] = m
		default:
			return nil, fmt.Errorf("%s: unknown key %q", path, k)
		}
	}
	login := cfg.AdminPassword != ""
	for _, u := range cfg.Users {
		if u["hash"] != nil || u["password"] != nil {
			login = true
		}
	}
	if !login {
		return nil, fmt.Errorf("%s: no user can log in: set admin_password, or give an internal user a password or hash", path)
	}
	return cfg, nil
}

// ---------------- state ----------------

type osSecurity struct {
	a   *esAPI
	cfg *SecurityConfig

	mu     sync.Mutex
	snap   *osSecSnap
	inited bool

	authMu sync.Mutex
	authOK map[[32]byte]bool // verified (user, password, hash) triples
}

// osSecSnap is one reading of the configuration.
type osSecSnap struct {
	at   time.Time
	docs map[string]*osSecDoc
}

type osSecDoc struct {
	found   bool
	seq     uint64
	term    int64
	entries map[string]map[string]any
}

func (s *osSecSnap) of(typ string) map[string]map[string]any {
	if d := s.docs[typ]; d != nil {
		return d.entries
	}
	return map[string]map[string]any{}
}

func newOSSecurity(a *esAPI, cfg *SecurityConfig) *osSecurity {
	if cfg.Reload <= 0 {
		cfg.Reload = time.Second
	}
	return &osSecurity{a: a, cfg: cfg, authOK: map[[32]byte]bool{}}
}

func init() {
	osRegisterPlugin(osPlugin{Component: "opensearch-security",
		Description: "Provide access control related features for OpenSearch",
		Enabled:     func(a *esAPI) bool { return a.sec != nil }})
}

func osSecDefaults() map[string]map[string]any {
	var d map[string]map[string]any
	if err := decodeJSONNumber(osSecDefaultsJSON, &d); err != nil {
		panic("os_security_defaults.json: " + err.Error())
	}
	return d
}

// ensure creates and seeds the security index on first use, and applies
// the bootstrap users once per process.
func (s *osSecurity) ensure(ctx context.Context) error {
	s.mu.Lock()
	done := s.inited
	s.mu.Unlock()
	if done {
		return nil
	}
	if s.a.n.curView().catalog[osSecIndex] == nil {
		def := &esIndexDef{
			Settings: map[string]string{"index.hidden": "true", "index.number_of_shards": "1", "index.auto_expand_replicas": "0-all"},
			Mappings: map[string]any{"dynamic": "false"},
		}
		err := s.a.createIndex(ctx, osSecIndex, def, nil)
		var ee *esError
		if err != nil && !(errors.As(err, &ee) && ee.Type == "resource_already_exists_exception") {
			return err
		}
		seed := osSecDefaults()
		seed["internalusers"] = map[string]any{}
		seed["audit"] = map[string]any{"config": osAuditDemo()}
		for typ, m := range s.cfg.Config {
			if seed[typ] == nil {
				seed[typ] = map[string]any{}
			}
			for name, v := range m {
				if e, ok := v.(map[string]any); ok {
					seed[typ][name] = osSecSeedEntry(typ, e)
				}
			}
		}
		for _, typ := range osSecTypes {
			entries := map[string]map[string]any{}
			for name, v := range seed[typ] {
				if e, ok := v.(map[string]any); ok {
					entries[name] = e
				}
			}
			it, err := s.writeDoc(ctx, OpCreate, typ, entries, nil, nil)
			if err != nil && !(it != nil && it.err != nil && it.err.Status == 409) {
				return err
			}
		}
	}
	if err := s.bootstrapUsers(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	s.inited = true
	s.snap = nil
	s.mu.Unlock()
	return nil
}

// osSecSeedEntry is a configured entry with the API's defaults filled in.
func osSecSeedEntry(typ string, e map[string]any) map[string]any {
	out := osSecRender(typ, e)
	for _, k := range []string{"reserved", "hidden", "static"} {
		if v, ok := e[k].(bool); ok {
			out[k] = v
		}
	}
	return out
}

// bootstrapUsers upserts the configured users (with their hashes).
func (s *osSecurity) bootstrapUsers(ctx context.Context) error {
	users := map[string]map[string]any{}
	for name, u := range s.cfg.Users {
		users[name] = u
	}
	if s.cfg.AdminPassword != "" {
		u := map[string]any{"reserved": true, "backend_roles": []any{"admin"}, "description": "Admin user"}
		if c := users["admin"]; c != nil {
			u = cloneMap(c)
		}
		u["password"] = s.cfg.AdminPassword
		users["admin"] = u
	}
	if len(users) == 0 {
		return nil
	}
	return s.update(ctx, "internalusers", func(cur map[string]map[string]any) (bool, error) {
		changed := false
		for name, u := range users {
			e := osSecRender("internalusers", u)
			if v, ok := u["reserved"].(bool); ok {
				e["reserved"] = v
			}
			hash, _ := u["hash"].(string)
			if pw, ok := u["password"].(string); ok && pw != "" {
				old, _ := cur[name]["hash"].(string)
				if old != "" && bcrypt.CompareHashAndPassword([]byte(old), []byte(pw)) == nil {
					hash = old
				} else {
					h, err := bcrypt.GenerateFromPassword([]byte(pw), 12)
					if err != nil {
						return false, fmt.Errorf("security: user %s: %w", name, err)
					}
					hash = string(h)
				}
			}
			e["hash"] = hash
			if !osSecSameJSON(cur[name], e) {
				cur[name] = e
				changed = true
			}
		}
		return changed, nil
	})
}

func osSecSameJSON(a, b any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return bytes.Equal(x, y)
}

// load returns the configuration, re-read when older than Reload.
func (s *osSecurity) load(ctx context.Context) (*osSecSnap, error) {
	s.mu.Lock()
	sn := s.snap
	s.mu.Unlock()
	if sn != nil && time.Since(sn.at) < s.cfg.Reload {
		return sn, nil
	}
	return s.reload(ctx)
}

func (s *osSecurity) reload(ctx context.Context) (*osSecSnap, error) {
	sn := &osSecSnap{at: time.Now(), docs: map[string]*osSecDoc{}}
	for _, typ := range osSecTypes {
		d, err := s.readDoc(ctx, typ)
		if err != nil {
			return nil, err
		}
		sn.docs[typ] = d
	}
	s.mu.Lock()
	s.snap = sn
	s.mu.Unlock()
	return sn, nil
}

func (s *osSecurity) readDoc(ctx context.Context, typ string) (*osSecDoc, error) {
	out := &osSecDoc{entries: map[string]map[string]any{}}
	d, err := s.a.n.Get(ctx, osSecIndex, typ)
	if errors.Is(err, ErrNotFound) || (err == nil && d == nil) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	var src map[string]any
	if err := decodeJSONNumber(d.Source, &src); err != nil {
		return nil, err
	}
	enc, _ := src[typ].(string)
	raw, err := base64.StdEncoding.DecodeString(enc)
	if err != nil {
		return nil, fmt.Errorf("security index: %s: %w", typ, err)
	}
	if err := decodeJSONNumber(raw, &out.entries); err != nil {
		return nil, fmt.Errorf("security index: %s: %w", typ, err)
	}
	if out.entries == nil {
		out.entries = map[string]map[string]any{}
	}
	out.found, out.seq, out.term = true, d.Seq, d.Term
	return out, nil
}

func (s *osSecurity) writeDoc(ctx context.Context, op, typ string, entries map[string]map[string]any, ifSeq *uint64, ifTerm *int64) (*esWriteItem, error) {
	raw, err := json.Marshal(entries)
	if err != nil {
		return nil, err
	}
	src := map[string]any{typ: base64.StdEncoding.EncodeToString(raw)}
	it := &esWriteItem{op: op, target: osSecIndex, id: typ, source: src, ifSeq: ifSeq, ifTerm: ifTerm}
	if err := s.a.writeItems(ctx, []*esWriteItem{it}); err != nil {
		return nil, err
	}
	if it.err != nil {
		return it, it.err
	}
	return it, nil
}

// update applies f to the current entries of typ and writes them back if
// f reports a change, retrying on a concurrent change.
func (s *osSecurity) update(ctx context.Context, typ string, f func(cur map[string]map[string]any) (bool, error)) error {
	for attempt := 0; ; attempt++ {
		d, err := s.readDoc(ctx, typ)
		if err != nil {
			return err
		}
		changed, err := f(d.entries)
		if err != nil || !changed {
			return err
		}
		op, seq, term := OpCreate, (*uint64)(nil), (*int64)(nil)
		if d.found {
			op, seq, term = OpIndex, &d.seq, &d.term
		}
		it, err := s.writeDoc(ctx, op, typ, d.entries, seq, term)
		if err == nil {
			s.mu.Lock()
			s.snap = nil
			s.mu.Unlock()
			var ver int64
			if it != nil {
				ver = it.res.Version
			}
			s.auditConfigWrite(ctx, typ, !d.found, ver)
			return nil
		}
		if it == nil || it.err == nil || it.err.Status != 409 || attempt >= 8 {
			return err
		}
	}
}

// ---------------- users ----------------

// osSecUser is an authenticated user.
type osSecUser struct {
	name         string
	backendRoles []string
	attrs        map[string]string
	roles        []string
	tenant       string // requested tenant (securitytenant header)
	tenantSet    bool
	reserved     bool
	hidden       bool
	remote       string
}

func (u *osSecUser) String() string {
	t := "null"
	if u.tenantSet {
		t = u.tenant
	}
	return fmt.Sprintf("User [name=%s, backend_roles=[%s], requestedTenant=%s]", u.name, strings.Join(u.backendRoles, ", "), t)
}

func (u *osSecUser) requestedTenant() any {
	if u.tenantSet {
		return u.tenant
	}
	return nil
}

func (u *osSecUser) attrNames() []string {
	out := []string{}
	for k := range u.attrs {
		out = append(out, "attr.internal."+k)
	}
	sort.Strings(out)
	return out
}

type osSecUserKey struct{}

func osSecUserOf(ctx context.Context) *osSecUser {
	u, _ := ctx.Value(osSecUserKey{}).(*osSecUser)
	return u
}

func osSecStrings(v any) []string {
	out := []string{}
	for _, x := range osSecArr(v) {
		if s, ok := x.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// authenticate checks HTTP Basic credentials: nil when they are missing
// or wrong.
func (s *osSecurity) authenticate(sn *osSecSnap, r *http.Request) *osSecUser {
	name, pw, ok := r.BasicAuth()
	if !ok {
		return nil
	}
	e := sn.of("internalusers")[name]
	if e == nil {
		return nil
	}
	hash, _ := e["hash"].(string)
	if hash == "" {
		return nil
	}
	key := sha256.Sum256([]byte(name + "\x00" + pw + "\x00" + hash))
	s.authMu.Lock()
	ok = s.authOK[key]
	s.authMu.Unlock()
	if !ok {
		if bcrypt.CompareHashAndPassword([]byte(hash), []byte(pw)) != nil {
			return nil
		}
		s.authMu.Lock()
		if len(s.authOK) > 10000 {
			s.authOK = map[[32]byte]bool{}
		}
		s.authOK[key] = true
		s.authMu.Unlock()
	}
	u := &osSecUser{name: name, backendRoles: osSecStrings(e["backend_roles"]), attrs: map[string]string{}, remote: r.RemoteAddr}
	if m, ok := e["attributes"].(map[string]any); ok {
		for k, v := range m {
			u.attrs[k] = scalarString(v)
		}
	}
	u.reserved, _ = e["reserved"].(bool)
	u.hidden, _ = e["hidden"].(bool)
	if vs := r.Header.Values("securitytenant"); len(vs) > 0 {
		u.tenant, u.tenantSet = vs[0], true
	}
	u.roles = sn.rolesOf(u, osSecStrings(e["opendistro_security_roles"]))
	return u
}

// rolesOf maps a user to security roles (roles_mapping.yml semantics,
// without hosts).
func (sn *osSecSnap) rolesOf(u *osSecUser, direct []string) []string {
	set := map[string]bool{}
	for _, r := range direct {
		set[r] = true
	}
	for role, m := range sn.of("rolesmapping") {
		hit := false
		for _, p := range osSecStrings(m["users"]) {
			if osSecMatch(p, u.name) {
				hit = true
			}
		}
		for _, p := range osSecStrings(m["backend_roles"]) {
			for _, br := range u.backendRoles {
				if osSecMatch(p, br) {
					hit = true
				}
			}
		}
		if and := osSecStrings(m["and_backend_roles"]); len(and) > 0 {
			all := true
			for _, p := range and {
				one := false
				for _, br := range u.backendRoles {
					if osSecMatch(p, br) {
						one = true
					}
				}
				all = all && one
			}
			hit = hit || all
		}
		if hit {
			set[role] = true
		}
	}
	return sortedStrings(set)
}

// ---------------- the request gate ----------------

// osSecUnauthorized is OpenSearch's 401: a text body and the Basic
// challenge (the internal auth domain has challenge: true).
func osSecUnauthorized(q *esReq) {
	q.w.Header().Set("WWW-Authenticate", `Basic realm="OpenSearch Security"`)
	q.w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	q.w.WriteHeader(http.StatusUnauthorized)
	if q.r.Method != http.MethodHead {
		q.w.Write([]byte("Unauthorized"))
	}
}

// gate authenticates and authorizes a routed request. done means it wrote
// the response (a 401).
func (s *osSecurity) gate(q *esReq, rt *esRoute) (done bool, err error) {
	if osSecIsHealth(rt.pattern) {
		return false, nil
	}
	if err := s.ensure(q.ctx); err != nil {
		return false, err
	}
	sn, err := s.load(q.ctx)
	if err != nil {
		return false, err
	}
	u := s.authenticate(sn, q.r)
	if u == nil {
		if name, _, ok := q.r.BasicAuth(); ok {
			s.audit(sn, q.r, &osAuditEvent{category: "FAILED_LOGIN", layer: "REST", user: name, path: q.r.URL.Path})
		}
		osSecUnauthorized(q)
		return true, nil
	}
	q.ctx = context.WithValue(q.ctx, osSecUserKey{}, u)
	err = s.authorize(q, sn, u, rt)
	s.auditGate(q, sn, u, rt, err)
	return false, err
}

func osSecIsHealth(p []string) bool {
	return len(p) == 3 && (p[0] == "_plugins" || p[0] == "_opendistro") && p[1] == "_security" && p[2] == "health"
}

// nativeGate guards Brief's own API (/_brief/): it needs a user with
// cluster-wide rights. It reports whether the request may proceed.
func (s *osSecurity) nativeGate(w http.ResponseWriter, r *http.Request) bool {
	q := &esReq{a: s.a, w: w, r: r, ctx: r.Context(), method: r.Method, params: r.URL.Query(), os: true}
	w.Header().Set("X-OpenSearch-Version", "OpenSearch/"+OSVersion+" (opensearch)")
	fail := func(err error) bool { q.fail(err); return false }
	if err := s.ensure(q.ctx); err != nil {
		return fail(err)
	}
	sn, err := s.load(q.ctx)
	if err != nil {
		return fail(err)
	}
	u := s.authenticate(sn, r)
	if u == nil {
		osSecUnauthorized(q)
		return false
	}
	if act := "cluster:admin/brief/native"; !sn.clusterAllowed(u, act) {
		return fail(osSecDenied(act, u))
	}
	return true
}

// osSecDenied is the 403 of the privileges evaluator.
func osSecDenied(action string, u *osSecUser) *esError {
	return esErr(403, "security_exception", "no permissions for [%s] and %s", action, u)
}
