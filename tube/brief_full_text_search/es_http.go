package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/glycerine/insdict"
)

// The REST API at the root of a node's listener (DETAILED_DESIGN §20,
// OPENSEARCH_DASH_SPEC.md). One server speaks two dialects, chosen per
// request by osDialect (spec §0.2): OpenSearch's, the default, and
// Elasticsearch's, for clients that send an Elasticsearch media type or
// product-origin header. OpenSearch forked from Elasticsearch 7.10.2 in
// 2021, so the two share most of their API.
//
// File names follow that split. es_*.go is the core both dialects share,
// named for the API they both inherit, not for Elasticsearch alone; where
// the dialects differ, the code checks esReq.os. os_*.go is what only
// OpenSearch has (its plugins: k-NN, PPL, SQL, ML, security, alerting
// and more), served in both dialects.
//
// This file: routing, the product header, the error shape, parameter
// checking, filter_path, and response writing.

// ESConfig configures the REST API both dialects share.
type ESConfig struct {
	Version     string // reported ES version; default 9.5.0
	ClusterName string // default "brief"
	MaxBody     int64  // request body limit; default 100 MB (413 above)

	// IdempotencyKeep: how long the arrivals of a request that carries
	// an Idempotency-Key header are one request (default one hour). An
	// arrival later than that after the first is refused (410), and the
	// request's record is deleted after twice that (idempotency.go).
	IdempotencyKeep time.Duration
	// idemNow, if set, is the clock that ages keys (tests).
	idemNow func() time.Time

	// Security, when set, turns on the Security plugin: authentication,
	// the /_plugins/_security API and authorization (os_security.go).
	Security *SecurityConfig
}

// ESDefaultVersion is the Elasticsearch version Brief reports: the newest
// Kibana with a published image (9.5.0) checks major == and minor >=.
const ESDefaultVersion = "9.5.0"

type esAPI struct {
	n      *Node
	cfg    ESConfig
	routes []esRoute
	tasks  *esTaskStore
	pits   *esPitTable
	scroll *esScrollTable

	asyncMu sync.Mutex
	async   map[string]*esAsync

	sec *osSecurity // the Security plugin, when ESConfig.Security is set
}

// NewESHandler serves the REST API in both dialects (OpenSearch's for
// OpenSearch-Dashboards and plain clients, Elasticsearch's for Kibana and
// the Elasticsearch clients), with node n as the coordinator of every
// request.
func NewESHandler(n *Node, cfg ESConfig) http.Handler {
	if cfg.Version == "" {
		cfg.Version = ESDefaultVersion
	}
	if cfg.ClusterName == "" {
		cfg.ClusterName = "brief"
	}
	if cfg.MaxBody == 0 {
		cfg.MaxBody = 100 << 20
	}
	a := &esAPI{n: n, cfg: cfg, tasks: newESTaskStore(n), pits: newESPitTable(), scroll: newESScrollTable(),
		async: map[string]*esAsync{}}
	if cfg.Security != nil {
		a.sec = newOSSecurity(a, cfg.Security)
	}
	a.register()
	idemStartSweeper(a)
	return a
}

// esError is an Elasticsearch error: {"error":{type,reason,root_cause,...},"status":N}.
type esError struct {
	Status int
	Type   string
	Reason string
	Extra  map[string]any // more fields of the error object (index, resource.id, ...)
	Cause  *esError
	Plain  bool // the body is {"error":"<reason>","status":N}, as for an unknown route

	NoStatus  bool   // with Plain: no "status" field (OpenSearch's no-handler 400)
	RootCause []any  // the root_cause list, when not the error itself (shard failures)
	Allow     string // the Allow header of a 405
	// Coord: raised on a search's coordinator (a search pipeline's
	// script), not on a shard, so not reported as shard failures
	Coord bool
}

func (e *esError) Error() string { return e.Type + ": " + e.Reason }

func esErr(status int, typ, format string, args ...any) *esError {
	return &esError{Status: status, Type: typ, Reason: fmt.Sprintf(format, args...)}
}

func (e *esError) with(k string, v any) *esError {
	if e.Extra == nil {
		e.Extra = map[string]any{}
	}
	e.Extra[k] = v
	return e
}

func (e *esError) object() map[string]any {
	o := map[string]any{"type": e.Type, "reason": e.Reason}
	for k, v := range e.Extra {
		o[k] = v
	}
	if e.Cause != nil {
		o["caused_by"] = e.Cause.object()
	}
	return o
}

func (e *esError) body() map[string]any {
	if e.Plain {
		if e.NoStatus {
			return map[string]any{"error": e.Reason}
		}
		return map[string]any{"error": e.Reason, "status": e.Status}
	}
	root := map[string]any{"type": e.Type, "reason": e.Reason}
	for k, v := range e.Extra {
		root[k] = v
	}
	o := e.object()
	o["root_cause"] = []any{root}
	if e.RootCause != nil {
		o["root_cause"] = e.RootCause
	}
	return map[string]any{"error": o, "status": e.Status}
}

func indexNotFound(name string) *esError {
	return esErr(404, "index_not_found_exception", "no such index [%s]", name).
		with("index", name).with("resource.type", "index_or_alias").with("resource.id", name).with("index_uuid", "_na_")
}

// toESError maps Brief errors to Elasticsearch ones. Transient conditions
// are 503 (Kibana retries those), never 500.
func toESError(err error) *esError {
	var ee *esError
	switch {
	case errors.As(err, &ee):
		return ee
	case errors.Is(err, ErrNotFound):
		return esErr(404, "index_not_found_exception", "%v", err)
	case errors.Is(err, ErrInvalid):
		return esErr(400, "illegal_argument_exception", "%v", err)
	case errors.Is(err, ErrIndexBlocked):
		return esErr(403, "cluster_block_exception", "%v", err)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return esErr(503, "unavailable_shards_exception", "%v", err)
	case retryable(err), errors.Is(err, ErrCASConflict):
		return esErr(503, "unavailable_shards_exception", "%v", err)
	}
	return esErr(500, "exception", "%v", err)
}

// esReq is one request being served.
type esReq struct {
	a      *esAPI
	w      http.ResponseWriter
	r      *http.Request
	ctx    context.Context
	method string
	params url.Values
	vars   map[string]string
	body   []byte
	start  time.Time
	os     bool // the OpenSearch dialect (OPENSEARCH_DASH_SPEC §0.2)
}

// osDialect: a request gets OpenSearch's dialect unless it carries an
// Elasticsearch vendor media type or Kibana's product-origin header
// (OPENSEARCH_DASH_SPEC §0.2).
func osDialect(r *http.Request) bool {
	if r.Header.Get("X-Elastic-Product-Origin") != "" {
		return false
	}
	for _, h := range []string{"Accept", "Content-Type"} {
		if strings.Contains(strings.ToLower(r.Header.Get(h)), "vnd.elasticsearch") {
			return false
		}
	}
	return true
}

// OSVersion is the OpenSearch version Brief reports in the OpenSearch
// dialect: OSD accepts a node of its major with a minor >= its own.
const OSVersion = "3.11.0"

// esRouteHooks register more routes; files add to it from init so that
// new endpoint families need no edits to the shared router files.
var esRouteHooks []func(a *esAPI)

type esRoute struct {
	method  string
	pattern []string // literal segments, or {name}
	params  map[string]bool
	h       func(q *esReq) error
}

// common parameters accepted everywhere
var esCommonParams = []string{"pretty", "human", "error_trace", "filter_path", "timeout", "master_timeout"}

func (a *esAPI) route(methods, pattern, params string, h func(q *esReq) error) {
	ps := map[string]bool{}
	for _, p := range esCommonParams {
		ps[p] = true
	}
	for _, p := range strings.Fields(params) {
		ps[p] = true
	}
	var segs []string
	if p := strings.Trim(pattern, "/"); p != "" {
		segs = strings.Split(p, "/")
	}
	for _, m := range strings.Split(methods, ",") {
		a.routes = append(a.routes, esRoute{method: m, pattern: segs, params: ps, h: h})
	}
}

// match reports whether the route's pattern matches segs, binding vars.
// A literal beats a variable: routes are tried most-literal first.
func (rt *esRoute) match(segs []string) (map[string]string, bool) {
	return rt.matchX(segs, false)
}

// matchX is match; relaxed lets {index} bind a name starting with '_', as
// OpenSearch's router does (its handler then rejects the name).
func (rt *esRoute) matchX(segs []string, relaxed bool) (map[string]string, bool) {
	if len(segs) != len(rt.pattern) {
		return nil, false
	}
	vars := map[string]string{}
	for i, p := range rt.pattern {
		s := segs[i]
		if strings.HasPrefix(p, "{") {
			name := p[1 : len(p)-1]
			if name == "index" && strings.HasPrefix(s, "_") && s != "_all" && !relaxed {
				return nil, false
			}
			vars[name] = s
			continue
		}
		if p != s {
			return nil, false
		}
	}
	return vars, true
}

func literalCount(p []string) int {
	n := 0
	for _, s := range p {
		if !strings.HasPrefix(s, "{") {
			n++
		}
	}
	return n
}

func (a *esAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	os := osDialect(r)
	if os {
		w.Header().Set("X-OpenSearch-Version", "OpenSearch/"+OSVersion+" (opensearch)")
	} else {
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
	}
	if id := r.Header.Get("X-Opaque-Id"); id != "" {
		w.Header().Set("X-Opaque-Id", id)
	}
	q := &esReq{a: a, w: w, r: r, ctx: r.Context(), method: r.Method, start: time.Now(), os: os}
	if err := a.serve(q); err != nil {
		q.fail(err)
	}
}

func (a *esAPI) serve(q *esReq) error {
	r := q.r
	if !q.os { // OpenSearch takes any compatible-with (§1.2)
		if err := checkCompat(r.Header.Get("Content-Type")); err != nil {
			return err
		}
		if err := checkCompat(r.Header.Get("Accept")); err != nil {
			return err
		}
	}
	var segs []string
	if p := strings.Trim(r.URL.EscapedPath(), "/"); p != "" {
		for _, s := range strings.Split(p, "/") {
			u, err := url.PathUnescape(s)
			if err != nil {
				return esErr(400, "illegal_argument_exception", "bad path segment [%s]", s)
			}
			segs = append(segs, u)
		}
	}
	method := r.Method
	if method == http.MethodHead {
		method = http.MethodGet
	}
	var best *esRoute
	var vars map[string]string
	pathMatched := false
	for i := range a.routes {
		rt := &a.routes[i]
		v, ok := rt.match(segs)
		if !ok {
			continue
		}
		pathMatched = true
		if rt.method != method {
			continue
		}
		if best == nil || literalCount(rt.pattern) > literalCount(best.pattern) {
			best, vars = rt, v
		}
	}
	if best == nil && q.os {
		return a.osUnrouted(q, segs)
	}
	if best == nil {
		if pathMatched {
			return esErr(405, "method_not_allowed", "Incorrect HTTP method for uri [%s] and method [%s]", r.URL.RequestURI(), r.Method)
		}
		if len(segs) == 1 && r.Method == http.MethodPut {
			if e := validESIndexName(segs[0]); e != nil {
				return e
			}
		}
		e := esErr(400, "illegal_argument_exception", "no handler found for uri [%s] and method [%s]", r.URL.RequestURI(), r.Method)
		e.Plain = true
		return e
	}
	q.vars = vars
	q.params = r.URL.Query()
	if q.os { // OpenSearch checks the media type before the parameters
		body, err := readESBody(r, a.cfg.MaxBody)
		if err != nil {
			return err
		}
		if err := osCheckContentType(r, body); err != nil {
			return err
		}
		q.body = body
	}
	if e := unrecognizedParams(r.URL.RawQuery, best.params, r.URL.Path); e != nil {
		return e
	}
	if !q.os {
		body, err := readESBody(r, a.cfg.MaxBody)
		if err != nil {
			return err
		}
		q.body = body
	}
	if s := q.params.Get("source"); s != "" && len(q.body) == 0 { // ?source= with source_content_type
		q.body = []byte(s)
	}
	if a.sec != nil { // authentication and authorization (os_security.go)
		if done, err := a.sec.gate(q, best); done || err != nil {
			return err
		}
	}
	return best.h(q)
}

func checkCompat(ct string) error {
	i := strings.Index(ct, "compatible-with=")
	if i < 0 {
		return nil
	}
	// "...; compatible-with=9,text/plain" (Kibana's Accept): the version
	// ends at the first ; , or space
	v := ct[i+len("compatible-with="):]
	if j := strings.IndexAny(v, ";, "); j >= 0 {
		v = v[:j]
	}
	if v != "8" && v != "9" {
		return esErr(400, "media_type_header_exception", "Invalid media-type value on headers [Content-Type, Accept]")
	}
	return nil
}

func readESBody(r *http.Request, limit int64) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	var rd io.Reader = io.LimitReader(r.Body, limit+1)
	size := r.ContentLength // what is read: one buffer of it (readAllSized)
	if strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip") {
		gz, err := gzip.NewReader(rd)
		if err != nil {
			return nil, esErr(400, "illegal_argument_exception", "bad gzip body: %v", err)
		}
		rd, size = io.LimitReader(gz, limit+1), -1
	}
	b, err := readAllSized(rd, size, limit)
	if errors.Is(err, errBodyTooLarge) {
		return nil, esErr(413, "content_too_long_exception", "request body is too large")
	}
	if err != nil {
		return nil, esErr(400, "illegal_argument_exception", "reading body: %v", err)
	}
	if int64(len(b)) > limit {
		return nil, esErr(413, "content_too_long_exception", "request body is too large")
	}
	return b, nil
}

// ---------------- request helpers ----------------

func (q *esReq) param(name string) string { return q.params.Get(name) }

func (q *esReq) boolParam(name string, def bool) bool {
	v, ok := q.params[name]
	if !ok {
		return def
	}
	s := ""
	if len(v) > 0 {
		s = v[0]
	}
	return s == "" || s == "true"
}

func (q *esReq) intParam(name string, def int) (int, error) {
	s := q.params.Get(name)
	if s == "" {
		return def, nil
	}
	var n int
	if _, err := fmt.Sscan(s, &n); err != nil {
		return 0, esErr(400, "illegal_argument_exception", "Failed to parse int parameter [%s] with value [%s]", name, s)
	}
	return n, nil
}

// durParam parses an ES time value ("30s", "1m", "100ms", "-1").
func (q *esReq) durParam(name string, def time.Duration) (time.Duration, error) {
	s := q.params.Get(name)
	if s == "" {
		return def, nil
	}
	d, err := parseESDuration(s)
	if err != nil {
		return 0, esErr(400, "illegal_argument_exception", "failed to parse setting [%s] with value [%s] as a time value", name, s)
	}
	return d, nil
}

func parseESDuration(s string) (time.Duration, error) {
	if s == "-1" || s == "0" {
		return 0, nil
	}
	units := []struct {
		suf string
		d   time.Duration
	}{{"nanos", time.Nanosecond}, {"micros", time.Microsecond}, {"ms", time.Millisecond}, {"s", time.Second},
		{"m", time.Minute}, {"h", time.Hour}, {"d", 24 * time.Hour}}
	for _, u := range units {
		if strings.HasSuffix(s, u.suf) {
			var f float64
			if _, err := fmt.Sscan(strings.TrimSuffix(s, u.suf), &f); err != nil {
				return 0, err
			}
			return time.Duration(f * float64(u.d)), nil
		}
	}
	return 0, fmt.Errorf("no unit in %q", s)
}

// decodeBody parses a JSON body into v (an empty body leaves v alone).
func (q *esReq) decodeBody(v any) error {
	if len(bytes.TrimSpace(q.body)) == 0 {
		return nil
	}
	d := json.NewDecoder(bytes.NewReader(q.body))
	d.UseNumber()
	if err := d.Decode(v); err != nil {
		return parseErr(err)
	}
	return nil
}

func parseErr(err error) *esError {
	return esErr(400, "x_content_parse_exception", "failed to parse request body: %v", err)
}

// bodyMap parses a JSON object body (empty: an empty map).
func (q *esReq) bodyMap() (map[string]any, error) {
	m := map[string]any{}
	if err := q.decodeBody(&m); err != nil {
		return nil, err
	}
	if m == nil {
		m = map[string]any{}
	}
	return m, nil
}

// ---------------- responses ----------------

func (q *esReq) json(status int, v any) error {
	if q.r.Method == http.MethodHead {
		if q.os {
			q.w.Header().Set("Content-Type", osJSONContentType)
		} else {
			q.w.Header().Set("Content-Type", "application/json")
		}
		q.w.WriteHeader(status)
		return nil
	}
	if fp := q.params.Get("filter_path"); fp != "" {
		v = applyFilterPath(normalizeJSON(v), fp)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if q.boolParam("pretty", false) {
		enc.SetIndent("", "  ")
	}
	if err := enc.Encode(v); err != nil {
		return err
	}
	ct := esContentType(q.r.Header.Get("Accept"))
	if q.os {
		ct = osJSONContentType
	}
	q.w.Header().Set("Content-Type", ct)
	q.w.WriteHeader(status)
	_, err := q.w.Write(buf.Bytes())
	return err
}

func (q *esReq) ok(v any) error { return q.json(200, v) }

func (q *esReq) ack() error { return q.json(200, map[string]any{"acknowledged": true}) }

func (q *esReq) fail(err error) {
	e := toESError(err)
	if q.os {
		e = osError(e)
	}
	if e.Allow != "" {
		q.w.Header().Set("Allow", e.Allow)
	}
	if q.r.Method == http.MethodHead {
		q.w.WriteHeader(e.Status)
		return
	}
	q.json(e.Status, e.body())
}

// normalizeJSON turns structs into maps and arrays by a JSON round trip, so
// filter_path can walk them.
func normalizeJSON(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		return v
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var out any
	if d.Decode(&out) != nil {
		return v
	}
	return out
}

// ---------------- filter_path ----------------

// applyFilterPath keeps (or, with a leading -, drops) the parts of v named
// by a comma-separated list of dotted paths with * (one key) and ** (any
// depth) wildcards. Arrays are transparent; empty objects and array
// elements left by filtering are removed; nothing kept yields {}.
func applyFilterPath(v any, fp string) any {
	var inc, exc [][]string
	for _, p := range strings.Split(fp, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if strings.HasPrefix(p, "-") {
			exc = append(exc, strings.Split(p[1:], "."))
		} else {
			inc = append(inc, strings.Split(p, "."))
		}
	}
	out := v
	if len(inc) > 0 {
		out = fpInclude(v, inc)
	}
	if len(exc) > 0 && out != nil {
		out = fpExclude(out, exc)
	}
	if out == nil {
		return map[string]any{}
	}
	return out
}

func fpGlob(p, k string) bool { return esGlob(p, k) }

// esGlob matches k against p, where * matches any run of characters.
func esGlob(p, k string) bool {
	if !strings.Contains(p, "*") {
		return p == k
	}
	parts := strings.Split(p, "*")
	if !strings.HasPrefix(k, parts[0]) {
		return false
	}
	k = k[len(parts[0]):]
	for i := 1; i < len(parts)-1; i++ {
		j := strings.Index(k, parts[i])
		if j < 0 {
			return false
		}
		k = k[j+len(parts[i]):]
	}
	return strings.HasSuffix(k, parts[len(parts)-1])
}

// fpStep returns the patterns that apply to child k of a node matched by p.
// An empty pattern means "everything below matches".
func fpStep(p []string, k string) [][]string {
	if len(p) == 0 {
		return [][]string{{}}
	}
	if p[0] == "**" {
		if len(p) == 1 {
			return [][]string{{}}
		}
		out := [][]string{p}
		out = append(out, fpStep(p[1:], k)...)
		return out
	}
	if fpGlob(p[0], k) {
		return [][]string{p[1:]}
	}
	return nil
}

func fpInclude(v any, pats [][]string) any {
	for _, p := range pats {
		if len(p) == 0 {
			return v
		}
	}
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, c := range x {
			var sub [][]string
			for _, p := range pats {
				sub = append(sub, fpStep(p, k)...)
			}
			if len(sub) == 0 {
				continue
			}
			if slices.ContainsFunc(sub, func(p []string) bool { return len(p) == 0 }) {
				out[k] = c // selected whole, a null included (OpenSearch keeps it)
			} else if r := fpInclude(c, sub); r != nil {
				out[k] = r
			}
		}
		if len(out) == 0 {
			return nil
		}
		return out
	case []any:
		var out []any
		for _, c := range x {
			if r := fpInclude(c, pats); r != nil {
				out = append(out, r)
			}
		}
		if len(out) == 0 {
			return nil
		}
		return out
	}
	return nil
}

func fpExclude(v any, pats [][]string) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, c := range x {
			var sub [][]string
			drop := false
			for _, p := range pats {
				for _, s := range fpStep(p, k) {
					if len(s) == 0 {
						drop = true
					}
					sub = append(sub, s)
				}
			}
			if drop {
				continue
			}
			if len(sub) == 0 {
				out[k] = c
				continue
			}
			if r := fpExclude(c, sub); r != nil {
				out[k] = r
			}
		}
		if len(out) == 0 && len(x) > 0 {
			return nil
		}
		return out
	case []any:
		out := []any{}
		for _, c := range x {
			if r := fpExclude(c, pats); r != nil {
				out = append(out, r)
			}
		}
		return out
	}
	return v
}

// ---------------- misc ----------------

// esNodeID is the stable 22-character URL-safe id ES clients expect.
func esNodeID(id NodeID) string {
	h := sha256.Sum256([]byte("brief-node:" + id))
	return base64.RawURLEncoding.EncodeToString(h[:16])
}

func sortedStrings(m map[string]bool) []string {
	r := make([]string, 0, len(m))
	for k := range m {
		r = append(r, k)
	}
	sort.Strings(r)
	return r
}

// esContentType is the response type ES 9.5.0 sends for an Accept header
// (from the capture): the vendor type when asked for it, with the
// compatibility parameter only when Accept named no other type.
func esContentType(accept string) string {
	if !strings.Contains(accept, "vnd.elasticsearch+json") {
		return "application/json"
	}
	if strings.Contains(accept, ",") {
		return "application/vnd.elasticsearch+json"
	}
	return "application/vnd.elasticsearch+json;compatible-with=9"
}

// paramOrder is the parameter names of a query string, in the order the
// request gives them (url.Values, a map, has none).
func paramOrder(raw string) *insdict.Dict[string, struct{}] {
	d := insdict.NewDict[string, struct{}]()
	for raw != "" {
		var kv string
		kv, raw, _ = strings.Cut(raw, "&")
		k, _, _ := strings.Cut(kv, "=")
		if k, err := url.QueryUnescape(k); err == nil && k != "" {
			d.Put(k, struct{}{})
		}
	}
	return d
}

// unrecognizedParams is OpenSearch's error for the parameters of a query
// string a route does not take: every one, in the request's order (the
// same error for the same request), or nil.
func unrecognizedParams(raw string, known map[string]bool, path string) *esError {
	var bad []string
	for name := range paramOrder(raw).All() {
		if !known[name] {
			bad = append(bad, "["+name+"]")
		}
	}
	switch len(bad) {
	case 0:
		return nil
	case 1:
		return esErr(400, "illegal_argument_exception", "request [%s] contains unrecognized parameter: %s", path, bad[0])
	}
	return esErr(400, "illegal_argument_exception", "request [%s] contains unrecognized parameters: %s", path, strings.Join(bad, ", "))
}
