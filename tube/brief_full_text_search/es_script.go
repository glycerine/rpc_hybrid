package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Painless, by registry (DETAILED_DESIGN §20.7). Brief does not run
// Painless: it recognizes the scripts Kibana sends, by fingerprints of
// the normalized source, and runs a Go equivalent. Any other script is a
// 400 script_exception; the plugin that sent it degrades.

var reComment = regexp.MustCompile(`(?s)/\*.*?\*/|//[^\n]*`)
var reSpace = regexp.MustCompile(`\s+`)
var reFleetCutoff = regexp.MustCompile(`lastCheckinMillis > 0 && lastCheckinMillis < (\d+)L`)

func normalizePainless(src string) string {
	return strings.TrimSpace(reSpace.ReplaceAllString(reComment.ReplaceAllString(src, " "), " "))
}

type scriptSpec struct {
	source string
	params map[string]any
}

func parseScript(v any) (*scriptSpec, *esError) {
	switch x := v.(type) {
	case string:
		return &scriptSpec{source: normalizePainless(x), params: map[string]any{}}, nil
	case map[string]any:
		s := &scriptSpec{params: map[string]any{}}
		if src, ok := x["source"].(string); ok {
			s.source = src
		} else if src, ok := x["inline"].(string); ok {
			s.source = src
		} else if id, ok := x["id"].(string); ok {
			return nil, unsupportedScript("stored script [" + id + "]")
		}
		if lang, ok := x["lang"].(string); ok && lang != "painless" {
			return nil, unsupportedScript("lang [" + lang + "]")
		}
		s.source = normalizePainless(s.source)
		if p, ok := x["params"].(map[string]any); ok {
			s.params = p
		}
		return s, nil
	}
	return nil, esErr(400, "parsing_exception", "malformed script")
}

func unsupportedScript(what string) *esError {
	e := esErr(400, "script_exception", "compile error").with("lang", "painless").with("script", what)
	e.Cause = esErr(400, "illegal_argument_exception", "brief: unsupported painless script")
	return e
}

func (s *scriptSpec) has(frags ...string) bool {
	for _, f := range frags {
		if !strings.Contains(s.source, f) {
			return false
		}
	}
	return true
}

// ---------------- update scripts (ctx._source) ----------------

// runUpdateScript runs an update script on src (a copy it may modify).
// It returns the new source and ctx.op ("index", "noop"/"none", "delete").
// The registry (tier 1) is the fast path; the interpreter (tier 2,
// es_painless.go) runs what the registry does not know.
func runUpdateScript(script any, src map[string]any, cur *DocRec, creating bool) (map[string]any, string, *esError) {
	s, e := parseScript(script)
	if e != nil {
		return nil, "", e
	}
	op := "index"
	if creating {
		op = "create"
	}
	if !scriptRegistryOff.Load() {
		if out, op, ok, e := registryUpdateScript(s, src, op); ok {
			return out, op, e
		}
	}
	if out, op, ok := simpleAssignments(s, deepCopyMap(src)); ok {
		return out, op, nil
	}
	if out, op, ok, e := painlessUpdateScript(s, src, op); ok {
		return out, op, e
	}
	return nil, "", unsupportedScript(truncate(s.source, 200))
}

// scriptRegistryOff makes update scripts skip the registry, so tests
// can run OSD's scripts through the interpreter alone.
var scriptRegistryOff atomic.Bool

// OSD core's scripts [osd: saved_objects/service/lib/repository.ts:695-704,
// 744-753, 1626-1634], normalized (OPENSEARCH_DASH_SPEC §5).
var (
	osdDeleteByNamespaceFP = normalizePainless(`if (!ctx._source.containsKey('namespaces')) { ctx.op = "delete"; } else {
		ctx._source['namespaces'].removeAll(Collections.singleton(params['namespace']));
		if (ctx._source['namespaces'].empty) { ctx.op = "delete"; } }`)
	osdDeleteByWorkspaceFP = normalizePainless(`if (!ctx._source.containsKey('workspaces')) { ctx.op = "delete"; } else {
		ctx._source['workspaces'].removeAll(Collections.singleton(params['workspace']));
		if (ctx._source['workspaces'].empty) { ctx.op = "delete"; } }`)
	osdIncrementCounterFP = normalizePainless(`if (ctx._source[params.type][params.counterFieldName] == null) {
		ctx._source[params.type][params.counterFieldName] = params.count; }
		else { ctx._source[params.type][params.counterFieldName] += params.count; }
		ctx._source.updated_at = params.time;`)
)

// removeAllOrDelete is OSD's deleteByNamespace/deleteByWorkspace: drop
// every v from the list src[field]; delete the doc when the field is
// absent or the list ends up empty.
func removeAllOrDelete(src map[string]any, field string, v any) (map[string]any, string) {
	l, ok := src[field]
	if !ok {
		return src, "delete"
	}
	var keep []any
	for _, x := range asList(l) {
		if !plEqual(plNorm(x), plNorm(v)) {
			keep = append(keep, x)
		}
	}
	if len(keep) == 0 {
		return src, "delete"
	}
	src[field] = keep
	return src, "index"
}

// registryUpdateScript runs a script the registry recognizes; ok is false
// for any other.
func registryUpdateScript(s *scriptSpec, src map[string]any, op string) (_ map[string]any, _ string, ok bool, _ *esError) {
	p := s.params
	switch {
	// OSD: deleteByNamespace, deleteByWorkspace
	case s.source == osdDeleteByNamespaceFP:
		out, op := removeAllOrDelete(src, "namespaces", p["namespace"])
		return out, op, true, nil
	case s.source == osdDeleteByWorkspaceFP:
		out, op := removeAllOrDelete(src, "workspaces", p["workspace"])
		return out, op, true, nil

	// OSD: incrementCounter
	case s.source == osdIncrementCounterFP:
		obj, isMap := src[scalarString(p["type"])].(map[string]any)
		if !isMap {
			return nil, "", true, plRuntimeError(s.source, "cannot index null")
		}
		name := scalarString(p["counterFieldName"])
		if obj[name] == nil {
			obj[name] = plStore(plNorm(p["count"]))
		} else {
			a, b := plNorm(obj[name]), plNorm(p["count"])
			_, af := a.(float64)
			_, bf := b.(float64)
			if !af || !bf {
				return nil, "", true, plRuntimeError(s.source, "cannot add non-numbers")
			}
			obj[name] = jsonNum(plNum(a) + plNum(b))
		}
		src["updated_at"] = p["time"]
		return src, "index", true, nil

	// saved objects: increment counters
	case s.has("params.counterFieldNames", "params.counts"):
		typ := scalarString(p["type"])
		obj, _ := src[typ].(map[string]any)
		if obj == nil {
			obj = map[string]any{}
			src[typ] = obj
		}
		names, counts := asList(p["counterFieldNames"]), asList(p["counts"])
		for i, n := range names {
			if i >= len(counts) {
				break
			}
			name := scalarString(n)
			c, _ := strconv.ParseFloat(scalarString(counts[i]), 64)
			if old, ok := obj[name]; ok && old != nil {
				f, _ := strconv.ParseFloat(scalarString(old), 64)
				obj[name] = jsonNum(f + c)
			} else {
				obj[name] = jsonNum(c)
			}
		}
		if t, ok := p["time"]; ok {
			src["updated_at"] = t
		}
		return src, "index", true, nil

	// the lock manager: acquire or extend
	case s.has("Instant.parse(ctx._source.expiresAt)", "params.ttl"):
		now := time.Now()
		expired := true
		if exp, ok := src["expiresAt"].(string); ok {
			if t, ok := parseESDate(exp); ok {
				expired = t.Before(now)
			}
		}
		if op == "create" || expired || scalarString(src["token"]) == scalarString(p["token"]) {
			ttl, _ := strconv.ParseFloat(scalarString(p["ttl"]), 64)
			src["createdAt"] = javaInstant(now)
			src["expiresAt"] = javaInstant(now.Add(time.Duration(ttl) * time.Millisecond))
			src["metadata"] = p["metadata"]
			src["token"] = p["token"]
			return src, "index", true, nil
		}
		return src, "noop", true, nil

	// the lock manager: release
	case s.has("ctx._source.token == params.token", "ctx.op = 'delete'"):
		if scalarString(src["token"]) == scalarString(p["token"]) {
			return src, "delete", true, nil
		}
		return src, "noop", true, nil

	// saved objects: legacy URL aliases on space deletion
	case s.has("matchTargetNamespaceOp", "notMatchTargetNamespaceOp"):
		alias, _ := src["legacy-url-alias"].(map[string]any)
		target := ""
		if alias != nil {
			target = scalarString(alias["targetNamespace"])
		}
		for _, n := range asList(p["namespaces"]) {
			if scalarString(n) == target {
				return src, scalarString(p["matchTargetNamespaceOp"]), true, nil
			}
		}
		return src, scalarString(p["notMatchTargetNamespaceOp"]), true, nil

	// saved objects: remove_references_to
	case s.has("items_to_remove", "references"):
		refs, _ := src["references"].([]any)
		var keep []any
		for _, r := range refs {
			rm, _ := r.(map[string]any)
			if rm != nil && scalarString(rm["type"]) == scalarString(p["type"]) && scalarString(rm["id"]) == scalarString(p["id"]) {
				continue
			}
			keep = append(keep, r)
		}
		if keep == nil {
			keep = []any{}
		}
		if _, ok := src["references"]; ok {
			src["references"] = keep
		}
		return src, "index", true, nil

	// saved objects: delete_by_namespace
	case s.has("Collections.singleton(params['namespace'])"):
		ns, ok := src["namespaces"].([]any)
		if !ok {
			return src, "delete", true, nil
		}
		var keep []any
		for _, n := range ns {
			if scalarString(n) != scalarString(p["namespace"]) {
				keep = append(keep, n)
			}
		}
		if len(keep) == 0 {
			return src, "delete", true, nil
		}
		src["namespaces"] = keep
		return src, "index", true, nil
	}
	return nil, "", false, nil
}

// simpleAssignments runs scripts made only of
// "ctx._source.a.b = params.x;" / "ctx._source.remove('f');" /
// "ctx.op = 'noop';" statements.
func simpleAssignments(s *scriptSpec, src map[string]any) (map[string]any, string, bool) {
	op := "index"
	reAssign := regexp.MustCompile(`^ctx\._source((?:\.[A-Za-z_@][\w@]*|\['[^']+'\]|\["[^"]+"\])+)\s*=\s*(.+)$`)
	reRemove := regexp.MustCompile(`^ctx\._source\.remove\(\s*['"]([^'"]+)['"]\s*\)$`)
	reOp := regexp.MustCompile(`^ctx\.op\s*=\s*['"](\w+)['"]$`)
	for _, stmt := range strings.Split(s.source, ";") {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		if m := reOp.FindStringSubmatch(stmt); m != nil {
			op = m[1]
			continue
		}
		if m := reRemove.FindStringSubmatch(stmt); m != nil {
			delete(src, m[1])
			continue
		}
		m := reAssign.FindStringSubmatch(stmt)
		if m == nil {
			return nil, "", false
		}
		path := parsePainlessPath(m[1])
		val, ok := painlessValue(strings.TrimSpace(m[2]), s.params)
		if !ok {
			return nil, "", false
		}
		obj := src
		for _, k := range path[:len(path)-1] {
			sub, ok := obj[k].(map[string]any)
			if !ok {
				sub = map[string]any{}
				obj[k] = sub
			}
			obj = sub
		}
		obj[path[len(path)-1]] = val
	}
	return src, op, true
}

func parsePainlessPath(s string) []string {
	var out []string
	for s != "" {
		switch {
		case strings.HasPrefix(s, "."):
			s = s[1:]
			i := strings.IndexAny(s, ".[")
			if i < 0 {
				i = len(s)
			}
			out = append(out, s[:i])
			s = s[i:]
		case strings.HasPrefix(s, "['"), strings.HasPrefix(s, "[\""):
			q := s[1]
			j := strings.IndexByte(s[2:], q)
			out = append(out, s[2:2+j])
			s = s[2+j+2:]
		default:
			return out
		}
	}
	return out
}

func painlessValue(expr string, params map[string]any) (any, bool) {
	switch {
	case strings.HasPrefix(expr, "params."):
		return params[strings.TrimPrefix(expr, "params.")], true
	case strings.HasPrefix(expr, "params['") && strings.HasSuffix(expr, "']"):
		return params[expr[8:len(expr)-2]], true
	case expr == "null":
		return nil, true
	case expr == "true", expr == "false":
		return expr == "true", true
	case len(expr) >= 2 && (expr[0] == '\'' || expr[0] == '"') && expr[len(expr)-1] == expr[0]:
		return expr[1 : len(expr)-1], true
	}
	if f, err := strconv.ParseFloat(expr, 64); err == nil {
		return jsonNum(f), true
	}
	return nil, false
}

func jsonNum(f float64) json.Number {
	return json.Number(strconv.FormatFloat(f, 'f', -1, 64))
}

// javaInstant renders like java.time.Instant.toString().
func javaInstant(t time.Time) string {
	t = t.UTC()
	if t.Nanosecond()%int(time.Millisecond) == 0 {
		return t.Format("2006-01-02T15:04:05.000Z")
	}
	return t.Format(time.RFC3339Nano)
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// ---------------- doc-value scripts (sort, query, runtime fields) ----------------

// docScript evaluates a known doc-values script over d, returning its
// values (emit) or its return value.
type docScript func(e *esEnv, d *esDoc) []any

func compileDocScript(v any) (docScript, *esError) {
	s, err := parseScript(v)
	if err != nil {
		return nil, err
	}
	p := s.params
	first := func(e *esEnv, d *esDoc, f string) (any, bool) {
		vals := e.docValues(d, f)
		if len(vals) == 0 {
			return nil, false
		}
		return vals[0], true
	}
	switch {
	// task manager: claim sort by priority
	case s.has("doc['task.priority']", "params.priority_map"):
		pm, _ := p["priority_map"].(map[string]any)
		return func(e *esEnv, d *esDoc) []any {
			if v, ok := first(e, d, "task.priority"); ok {
				return []any{v}
			}
			tt, _ := first(e, d, "task.taskType")
			if x, ok := pm[scalarString(tt)]; ok {
				f, _ := strconv.ParseFloat(scalarString(x), 64)
				return []any{f}
			}
			return []any{50.0}
		}, nil
	// task manager: retryAt else runAt
	case s.has("doc['task.retryAt']", "doc['task.runAt']", "toEpochMilli") && !s.has("emit("):
		return func(e *esEnv, d *esDoc) []any {
			if v, ok := first(e, d, "task.retryAt"); ok {
				return []any{v}
			}
			if v, ok := first(e, d, "task.runAt"); ok {
				return []any{v}
			}
			return []any{nil}
		}, nil
	// task manager: overdue seconds (runtime field)
	case s.has("doc['task.status']", "taskStatus.value == 'idle'", "emit("):
		return func(e *esEnv, d *esDoc) []any {
			st, ok := first(e, d, "task.status")
			if !ok {
				return []any{0.0}
			}
			now := float64(time.Now().UnixMilli())
			if scalarString(st) == "idle" {
				r, _ := first(e, d, "task.runAt")
				f, _ := r.(float64)
				return []any{float64(int64((now - f) / 1000))}
			}
			if r, ok := first(e, d, "task.retryAt"); ok {
				f, _ := r.(float64)
				return []any{float64(int64((now - f) / 1000))}
			}
			return []any{0.0}
		}, nil
	// fleet: status changed
	case s.has("doc['last_known_status']", "doc['status']", "emit("):
		return func(e *esEnv, d *esDoc) []any {
			a, okA := first(e, d, "last_known_status")
			b, okB := first(e, d, "status")
			return []any{!okA || !okB || scalarString(a) != scalarString(b)}
		}, nil
	// alerting: muteAll
	case s.has("doc['alert.muteAll'].value == true", "emit("):
		return func(e *esEnv, d *esDoc) []any {
			v, _ := first(e, d, "alert.muteAll")
			if v == true {
				return []any{1.0}
			}
			return []any{0.0}
		}, nil
	// fleet: agent status (the offline cutoff is a literal in the source)
	case s.has("long lastCheckinMillis = doc.containsKey('last_checkin')", "emit('unenrolled');", "emit('online');"):
		m := reFleetCutoff.FindStringSubmatch(s.source)
		if m == nil {
			break
		}
		cutoff, _ := strconv.ParseFloat(m[1], 64)
		return func(e *esEnv, d *esDoc) []any {
			mapped := func(f string) bool { return e.fields[f] != nil || e.runtime[f] != nil }
			has := func(f string) bool { return len(e.docValues(d, f)) > 0 }
			str := func(f string) string { v, _ := first(e, d, f); return strings.ToLower(scalarString(v)) }
			millis := func(f string) float64 { v, _ := first(e, d, f); x, _ := v.(float64); return x }
			last := -1.0
			if mapped("last_checkin") && has("last_checkin") {
				last = millis("last_checkin")
			} else if has("enrolled_at") {
				last = millis("enrolled_at")
			}
			reason := ""
			if mapped("audit_unenrolled_reason") && has("audit_unenrolled_reason") {
				v, _ := first(e, d, "audit_unenrolled_reason")
				reason = scalarString(v)
			}
			active, _ := first(e, d, "active")
			cs := str("last_checkin_status")
			var st string
			switch {
			case !mapped("active") || (has("active") && active == false):
				st = "unenrolled"
			case reason == "uninstall":
				st = "uninstalled"
			case reason == "orphaned":
				st = "orphaned"
			case last > 0 && last < cutoff:
				st = "offline"
			case has("last_checkin_status") && cs == "disconnected":
				st = "offline"
			case !has("policy_revision_idx") || (has("upgrade_started_at") && !has("upgraded_at")):
				st = "updating"
			case !has("last_checkin"):
				st = "enrolling"
			case has("unenrollment_started_at"):
				st = "unenrolling"
			case has("last_checkin_status") && cs == "error":
				st = "error"
			case has("last_checkin_status") && cs == "degraded":
				st = "degraded"
			default:
				st = "online"
			}
			return []any{st}
		}, nil
	// alerting telemetry: action policies (params._source runtime fields)
	case s.has("def ap = params._source['alerting_action_policy'];", "emit("):
		policy := func(d *esDoc) map[string]any {
			ap, _ := d.src["alerting_action_policy"].(map[string]any)
			return ap
		}
		switch {
		case s.has("def destinations = ap['destinations'];", "emit(dest['id']);"):
			return func(e *esEnv, d *esDoc) []any {
				var out []any
				for _, dest := range asList(policy(d)["destinations"]) {
					if m, ok := dest.(map[string]any); ok && m["id"] != nil {
						out = append(out, m["id"])
					}
				}
				return out
			}, nil
		case s.has("def groupBy = ap['groupBy'];", "emit((long) groupBy.size());"):
			return func(e *esEnv, d *esDoc) []any {
				ap := policy(d)
				if ap == nil || ap["groupBy"] == nil {
					return nil
				}
				return []any{float64(len(asList(ap["groupBy"])))}
			}, nil
		case s.has("emit(ap['matcher'] != null);", "emit(false);"):
			return func(e *esEnv, d *esDoc) []any {
				ap := policy(d)
				return []any{ap != nil && ap["matcher"] != nil}
			}, nil
		case s.has("def throttle = ap['throttle'];", "def interval = throttle['interval'];", "emit(interval);"):
			return func(e *esEnv, d *esDoc) []any {
				th, _ := policy(d)["throttle"].(map[string]any)
				if th == nil || th["interval"] == nil {
					return nil
				}
				return []any{th["interval"]}
			}, nil
		}
	// alerting: rule list non-empty / tag present (params._source)
	case s.has("params._source['alert']", "emit("):
		return func(e *esEnv, d *esDoc) []any {
			rule, _ := d.src["alert"].(map[string]any)
			if rule == nil {
				return nil
			}
			check := func(field string) []any {
				l, ok := rule[field].([]any)
				if !ok {
					if m, ok := rule[field].(map[string]any); ok {
						if len(m) > 0 {
							return []any{1.0}
						}
						return []any{0.0}
					}
					return nil
				}
				if len(l) > 0 {
					return []any{1.0}
				}
				return []any{0.0}
			}
			switch {
			case s.has("tag == 'Elastic Agent'"):
				for _, t := range asList(rule["tags"]) {
					if t == "Elastic Agent" {
						return []any{1.0}
					}
				}
				return []any{0.0}
			case s.has("rule.tags.size()"):
				return check("tags")
			case s.has("rule.snoozeSchedule"):
				return check("snoozeSchedule")
			case s.has("rule.mutedInstanceIds"):
				return check("mutedInstanceIds")
			}
			return nil
		}, nil
	}
	// a single expression (arithmetic, doc values, date getters: OSD's
	// scripted fields) runs on the expression evaluator (os_aggs_script.go)
	if f, err := aggDocScript(v); err == nil {
		return f, nil
	}
	// otherwise, the interpreted subset (es_painless.go)
	if body, err := compilePainless(s.source); err == nil {
		return painlessDocScript(body, p), nil
	}
	return nil, unsupportedScript(truncate(s.source, 200))
}

// scriptSortValue is the _script sort value of d.
func (e *esEnv) scriptSortValue(k esSortKey, d *esDoc) any {
	f, err := compileDocScript(k.script)
	if err != nil {
		return nil
	}
	vals := f(e, d)
	if len(vals) == 0 {
		return nil
	}
	v := normSortVal(vals[0])
	if k.scriptType == "string" {
		return scalarString(v)
	}
	return v
}

// scriptQuery is the "script" query: a known boolean doc script.
func scriptQuery(m map[string]any) (esQuery, error) {
	f, err := compileDocScript(m["script"])
	if err != nil {
		return nil, err
	}
	return qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		for _, v := range f(e, d) {
			if v == true || v == 1.0 {
				return true, 1
			}
		}
		return false, 0
	}), nil
}

// runtimeFields compiles runtime_mappings: a field with a known script,
// or a field with no script (read from _source).
func runtimeFields(rm map[string]any) (map[string]*esField, map[string]docScript, error) {
	fields := map[string]*esField{}
	scripts := map[string]docScript{}
	for name, v := range rm {
		m, _ := v.(map[string]any)
		typ, _ := m["type"].(string)
		f := &esField{Path: name, Type: typ, Index: true, Raw: map[string]any{"type": typ}}
		if typ == "keyword" {
			f.Raw["__runtime_source"] = name
		}
		fields[name] = f
		if sc, ok := m["script"]; ok {
			fn, err := compileDocScript(sc)
			if err != nil {
				return nil, nil, err
			}
			scripts[name] = fn
		}
	}
	return fields, scripts, nil
}

// shardFailures is a failure of every shard of a search (a script's, or
// from + size past the result window), as OpenSearch reports it: e is
// each shard's reason, the root cause (without its caused_by) and the
// cause, under search_phase_execution_exception "all shards failed",
// grouped one failed shard per index. nest: the cause has e again as
// its own cause (OpenSearch's form for the result window).
func (a *esAPI) shardFailures(e *esError, indices []string, nest bool) *esError {
	root := map[string]any{"type": e.Type, "reason": e.Reason}
	for k, v := range e.Extra {
		root[k] = v
	}
	var failed []any
	for _, ix := range indices {
		failed = append(failed, map[string]any{"shard": 0, "index": ix, "node": esNodeID(a.n.ID()), "reason": e.object()})
	}
	out := esErr(e.Status, "search_phase_execution_exception", "all shards failed").
		with("phase", "query").with("grouped", true).with("failed_shards", failed)
	out.Cause = e
	if nest {
		c, in := *e, *e
		c.Cause = &in
		out.Cause = &c
	}
	out.RootCause = []any{root}
	return out
}
