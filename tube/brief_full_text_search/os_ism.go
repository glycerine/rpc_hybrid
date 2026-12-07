package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Index State Management: the server API of OpenSearch's index-management
// plugin that OSD's Index Management app uses (OPENSEARCH_DASH_SPEC §6,
// candidate 1). Policies, managed indices and their metadata are documents
// of the hidden .opendistro-ism-config index, as in the real plugin, so
// _seq_no/_primary_term give the same optimistic concurrency. This file:
// routes, policy parsing and validation, storage, the managed-index APIs.
// os_ism_run.go: the runner that moves managed indices through their
// states, and explain.

const (
	ismConfigIndex  = ".opendistro-ism-config"
	ismSchemaStored = 31 // the config index schema version a stored policy reports
	ismPageSize     = 20 // the plugin's DEFAULT_PAGINATION_SIZE
)

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) { a.ismRoutes() })
}

func (a *esAPI) ismRoutes() {
	const listParams = "from size sortField sortOrder queryString"
	const explainParams = listParams + " show_policy validate_action local expand_wildcards"
	for _, base := range []string{"/_plugins/_ism", "/_opendistro/_ism"} {
		a.route("PUT", base+"/policies/{policyID}", "if_seq_no if_primary_term refresh", a.ismPutPolicy)
		a.route("GET", base+"/policies/{policyID}", "", a.ismGetPolicy)
		a.route("GET", base+"/policies", listParams, a.ismListPolicies)
		a.route("DELETE", base+"/policies/{policyID}", "refresh", a.ismDeletePolicy)
		a.route("POST", base+"/add/{target}", "index_type", a.ismAdd)
		a.route("POST", base+"/remove/{target}", "index_type", a.ismRemove)
		a.route("POST", base+"/change_policy/{target}", "index_type", a.ismChangePolicy)
		a.route("POST", base+"/retry/{target}", "", a.ismRetry)
		a.route("GET", base+"/explain", explainParams, a.ismExplain)
		a.route("GET", base+"/explain/{target}", explainParams, a.ismExplain)
	}
	ismStartRunner(a)
}

// ---------------- ordered JSON ----------------

// ismObj is a JSON object that keeps its key order, so policies and
// explain output read in the plugin's field order.
type ismObj []ismKV

type ismKV struct {
	k string
	v any
}

func (o ismObj) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, kv := range o {
		if i > 0 {
			b.WriteByte(',')
		}
		k, _ := json.Marshal(kv.k)
		b.Write(k)
		b.WriteByte(':')
		v, err := json.Marshal(kv.v)
		if err != nil {
			return nil, err
		}
		b.Write(v)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// ismOrder renders m with the keys of first (those present) in that order,
// then the rest sorted.
func ismOrder(m map[string]any, first ...string) ismObj {
	out := ismObj{}
	seen := map[string]bool{}
	for _, k := range first {
		if v, ok := m[k]; ok {
			out = append(out, ismKV{k, v})
			seen[k] = true
		}
	}
	for _, k := range sortedKeysS(m) {
		if !seen[k] {
			out = append(out, ismKV{k, m[k]})
		}
	}
	return out
}

// ismActionFieldOrder is each action config's field order in the plugin's
// output.
var ismActionFieldOrder = map[string][]string{
	"rollover":                {"min_size", "min_doc_count", "min_index_age", "min_primary_shard_size", "copy_alias"},
	"allocation":              {"require", "include", "exclude", "wait_for"},
	"shrink":                  {"num_new_shards", "max_shard_size", "percentage_of_source_shards", "target_index_name_template", "aliases", "switch_aliases", "force_unsafe"},
	"snapshot":                {"repository", "snapshot"},
	"notification":            {"destination", "channel", "message_template"},
	"convert_index_to_remote": {"repository", "snapshot", "include_aliases", "ignore_index_settings", "delete_original_index"},
}

// ismRenderPolicy is a stored policy in the plugin's field order.
func ismRenderPolicy(p map[string]any) ismObj {
	cp := cloneMap(p)
	states := []any{}
	for _, s := range ismList(p["states"]) {
		sm, _ := s.(map[string]any)
		if sm == nil {
			continue
		}
		sc := cloneMap(sm)
		acts := []any{}
		for _, x := range ismList(sm["actions"]) {
			am, _ := x.(map[string]any)
			if am == nil {
				continue
			}
			ac := cloneMap(am)
			typ := ismActionType(am)
			if r, ok := am["retry"].(map[string]any); ok {
				ac["retry"] = ismOrder(r, "count", "backoff", "delay")
			}
			if cfg, ok := am[typ].(map[string]any); ok {
				if mt, ok := cfg["message_template"].(map[string]any); ok {
					cfg = cloneMap(cfg)
					cfg["message_template"] = ismOrder(mt, "source", "lang")
				}
				ac[typ] = ismOrder(cfg, ismActionFieldOrder[typ]...)
			}
			acts = append(acts, ismOrder(ac, "timeout", "retry"))
		}
		sc["actions"] = acts
		trs := []any{}
		for _, x := range ismList(sm["transitions"]) {
			if tm, ok := x.(map[string]any); ok {
				trs = append(trs, ismOrder(tm, "state_name", "conditions"))
			}
		}
		sc["transitions"] = trs
		states = append(states, ismOrder(sc, "name", "actions", "transitions"))
	}
	cp["states"] = states
	if l, ok := p["ism_template"].([]any); ok {
		var ts []any
		for _, x := range l {
			if tm, ok := x.(map[string]any); ok {
				ts = append(ts, ismOrder(tm, "index_patterns", "priority", "last_updated_time"))
			}
		}
		cp["ism_template"] = ts
	}
	if en, ok := p["error_notification"].(map[string]any); ok {
		en = cloneMap(en)
		if mt, ok := en["message_template"].(map[string]any); ok {
			en["message_template"] = ismOrder(mt, "source", "lang")
		}
		cp["error_notification"] = ismOrder(en, "destination", "channel", "message_template")
	}
	return ismOrder(cp, "policy_id", "description", "last_updated_time", "schema_version", "error_notification",
		"default_state", "states", "ism_template", "user")
}

func cloneMap(m map[string]any) map[string]any {
	c := make(map[string]any, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

// ---------------- policy parsing and validation ----------------

func ismBad(format string, args ...any) *esError {
	return esErr(400, "illegal_argument_exception", format, args...)
}

func ismParseErr(want, found string) *esError {
	return esErr(400, "parsing_exception", "Failed to parse object: expecting token of type [%s] but found [%s]", want, found)
}

// ismKnownActions are the action types the plugin parses. Brief runs some
// (ismStepAction); the rest are stored and fail when reached.
var ismKnownActions = map[string]bool{
	"rollover": true, "delete": true, "read_only": true, "read_write": true, "replica_count": true,
	"index_priority": true, "alias": true, "open": true, "close": true, "snapshot": true, "shrink": true,
	"force_merge": true, "allocation": true, "notification": true, "rollup": true, "transform": true,
	"convert_index_to_remote": true, "stop_replication": true,
}

// ismActionType is the type key of an action object (not timeout/retry).
func ismActionType(am map[string]any) string {
	for _, k := range sortedKeysS(am) {
		if k != "timeout" && k != "retry" {
			return k
		}
	}
	return ""
}

func ismTimeValue(field string, v any) *esError {
	s := scalarString(v)
	if _, err := parseESDuration(s); err != nil || s == "" {
		return ismBad("failed to parse setting [%s] with value [%s] as a time value: unit is missing or unrecognized", field, s)
	}
	return nil
}

var ismSizeRe = regexp.MustCompile(`^(?i)\d+(\.\d+)?(b|kb|mb|gb|tb|pb)$`)

func ismSizeValue(field string, v any) *esError {
	s := scalarString(v)
	if !ismSizeRe.MatchString(s) {
		return esErr(400, "parse_exception", "failed to parse setting [%s] with value [%s] as a size in bytes: unit is missing or unrecognized", field, s)
	}
	return nil
}

// ismParseBytes turns "10gb" into bytes (validated by ismSizeValue).
func ismParseBytes(s string) int64 {
	s = strings.ToLower(s)
	units := []struct {
		suf string
		m   float64
	}{{"kb", 1 << 10}, {"mb", 1 << 20}, {"gb", 1 << 30}, {"tb", 1 << 40}, {"pb", 1 << 50}, {"b", 1}}
	for _, u := range units {
		if strings.HasSuffix(s, u.suf) {
			f, _ := strconv.ParseFloat(strings.TrimSuffix(s, u.suf), 64)
			return int64(f * u.m)
		}
	}
	return 0
}

func ismLong(v any, typ string) (int64, *esError) {
	s := scalarString(v)
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, esErr(400, typ, "For input string: \"%s\"", s)
	}
	return n, nil
}

func ismNum(n int64) json.Number { return json.Number(strconv.FormatInt(n, 10)) }

// ismParsePolicy parses and validates a PUT body as the plugin does, and
// returns the policy with its defaults filled in.
func ismParsePolicy(id string, body []byte, now int64) (map[string]any, *esError) {
	trim := bytes.TrimSpace(body)
	if len(trim) == 0 {
		return nil, ismBad("request body is required")
	}
	var top any
	if err := decodeJSONNumber(trim, &top); err != nil {
		return nil, esErr(400, "json_parse_exception", "%v", err)
	}
	tm, ok := top.(map[string]any)
	if !ok {
		return nil, ismParseErr("START_OBJECT", "VALUE_STRING")
	}
	if len(tm) == 0 {
		return nil, ismParseErr("FIELD_NAME", "END_OBJECT")
	}
	raw, ok := tm["policy"]
	if !ok {
		return nil, ismParseErr("START_OBJECT", "VALUE_STRING")
	}
	in, ok := raw.(map[string]any)
	if !ok {
		return nil, ismParseErr("START_OBJECT", "VALUE_STRING")
	}
	if len(tm) > 1 {
		return nil, ismParseErr("END_OBJECT", "FIELD_NAME")
	}
	for k := range in {
		switch k {
		case "policy_id", "description", "last_updated_time", "schema_version", "error_notification",
			"default_state", "states", "ism_template", "user":
		default:
			return nil, ismBad("Invalid field: [%s] found in Policy.", k)
		}
	}
	p := map[string]any{"policy_id": id, "last_updated_time": now, "schema_version": ismNum(1),
		"error_notification": nil, "ism_template": nil}
	if v, ok := in["schema_version"]; ok && v != nil {
		n, e := ismLong(v, "number_format_exception")
		if e != nil {
			return nil, e
		}
		p["schema_version"] = ismNum(n)
	}
	if en, ok := in["error_notification"].(map[string]any); ok {
		en = cloneMap(en)
		if mt, ok := en["message_template"].(map[string]any); ok {
			mt = cloneMap(mt)
			if mt["lang"] == nil {
				mt["lang"] = "mustache"
			}
			en["message_template"] = mt
		}
		p["error_notification"] = en
	}
	desc, ok := in["description"].(string)
	if !ok {
		return nil, ismBad("description is null")
	}
	p["description"] = desc
	def, ok := in["default_state"].(string)
	if !ok {
		return nil, ismBad("default_state is null")
	}
	p["default_state"] = def
	var states []any
	for _, s := range ismList(in["states"]) {
		sm, ok := s.(map[string]any)
		if !ok {
			return nil, ismParseErr("START_OBJECT", "VALUE_STRING")
		}
		st, e := ismParseState(sm)
		if e != nil {
			return nil, e
		}
		states = append(states, st)
	}
	if t, ok := in["ism_template"]; ok && t != nil {
		list := ismList(t)
		if m, ok := t.(map[string]any); ok {
			list = []any{m}
		}
		var out []any
		for _, it := range list {
			im, _ := it.(map[string]any)
			pats := ismList(im["index_patterns"])
			if len(pats) == 0 {
				return nil, ismBad("Requires at least one index pattern")
			}
			for k := range im {
				switch k {
				case "index_patterns", "priority", "last_updated_time":
				default:
					return nil, ismBad("Invalid field: [%s] found in ISMTemplate.", k)
				}
			}
			prio := ismNum(0)
			if v, ok := im["priority"]; ok && v != nil {
				n, e := ismLong(v, "number_format_exception")
				if e != nil {
					return nil, e
				}
				prio = ismNum(n)
			}
			out = append(out, map[string]any{"index_patterns": pats, "priority": prio, "last_updated_time": now})
		}
		if out != nil {
			p["ism_template"] = out
		}
	}
	// the Policy init checks
	if len(states) == 0 {
		return nil, ismBad("Policy must contain at least one State")
	}
	names := map[string]bool{}
	for _, s := range states {
		names[s.(map[string]any)["name"].(string)] = true
	}
	if !names[def] {
		return nil, ismBad("Policy must have a valid default state")
	}
	if len(names) != len(states) {
		return nil, ismBad("Policy cannot have duplicate state names")
	}
	for _, s := range states {
		sm := s.(map[string]any)
		for _, t := range sm["transitions"].([]any) {
			to := t.(map[string]any)["state_name"].(string)
			if !names[to] {
				return nil, ismBad("Policy contains a transition in state=%s pointing to a nonexistent state=%s", sm["name"], to)
			}
		}
	}
	p["states"] = states
	return p, nil
}

func ismParseState(sm map[string]any) (map[string]any, *esError) {
	for k := range sm {
		switch k {
		case "name", "actions", "transitions":
		default:
			return nil, ismBad("Invalid field: [%s] found in State.", k)
		}
	}
	name, ok := sm["name"].(string)
	if !ok {
		return nil, ismBad("State name is null")
	}
	acts := []any{}
	for _, x := range ismList(sm["actions"]) {
		am, _ := x.(map[string]any)
		a, e := ismParseAction(am)
		if e != nil {
			return nil, e
		}
		acts = append(acts, a)
	}
	trs := []any{}
	for _, x := range ismList(sm["transitions"]) {
		tm, _ := x.(map[string]any)
		t, e := ismParseTransition(tm)
		if e != nil {
			return nil, e
		}
		trs = append(trs, t)
	}
	return map[string]any{"name": name, "actions": acts, "transitions": trs}, nil
}

func ismDefaultRetry() map[string]any {
	return map[string]any{"count": ismNum(3), "backoff": "exponential", "delay": "1m"}
}

func ismParseAction(am map[string]any) (map[string]any, *esError) {
	out := map[string]any{"retry": ismDefaultRetry()}
	typ := ""
	for _, k := range sortedKeysS(am) {
		v := am[k]
		switch k {
		case "timeout":
			if e := ismTimeValue("timeout", v); e != nil {
				return nil, e
			}
			out["timeout"] = scalarString(v)
		case "retry":
			rm, _ := v.(map[string]any)
			r := ismDefaultRetry()
			if c, ok := rm["count"]; ok {
				n, e := ismLong(c, "illegal_argument_exception")
				if e != nil {
					return nil, e
				}
				r["count"] = ismNum(n)
			}
			if b, ok := rm["backoff"]; ok {
				bs := strings.ToLower(scalarString(b))
				switch bs {
				case "exponential", "constant", "linear":
					r["backoff"] = bs
				default:
					return nil, ismBad("No enum constant org.opensearch.indexmanagement.spi.indexstatemanagement.model.ActionRetry.Backoff.%s", strings.ToUpper(bs))
				}
			}
			if d, ok := rm["delay"]; ok {
				if e := ismTimeValue("delay", d); e != nil {
					return nil, e
				}
				r["delay"] = scalarString(d)
			}
			out["retry"] = r
		default:
			if !ismKnownActions[k] {
				return nil, ismBad("Invalid field: [%s] found in Actions.", k)
			}
			typ = k
		}
	}
	if typ == "" {
		return nil, ismBad("Action inside state is null")
	}
	cfg, e := ismParseActionConfig(typ, am[typ])
	if e != nil {
		return nil, e
	}
	out[typ] = cfg
	return out, nil
}

func ismParseActionConfig(typ string, v any) (map[string]any, *esError) {
	cm, ok := v.(map[string]any)
	if !ok {
		return nil, ismParseErr("START_OBJECT", "VALUE_STRING")
	}
	cfg := cloneMap(cm)
	switch typ {
	case "delete", "read_only", "read_write", "open", "close", "stop_replication":
		if len(cm) > 0 {
			return nil, ismParseErr("END_OBJECT", "FIELD_NAME")
		}
	case "rollover":
		for k, x := range cm {
			switch k {
			case "min_size", "min_primary_shard_size":
				if e := ismSizeValue(k, x); e != nil {
					return nil, e
				}
			case "min_index_age":
				if e := ismTimeValue(k, x); e != nil {
					return nil, e
				}
			case "min_doc_count":
				n, e := ismLong(x, "illegal_argument_exception")
				if e != nil {
					return nil, e
				}
				cfg[k] = ismNum(n)
			case "copy_alias":
			default:
				return nil, ismBad("Invalid field: [%s] found in RolloverAction.", k)
			}
		}
		if _, ok := cfg["copy_alias"]; !ok {
			cfg["copy_alias"] = false
		}
	case "replica_count":
		x, ok := cm["number_of_replicas"]
		if !ok {
			return nil, ismBad("number_of_replicas is null")
		}
		if _, e := ismLong(x, "illegal_argument_exception"); e != nil {
			return nil, e
		}
	case "index_priority":
		x, ok := cm["priority"]
		if !ok {
			return nil, ismBad("priority is null")
		}
		if _, e := ismLong(x, "illegal_argument_exception"); e != nil {
			return nil, e
		}
	case "alias":
		acts := ismList(cm["actions"])
		if len(acts) == 0 {
			return nil, ismBad("At least one alias action needs to be specified.")
		}
		var out []any
		for _, x := range acts {
			xm, _ := x.(map[string]any)
			for _, kind := range sortedKeysS(xm) {
				if kind != "add" && kind != "remove" {
					return nil, esErr(400, "x_content_parse_exception", "[alias_action] unknown field [%s]", kind)
				}
				bm, _ := xm[kind].(map[string]any)
				if bm["index"] != nil || bm["indices"] != nil {
					return nil, ismBad("Alias action can only work on its applied index so don't accept index/indices parameter.")
				}
				m := map[string]any{}
				var aliases []any
				for k, val := range bm {
					switch k {
					case "alias":
						aliases = append(aliases, val)
					case "aliases":
						aliases = append(aliases, ismList(val)...)
					default:
						m[k] = val
					}
				}
				if len(aliases) == 0 {
					return nil, ismBad("At least one alias needs to be specified.")
				}
				m["aliases"] = aliases
				out = append(out, map[string]any{kind: m})
			}
		}
		cfg["actions"] = out
	case "snapshot":
		if cm["repository"] == nil {
			return nil, ismBad("SnapshotAction repository must be specified")
		}
		if cm["snapshot"] == nil {
			return nil, ismBad("SnapshotAction snapshot must be specified")
		}
	case "shrink":
		n := 0
		for _, k := range []string{"num_new_shards", "max_shard_size", "percentage_of_source_shards"} {
			if cm[k] != nil {
				n++
			}
		}
		if n != 1 {
			return nil, ismBad("Exactly one option specifying the number of shards to shrink to must be used.")
		}
		if _, ok := cfg["switch_aliases"]; !ok {
			cfg["switch_aliases"] = false
		}
	case "allocation":
		for _, k := range []string{"require", "include", "exclude"} {
			if _, ok := cfg[k]; !ok {
				cfg[k] = map[string]any{}
			}
		}
		if _, ok := cfg["wait_for"]; !ok {
			cfg["wait_for"] = false
		}
	case "notification":
		if mt, ok := cfg["message_template"].(map[string]any); ok {
			mt = cloneMap(mt)
			if mt["lang"] == nil {
				mt["lang"] = "mustache"
			}
			cfg["message_template"] = mt
		}
	case "convert_index_to_remote":
		for k, d := range map[string]any{"include_aliases": false, "ignore_index_settings": "", "delete_original_index": false} {
			if _, ok := cfg[k]; !ok {
				cfg[k] = d
			}
		}
	}
	return cfg, nil
}

var ismConditionKeys = map[string]bool{"min_index_age": true, "min_doc_count": true, "min_size": true, "min_rollover_age": true, "cron": true}

func ismParseTransition(tm map[string]any) (map[string]any, *esError) {
	out := map[string]any{}
	for k := range tm {
		if k != "state_name" && k != "conditions" {
			return nil, ismBad("Invalid field: [%s] found in Transition.", k)
		}
	}
	to, ok := tm["state_name"].(string)
	if !ok {
		return nil, ismBad("Transition state name is null")
	}
	out["state_name"] = to
	if c, ok := tm["conditions"]; ok && c != nil {
		cm, _ := c.(map[string]any)
		for k, v := range cm {
			if !ismConditionKeys[k] {
				return nil, ismBad("Invalid field: [%s] found in Conditions.", k)
			}
			switch k {
			case "min_index_age", "min_rollover_age":
				if e := ismTimeValue(k, v); e != nil {
					return nil, e
				}
			case "min_size":
				if e := ismSizeValue(k, v); e != nil {
					return nil, e
				}
			case "min_doc_count":
				if _, e := ismLong(v, "illegal_argument_exception"); e != nil {
					return nil, e
				}
			case "cron":
				outer, _ := v.(map[string]any)
				inner, _ := outer["cron"].(map[string]any)
				if _, err := ismParseCron(scalarString(inner["expression"])); err != nil {
					return nil, ismBad("%v", err)
				}
			}
		}
		if len(cm) > 1 {
			return nil, ismBad("Cannot provide more than one Transition condition")
		}
		out["conditions"] = cloneMap(cm)
	}
	return out, nil
}

// ---------------- storage in .opendistro-ism-config ----------------

func ismMetaID(uuid string) string { return uuid + "#metadata" }

// ismEnsureConfig creates the hidden config index if it is missing.
func (a *esAPI) ismEnsureConfig(ctx context.Context) error {
	if a.n.curView().catalog[ismConfigIndex] != nil {
		return nil
	}
	kw := map[string]any{"type": "keyword"}
	text := map[string]any{"type": "text", "fields": map[string]any{"keyword": map[string]any{"type": "keyword", "ignore_above": 256}}}
	date := map[string]any{"type": "date", "format": "strict_date_time||epoch_millis"}
	def := &esIndexDef{
		Settings: map[string]string{"index.hidden": "true", "index.number_of_shards": "1", "index.number_of_replicas": "1"},
		Mappings: map[string]any{"dynamic": "false", "_meta": map[string]any{"schema_version": ismSchemaStored},
			"properties": map[string]any{
				"policy": map[string]any{"properties": map[string]any{
					"policy_id": text, "description": text, "last_updated_time": date}},
				"managed_index": map[string]any{"properties": map[string]any{
					"name": text, "index": kw, "index_uuid": kw, "policy_id": kw, "enabled": map[string]any{"type": "boolean"}}},
				"managed_index_metadata": map[string]any{"properties": map[string]any{
					"index": text, "index_uuid": kw, "policy_id": kw}},
			}},
	}
	err := a.createIndex(ctx, ismConfigIndex, def, nil)
	var ee *esError
	if errors.As(err, &ee) && ee.Type == "resource_already_exists_exception" {
		return nil
	}
	return err
}

func (a *esAPI) ismConfigUUID() string {
	if m := a.n.curView().catalog[ismConfigIndex]; m != nil {
		return m.UUID
	}
	return "_na_"
}

// ismGet reads a config doc: nil when it or the index is missing.
func (a *esAPI) ismGet(ctx context.Context, id string) (*DocRec, map[string]any, error) {
	d, err := a.n.Get(ctx, ismConfigIndex, id)
	if errors.Is(err, ErrNotFound) {
		return nil, nil, nil
	}
	if err != nil || d == nil {
		return nil, nil, err
	}
	var m map[string]any
	if err := decodeJSONNumber(d.Source, &m); err != nil {
		return nil, nil, err
	}
	return d, m, nil
}

// ismWrite writes a config doc; op is OpIndex or OpCreate, ifSeq is a
// Brief sequence number (briefSeq of the ES one).
func (a *esAPI) ismWrite(ctx context.Context, op, id string, src map[string]any, ifSeq *uint64, ifTerm *int64) (*esWriteItem, error) {
	if err := a.ismEnsureConfig(ctx); err != nil {
		return nil, err
	}
	src, _ = normalizeJSON(src).(map[string]any)
	it := &esWriteItem{op: op, target: ismConfigIndex, id: id, source: src, ifSeq: ifSeq, ifTerm: ifTerm}
	if err := a.writeItems(ctx, []*esWriteItem{it}); err != nil {
		return nil, err
	}
	if it.err != nil {
		return it, it.err
	}
	return it, nil
}

func (a *esAPI) ismDelete(ctx context.Context, id string) (*esWriteItem, error) {
	it := &esWriteItem{op: OpDelete, target: ismConfigIndex, id: id}
	if err := a.writeItems(ctx, []*esWriteItem{it}); err != nil {
		return nil, err
	}
	if it.err != nil {
		return it, it.err
	}
	return it, nil
}

// ismDocs returns every config doc.
func (a *esAPI) ismDocs(ctx context.Context) ([]DocRec, error) {
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	if st.indices[ismConfigIndex] == nil {
		return nil, nil
	}
	hits, err := a.scanAll(ctx, st, []string{ismConfigIndex}, map[string]any{"query": map[string]any{"match_all": map[string]any{}}})
	if err != nil {
		return nil, err
	}
	out := make([]DocRec, 0, len(hits))
	for _, h := range hits {
		out = append(out, h.Doc)
	}
	return out, nil
}

// ismPolicyRec is a stored policy.
type ismPolicyRec struct {
	id     string
	seq    uint64 // Brief's
	term   int64
	ver    int64
	policy map[string]any
}

func ismPolicyOf(d DocRec) *ismPolicyRec {
	var m map[string]any
	if decodeJSONNumber(d.Source, &m) != nil {
		return nil
	}
	p, ok := m["policy"].(map[string]any)
	if !ok {
		return nil
	}
	return &ismPolicyRec{id: d.ID, seq: d.Seq, term: d.Term, ver: d.Version, policy: p}
}

func (a *esAPI) ismLoadPolicy(ctx context.Context, id string) (*ismPolicyRec, error) {
	d, _, err := a.ismGet(ctx, id)
	if err != nil || d == nil {
		return nil, err
	}
	return ismPolicyOf(*d), nil
}

func (a *esAPI) ismPolicies(ctx context.Context) ([]*ismPolicyRec, error) {
	docs, err := a.ismDocs(ctx)
	if err != nil {
		return nil, err
	}
	var out []*ismPolicyRec
	for _, d := range docs {
		if p := ismPolicyOf(d); p != nil {
			out = append(out, p)
		}
	}
	return out, nil
}

func (a *esAPI) ismVersionConflict(id, msg string) *esError {
	return esErr(409, "version_conflict_engine_exception", "[%s]: version conflict, %s", id, msg).
		with("index", ismConfigIndex).with("shard", "0").with("index_uuid", a.ismConfigUUID())
}

// ---------------- policy routes ----------------

func (a *esAPI) ismPutPolicy(q *esReq) error {
	id := q.vars["policyID"]
	ifSeq, ifTerm, err := seqTermParams(q)
	if err != nil {
		return err
	}
	p, e := ismParsePolicy(id, q.body, a.ismNow().UnixMilli())
	if e != nil {
		return e
	}
	if err := a.ismEnsureConfig(q.ctx); err != nil {
		return err
	}
	if err := a.ismCheckTemplates(q.ctx, id, p); err != nil {
		return err
	}
	stored := cloneMap(p)
	if bodySchema(q.body) == nil {
		stored["schema_version"] = ismSchemaStored
	}
	op := OpCreate
	if ifSeq != nil || ifTerm != nil {
		op = OpIndex
		cur, _, err := a.ismGet(q.ctx, id)
		if err != nil {
			return err
		}
		reqSeq, reqTerm := int64(-2), int64(0)
		if ifSeq != nil {
			reqSeq = esSeq(*ifSeq)
		}
		if ifTerm != nil {
			reqTerm = *ifTerm
		}
		if cur == nil {
			return a.ismVersionConflict(id, fmt.Sprintf("required seqNo [%d], primary term [%d]. but no document was found", reqSeq, reqTerm))
		}
		if esSeq(cur.Seq) != reqSeq || cur.Term != reqTerm {
			return a.ismVersionConflict(id, fmt.Sprintf("required seqNo [%d], primary term [%d]. current document has seqNo [%d] and primary term [%d]",
				reqSeq, reqTerm, esSeq(cur.Seq), cur.Term))
		}
	}
	it, err := a.ismWrite(q.ctx, op, id, map[string]any{"policy": stored}, ifSeq, ifTerm)
	if err != nil {
		var ee *esError
		if errors.As(err, &ee) && ee.Status == 409 {
			if op == OpCreate {
				v := int64(1)
				if cur, _, _ := a.ismGet(q.ctx, id); cur != nil {
					v = cur.Version
				}
				return a.ismVersionConflict(id, fmt.Sprintf("document already exists (current version [%d])", v))
			}
			return a.ismVersionConflict(id, "the document changed concurrently")
		}
		return err
	}
	status := 200
	if op == OpCreate {
		status = 201
		q.w.Header().Set("Location", "/_plugins/_ism/policies/"+id)
	}
	return q.json(status, ismObj{{"_id", id}, {"_version", it.res.Version}, {"_primary_term", it.res.Term},
		{"_seq_no", esSeq(it.res.Seq)}, {"policy", ismObj{{"policy", ismRenderPolicy(p)}}}})
}

// bodySchema is the schema_version a PUT body gave, or nil.
func bodySchema(body []byte) any {
	var m struct {
		Policy map[string]any `json:"policy"`
	}
	json.Unmarshal(body, &m)
	return m.Policy["schema_version"]
}

// ismCheckTemplates refuses an ism_template that overlaps one of another
// policy with the same priority, as the plugin does.
func (a *esAPI) ismCheckTemplates(ctx context.Context, id string, p map[string]any) error {
	mine := ismList(p["ism_template"])
	if len(mine) == 0 {
		return nil
	}
	all, err := a.ismPolicies(ctx)
	if err != nil {
		return err
	}
	for _, other := range all {
		if other.id == id {
			continue
		}
		for _, ot := range ismList(other.policy["ism_template"]) {
			om, _ := ot.(map[string]any)
			for _, t := range mine {
				tm, _ := t.(map[string]any)
				if scalarString(om["priority"]) != scalarString(tm["priority"]) {
					continue
				}
				var overlap []string
				for _, x := range ismList(tm["index_patterns"]) {
					for _, y := range ismList(om["index_patterns"]) {
						xs, ys := scalarString(x), scalarString(y)
						if xs == ys || esGlob(xs, ys) || esGlob(ys, xs) {
							overlap = append(overlap, xs)
						}
					}
				}
				if len(overlap) > 0 {
					msg := fmt.Sprintf("New policy %s has an ISM template with index pattern [%s] matching existing policy templates, please use a different priority than %s",
						id, strings.Join(overlap, ", "), scalarString(tm["priority"]))
					e := esErr(400, "index_management_exception", "%s", msg)
					e.Cause = esErr(400, "exception", "java.lang.IllegalArgumentException: %s", msg)
					return e
				}
			}
		}
	}
	return nil
}

func (a *esAPI) ismGetPolicy(q *esReq) error {
	id := q.vars["policyID"]
	p, err := a.ismLoadPolicy(q.ctx, id)
	if err != nil {
		return err
	}
	if p == nil {
		return esErr(404, "status_exception", "Policy not found")
	}
	return q.ok(ismObj{{"_id", id}, {"_version", p.ver}, {"_seq_no", esSeq(p.seq)}, {"_primary_term", p.term},
		{"policy", ismRenderPolicy(p.policy)}})
}

func (a *esAPI) ismDeletePolicy(q *esReq) error {
	id := q.vars["policyID"]
	p, err := a.ismLoadPolicy(q.ctx, id)
	if err != nil {
		return err
	}
	if p == nil {
		return esErr(404, "status_exception", "Policy %s is not found", id)
	}
	it, err := a.ismDelete(q.ctx, id)
	if err != nil {
		return err
	}
	return q.ok(ismObj{{"_index", ismConfigIndex}, {"_id", id}, {"_version", it.res.Version}, {"result", "deleted"},
		{"forced_refresh", true}, {"_shards", ismObj{{"total", 2}, {"successful", 1}, {"failed", 0}}},
		{"_seq_no", esSeq(it.res.Seq)}, {"_primary_term", it.res.Term}})
}

// ismQueryMatch matches s against the plugin's queryString, a Lucene
// query_string over a keyword field (the policy id; the managed index
// name), with default_operator AND, as the real server answers: each
// whitespace-separated term is a case-sensitive glob (* and ?) of the
// whole value; commas are not separators; OR, AND, NOT, + and - work as
// Lucene's classic parser has them. An absent queryString matches all;
// a present but blank one matches nothing.
func ismQueryMatch(q *esReq, s string) bool {
	if _, ok := q.params["queryString"]; !ok {
		return true
	}
	return ismQueryString(q.param("queryString"), s)
}

func ismQueryString(qs, s string) bool {
	const (
		must = iota
		should
		mustNot
	)
	type clause struct {
		occur int
		term  string
	}
	var cs []clause
	conj := "" // the conjunction before the next term
	not := false
	for _, t := range strings.Fields(qs) {
		switch t {
		case "AND", "&&", "OR", "||":
			conj = map[string]string{"AND": "AND", "&&": "AND", "OR": "OR", "||": "OR"}[t]
			continue
		case "NOT", "!":
			not = true
			continue
		}
		prohibited := not
		not = false
		switch {
		case strings.HasPrefix(t, "-") || strings.HasPrefix(t, "!"):
			prohibited, t = true, t[1:]
		case strings.HasPrefix(t, "+"):
			t = t[1:]
		}
		if n := len(cs); n > 0 && cs[n-1].occur != mustNot {
			if conj == "AND" {
				cs[n-1].occur = must
			} else if conj == "OR" {
				cs[n-1].occur = should
			}
		}
		c := clause{occur: must, term: t}
		if prohibited {
			c.occur = mustNot
		} else if conj == "OR" {
			c.occur = should
		}
		conj = ""
		if t != "" {
			cs = append(cs, c)
		}
	}
	if len(cs) == 0 {
		return false
	}
	hasMust, anyShould, hasShould := false, false, false
	for _, c := range cs {
		hit := ismWildcard(c.term, s)
		switch c.occur {
		case must:
			hasMust = true
			if !hit {
				return false
			}
		case mustNot:
			if hit {
				return false
			}
		case should:
			hasShould = true
			anyShould = anyShould || hit
		}
	}
	// a query of only prohibited clauses matches all (as query_string's
	// pure-negative rewrite); with no required clause one SHOULD must hit
	return hasMust || !hasShould || anyShould
}

// ismWildcard is a Lucene wildcard term: * any run, ? one character.
func ismWildcard(p, s string) bool {
	pr, sr := []rune(p), []rune(s)
	var m func(i, j int) bool
	m = func(i, j int) bool {
		for i < len(pr) {
			switch pr[i] {
			case '*':
				for k := j; k <= len(sr); k++ {
					if m(i+1, k) {
						return true
					}
				}
				return false
			case '?':
				if j >= len(sr) {
					return false
				}
			default:
				if j >= len(sr) || sr[j] != pr[i] {
					return false
				}
			}
			i, j = i+1, j+1
		}
		return j == len(sr)
	}
	return m(0, 0)
}

// ismPage reads from and size.
func ismPage(q *esReq) (int, int, error) {
	from, err := q.intParam("from", 0)
	if err != nil {
		return 0, 0, err
	}
	size, err := q.intParam("size", ismPageSize)
	if err != nil {
		return 0, 0, err
	}
	return max(from, 0), max(size, 0), nil
}

func ismSlice[T any](l []T, from, size int) []T {
	if from >= len(l) {
		return nil
	}
	return l[from:min(from+size, len(l))]
}

func (a *esAPI) ismListPolicies(q *esReq) error {
	from, size, err := ismPage(q)
	if err != nil {
		return err
	}
	key := func(p *ismPolicyRec) string { return p.id }
	switch sf := q.param("sortField"); sf {
	case "", "policy.policy_id.keyword", "_id":
	case "policy.description.keyword":
		key = func(p *ismPolicyRec) string { return scalarString(p.policy["description"]) }
	case "policy.last_updated_time":
		key = func(p *ismPolicyRec) string { return fmt.Sprintf("%020s", scalarString(p.policy["last_updated_time"])) }
	default:
		return esErr(400, "illegal_argument_exception", "Text fields are not optimised for operations that require per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead. Alternatively, set fielddata=true on [%s] in order to load field data by uninverting the inverted index. Note that this can use significant memory.", sf)
	}
	desc := strings.EqualFold(q.param("sortOrder"), "desc")
	all, err := a.ismPolicies(q.ctx)
	if err != nil {
		return err
	}
	var hits []*ismPolicyRec
	for _, p := range all {
		if ismQueryMatch(q, p.id) {
			hits = append(hits, p)
		}
	}
	sort.SliceStable(hits, func(i, j int) bool {
		ki, kj := key(hits[i]), key(hits[j])
		if ki == kj {
			return hits[i].id < hits[j].id
		}
		return (ki < kj) != desc
	})
	out := []any{}
	for _, p := range ismSlice(hits, from, size) {
		out = append(out, ismObj{{"_id", p.id}, {"_seq_no", esSeq(p.seq)}, {"_primary_term", p.term}, {"policy", ismRenderPolicy(p.policy)}})
	}
	return q.ok(ismObj{{"policies", out}, {"total_policies", len(hits)}})
}

// ---------------- managed index routes ----------------

func ismFailed(name, uuid, reason string) ismObj {
	return ismObj{{"index_name", name}, {"index_uuid", uuid}, {"reason", reason}}
}

func ismResult(q *esReq, n int, failed []any) error {
	if failed == nil {
		failed = []any{}
	}
	return q.ok(ismObj{{"updated_indices", n}, {"failures", len(failed) > 0}, {"failed_indices", failed}})
}

// ismTargets resolves {target} to concrete indices (never the config
// index); strict makes a missing concrete name a 404.
func (a *esAPI) ismTargets(ctx context.Context, expr string, strict bool) (*esState, []string, error) {
	st, err := a.state(ctx)
	if err != nil {
		return nil, nil, err
	}
	names, err := st.resolve(expr, resolveOpts{open: true, hidden: true, allowNoIndices: true, ignoreUnavailable: !strict})
	if err != nil {
		return nil, nil, err
	}
	var out []string
	for _, n := range names {
		if n != ismConfigIndex && st.indices[n] != nil {
			out = append(out, n)
		}
	}
	return st, out, nil
}

// ismDoc is a managed index's job or metadata document.
type ismDoc struct {
	seq  uint64
	term int64
	doc  map[string]any // the managed_index or managed_index_metadata object
}

func (a *esAPI) ismLoadObj(ctx context.Context, id, key string) (*ismDoc, error) {
	d, m, err := a.ismGet(ctx, id)
	if err != nil || d == nil {
		return nil, err
	}
	o, ok := m[key].(map[string]any)
	if !ok {
		return nil, nil
	}
	return &ismDoc{seq: d.Seq, term: d.Term, doc: o}, nil
}

func (a *esAPI) ismLoadManaged(ctx context.Context, uuid string) (*ismDoc, error) {
	return a.ismLoadObj(ctx, uuid, "managed_index")
}

func (a *esAPI) ismLoadMeta(ctx context.Context, uuid string) (*ismDoc, error) {
	return a.ismLoadObj(ctx, ismMetaID(uuid), "managed_index_metadata")
}

// ismManage creates the managed-index job document for index m.
func (a *esAPI) ismManage(ctx context.Context, m *IndexMeta, p *ismPolicyRec) error {
	now := a.ismNow().UnixMilli()
	mi := map[string]any{
		"name": m.Name, "enabled": true, "index": m.Name, "index_uuid": m.UUID,
		"schedule":          map[string]any{"interval": map[string]any{"start_time": now, "period": 5, "unit": "Minutes"}},
		"last_updated_time": now, "enabled_time": now,
		"policy_id": p.id, "policy_seq_no": esSeq(p.seq), "policy_primary_term": p.term, "policy": p.policy,
		"change_policy": nil, "jitter": 0.6,
	}
	_, err := a.ismWrite(ctx, OpCreate, m.UUID, map[string]any{"managed_index": mi}, nil, nil)
	return err
}

const ismHasPolicy = "This index already has a policy, use the update policy API to update index policies"

func (a *esAPI) ismAdd(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	pid, _ := body["policy_id"].(string)
	if pid == "" {
		return ismBad("Missing policy_id")
	}
	p, err := a.ismLoadPolicy(q.ctx, pid)
	if err != nil {
		return err
	}
	if p == nil {
		return esErr(404, "status_exception", "Could not find policy=%s", pid)
	}
	st, names, err := a.ismTargets(q.ctx, q.vars["target"], false)
	if err != nil {
		return err
	}
	var failed []any
	n := 0
	for _, name := range names {
		m := st.indices[name]
		cur, err := a.ismLoadManaged(q.ctx, m.UUID)
		if err != nil {
			return err
		}
		if cur != nil {
			failed = append(failed, ismFailed(name, m.UUID, ismHasPolicy))
			continue
		}
		if err := a.ismManage(q.ctx, m, p); err != nil {
			var ee *esError
			if errors.As(err, &ee) && ee.Status == 409 {
				failed = append(failed, ismFailed(name, m.UUID, ismHasPolicy))
				continue
			}
			return err
		}
		n++
	}
	return ismResult(q, n, failed)
}

func (a *esAPI) ismRemove(q *esReq) error {
	st, names, err := a.ismTargets(q.ctx, q.vars["target"], true)
	if err != nil {
		return err
	}
	var failed []any
	n := 0
	for _, name := range names {
		m := st.indices[name]
		cur, err := a.ismLoadManaged(q.ctx, m.UUID)
		if err != nil {
			return err
		}
		if cur == nil {
			failed = append(failed, ismFailed(name, m.UUID, "This index does not have a policy to remove"))
			continue
		}
		if err := a.ismUnmanage(q.ctx, m.UUID); err != nil {
			return err
		}
		n++
	}
	return ismResult(q, n, failed)
}

// ismUnmanage removes a managed index's job and metadata documents.
func (a *esAPI) ismUnmanage(ctx context.Context, uuid string) error {
	for _, id := range []string{uuid, ismMetaID(uuid)} {
		if _, err := a.ismDelete(ctx, id); err != nil {
			var ee *esError
			if errors.As(err, &ee) && ee.Status == 404 {
				continue
			}
			return err
		}
	}
	return nil
}

func (a *esAPI) ismChangePolicy(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	pid, _ := body["policy_id"].(string)
	if pid == "" {
		return ismBad("ChangePolicy policy id is null")
	}
	p, err := a.ismLoadPolicy(q.ctx, pid)
	if err != nil {
		return err
	}
	if p == nil {
		return esErr(404, "status_exception", "Could not find policy=%s", pid)
	}
	st, names, err := a.ismTargets(q.ctx, q.vars["target"], true)
	if err != nil {
		return err
	}
	state, _ := body["state"].(string)
	var include []string
	for _, x := range ismList(body["include"]) {
		if xm, ok := x.(map[string]any); ok {
			include = append(include, scalarString(xm["state"]))
		}
	}
	var failed []any
	n := 0
	for _, name := range names {
		m := st.indices[name]
		cur, err := a.ismLoadManaged(q.ctx, m.UUID)
		if err != nil {
			return err
		}
		if cur == nil {
			failed = append(failed, ismFailed(name, m.UUID, "This index is not being managed"))
			continue
		}
		if len(include) > 0 {
			md, err := a.ismLoadMeta(q.ctx, m.UUID)
			if err != nil {
				return err
			}
			cs := ""
			if md != nil {
				cs = ismStateName(md.doc)
			}
			ok := false
			for _, s := range include {
				ok = ok || s == cs
			}
			if !ok {
				failed = append(failed, ismFailed(name, m.UUID, "Index is not in one of the included states"))
				continue
			}
		}
		mi := cloneMap(cur.doc)
		mi["change_policy"] = map[string]any{"policy_id": pid, "state": nilIfEmpty(state), "is_safe": false}
		mi["last_updated_time"] = a.ismNow().UnixMilli()
		s, t := cur.seq, cur.term
		if _, err := a.ismWrite(q.ctx, OpIndex, m.UUID, map[string]any{"managed_index": mi}, &s, &t); err != nil {
			return err
		}
		n++
	}
	return ismResult(q, n, failed)
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func (a *esAPI) ismRetry(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	state, _ := body["state"].(string)
	st, names, err := a.ismTargets(q.ctx, q.vars["target"], true)
	if err != nil {
		return err
	}
	var failed []any
	n := 0
	for _, name := range names {
		m := st.indices[name]
		md, err := a.ismLoadMeta(q.ctx, m.UUID)
		if err != nil {
			return err
		}
		if md == nil {
			failed = append(failed, ismFailed(name, m.UUID, "This index has no metadata information"))
			continue
		}
		if !ismIsFailed(md.doc) {
			failed = append(failed, ismFailed(name, m.UUID, "This index is not in failed state."))
			continue
		}
		nd := cloneMap(md.doc)
		// as the plugin: the action starts over (start_time and
		// last_retry_time null), its failed step is dropped
		if act, ok := nd["action"].(map[string]any); ok {
			act = cloneMap(act)
			act["start_time"] = nil
			act["failed"] = false
			act["consumed_retries"] = 0
			act["last_retry_time"] = nil
			nd["action"] = act
		}
		delete(nd, "step")
		if state != "" {
			nd["transition_to"] = state
		}
		nd["retry_info"] = map[string]any{"failed": false, "consumed_retries": 0}
		nd["info"] = map[string]any{"message": "Pending retry of failed managed index"}
		s, t := md.seq, md.term
		if _, err := a.ismWrite(q.ctx, OpIndex, ismMetaID(m.UUID), map[string]any{"managed_index_metadata": nd}, &s, &t); err != nil {
			return err
		}
		// the job a failure disabled runs again
		if cur, err := a.ismLoadManaged(q.ctx, m.UUID); err != nil {
			return err
		} else if cur != nil && cur.doc["enabled"] != true {
			mi := cloneMap(cur.doc)
			mi["enabled"] = true
			mi["enabled_time"] = a.ismNow().UnixMilli()
			mi["last_updated_time"] = mi["enabled_time"]
			s, t := cur.seq, cur.term
			if _, err := a.ismWrite(q.ctx, OpIndex, m.UUID, map[string]any{"managed_index": mi}, &s, &t); err != nil {
				return err
			}
		}
		n++
	}
	return ismResult(q, n, failed)
}

func ismIsFailed(md map[string]any) bool {
	if r, ok := md["retry_info"].(map[string]any); ok && r["failed"] == true {
		return true
	}
	if act, ok := md["action"].(map[string]any); ok && act["failed"] == true {
		return true
	}
	return false
}

func ismStateName(md map[string]any) string {
	if s, ok := md["state"].(map[string]any); ok {
		return scalarString(s["name"])
	}
	return ""
}

// ismList is v as a list: nil is empty, a scalar is a list of one.
func ismList(v any) []any {
	if v == nil {
		return nil
	}
	if l, ok := v.([]any); ok {
		return l
	}
	return []any{v}
}
