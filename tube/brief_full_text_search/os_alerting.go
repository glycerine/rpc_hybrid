package brief

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// The OpenSearch alerting plugin (opensearch-alerting), OPENSEARCH_DASH_SPEC
// §6 item 4: the server API of OSD's alertingDashboards. Monitors
// (query_level_monitor, bucket_level_monitor, doc_level_monitor) are
// documents of the hidden .opendistro-alerting-config index, wrapped as
// {"monitor":{...}}, with the plugin's mapping, so OSD's own searches of
// that index (monitors/_search) and of the alert indices
// (.opendistro-alerting-alert*: active alerts in .opendistro-alerting-alerts,
// finished ones in the history index behind the
// .opendistro-alerting-alert-history-write alias) work as on OpenSearch.
// This file: routes, monitor parsing and rendering, storage, search, the
// alerts API and acknowledgement. os_alerting_run.go runs monitors (the
// _execute API and the scheduler), os_alerting_query.go re-renders search
// inputs, os_alerting_mustache.go renders action messages. Shapes,
// statuses and reasons are pinned against OpenSearch 3.10.1
// (test_vectors/os_alerting/).

const (
	alertConfigIndex   = ".opendistro-alerting-config"
	alertAlertsIndex   = ".opendistro-alerting-alerts"
	alertHistoryAlias  = ".opendistro-alerting-alert-history-write"
	alertAllAlerts     = ".opendistro-alerting-alert*"
	alertSchemaCurrent = 9 // the config index's schema_version (an updated monitor reports it)
	alertAlertSchema   = 6
)

func init() {
	esRouteHooks = append(esRouteHooks, registerOSAlerting)
	osRegisterPlugin(osPlugin{Component: "opensearch-alerting", Description: "Amazon OpenSearch alerting plugin"})
	osRegisterPlugin(osPlugin{Component: "opensearch-job-scheduler", Description: "OpenSearch Job Scheduler plugin"})
}

func registerOSAlerting(a *esAPI) {
	// OpenSearch 3.10.1 serves findings under _plugins only
	a.route("GET", "/_plugins/_alerting/findings/_search", "findingId sortString sortOrder missing size startIndex searchString",
		osObsOnly(a.alertFindings))
	for _, base := range []string{"/_plugins/_alerting", "/_opendistro/_alerting"} {
		m := base + "/monitors"
		a.route("POST", m, "refresh", osObsOnly(a.alertCreate))
		a.route("GET", m+"/{monitorID}", "", osObsOnly(a.alertGet))
		a.route("HEAD", m+"/{monitorID}", "", osObsOnly(a.alertGet))
		a.route("PUT", m+"/{monitorID}", "refresh if_seq_no if_primary_term", osObsOnly(a.alertUpdate))
		a.route("DELETE", m+"/{monitorID}", "refresh", osObsOnly(a.alertDelete))
		a.route("GET,POST", m+"/_search", "index", osObsOnly(a.alertSearch))
		a.route("POST", m+"/{monitorID}/_execute", "dryrun", osObsOnly(a.alertExecuteSaved))
		a.route("POST", m+"/_execute", "dryrun", osObsOnly(a.alertExecuteInline))
		a.route("GET", m+"/alerts", "sortString sortOrder missing size startIndex searchString severityLevel alertState monitorId monitorIds workflowIds alertIndex",
			osObsOnly(a.alertAlerts))
		a.route("POST", m+"/{monitorID}/_acknowledge/alerts", "", osObsOnly(a.alertAcknowledge))
		registerOSAlertingWorkflows(a, base)
		a.route("GET", base+"/destinations", "destinationType sortString sortOrder missing size startIndex searchString",
			osObsOnly(func(q *esReq) error {
				return q.ok(jmapOf("totalDestinations", 0, "destinations", []any{}))
			}))
	}
	alertStartRunner(a)
}

// ---------------- errors ----------------

// alertErr is the plugin's AlertingException: the message, with the Java
// exception it wraps as caused_by.
func alertErr(status int, msg, cause string) *esError {
	e := esErr(status, "alerting_exception", "%s", msg)
	e.Cause = esErr(status, "exception", "%s", cause+msg)
	return e
}

func alertBad(msg string) *esError {
	return alertErr(400, msg, "java.lang.IllegalArgumentException: ")
}

func alertNotFoundErr(msg string) *esError {
	return alertErr(404, msg, "org.opensearch.OpenSearchStatusException: ")
}

// alertNewID makes a 20-character id of base64url's characters which,
// like OpenSearch's time-based UUIDs.base64UUID, follows creation order:
// a strictly increasing nanosecond stamp, then random bits, in an
// alphabet in ASCII order. Brief breaks sort ties by id where Lucene
// breaks them by insertion, so alerts of equal sort keys list in the
// order they were made, as on OpenSearch.
func alertNewID() string {
	var b [15]byte
	now := time.Now().UnixNano()
	for {
		last := alertIDClock.Load()
		if now <= last {
			now = last + 1
		}
		if alertIDClock.CompareAndSwap(last, now) {
			break
		}
	}
	binary.BigEndian.PutUint64(b[:8], uint64(now))
	rand.Read(b[8:])
	return alertIDEncoding.EncodeToString(b[:])
}

var alertIDClock atomic.Int64

var alertIDEncoding = base64.NewEncoding("-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz").WithPadding(base64.NoPadding)

func alertUUID() string {
	b := make([]byte, 16)
	rand.Read(b)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// ---------------- indices ----------------

var alertUserMapping = mustJSONMap(`{"properties":{"backend_roles":{"type":"text","fields":{"keyword":{"type":"keyword"}}},
"custom_attribute_names":{"type":"text","fields":{"keyword":{"type":"keyword"}}},
"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},
"roles":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}}`)

func alertKW() map[string]any {
	return map[string]any{"type": "text", "fields": map[string]any{"keyword": map[string]any{"type": "keyword", "ignore_above": 256}}}
}

var alertConfigIdx = &plgIndex{
	name: alertConfigIndex,
	mappings: func() map[string]any {
		m := mustJSONMap(`{"_meta":{"schema_version":9},"properties":{"all_shared_principals":{"type":"keyword"},
"metadata":{"properties":{"last_action_execution_times":{"type":"nested","properties":{"action_id":{"type":"keyword"},"execution_time":{"type":"date","format":"strict_date_time||epoch_millis"}}},
 "last_run_context":{"type":"object","enabled":false},"monitor_id":{"type":"keyword"},"source_to_query_index_mapping":{"type":"object","enabled":false}}},
"monitor":{"dynamic":"false","properties":{
 "data_sources":{"properties":{"alerts_index":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"findings_index":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"query_index":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"query_index_mapping":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}}}},
 "delete_query_index_in_every_run":{"type":"boolean"},"enabled":{"type":"boolean"},"enabled_time":{"type":"date","format":"strict_date_time||epoch_millis"},
 "group_by_fields":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},
 "inputs":{"type":"nested","properties":{"search":{"properties":{"indices":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"query":{"type":"object","enabled":false}}}}},
 "last_update_time":{"type":"date","format":"strict_date_time||epoch_millis"},"monitor_type":{"type":"keyword"},
 "name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"owner":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},
 "schedule":{"properties":{"cron":{"properties":{"expression":{"type":"text"},"timezone":{"type":"keyword"}}},"period":{"properties":{"interval":{"type":"integer"},"unit":{"type":"keyword"}}}}},
 "schema_version":{"type":"integer"},
 "triggers":{"type":"nested","properties":{"actions":{"type":"nested","properties":{"destination_id":{"type":"keyword"},"message_template":{"type":"object","enabled":false},"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"subject_template":{"type":"object","enabled":false},"throttle":{"properties":{"unit":{"type":"keyword"},"value":{"type":"integer"}}},"throttle_enabled":{"type":"boolean"}}},
  "condition":{"type":"object","enabled":false},"min_time_between_executions":{"type":"integer"},"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},
  "query_level_trigger":{"properties":{"actions":{"type":"nested","properties":{"destination_id":{"type":"keyword"},"message_template":{"type":"object","enabled":false},"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"subject_template":{"type":"object","enabled":false},"throttle":{"properties":{"unit":{"type":"keyword"},"value":{"type":"integer"}}},"throttle_enabled":{"type":"boolean"}}},
   "condition":{"type":"object","enabled":false},"min_time_between_executions":{"type":"integer"},"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}}}}}},
 "type":{"type":"keyword"},"ui_metadata":{"type":"object","enabled":false}}},
"workflow":{"dynamic":"false","properties":{"audit_delegate_monitor_alerts":{"type":"boolean"},"enabled":{"type":"boolean"},"enabled_time":{"type":"date","format":"strict_date_time||epoch_millis"},
 "inputs":{"type":"nested","properties":{"composite_input":{"type":"nested","properties":{"sequence":{"properties":{"delegates":{"type":"nested","properties":{"chained_monitor_findings":{"properties":{"monitor_id":{"type":"keyword"}}},"monitor_id":{"type":"keyword"},"order":{"type":"integer"}}}}}}}}},
 "last_update_time":{"type":"date","format":"strict_date_time||epoch_millis"},"name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},
 "owner":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"schema_version":{"type":"integer"},"type":{"type":"keyword"},"workflow_type":{"type":"keyword"}}}}}`)
		props := m["properties"].(map[string]any)
		props["monitor"].(map[string]any)["properties"].(map[string]any)["user"] = alertUserMapping
		props["workflow"].(map[string]any)["properties"].(map[string]any)["user"] = alertUserMapping
		return m
	}(),
}

// alertAlertMapping is the alert indices' mapping. Brief has no custom
// routing, so _routing.required is left out.
func alertAlertMapping() map[string]any {
	m := mustJSONMap(`{"dynamic":"strict","_meta":{"schema_version":6},"properties":{"acknowledged_time":{"type":"date"},
"action_execution_results":{"type":"nested","properties":{"action_id":{"type":"keyword"},"last_execution_time":{"type":"date"},"throttled_count":{"type":"integer"}}},
"agg_alert_content":{"dynamic":"true","properties":{"bucket_key":{"type":"text"},"parent_bucket_path":{"type":"text"}}},
"alert_history":{"type":"nested","properties":{"message":{"type":"text"},"timestamp":{"type":"date"}}},
"associated_alert_ids":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"clusters":{"type":"text","fields":{"keyword":{"type":"keyword"}}},
"end_time":{"type":"date"},"error_message":{"type":"text"},"execution_id":{"type":"keyword"},
"finding_ids":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"id":{"type":"keyword"},"last_notification_time":{"type":"date"},
"monitor_id":{"type":"keyword"},"monitor_name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},
"monitor_version":{"type":"long"},"query":{"type":"text"},"query_results":{"type":"nested","dynamic":"true"},
"related_doc_ids":{"type":"text","fields":{"keyword":{"type":"keyword"}}},"schema_version":{"type":"integer"},"severity":{"type":"keyword"},
"start_time":{"type":"date"},"state":{"type":"keyword"},"trigger_id":{"type":"keyword"},
"trigger_name":{"type":"text","fields":{"keyword":{"type":"keyword","ignore_above":256}}},"version":{"type":"long"},
"workflow_id":{"type":"keyword"},"workflow_name":{"type":"keyword"}}}`)
	// The plugin writes monitor_user's tenant fields as nulls, which its
	// strict mapping accepts there; Brief maps them so that it does too.
	mu := cloneMap(alertUserMapping)
	props := cloneMap(mu["properties"].(map[string]any))
	props["user_requested_tenant"] = map[string]any{"type": "keyword"}
	props["user_requested_tenant_access"] = map[string]any{"type": "keyword"}
	mu["properties"] = props
	m["properties"].(map[string]any)["monitor_user"] = mu
	return m
}

var alertAlertsIdx = &plgIndex{
	name:     alertAlertsIndex,
	settings: map[string]string{"index.auto_expand_replicas": "0-1"},
	mappings: alertAlertMapping(),
}

// alertHistoryIdx is the history index of the alerting clock's day,
// behind the write alias.
func (a *esAPI) alertHistoryIdx() *plgIndex {
	if m := a.alertHistoryTarget(); m != "" {
		return &plgIndex{name: m}
	}
	day := a.alertNow().UTC().Format("2006.01.02")
	return &plgIndex{
		name:     ".opendistro-alerting-alert-history-" + day + "-1",
		settings: map[string]string{"index.auto_expand_replicas": "0-1"},
		mappings: alertAlertMapping(),
		aliases:  map[string]any{alertHistoryAlias: map[string]any{}},
	}
}

// alertHistoryTarget is the concrete index behind the history write
// alias, if any.
func (a *esAPI) alertHistoryTarget() string {
	st, err := a.state(context.Background())
	if err != nil {
		return ""
	}
	if al := st.aliases[alertHistoryAlias]; al != nil {
		for name := range st.indices {
			if strings.HasPrefix(name, ".opendistro-alerting-alert-history-") {
				return name
			}
		}
	}
	return ""
}

// ---------------- monitors: parsing ----------------

var alertDataSources = func() *jmap {
	return jmapOf("query_index", ".opensearch-alerting-queries",
		"findings_index", ".opensearch-alerting-finding-history-write",
		"findings_index_pattern", "<.opensearch-alerting-finding-history-{now/d}-1>",
		"alerts_index", ".opendistro-alerting-alerts",
		"alerts_history_index", ".opendistro-alerting-alert-history-write",
		"alerts_history_index_pattern", "<.opendistro-alerting-alert-history-{now/d}-1>",
		"comments_index", ".opensearch-alerting-comments-history-write",
		"comments_index_pattern", "<.opensearch-alerting-comments-history-{now/d}-1>",
		"query_index_mappings_by_type", map[string]any{},
		"findings_enabled", false)
}

func alertEmptyUser() *jmap {
	return jmapOf("name", "", "backend_roles", []any{}, "roles", []any{}, "user_requested_tenant", nil,
		"user_requested_tenant_access", nil, "custom_attribute_names", []any{})
}

var alertTriggerTypes = []string{"query_level_trigger", "bucket_level_trigger", "document_level_trigger", "chained_alert_trigger"}

// alertParseMonitor validates a monitor body and returns it as stored
// (plain maps). prev is the stored monitor an update replaces.
func alertParseMonitor(body map[string]any, now int64, prev map[string]any) (map[string]any, *esError) {
	if w, ok := body["monitor"].(map[string]any); ok && body["name"] == nil {
		body = w
	}
	name, _ := body["name"].(string)
	sched, hasSched := body["schedule"].(map[string]any)
	if !hasSched {
		return nil, alertBad("Monitor schedule is null")
	}
	if name == "" {
		return nil, alertBad("Monitor name is null")
	}
	schedule, e := alertParseSchedule(sched)
	if e != nil {
		return nil, e
	}
	mtype, _ := body["monitor_type"].(string)
	if mtype == "" {
		mtype = "query_level_monitor"
	}
	enabled := boolOr(body["enabled"], true)
	var enabledTime any
	if enabled {
		enabledTime = now
		if prev != nil && boolOr(prev["enabled"], false) && prev["enabled_time"] != nil {
			enabledTime = prev["enabled_time"]
		}
	}
	inputsIn, _ := body["inputs"].([]any)
	var inputs []any
	nsearch := 0
	for _, in := range inputsIn {
		im, _ := in.(map[string]any)
		switch {
		case im["search"] != nil:
			nsearch++
			s, _ := im["search"].(map[string]any)
			idx, _ := s["indices"].([]any)
			if idx == nil {
				idx = []any{}
			}
			qm, _ := s["query"].(map[string]any)
			if qm == nil {
				qm = map[string]any{}
			}
			inputs = append(inputs, map[string]any{"search": map[string]any{"indices": idx, "query": toPlain(alertCanonSource(qm))}})
		case im["doc_level_input"] != nil:
			d, _ := im["doc_level_input"].(map[string]any)
			idx, _ := d["indices"].([]any)
			if idx == nil {
				idx = []any{}
			}
			var qs []any
			if l, ok := d["queries"].([]any); ok {
				for _, q := range l {
					qq, _ := q.(map[string]any)
					id, _ := qq["id"].(string)
					if id == "" {
						id = alertUUID()
					}
					tags, _ := qq["tags"].([]any)
					if tags == nil {
						tags = []any{}
					}
					fields, _ := qq["fields"].([]any)
					if fields == nil {
						fields = []any{}
					}
					qs = append(qs, map[string]any{"id": id, "name": qq["name"], "fields": fields, "query": qq["query"], "tags": tags})
				}
			}
			if qs == nil {
				qs = []any{}
			}
			inputs = append(inputs, map[string]any{"doc_level_input": map[string]any{"description": strOr(d["description"], ""), "indices": idx, "queries": qs}})
		default:
			inputs = append(inputs, in)
		}
	}
	if nsearch > 1 {
		return nil, alertBad("Monitors can only have 1 search input.")
	}
	if inputs == nil {
		inputs = []any{}
	}
	var triggers []any
	trIn, _ := body["triggers"].([]any)
	for _, t := range trIn {
		tm, _ := t.(map[string]any)
		var typ string
		var tb map[string]any
		for _, k := range alertTriggerTypes {
			if x, ok := tm[k].(map[string]any); ok {
				typ, tb = k, x
			}
		}
		if typ == "" {
			return nil, alertBad("Trigger type is not supported")
		}
		tr, e := alertParseTrigger(typ, tb, mtype)
		if e != nil {
			return nil, e
		}
		triggers = append(triggers, map[string]any{typ: tr})
	}
	if triggers == nil {
		triggers = []any{}
	}
	m := map[string]any{
		"type": "monitor", "schema_version": 0, "name": name, "monitor_type": mtype, "user": toPlain(alertEmptyUser()),
		"enabled": enabled, "enabled_time": enabledTime, "schedule": schedule, "inputs": inputs, "triggers": triggers,
		"last_update_time": now, "data_sources": toPlain(alertDataSources()), "delete_query_index_in_every_run": false,
		"should_create_single_alert_for_findings": false, "owner": "alerting",
	}
	if prev != nil {
		m["schema_version"] = alertSchemaCurrent
	}
	if ui, ok := body["ui_metadata"]; ok {
		m["ui_metadata"] = ui
	}
	if ds, ok := body["data_sources"].(map[string]any); ok {
		d := toPlain(alertDataSources()).(map[string]any)
		for k, v := range ds {
			d[k] = v
		}
		m["data_sources"] = d
	}
	return m, nil
}

func alertParseSchedule(s map[string]any) (map[string]any, *esError) {
	if p, ok := s["period"].(map[string]any); ok {
		n, ok := jsonInt(p["interval"])
		if !ok || n <= 0 {
			return nil, alertBad("Interval is not allowed to be 0 or negative")
		}
		unit := strings.ToUpper(strOr(p["unit"], "MINUTES"))
		if _, ok := alertUnits[unit]; !ok {
			return nil, alertBad(fmt.Sprintf("No enum constant java.time.temporal.ChronoUnit.%s", unit))
		}
		return map[string]any{"period": map[string]any{"interval": n, "unit": unit}}, nil
	}
	if c, ok := s["cron"].(map[string]any); ok {
		expr, _ := c["expression"].(string)
		if _, err := ismParseCron(expr); err != nil {
			return nil, alertBad(err.Error())
		}
		tz := strOr(c["timezone"], "UTC")
		return map[string]any{"cron": map[string]any{"expression": expr, "timezone": tz}}, nil
	}
	return nil, alertBad("Invalid schedule type")
}

func alertParseTrigger(typ string, t map[string]any, mtype string) (map[string]any, *esError) {
	id, _ := t["id"].(string)
	if id == "" {
		id = alertNewID()
	}
	name, _ := t["name"].(string)
	if name == "" {
		return nil, alertBad("Trigger name is null")
	}
	sev := fmt.Sprint(anyOr(t["severity"], "1"))
	out := map[string]any{"id": id, "name": name, "severity": sev}
	cond, _ := t["condition"].(map[string]any)
	if cond == nil {
		cond = map[string]any{}
	}
	script := func(v any) map[string]any {
		s, _ := v.(map[string]any)
		src, _ := s["source"].(string)
		return map[string]any{"source": src, "lang": strOr(s["lang"], "painless")}
	}
	switch typ {
	case "bucket_level_trigger":
		bp, _ := cond["buckets_path"].(map[string]any)
		if bp == nil {
			bp = map[string]any{}
		}
		out["condition"] = map[string]any{"buckets_path": bp, "parent_bucket_path": cond["parent_bucket_path"],
			"script": script(cond["script"]), "gap_policy": strings.ToLower(strOr(cond["gap_policy"], "skip"))}
	default:
		out["condition"] = map[string]any{"script": script(cond["script"])}
	}
	var acts []any
	al, _ := t["actions"].([]any)
	for _, x := range al {
		am, _ := x.(map[string]any)
		aid, _ := am["id"].(string)
		if aid == "" {
			aid = alertNewID()
		}
		an, _ := am["name"].(string)
		act := map[string]any{"id": aid, "name": an, "destination_id": am["destination_id"],
			"throttle_enabled": boolOr(am["throttle_enabled"], false)}
		tmpl := func(v any) map[string]any {
			s, _ := v.(map[string]any)
			src, _ := s["source"].(string)
			return map[string]any{"source": src, "lang": strOr(s["lang"], "mustache")}
		}
		act["message_template"] = tmpl(am["message_template"])
		if st, ok := am["subject_template"]; ok && st != nil {
			act["subject_template"] = tmpl(st)
		}
		if th, ok := am["throttle"].(map[string]any); ok {
			v, _ := jsonInt(th["value"])
			act["throttle"] = map[string]any{"value": v, "unit": strings.ToUpper(strOr(th["unit"], "MINUTES"))}
		}
		if p, ok := am["action_execution_policy"]; ok && p != nil {
			act["action_execution_policy"] = p
		} else if typ == "bucket_level_trigger" {
			act["action_execution_policy"] = map[string]any{"action_execution_scope": map[string]any{
				"per_alert": map[string]any{"actionable_alerts": []any{"DEDUPED", "NEW"}}}}
		}
		acts = append(acts, act)
	}
	if acts == nil {
		acts = []any{}
	}
	out["actions"] = acts
	return out, nil
}

// alertCheckIndices: a search input's concrete indices must exist.
func (a *esAPI) alertCheckIndices(ctx context.Context, m map[string]any) error {
	st, err := a.state(ctx)
	if err != nil {
		return err
	}
	inputs, _ := m["inputs"].([]any)
	for _, in := range inputs {
		var idx []any
		if s, ok := obsGet(in, "search.indices").([]any); ok {
			idx = s
		} else if s, ok := obsGet(in, "doc_level_input.indices").([]any); ok {
			idx = s
		}
		var missing []string
		for _, x := range idx {
			n := fmt.Sprint(x)
			if strings.ContainsAny(n, "*,") || strings.Contains(n, ":") {
				continue
			}
			if st.indices[n] == nil && st.aliases[n] == nil && st.streams[n] == nil {
				missing = append(missing, n)
			}
		}
		if len(missing) > 0 {
			l := strings.Join(missing, ", ")
			e := esErr(404, "alerting_exception", "Configured indices are not found: [%s]", l)
			e.Cause = esErr(404, "exception", "org.opensearch.index.IndexNotFoundException: no such index [%s]", l)
			return e
		}
	}
	return nil
}

// ---------------- monitors: rendering ----------------

var alertChronoNames = map[string]string{"NANOS": "Nanos", "MICROS": "Micros", "MILLIS": "Millis", "SECONDS": "Seconds",
	"MINUTES": "Minutes", "HOURS": "Hours", "HALF_DAYS": "HalfDays", "DAYS": "Days", "WEEKS": "Weeks", "MONTHS": "Months", "YEARS": "Years"}

func alertRenderSchedule(s map[string]any) *jmap {
	if p, ok := s["period"].(map[string]any); ok {
		return jmapOf("period", jmapOf("interval", p["interval"], "unit", p["unit"]))
	}
	if c, ok := s["cron"].(map[string]any); ok {
		return jmapOf("cron", jmapOf("expression", c["expression"], "timezone", c["timezone"]))
	}
	return canonOrdered(s).(*jmap)
}

func alertRenderAction(am map[string]any) *jmap {
	j := jmapOf("id", am["id"], "name", am["name"], "destination_id", am["destination_id"])
	tm := func(v any) *jmap {
		m, _ := v.(map[string]any)
		return jmapOf("source", m["source"], "lang", m["lang"])
	}
	j.set("message_template", tm(am["message_template"]))
	j.set("throttle_enabled", am["throttle_enabled"])
	if st, ok := am["subject_template"]; ok {
		j.set("subject_template", tm(st))
	}
	if th, ok := am["throttle"].(map[string]any); ok {
		j.set("throttle", jmapOf("value", th["value"], "unit", th["unit"]))
	}
	if p, ok := am["action_execution_policy"]; ok {
		j.set("action_execution_policy", canonOrdered(p))
	}
	return j
}

func alertRenderTrigger(t any) any {
	tm, _ := t.(map[string]any)
	for _, typ := range alertTriggerTypes {
		b, ok := tm[typ].(map[string]any)
		if !ok {
			continue
		}
		j := jmapOf("id", b["id"], "name", b["name"], "severity", b["severity"])
		c, _ := b["condition"].(map[string]any)
		sc, _ := c["script"].(map[string]any)
		script := jmapOf("source", sc["source"], "lang", sc["lang"])
		if typ == "bucket_level_trigger" {
			j.set("condition", jmapOf("buckets_path", canonOrdered(c["buckets_path"]), "parent_bucket_path", c["parent_bucket_path"],
				"script", script, "gap_policy", c["gap_policy"]))
		} else {
			j.set("condition", jmapOf("script", script))
		}
		var acts []any
		al, _ := b["actions"].([]any)
		for _, x := range al {
			am, _ := x.(map[string]any)
			acts = append(acts, alertRenderAction(am))
		}
		if acts == nil {
			acts = []any{}
		}
		j.set("actions", acts)
		return jmapOf(typ, j)
	}
	return canonOrdered(t)
}

func alertRenderInput(in any) any {
	im, _ := in.(map[string]any)
	if s, ok := im["search"].(map[string]any); ok {
		q, _ := s["query"].(map[string]any)
		return jmapOf("search", jmapOf("indices", s["indices"], "query", alertCanonSource(q)))
	}
	if d, ok := im["doc_level_input"].(map[string]any); ok {
		var qs []any
		l, _ := d["queries"].([]any)
		for _, q := range l {
			qm, _ := q.(map[string]any)
			qs = append(qs, jmapOf("id", qm["id"], "name", qm["name"], "fields", qm["fields"], "query", qm["query"], "tags", qm["tags"]))
		}
		if qs == nil {
			qs = []any{}
		}
		return jmapOf("doc_level_input", jmapOf("description", d["description"], "indices", d["indices"], "queries", qs))
	}
	return canonOrdered(in)
}

// alertRenderMonitor is a stored monitor in the plugin's field order;
// withUser keeps the user, as the stored document has it.
func alertRenderMonitor(m map[string]any, withUser bool) *jmap {
	j := jmapOf("type", m["type"], "schema_version", m["schema_version"], "name", m["name"], "monitor_type", m["monitor_type"])
	if withUser {
		j.set("user", canonOrdered(m["user"]))
	}
	j.set("enabled", m["enabled"]).set("enabled_time", m["enabled_time"])
	if s, ok := m["schedule"].(map[string]any); ok {
		j.set("schedule", alertRenderSchedule(s))
	}
	var ins, trs []any
	l, _ := m["inputs"].([]any)
	for _, in := range l {
		ins = append(ins, alertRenderInput(in))
	}
	l, _ = m["triggers"].([]any)
	for _, t := range l {
		trs = append(trs, alertRenderTrigger(t))
	}
	if ins == nil {
		ins = []any{}
	}
	if trs == nil {
		trs = []any{}
	}
	j.set("inputs", ins).set("triggers", trs).set("last_update_time", m["last_update_time"])
	if ui, ok := m["ui_metadata"]; ok {
		j.set("ui_metadata", ui)
	}
	ds := alertDataSources()
	if d, ok := m["data_sources"].(map[string]any); ok {
		for k, v := range d {
			ds.set(k, v)
		}
	}
	j.set("data_sources", ds).set("delete_query_index_in_every_run", anyOr(m["delete_query_index_in_every_run"], false)).
		set("should_create_single_alert_for_findings", anyOr(m["should_create_single_alert_for_findings"], false)).
		set("owner", anyOr(m["owner"], "alerting"))
	return j
}

// ---------------- monitors: storage and routes ----------------

// alertMon is a stored monitor.
type alertMon struct {
	id   string
	seq  uint64 // Brief's
	term int64
	ver  int64
	m    map[string]any
	wf   bool // a workflow
}

func (a *esAPI) alertLoad(ctx context.Context, id string) (*alertMon, error) {
	d, src, err := a.plgGet(ctx, alertConfigIndex, id)
	if err != nil || d == nil {
		return nil, err
	}
	m, ok := src["monitor"].(map[string]any)
	if !ok {
		return nil, nil
	}
	return &alertMon{id: id, seq: d.Seq, term: d.Term, ver: d.Version, m: m}, nil
}

// alertMonitors returns every stored monitor.
func (a *esAPI) alertMonitors(ctx context.Context) ([]*alertMon, error) {
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	if st.indices[alertConfigIndex] == nil {
		return nil, nil
	}
	hits, err := a.scanAll(ctx, st, []string{alertConfigIndex}, map[string]any{"query": map[string]any{"match_all": map[string]any{}}})
	if err != nil {
		return nil, err
	}
	var out []*alertMon
	for _, h := range hits {
		var src map[string]any
		if decodeJSONNumber(h.Doc.Source, &src) != nil {
			continue
		}
		if m, ok := src["monitor"].(map[string]any); ok {
			out = append(out, &alertMon{id: h.Doc.ID, seq: h.Doc.Seq, term: h.Doc.Term, ver: h.Doc.Version, m: m})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	return out, nil
}

func alertMonResp(id string, it *esWriteItem, m map[string]any, status int) *jmap {
	return jmapOf("_id", id, "_version", it.res.Version, "_seq_no", esSeq(it.res.Seq), "_primary_term", it.res.Term,
		"monitor", alertRenderMonitor(m, false))
}

func (a *esAPI) alertCreate(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	m, e := alertParseMonitor(body, a.plgNow(), nil)
	if e != nil {
		return e
	}
	if err := a.alertCheckIndices(q.ctx, m); err != nil {
		return err
	}
	id := alertNewID()
	it, err := a.plgWrite(q.ctx, alertConfigIdx, OpCreate, id, map[string]any{"monitor": m}, nil, nil)
	if err != nil {
		return err
	}
	if err := a.docInitMetadata(q.ctx, id, m); err != nil {
		return err
	}
	a.alertScheduleChanged(id)
	return q.json(201, alertMonResp(id, it, m, 201))
}

func (a *esAPI) alertGet(q *esReq) error {
	id := q.vars["monitorID"]
	mon, err := a.alertLoad(q.ctx, id)
	if err != nil {
		return err
	}
	if mon == nil {
		return alertNotFoundErr("Monitor not found.")
	}
	ws, err := a.wfUsing(q.ctx, id)
	if err != nil {
		return err
	}
	assoc := []any{}
	for _, w := range ws {
		assoc = append(assoc, jmapOf("id", w.id, "name", w.m["name"]))
	}
	return q.ok(jmapOf("_id", id, "_version", mon.ver, "_seq_no", esSeq(mon.seq), "_primary_term", mon.term,
		"monitor", alertRenderMonitor(mon.m, false), "associated_workflows", assoc))
}

func (a *esAPI) alertUpdate(q *esReq) error {
	id := q.vars["monitorID"]
	ifSeq, ifTerm, err := seqTermParams(q)
	if err != nil {
		return err
	}
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	cur, err := a.alertLoad(q.ctx, id)
	if err != nil {
		return err
	}
	if cur == nil {
		return alertNotFoundErr(fmt.Sprintf("Monitor with %s is not found", id))
	}
	m, e := alertParseMonitor(body, a.plgNow(), cur.m)
	if e != nil {
		return e
	}
	if err := a.alertCheckIndices(q.ctx, m); err != nil {
		return err
	}
	if ifSeq == nil {
		s, t := cur.seq, cur.term
		ifSeq, ifTerm = &s, &t
	}
	it, err := a.plgWrite(q.ctx, alertConfigIdx, OpIndex, id, map[string]any{"monitor": m}, ifSeq, ifTerm)
	if err != nil {
		var ee *esError
		if errors.As(err, &ee) && ee.Status == 409 {
			return alertErr(409, fmt.Sprintf("Document version conflict putting %s in index %s", id, alertConfigIndex),
				"org.opensearch.OpenSearchStatusException: ")
		}
		return err
	}
	// alerts of triggers the monitor no longer has are finished
	keep := map[string]bool{}
	for _, t := range alertTriggers(m) {
		keep[t.id] = true
	}
	if err := a.alertRetire(q.ctx, id, func(trig string) bool { return !keep[trig] }); err != nil {
		return err
	}
	a.alertScheduleChanged(id)
	return q.ok(alertMonResp(id, it, m, 200))
}

func (a *esAPI) alertDelete(q *esReq) error {
	id := q.vars["monitorID"]
	cur, err := a.alertLoad(q.ctx, id)
	if err != nil {
		return err
	}
	if cur == nil {
		return notifyStatus(404, "Monitor with %s is not found", id)
	}
	if ws, err := a.wfUsing(q.ctx, id); err != nil {
		return err
	} else if len(ws) > 0 {
		e := esErr(403, "alerting_exception", "Monitor can't be deleted because it is a part of workflow(s)")
		e.Cause = &esError{Type: "illegal_state_exception", Extra: map[string]any{"reason": nil}}
		return e
	}
	it, err := a.plgDelete(q.ctx, alertConfigIndex, id)
	if err != nil {
		return err
	}
	a.plgDelete(q.ctx, alertConfigIndex, id+"-metadata")
	if err := a.alertRetire(q.ctx, id, func(string) bool { return true }); err != nil {
		return err
	}
	a.alertScheduleChanged(id)
	return q.ok(jmapOf("_id", id, "_version", it.res.Version))
}

// alertSearch searches the config index's monitors, or with ?index= the
// named (alert) indices, which OSD uses for its alert counts.
func (a *esAPI) alertSearch(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	index := q.param("index")
	if index != "" && index != alertConfigIndex {
		code, m, err := a.plgSearch(q.ctx, index, body)
		if err != nil {
			return err
		}
		if code != 200 {
			return obsCallErr(code, m)
		}
		return q.ok(m)
	}
	if a.n.curView().catalog[alertConfigIndex] == nil {
		return q.ok(jmapOf("_scroll_id", "", "took", 0, "timed_out", false, "terminated_early", false, "num_reduce_phases", 0,
			"_shards", jmapOf("total", 0, "successful", 0, "skipped", 0, "failed", 0),
			"hits", jmapOf("total", jmapOf("value", 0, "relation", "eq"), "max_score", 0.0, "hits", []any{}),
			"suggest", map[string]any{}, "profile", jmapOf("shards", []any{})))
	}
	user := body["query"]
	if user == nil {
		user = map[string]any{"match_all": map[string]any{}}
	}
	body["query"] = map[string]any{"bool": map[string]any{"must": []any{user},
		"filter": []any{map[string]any{"bool": map[string]any{"should": []any{
			map[string]any{"exists": map[string]any{"field": "monitor"}},
			map[string]any{"exists": map[string]any{"field": "monitor.type"}},
			map[string]any{"exists": map[string]any{"field": "workflow.type"}}}, "minimum_should_match": 1}}}}}
	body["version"] = true
	body["seq_no_primary_term"] = true
	code, m, err := a.plgSearch(q.ctx, alertConfigIndex, body)
	if err != nil {
		return err
	}
	if code != 200 {
		return obsCallErr(code, m)
	}
	for _, h := range plgHits(m) {
		src, _ := h["_source"].(map[string]any)
		if mon, ok := src["monitor"].(map[string]any); ok {
			h["_source"] = alertRenderMonitor(mon, false)
		} else if w, ok := src["workflow"].(map[string]any); ok {
			h["_source"] = wfRender(w)
		}
	}
	return q.ok(m)
}

// ---------------- alerts ----------------

// alertDoc is a stored alert with its location.
type alertDoc struct {
	index string
	id    string
	ver   int64
	seq   uint64
	term  int64
	src   map[string]any
}

func (d *alertDoc) state() string   { s, _ := d.src["state"].(string); return s }
func (d *alertDoc) trigger() string { s, _ := d.src["trigger_id"].(string); return s }

// alertActive returns the monitor's alerts in the active alerts index.
func (a *esAPI) alertActive(ctx context.Context, monitorID string) ([]*alertDoc, error) {
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	if st.indices[alertAlertsIndex] == nil {
		return nil, nil
	}
	hits, err := a.scanAll(ctx, st, []string{alertAlertsIndex}, map[string]any{"query": map[string]any{"term": map[string]any{"monitor_id": monitorID}}})
	if err != nil {
		return nil, err
	}
	var out []*alertDoc
	for _, h := range hits {
		var src map[string]any
		if decodeJSONNumber(h.Doc.Source, &src) != nil {
			continue
		}
		if src["monitor_id"] != monitorID {
			continue
		}
		out = append(out, &alertDoc{index: alertAlertsIndex, id: h.Doc.ID, ver: h.Doc.Version, seq: h.Doc.Seq, term: h.Doc.Term, src: src})
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, _ := jsonInt(out[i].src["start_time"])
		b, _ := jsonInt(out[j].src["start_time"])
		return a < b
	})
	return out, nil
}

// alertMoveToHistory finishes an alert: the active doc is deleted and the
// alert, with its id (version -1, as stored), is written to the history index.
func (a *esAPI) alertMoveToHistory(ctx context.Context, d *alertDoc, src map[string]any) error {
	h := cloneMap(src)
	h["id"] = d.id
	h["version"] = -1
	if _, err := a.plgWrite(ctx, a.alertHistoryIdx(), OpIndex, d.id, alertOrdered(h, true), nil, nil); err != nil {
		return err
	}
	_, err := a.plgDelete(ctx, alertAlertsIndex, d.id)
	return err
}

// alertRetire moves a monitor's active alerts whose trigger matches to
// history as DELETED (monitor deleted, trigger removed).
func (a *esAPI) alertRetire(ctx context.Context, monitorID string, which func(trigger string) bool) error {
	docs, err := a.alertActive(ctx, monitorID)
	if err != nil {
		return err
	}
	for _, d := range docs {
		if !which(d.trigger()) {
			continue
		}
		src := cloneMap(d.src)
		src["state"] = "DELETED"
		if err := a.alertMoveToHistory(ctx, d, src); err != nil {
			return err
		}
	}
	return nil
}

var alertFieldOrder = []string{"id", "version", "monitor_id", "workflow_id", "workflow_name", "associated_alert_ids", "schema_version",
	"monitor_version", "monitor_name", "execution_id", "monitor_user", "trigger_id", "trigger_name", "finding_ids", "related_doc_ids",
	"state", "error_message", "alert_history", "severity", "action_execution_results", "start_time", "last_notification_time",
	"end_time", "acknowledged_time", "agg_alert_content"}

// alertOrdered is an alert in the plugin's field order; withUser keeps
// monitor_user (the stored form).
func alertOrdered(src map[string]any, withUser bool) *jmap {
	j := newJmap()
	for _, k := range alertFieldOrder {
		v, ok := src[k]
		if !ok {
			continue
		}
		if k == "monitor_user" && !withUser {
			continue
		}
		switch k {
		case "alert_history":
			var l []any
			hl, _ := v.([]any)
			for _, e := range hl {
				em, _ := e.(map[string]any)
				l = append(l, jmapOf("timestamp", em["timestamp"], "message", em["message"]))
			}
			if l == nil {
				l = []any{}
			}
			v = l
		case "action_execution_results":
			var l []any
			rl, _ := v.([]any)
			for _, e := range rl {
				em, _ := e.(map[string]any)
				l = append(l, jmapOf("action_id", em["action_id"], "last_execution_time", em["last_execution_time"], "throttled_count", em["throttled_count"]))
			}
			if l == nil {
				l = []any{}
			}
			v = l
		case "agg_alert_content":
			em, _ := v.(map[string]any)
			v = jmapOf("parent_bucket_path", em["parent_bucket_path"], "bucket_keys", em["bucket_keys"], "bucket", em["bucket"])
		case "monitor_user":
			v = canonOrdered(v)
		}
		j.set(k, v)
	}
	return j
}

// alertAlerts is GET _plugins/_alerting/monitors/alerts: alerts of every
// state from the active and history indices.
func (a *esAPI) alertAlerts(q *esReq) error {
	sortField := strOr(q.param("sortString"), "monitor_name.keyword")
	order := strings.ToLower(strOr(q.param("sortOrder"), "asc"))
	size, _ := strconv.Atoi(strOr(q.param("size"), "20"))
	from, _ := strconv.Atoi(strOr(q.param("startIndex"), "0"))
	var filters []any
	if s := q.param("severityLevel"); s != "" && s != "ALL" {
		filters = append(filters, map[string]any{"term": map[string]any{"severity": s}})
	}
	if s := q.param("alertState"); s != "" && s != "ALL" {
		filters = append(filters, map[string]any{"term": map[string]any{"state": s}})
	}
	var mids []any
	for _, p := range []string{"monitorId", "monitorIds"} {
		for _, s := range strings.Split(q.param(p), ",") {
			if s != "" {
				mids = append(mids, s)
			}
		}
	}
	if len(mids) > 0 {
		filters = append(filters, map[string]any{"terms": map[string]any{"monitor_id": mids}})
	}
	var wids []any
	for _, s := range strings.Split(q.param("workflowIds"), ",") {
		if s != "" {
			wids = append(wids, s)
		}
	}
	if len(wids) > 0 {
		filters = append(filters, map[string]any{"terms": map[string]any{"workflow_id": wids}})
	}
	// a workflow's delegate alerts (AUDIT) show only when asked for
	var mustNot []any
	if s := q.param("alertState"); s != "AUDIT" {
		mustNot = append(mustNot, map[string]any{"term": map[string]any{"state": "AUDIT"}})
	}
	var must []any
	if s := q.param("searchString"); strings.TrimSpace(s) != "" {
		must = append(must, map[string]any{"query_string": map[string]any{"query": s,
			"fields": []any{"monitor_name", "trigger_name"}, "default_operator": "AND"}})
	}
	index := strOr(q.param("alertIndex"), alertAllAlerts)
	body := map[string]any{"from": from, "size": size, "version": true, "seq_no_primary_term": true,
		"sort":  []any{map[string]any{sortField: map[string]any{"order": order, "missing": strOr(q.param("missing"), "_last"), "unmapped_type": "keyword"}}},
		"query": map[string]any{"bool": map[string]any{"filter": filters, "must": must, "must_not": mustNot}}}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	exists := false
	for n := range st.indices {
		if strings.HasPrefix(n, ".opendistro-alerting-alert") {
			exists = true
		}
	}
	if !exists {
		return q.ok(jmapOf("alerts", []any{}, "totalAlerts", 0))
	}
	code, m, err := a.plgSearch(q.ctx, index, body)
	if err != nil {
		return err
	}
	if code != 200 {
		return obsCallErr(code, m)
	}
	var alerts []any
	for _, h := range plgHits(m) {
		src, _ := h["_source"].(map[string]any)
		src = cloneMap(src)
		src["id"] = h["_id"]
		src["version"] = h["_version"]
		alerts = append(alerts, alertOrdered(src, false))
	}
	if alerts == nil {
		alerts = []any{}
	}
	total, _ := jsonInt(obsGet(m, "hits.total.value"))
	return q.ok(jmapOf("alerts", alerts, "totalAlerts", total))
}

// alertAcknowledge acknowledges a monitor's ACTIVE alerts.
func (a *esAPI) alertAcknowledge(q *esReq) error {
	id := q.vars["monitorID"]
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	ids, _ := body["alerts"].([]any)
	if len(ids) == 0 {
		return esErr(400, "illegal_argument_exception", "You must provide at least one alert id.")
	}
	docs, err := a.alertActive(q.ctx, id)
	if err != nil {
		return err
	}
	byID := map[string]*alertDoc{}
	for _, d := range docs {
		byID[d.id] = d
	}
	success, failed := []any{}, []any{}
	now := a.plgNow()
	for _, x := range ids {
		aid := fmt.Sprint(x)
		d := byID[aid]
		switch {
		case d == nil:
			failed = append(failed, jmapOf(aid, jmapOf("failed_reason", fmt.Sprintf("Alert: %s does not exist (it may have already completed).", aid))))
		case d.state() == "ACKNOWLEDGED":
			failed = append(failed, jmapOf(aid, jmapOf("failed_reason", "Alert has already been acknowledged.")))
		case d.state() != "ACTIVE":
			failed = append(failed, jmapOf(aid, jmapOf("failed_reason", fmt.Sprintf("Alert: %s must be in state ACTIVE to be acknowledged.", aid))))
		default:
			src := cloneMap(d.src)
			src["state"] = "ACKNOWLEDGED"
			src["acknowledged_time"] = now
			seq, term := d.seq, d.term
			if _, err := a.plgWrite(q.ctx, alertAlertsIdx, OpIndex, d.id, alertOrdered(src, true), &seq, &term); err != nil {
				failed = append(failed, jmapOf(aid, jmapOf("failed_reason", err.Error())))
				continue
			}
			success = append(success, aid)
		}
	}
	return q.ok(jmapOf("success", success, "failed", failed))
}

// ---------------- helpers over stored monitors ----------------

// alertTrig is one trigger of a monitor.
type alertTrig struct {
	typ string
	id  string
	m   map[string]any
}

func alertTriggers(m map[string]any) []alertTrig {
	var out []alertTrig
	l, _ := m["triggers"].([]any)
	for _, t := range l {
		tm, _ := t.(map[string]any)
		for _, typ := range alertTriggerTypes {
			if b, ok := tm[typ].(map[string]any); ok {
				id, _ := b["id"].(string)
				out = append(out, alertTrig{typ: typ, id: id, m: b})
			}
		}
	}
	return out
}

func jsonCompact(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
