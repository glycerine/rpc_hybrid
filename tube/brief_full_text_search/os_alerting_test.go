package brief

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The alerting plugin (OPENSEARCH_DASH_SPEC §6 item 4). The goldens were
// recorded from OpenSearch 3.10.1 by test_vectors/os_alerting/record.py;
// the rest pins behaviour the recorder cannot (the scheduler, under a
// moved clock) or that hangs a shared OpenSearch (document-level runs,
// whose shapes were read from a dry run there by hand).

// alertGoldenIgnore lists, per scenario and step, what differs by nature:
// Painless exception texts with JVM positions and class names, and the
// plugin's asynchronous sweep of a deleted or changed monitor's alerts
// (Brief moves them at once).
var alertGoldenIgnore = map[string]map[int][]string{
	"query_run": {
		10: {"trigger_results"}, // a condition that does not compile
		11: {"trigger_results"}, // a runtime error: JVM message and position
		56: {"trigger_results"},
		57: {"0.body"},
		58: {""}, // the removed trigger's alert: swept later by OpenSearch
		60: {""}, // the deleted monitor's alerts: moved later by OpenSearch
		62: {""},
	},
	"bucket_run": {
		13: {"", "!status"}, // sort on a text field: OpenSearch refuses (fielddata)
	},
}

func TestOS_AlertingGoldens(t *testing.T) {
	for _, name := range []string{"monitor_crud", "query_run", "bucket_run", "workflow_run"} {
		t.Run(name, func(t *testing.T) {
			env := newAlertEnv(t)
			replayGolden(t, env, "test_vectors/os_alerting/"+name+".json", alertGoldenIgnore[name])
		})
	}
}

// TestOS_AlertingCanonicalQuery: a monitor's search input is stored as
// OpenSearch re-renders it, every default spelled out.
func TestOS_AlertingCanonicalQuery(t *testing.T) {
	raw, err := os.ReadFile("test_vectors/os_alerting/canonical.json")
	if err != nil {
		t.Fatal(err)
	}
	var g struct {
		Cases []struct {
			In  json.RawMessage `json:"in"`
			Out json.RawMessage `json:"out"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	for i, c := range g.Cases {
		var in map[string]any
		decodeJSONNumber(c.In, &in)
		got := normJSON(alertCanonSource(in))
		var want any
		json.Unmarshal(c.Out, &want)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("case %d:\n got  %s\n want %s", i, jsonStr(got), jsonStr(want))
		}
	}
}

// TestOS_AlertingMustache: lang-mustache as alerting renders it, values
// from the plugin's Java maps (pinned against an OpenSearch dry run).
func TestOS_AlertingMustache(t *testing.T) {
	src := map[string]any{}
	decodeJSONNumber([]byte(`{"ts":"2026-12-07T00:03:00Z","level":"warn","msg":"say \"hi\" <b>&amp;","bytes":7.5,"host":"h3"}`), &src)
	ctx := jmapOf("ctx", jmapOf(
		"monitor", jmapOf("name", `x"q`, "enabled", true, "schedule", jmapOf("period", jmapOf("interval", 1, "unit", "Minutes")),
			"inputs", []any{jmapOf("search", jmapOf("indices", []any{"alert-logs"}))}),
		"results", []any{javaHashed(map[string]any{"hits": map[string]any{"total": map[string]any{"value": json.Number("1"), "relation": "eq"},
			"hits": []any{map[string]any{"_id": "4", "_source": src}}}})},
		"alert", nil))
	tmpl := "A={{ctx.results.0.hits.hits.0._source.msg}}|B={{{ctx.results.0.hits.hits.0._source.msg}}}|C={{ctx.results.0.hits.total}}|" +
		"F={{ctx.monitor.name}}|G={{#ctx.results.0.hits.hits}}{{_id}},{{/ctx.results.0.hits.hits}}|H={{^ctx.alert}}noalert{{/ctx.alert}}|" +
		"I={{ctx.results.0.hits.hits.0._source.bytes}}|M={{ctx.error}}|N={{ctx.results.0.hits.hits.0._source}}|O={{ctx.monitor.enabled}}|" +
		"P={{ctx.monitor.inputs.0.search.indices}}|R={{ctx.alert.id}}|L={{ctx.monitor.schedule}}{{! comment }}"
	got, err := renderMustache(tmpl, ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := `A=say \"hi\" <b>&amp;|B=say "hi" <b>&amp;|C={value=1, relation=eq}|F=x\"q|G=4,|H=noalert|I=7.5|M=|` +
		`N={msg=say \"hi\" <b>&amp;, level=warn, bytes=7.5, host=h3, ts=2026-12-07T00:03:00Z}|O=true|P={0=alert-logs}|R=|L={period={interval=1, unit=Minutes}}`
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if _, err := renderMustache("{{#a}}x", nil); err == nil {
		t.Fatal("unclosed section accepted")
	}
}

// alertSetup makes the alert-logs index and a webhook channel.
func alertSetup(env *alertEnv) {
	env.must(200, "PUT", "/alert-logs", `{"mappings":{"properties":{"ts":{"type":"date"},"level":{"type":"keyword"},"msg":{"type":"text"},"bytes":{"type":"double"},"host":{"type":"keyword"}}}}`)
	for i, d := range []string{
		`{"ts":"2026-12-07T00:00:00Z","level":"error","msg":"disk full","bytes":100,"host":"h1"}`,
		`{"ts":"2026-12-07T00:01:00Z","level":"info","msg":"ok","bytes":50,"host":"h2"}`,
		`{"ts":"2026-12-07T00:02:00Z","level":"error","msg":"cpu hot","bytes":70,"host":"h1"}`,
		`{"ts":"2026-12-07T00:03:00Z","level":"warn","msg":"say","bytes":7.5,"host":"h3"}`,
	} {
		env.must(201, "PUT", "/alert-logs/_doc/"+string(rune('1'+i))+"?refresh=true", d)
	}
	env.must(200, "POST", "/_plugins/_notifications/configs", `{"config_id":"alert-wh","config":{"name":"alert wh","config_type":"webhook","webhook":{"url":"`+env.hook.URL+`/hook"}}}`)
}

// TestOS_AlertingScheduler: enabled monitors run on their schedule, on
// the alerting clock; a disabled one never runs; throttling holds across
// scheduled runs.
func TestOS_AlertingScheduler(t *testing.T) {
	env := newAlertEnv(t)
	alertSetup(env)
	mk := func(name string, enabled bool, sched, extra string) string {
		b := env.must(201, "POST", "/_plugins/_alerting/monitors?refresh=true", `{"type":"monitor","monitor_type":"query_level_monitor","name":"`+name+`",
			"enabled":`+map[bool]string{true: "true", false: "false"}[enabled]+`,"schedule":`+sched+`,
			"inputs":[{"search":{"indices":["alert-logs"],"query":{"size":0,"query":{"term":{"level":"error"}},"aggs":{"mx":{"max":{"field":"bytes"}}}}}}],
			"triggers":[{"query_level_trigger":{"name":"t","severity":"1","condition":{"script":{"source":"ctx.results[0].hits.total.value > 1 && ctx.results[0].aggregations.mx.value / 2 >= 50"}},
			"actions":[{"name":"a","destination_id":"alert-wh","message_template":{"source":"`+name+` {{ctx.results.0.hits.total.value}} {{ctx.results.0.aggregations.mx.value}}"}`+extra+`}]}}]}`)
		return b["_id"].(string)
	}
	m1 := mk("alert-s1", true, `{"period":{"interval":10,"unit":"MINUTES"}}`, "")
	mk("alert-s2", false, `{"period":{"interval":1,"unit":"MINUTES"}}`, "")
	m3 := mk("alert-s3", true, `{"period":{"interval":1,"unit":"MINUTES"}}`, `,"throttle_enabled":true,"throttle":{"value":3,"unit":"MINUTES"}`)
	m4 := mk("alert-s4", true, `{"cron":{"expression":"*/5 * * * *","timezone":"UTC"}}`, "")
	tick := func() []string {
		if err := alertTick(env.a); err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, h := range env.takeHooks() {
			out = append(out, h["body"].(string))
		}
		return out
	}
	if got := tick(); len(got) != 0 {
		t.Fatalf("nothing is due yet: %v", got)
	}
	count := map[string]int{}
	for i := 0; i < 12; i++ { // 12 minutes
		alertAdvance(env.a, time.Minute)
		for _, b := range tick() {
			count[strings.Fields(b)[0]]++
			if !strings.HasSuffix(b, " 2 100.0") {
				t.Fatalf("message %q", b)
			}
		}
	}
	if count["alert-s1"] != 1 || count["alert-s2"] != 0 || count["alert-s4"] < 2 || count["alert-s4"] > 3 {
		t.Fatalf("runs %v", count)
	}
	// s3 runs every minute, its action at most every 3 minutes
	if count["alert-s3"] < 3 || count["alert-s3"] > 5 {
		t.Fatalf("throttled runs %v", count)
	}
	al := env.must(200, "GET", "/_plugins/_alerting/monitors/alerts?monitorId="+m3, "")
	if al["totalAlerts"] != 1.0 || get(al, "alerts.0.state") != "ACTIVE" || get(al, "alerts.0.action_execution_results.0.throttled_count").(float64) < 6 {
		t.Fatalf("alert %v", al)
	}
	for _, id := range []string{m1, m4} {
		al := env.must(200, "GET", "/_plugins/_alerting/monitors/alerts?monitorId="+id, "")
		if al["totalAlerts"] != 1.0 {
			t.Fatalf("alerts of %s: %v", id, al)
		}
	}
	// disabling stops the runs
	env.must(200, "PUT", "/_plugins/_alerting/monitors/"+m3, `{"type":"monitor","name":"alert-s3","enabled":false,"schedule":{"period":{"interval":1,"unit":"MINUTES"}},
		"inputs":[{"search":{"indices":["alert-logs"],"query":{"size":0}}}],"triggers":[]}`)
	alertAdvance(env.a, 2*time.Minute)
	for _, b := range tick() {
		if strings.HasPrefix(b, "alert-s3") {
			t.Fatalf("disabled monitor ran: %s", b)
		}
	}
	// its trigger is gone: the alert went to history as DELETED
	al = env.must(200, "GET", "/_plugins/_alerting/monitors/alerts?monitorId="+m3, "")
	if get(al, "alerts.0.state") != "DELETED" {
		t.Fatalf("alert %v", al)
	}
}

// TestOS_AlertingDocLevel: a document-level monitor's dry run shape (as
// OpenSearch 3.10.1 answers it), and real runs that alert once per new
// matching document.
func TestOS_AlertingDocLevel(t *testing.T) {
	env := newAlertEnv(t)
	alertSetup(env)
	dm := `{"type":"monitor","monitor_type":"doc_level_monitor","name":"alert-d","enabled":false,"schedule":{"period":{"interval":5,"unit":"MINUTES"}},
		"inputs":[{"doc_level_input":{"description":"","indices":["alert-logs"],"queries":[{"id":"q1","name":"q1","query":"level:\"error\"","tags":["sev1"]},{"id":"q2","name":"q2","query":"host:\"h3\"","tags":[]}]}}],
		"triggers":[{"document_level_trigger":{"name":"dt","severity":"1","condition":{"script":{"source":"query[name=q1] || query[tag=sev1]","lang":"painless"}},
		"actions":[{"name":"da","destination_id":"alert-wh","message_template":{"source":"{{ctx.monitor.name}} docs={{#ctx.alerts}}{{related_doc_ids}};{{/ctx.alerts}}"}}]}}]}`
	r := env.must(200, "POST", "/_plugins/_alerting/monitors/_execute?dryrun=true", dm)
	jsonEq(t, get(r, "input_results"), `{"results":[{"q1":["1|alert-logs","3|alert-logs"],"q2":["4|alert-logs"]}],"ppl_query_results":[],"ppl_num_results":null,"error":null}`)
	var tr map[string]any
	for _, v := range r["trigger_results"].(map[string]any) {
		tr = v.(map[string]any)
	}
	if tr["name"] != "dt" || jsonStr(tr["triggeredDocs"]) != `["1|alert-logs","3|alert-logs"]` || len(tr["action_results"].(map[string]any)) != 2 {
		t.Fatalf("trigger result %v", tr)
	}
	var msgs []string
	for _, ar := range tr["action_results"].(map[string]any) {
		for _, x := range ar.(map[string]any) {
			msgs = append(msgs, get(x, "output.message").(string))
		}
	}
	if !(len(msgs) == 2 && (msgs[0] == "alert-d docs=1|alert-logs;" || msgs[1] == "alert-d docs=1|alert-logs;")) {
		t.Fatalf("messages %v", msgs)
	}
	if h := env.takeHooks(); len(h) != 0 {
		t.Fatalf("dry run sent %v", h)
	}
	// saved: documents present at creation are not evaluated
	id := env.must(201, "POST", "/_plugins/_alerting/monitors?refresh=true", dm)["_id"].(string)
	r = env.must(200, "POST", "/_plugins/_alerting/monitors/"+id+"/_execute", "")
	if jsonStr(get(r, "input_results.results")) != `[{"q1":[],"q2":[]}]` {
		t.Fatalf("first run %v", r["input_results"])
	}
	env.must(201, "PUT", "/alert-logs/_doc/6?refresh=true", `{"ts":"2026-12-07T00:05:00Z","level":"error","msg":"new","bytes":1,"host":"h2"}`)
	r = env.must(200, "POST", "/_plugins/_alerting/monitors/"+id+"/_execute", "")
	if jsonStr(get(r, "input_results.results")) != `[{"q1":["6|alert-logs"],"q2":[]}]` {
		t.Fatalf("second run %v", r["input_results"])
	}
	if h := env.takeHooks(); len(h) != 1 || h[0]["body"] != "alert-d docs=6|alert-logs;" {
		t.Fatalf("hooks %v", h)
	}
	al := env.must(200, "GET", "/_plugins/_alerting/monitors/alerts?monitorId="+id, "")
	if al["totalAlerts"] != 1.0 || jsonStr(get(al, "alerts.0.related_doc_ids")) != `["6|alert-logs"]` || get(al, "alerts.0.state") != "ACTIVE" {
		t.Fatalf("alerts %v", al)
	}
	// nothing new: no alerts, no messages
	r = env.must(200, "POST", "/_plugins/_alerting/monitors/"+id+"/_execute", "")
	if jsonStr(get(r, "input_results.results")) != `[{"q1":[],"q2":[]}]` || len(env.takeHooks()) != 0 {
		t.Fatalf("third run %v", r["input_results"])
	}
}

// TestOS_AlertingOSDQueries: the searches OSD's alertingDashboards sends
// (MonitorService.getMonitors and getMonitor) answer without error.
func TestOS_AlertingOSDQueries(t *testing.T) {
	env := newAlertEnv(t)
	alertSetup(env)
	// before any monitor exists: the empty search answer
	b := env.must(200, "POST", "/_plugins/_alerting/monitors/_search", `{"query":{"match_all":{}}}`)
	if get(b, "hits.total.value") != 0.0 {
		t.Fatalf("empty %v", b)
	}
	id := env.must(201, "POST", "/_plugins/_alerting/monitors?refresh=true", `{"type":"monitor","name":"alert-osd","schedule":{"period":{"interval":1,"unit":"DAYS"}},
		"inputs":[{"search":{"indices":["alert-logs"],"query":{"size":0,"query":{"match_all":{}}}}}],
		"triggers":[{"query_level_trigger":{"name":"t","severity":"1","condition":{"script":{"source":"return true"}},"actions":[]}}],
		"ui_metadata":{"schedule":{"frequency":"interval"}}}`)["_id"].(string)
	env.must(200, "POST", "/_plugins/_alerting/monitors/"+id+"/_execute", "")
	b = env.must(200, "POST", "/_plugins/_alerting/monitors/_search", `{"seq_no_primary_term":true,"version":true,"size":1000,
		"sort":[{"monitor.name.keyword":"asc"}],"query":{"bool":{"should":[],"minimum_should_match":0,"must":[{"match_all":{}}]}},
		"aggregations":{"associated_composite_monitors":{"nested":{"path":"workflow.inputs.composite_input.sequence.delegates"},
		"aggs":{"monitor_ids":{"terms":{"field":"workflow.inputs.composite_input.sequence.delegates.monitor_id"}}}}}}`)
	if get(b, "hits.hits.0._id") != id || get(b, "hits.hits.0._source.name") != "alert-osd" || get(b, "hits.hits.0._source.ui_metadata.schedule.frequency") != "interval" {
		t.Fatalf("search %v", b)
	}
	b = env.must(200, "POST", "/_plugins/_alerting/monitors/_search?index=.opendistro-alerting-alert*", `{"size":0,"query":{"terms":{"monitor_id":["`+id+`"]}},
		"aggregations":{"uniq_monitor_ids":{"terms":{"field":"monitor_id","size":20},"aggregations":{
		"active":{"filter":{"term":{"state":"ACTIVE"}}},"acknowledged":{"filter":{"term":{"state":"ACKNOWLEDGED"}}},
		"errors":{"filter":{"term":{"state":"ERROR"}}},
		"ignored":{"filter":{"bool":{"filter":{"term":{"state":"COMPLETED"}},"must_not":{"exists":{"field":"acknowledged_time"}}}}},
		"last_notification_time":{"max":{"field":"last_notification_time"}},
		"latest_alert":{"top_hits":{"size":1,"sort":[{"start_time":{"order":"desc"}}],"_source":{"includes":["last_notification_time","trigger_name"]}}}}}}}`)
	if get(b, "aggregations.uniq_monitor_ids.buckets.0.key") != id || get(b, "aggregations.uniq_monitor_ids.buckets.0.active.doc_count") != 1.0 ||
		get(b, "aggregations.uniq_monitor_ids.buckets.0.latest_alert.hits.hits.0._source.trigger_name") != "t" {
		t.Fatalf("alert aggs %v", b)
	}
	b = env.must(200, "POST", "/_plugins/_alerting/monitors/_search?index=.opendistro-alerting-alert*", `{"size":0,"query":{"bool":{"must":{"term":{"monitor_id":"`+id+`"}}}},
		"aggs":{"active_count":{"terms":{"field":"state"}},"24_hour_count":{"date_range":{"field":"start_time","ranges":[{"from":"now-24h/h"}]}}}}`)
	if get(b, "aggregations.active_count.buckets.0.key") != "ACTIVE" {
		t.Fatalf("monitor aggs %v", b)
	}
	env.must(200, "GET", "/_plugins/_alerting/destinations", "")
	// _cat/plugins lists the engines
	cat := string(env.do("GET", "/_cat/plugins", "").raw)
	for _, c := range []string{"opensearch-alerting", "opensearch-notifications", "opensearch-notifications-core", "opensearch-job-scheduler"} {
		if !strings.Contains(cat, c) {
			t.Fatalf("_cat/plugins lacks %s: %s", c, cat)
		}
	}
}

// TestOS_AlertingBackgroundRunner: without the manual switch the
// controller's scheduler runs due monitors by itself.
func TestOS_AlertingBackgroundRunner(t *testing.T) {
	env := newAlertEnv(t)
	alertSetup(env)
	// the scheduler runs on the controller: drive that node's API
	var ctl *esAPI
	for deadline := time.Now().Add(10 * time.Second); ctl == nil && time.Now().Before(deadline); {
		for _, id := range []NodeID{"a", "b", "c"} {
			if n := env.c.node(id); n != nil && n.IsController() {
				ctl = NewESHandler(n, ESConfig{}).(*esAPI)
			}
		}
		if ctl == nil {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if ctl == nil {
		t.Fatal("no controller")
	}
	env.must(201, "POST", "/_plugins/_alerting/monitors?refresh=true", `{"type":"monitor","name":"alert-bg","schedule":{"period":{"interval":1,"unit":"MINUTES"}},
		"inputs":[{"search":{"indices":["alert-logs"],"query":{"size":0}}}],
		"triggers":[{"query_level_trigger":{"name":"t","severity":"1","condition":{"script":{"source":"return true"}},
		"actions":[{"name":"a","destination_id":"alert-wh","message_template":{"source":"bg {{ctx.monitor.name}}"}}]}}]}`)
	alertAdvance(ctl, 61*time.Second)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, h := range env.takeHooks() {
			if h["body"] == "bg alert-bg" {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("the scheduler did not run the monitor")
}
