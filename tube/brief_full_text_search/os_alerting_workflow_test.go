package brief

import (
	"testing"
	"time"
)

// TestOS_AlertingWorkflowDocLevel: a doc-level delegate within a workflow
// leaves an AUDIT alert per new matching document (finding and doc ids,
// the workflow's id and execution id) and sends nothing itself, the
// chained trigger alerts with those audit alerts associated, and the
// scheduler runs an enabled workflow on its period. (OpenSearch 3.10.1's
// doc-level runner hangs on the shared recording server, so this is
// pinned by hand from the shapes it answered a single probe with.)
func TestOS_AlertingWorkflowDocLevel(t *testing.T) {
	env := newAlertEnv(t)
	alertSetup(env)
	dm := `{"type":"monitor","monitor_type":"doc_level_monitor","name":"alert-wd","enabled":false,"schedule":{"period":{"interval":5,"unit":"MINUTES"}},
		"inputs":[{"doc_level_input":{"description":"","indices":["alert-logs"],"queries":[{"id":"q1","name":"q1","query":"level:\"error\"","tags":["sev1"]}]}}],
		"triggers":[{"document_level_trigger":{"name":"dt","severity":"1","condition":{"script":{"source":"query[tag=sev1]","lang":"painless"}},
		"actions":[{"name":"da","destination_id":"alert-wh","message_template":{"source":"delegate {{ctx.monitor.name}}"}}]}}]}`
	mid := env.must(201, "POST", "/_plugins/_alerting/monitors?refresh=true", dm)["_id"].(string)
	wf := `{"name":"alert-w","workflow_type":"composite","enabled":true,"schedule":{"period":{"interval":1,"unit":"MINUTES"}},
		"inputs":[{"composite_input":{"sequence":{"delegates":[{"order":1,"monitor_id":"` + mid + `"}]}}}],
		"triggers":[{"chained_alert_trigger":{"id":"c1","name":"c","severity":"2","condition":{"script":{"source":"monitor[id=` + mid + `]"}},
		"actions":[{"name":"ca","destination_id":"alert-wh","message_template":{"source":"chained"}}]}}]}`
	wid := env.must(201, "POST", "/_plugins/_alerting/workflows?refresh=true", wf)["_id"].(string)

	env.must(201, "PUT", "/alert-logs/_doc/7?refresh=true", `{"ts":"2026-12-07T00:06:00Z","level":"error","msg":"n","bytes":1,"host":"h2"}`)
	r := env.must(200, "POST", "/_plugins/_alerting/workflows/"+wid+"/_execute", "")
	if get(r, "trigger_results.c1.triggered") != true || jsonStr(get(r, "monitor_run_results.0.input_results.results")) != `[{"q1":["7|alert-logs"]}]` {
		t.Fatalf("run %v", r)
	}
	if h := env.takeHooks(); len(h) != 1 || h[0]["body"] != "chained" {
		t.Fatalf("hooks %v", h)
	}
	al := env.must(200, "GET", "/_plugins/_alerting/workflows/alerts?workflowIds="+wid+"&getAssociatedAlerts=true", "")
	if al["totalAlerts"] != 1.0 || get(al, "alerts.0.trigger_id") != "c1" || get(al, "alerts.0.state") != "ACTIVE" {
		t.Fatalf("alerts %v", al)
	}
	as := get(al, "associatedAlerts").([]any)
	if len(as) != 1 || get(as[0], "state") != "AUDIT" || get(as[0], "monitor_id") != mid || get(as[0], "workflow_id") != wid ||
		jsonStr(get(as[0], "related_doc_ids")) != `["7|alert-logs"]` || len(get(as[0], "finding_ids").([]any)) != 1 ||
		get(as[0], "execution_id") != get(al, "alerts.0.execution_id") || jsonStr(get(al, "alerts.0.associated_alert_ids")) != `["`+get(as[0], "id").(string)+`"]` {
		t.Fatalf("associated %v", as)
	}
	// the delegate's own alerts list no audit alert
	if m := env.must(200, "GET", "/_plugins/_alerting/monitors/alerts?monitorId="+mid, ""); m["totalAlerts"] != 0.0 {
		t.Fatalf("monitor alerts %v", m)
	}
	// nothing new: the chained alert completes
	env.must(200, "POST", "/_plugins/_alerting/workflows/"+wid+"/_execute", "")
	al = env.must(200, "GET", "/_plugins/_alerting/workflows/alerts?workflowIds="+wid, "")
	if get(al, "alerts.0.state") != "COMPLETED" {
		t.Fatalf("after %v", al)
	}
	// the scheduler runs the enabled workflow
	env.must(201, "PUT", "/alert-logs/_doc/8?refresh=true", `{"ts":"2026-12-07T00:07:00Z","level":"error","msg":"m","bytes":1,"host":"h2"}`)
	alertTick(env.a)
	alertAdvance(env.a, 2*time.Minute)
	alertTick(env.a)
	if h := env.takeHooks(); len(h) != 1 || h[0]["body"] != "chained" {
		t.Fatalf("scheduled hooks %v", h)
	}
	// bad conditions are refused
	env.must(400, "POST", "/_plugins/_alerting/workflows", `{"name":"alert-x","schedule":{"period":{"interval":1,"unit":"DAYS"}},
		"inputs":[{"composite_input":{"sequence":{"delegates":[{"order":1,"monitor_id":"`+mid+`"}]}}}],
		"triggers":[{"chained_alert_trigger":{"name":"c","condition":{"script":{"source":"monitor[id=`+mid+`] &&"}}}}]}`)
	env.must(200, "DELETE", "/_plugins/_alerting/workflows/"+wid, "")
	env.must(200, "DELETE", "/_plugins/_alerting/monitors/"+mid, "")
}

func TestOS_AlertingWorkflowCond(t *testing.T) {
	has := map[string]bool{"a": true, "b": false}
	for src, want := range map[string]bool{
		"monitor[id=a]": true, "monitor[id=b]": false, "!monitor[id=b]": true,
		"monitor[id=a] && monitor[id=b]": false, "monitor[id=a] || monitor[id=b]": true,
		"!(monitor[id=a] && monitor[id=b]) && monitor[id= a ]": true, "monitor[id=b] || !monitor[id=a]": false,
	} {
		c, err := wfParseCond(src)
		if err != nil {
			t.Fatalf("%s: %v", src, err)
		}
		if got := c.eval(func(id string) bool { return has[id] }); got != want {
			t.Fatalf("%s: got %v", src, got)
		}
	}
	for _, bad := range []string{"", "monitor[id=a] &&", "monitor[x=a]", "(monitor[id=a]", "monitor[id=a] foo"} {
		if _, err := wfParseCond(bad); err == nil {
			t.Fatalf("%q parsed", bad)
		}
	}
}
