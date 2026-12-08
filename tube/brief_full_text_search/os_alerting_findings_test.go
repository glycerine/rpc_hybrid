package brief

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestOS_AlertingFindings: a saved doc-level monitor's run writes one
// finding per new document any query matched, triggered or not, into
// .opensearch-alerting-finding-history-write; each alert names its
// document's finding. GET /_plugins/_alerting/findings/_search answers
// them sorted by id, with their documents. Shapes as OpenSearch 3.10.1
// answered (doc-level runs are not recorded: see record.py).
func TestOS_AlertingFindings(t *testing.T) {
	env := newAlertEnv(t)
	alertSetup(env)
	// before any finding: none, and no finding index
	r := env.must(200, "GET", "/_plugins/_alerting/findings/_search", "")
	jsonEq(t, r, `{"total_findings":0,"findings":[]}`)
	dm := `{"type":"monitor","monitor_type":"doc_level_monitor","name":"alert-f","enabled":false,"schedule":{"period":{"interval":5,"unit":"MINUTES"}},
		"inputs":[{"doc_level_input":{"description":"","indices":["alert-logs"],"queries":[
		{"id":"q1","name":"errs","query":"level:\"error\"","tags":["t1"]},
		{"id":"q2","name":"infos","query":"level:\"info\"","tags":["t2"]},
		{"id":"q3","name":"h2","query":"host:\"h2\"","tags":[]}]}}],
		"triggers":[{"document_level_trigger":{"name":"dt","severity":"1","condition":{"script":{"source":"query[tag=t1]","lang":"painless"}},"actions":[]}}]}`
	// a dry run writes no finding
	env.must(200, "POST", "/_plugins/_alerting/monitors/_execute?dryrun=true", dm)
	id := env.must(201, "POST", "/_plugins/_alerting/monitors?refresh=true", dm)["_id"].(string)
	env.must(200, "POST", "/_plugins/_alerting/monitors/"+id+"/_execute", "")
	r = env.must(200, "GET", "/_plugins/_alerting/findings/_search", "")
	jsonEq(t, r, `{"total_findings":0,"findings":[]}`)

	env.must(201, "PUT", "/alert-logs/_doc/6?refresh=true", `{"level":"error","msg":"m6","host":"h2"}`)
	env.must(201, "PUT", "/alert-logs/_doc/7?refresh=true", `{"level":"info","msg":"m7","host":"h1"}`)
	env.must(201, "PUT", "/alert-logs/_doc/8?refresh=true", `{"level":"warn","msg":"m8","host":"h9"}`)
	env.must(200, "POST", "/_plugins/_alerting/monitors/"+id+"/_execute", "")
	r = env.must(200, "GET", "/_plugins/_alerting/findings/_search", "")
	if r["total_findings"] != 2.0 {
		t.Fatalf("findings %v", r)
	}
	fs := r["findings"].([]any)
	byDoc := map[string]map[string]any{}
	prev := ""
	for _, f := range fs {
		fd := get(f, "finding").(map[string]any)
		if fid := fd["id"].(string); fid < prev {
			t.Fatalf("not sorted by id: %v", r)
		} else {
			prev = fid
		}
		doc := get(fd, "related_doc_ids.0").(string)
		byDoc[doc] = f.(map[string]any)
		if jsonStr(fd["correlated_doc_ids"]) != `["`+doc+`"]` || fd["monitor_id"] != id || fd["monitor_name"] != "alert-f" || fd["index"] != "alert-logs" {
			t.Fatalf("finding %v", fd)
		}
		if _, ok := fd["timestamp"].(float64); !ok || !strings.HasPrefix(fd["execution_id"].(string), id+"_") {
			t.Fatalf("finding timestamp/execution_id %v", fd)
		}
	}
	six, seven := byDoc["6"], byDoc["7"]
	if six == nil || seven == nil {
		t.Fatalf("findings for docs %v", r)
	}
	jsonEq(t, get(six, "finding.queries"), `[{"id":"q1","name":"errs","fields":[],"query":"level:\"error\"","tags":["t1"],"query_field_names":[]},
		{"id":"q3","name":"h2","fields":[],"query":"host:\"h2\"","tags":[],"query_field_names":[]}]`)
	jsonEq(t, get(seven, "finding.queries"), `[{"id":"q2","name":"infos","fields":[],"query":"level:\"info\"","tags":["t2"],"query_field_names":[]}]`)
	// the document is its source as a JSON string (OpenSearch keeps the
	// indexed key order; Brief stores sources with sorted keys)
	dl := get(six, "document_list.0").(map[string]any)
	if dl["index"] != "alert-logs" || dl["id"] != "6" || dl["found"] != true {
		t.Fatalf("document_list %v", dl)
	}
	var doc any
	if err := json.Unmarshal([]byte(dl["document"].(string)), &doc); err != nil {
		t.Fatalf("document %v: %v", dl["document"], err)
	}
	jsonEq(t, doc, `{"level":"error","msg":"m6","host":"h2"}`)

	// the alert (doc 6 triggered; 7 did not) names 6's finding
	al := env.must(200, "GET", "/_plugins/_alerting/monitors/alerts?monitorId="+id, "")
	if al["totalAlerts"] != 1.0 || jsonStr(get(al, "alerts.0.finding_ids")) != `["`+get(six, "finding.id").(string)+`"]` {
		t.Fatalf("alerts %v", al)
	}

	// filters and paging
	sixID := get(six, "finding.id").(string)
	for _, c := range []struct {
		q    string
		want int
		n    int
	}{
		{"findingId=" + sixID, 1, 1},
		{"searchString=infos", 1, 1},
		{"searchString=t1", 1, 1},
		{"searchString=er*", 1, 1},
		{"searchString=alert-f", 2, 2},
		{"searchString=" + id, 2, 2},
		{"searchString=error", 0, 0}, // the query text is not searched
		{"size=0", 2, 0},
		{"startIndex=1", 2, 1},
		{"sortString=timestamp&sortOrder=desc&missing=_last", 2, 2},
	} {
		r := env.must(200, "GET", "/_plugins/_alerting/findings/_search?"+c.q, "")
		if r["total_findings"] != float64(c.want) || len(r["findings"].([]any)) != c.n {
			t.Errorf("%s: %v", c.q, r)
		}
	}
	e := env.do("GET", "/_plugins/_alerting/findings/_search?monitorId=x", "")
	if e.status != 400 || !strings.Contains(string(e.raw), "contains unrecognized parameter: [monitorId]") {
		t.Errorf("unknown parameter: %d %s", e.status, e.raw)
	}
	e = env.do("GET", "/_plugins/_alerting/findings/_search?size=x", "")
	if e.status != 400 || !strings.Contains(string(e.raw), "Failed to parse int parameter [size] with value [x]") {
		t.Errorf("bad size: %d %s", e.status, e.raw)
	}
}
