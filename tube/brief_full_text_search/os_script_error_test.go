package brief

import "testing"

// A script that fails in a search fails every shard: OpenSearch reports
// the script_exception (400) under search_phase_execution_exception
// "all shards failed", as root cause, cause and each failed shard's
// reason (recorded from 3.10.1). OSD shows the script's error from
// there.
func TestOS_ScriptErrorEnvelope(t *testing.T) {
	e := newES(t)
	e.os = true
	e.must(200, "PUT", "/se", `{"mappings":{"properties":{"n":{"type":"long"}}}}`)
	e.must(201, "POST", "/se/_doc/1?refresh=true", `{"n":1}`)
	r := e.do("POST", "/se/_search", `{"size":0,"aggs":{"x":{"terms":{"script":{"source":"doc['n'].value +* ","lang":"painless"}}}}}`)
	er, _ := r.body["error"].(map[string]any)
	if r.status != 400 || er == nil {
		t.Fatalf("%d %s", r.status, r.raw)
	}
	if er["type"] != "search_phase_execution_exception" || er["reason"] != "all shards failed" || er["phase"] != "query" || er["grouped"] != true {
		t.Errorf("envelope %v", er)
	}
	cb, _ := er["caused_by"].(map[string]any)
	if cb == nil || cb["type"] != "script_exception" || cb["reason"] != "compile error" || cb["lang"] != "painless" {
		t.Errorf("caused_by %v", cb)
	}
	rc, _ := er["root_cause"].([]any)
	if len(rc) != 1 || rc[0].(map[string]any)["type"] != "script_exception" || rc[0].(map[string]any)["caused_by"] != nil {
		t.Errorf("root_cause %v", rc)
	}
	fs, _ := er["failed_shards"].([]any)
	if len(fs) != 1 {
		t.Fatalf("failed_shards %v", fs)
	}
	f := fs[0].(map[string]any)
	if f["index"] != "se" || f["shard"] != float64(0) || f["node"] == nil || f["reason"].(map[string]any)["type"] != "script_exception" {
		t.Errorf("failed shard %v", f)
	}
}
