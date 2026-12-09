package brief

import (
	"strings"
	"testing"
)

// from + size past the result window fails every shard: OpenSearch
// reports the illegal_argument_exception under
// search_phase_execution_exception "all shards failed", one failed
// shard per index, the cause nested once more (recorded from 3.10.1;
// OSD's saved objects page shows its message with more than 10000
// saved objects).
func TestOS_ResultWindowEnvelope(t *testing.T) {
	e := newES(t)
	e.os = true
	e.must(200, "PUT", "/rw", `{}`)
	r := e.do("POST", "/rw/_search", `{"from":10000,"size":1000}`)
	er, _ := r.body["error"].(map[string]any)
	if r.status != 400 || er == nil {
		t.Fatalf("%d %s", r.status, r.raw)
	}
	const why = "Result window is too large, from + size must be less than or equal to: [10000] but was [11000]."
	if er["type"] != "search_phase_execution_exception" || er["reason"] != "all shards failed" || er["phase"] != "query" || er["grouped"] != true {
		t.Errorf("envelope %v", er)
	}
	cb, _ := er["caused_by"].(map[string]any)
	if cb == nil || cb["type"] != "illegal_argument_exception" || !strings.HasPrefix(cb["reason"].(string), why) {
		t.Fatalf("caused_by %v", cb)
	}
	if in, _ := cb["caused_by"].(map[string]any); in == nil || in["type"] != "illegal_argument_exception" || in["reason"] != cb["reason"] {
		t.Errorf("caused_by.caused_by %v", cb["caused_by"])
	}
	rc, _ := er["root_cause"].([]any)
	if len(rc) != 1 || rc[0].(map[string]any)["type"] != "illegal_argument_exception" {
		t.Errorf("root_cause %v", rc)
	}
	fs, _ := er["failed_shards"].([]any)
	if len(fs) != 1 || fs[0].(map[string]any)["index"] != "rw" || fs[0].(map[string]any)["reason"].(map[string]any)["type"] != "illegal_argument_exception" {
		t.Errorf("failed_shards %v", fs)
	}
}
