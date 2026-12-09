package brief

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

// _reindex as OpenSearch 3.10.1 answers it (recorded): OSD's saved
// objects migration converts a concrete .kibana index to an alias with
// POST /_reindex?wait_for_completion=false and polls GET /_tasks/{id};
// Index Management's Reindex page calls it too.
func TestOS_Reindex(t *testing.T) {
	e := newES(t)
	e.os = true
	e.must(200, "POST", "/_bulk?refresh=true", `{"index":{"_index":"rsrc","_id":"1"}}
{"n":1,"t":"a"}
{"index":{"_index":"rsrc","_id":"2"}}
{"n":2,"t":"b"}
{"index":{"_index":"rsrc","_id":"3"}}
{"n":3,"t":"c"}
`)
	counts := func(b map[string]any) string {
		return fmt.Sprintf("total=%v created=%v updated=%v deleted=%v noops=%v conflicts=%v failures=%v",
			b["total"], b["created"], b["updated"], b["deleted"], b["noops"], b["version_conflicts"], len(b["failures"].([]any)))
	}
	for _, c := range []struct{ body, want string }{
		{`{"source":{"index":"rsrc"},"dest":{"index":"rdst"}}`, "total=3 created=3 updated=0 deleted=0 noops=0 conflicts=0 failures=0"},
		{`{"source":{"index":"rsrc","query":{"range":{"n":{"gte":2}}}},"dest":{"index":"rdst"}}`, "total=2 created=0 updated=2 deleted=0 noops=0 conflicts=0 failures=0"},
		{`{"source":{"index":"rsrc"},"dest":{"index":"rdst","op_type":"create"},"conflicts":"proceed"}`, "total=3 created=0 updated=0 deleted=0 noops=0 conflicts=3 failures=0"},
		{`{"source":{"index":"rsrc","_source":["n"]},"dest":{"index":"rdst2"},"max_docs":3,
		   "script":{"source":"if (ctx._source.n == 2) { ctx.op = \"noop\" } else { ctx._source.m = ctx._source.n * 10 }","lang":"painless"}}`,
			"total=3 created=2 updated=0 deleted=0 noops=1 conflicts=0 failures=0"},
	} {
		if got := counts(e.must(200, "POST", "/_reindex?refresh=true", c.body)); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.body, got, c.want)
		}
	}
	b := e.must(200, "POST", "/rdst2/_search", `{"sort":["n"]}`)
	raw, _ := json.Marshal(b["hits"].(map[string]any)["hits"])
	var hits []struct {
		ID  string         `json:"_id"`
		Src map[string]any `json:"_source"`
	}
	json.Unmarshal(raw, &hits)
	if len(hits) != 2 || hits[0].ID != "1" || fmt.Sprint(hits[0].Src) != "map[m:10 n:1]" || fmt.Sprint(hits[1].Src) != "map[m:30 n:3]" {
		t.Errorf("rdst2: %s", raw)
	}
	if n := e.must(200, "POST", "/rdst/_count", "")["count"]; fmt.Sprint(n) != "3" {
		t.Errorf("rdst count %v", n)
	}
	e.mustErr(404, "index_not_found_exception", "POST", "/_reindex", `{"source":{"index":"nope"},"dest":{"index":"x"}}`)
	e.mustErr(400, "action_request_validation_exception", "POST", "/_reindex", `{"source":{"index":"rsrc"}}`)

	// the migration's form: a task, polled until completed
	tb := e.must(200, "POST", "/_reindex?wait_for_completion=false&refresh=true", `{"source":{"index":"rsrc","size":100},"dest":{"index":"rdst3"}}`)
	id, _ := tb["task"].(string)
	if id == "" {
		t.Fatalf("no task: %v", tb)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		g := e.must(200, "GET", "/_tasks/"+id, "")
		if g["completed"] == true {
			task := g["task"].(map[string]any)
			resp, _ := g["response"].(map[string]any)
			if task["action"] != "indices:data/write/reindex" || task["description"] != "reindex from [rsrc] to [rdst3]" || resp == nil || fmt.Sprint(resp["created"]) != "3" {
				t.Errorf("task: %v", g)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("task not completed: %v", g)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
