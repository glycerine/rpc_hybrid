package brief

import (
	"strings"
	"testing"
	"time"
)

// The _cat tables OpenSearch 3.10.1 has beyond OSD's boot (§7): their
// columns, aliases, help, defaults and errors as the reference server
// gives them (test_vectors/os_list_cat/), with Brief's values.

func TestOS_CatMoreHelp(t *testing.T) {
	e := newOS(t)
	for _, name := range []string{"allocation", "count", "fielddata", "nodeattrs", "pending_tasks", "repositories",
		"segment_replication", "segments", "tasks", "thread_pool"} {
		if got := osCatText(t, e, "/_cat/"+name+"?help"); got != listGolden(t, "help_"+name+".txt") {
			t.Fatalf("%s help:\n%s", name, got)
		}
	}
	if got := osCatText(t, e, "/_cat/pit_segments/_all?help"); got != listGolden(t, "help_segments.txt") {
		t.Fatalf("pit_segments help:\n%s", got)
	}
}

// osHeader is a table's header line with v.
func osHeader(t *testing.T, e *esClient, path string) string {
	t.Helper()
	got := osCatText(t, e, path)
	return strings.Fields(strings.SplitN(got, "\n", 2)[0])[0] + " " + strings.Join(strings.Fields(strings.SplitN(got, "\n", 2)[0])[1:], " ")
}

func TestOS_CatMoreDefaults(t *testing.T) {
	e := newOS(t)
	for name, path := range map[string]string{
		"allocation":          "/_cat/allocation?v",
		"segment_replication": "/_cat/segment_replication?v",
		"segments":            "/_cat/segments?v",
		"count":               "/_cat/count?v",
		"thread_pool":         "/_cat/thread_pool?v",
		"fielddata":           "/_cat/fielddata?v",
		"pending_tasks":       "/_cat/pending_tasks?v",
		"repositories":        "/_cat/repositories?v",
		"tasks":               "/_cat/tasks?v",
		"nodeattrs":           "/_cat/nodeattrs?v",
	} {
		want := strings.Join(strings.Fields(listGolden(t, "def_"+name+".txt")), " ")
		if got := osHeader(t, e, path); got != want {
			t.Fatalf("%s: %q, want %q", name, got, want)
		}
	}
}

func TestOS_CatMoreCount(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/cnt-a", `{"settings":{"index.number_of_shards":2}}`)
	e.must(200, "PUT", "/cnt-b", ``)
	for i, x := range []string{"1", "2", "2"} {
		e.must(201, "PUT", "/cnt-a/_doc/"+string(rune('a'+i))+"?refresh=true", `{"x":`+x+`}`)
	}
	e.must(201, "PUT", "/cnt-b/_doc/1?refresh=true", `{"x":2}`)
	rows := osCatJSON(t, e, "/_cat/count/cnt-*?format=json")
	r := rows[0].(map[string]any)
	if len(rows) != 1 || r["count"] != "4" || len(r["timestamp"].(string)) != 8 || len(r["epoch"].(string)) != 10 {
		t.Fatalf("count: %v", rows)
	}
	if r := osCatJSON(t, e, "/_cat/count/cnt-a?format=json&q=x:2")[0].(map[string]any); r["count"] != "2" {
		t.Fatalf("q: %v", r)
	}
	if r := osCatJSON(t, e, "/_cat/count?format=json&h=dc")[0].(map[string]any); r["dc"] != "4" || len(r) != 1 {
		t.Fatalf("all: %v", r)
	}
	if r := osCatJSON(t, e, "/_cat/count/none*?format=json")[0].(map[string]any); r["count"] != "0" {
		t.Fatalf("none*: %v", r)
	}
	r2 := e.do("GET", "/_cat/count/cnt-a?format=json", `{"query":{"term":{"x":1}}}`)
	if r2.status != 200 || !strings.Contains(string(r2.raw), `"count":"1"`) {
		t.Fatalf("body query: %d %s", r2.status, r2.raw)
	}
	e.mustErr(404, "index_not_found_exception", "GET", "/_cat/count/nope", "")
	b := e.mustErr(400, "illegal_argument_exception", "GET", "/_cat/count/cnt-a?df=x", "")
	if r := b["reason"]; r != "request [/_cat/count/cnt-a] contains unrecognized parameter: [df]" {
		t.Fatal(r)
	}
}

// TestOS_CatMoreSegments: Brief has no Lucene segments; a shard copy
// holding documents is reported as one segment "_0" (OpenSearch lists no
// segment for an empty copy).
func TestOS_CatMoreSegments(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/seg-a", `{"settings":{"index.number_of_shards":2}}`)
	e.must(201, "PUT", "/seg-a/_doc/1?refresh=true&routing=r", `{"x":1}`)
	var rows []any
	eventuallyFor(t, 10*time.Second, "three copies with the doc", func() bool {
		rows = osCatJSON(t, e, "/_cat/segments/seg-a?format=json")
		return len(rows) == 3
	})
	p := 0
	for _, x := range rows {
		r := x.(map[string]any)
		if r["prirep"] == "p" {
			p++
		}
		if r["index"] != "seg-a" || r["segment"] != "_0" || r["generation"] != "0" || r["docs.count"] != "1" ||
			r["docs.deleted"] != "0" || r["size"] != "0b" || r["searchable"] != "true" || r["compound"] != "true" ||
			r["ip"] == nil || r["id"] != nil || len(r) != 14 {
			t.Fatalf("row: %v", r)
		}
	}
	if p != 1 {
		t.Fatalf("primaries: %v", rows)
	}
	if rows := osCatJSON(t, e, "/_cat/segments?format=json&h=index,id"); len(rows) != 3 || rows[0].(map[string]any)["id"] == nil {
		t.Fatalf("all: %v", rows)
	}
	e.mustErr(404, "index_not_found_exception", "GET", "/_cat/segments/nope", "")
}

func TestOS_CatMorePitSegments(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/pseg", `{"settings":{"index.number_of_shards":2}}`)
	e.must(201, "PUT", "/pseg/_doc/1?refresh=true", `{"x":1}`)
	pit := e.must(200, "POST", "/pseg/_search/point_in_time?keep_alive=1m", "")["pit_id"].(string)

	for _, body := range []string{`{"pit_id":"` + pit + `"}`, `{"pit_id":["` + pit + `"]}`} {
		r := e.do("GET", "/_cat/pit_segments?format=json", body)
		if r.status != 200 || strings.Count(string(r.raw), `"segment":"_0"`) != 1 || !strings.Contains(string(r.raw), `"prirep":"p"`) {
			t.Fatalf("%s: %d %s", body, r.status, r.raw)
		}
	}
	rows := osCatJSON(t, e, "/_cat/pit_segments/_all?format=json")
	if len(rows) != 1 || rows[0].(map[string]any)["docs.count"] != "1" || rows[0].(map[string]any)["index"] != "pseg" {
		t.Fatalf("_all: %v", rows)
	}
	for body, typ := range map[string]string{
		``:                  "action_request_validation_exception",
		`{}`:                "action_request_validation_exception",
		`{"pit_id":[]}`:     "action_request_validation_exception",
		`{"pit_id":"junk"}`: "illegal_argument_exception",
		`{"foo":1}`:         "illegal_argument_exception",
	} {
		e.mustErr(400, typ, "GET", "/_cat/pit_segments", body)
	}
	e.must(405, "POST", "/_cat/pit_segments", `{"pit_id":"`+pit+`"}`)
	// a closed PIT has no segments
	e.must(200, "DELETE", "/_search/point_in_time", `{"pit_id":"`+pit+`"}`)
	if got := osCatText(t, e, "/_cat/pit_segments/_all?v"); got != "index shard prirep ip segment generation docs.count docs.deleted size size.memory committed searchable version compound\n" {
		t.Fatalf("closed _all: %q", got)
	}
	if r := e.do("GET", "/_cat/pit_segments?format=json", `{"pit_id":"`+pit+`"}`); r.status != 200 || strings.TrimSpace(string(r.raw)) != "[]" {
		t.Fatalf("closed: %d %s", r.status, r.raw)
	}
}

// TestOS_CatMoreSegmentReplication: Brief replicates documents, as an
// OpenSearch index with index.replication.type DOCUMENT does, so the
// table is always empty.
func TestOS_CatMoreSegmentReplication(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/srep", "")
	if got := osCatText(t, e, "/_cat/segment_replication/srep?v&shards=0&active_only=true&bytes=b&time=ms"); got != listGolden(t, "def_segment_replication.txt") {
		t.Fatalf("%q", got)
	}
	got := osCatText(t, e, "/_cat/segment_replication?v&detailed=true")
	if got != "shardId target_node target_host checkpoints_behind bytes_behind current_lag last_completed_lag rejected_requests stage time files_fetched files_percent bytes_fetched bytes_percent start_time stop_time files files_total bytes bytes_total replicating_stage_time_taken get_checkpoint_info_stage_time_taken file_diff_stage_time_taken get_files_stage_time_taken finalize_replication_stage_time_taken\n" {
		t.Fatalf("detailed: %q", got)
	}
	e.mustErr(404, "index_not_found_exception", "GET", "/_cat/segment_replication/nope", "")
	e.mustErr(400, "illegal_argument_exception", "GET", "/_cat/segment_replication?completed_only=true", "")
}

func TestOS_CatMoreNodes(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/alloc", `{"settings":{"index.number_of_shards":2}}`)
	eventuallyFor(t, 10*time.Second, "copies placed", func() bool {
		n := 0
		for _, x := range osCatJSON(t, e, "/_cat/allocation?format=json") {
			r := x.(map[string]any)
			if r["node"] == "UNASSIGNED" {
				return false
			}
			n += atoiOr(r["shards"].(string))
		}
		return n == 6
	})
	rows := osCatJSON(t, e, "/_cat/allocation?format=json&s=node")
	if len(rows) != 3 || rows[0].(map[string]any)["node"] != "a" || rows[0].(map[string]any)["disk.indices"] != "0b" {
		t.Fatalf("allocation: %v", rows)
	}
	if rows := osCatJSON(t, e, "/_cat/allocation/b?format=json"); len(rows) != 1 || rows[0].(map[string]any)["node"] != "b" {
		t.Fatalf("allocation/b: %v", rows)
	}

	rows = osCatJSON(t, e, "/_cat/thread_pool?format=json")
	if len(rows) == 0 || len(rows)%3 != 0 {
		t.Fatalf("thread_pool: %d rows", len(rows))
	}
	rows = osCatJSON(t, e, "/_cat/thread_pool/sea*,get?format=json&h=node_name,name,type,active,queue,rejected&s=node_name,name")
	if len(rows) != 9 || rows[0].(map[string]any)["name"] != "get" || rows[1].(map[string]any)["name"] != "search" ||
		rows[2].(map[string]any)["name"] != "search_throttled" || rows[0].(map[string]any)["type"] != "fixed" ||
		rows[1].(map[string]any)["type"] != "resizable" || rows[0].(map[string]any)["active"] != "0" {
		t.Fatalf("thread_pool filter: %v", rows)
	}
	if got := osCatText(t, e, "/_cat/thread_pool/nomatch?v"); got != "node_name name active queue rejected\n" {
		t.Fatalf("nomatch: %q", got)
	}

	rows = osCatJSON(t, e, "/_cat/nodeattrs?format=json&h=*")
	if len(rows) != 3 || rows[0].(map[string]any)["attr"] != "domain" || len(rows[0].(map[string]any)["id"].(string)) != 4 {
		t.Fatalf("nodeattrs: %v", rows)
	}
	e.mustErr(400, "illegal_argument_exception", "GET", "/_cat/nodeattrs?full_id=true", "")

	if got := osCatText(t, e, "/_cat/fielddata?v&fields=x&bytes=b"); got != "id host ip node field size\n" {
		t.Fatalf("fielddata: %q", got)
	}
	if got := osCatText(t, e, "/_cat/pending_tasks?v&time=ms"); got != listGolden(t, "def_pending_tasks.txt") {
		t.Fatalf("pending_tasks: %q", got)
	}
}

func atoiOr(s string) int {
	n := 0
	for _, c := range s {
		n = n*10 + int(c-'0')
	}
	return n
}

func TestOS_CatMoreRepositories(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	e := newSnapES(t, c, "", true)
	if got := osCatText(t, e, "/_cat/repositories?v"); got != "id type\n" {
		t.Fatalf("empty: %q", got)
	}
	snapPutRepo(e, "repo-b")
	snapPutRepo(e, "repo-a")
	if got := osCatText(t, e, "/_cat/repositories?v"); got != "id     type\nrepo-a fs\nrepo-b fs\n" {
		t.Fatalf("repos: %q", got)
	}
	rows := osCatJSON(t, e, "/_cat/repositories?format=json&h=repoId,t")
	if len(rows) != 2 || rows[0].(map[string]any)["repoId"] != "repo-a" || rows[0].(map[string]any)["t"] != "fs" {
		t.Fatalf("aliases: %v", rows)
	}
}

// TestOS_CatMoreTasks: the request's own task and its node-level child,
// as OpenSearch shows them, plus Brief's running tasks.
func TestOS_CatMoreTasks(t *testing.T) {
	e := newOS(t)
	rows := osCatJSON(t, e, "/_cat/tasks?format=json&h=*")
	if len(rows) != 2 {
		t.Fatalf("tasks: %v", rows)
	}
	p, ch := rows[0].(map[string]any), rows[1].(map[string]any)
	if p["action"] != "cluster:monitor/tasks/lists" || p["type"] != "transport" || p["parent_task_id"] != "-" ||
		ch["action"] != "cluster:monitor/tasks/lists[n]" || ch["type"] != "direct" || ch["parent_task_id"] != p["task_id"] ||
		!strings.HasSuffix(p["task_id"].(string), ":"+p["id"].(string)) || len(p["node_id"].(string)) != 4 ||
		p["x_opaque_id"] != "-" || p["version"] != OSVersion {
		t.Fatalf("tasks: %v", rows)
	}
	if rows := osCatJSON(t, e, "/_cat/tasks?format=json&actions=*lists"); len(rows) != 1 {
		t.Fatalf("actions: %v", rows)
	}
	if rows := osCatJSON(t, e, "/_cat/tasks?format=json&nodes=zzz"); len(rows) != 0 {
		t.Fatalf("nodes: %v", rows)
	}
	if rows := osCatJSON(t, e, "/_cat/tasks?format=json&parent_task_id=abc:1"); len(rows) != 0 {
		t.Fatalf("parent: %v", rows)
	}
	b := e.mustErr(400, "illegal_argument_exception", "GET", "/_cat/tasks?parent_task_id=x", "")
	if r := b["reason"]; r != "malformed task id x" {
		t.Fatal(r)
	}
	got := osCatText(t, e, "/_cat/tasks?v&detailed")
	if !strings.HasPrefix(got, "action ") || !strings.Contains(strings.SplitN(got, "\n", 2)[0], " node description") {
		t.Fatalf("detailed: %q", got)
	}
}
