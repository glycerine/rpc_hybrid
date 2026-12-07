package brief

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// The observability plugin's object store, /_plugins/_observability/object
// (OPENSEARCH_DASH_SPEC §6). Every shape, status and reason below was
// pinned against OpenSearch 3.10.1 with the observability plugin.

const osObsBase = "/_plugins/_observability/object"

func obsCreate(t *testing.T, e *esClient, body string) string {
	t.Helper()
	b := e.must(200, "POST", osObsBase, body)
	id, _ := b["objectId"].(string)
	if id == "" || len(b) != 1 {
		t.Fatalf("create %s: %v", body, b)
	}
	return id
}

func obsOne(t *testing.T, e *esClient, id string) map[string]any {
	t.Helper()
	b := e.must(200, "GET", osObsBase+"/"+id, "")
	if b["startIndex"] != 0.0 || b["totalHits"] != 1.0 || b["totalHitRelation"] != "eq" {
		t.Fatalf("get %s: %v", id, b)
	}
	l, _ := b["observabilityObjectList"].([]any)
	if len(l) != 1 {
		t.Fatalf("get %s: %v", id, b)
	}
	return l[0].(map[string]any)
}

func obsIDs(t *testing.T, e *esClient, qs string) (float64, []string) {
	t.Helper()
	b := e.must(200, "GET", osObsBase+qs, "")
	var ids []string
	for _, o := range b["observabilityObjectList"].([]any) {
		ids = append(ids, o.(map[string]any)["objectId"].(string))
	}
	return b["totalHits"].(float64), ids
}

func obsReason(t *testing.T, e *esClient, code int, typ, reason, method, path, body string) {
	t.Helper()
	er := e.mustErr(code, typ, method, path, body)
	if reason != "" && er["reason"] != reason {
		t.Fatalf("%s %s: reason %q, want %q", method, path, er["reason"], reason)
	}
}

func TestOSObs_CreateAndGet(t *testing.T) {
	e := newOS(t)
	// before anything is stored
	obsReason(t, e, 404, "status_exception", "ObservabilityObject nope not found", "GET", osObsBase+"/nope", "")
	if n, ids := obsIDs(t, e, ""); n != 0 || len(ids) != 0 {
		t.Fatalf("empty list %v %v", n, ids)
	}
	before := time.Now().UnixMilli()
	id := obsCreate(t, e, `{"savedQuery":{"name":"obs-q1","description":"d","query":"source=x",
		"selected_date_range":{"start":"now-15m","end":"now","text":""},"selected_timestamp":{"name":"ts","type":"timestamp"},
		"selected_fields":{"text":"","tokens":[]},"bogus":{"a":[1]}}}`)
	if len(id) != 20 {
		t.Fatalf("auto id %q: want 20 characters", id)
	}
	o := obsOne(t, e, id)
	lu, cr := o["lastUpdatedTimeMs"].(float64), o["createdTimeMs"].(float64)
	if lu != cr || int64(cr) < before || int64(cr) > time.Now().UnixMilli() {
		t.Fatalf("times %v %v", lu, cr)
	}
	jsonEq(t, o, fmt.Sprintf(`{"objectId":%q,"lastUpdatedTimeMs":%d,"createdTimeMs":%d,"tenant":"",
		"savedQuery":{"name":"obs-q1","description":"d","query":"source=x","selected_date_range":{"start":"now-15m","end":"now","text":""},
		"selected_timestamp":{"name":"ts","type":"timestamp"},"selected_fields":{"text":"","tokens":[]}}}`, id, int64(lu), int64(cr)))
	// field order is the plugin's
	r := e.do("GET", osObsBase+"/"+id, "")
	want := fmt.Sprintf(`{"startIndex":0,"totalHits":1,"totalHitRelation":"eq","observabilityObjectList":[{"objectId":"%s","lastUpdatedTimeMs":%d,"createdTimeMs":%d,"tenant":"","savedQuery":{"name":"obs-q1","description":"d","query":"source=x","selected_date_range"`, id, int64(lu), int64(cr))
	if !strings.HasPrefix(string(r.raw), want) {
		t.Fatalf("raw %s\nwant prefix %s", r.raw, want)
	}
	// stored in the plugin's index, without the id
	src := get(e.must(200, "GET", "/.opensearch-observability/_doc/"+id, ""), "_source").(map[string]any)
	if src["tenant"] != "" || src["createdTimeMs"] == nil || get(src, "savedQuery.name") != "obs-q1" || src["objectId"] != nil {
		t.Fatalf("stored %v", src)
	}
	mp := e.must(200, "GET", "/.opensearch-observability/_mapping", "")[".opensearch-observability"]
	if d := get(mp, "mappings.dynamic"); d != "false" && d != false {
		t.Fatalf("mapping %v", mp)
	}
	if get(mp, "mappings.properties.savedQuery.properties.name.fields.keyword.type") != "keyword" ||
		get(mp, "mappings.properties.lastUpdatedTimeMs.format") != "epoch_millis" {
		t.Fatalf("mapping %v", mp)
	}
	// a given id; the second create conflicts
	if id := obsCreate(t, e, `{"objectId":"obs-fixed1","savedQuery":{"name":"obs-q3"}}`); id != "obs-fixed1" {
		t.Fatal(id)
	}
	obsReason(t, e, 409, "status_exception", "[obs-fixed1]: version conflict, document already exists (current version [1])",
		"POST", osObsBase, `{"objectId":"obs-fixed1","savedQuery":{"name":"obs-q3"}}`)
	// a numeric id becomes a string; ?objectId on POST is accepted and ignored
	if id := obsCreate(t, e, `{"objectId":7,"savedQuery":{"name":"obs-7"}}`); id != "7" {
		t.Fatal(id)
	}
	if id := e.must(200, "POST", osObsBase+"?objectId=obs-ignored", `{"savedQuery":{"name":"x"}}`)["objectId"]; id == "obs-ignored" {
		t.Fatal("objectId parameter used")
	}
	e.mustErr(400, "illegal_argument_exception", "GET", osObsBase+"?foo=bar", "")
}

func TestOSObs_Types(t *testing.T) {
	e := newOS(t)
	for _, c := range []struct{ body, want string }{
		{`{"objectId":"obs-sv1","savedVisualization":{"type":"line","sub_type":"s","name":"obs-sv1","description":"d","query":"q","application_id":"a",
			"user_configs":"{\"x\":1}","units_of_measure":"ms","metric_type":"m","selected_date_range":{"text":"t","end":"e","start":"s"},
			"selected_timestamp":{"type":"ty","name":"n"},"selected_fields":{"tokens":[{"type":"string","name":"f"}],"text":"tx"},"zzz":1}}`,
			`{"savedVisualization":{"name":"obs-sv1","description":"d","query":"q","type":"line","selected_date_range":{"start":"s","end":"e","text":"t"},"selected_timestamp":{"name":"n","type":"ty"},"selected_fields":{"text":"tx","tokens":[{"name":"f","type":"string"}]},"application_id":"a","user_configs":"{\"x\":1}","sub_type":"s","metric_type":"m","units_of_measure":"ms"}}`},
		{`{"objectId":"obs-op1","operationalPanel":{"queryFilter":{"language":"ppl","query":"q"},"applicationId":"ap","name":"obs-op1",
			"timeRange":{"from":"a","to":"b"},"visualizations":[{"h":2,"w":3,"y":4.5,"x":"5","savedVisualizationId":"sv","id":"v1","extra":9}]}}`,
			`{"operationalPanel":{"name":"obs-op1","visualizations":[{"id":"v1","savedVisualizationId":"sv","x":5,"y":4,"w":3,"h":2}],"timeRange":{"to":"b","from":"a"},"queryFilter":{"query":"q","language":"ppl"},"applicationId":"ap"}}`},
		{`{"objectId":"obs-ts1","timestamp":{"dsl_type":"date","dslType":"x","type":"t","index":"i","name":"obs-ts1"}}`,
			`{"timestamp":{"name":"obs-ts1","index":"i","type":"t","dsl_type":"date"}}`},
		{`{"objectId":"obs-nb1","notebook":{"paragraphs":[{"output":[{"result":"r","outputType":"MARKDOWN","execution_time":"0s"}],
			"input":{"inputType":"MARKDOWN","inputText":"%md hi"},"dateModified":"m","dateCreated":"c","id":"p1"}],"backend":"b","dateModified":"m","dateCreated":"c","name":"obs-nb1"}}`,
			`{"notebook":{"name":"obs-nb1","dateCreated":"c","dateModified":"m","backend":"b","paragraphs":[{"output":[{"result":"r","outputType":"MARKDOWN","execution_time":"0s"}],"input":{"inputText":"%md hi","inputType":"MARKDOWN"},"dateCreated":"c","dateModified":"m","id":"p1"}]}}`},
		{`{"objectId":"obs-ap1","application":{"name":"obs-ap1","description":"d","baseQuery":"bq","servicesEntities":["s1"],"traceGroups":["t1"],"panelId":"p","availabilityVisId":"av"}}`,
			`{"application":{"name":"obs-ap1","description":"d","baseQuery":"bq","servicesEntities":["s1"],"traceGroups":["t1"],"panelId":"p","availabilityVisId":"av"}}`},
		// scalars are read as text; the first type in the body wins
		{`{"objectId":"obs-sq10","savedQuery":{"name":2.50,"description":true,"query":"q"}}`, `{"savedQuery":{"name":"2.50","description":"true","query":"q"}}`},
		{`{"objectId":"obs-sq11","timestamp":{"name":"obs-t11"},"savedQuery":{"name":"obs-sq11"}}`, `{"timestamp":{"name":"obs-t11"}}`},
		{`{"objectId":"obs-sq12","savedQuery":{}}`, `{"savedQuery":{}}`},
	} {
		var in map[string]any
		if err := json.Unmarshal([]byte(c.body), &in); err != nil {
			t.Fatal(err)
		}
		id := obsCreate(t, e, c.body)
		o := obsOne(t, e, id)
		for _, k := range []string{"objectId", "lastUpdatedTimeMs", "createdTimeMs", "tenant"} {
			delete(o, k)
		}
		jsonEq(t, o, c.want)
	}
	// model order on the wire
	r := e.do("GET", osObsBase+"/obs-op1", "")
	if !strings.Contains(string(r.raw), `"operationalPanel":{"name":"obs-op1","visualizations":[{"id":"v1","savedVisualizationId":"sv","x":5,"y":4,"w":3,"h":2}],"timeRange":{"to":"b","from":"a"}`) {
		t.Fatalf("order %s", r.raw)
	}
}

func TestOSObs_CreateErrors(t *testing.T) {
	e := newOS(t)
	for _, c := range []struct {
		code        int
		typ, reason string
		body        string
	}{
		{400, "illegal_argument_exception", "Object type field absent", `{}`},
		{400, "illegal_argument_exception", "Object type field absent", `{"bogus":{"name":"obs-x"}}`},
		{400, "parse_exception", "request body is required", ``},
		{400, "parsing_exception", "Failed to parse object: expecting token of type [START_OBJECT] but found [START_ARRAY]", `[1]`},
		{400, "parsing_exception", "Failed to parse object: expecting token of type [START_OBJECT] but found [VALUE_STRING]", `{"savedQuery":"str"}`},
		{400, "parsing_exception", "Failed to parse object: expecting token of type [START_OBJECT] but found [VALUE_NULL]", `{"savedQuery":null}`},
		{400, "parsing_exception", "Failed to parse object: expecting token of type [START_ARRAY] but found [VALUE_STRING]", `{"application":{"servicesEntities":"s"}}`},
		{400, "parsing_exception", "Failed to parse object: expecting token of type [START_ARRAY] but found [START_OBJECT]", `{"savedVisualization":{"selected_labels":{"labels":[]}}}`},
		{400, "illegal_argument_exception", "labels field absent", `{"savedVisualization":{"selected_labels":[]}}`},
		{400, "illegal_argument_exception", "end field absent", `{"savedQuery":{"selected_date_range":{"start":"a"}}}`},
		{400, "illegal_argument_exception", "x field absent", `{"operationalPanel":{"visualizations":[{"id":"a","savedVisualizationId":"b","y":2,"w":3}]}}`},
		{400, "illegal_argument_exception", "inputType field absent", `{"notebook":{"paragraphs":[{"id":"p","input":{"inputText":"x"},"output":[]}]}}`},
		{400, "number_format_exception", `For input string: "abc"`, `{"operationalPanel":{"visualizations":[{"id":"a","savedVisualizationId":"b","x":"abc","y":2,"w":3,"h":4}]}}`},
		{400, "input_coercion_exception", "", `{"operationalPanel":{"visualizations":[{"id":"a","savedVisualizationId":"b","x":true,"y":2,"w":3,"h":4}]}}`},
		{500, "illegal_state_exception", "", `{"savedQuery":{"name":"a","query":null}}`},
		{500, "illegal_state_exception", "", `{"savedVisualization":{"user_configs":{"x":1}}}`},
	} {
		obsReason(t, e, c.code, c.typ, c.reason, "POST", osObsBase, c.body)
	}
	if n, _ := obsIDs(t, e, ""); n != 0 {
		t.Fatalf("a failed create stored something: %v", n)
	}
	r := e.do("PUT", osObsBase, `{"savedQuery":{}}`)
	if r.status != 405 {
		t.Fatalf("PUT without id: %d %s", r.status, r.raw)
	}
}

func TestOSObs_Update(t *testing.T) {
	e := newOS(t)
	obsCreate(t, e, `{"objectId":"obs-u1","savedQuery":{"name":"obs-u1","query":"x"}}`)
	o1 := obsOne(t, e, "obs-u1")
	time.Sleep(5 * time.Millisecond)
	b := e.must(200, "PUT", osObsBase+"/obs-u1", `{"savedQuery":{"name":"obs-u1b","query":"y","junk":1}}`)
	jsonEq(t, b, `{"objectId":"obs-u1"}`)
	o2 := obsOne(t, e, "obs-u1")
	if o2["createdTimeMs"] != o1["createdTimeMs"] || o2["lastUpdatedTimeMs"].(float64) <= o1["lastUpdatedTimeMs"].(float64) {
		t.Fatalf("times %v -> %v", o1, o2)
	}
	jsonEq(t, o2["savedQuery"], `{"name":"obs-u1b","query":"y"}`)
	obsReason(t, e, 409, "status_exception", "Object type cannot be changed after creation", "PUT", osObsBase+"/obs-u1", `{"timestamp":{"name":"t"}}`)
	obsReason(t, e, 404, "status_exception", "ObservabilityObject obs-nope not found", "PUT", osObsBase+"/obs-nope", `{"savedQuery":{"name":"z"}}`)
	obsReason(t, e, 400, "illegal_argument_exception", "Object type field absent", "PUT", osObsBase+"/obs-u1", `{}`)
	obsReason(t, e, 400, "parse_exception", "request body is required", "PUT", osObsBase+"/obs-u1", ``)
	jsonEq(t, obsOne(t, e, "obs-u1")["savedQuery"], `{"name":"obs-u1b","query":"y"}`)
}

func TestOSObs_Delete(t *testing.T) {
	e := newOS(t)
	for _, i := range []string{"d1", "d2", "d3", "d4", "d5"} {
		obsCreate(t, e, `{"objectId":"obs-`+i+`","savedQuery":{"name":"obs-`+i+`"}}`)
	}
	jsonEq(t, e.must(200, "DELETE", osObsBase+"/obs-d1", ""), `{"deleteResponseList":{"obs-d1":"OK"}}`)
	obsReason(t, e, 404, "status_exception", "ObservabilityObject obs-d1 not found", "DELETE", osObsBase+"/obs-d1", "")
	obsReason(t, e, 404, "status_exception", "ObservabilityObject obs-d1 not found", "GET", osObsBase+"/obs-d1", "")
	r := e.do("DELETE", osObsBase+"?objectIdList=obs-d3,obs-d2", "")
	if r.status != 200 || string(r.raw) != `{"deleteResponseList":{"obs-d3":"OK","obs-d2":"OK"}}`+"\n" {
		t.Fatalf("delete list: %d %s", r.status, r.raw)
	}
	// one missing: nothing is deleted
	obsReason(t, e, 404, "status_exception", "ObservabilityObject [obs-nope] not found", "DELETE", osObsBase+"?objectIdList=obs-d4,obs-nope", "")
	obsReason(t, e, 404, "status_exception", "ObservabilityObject [obs-nope, obs-nope2] not found", "DELETE", osObsBase+"?objectIdList=obs-nope,obs-nope2", "")
	obsOne(t, e, "obs-d4")
	jsonEq(t, e.must(200, "DELETE", osObsBase+"?objectId=obs-d5", ""), `{"deleteResponseList":{"obs-d5":"OK"}}`)
	for _, qs := range []string{"", "?objectIdList="} {
		r := e.do("DELETE", osObsBase+qs, "")
		if r.status != 400 || string(r.raw) != "either objectId or objectIdList is required" || !strings.HasPrefix(r.hdr.Get("Content-Type"), "text/plain") {
			t.Fatalf("DELETE %q: %d %q %v", qs, r.status, r.raw, r.hdr)
		}
	}
	if n, ids := obsIDs(t, e, ""); n != 1 || ids[0] != "obs-d4" {
		t.Fatalf("left %v %v", n, ids)
	}
}

func TestOSObs_List(t *testing.T) {
	e := newOS(t)
	mk := func(id, typ, name string) {
		t.Helper()
		obsCreate(t, e, fmt.Sprintf(`{"objectId":%q,%q:{"name":%q}}`, id, typ, name))
		time.Sleep(3 * time.Millisecond) // distinct lastUpdatedTimeMs
	}
	mk("obs-1", "savedQuery", "obs-q1")
	mk("obs-2", "savedVisualization", "obs-v1")
	mk("obs-3", "operationalPanel", "obs-p1")
	mk("obs-4", "timestamp", "obs-ts")
	mk("obs-5", "notebook", "obs-nb")
	mk("obs-6", "savedQuery", "obs-q2")
	obsCreate(t, e, `{"objectId":"obs-7","savedQuery":{"query":"no name"}}`)
	all := []string{"obs-1", "obs-2", "obs-3", "obs-4", "obs-5", "obs-6", "obs-7"}
	check := func(qs string, n float64, want ...string) {
		t.Helper()
		got, ids := obsIDs(t, e, qs)
		if got != n || strings.Join(ids, ",") != strings.Join(want, ",") {
			t.Fatalf("%s: %v %v, want %v %v", qs, got, ids, n, want)
		}
	}
	// default: lastUpdatedTimeMs ascending
	check("", 7, all...)
	check("?sortOrder=desc&maxItems=3", 7, "obs-7", "obs-6", "obs-5")
	check("?sortField=createdTimeMs&sortOrder=DESC&maxItems=2&fromIndex=1", 7, "obs-6", "obs-5")
	b := e.must(200, "GET", osObsBase+"?fromIndex=5&maxItems=1", "")
	if b["startIndex"] != 5.0 || b["totalHits"] != 7.0 || b["totalHitRelation"] != "eq" {
		t.Fatalf("page %v", b)
	}
	// objectType: an object without a name is not of any type
	check("?objectType=savedQuery", 2, "obs-1", "obs-6")
	check("?objectType=savedQuery,timestamp&sortOrder=desc", 3, "obs-6", "obs-4", "obs-1")
	check("?objectType=bogus", 0)
	check("?objectType=bogus,notebook", 1, "obs-5")
	check("?objectType=savedQuery&sortField=name&sortOrder=desc", 2, "obs-6", "obs-1")
	// name: a match of all the terms on any type's name
	check("?name=obs-q1", 1, "obs-1")
	check("?name=q1", 1, "obs-1")
	check("?name=OBS-Q1", 1, "obs-1")
	check("?name=q1%20obs", 1, "obs-1")
	check("?name=obs-q", 0)
	check("?name=obs&maxItems=2", 6, "obs-1", "obs-2")
	// the type filter and the name share one should: either matches, so
	// with a type the name filters nothing
	check("?objectType=savedQuery&name=obs-q1", 2, "obs-1", "obs-6")
	check("?objectType=savedQuery&name=obs-v1", 2, "obs-1", "obs-6")
	check("?query=q1", 1, "obs-1")
	// time filters: exact or from..to
	o3 := obsOne(t, e, "obs-3")
	o5 := obsOne(t, e, "obs-5")
	t3, t5 := int64(o3["lastUpdatedTimeMs"].(float64)), int64(o5["lastUpdatedTimeMs"].(float64))
	check(fmt.Sprintf("?lastUpdatedTimeMs=%d", t3), 1, "obs-3")
	check(fmt.Sprintf("?createdTimeMs=%d..%d", t3, t5), 3, "obs-3", "obs-4", "obs-5")
	check(fmt.Sprintf("?name=obs-q1&lastUpdatedTimeMs=%d..%d", t3, t5), 0)
	// ids: filters do not apply; an id list is a set
	check("?objectIdList=obs-4,obs-1&objectType=notebook&name=zzz", 2, "obs-4", "obs-1")
	check("?objectIdList=obs-2,obs-1,obs-2", 2, "obs-2", "obs-1")
	check("?objectId=obs-1&objectIdList=obs-2", 2, "obs-2", "obs-1")
	obsReason(t, e, 404, "status_exception", "ObservabilityObject [nope] not found", "GET", osObsBase+"?objectIdList=obs-1,nope", "")
	obsReason(t, e, 404, "status_exception", "ObservabilityObject [a] not found", "GET", osObsBase+"?objectId=a", "")
	// bad parameters
	obsReason(t, e, 400, "action_request_validation_exception", "Validation Failed: 1: maxItems is not +ve;", "GET", osObsBase+"?maxItems=0", "")
	obsReason(t, e, 400, "action_request_validation_exception", "Validation Failed: 1: fromIndex is -ve;", "GET", osObsBase+"?fromIndex=-1", "")
	obsReason(t, e, 400, "illegal_argument_exception", "No enum constant org.opensearch.search.sort.SortOrder.UP", "GET", osObsBase+"?sortOrder=up", "")
	obsReason(t, e, 406, "status_exception", "Field bogus not acceptable", "GET", osObsBase+"?sortField=bogus", "")
	obsReason(t, e, 406, "status_exception", "Invalid Range format 1..2..3, allowed format 'exact' or 'from..to'", "GET", osObsBase+"?lastUpdatedTimeMs=1..2..3", "")
	obsReason(t, e, 500, "status_exception", "all shards failed", "GET", osObsBase+"?lastUpdatedTimeMs=abc", "")
	obsReason(t, e, 500, "status_exception", "all shards failed", "GET", osObsBase+"?maxItems=99999", "")
	// unparsable numbers fall back to the defaults
	check("?maxItems=abc&fromIndex=xyz", 7, all...)
}

// Elasticsearch has no such plugin: Kibana's dialect gets the no-handler 400.
func TestOSObs_NotInESDialect(t *testing.T) {
	e := newES(t)
	r := e.do("GET", osObsBase, "")
	if r.status != 400 || !strings.Contains(string(r.raw), "no handler found") {
		t.Fatalf("%d %s", r.status, r.raw)
	}
}
