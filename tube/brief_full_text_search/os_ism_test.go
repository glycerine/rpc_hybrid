package brief

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Index State Management (OPENSEARCH_DASH_SPEC §6, candidate 1). Shapes,
// statuses and messages are pinned against a real OpenSearch 3.10.1 with
// the index-management plugin.

// newISM is newOS with the *esAPI at hand, its ISM runner driven only by
// ismTick.
func newISM(t *testing.T) (*esClient, *esAPI) {
	c := newTestCluster(t, "a", "b", "c")
	a := NewESHandler(c.any(), ESConfig{}).(*esAPI)
	ismManual(a)
	srv := httptest.NewServer(a)
	t.Cleanup(srv.Close)
	return &esClient{t: t, base: srv.URL, c: c, os: true}, a
}

func ismTickT(t *testing.T, a *esAPI) {
	t.Helper()
	if err := ismTick(a); err != nil {
		t.Fatalf("ismTick: %v", err)
	}
}

// explainOf returns explain's entry for one index.
func ismExplainOf(e *esClient, index string) map[string]any {
	e.t.Helper()
	b := e.must(200, "GET", "/_plugins/_ism/explain/"+index, "")
	m, _ := b[index].(map[string]any)
	if m == nil {
		e.t.Fatalf("explain %s: no entry: %v", index, b)
	}
	return m
}

func ismReason(er map[string]any) string { s, _ := er["reason"].(string); return s }

const ismHotDelete = `{"policy":{"description":"hot delete","default_state":"hot","states":[
 {"name":"hot","actions":[{"rollover":{"min_doc_count":5}}],"transitions":[{"state_name":"delete","conditions":{"min_index_age":"1d"}}]},
 {"name":"delete","actions":[{"delete":{}}],"transitions":[]}],
 "ism_template":[{"index_patterns":["ism-auto-*"],"priority":10}]}}`

func TestOS_ISMPolicyCRUD(t *testing.T) {
	e, _ := newISM(t)

	// create: 201, Location, the policy echoed inside "policy.policy"
	r := e.do("PUT", "/_plugins/_ism/policies/ism-p1", ismHotDelete)
	if r.status != 201 || r.hdr.Get("Location") != "/_plugins/_ism/policies/ism-p1" {
		t.Fatalf("create: %d %v %s", r.status, r.hdr, r.raw)
	}
	b := r.body
	if b["_id"] != "ism-p1" || b["_version"] != 1.0 || b["_primary_term"] == nil || b["_seq_no"] == nil {
		t.Fatalf("create: %s", r.raw)
	}
	p := get(b, "policy.policy").(map[string]any)
	if p["policy_id"] != "ism-p1" || p["schema_version"] != 1.0 || p["error_notification"] != nil || p["default_state"] != "hot" {
		t.Fatalf("create policy: %s", r.raw)
	}
	if _, ok := p["error_notification"]; !ok {
		t.Fatalf("error_notification should be present as null: %s", r.raw)
	}
	// defaults the plugin adds: a retry on each action, copy_alias on rollover
	jsonEq(t, get(p, "states.0.actions.0"), `{"retry":{"count":3,"backoff":"exponential","delay":"1m"},"rollover":{"min_doc_count":5,"copy_alias":false}}`)
	jsonEq(t, get(p, "states.0.transitions"), `[{"state_name":"delete","conditions":{"min_index_age":"1d"}}]`)
	tmpl := get(p, "ism_template.0").(map[string]any)
	if tmpl["priority"] != 10.0 || tmpl["last_updated_time"] != p["last_updated_time"] {
		t.Fatalf("ism_template: %v", tmpl)
	}
	// the policy's field order is the plugin's
	if !strings.Contains(string(r.raw), `{"_id":"ism-p1","_version":1,"_primary_term":`) ||
		!strings.Contains(string(r.raw), `"policy":{"policy":{"policy_id":"ism-p1","description":"hot delete","last_updated_time":`) ||
		!strings.Contains(string(r.raw), `{"retry":{"count":3,"backoff":"exponential","delay":"1m"},"rollover":{"min_doc_count":5,"copy_alias":false}}`) {
		t.Fatalf("field order: %s", r.raw)
	}

	// GET: the stored policy, schema_version 31
	g := e.must(200, "GET", "/_plugins/_ism/policies/ism-p1", "")
	if g["_id"] != "ism-p1" || g["_seq_no"] != b["_seq_no"] || g["_primary_term"] != b["_primary_term"] || get(g, "policy.schema_version") != 31.0 {
		t.Fatalf("get: %v", g)
	}

	// create again: 409
	er := e.mustErr(409, "version_conflict_engine_exception", "PUT", "/_plugins/_ism/policies/ism-p1", ismHotDelete)
	if ismReason(er) != "[ism-p1]: version conflict, document already exists (current version [1])" || er["index"] != ".opendistro-ism-config" {
		t.Fatalf("dup create: %v", er)
	}

	// update with if_seq_no/if_primary_term: 200, version 2
	seq, term := int(g["_seq_no"].(float64)), int(g["_primary_term"].(float64))
	up := "/_plugins/_ism/policies/ism-p1?if_seq_no=" + itoa(seq) + "&if_primary_term=" + itoa(term)
	u := e.must(200, "PUT", up, strings.Replace(ismHotDelete, `"hot delete"`, `"v2"`, 1))
	if u["_version"] != 2.0 || get(u, "policy.policy.description") != "v2" || u["_seq_no"].(float64) <= float64(seq) {
		t.Fatalf("update: %v", u)
	}
	// the same stale seq_no again: 409 naming both
	er = e.mustErr(409, "version_conflict_engine_exception", "PUT", up, ismHotDelete)
	want := "[ism-p1]: version conflict, required seqNo [" + itoa(seq) + "], primary term [" + itoa(term) + "]. current document has seqNo [" + itoa(int(u["_seq_no"].(float64))) + "] and primary term [" + itoa(term) + "]"
	if ismReason(er) != want {
		t.Fatalf("stale update: %q, want %q", ismReason(er), want)
	}
	er = e.mustErr(409, "version_conflict_engine_exception", "PUT", "/_plugins/_ism/policies/ism-none?if_seq_no=3&if_primary_term=1", `{"policy":{"description":"n","default_state":"a","states":[{"name":"a"}]}}`)
	if ismReason(er) != "[ism-none]: version conflict, required seqNo [3], primary term [1]. but no document was found" {
		t.Fatalf("update missing: %v", er)
	}

	// list: queryString, sort, paging, total_policies
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-p2", `{"policy":{"description":"p2","default_state":"a","states":[{"name":"a"}]}}`)
	e.must(201, "PUT", "/_plugins/_ism/policies/other", `{"policy":{"description":"o","default_state":"a","states":[{"name":"a"}]}}`)
	l := e.must(200, "GET", "/_plugins/_ism/policies?queryString=*ism*&size=1&from=1&sortField=policy.policy_id.keyword&sortOrder=desc", "")
	if l["total_policies"] != 2.0 || len(l["policies"].([]any)) != 1 || get(l, "policies.0._id") != "ism-p1" {
		t.Fatalf("list: %v", l)
	}
	if lp := get(l, "policies.0").(map[string]any); lp["_seq_no"] == nil || lp["_primary_term"] == nil || get(lp, "policy.policy_id") != "ism-p1" {
		t.Fatalf("list entry: %v", lp)
	}
	l = e.must(200, "GET", "/_plugins/_ism/policies", "")
	if l["total_policies"] != 3.0 || get(l, "policies.0._id") != "ism-p1" || get(l, "policies.2._id") != "other" {
		t.Fatalf("list all: %v", l)
	}
	if l = e.must(200, "GET", "/_plugins/_ism/policies?queryString=p2", ""); l["total_policies"] != 0.0 {
		t.Fatalf("queryString is matched against the whole id: %v", l)
	}
	e.mustErr(400, "illegal_argument_exception", "GET", "/_plugins/_ism/policies?bogus=1", "")

	// delete
	d := e.must(200, "DELETE", "/_plugins/_ism/policies/ism-p2", "")
	if d["_index"] != ".opendistro-ism-config" || d["_id"] != "ism-p2" || d["result"] != "deleted" || d["forced_refresh"] != true {
		t.Fatalf("delete: %v", d)
	}
	er = e.mustErr(404, "status_exception", "GET", "/_plugins/_ism/policies/ism-p2", "")
	if ismReason(er) != "Policy not found" {
		t.Fatalf("get deleted: %v", er)
	}
	er = e.mustErr(404, "status_exception", "DELETE", "/_plugins/_ism/policies/ism-p2", "")
	if ismReason(er) != "Policy ism-p2 is not found" {
		t.Fatalf("delete missing: %v", er)
	}
	// the config index is hidden
	if c := e.must(200, "GET", "/_cat/indices?format=json", ""); strings.Contains(string(ismJSON(c)), "opendistro") {
		t.Fatalf("config index visible: %v", c)
	}
}

func ismJSON(v any) []byte { b, _ := json.Marshal(v); return b }

func ismJSONNum(v any) string { return string(ismJSON(v)) }

func TestOS_ISMPolicyValidation(t *testing.T) {
	e, _ := newISM(t)
	pol := func(states string) string {
		return `{"policy":{"description":"x","default_state":"hot","states":` + states + `}}`
	}
	cases := []struct{ body, typ, reason string }{
		{`{}`, "parsing_exception", "Failed to parse object: expecting token of type [FIELD_NAME] but found [END_OBJECT]"},
		{`{"description":"x","default_state":"hot","states":[]}`, "parsing_exception", "Failed to parse object: expecting token of type [START_OBJECT] but found [VALUE_STRING]"},
		{`{"policy":{"default_state":"hot","states":[{"name":"hot"}]}}`, "illegal_argument_exception", "description is null"},
		{`{"policy":{"description":"t","states":[{"name":"a"}]}}`, "illegal_argument_exception", "default_state is null"},
		{`{"policy":{"description":"t","default_state":"a","states":[{"name":"a"}],"bogus":1}}`, "illegal_argument_exception", "Invalid field: [bogus] found in Policy."},
		{pol(`[]`), "illegal_argument_exception", "Policy must contain at least one State"},
		{`{"policy":{"description":"x","default_state":"nostate","states":[{"name":"hot","actions":[],"transitions":[]}]}}`, "illegal_argument_exception", "Policy must have a valid default state"},
		{pol(`[{"name":"hot"},{"name":"hot"}]`), "illegal_argument_exception", "Policy cannot have duplicate state names"},
		{pol(`[{"name":"hot","transitions":[{"state_name":"gone"}]}]`), "illegal_argument_exception", "Policy contains a transition in state=hot pointing to a nonexistent state=gone"},
		{pol(`[{"name":"hot","bogus":1}]`), "illegal_argument_exception", "Invalid field: [bogus] found in State."},
		{pol(`[{"actions":[]}]`), "illegal_argument_exception", "State name is null"},
		{pol(`[{"name":"hot","actions":[{"frobnicate":{}}]}]`), "illegal_argument_exception", "Invalid field: [frobnicate] found in Actions."},
		{pol(`[{"name":"hot","actions":[{}]}]`), "illegal_argument_exception", "Action inside state is null"},
		{pol(`[{"name":"hot","actions":[{"rollover":{"bogus":1}}]}]`), "illegal_argument_exception", "Invalid field: [bogus] found in RolloverAction."},
		{pol(`[{"name":"hot","actions":[{"rollover":{"min_size":"abc"}}]}]`), "parse_exception", "failed to parse setting [min_size] with value [abc] as a size in bytes: unit is missing or unrecognized"},
		{pol(`[{"name":"hot","actions":[{"rollover":{"min_doc_count":"abc"}}]}]`), "illegal_argument_exception", `For input string: "abc"`},
		{pol(`[{"name":"hot","actions":[{"rollover":{"min_index_age":"abc"}}]}]`), "illegal_argument_exception", "failed to parse setting [min_index_age] with value [abc] as a time value: unit is missing or unrecognized"},
		{pol(`[{"name":"hot","actions":[{"read_only":{"x":1}}]}]`), "parsing_exception", "Failed to parse object: expecting token of type [END_OBJECT] but found [FIELD_NAME]"},
		{pol(`[{"name":"hot","actions":[{"index_priority":{}}]}]`), "illegal_argument_exception", "priority is null"},
		{pol(`[{"name":"hot","actions":[{"alias":{"actions":[]}}]}]`), "illegal_argument_exception", "At least one alias action needs to be specified."},
		{pol(`[{"name":"hot","actions":[{"alias":{"actions":[{"add":{"index":"q","alias":"x"}}]}}]}]`), "illegal_argument_exception", "Alias action can only work on its applied index so don't accept index/indices parameter."},
		{pol(`[{"name":"hot","actions":[{"shrink":{}}]}]`), "illegal_argument_exception", "Exactly one option specifying the number of shards to shrink to must be used."},
		{pol(`[{"name":"hot","actions":[{"snapshot":{}}]}]`), "illegal_argument_exception", "SnapshotAction repository must be specified"},
		{pol(`[{"name":"hot","actions":[{"retry":{"count":2,"backoff":"bogus"},"delete":{}}]}]`), "illegal_argument_exception", "No enum constant org.opensearch.indexmanagement.spi.indexstatemanagement.model.ActionRetry.Backoff.BOGUS"},
		{pol(`[{"name":"hot","actions":[{"timeout":"x","delete":{}}]}]`), "illegal_argument_exception", "failed to parse setting [timeout] with value [x] as a time value: unit is missing or unrecognized"},
		{pol(`[{"name":"hot","transitions":[{"state_name":"hot","conditions":{"min_index_age":"1d","min_doc_count":3}}]}]`), "illegal_argument_exception", "Cannot provide more than one Transition condition"},
		{pol(`[{"name":"hot","transitions":[{"state_name":"hot","conditions":{"bogus":"1d"}}]}]`), "illegal_argument_exception", "Invalid field: [bogus] found in Conditions."},
		{pol(`[{"name":"hot","transitions":[{"conditions":{}}]}]`), "illegal_argument_exception", "Transition state name is null"},
		{pol(`[{"name":"hot","transitions":[{"state_name":"hot","conditions":{"cron":{"cron":{"expression":"bad","timezone":"UTC"}}}}]}]`), "illegal_argument_exception", "Cron expression contains 1 parts but we expect one of [5]"},
		{`{"policy":{"description":"t","default_state":"a","states":[{"name":"a"}],"ism_template":[{"priority":1}]}}`, "illegal_argument_exception", "Requires at least one index pattern"},
	}
	for _, c := range cases {
		er := e.mustErr(400, c.typ, "PUT", "/_plugins/_ism/policies/ism-bad", c.body)
		if ismReason(er) != c.reason {
			t.Fatalf("%s: reason %q, want %q", c.body, ismReason(er), c.reason)
		}
	}
	e.mustErr(404, "status_exception", "GET", "/_plugins/_ism/policies/ism-bad", "")

	// accepted, with the plugin's normalizations: every action type, the
	// unsupported ones included, and alias -> aliases
	b := e.must(201, "PUT", "/_plugins/_ism/policies/ism-all", pol(`[{"name":"hot","actions":[
		{"timeout":"1h","read_only":{}},{"replica_count":{"number_of_replicas":2}},{"index_priority":{"priority":50}},
		{"alias":{"actions":[{"add":{"alias":"ism-al"}}]}},{"snapshot":{"repository":"r","snapshot":"s"}},
		{"shrink":{"num_new_shards":1}},{"allocation":{"require":{"box":"warm"}}},{"force_merge":{"max_num_segments":1}},
		{"notification":{"destination":{"slack":{"url":"https://x"}},"message_template":{"source":"hi"}}}],
		"transitions":[{"state_name":"hot","conditions":{"cron":{"cron":{"expression":"* * * * *","timezone":"UTC"}}}}]}]`))
	acts := get(b, "policy.policy.states.0.actions").([]any)
	jsonEq(t, acts[0], `{"timeout":"1h","retry":{"count":3,"backoff":"exponential","delay":"1m"},"read_only":{}}`)
	jsonEq(t, get(acts[3], "alias"), `{"actions":[{"add":{"aliases":["ism-al"]}}]}`)
	jsonEq(t, get(acts[5], "shrink"), `{"num_new_shards":1,"switch_aliases":false}`)
	jsonEq(t, get(acts[6], "allocation"), `{"require":{"box":"warm"},"include":{},"exclude":{},"wait_for":false}`)
	jsonEq(t, get(acts[8], "notification.message_template"), `{"source":"hi","lang":"mustache"}`)
	if get(b, "policy.policy.ism_template") != nil {
		t.Fatalf("ism_template should be null: %v", b)
	}

	// an ism_template overlapping another policy's at the same priority
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-tmpl", `{"policy":{"description":"t","default_state":"hot","states":[{"name":"hot"}],"ism_template":{"index_patterns":["ism-auto-*"],"priority":5}}}`)
	er := e.mustErr(400, "index_management_exception", "PUT", "/_plugins/_ism/policies/ism-tmpl2", `{"policy":{"description":"t","default_state":"hot","states":[{"name":"hot"}],"ism_template":{"index_patterns":["ism-auto-*"],"priority":5}}}`)
	if ismReason(er) != "New policy ism-tmpl2 has an ISM template with index pattern [ism-auto-*] matching existing policy templates, please use a different priority than 5" ||
		get(er, "caused_by.type") != "exception" {
		t.Fatalf("template overlap: %v", er)
	}
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-tmpl2", `{"policy":{"description":"t","default_state":"hot","states":[{"name":"hot"}],"ism_template":{"index_patterns":["ism-auto-*"],"priority":6}}}`)
}

func TestOS_ISMAddExplainRemove(t *testing.T) {
	e, a := newISM(t)
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-p", `{"policy":{"description":"p","default_state":"a","states":[{"name":"a","actions":[{"read_only":{}}]}]}}`)
	e.must(200, "PUT", "/ism-a1", "")
	e.must(200, "PUT", "/ism-a2", "")

	jsonEq(t, e.must(200, "POST", "/_plugins/_ism/add/ism-a1", `{"policy_id":"ism-p"}`), `{"updated_indices":1,"failures":false,"failed_indices":[]}`)
	uuid1 := get(ismExplainOf(e, "ism-a1"), "index_uuid").(string)
	b := e.must(200, "POST", "/_plugins/_ism/add/ism-a*", `{"policy_id":"ism-p"}`)
	jsonEq(t, b, `{"updated_indices":1,"failures":true,"failed_indices":[{"index_name":"ism-a1","index_uuid":"`+uuid1+`","reason":"This index already has a policy, use the update policy API to update index policies"}]}`)
	jsonEq(t, e.must(200, "POST", "/_plugins/_ism/add/ism-zz", `{"policy_id":"ism-p"}`), `{"updated_indices":0,"failures":false,"failed_indices":[]}`)
	if er := e.mustErr(404, "status_exception", "POST", "/_plugins/_ism/add/ism-a1", `{"policy_id":"ism-nope"}`); ismReason(er) != "Could not find policy=ism-nope" {
		t.Fatalf("add missing policy: %v", er)
	}
	if er := e.mustErr(400, "illegal_argument_exception", "POST", "/_plugins/_ism/add/ism-a1", `{}`); ismReason(er) != "Missing policy_id" {
		t.Fatalf("add without policy_id: %v", er)
	}

	// explain before the first run: the job, no metadata
	x := ismExplainOf(e, "ism-a1")
	jsonEq(t, x, `{"index.plugins.index_state_management.policy_id":"ism-p","index.opendistro.index_state_management.policy_id":"ism-p",
		"index":"ism-a1","index_uuid":"`+uuid1+`","policy_id":"ism-p","enabled":true}`)
	// an unmanaged index
	e.must(200, "PUT", "/ism-u1", "")
	jsonEq(t, ismExplainOf(e, "ism-u1"), `{"index.plugins.index_state_management.policy_id":null,"index.opendistro.index_state_management.policy_id":null,"enabled":null}`)
	if b := e.must(200, "GET", "/_plugins/_ism/explain/ism-u1", ""); b["total_managed_indices"] != 0.0 {
		t.Fatalf("unmanaged total: %v", b)
	}
	if er := e.mustErr(400, "action_request_validation_exception", "GET", "/_plugins/_ism/explain/ism-zz", ""); ismReason(er) != "Validation Failed: 1: no documents to get;" {
		t.Fatalf("explain missing: %v", er)
	}
	e.mustErr(400, "illegal_argument_exception", "GET", "/_plugins/_ism/explain/ism-a1?bogus=1", "")

	// the first run initializes
	ismTickT(t, a)
	x = ismExplainOf(e, "ism-a1")
	if get(x, "state.name") != "a" || get(x, "info.message") != "Successfully initialized policy: ism-p" ||
		x["policy_seq_no"] == nil || x["policy_primary_term"] == nil || x["index_creation_date"] == nil || x["action"] != nil {
		t.Fatalf("initialized: %v", x)
	}
	jsonEq(t, x["retry_info"], `{"failed":false,"consumed_retries":0}`)
	// the second runs the first action
	ismTickT(t, a)
	x = ismExplainOf(e, "ism-a1")
	if get(x, "action.name") != "read_only" || get(x, "action.index") != 0.0 || get(x, "action.failed") != false ||
		get(x, "step.name") != "set_read_only" || get(x, "step.step_status") != "completed" ||
		get(x, "info.message") != "Successfully set index to read-only [index=ism-a1]" {
		t.Fatalf("read_only step: %v", x)
	}
	e.mustErr(403, "cluster_block_exception", "PUT", "/ism-a1/_doc/1", `{"x":1}`)
	// the field order is the plugin's
	r := e.do("GET", "/_plugins/_ism/explain/ism-a1", "")
	if !strings.Contains(string(r.raw), `{"ism-a1":{"index.plugins.index_state_management.policy_id":"ism-p","index.opendistro.index_state_management.policy_id":"ism-p","index":"ism-a1","index_uuid":"`) ||
		!strings.Contains(string(r.raw), `"action":{"name":"read_only","start_time":`) || !strings.HasSuffix(strings.TrimSpace(string(r.raw)), `"enabled":true},"total_managed_indices":1}`) {
		t.Fatalf("explain order: %s", r.raw)
	}
	// with show_policy and validate_action
	x = e.must(200, "GET", "/_plugins/_ism/explain/ism-a1?show_policy=true&validate_action=true", "")["ism-a1"].(map[string]any)
	if get(x, "policy.policy_id") != "ism-p" || get(x, "validate.validation_status") != "passed" {
		t.Fatalf("show_policy: %v", x)
	}

	// explain all: managed only, total, queryString, paging, sort
	all := e.must(200, "GET", "/_plugins/_ism/explain", "")
	if all["total_managed_indices"] != 2.0 || all["ism-a1"] == nil || all["ism-a2"] == nil || all["ism-u1"] != nil {
		t.Fatalf("explain all: %v", all)
	}
	all = e.must(200, "GET", "/_plugins/_ism/explain?queryString=*a2*&sortField=managed_index.index&sortOrder=desc&from=0&size=10", "")
	if all["total_managed_indices"] != 1.0 || all["ism-a2"] == nil || all["ism-a1"] != nil {
		t.Fatalf("explain queryString: %v", all)
	}
	r = e.do("GET", "/_plugins/_ism/explain?sortField=managed_index.index&sortOrder=desc&size=1&from=1", "")
	if !strings.HasPrefix(string(r.raw), `{"ism-a1":`) || !strings.Contains(string(r.raw), `"total_managed_indices":2}`) {
		t.Fatalf("explain page: %s", r.raw)
	}

	// retry of an index that has not failed, and of one not yet initialized
	jsonEq(t, e.must(200, "POST", "/_plugins/_ism/retry/ism-a1", ""), `{"updated_indices":0,"failures":true,"failed_indices":[{"index_name":"ism-a1","index_uuid":"`+uuid1+`","reason":"This index is not in failed state."}]}`)
	e.must(200, "PUT", "/ism-a3", "")
	e.must(200, "POST", "/_plugins/_ism/add/ism-a3", `{"policy_id":"ism-p"}`)
	uuid3 := get(ismExplainOf(e, "ism-a3"), "index_uuid").(string)
	jsonEq(t, e.must(200, "POST", "/_plugins/_ism/retry/ism-a3", ""), `{"updated_indices":0,"failures":true,"failed_indices":[{"index_name":"ism-a3","index_uuid":"`+uuid3+`","reason":"This index has no metadata information"}]}`)
	e.must(200, "POST", "/_plugins/_ism/remove/ism-a3", "")
	uuid2 := get(ismExplainOf(e, "ism-a2"), "index_uuid").(string)
	e.mustErr(404, "index_not_found_exception", "POST", "/_plugins/_ism/retry/ism-zz", "")

	// remove
	jsonEq(t, e.must(200, "POST", "/_plugins/_ism/remove/ism-a2", ""), `{"updated_indices":1,"failures":false,"failed_indices":[]}`)
	jsonEq(t, e.must(200, "POST", "/_plugins/_ism/remove/ism-a2", ""), `{"updated_indices":0,"failures":true,"failed_indices":[{"index_name":"ism-a2","index_uuid":"`+uuid2+`","reason":"This index does not have a policy to remove"}]}`)
	e.mustErr(404, "index_not_found_exception", "POST", "/_plugins/_ism/remove/ism-zz", "")
	if x := ismExplainOf(e, "ism-a2"); x["enabled"] != nil {
		t.Fatalf("removed index still managed: %v", x)
	}
	if all = e.must(200, "GET", "/_plugins/_ism/explain", ""); all["total_managed_indices"] != 1.0 {
		t.Fatalf("after remove: %v", all)
	}
	// change_policy of an unmanaged index, and of a missing one
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-q", `{"policy":{"description":"q","default_state":"b","states":[{"name":"b"}]}}`)
	jsonEq(t, e.must(200, "POST", "/_plugins/_ism/change_policy/ism-a2", `{"policy_id":"ism-q"}`), `{"updated_indices":0,"failures":true,"failed_indices":[{"index_name":"ism-a2","index_uuid":"`+uuid2+`","reason":"This index is not being managed"}]}`)
	e.mustErr(404, "index_not_found_exception", "POST", "/_plugins/_ism/change_policy/ism-zz", `{"policy_id":"ism-q"}`)
	if er := e.mustErr(400, "illegal_argument_exception", "POST", "/_plugins/_ism/change_policy/ism-a1", `{}`); ismReason(er) != "ChangePolicy policy id is null" {
		t.Fatalf("change_policy without id: %v", er)
	}
	if er := e.mustErr(404, "status_exception", "POST", "/_plugins/_ism/change_policy/ism-a1", `{"policy_id":"ism-nope"}`); ismReason(er) != "Could not find policy=ism-nope" {
		t.Fatalf("change_policy missing policy: %v", er)
	}
	// change_policy applies at the next run. Its state a is not in ism-q,
	// and no state was named: as the real server (3.10.1), the index stays
	// in a, then fails to find it
	jsonEq(t, e.must(200, "POST", "/_plugins/_ism/change_policy/ism-a1", `{"policy_id":"ism-q"}`), `{"updated_indices":1,"failures":false,"failed_indices":[]}`)
	ismTickT(t, a)
	x = ismExplainOf(e, "ism-a1")
	if x["policy_id"] != "ism-q" || x["index.plugins.index_state_management.policy_id"] != "ism-q" || x["transition_to"] != nil ||
		get(x, "state.name") != "a" || get(x, "action.name") != "transition" || x["step"] != nil ||
		get(x, "info.message") != "Attempting to change policy to ism-q" {
		t.Fatalf("after change_policy: %v", x)
	}
	ismTickT(t, a)
	x = ismExplainOf(e, "ism-a1")
	want := "Failed to find state=StateMetaData(name=a, startTime=" + ismJSONNum(get(x, "state.start_time")) + ") in policy=ism-q"
	if get(x, "info.message") != want || get(x, "retry_info.failed") != true || x["enabled"] != true {
		t.Fatalf("state not in the new policy: %v", x)
	}
	ismTickT(t, a) // the pass after a failure disables the job
	if x = ismExplainOf(e, "ism-a1"); x["enabled"] != false || get(x, "info.message") != want {
		t.Fatalf("failed job: %v", x)
	}
}

// A hot -> delete lifecycle: initialize, roll over, wait in hot until the
// index is a day old, transition, delete.
func TestOS_ISMHotDeleteLifecycle(t *testing.T) {
	e, a := newISM(t)
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-life", `{"policy":{"description":"life","default_state":"hot","states":[
		{"name":"hot","actions":[{"rollover":{"min_doc_count":1}}],"transitions":[{"state_name":"delete","conditions":{"min_index_age":"1d"}}]},
		{"name":"delete","actions":[{"delete":{}}],"transitions":[]}]}}`)
	e.must(200, "PUT", "/ism-life-000001", `{"settings":{"plugins.index_state_management.rollover_alias":"ism-life"},"aliases":{"ism-life":{"is_write_index":true}}}`)
	e.must(200, "POST", "/_plugins/_ism/add/ism-life-000001", `{"policy_id":"ism-life"}`)

	ismTickT(t, a) // initialize
	if x := ismExplainOf(e, "ism-life-000001"); get(x, "state.name") != "hot" {
		t.Fatalf("init: %v", x)
	}
	ismTickT(t, a) // rollover: no docs yet
	x := ismExplainOf(e, "ism-life-000001")
	if get(x, "action.name") != "rollover" || get(x, "step.name") != "attempt_rollover" || get(x, "step.step_status") != "condition_not_met" ||
		get(x, "info.message") != "Pending rollover of index [index=ism-life-000001]" || get(x, "info.conditions.min_doc_count.current") != 0.0 {
		t.Fatalf("pending rollover: %v", x)
	}
	e.must(201, "POST", "/ism-life/_doc?refresh=true", `{"x":1}`)
	ismTickT(t, a)
	x = ismExplainOf(e, "ism-life-000001")
	if get(x, "step.step_status") != "completed" || x["rolled_over"] != true || x["rolled_over_index_name"] != "ism-life-000002" ||
		get(x, "info.message") != "Successfully rolled over index [index=ism-life-000001]" {
		t.Fatalf("rolled over: %v", x)
	}
	al := e.must(200, "GET", "/_alias/ism-life", "")
	if get(al, "ism-life-000002.aliases.ism-life.is_write_index") != true || get(al, "ism-life-000001.aliases.ism-life.is_write_index") != false {
		t.Fatalf("aliases after rollover: %v", al)
	}
	// the new index is not managed (no ism_template)
	if x := ismExplainOf(e, "ism-life-000002"); x["enabled"] != nil {
		t.Fatalf("new index managed: %v", x)
	}

	ismTickT(t, a) // transition: not a day old
	x = ismExplainOf(e, "ism-life-000001")
	if get(x, "action.name") != "transition" || get(x, "step.name") != "attempt_transition_step" || get(x, "step.step_status") != "condition_not_met" ||
		get(x, "info.message") != "Evaluating transition conditions [index=ism-life-000001]" {
		t.Fatalf("waiting to transition: %v", x)
	}
	ismAdvance(a, 25*time.Hour)
	ismTickT(t, a)
	x = ismExplainOf(e, "ism-life-000001")
	// as the plugin: state, action and step are dropped until the move
	if x["transition_to"] != "delete" || get(x, "info.message") != "Transitioning to delete [index=ism-life-000001]" ||
		x["state"] != nil || x["action"] != nil || x["step"] != nil || get(x, "retry_info.failed") != false {
		t.Fatalf("transitioning: %v", x)
	}
	ismTickT(t, a) // enter delete and delete the index
	e.must(404, "GET", "/ism-life-000001", "")
	e.must(200, "GET", "/ism-life-000002", "")
	if all := e.must(200, "GET", "/_plugins/_ism/explain", ""); all["total_managed_indices"] != 0.0 {
		t.Fatalf("deleted index still managed: %v", all)
	}
}

func TestOS_ISMTemplateAutoManage(t *testing.T) {
	e, a := newISM(t)
	e.must(200, "PUT", "/ism-auto-old", "") // older than the template
	time.Sleep(5 * time.Millisecond)
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-tmpl", `{"policy":{"description":"t","default_state":"hot","states":[{"name":"hot"}],"ism_template":{"index_patterns":["ism-auto-*"],"priority":5}}}`)
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-tmpl-lo", `{"policy":{"description":"t","default_state":"hot","states":[{"name":"hot"}],"ism_template":{"index_patterns":["ism-*"],"priority":1}}}`)
	e.must(200, "PUT", "/ism-auto-1", "")
	e.must(200, "PUT", "/other-1", "")
	if x := ismExplainOf(e, "ism-auto-1"); x["policy_id"] != "ism-tmpl" || x["enabled"] != true {
		t.Fatalf("auto-managed: %v", x)
	}
	if x := ismExplainOf(e, "ism-auto-old"); x["enabled"] != nil {
		t.Fatalf("an index older than the template is not managed: %v", x)
	}
	if x := ismExplainOf(e, "other-1"); x["enabled"] != nil {
		t.Fatalf("non-matching index managed: %v", x)
	}
	ismTickT(t, a)
	ismTickT(t, a) // a state with no actions or transitions completes the policy
	x := ismExplainOf(e, "ism-auto-1")
	// as the plugin: a completed policy keeps no state, action, step, retry_info or info
	jsonEq(t, x, `{"index.plugins.index_state_management.policy_id":"ism-tmpl","index.opendistro.index_state_management.policy_id":"ism-tmpl",
		"index":"ism-auto-1","index_uuid":"`+x["index_uuid"].(string)+`","policy_id":"ism-tmpl","policy_seq_no":`+itoa(int(x["policy_seq_no"].(float64)))+`,
		"policy_primary_term":1,"index_creation_date":`+ismJSONNum(x["index_creation_date"])+`,"policy_completed":true,"enabled":true}`)
}

// Actions Brief cannot run are accepted in policies and fail when reached,
// with a clear message; retry resets them.
func TestOS_ISMUnsupportedActionFails(t *testing.T) {
	e, a := newISM(t)
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-failp", `{"policy":{"description":"f","default_state":"a","states":[{"name":"a","actions":[
		{"replica_count":{"number_of_replicas":2}},{"index_priority":{"priority":7}},{"alias":{"actions":[{"add":{"alias":"ism-al"}}]}},
		{"shrink":{"num_new_shards":1}}]}]}}`)
	e.must(200, "PUT", "/ism-f1", "")
	e.must(200, "POST", "/_plugins/_ism/add/ism-f1", `{"policy_id":"ism-failp"}`)
	ismTickT(t, a) // initialize
	ismTickT(t, a)
	if x := ismExplainOf(e, "ism-f1"); get(x, "step.name") != "attempt_set_replica_count" || get(x, "info.message") != "Successfully set number_of_replicas to 2 [index=ism-f1]" {
		t.Fatalf("replica_count: %v", x)
	}
	ismTickT(t, a)
	if x := ismExplainOf(e, "ism-f1"); get(x, "step.name") != "attempt_set_index_priority" || get(x, "info.message") != "Successfully set index priority to 7 [index=ism-f1]" {
		t.Fatalf("index_priority: %v", x)
	}
	ismTickT(t, a) // alias
	ismTickT(t, a) // shrink
	s := e.must(200, "GET", "/ism-f1/_settings", "")
	if get(s, "ism-f1.settings.index.number_of_replicas") != "2" || get(s, "ism-f1.settings.index.priority") != "7" {
		t.Fatalf("settings: %v", s)
	}
	if al := e.must(200, "GET", "/_alias/ism-al", ""); al["ism-f1"] == nil {
		t.Fatalf("alias: %v", al)
	}
	x := ismExplainOf(e, "ism-f1")
	if get(x, "action.name") != "shrink" || get(x, "action.failed") != true || get(x, "step.step_status") != "failed" ||
		get(x, "action.index") != 3.0 || !strings.Contains(get(x, "info.message").(string), "[shrink] action is not supported") {
		t.Fatalf("failed: %v", x)
	}
	ismTickT(t, a) // a failed index stays put
	if y := ismExplainOf(e, "ism-f1"); get(y, "step.start_time") != get(x, "step.start_time") {
		t.Fatalf("failed index moved: %v", y)
	}
	jsonEq(t, e.must(200, "POST", "/_plugins/_ism/retry/ism-f1", ""), `{"updated_indices":1,"failures":false,"failed_indices":[]}`)
	x = ismExplainOf(e, "ism-f1")
	if get(x, "retry_info.failed") != false || get(x, "action.failed") != false || get(x, "info.message") != "Pending retry of failed managed index" {
		t.Fatalf("after retry: %v", x)
	}
	ismTickT(t, a) // and it fails again
	if x = ismExplainOf(e, "ism-f1"); get(x, "action.failed") != true {
		t.Fatalf("retried: %v", x)
	}
}

// A failing step is retried as its retry policy says (count, backoff),
// then fails the action.
func TestOS_ISMStepRetries(t *testing.T) {
	e, a := newISM(t)
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-rollp", `{"policy":{"description":"r","default_state":"hot","states":[{"name":"hot","actions":[{"rollover":{"min_doc_count":1}}]}]}}`)
	e.must(200, "PUT", "/ism-noalias1", "")
	e.must(200, "POST", "/_plugins/_ism/add/ism-noalias1", `{"policy_id":"ism-rollp"}`)
	ismTickT(t, a)
	ismTickT(t, a)
	x := ismExplainOf(e, "ism-noalias1")
	if x["rolled_over"] != false || get(x, "step.name") != "attempt_rollover" || get(x, "step.step_status") != "failed" ||
		get(x, "action.failed") != false || get(x, "action.consumed_retries") != 1.0 || get(x, "action.last_retry_time") == 0.0 ||
		get(x, "info.message") != "Missing rollover_alias index setting [index=ism-noalias1]" {
		t.Fatalf("first failure: %v", x)
	}
	ismTickT(t, a) // backing off: nothing happens
	if y := ismExplainOf(e, "ism-noalias1"); get(y, "action.consumed_retries") != 1.0 {
		t.Fatalf("backoff: %v", y)
	}
	for _, d := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute} {
		ismAdvance(a, d)
		ismTickT(t, a)
	}
	// retries used up (as the real server, count 2 there): the action
	// fails; consumed_retries and last_retry_time stay, the step keeps the
	// start of its first attempt, retry_info stays unfailed, info is the
	// step's message
	y := ismExplainOf(e, "ism-noalias1")
	if get(y, "action.failed") != true || get(y, "action.consumed_retries") != 3.0 {
		t.Fatalf("retries exhausted: %v", y)
	}
	jsonEq(t, y["step"], `{"name":"attempt_rollover","start_time":`+ismNumOf(x, "step.start_time")+`,"step_status":"failed"}`)
	jsonEq(t, y["retry_info"], `{"failed":false,"consumed_retries":0}`)
	jsonEq(t, y["info"], `{"message":"Missing rollover_alias index setting [index=ism-noalias1]"}`)
	if ismNumOf(y, "action.start_time") != ismNumOf(x, "action.start_time") || y["enabled"] != true {
		t.Fatalf("retries exhausted: %v", y)
	}
	ismTickT(t, a) // the pass after the failure disables the job, metadata as it was
	z := ismExplainOf(e, "ism-noalias1")
	if z["enabled"] != false {
		t.Fatalf("failed job: %v", z)
	}
	delete(z, "enabled")
	delete(y, "enabled")
	jsonEq(t, z, string(ismJSON(y)))

	// retry: the action starts over, its step dropped, the job enabled
	e.must(200, "POST", "/_plugins/_ism/retry/ism-noalias1", "")
	x = ismExplainOf(e, "ism-noalias1")
	jsonEq(t, x["action"], `{"name":"rollover","start_time":null,"index":0,"failed":false,"consumed_retries":0,"last_retry_time":null}`)
	if x["step"] != nil || x["enabled"] != true || get(x, "info.message") != "Pending retry of failed managed index" {
		t.Fatalf("after retry: %v", x)
	}
	ismTickT(t, a)
	x = ismExplainOf(e, "ism-noalias1")
	if get(x, "action.consumed_retries") != 1.0 || get(x, "action.start_time") == nil || ismNumOf(x, "action.start_time") != ismNumOf(x, "step.start_time") ||
		get(x, "step.step_status") != "failed" {
		t.Fatalf("retried: %v", x)
	}
}

func TestOS_ISMCron(t *testing.T) {
	c, err := ismParseCron("*/15 2 * * 1-5")
	if err != nil {
		t.Fatal(err)
	}
	from := time.Date(2026, 12, 5, 3, 0, 0, 0, time.UTC) // a Saturday
	next, ok := c.next(from)
	if !ok || !next.Equal(time.Date(2026, 12, 7, 2, 0, 0, 0, time.UTC)) {
		t.Fatalf("next: %v", next)
	}
	if _, err := ismParseCron("* * *"); err == nil || err.Error() != "Cron expression contains 3 parts but we expect one of [5]" {
		t.Fatalf("bad cron: %v", err)
	}
	if ismNextName("logs-000009") != "logs-000010" || ismNextName("logs") != "" {
		t.Fatal("ismNextName")
	}
}

// ismNum is a JSON number field of explain as its literal.
func ismNumOf(x map[string]any, path string) string { return ismJSONNum(get(x, path)) }

// read_write and alias steps, and the transition evaluation, as captured
// from a real OpenSearch 3.10.1 runner (job_interval 1).
func TestOS_ISMReadWriteAliasTransition(t *testing.T) {
	e, a := newISM(t)
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-rwp", `{"policy":{"description":"rw","default_state":"a","states":[{"name":"a","actions":[
		{"read_only":{}},{"read_write":{}},{"alias":{"actions":[{"add":{"alias":"ism-al1"}},{"add":{"aliases":["ism-al2","ism-al3"]}}]}},
		{"alias":{"actions":[{"remove":{"alias":"ism-al2"}}]}}],"transitions":[{"state_name":"b","conditions":{"min_doc_count":1000}}]},{"name":"b"}]}}`)
	e.must(200, "PUT", "/ism-rw-1", "")
	e.must(200, "POST", "/_plugins/_ism/add/ism-rw-1", `{"policy_id":"ism-rwp"}`)
	ismTickT(t, a) // initialize
	ismTickT(t, a) // read_only
	ismTickT(t, a)
	x := ismExplainOf(e, "ism-rw-1")
	jsonEq(t, x["action"], `{"name":"read_write","start_time":`+ismNumOf(x, "action.start_time")+`,"index":1,"failed":false,"consumed_retries":0,"last_retry_time":0}`)
	jsonEq(t, x["step"], `{"name":"set_read_write","start_time":`+ismNumOf(x, "action.start_time")+`,"step_status":"completed"}`)
	jsonEq(t, x["info"], `{"message":"Successfully set index to read-write [index=ism-rw-1]"}`)
	e.must(201, "PUT", "/ism-rw-1/_doc/1", `{"x":1}`)
	for i := 2; i <= 3; i++ {
		ismTickT(t, a)
		x = ismExplainOf(e, "ism-rw-1")
		if get(x, "action.name") != "alias" || get(x, "action.index") != float64(i) || get(x, "step.name") != "attempt_alias" ||
			get(x, "step.step_status") != "completed" || x["info"] == nil {
			t.Fatalf("alias %d: %v", i, x)
		}
		jsonEq(t, x["info"], `{"message":"Successfully updated alias [index=ism-rw-1]"}`)
	}
	jsonEq(t, e.must(200, "GET", "/ism-rw-1/_alias", ""), `{"ism-rw-1":{"aliases":{"ism-al1":{},"ism-al3":{}}}}`)

	// the transition action: index -1, the step starts with it, and keeps
	// its start while the condition stays unmet
	ismTickT(t, a)
	x = ismExplainOf(e, "ism-rw-1")
	start := ismNumOf(x, "action.start_time")
	jsonEq(t, x["action"], `{"name":"transition","start_time":`+start+`,"index":-1,"failed":false,"consumed_retries":0,"last_retry_time":0}`)
	jsonEq(t, x["step"], `{"name":"attempt_transition_step","start_time":`+start+`,"step_status":"condition_not_met"}`)
	jsonEq(t, x["info"], `{"message":"Evaluating transition conditions [index=ism-rw-1]"}`)
	r := e.do("GET", "/_plugins/_ism/explain/ism-rw-1", "")
	if !strings.Contains(string(r.raw), `"action":{"name":"transition","start_time":`+start+`,"index":-1,"failed":false,"consumed_retries":0,"last_retry_time":0},"step":{"name":"attempt_transition_step","start_time":`+start+`,"step_status":"condition_not_met"},"retry_info":{"failed":false,"consumed_retries":0},"info":{"message":"Evaluating transition conditions [index=ism-rw-1]"},"enabled":true}`) {
		t.Fatalf("transition order: %s", r.raw)
	}
	ismAdvance(a, time.Minute)
	ismTickT(t, a)
	x = ismExplainOf(e, "ism-rw-1")
	if ismNumOf(x, "action.start_time") != start || ismNumOf(x, "step.start_time") != start {
		t.Fatalf("transition re-evaluated: %v", x)
	}
}

// change_policy: with no state the index stays in its state and, at its
// transitions, evaluates the new policy's anew; with a state it moves
// there. Shapes captured from a real OpenSearch 3.10.1.
func TestOS_ISMChangePolicyShapes(t *testing.T) {
	e, a := newISM(t)
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-cp1", `{"policy":{"description":"cp1","default_state":"a","states":[
		{"name":"a","actions":[],"transitions":[{"state_name":"b","conditions":{"min_doc_count":1000}}]},{"name":"b"}]}}`)
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-cp2", `{"policy":{"description":"cp2","default_state":"x","states":[
		{"name":"x","actions":[{"read_only":{}}]},{"name":"a","actions":[{"index_priority":{"priority":3}}]}]}}`)
	e.must(200, "PUT", "/ism-cp-1", "")
	e.must(200, "PUT", "/ism-cp-2", "")
	e.must(200, "POST", "/_plugins/_ism/add/ism-cp-*", `{"policy_id":"ism-cp1"}`)
	ismTickT(t, a) // initialize
	ismTickT(t, a) // transition: condition not met
	x1 := ismExplainOf(e, "ism-cp-1")
	stateStart := ismNumOf(x1, "state.start_time")
	if get(x1, "action.index") != -1.0 || get(x1, "step.step_status") != "condition_not_met" {
		t.Fatalf("evaluating: %v", x1)
	}
	e.must(200, "POST", "/_plugins/_ism/change_policy/ism-cp-1", `{"policy_id":"ism-cp2"}`)
	e.must(200, "POST", "/_plugins/_ism/change_policy/ism-cp-2", `{"policy_id":"ism-cp2","state":"x"}`)
	// not applied until the next run
	if x := ismExplainOf(e, "ism-cp-1"); x["policy_id"] != "ism-cp1" {
		t.Fatalf("applied early: %v", x)
	}
	ismAdvance(a, time.Minute)
	ismTickT(t, a)
	x1 = ismExplainOf(e, "ism-cp-1")
	seq := ismNumOf(x1, "policy_seq_no")
	jsonEq(t, x1, `{"index.plugins.index_state_management.policy_id":"ism-cp2","index.opendistro.index_state_management.policy_id":"ism-cp2",
		"index":"ism-cp-1","index_uuid":"`+x1["index_uuid"].(string)+`","policy_id":"ism-cp2","policy_seq_no":`+seq+`,"policy_primary_term":1,
		"index_creation_date":`+ismNumOf(x1, "index_creation_date")+`,"state":{"name":"a","start_time":`+stateStart+`},
		"action":{"name":"transition","start_time":`+ismNumOf(x1, "action.start_time")+`,"index":-1,"failed":false,"consumed_retries":0,"last_retry_time":0},
		"retry_info":{"failed":false,"consumed_retries":0},"info":{"message":"Attempting to change policy to ism-cp2"},"enabled":true}`)
	x2 := ismExplainOf(e, "ism-cp-2")
	jsonEq(t, x2, `{"index.plugins.index_state_management.policy_id":"ism-cp2","index.opendistro.index_state_management.policy_id":"ism-cp2",
		"index":"ism-cp-2","index_uuid":"`+x2["index_uuid"].(string)+`","policy_id":"ism-cp2","policy_seq_no":`+seq+`,"policy_primary_term":1,
		"index_creation_date":`+ismNumOf(x2, "index_creation_date")+`,"transition_to":"x",
		"retry_info":{"failed":false,"consumed_retries":0},"info":{"message":"Attempting to change policy to ism-cp2"},"enabled":true}`)
	r := e.do("GET", "/_plugins/_ism/explain/ism-cp-2", "")
	if !strings.Contains(string(r.raw), `"policy_primary_term":1,"index_creation_date":`+ismNumOf(x2, "index_creation_date")+`,"transition_to":"x","retry_info":`) {
		t.Fatalf("change_policy order: %s", r.raw)
	}

	ismTickT(t, a)
	// cp-1 was at its transitions: cp2's state a has none, so the policy
	// completes without running a's index_priority
	x1 = ismExplainOf(e, "ism-cp-1")
	if x1["policy_completed"] != true || x1["state"] != nil || x1["action"] != nil || x1["enabled"] != true {
		t.Fatalf("cp-1 in cp2: %v", x1)
	}
	if s := e.must(200, "GET", "/ism-cp-1/_settings", ""); get(s, "ism-cp-1.settings.index.priority") != nil {
		t.Fatalf("index_priority ran: %v", s)
	}
	// cp-2 enters x and runs its first action in the same run
	x2 = ismExplainOf(e, "ism-cp-2")
	if get(x2, "state.name") != "x" || ismNumOf(x2, "state.start_time") != ismNumOf(x2, "action.start_time") ||
		get(x2, "action.name") != "read_only" || get(x2, "action.index") != 0.0 || get(x2, "step.name") != "set_read_only" ||
		get(x2, "info.message") != "Successfully set index to read-only [index=ism-cp-2]" || x2["transition_to"] != nil {
		t.Fatalf("cp-2 in cp2: %v", x2)
	}
	ismTickT(t, a) // the pass after the policy completes disables the job
	if x1 = ismExplainOf(e, "ism-cp-1"); x1["enabled"] != false || x1["policy_completed"] != true {
		t.Fatalf("completed job: %v", x1)
	}
}

// The plugin's queryString (explain and policy list) is a Lucene
// query_string over the whole keyword: case-sensitive globs, AND by
// default, OR/NOT/-/+; commas do not separate; an empty one matches
// nothing. Answers captured from a real OpenSearch 3.10.1.
func TestOS_ISMQueryString(t *testing.T) {
	names := []string{"ism2-cp-1", "ism2-cp-2", "ism2-noalias-1", "ism2-rw-1"}
	cases := []struct {
		q    string
		want string
	}{
		{"ism2", ""}, {"*ism2*", "ism2-cp-1 ism2-cp-2 ism2-noalias-1 ism2-rw-1"}, {"cp", ""}, {"*cp*", "ism2-cp-1 ism2-cp-2"},
		{"ism2-c*", "ism2-cp-1 ism2-cp-2"}, {"cp*", ""}, {"*p-1", "ism2-cp-1"}, {"rw", ""}, {"1", ""},
		{"ism2-cp-1", "ism2-cp-1"}, {"ISM2-CP-1", ""}, {"*oal*", "ism2-noalias-1"}, {"ism2-cp", ""},
		{"*-1", "ism2-cp-1 ism2-noalias-1 ism2-rw-1"}, {"cp 1", ""}, {"-cp", "ism2-cp-1 ism2-cp-2 ism2-noalias-1 ism2-rw-1"},
		{"IsM2*", ""}, {"*cp* *rw*", ""}, {"*cp*,*-1", ""}, {"*cp* *-1", "ism2-cp-1"}, {"*cp* -*-1", "ism2-cp-2"},
		{"*cp* OR *rw*", "ism2-cp-1 ism2-cp-2 ism2-rw-1"}, {"ism2-cp-1 ism2-rw-1", ""}, {"*cp* AND *-1", "ism2-cp-1"},
		{" ", ""}, {"", ""}, {"*", "ism2-cp-1 ism2-cp-2 ism2-noalias-1 ism2-rw-1"},
		{"ism2-cp-?", "ism2-cp-1 ism2-cp-2"}, {"ism2-cp?1", "ism2-cp-1"}, {"+*cp*", "ism2-cp-1 ism2-cp-2"},
		{"NOT *cp*", "ism2-noalias-1 ism2-rw-1"}, {"-*cp* -*rw*", "ism2-noalias-1"},
		{"*cp* OR *rw* -*-2", "ism2-cp-1 ism2-rw-1"}, {"*cp* OR *rw* *-1", "ism2-cp-1 ism2-noalias-1 ism2-rw-1"},
		{"*cp* *-1 OR *rw*", "ism2-cp-1 ism2-cp-2"}, {"*rw* OR *cp* AND *-2", "ism2-cp-2"},
		{"*cp* || *rw*", "ism2-cp-1 ism2-cp-2 ism2-rw-1"}, {"*cp* && *-1", "ism2-cp-1"}, {"!*cp*", "ism2-noalias-1 ism2-rw-1"},
		{"*cp* NOT *-1", "ism2-cp-2"},
	}
	for _, c := range cases {
		var got []string
		for _, n := range names {
			if ismQueryString(c.q, n) {
				got = append(got, n)
			}
		}
		if strings.Join(got, " ") != c.want {
			t.Errorf("queryString %q: %v, want %q", c.q, got, c.want)
		}
	}

	// through the routes: absent matches all, empty nothing
	e, _ := newISM(t)
	e.must(201, "PUT", "/_plugins/_ism/policies/ism-a", `{"policy":{"description":"p","default_state":"a","states":[{"name":"a"}]}}`)
	e.must(200, "PUT", "/ism-auto-1", "")
	e.must(200, "POST", "/_plugins/_ism/add/ism-auto-1", `{"policy_id":"ism-a"}`)
	for q, n := range map[string]float64{"": 1, "?queryString=": 0, "?queryString=*ism-a*": 1, "?queryString=*a*,*b*": 0} {
		if l := e.must(200, "GET", "/_plugins/_ism/policies"+q, ""); l["total_policies"] != n {
			t.Fatalf("policies %q: %v", q, l)
		}
		if l := e.must(200, "GET", "/_plugins/_ism/explain"+q, ""); l["total_managed_indices"] != n {
			t.Fatalf("explain %q: %v", q, l)
		}
	}
}
