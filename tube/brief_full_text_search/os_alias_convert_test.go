package brief

import "testing"

// Turning an index into an alias in one _aliases request, as OSD's
// saved-objects migration does with a legacy .kibana index (reindex it
// to .kibana_1, then remove_index .kibana and add .kibana_1 as alias
// .kibana). OpenSearch checks an add against the indices left once the
// request's remove_index actions are done, whichever comes first in it
// (recorded from 3.10.1); an alias over a live index stays refused,
// with OpenSearch's wording.
func TestOS_AliasReplacesIndex(t *testing.T) {
	e := newES(t)
	e.os = true
	for _, ix := range []string{"legacy", "legacy_1", "lg2", "lg2_1", "lg3"} {
		e.must(200, "PUT", "/"+ix, `{}`)
		e.must(201, "PUT", "/"+ix+"/_doc/1?refresh=true", `{"from":"`+ix+`"}`)
	}
	e.must(200, "POST", "/_aliases", `{"actions":[{"remove_index":{"index":"legacy"}},{"add":{"index":"legacy_1","alias":"legacy"}}]}`)
	r := e.must(200, "GET", "/legacy/_doc/1", "")
	if src := r["_source"].(map[string]any); src["from"] != "legacy_1" || r["_index"] != "legacy_1" {
		t.Errorf("legacy now reads %v", r)
	}
	// the add first
	e.must(200, "POST", "/_aliases", `{"actions":[{"add":{"index":"lg2_1","alias":"lg2"}},{"remove_index":{"index":"lg2"}}]}`)
	if r := e.must(200, "GET", "/lg2/_search", ""); r["hits"].(map[string]any)["hits"].([]any)[0].(map[string]any)["_index"] != "lg2_1" {
		t.Errorf("lg2 now searches %v", r)
	}
	// over a live index
	b := e.do("POST", "/_aliases", `{"actions":[{"add":{"index":"lg2_1","alias":"lg3"}}]}`)
	er, _ := b.body["error"].(map[string]any)
	if b.status != 400 || er == nil || er["type"] != "invalid_alias_name_exception" ||
		er["reason"] != "Invalid alias name [lg3], an index exists with the same name as the alias" || er["index"] != "lg3" || er["index_uuid"] == nil {
		t.Errorf("alias over an index: %d %s", b.status, b.raw)
	}
}
