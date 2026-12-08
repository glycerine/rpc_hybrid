package brief

import (
	"fmt"
	"testing"
)

// A hit lists the named queries (_name, at the query or at its field)
// it matched, each once, in matched_queries; a hit that matched none
// has no matched_queries.
func TestOS_MatchedQueries(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/mq", `{"mappings":{"properties":{"title":{"type":"text"},"tag":{"type":"keyword"}}}}`)
	e.must(200, "POST", "/mq/_bulk?refresh=true", `{"index":{"_id":"1"}}
{"title":"alpha beta","tag":"x"}
{"index":{"_id":"2"}}
{"title":"alpha","tag":"y"}
{"index":{"_id":"3"}}
{"title":"gamma","tag":"z"}
`)
	r := e.must(200, "POST", "/mq/_search", `{"query":{"bool":{"should":[
		{"match":{"title":{"query":"alpha","_name":"has-alpha"}}},
		{"term":{"tag":{"value":"x","_name":"tag-x"}}},
		{"match":{"title":"nomatch"}},
		{"bool":{"_name":"beta-or-gamma","should":[{"match":{"title":"beta"}},{"match":{"title":"gamma"}}]}}
	]}},"sort":["_doc"]}`)
	want := map[string]string{"1": "[has-alpha tag-x beta-or-gamma]", "2": "[has-alpha]", "3": "[beta-or-gamma]"}
	hits := get(r, "hits.hits").([]any)
	if len(hits) != 3 {
		t.Fatalf("%d hits: %v", len(hits), r)
	}
	for _, h := range hits {
		hm := h.(map[string]any)
		id := hm["_id"].(string)
		if got := fmt.Sprint(hm["matched_queries"]); got != want[id] {
			t.Errorf("doc %s matched_queries %s, want %s", id, got, want[id])
		}
	}
	r = e.must(200, "POST", "/mq/_search", `{"query":{"match":{"title":"gamma"}}}`)
	if h := get(r, "hits.hits.0").(map[string]any); h["matched_queries"] != nil {
		t.Fatalf("unnamed query: matched_queries %v", h["matched_queries"])
	}
}
