package brief

import (
	"testing"
	"time"
)

// A mapping change applies to documents indexed after it, as in
// OpenSearch: a multi-field added to a field, or a field mapped under
// dynamic: false, finds none of the documents indexed before (nothing is
// re-indexed behind the user's back), finds those indexed after, and
// finds the old ones once _update_by_query has re-indexed them.
func TestES_MappingChangeAppliesToNewDocs(t *testing.T) {
	e := newOS(t, "a", "b", "c")
	e.must(200, "PUT", "/m", `{"settings":{"number_of_shards":1},"mappings":{"dynamic":false,"properties":{"title":{"type":"text"}}}}`)
	e.must(201, "PUT", "/m/_doc/1?refresh=true", `{"title":"Quick Fox","tag":"red"}`)
	e.must(201, "PUT", "/m/_doc/2?refresh=true", `{"title":"Slow Dog","tag":"blue"}`)
	count := func(q string) int {
		m := e.must(200, "POST", "/m/_search", `{"query":`+q+`}`)
		return num(m["hits"].(map[string]any)["total"].(map[string]any)["value"])
	}
	if n := count(`{"term":{"title":"fox"}}`); n != 1 {
		t.Fatalf("term title fox: %d hits, want 1", n)
	}
	e.must(200, "PUT", "/m/_mapping", `{"properties":{"title":{"type":"text","fields":{"raw":{"type":"keyword"}}},"tag":{"type":"keyword"}}}`)
	// every replica has the new mappings before the new doc is written
	time.Sleep(100 * time.Millisecond)
	e.must(201, "PUT", "/m/_doc/3?refresh=true", `{"title":"Quick Fox","tag":"blue"}`)
	if n := count(`{"term":{"title.raw":"Quick Fox"}}`); n != 1 {
		t.Fatalf("term title.raw: %d hits, want 1 (the doc indexed after the change)", n)
	}
	if n := count(`{"term":{"tag":"blue"}}`); n != 1 {
		t.Fatalf("term tag: %d hits, want 1 (the doc indexed after the change)", n)
	}
	if n := count(`{"match":{"title":"fox"}}`); n != 2 {
		t.Fatalf("match title fox: %d hits, want 2", n)
	}
	e.must(200, "POST", "/m/_update_by_query?refresh=true", ``)
	if n := count(`{"term":{"title.raw":"Quick Fox"}}`); n != 2 {
		t.Fatalf("term title.raw after _update_by_query: %d hits, want 2", n)
	}
	if n := count(`{"term":{"tag":"blue"}}`); n != 2 {
		t.Fatalf("term tag after _update_by_query: %d hits, want 2", n)
	}
}
