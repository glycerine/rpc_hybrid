package brief

import (
	"testing"
	"time"
)

// A mapping change that reaches documents already indexed (a multi-field
// added to a field they have; a field mapped under dynamic: false that
// they carry) is seen by searches as before: the shard re-indexes its
// documents under the new mappings rather than answer from postings
// that lack them.
func TestES_MappingChangeReindexes(t *testing.T) {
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
	if n := count(`{"term":{"title.raw":"Quick Fox"}}`); n != 1 {
		t.Fatalf("term title.raw after adding it: %d hits, want 1", n)
	}
	if n := count(`{"term":{"tag":"blue"}}`); n != 1 {
		t.Fatalf("term tag after mapping it: %d hits, want 1", n)
	}
	if n := count(`{"match":{"title":"dog"}}`); n != 1 {
		t.Fatalf("match title dog: %d hits, want 1", n)
	}
	// the replicas re-index, and then answer from the index again
	deadline := time.Now().Add(10 * time.Second)
	for _, id := range []string{"a", "b", "c"} {
		lr := e.c.node(id).local(ShardKey{"m", 0})
		if lr == nil {
			continue
		}
		for lr.sh.esStale.Load() {
			if time.Now().After(deadline) {
				t.Fatalf("node %s: still re-indexing", id)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if n := count(`{"term":{"title.raw":"Quick Fox"}}`); n != 1 {
		t.Fatalf("term title.raw after re-indexing: %d hits, want 1", n)
	}
	if n := count(`{"term":{"tag":"blue"}}`); n != 1 {
		t.Fatalf("term tag after re-indexing: %d hits, want 1", n)
	}
}
