package brief

import (
	"fmt"
	"strings"
	"testing"
)

// A point in time pins a bleve snapshot of each shard: searches under it
// read their candidates, statistics and _shard_doc positions from it, and
// only the candidates' sources (as of the PIT: a document changed since
// is its before-image) from the store, never every document of the
// shard. Updates, deletes and inserts after the PIT are not seen, and
// pages by _shard_doc walk every document of the PIT once, in order.
func TestES_PitSearchesPinnedSnapshot(t *testing.T) {
	e := newOS(t, "a", "b", "c")
	e.must(200, "PUT", "/p", `{"settings":{"number_of_shards":1},"mappings":{"properties":{"body":{"type":"text"},"n":{"type":"long"}}}}`)
	var b strings.Builder
	for i := 0; i < 60; i++ {
		fmt.Fprintf(&b, "{\"index\":{\"_id\":\"d%02d\"}}\n{\"body\":\"fox %d\",\"n\":%d}\n", i, i, i)
	}
	e.must(200, "POST", "/p/_bulk?refresh=true", b.String())
	pit := e.must(200, "POST", "/p/_search/point_in_time?keep_alive=1m", "")["pit_id"].(string)
	// after the PIT: d00 no longer has fox, d01 is gone, d99 is new
	e.must(200, "PUT", "/p/_doc/d00?refresh=true", `{"body":"dog","n":0}`)
	e.must(200, "DELETE", "/p/_doc/d01?refresh=true", "")
	e.must(201, "PUT", "/p/_doc/d99?refresh=true", `{"body":"fox new","n":99}`)

	scans := fullScans.Load()
	m := e.must(200, "POST", "/_search", fmt.Sprintf(`{"size":0,"pit":{"id":%q},"query":{"match":{"body":"fox"}}}`, pit))
	if n := num(m["hits"].(map[string]any)["total"].(map[string]any)["value"]); n != 60 {
		t.Fatalf("match fox under the PIT: %d hits, want 60", n)
	}
	var seen []string
	var after string
	for page := 0; page < 10; page++ {
		body := fmt.Sprintf(`{"size":25,"pit":{"id":%q},"query":{"match":{"body":"fox"}},"sort":["_shard_doc"]`, pit)
		if after != "" {
			body += `,"search_after":` + after
		}
		m := e.must(200, "POST", "/_search", body+"}")
		hits := m["hits"].(map[string]any)["hits"].([]any)
		if len(hits) == 0 {
			break
		}
		for _, h := range hits {
			hm := h.(map[string]any)
			seen = append(seen, hm["_id"].(string))
			if hm["_id"] == "d00" && !strings.Contains(fmt.Sprint(hm["_source"]), "fox") {
				t.Fatalf("d00 under the PIT: %v, want its source as of the PIT", hm["_source"])
			}
			sv := hm["sort"].([]any)
			after = fmt.Sprintf("[%v]", sv[0])
		}
	}
	if len(seen) != 60 || seen[0] != "d00" || seen[1] != "d01" || seen[59] != "d59" {
		t.Fatalf("pages by _shard_doc: %d docs %v, want d00..d59 in order", len(seen), seen)
	}
	for i := 1; i < len(seen); i++ {
		if seen[i] <= seen[i-1] {
			t.Fatalf("pages by _shard_doc out of order at %d: %v", i, seen)
		}
	}
	if d := fullScans.Load() - scans; d != 0 {
		t.Fatalf("searches under the PIT read every document %d times, want never", d)
	}
}
