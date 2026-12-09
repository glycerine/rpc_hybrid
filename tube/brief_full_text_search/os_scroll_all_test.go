package brief

import (
	"fmt"
	"strings"
	"testing"
)

// A scroll pages through every hit, past the 10000 result window
// (OSD's saved-objects migration and export read by scroll).
func TestOS_ScrollPastWindow(t *testing.T) {
	e := newES(t)
	e.os = true
	var bulk strings.Builder
	const n = 12345
	for i := 0; i < n; i++ {
		fmt.Fprintf(&bulk, "{\"index\":{\"_index\":\"sc\",\"_id\":\"%d\"}}\n{\"i\":%d}\n", i, i)
	}
	e.must(200, "POST", "/_bulk?refresh=true", bulk.String())
	r := e.must(200, "POST", "/sc/_search?scroll=1m", `{"size":5000}`)
	seen := map[string]bool{}
	for {
		hs := r["hits"].(map[string]any)["hits"].([]any)
		if len(hs) == 0 {
			break
		}
		for _, h := range hs {
			seen[h.(map[string]any)["_id"].(string)] = true
		}
		if tot := r["hits"].(map[string]any)["total"].(map[string]any)["value"]; fmt.Sprint(tot) != fmt.Sprint(n) {
			t.Fatalf("total %v, want %d", tot, n)
		}
		r = e.must(200, "POST", "/_search/scroll", fmt.Sprintf(`{"scroll":"1m","scroll_id":%q}`, r["_scroll_id"]))
	}
	if len(seen) != n {
		t.Errorf("scrolled %d distinct docs, want %d", len(seen), n)
	}
}
