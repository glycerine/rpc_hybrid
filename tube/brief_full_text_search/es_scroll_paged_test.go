package brief

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// Paged scrolls (es_scroll.go): over several shards, a scroll's pages,
// joined, are exactly the plain search's hits in its order (by score
// and by a sort); documents changed or deleted after the scroll began
// come back as they were then; the coordinator keeps no snapshot of the
// hits; clear_scroll lets go of the shards' cursors; a search the
// coordinator must see every hit of still scrolls (as a snapshot).
func TestES_ScrollPaged(t *testing.T) {
	e := newES(t)
	e.os = true
	e.must(200, "PUT", "/ps", `{"settings":{"number_of_shards":4},"mappings":{"properties":{"n":{"type":"integer"},"k":{"type":"keyword"},"t":{"type":"text"}}}}`)
	words := []string{"red", "green", "blue", "gold"}
	var bulk strings.Builder
	const N = 3000
	for i := 0; i < N; i++ {
		// repeated words give many score levels, and ties across shards
		t := strings.Repeat(words[i%4]+" ", 1+i%3) + words[(i/4)%4]
		fmt.Fprintf(&bulk, "{\"index\":{\"_index\":\"ps\",\"_id\":\"d%04d\"}}\n{\"n\":%d,\"k\":\"k%d\",\"t\":%q}\n", i, i%50, i%7, t)
	}
	e.must(200, "POST", "/_bulk?refresh=true", bulk.String())

	type hit struct{ id, src string }
	hitsOf := func(r map[string]any) []hit {
		var out []hit
		for _, h := range r["hits"].(map[string]any)["hits"].([]any) {
			m := h.(map[string]any)
			out = append(out, hit{m["_id"].(string), fmt.Sprint(m["_source"])})
		}
		return out
	}
	scroll := func(body string, between func(page int)) (all []hit, id string) {
		t.Helper()
		r := e.must(200, "POST", "/ps/_search?scroll=1m", body)
		total := r["hits"].(map[string]any)["total"]
		for page := 0; ; page++ {
			hs := hitsOf(r)
			if len(hs) == 0 {
				break
			}
			all = append(all, hs...)
			if between != nil {
				between(page)
			}
			id = r["_scroll_id"].(string)
			r = e.must(200, "POST", "/_search/scroll", fmt.Sprintf(`{"scroll":"1m","scroll_id":%q}`, id))
			if got := r["hits"].(map[string]any)["total"]; fmt.Sprint(got) != fmt.Sprint(total) {
				t.Fatalf("page %d total %v, first page %v", page+1, got, total)
			}
		}
		return all, id
	}
	same := func(name string, got, want []hit) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: %d hits, want %d", name, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: hit %d is %v, want %v", name, i, got[i], want[i])
			}
		}
	}
	for _, q := range []struct{ name, query, sort string }{
		{"by score", `{"match":{"t":"red gold"}}`, ""},
		{"by n desc, k", `{"match_all":{}}`, `,"sort":[{"n":"desc"},{"k":"asc"}]`},
		{"by n, of a filter", `{"bool":{"filter":{"range":{"n":{"gte":10}}}}}`, `,"sort":["n"]`},
	} {
		want := hitsOf(e.must(200, "POST", "/ps/_search", `{"size":3000,"query":`+q.query+q.sort+`}`))
		if len(want) < 500 {
			t.Fatalf("%s: only %d matches", q.name, len(want))
		}
		got, id := scroll(`{"size":97,"query":`+q.query+q.sort+`}`, func(page int) {
			if page == 0 {
				if n := cursors(e.c); n != 4 {
					t.Errorf("%s: %d shard cursors open, want 4", q.name, n)
				}
			}
		})
		same(q.name, got, want)
		e.must(200, "DELETE", "/_search/scroll", fmt.Sprintf(`{"scroll_id":[%q]}`, id))
		waitCursors(t, e.c, 0)
	}

	// a snapshot: writes after the first page are not seen
	want := hitsOf(e.must(200, "POST", "/ps/_search", `{"size":3000,"sort":["n",{"k":"desc"}]}`))
	got, id := scroll(`{"size":500,"sort":["n",{"k":"desc"}]}`, func(page int) {
		if page != 0 {
			return
		}
		e.must(200, "DELETE", "/ps/_doc/d2999?refresh=true", "")
		e.must(200, "POST", "/ps/_update/d2998?refresh=true", `{"doc":{"t":"changed"}}`)
		e.must(201, "PUT", "/ps/_doc/new?refresh=true", `{"n":-1}`)
	})
	same("snapshot", got, want)
	e.must(200, "DELETE", "/_search/scroll", fmt.Sprintf(`{"scroll_id":[%q]}`, id))
	waitCursors(t, e.c, 0)

	// post_filter: the coordinator sees every hit; a snapshot scroll
	want = hitsOf(e.must(200, "POST", "/ps/_search", `{"size":3000,"sort":["n","k"],"post_filter":{"term":{"k":"k3"}}}`))
	got, _ = scroll(`{"size":100,"sort":["n","k"],"post_filter":{"term":{"k":"k3"}}}`, nil)
	same("post_filter", got, want)

	// a scroll that is gone
	r := e.do("POST", "/_search/scroll", fmt.Sprintf(`{"scroll":"1m","scroll_id":%q}`, id))
	if r.status != 404 {
		t.Errorf("cleared scroll: %d %s", r.status, r.raw)
	}
}

// cursors counts the scroll cursors the cluster's shards hold.
func cursors(c *testCluster) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, nd := range c.nodes {
		nd.pits.mu.Lock()
		for _, p := range nd.pits.m {
			if p.cursor != nil {
				n++
			}
		}
		nd.pits.mu.Unlock()
	}
	return n
}

func waitCursors(t *testing.T, c *testCluster, want int) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if cursors(c) == want {
			return
		}
	}
	t.Fatalf("%d scroll cursors open, want %d", cursors(c), want)
}
