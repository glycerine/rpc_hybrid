package brief

import (
	"encoding/json"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
)

// shardFields lists the fields of node a's copy of shard 0 of index.
func shardFields(t *testing.T, c *testCluster, index string) []string {
	t.Helper()
	lr := c.node("a").local(ShardKey{index, 0})
	if lr == nil || lr.sh == nil {
		t.Fatalf("node a holds no shard 0 of %s", index)
	}
	// a backup indexes on its own time: wait until it has
	deadline := time.Now().Add(10 * time.Second)
	for {
		fs, err := lr.sh.idx.Fields()
		if err != nil {
			t.Fatal(err)
		}
		if len(fs) > 1 || time.Now().After(deadline) {
			return fs
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The composite _all field (every field's terms indexed a second time)
// is an index option, off unless asked for: settings all_field natively,
// index.brief.all_field by the ES API. Searches that name no field still
// find documents without it, over the index's own fields.
func TestAllField_OffByDefault(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	load := func(index, settings string) {
		api.must(200, "PUT", "/"+index, settings)
		var b strings.Builder
		for i := 0; i < 30; i++ {
			b.WriteString(`{"index":{"_id":"d` + itoa(i) + `"}}` + "\n")
			src, _ := json.Marshal(map[string]any{"title": "doc " + itoa(i), "body": "alpha " + map[bool]string{true: "beta", false: "gamma"}[i%3 == 0], "n": i})
			b.Write(src)
			b.WriteString("\n")
		}
		api.must(200, "POST", "/"+index+"/_bulk?refresh=wait_for", b.String())
	}
	load("off", `{"settings":{"shards":1}}`)
	load("on", `{"settings":{"shards":1,"all_field":true}}`)

	if fs := shardFields(t, c, "off"); slices.Contains(fs, "_all") {
		t.Fatalf("default index has an _all field: %v", fs)
	}
	if fs := shardFields(t, c, "on"); !slices.Contains(fs, "_all") {
		t.Fatalf("all_field index has no _all field: %v", fs)
	}
	for _, ix := range []string{"off", "on"} {
		m := api.must(200, "GET", "/"+ix+"/_search?q="+url.QueryEscape("beta")+"&size=0", "")
		if n := num(m["hits"].(map[string]any)["total"]); n != 10 {
			t.Fatalf("%s: fieldless q=beta: %d hits, want 10", ix, n)
		}
		m = api.must(200, "GET", "/"+ix+"/_search?q="+url.QueryEscape(`+alpha -"doc 3"`)+"&size=0", "")
		if n := num(m["hits"].(map[string]any)["total"]); n != 29 {
			t.Fatalf("%s: fieldless +alpha -\"doc 3\": %d hits, want 29", ix, n)
		}
		m = api.must(200, "POST", "/"+ix+"/_search", `{"query":{"match":"alpha"},"size":0}`)
		if n := num(m["hits"].(map[string]any)["total"]); n != 30 {
			t.Fatalf("%s: fieldless match alpha: %d hits, want 30", ix, n)
		}
		m = api.must(200, "POST", "/"+ix+"/_search", `{"query":{"match":"beta","field":"title"},"size":0}`)
		if n := num(m["hits"].(map[string]any)["total"]); n != 0 {
			t.Fatalf("%s: match beta in title: %d hits, want 0", ix, n)
		}
	}

	// the ES API: index.brief.all_field
	e := newOS(t, "a", "b", "c")
	e.must(200, "PUT", "/esoff", `{"settings":{"number_of_shards":1}}`)
	e.must(200, "PUT", "/eson", `{"settings":{"number_of_shards":1,"index.brief.all_field":true}}`)
	for _, ix := range []string{"esoff", "eson"} {
		e.must(201, "PUT", "/"+ix+"/_doc/1?refresh=true", `{"body":"alpha beta"}`)
		fs := shardFields(t, e.c, ix)
		if got, want := slices.Contains(fs, "_all"), ix == "eson"; got != want {
			t.Fatalf("%s: _all field %v, want %v: %v", ix, got, want, fs)
		}
	}
}
