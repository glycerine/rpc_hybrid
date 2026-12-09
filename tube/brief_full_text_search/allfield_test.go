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
// is an index option, off unless asked for: index.brief.all_field.
// Searches that name no field still find documents without it, over the
// index's own fields.
func TestAllField_OffByDefault(t *testing.T) {
	e := newOS(t, "a", "b", "c")
	e.must(200, "PUT", "/esoff", `{"settings":{"number_of_shards":1}}`)
	e.must(200, "PUT", "/eson", `{"settings":{"number_of_shards":1,"index.brief.all_field":true}}`)
	for _, ix := range []string{"esoff", "eson"} {
		var b strings.Builder
		for i := 0; i < 30; i++ {
			b.WriteString(`{"index":{"_id":"d` + itoa(i) + `"}}` + "\n")
			src, _ := json.Marshal(map[string]any{"title": "doc " + itoa(i), "body": "alpha " + map[bool]string{true: "beta", false: "gamma"}[i%3 == 0], "n": i})
			b.Write(src)
			b.WriteString("\n")
		}
		e.must(200, "POST", "/"+ix+"/_bulk?refresh=true", b.String())
		fs := shardFields(t, e.c, ix)
		if got, want := slices.Contains(fs, "_all"), ix == "eson"; got != want {
			t.Fatalf("%s: _all field %v, want %v: %v", ix, got, want, fs)
		}
		total := func(m map[string]any) int {
			return num(m["hits"].(map[string]any)["total"].(map[string]any)["value"])
		}
		if n := total(e.must(200, "GET", "/"+ix+"/_search?size=0&q="+url.QueryEscape("beta"), "")); n != 10 {
			t.Fatalf("%s: fieldless q=beta: %v hits, want 10", ix, n)
		}
		if n := total(e.must(200, "GET", "/"+ix+"/_search?size=0&q="+url.QueryEscape(`+alpha -"doc 3"`), "")); n != 29 {
			t.Fatalf("%s: fieldless +alpha -\"doc 3\": %v hits, want 29", ix, n)
		}
	}
}
