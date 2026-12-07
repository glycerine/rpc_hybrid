package brief

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// The paginated _list APIs (OPENSEARCH_DASH_SPEC §7), pinned to
// OpenSearch 3.10.1: /_list/indices and /_list/shards are _cat/indices
// and _cat/shards with next_token, size and sort. Expectations recorded
// from the reference server are in test_vectors/os_list_cat/.

// osGolden reads a recorded expectation.
func listGolden(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile("test_vectors/os_list_cat/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// listPage fetches a JSON _list page: its next_token (nil for the last
// page) and its rows under key.
func listPage(t *testing.T, e *esClient, path, key string) (any, []map[string]any) {
	t.Helper()
	r := e.do("GET", path, "")
	if r.status != 200 {
		t.Fatalf("GET %s: %d %s", path, r.status, r.raw)
	}
	// next_token comes first, as OpenSearch writes it
	if !strings.HasPrefix(string(r.raw), `{"next_token":`) {
		t.Fatalf("GET %s: %s", path, r.raw)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(r.raw, &m); err != nil {
		t.Fatal(err)
	}
	var tok any
	json.Unmarshal(m["next_token"], &tok)
	var rows []map[string]any
	if err := json.Unmarshal(m[key], &rows); err != nil || rows == nil {
		t.Fatalf("GET %s: no %s array: %s", path, key, r.raw)
	}
	if len(m) != 2 {
		t.Fatalf("GET %s: keys %s", path, r.raw)
	}
	return tok, rows
}

func listNames(rows []map[string]any, col string) string {
	var out []string
	for _, r := range rows {
		out = append(out, fmt.Sprint(r[col]))
	}
	return strings.Join(out, ",")
}

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

// listMkIndices creates names in order, each later than the last, and
// returns their creation dates (ms) as _list/indices reports them.
func listMkIndices(t *testing.T, e *esClient, shards int, names ...string) map[string]string {
	t.Helper()
	for _, n := range names {
		e.must(200, "PUT", "/"+n, fmt.Sprintf(`{"settings":{"index.number_of_shards":%d}}`, shards))
		time.Sleep(3 * time.Millisecond)
	}
	out := map[string]string{}
	for _, r := range osCatJSON(t, e, "/_cat/indices?format=json&h=index,creation.date") {
		m := r.(map[string]any)
		out[m["index"].(string)] = m["creation.date"].(string)
	}
	return out
}

func TestOS_ListHelp(t *testing.T) {
	e := newOS(t)
	for _, p := range []string{"/_list/indices?help", "/_cat/indices?help"} {
		if got := osCatText(t, e, p); got != listGolden(t, "help_indices.txt") {
			t.Fatalf("%s:\n%s", p, got)
		}
	}
	for _, p := range []string{"/_list/shards?help", "/_cat/shards?help"} {
		if got := osCatText(t, e, p); got != listGolden(t, "help_shards.txt") {
			t.Fatalf("%s:\n%s", p, got)
		}
	}
	// GET /_list names the routes
	if got := osCatText(t, e, "/_list"); got != ":‑|\n/_list/indices\n/_list/indices/{index}\n/_list/shards\n/_list/shards/{index}\n" {
		t.Fatalf("/_list: %q", got)
	}
}

// TestOS_ListIndices: pages ordered by creation time then name; the
// token is base64("<creation ms>|<last index>") as in OpenSearch, so a
// page is stable when an index of an earlier page goes away; sort=desc
// reverses; s sorts within the page.
func TestOS_ListIndices(t *testing.T) {
	e := newOS(t)
	ct := listMkIndices(t, e, 1, "list-c", "list-a", "list-e", "list-b", "list-d")
	e.must(201, "PUT", "/list-a/_doc/1?refresh=true", `{"x":1}`)
	e.must(201, "PUT", "/list-a/_doc/2?refresh=true", `{"x":2}`)

	tok, rows := listPage(t, e, "/_list/indices/list-*?format=json&size=2", "indices")
	if listNames(rows, "index") != "list-c,list-a" || tok != b64(ct["list-a"]+"|list-a") {
		t.Fatalf("page 1: %v %v", tok, rows)
	}
	want := map[string]any{"health": "green", "status": "open", "index": "list-c", "pri": "1", "rep": "2",
		"docs.count": "0", "docs.deleted": "0", "store.size": "0b", "pri.store.size": "0b"}
	if len(rows[0]) != 10 {
		t.Fatalf("default columns: %v", rows[0])
	}
	for k, v := range want {
		if rows[0][k] != v {
			t.Fatalf("%s: %v", k, rows[0])
		}
	}
	if rows[1]["docs.count"] != "2" {
		t.Fatalf("docs.count: %v", rows[1])
	}
	// list-e goes away: the next page still starts after list-a
	e.must(200, "DELETE", "/list-e", "")
	tok2, rows := listPage(t, e, "/_list/indices/list-*?format=json&size=2&next_token="+tok.(string), "indices")
	if listNames(rows, "index") != "list-b,list-d" || tok2 != nil {
		t.Fatalf("page 2: %v %v", tok2, rows)
	}
	tok, rows = listPage(t, e, "/_list/indices/list-*?format=json&size=3&sort=desc", "indices")
	if listNames(rows, "index") != "list-d,list-b,list-a" || tok != b64(ct["list-a"]+"|list-a") {
		t.Fatalf("desc: %v %v", tok, rows)
	}
	tok, rows = listPage(t, e, "/_list/indices/list-*?format=json&size=3&sort=desc&next_token="+tok.(string), "indices")
	if listNames(rows, "index") != "list-c" || tok != nil {
		t.Fatalf("desc 2: %v %v", tok, rows)
	}
	// s orders the page, not the listing
	_, rows = listPage(t, e, "/_list/indices/list-*?format=json&size=2&s=index:desc", "indices")
	if listNames(rows, "index") != "list-c,list-a" {
		t.Fatalf("s: %v", rows)
	}
	_, rows = listPage(t, e, "/_list/indices/list-*?format=json&s=index&h=index,creation.date,i", "indices")
	if listNames(rows, "index") != "list-a,list-b,list-c,list-d" || rows[0]["creation.date"] != ct["list-a"] || rows[0]["i"] != "list-a" {
		t.Fatalf("h: %v", rows)
	}
	// a token naming a deleted index still works: it is a position
	_, rows = listPage(t, e, "/_list/indices/list-*?format=json&next_token="+b64(ct["list-e"]+"|list-e"), "indices")
	if listNames(rows, "index") != "list-b,list-d" {
		t.Fatalf("deleted token: %v", rows)
	}
	// health filters the page
	_, rows = listPage(t, e, "/_list/indices/list-*?format=json&health=red", "indices")
	if len(rows) != 0 {
		t.Fatalf("health=red: %v", rows)
	}

	// text: the table, then next_token
	got := osCatText(t, e, "/_list/indices/list-*?size=1&h=index,pri,docs.count&v")
	if got != "index  pri docs.count\nlist-c   1          0\nnext_token "+b64(ct["list-c"]+"|list-c")+"\n" {
		t.Fatalf("text:\n%s", got)
	}
	if got := osCatText(t, e, "/_list/indices/none*"); got != "next_token null\n" {
		t.Fatalf("empty text: %q", got)
	}
	if tok, rows := listPage(t, e, "/_list/indices/none*?format=json", "indices"); tok != nil || len(rows) != 0 {
		t.Fatalf("empty json: %v %v", tok, rows)
	}

	// errors, as OpenSearch words them
	e.mustErr(404, "index_not_found_exception", "GET", "/_list/indices/nope", "")
	for q, reason := range map[string]string{
		"size=0":    "size must be greater than zero",
		"size=-1":   "size must be greater than zero",
		"size=5001": "size should be less than [5000]",
		"size=abc":  "Failed to parse int parameter [size] with value [abc]",
		"sort=foo":  "value of sort can either be asc or desc",
		"sort=ASC":  "value of sort can either be asc or desc",
		"health=x":  "unknown cluster health status [x]",
	} {
		b := e.mustErr(400, "illegal_argument_exception", "GET", "/_list/indices?"+q, "")
		if r := b["reason"]; r != reason {
			t.Fatalf("%s: %v", q, r)
		}
	}
	for _, tok := range []string{"abc", "", b64("abc|def"), b64("abc"), b64("0|a"), b64("-5|a"), b64("1|a|b"), b64("12|")} {
		b := e.mustErr(400, "parse_exception", "GET", "/_list/indices?next_token="+tok, "")
		if r := b["reason"]; r != "Parameter [next_token] has been tainted and is incorrect. Please provide a valid [next_token]." {
			t.Fatalf("%q: %v", tok, r)
		}
	}
	e.must(200, "GET", "/_list/indices?size=5000&format=json", "")
}

// TestOS_ListShards: pages hold whole shards (all their copies), indices
// in creation order; the token is base64("<shard>|<creation ms>|<index>").
// OpenSearch's smallest page is 2000 shards; the test lowers it.
func TestOS_ListShards(t *testing.T) {
	e := newOS(t)
	b := e.mustErr(400, "illegal_argument_exception", "GET", "/_list/shards?size=1999", "")
	if r := b["reason"]; r != "size should at least be [2000]" {
		t.Fatal(r)
	}
	b = e.mustErr(400, "illegal_argument_exception", "GET", "/_list/shards?size=20001", "")
	if r := b["reason"]; r != "size should be less than [20000]" {
		t.Fatal(r)
	}
	e.mustErr(400, "illegal_argument_exception", "GET", "/_list/shards?size=0", "")
	e.mustErr(400, "illegal_argument_exception", "GET", "/_list/shards?sort=up", "")
	for _, tok := range []string{"abc", b64("1|2"), b64("-1|5|a"), b64("0|0|a"), b64("x|5|a")} {
		e.mustErr(400, "parse_exception", "GET", "/_list/shards?next_token="+tok, "")
	}

	ct := listMkIndices(t, e, 2, "list-y", "list-x")
	eventuallyFor(t, 10*time.Second, "all copies started", func() bool {
		_, rows := listPage(t, e, "/_list/shards/list-*?format=json", "shards")
		for _, r := range rows {
			if r["state"] != "STARTED" {
				return false
			}
		}
		return len(rows) == 12
	})
	defer func(m int) { osListShardsMinPage = m }(osListShardsMinPage)
	osListShardsMinPage = 1

	// a page of 4 copies: shard 0 (3 copies) reaches 3 < 4, shard 1 makes 6
	tok, rows := listPage(t, e, "/_list/shards/list-*?format=json&size=4", "shards")
	if len(rows) != 6 || rows[0]["index"] != "list-y" || rows[5]["shard"] != "1" || tok != b64("1|"+ct["list-y"]+"|list-y") {
		t.Fatalf("page 1: %v %v", tok, rows)
	}
	p := 0
	for _, r := range rows {
		if r["prirep"] == "p" {
			p++
		}
		if r["docs"] != "0" || r["store"] != "0b" || r["ip"] == nil || r["node"] == nil || len(r) != 8 {
			t.Fatalf("row: %v", r)
		}
	}
	if p != 2 {
		t.Fatalf("primaries: %v", rows)
	}
	tok, rows = listPage(t, e, "/_list/shards/list-*?format=json&size=4&next_token="+tok.(string), "shards")
	if len(rows) != 6 || rows[0]["index"] != "list-x" || tok != nil {
		t.Fatalf("page 2: %v %v", tok, rows)
	}
	tok, rows = listPage(t, e, "/_list/shards/list-*?format=json&size=1&sort=desc", "shards")
	if len(rows) != 3 || rows[0]["index"] != "list-x" || rows[0]["shard"] != "0" || tok != b64("0|"+ct["list-x"]+"|list-x") {
		t.Fatalf("desc: %v %v", tok, rows)
	}
	got := osCatText(t, e, "/_list/shards/list-x?size=1&h=index,shard,docs&s=docs&v")
	lines := strings.Split(got, "\n")
	if len(lines) != 6 || lines[0] != "index  shard docs" || lines[1] != "list-x 0        0" || lines[4] != "next_token "+b64("0|"+ct["list-x"]+"|list-x") {
		t.Fatalf("text:\n%s", got)
	}
	e.mustErr(404, "index_not_found_exception", "GET", "/_list/shards/nope", "")
}
