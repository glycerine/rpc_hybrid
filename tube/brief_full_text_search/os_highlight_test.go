package brief

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// TestOS_HighlightDifferential replays test_vectors/os_highlight/cases.json
// against goldens recorded from OpenSearch 3.10.1 (its unified
// highlighter): OSD Discover's request (fields "*", its own tags, a huge
// fragment_size), default tags and fragments, number_of_fragments 0,
// keyword fields, phrases, prefixes and wildcards, require_field_match,
// field patterns, the html encoder, per-field options, no_match_size,
// order by score, highlight_query, and the parse errors. Each case sorts
// by n and asks for no _source; the hits' highlight objects must equal
// OpenSearch's.
func TestOS_HighlightDifferential(t *testing.T) {
	read := func(name string) []byte {
		b, err := os.ReadFile("test_vectors/os_highlight/" + name)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	var cases []struct {
		Name string         `json:"name"`
		Body map[string]any `json:"body"`
	}
	if err := json.Unmarshal(read("cases.json"), &cases); err != nil {
		t.Fatal(err)
	}
	var golden map[string]struct {
		Status int              `json:"status"`
		Hits   []map[string]any `json:"hits"`
		Error  map[string]any   `json:"error"`
	}
	if err := json.Unmarshal(read("golden.json"), &golden); err != nil {
		t.Fatal(err)
	}
	e := newOS(t)
	e.must(200, "PUT", "/hl", string(read("index.json")))
	if r := e.must(200, "POST", "/hl/_bulk?refresh=true", string(read("docs.ndjson"))); r["errors"] == true {
		t.Fatalf("bulk: %v", r)
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			want := golden[c.Name]
			c.Body["sort"] = []any{map[string]any{"n": "asc"}}
			c.Body["_source"] = false
			b, _ := json.Marshal(c.Body)
			r := e.do("POST", "/hl/_search", string(b))
			if r.status != want.Status {
				t.Fatalf("status %d, want %d: %s", r.status, want.Status, trunc(string(r.raw), 2000))
			}
			if want.Status != 200 {
				// a parse error's [line:col] is where the key sits in the
				// body: OpenSearch got Python's json.dumps, this test sends
				// Go's (sorted keys, no spaces), so the column moves
				reason, _ := want.Error["reason"].(string)
				if strings.HasPrefix(reason, "[1:") {
					if k := strings.LastIndex(reason, "["); k > 0 {
						key := strings.TrimSuffix(reason[k+1:], "]")
						col := strings.Index(string(b), `"`+key+`"`) + 1
						reason = fmt.Sprintf("[1:%d]", col) + reason[strings.Index(reason, "]")+1:]
					}
				}
				if get(r.body, "error.type") != want.Error["type"] || get(r.body, "error.reason") != reason {
					t.Fatalf("error %v, want %v", r.body["error"], want.Error)
				}
				return
			}
			hits, _ := get(r.body, "hits.hits").([]any)
			if len(hits) != len(want.Hits) {
				t.Fatalf("%d hits, want %d: %s", len(hits), len(want.Hits), trunc(string(r.raw), 2000))
			}
			for i, h := range hits {
				hm := h.(map[string]any)
				got, _ := json.Marshal(hm["highlight"])
				exp, _ := json.Marshal(want.Hits[i]["highlight"])
				if hm["_id"] != want.Hits[i]["_id"] || string(got) != string(exp) {
					t.Errorf("hit %d (_id %v):\n got  %s\n want %s", i, hm["_id"], got, exp)
				}
			}
		})
	}
}

// TestNative_Highlight: Brief's own API highlights from bleve's term
// locations: ?highlight=1 (or a bleve "highlight" object) returns each
// hit's matching fields as <mark>-tagged fragments of its _source, cut
// as the OpenSearch API's are (sentences up to 100 bytes, at most 5).
func TestNative_Highlight(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	srv := httptest.NewServer(NewHTTPHandler(c.any()))
	defer srv.Close()
	nativeDo(t, srv, "PUT", "/_brief/nhl", `{"settings":{"shards":2}}`)
	nativeDo(t, srv, "PUT", "/_brief/nhl/_doc/1", `{"title":"the quick brown fox","body":"jumps over the lazy dog. Then the fox sleeps."}`)
	nativeDo(t, srv, "PUT", "/_brief/nhl/_doc/2", `{"title":"a slow green turtle","body":"no wolves here"}`)
	s, r := nativeDo(t, srv, "GET", "/_brief/nhl/_search?q=fox&highlight=1", "")
	hits, _ := get(r, "hits.hits").([]any)
	if s != 200 || len(hits) != 1 {
		t.Fatalf("search: %d %v", s, r)
	}
	h := hits[0].(map[string]any)
	got := rawJSON(h["highlight"])
	want := `{"body":["Then the <mark>fox</mark> sleeps."],"title":["the quick brown <mark>fox</mark>"]}`
	if got != want {
		t.Fatalf("highlight %s, want %s", got, want)
	}
	// a bleve highlight object limited to one field
	_, r = nativeDo(t, srv, "POST", "/_brief/nhl/_search", `{"query":{"query":"lazy fox"},"highlight":{"fields":["body"]}}`)
	hits, _ = get(r, "hits.hits").([]any)
	if len(hits) != 1 {
		t.Fatalf("search 2: %v", r)
	}
	got = rawJSON(hits[0].(map[string]any)["highlight"])
	if want := `{"body":["jumps over the <mark>lazy</mark> dog. Then the <mark>fox</mark> sleeps."]}`; got != want {
		t.Fatalf("fields-limited highlight %s, want %s", got, want)
	}
	if strings.Contains(fmt.Sprint(r), "turtle") {
		t.Fatalf("non-hit in results: %v", r)
	}
}

// rawJSON marshals v without escaping <, > and &.
func rawJSON(v any) string {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.Encode(v)
	return strings.TrimSuffix(b.String(), "\n")
}
