package brief

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestWebDemo_QueryTerms(t *testing.T) {
	got := queryTerms(`title:Quick +brown -lazy "jumped over" AND fox* OR x`)
	want := []string{"quick", "brown", "jumped", "over", "fox"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestWebDemo_SnippetEscapesAndBolds(t *testing.T) {
	src := map[string]any{"body": `<script>alert(1)</script> the Quick brown fox & friends`}
	s := makeSnippet(src, []string{"quick", "fox"}, 200)
	if strings.Contains(s, "<script>") {
		t.Fatalf("not escaped: %s", s)
	}
	if !strings.Contains(s, "&lt;script&gt;") || !strings.Contains(s, "<b>Quick</b>") || !strings.Contains(s, "<b>fox</b>") || !strings.Contains(s, "&amp;") {
		t.Fatalf("snippet %s", s)
	}
}

func TestWebDemo_SnippetWindowsAroundFirstMatch(t *testing.T) {
	long := strings.Repeat("filler ", 100) + "needle here" + strings.Repeat(" tail", 100)
	s := makeSnippet(map[string]any{"content": long}, []string{"needle"}, 80)
	if !strings.Contains(s, "<b>needle</b>") || !strings.HasPrefix(s, "…") || !strings.HasSuffix(s, "…") {
		t.Fatalf("snippet %q", s)
	}
	if n := len([]rune(stripTags(s))); n > 90 {
		t.Fatalf("snippet too long: %d", n)
	}
	// no match: leading text, no bold
	s = makeSnippet(map[string]any{"text": "alpha beta"}, []string{"zzz"}, 80)
	if s != "alpha beta" {
		t.Fatalf("%q", s)
	}
	// no text fields at all: other string fields are used
	s = makeSnippet(map[string]any{"n": 3, "author": "Ann"}, nil, 80)
	if !strings.Contains(s, "Ann") {
		t.Fatalf("%q", s)
	}
}

func stripTags(s string) string {
	return strings.NewReplacer("<b>", "", "</b>", "").Replace(s)
}

func TestWebDemo_TitleAndURLFallbacks(t *testing.T) {
	if r := toResult("idx", "d1", map[string]any{"title": "T", "url": "https://x/y"}, nil); r.Title != "T" || r.URL != "https://x/y" {
		t.Fatalf("%+v", r)
	}
	if r := toResult("idx", "d1", map[string]any{"name": "N"}, nil); r.Title != "N" || r.URL != "brief://idx/d1" {
		t.Fatalf("%+v", r)
	}
	if r := toResult("idx", "d1", map[string]any{}, nil); r.Title != "d1" {
		t.Fatalf("%+v", r)
	}
}

func TestWebDemo_EndToEnd(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := httptest.NewServer(NewHTTPHandler(c.any()))
	defer api.Close()
	c.createIndex("web", 2)
	var reqs []WriteReq
	for i := 0; i < 25; i++ {
		src, _ := json.Marshal(map[string]any{"title": "Page " + itoa(i), "url": "https://example.test/" + itoa(i),
			"body": "an article about " + map[bool]string{true: "gophers", false: "otters"}[i%2 == 0] + " and search"})
		reqs = append(reqs, WriteReq{Op: OpIndex, ID: "p" + itoa(i), Source: src})
	}
	c.bulk("web", reqs...)
	demo := httptest.NewServer(NewWebDemoHandler(api.URL, "web"))
	defer demo.Close()

	resp, err := http.Get(demo.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	page, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(page), "<form") || !strings.Contains(string(page), "brief") {
		t.Fatalf("page %d %.200s", resp.StatusCode, page)
	}

	get := func(path string) (int, demoResponse) {
		resp, err := http.Get(demo.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var d demoResponse
		json.NewDecoder(resp.Body).Decode(&d)
		return resp.StatusCode, d
	}
	code, d := get("/api/search?q=gophers")
	if code != 200 || d.Total != 13 || len(d.Results) != 10 || d.Pages != 2 {
		t.Fatalf("%d %+v", code, d)
	}
	r0 := d.Results[0]
	if !strings.HasPrefix(r0.Title, "Page ") || !strings.HasPrefix(r0.URL, "https://example.test/") || !strings.Contains(r0.Snippet, "<b>gophers</b>") {
		t.Fatalf("%+v", r0)
	}
	_, d2 := get("/api/search?q=gophers&page=2")
	if len(d2.Results) != 3 || d2.Page != 2 {
		t.Fatalf("%+v", d2)
	}
	_, d3 := get("/api/search?q=")
	if d3.Total != 0 || len(d3.Results) != 0 {
		t.Fatalf("%+v", d3)
	}
	if code, _ := get("/api/search?q=x&index=missing"); code != 404 {
		t.Fatalf("missing index: %d", code)
	}
	api.Close()
	if code, _ := get("/api/search?q=gophers"); code != 502 {
		t.Fatalf("backend down: %d", code)
	}
}
