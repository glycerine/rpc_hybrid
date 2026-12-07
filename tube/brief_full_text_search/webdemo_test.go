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

func TestWebDemo_DocQueryTermsUseAnalyzer(t *testing.T) {
	got := docQueryTerms(`title:Quick +the -lazy "O'Neil stop" fox* OR x~2 NOT`, demoAnalyzer())
	var s []string
	for _, m := range got {
		s = append(s, m.term+map[bool]string{true: "*"}[m.prefix])
	}
	// "the" is a stop word; o'neil stays one token (UAX #29); fox* is a prefix
	if strings.Join(s, ",") != "quick,o'neil,stop,fox*,x" {
		t.Fatalf("%v", s)
	}
}

func TestWebDemo_RenderLines(t *testing.T) {
	text := "alpha <b>\r\nfoxes & Fox\n"
	h, n := renderLines(text, matchSpans(text, docQueryTerms("fox*", demoAnalyzer()), demoAnalyzer()))
	if n != 2 {
		t.Fatalf("lines %d: %s", n, h)
	}
	for _, want := range []string{`id="L1"`, `id="L2"`, `&lt;b&gt;`, `&amp;`,
		`<mark class="hit" id="m0">foxes</mark>`, `<mark class="hit" id="m1">Fox</mark>`} {
		if !strings.Contains(h, want) {
			t.Fatalf("missing %s in %s", want, h)
		}
	}
	if strings.Contains(h, "<b>") || strings.Contains(h, "\r") || strings.Contains(h, `id="L3"`) {
		t.Fatalf("%s", h)
	}
}

func TestWebDemo_DocView(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := httptest.NewServer(NewHTTPHandler(c.any()))
	defer api.Close()
	c.createIndex("files", 2)
	body := "package main\n\n// intro line\nfunc main() {\n\tprintln(\"Gophers & <friends>\")\n}\n// more gophers here\n"
	src1, _ := json.Marshal(map[string]any{"title": "main.go", "url": "file:///src/main.go", "path": "cmd/main.go", "body": body})
	src2, _ := json.Marshal(map[string]any{"title": "evil <i>", "body": "xss <script>alert('gophers')</script> done"})
	c.bulk("files", WriteReq{Op: OpIndex, ID: "f1", Source: src1}, WriteReq{Op: OpIndex, ID: "f/2 x", Source: src2})
	demo := httptest.NewServer(NewWebDemoHandler(api.URL, "files"))
	defer demo.Close()

	getPage := func(path string) (int, string) {
		resp, err := http.Get(demo.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	// the results link to the doc view, and the results page uses the link
	resp, err := http.Get(demo.URL + "/api/search?q=gophers")
	if err != nil {
		t.Fatal(err)
	}
	var d demoResponse
	json.NewDecoder(resp.Body).Decode(&d)
	resp.Body.Close()
	if len(d.Results) != 2 {
		t.Fatalf("%+v", d)
	}
	links := map[string]string{}
	for _, r := range d.Results {
		links[r.ID] = r.Doc
		if !strings.HasPrefix(r.Doc, "/doc?") || !strings.Contains(r.Doc, "q=gophers") || !strings.Contains(r.Doc, "index=files") {
			t.Fatalf("doc link %q", r.Doc)
		}
	}
	if _, page := getPage("/"); !strings.Contains(page, "a.href = r.doc") {
		t.Fatalf("results page does not link the doc view")
	}

	// the doc view: escaped text, highlighted terms, first match anchor, lines, path, back link
	code, page := getPage(links["f1"])
	if code != 200 {
		t.Fatalf("%d %s", code, page)
	}
	for _, want := range []string{
		`<mark class="hit" id="m0">Gophers</mark> &amp; &lt;friends&gt;`,
		`// more <mark class="hit" id="m1">gophers</mark> here`,
		`id="L5"`, `id="L7"`, `>7</a>`, "cmd/main.go", "7 lines", "2 matches",
		`href="/?q=gophers"`, `id="next"`, `id="prev"`,
	} {
		if !strings.Contains(page, want) {
			t.Fatalf("doc view lacks %q:\n%s", want, page)
		}
	}
	if strings.Contains(page, `id="m2"`) || strings.Contains(page, "<friends>") {
		t.Fatalf("%s", page)
	}
	// a doc id needing escaping, with <script> in the text
	code, page = getPage(links["f/2 x"])
	if code != 200 || strings.Contains(page, "<script>alert") || strings.Contains(page, "evil <i>") ||
		!strings.Contains(page, `&lt;script&gt;alert(&#39;<mark class="hit" id="m0">gophers</mark>&#39;)&lt;/script&gt;`) {
		t.Fatalf("%d %s", code, page)
	}
	// the back link keeps a results page beyond the first
	if _, page = getPage("/doc?index=files&id=f1&q=gophers&page=3"); !strings.Contains(page, `href="/?page=3&amp;q=gophers"`) {
		t.Fatalf("back link: %s", page)
	}
	// unknown doc and bad requests
	if code, page = getPage("/doc?index=files&id=nope&q=x"); code != 404 || !strings.Contains(page, "No document") || !strings.Contains(page, `href="/?q=x"`) {
		t.Fatalf("%d %s", code, page)
	}
	if code, _ = getPage("/doc?index=nosuch&id=f1"); code != 404 {
		t.Fatalf("missing index: %d", code)
	}
	if code, _ = getPage("/doc?index=files"); code != 400 {
		t.Fatalf("no id: %d", code)
	}
}
