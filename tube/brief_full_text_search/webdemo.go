package brief

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
)

//go:embed webdemo.html
var webDemoHTML []byte

// DemoPageSize is the number of results per web demo page.
const DemoPageSize = 10

type demoResult struct {
	ID      string `json:"id"`
	Title   string `json:"title"`
	URL     string `json:"url"`
	Snippet string `json:"snippet"` // HTML: escaped text with <b> around query terms
	Doc     string `json:"doc"`     // the demo's document view, at the matches
}

type demoResponse struct {
	Query   string       `json:"query"`
	Index   string       `json:"index"`
	Total   uint64       `json:"total"`
	TookMS  int64        `json:"took_ms"`
	Page    int          `json:"page"`
	Pages   int          `json:"pages"`
	Results []demoResult `json:"results"`
	Error   string       `json:"error,omitempty"`
}

// NewWebDemoHandler serves a search-engine style page that queries the
// Brief HTTP API at backend (a node's base URL). The page talks only to
// this handler, which proxies to the backend, so no CORS is needed.
func NewWebDemoHandler(backend, index string) http.Handler {
	d := &webDemo{backend: strings.TrimRight(backend, "/"), index: index, client: &http.Client{Timeout: 30 * time.Second}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(webDemoHTML)
	})
	mux.HandleFunc("GET /api/search", d.search)
	mux.HandleFunc("GET /doc", d.doc)
	return mux
}

type webDemo struct {
	backend string
	index   string
	client  *http.Client
}

func (d *webDemo) search(w http.ResponseWriter, r *http.Request) {
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	index := r.URL.Query().Get("index")
	if index == "" {
		index = d.index
	}
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	page = max(page, 1)
	out := demoResponse{Query: q, Index: index, Page: page, Results: []demoResult{}}
	if q == "" {
		writeJSON(w, 200, out)
		return
	}
	if ValidIndexName(index) != nil {
		out.Error = "bad index name"
		writeJSON(w, 400, out)
		return
	}
	u := fmt.Sprintf("%s/%s/_search?q=%s&size=%d&from=%d&track_total_hits=true", d.backend, index, url.QueryEscape(q), DemoPageSize, (page-1)*DemoPageSize)
	req, err := http.NewRequestWithContext(r.Context(), "GET", u, nil)
	if err != nil {
		out.Error = err.Error()
		writeJSON(w, 400, out)
		return
	}
	// brief's own binary answer: titles, urls and snippets, made on the
	// server, not every hit's whole document as JSON
	req.Header.Set("Accept", BriefSearchContentType)
	resp, err := d.client.Do(req)
	if err != nil {
		out.Error = "search backend unreachable: " + err.Error()
		writeJSON(w, 502, out)
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if resp.StatusCode == 404 && strings.Contains(string(body), "index_not_found") {
		out.Error = fmt.Sprintf("index %q does not exist at %s: add documents with: brief index %s <path>...", index, d.backend, index)
		writeJSON(w, 404, out)
		return
	}
	if resp.StatusCode != 200 {
		out.Error = fmt.Sprintf("backend: %d %s", resp.StatusCode, body)
		var e struct {
			Error struct {
				Reason string `json:"reason"`
			} `json:"error"`
		}
		if json.Unmarshal(body, &e) == nil && e.Error.Reason != "" {
			out.Error = fmt.Sprintf("backend (%d): %s", resp.StatusCode, e.Error.Reason)
		}
		code := 502
		if resp.StatusCode == 404 || resp.StatusCode == 400 {
			code = resp.StatusCode
		}
		writeJSON(w, code, out)
		return
	}
	if ct := resp.Header.Get("Content-Type"); ct != BriefSearchContentType {
		out.Error = fmt.Sprintf("backend answered %q, not brief's search (%s): is it a brief node?", ct, BriefSearchContentType)
		writeJSON(w, 502, out)
		return
	}
	var sr BriefSearchResp
	if _, err := sr.UnmarshalMsg(body); err != nil {
		out.Error = "bad backend reply: " + err.Error()
		writeJSON(w, 502, out)
		return
	}
	if sr.Total == 0 && d.indexIsEmpty(index) {
		out.Error = fmt.Sprintf("no documents in index %q at %s: add some with: brief index %s <path>...", index, d.backend, index)
		writeJSON(w, 200, out)
		return
	}
	out.Total, out.TookMS = uint64(sr.Total), sr.TookMS
	out.Pages = int((out.Total + DemoPageSize - 1) / DemoPageSize)
	for _, h := range sr.Hits {
		out.Results = append(out.Results, demoResult{ID: h.ID, Title: h.Title, URL: h.URL, Snippet: h.Snippet, Doc: docLink(index, h.ID, q, page)})
	}
	writeJSON(w, 200, out)
}

// indexIsEmpty reports whether index holds no documents at all (a
// match-all search counts none), so that a search finding nothing can
// say why. Any error answers false: the search's own empty result stands.
func (d *webDemo) indexIsEmpty(index string) bool {
	resp, err := d.client.Get(fmt.Sprintf("%s/%s/_search?size=0&track_total_hits=true", d.backend, index))
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return false
	}
	var sr struct {
		Hits struct {
			Total struct {
				Value uint64 `json:"value"`
			} `json:"total"`
		} `json:"hits"`
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&sr) == nil && sr.Hits.Total.Value == 0
}

// queryTerms extracts the words of a bleve query string worth
// highlighting: field prefixes, operators, excluded (-) terms, wildcard and
// fuzziness marks are dropped; words are lower-cased and de-duplicated.
func queryTerms(q string) []string {
	var out []string
	seen := map[string]bool{}
	for _, tok := range strings.Fields(q) {
		if tok == "AND" || tok == "OR" || tok == "NOT" || strings.HasPrefix(tok, "-") {
			continue
		}
		tok = strings.TrimPrefix(tok, "+")
		if i := strings.IndexByte(tok, ':'); i >= 0 && !strings.HasPrefix(tok, `"`) {
			tok = tok[i+1:]
		}
		for _, w := range strings.FieldsFunc(tok, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
			w = strings.ToLower(w)
			if len([]rune(w)) < 2 || seen[w] {
				continue
			}
			seen[w] = true
			out = append(out, w)
		}
	}
	return out
}

func strField(src map[string]any, names ...string) string {
	for _, n := range names {
		if s, ok := src[n].(string); ok && s != "" {
			return s
		}
	}
	return ""
}

func toResult(index, id string, src map[string]any, terms []string) demoResult {
	r := demoResult{ID: id, Title: strField(src, "title", "name", "subject"), URL: strField(src, "url", "link", "href")}
	if r.Title == "" {
		r.Title = id
	}
	if r.URL == "" {
		r.URL = "brief://" + index + "/" + id
	}
	r.Snippet = makeSnippet(src, terms, 220)
	return r
}

// snippetText picks the text a snippet is cut from.
func snippetText(src map[string]any) string {
	if s := strField(src, "body", "content", "text", "description", "summary"); s != "" {
		return s
	}
	keys := make([]string, 0, len(src))
	for k := range src {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		if s, ok := src[k].(string); ok && k != "title" && k != "url" {
			parts = append(parts, s)
		}
	}
	return strings.Join(parts, " · ")
}

// makeSnippet cuts up to max runes of text around the first query term,
// HTML-escapes it and wraps every term occurrence (at a word start) in <b>.
func makeSnippet(src map[string]any, terms []string, max int) string {
	text := []rune(snippetText(src))
	lower := make([]rune, len(text))
	for i, r := range text {
		lower[i] = unicode.ToLower(r)
	}
	tr := make([][]rune, len(terms))
	for i, t := range terms {
		tr[i] = []rune(t)
	}
	matchAt := func(i int) int {
		if i > 0 && (unicode.IsLetter(lower[i-1]) || unicode.IsDigit(lower[i-1])) {
			return 0
		}
		for _, t := range tr {
			if len(t) > 0 && i+len(t) <= len(lower) && string(lower[i:i+len(t)]) == string(t) {
				return len(t)
			}
		}
		return 0
	}
	first := -1
	for i := range lower {
		if matchAt(i) > 0 {
			first = i
			break
		}
	}
	start := 0
	if first > max/3 {
		start = first - max/3
		for start < first && start > 0 && !unicode.IsSpace(text[start-1]) {
			start++ // begin at a word boundary
		}
	}
	end := min(len(text), start+max)
	var b strings.Builder
	if start > 0 {
		b.WriteString("…")
	}
	seg := start
	for i := start; i < end; {
		if n := matchAt(i); n > 0 && i+n <= end {
			b.WriteString(html.EscapeString(string(text[seg:i])))
			b.WriteString("<b>" + html.EscapeString(string(text[i:i+n])) + "</b>")
			i += n
			seg = i
			continue
		}
		i++
	}
	b.WriteString(html.EscapeString(string(text[seg:end])))
	if end < len(text) {
		b.WriteString("…")
	}
	return b.String()
}
