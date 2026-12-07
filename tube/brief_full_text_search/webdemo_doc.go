package brief

import (
	"encoding/json"
	"fmt"
	"html"
	"html/template"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/blevesearch/bleve/v2"
	"github.com/blevesearch/bleve/v2/analysis"
)

// The web demo's document view: GET /doc?index=I&id=D&q=Q[&page=P]
// fetches the document through the native get-document endpoint
// (backend + NativePrefix + /{index}/_doc/{id}), renders its text
// HTML-escaped with line numbers, wraps every token that matches the query
// in <mark id="mN">, and scrolls to the first one (#m0).
//
// Where the matches come from: the native search reply carries only
// highlight fragments (marked-up text), no term positions or offsets, so
// the doc view finds the matches itself. It does this server side with the
// very analyzer the index uses: the default analyzer of the index's bleve
// mapping, read from GET /_brief/{index} and built by buildMapping as the
// shards build it. A new native index has the en analyzer (UAX #29 words,
// possessives, lower-casing, English stop words, Porter stemming), so
// "fox" marks "foxes"; an index stored without a mapping keeps bleve's
// standard analyzer. Running both the document text and the query words
// through it gives exactly the terms the index matched on (stop words are
// not highlighted, as they did not match), and bleve's tokens carry byte
// offsets, so the marks land on the original text unchanged. Per-field
// analyzers other than the default are not consulted.

var (
	docAnalyzerOnce  sync.Once
	docAnalyzer      analysis.Analyzer
	mappingAnalyzers sync.Map // string(mapping JSON) -> analysis.Analyzer
)

// demoAnalyzer is the analyzer of bleve's default index mapping.
func demoAnalyzer() analysis.Analyzer {
	docAnalyzerOnce.Do(func() {
		im := bleve.NewIndexMapping()
		docAnalyzer = im.AnalyzerNamed(im.DefaultAnalyzer)
	})
	return docAnalyzer
}

// mappingAnalyzer is the default analyzer of a stored bleve mapping (empty:
// bleve's default mapping), or the standard one if it does not build.
func mappingAnalyzer(mapping []byte) analysis.Analyzer {
	if a, ok := mappingAnalyzers.Load(string(mapping)); ok {
		return a.(analysis.Analyzer)
	}
	im, err := buildMapping(mapping)
	if err != nil {
		return demoAnalyzer()
	}
	a := im.AnalyzerNamed(im.DefaultAnalyzer)
	if a == nil {
		return demoAnalyzer()
	}
	mappingAnalyzers.Store(string(mapping), a)
	return a
}

// termMatcher matches one analyzed query term; prefix is set for a
// trailing-* wildcard (fox* matches foxes).
type termMatcher struct {
	term   string
	prefix bool
}

func (m termMatcher) match(tok string) bool {
	if m.prefix {
		return strings.HasPrefix(tok, m.term)
	}
	return tok == m.term
}

// docQueryTerms turns a bleve query string into the analyzed terms to
// highlight. Operators, excluded (-) clauses and field prefixes are dropped
// as in queryTerms; fuzziness (~N) and boosts (^N) are ignored.
func docQueryTerms(q string, a analysis.Analyzer) []termMatcher {
	var out []termMatcher
	seen := map[termMatcher]bool{}
	for _, tok := range strings.Fields(q) {
		if tok == "AND" || tok == "OR" || tok == "NOT" || strings.HasPrefix(tok, "-") {
			continue
		}
		tok = strings.TrimPrefix(tok, "+")
		if i := strings.IndexByte(tok, ':'); i >= 0 && !strings.HasPrefix(tok, `"`) {
			tok = tok[i+1:]
		}
		for _, c := range "~^" {
			if i := strings.IndexRune(tok, c); i >= 0 {
				tok = tok[:i]
			}
		}
		tok = strings.Trim(tok, `"()`)
		prefix := strings.HasSuffix(tok, "*")
		tok = strings.Trim(tok, "*?")
		toks := a.Analyze([]byte(tok))
		for i, t := range toks {
			m := termMatcher{term: string(t.Term), prefix: prefix && i == len(toks)-1}
			if m.term == "" || seen[m] {
				continue
			}
			seen[m] = true
			out = append(out, m)
		}
	}
	return out
}

// span is a byte range [start, end) of the document text.
type span struct{ start, end int }

// matchSpans analyzes text and returns the byte ranges of tokens matching
// any of terms, in text order.
func matchSpans(text string, terms []termMatcher, a analysis.Analyzer) []span {
	if len(terms) == 0 {
		return nil
	}
	var out []span
	for _, t := range a.Analyze([]byte(text)) {
		for _, m := range terms {
			if m.match(string(t.Term)) {
				if n := len(out); n == 0 || t.Start >= out[n-1].end {
					out = append(out, span{t.Start, t.End})
				}
				break
			}
		}
	}
	return out
}

// renderLines HTML-escapes text one line per <div>, with a line-number
// anchor (#L1, #L2, ...), and wraps each span in <mark class=hit id=mN>.
// Tokens never contain a newline, so spans never cross lines. It returns
// the HTML and the number of lines.
func renderLines(text string, spans []span) (string, int) {
	var b strings.Builder
	si, line := 0, 0
	for start := 0; start < len(text) || line == 0; {
		end := strings.IndexByte(text[start:], '\n')
		if end < 0 {
			end = len(text)
		} else {
			end += start
		}
		line++
		fmt.Fprintf(&b, `<div class="l" id="L%d"><a class="ln" href="#L%d">%d</a><span class="t">`, line, line, line)
		seg := start
		for si < len(spans) && spans[si].end <= end {
			sp := spans[si]
			b.WriteString(html.EscapeString(text[seg:sp.start]))
			fmt.Fprintf(&b, `<mark class="hit" id="m%d">%s</mark>`, si, html.EscapeString(text[sp.start:sp.end]))
			seg = sp.end
			si++
		}
		b.WriteString(html.EscapeString(strings.TrimSuffix(text[seg:end], "\r")))
		b.WriteString("</span></div>\n")
		start = end + 1
	}
	return b.String(), line
}

// docBodyText picks the text shown in the document view: the main text
// field, or else every string field (sorted) as "name: value" lines.
func docBodyText(src map[string]any) string {
	if s := strField(src, "body", "content", "text", "description", "summary"); s != "" {
		return s
	}
	keys := make([]string, 0, len(src))
	for k := range src {
		if _, ok := src[k].(string); ok {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "%s: %s\n", k, src[k])
	}
	return b.String()
}

// docLink is the document view URL of one search hit, carrying the query
// (and results page) so the view can highlight and link back.
func docLink(index, id, q string, page int) string {
	v := url.Values{"index": {index}, "id": {id}, "q": {q}}
	if page > 1 {
		v.Set("page", strconv.Itoa(page))
	}
	return "/doc?" + v.Encode()
}

// backLink is the results page URL for the query, so "back to results"
// lands on the same results page.
func backLink(index, q string, page int, defIndex string) string {
	v := url.Values{}
	if q != "" {
		v.Set("q", q)
	}
	if index != "" && index != defIndex {
		v.Set("index", index)
	}
	if page > 1 {
		v.Set("page", strconv.Itoa(page))
	}
	if len(v) == 0 {
		return "/"
	}
	return "/?" + v.Encode()
}

type docPage struct {
	Title, Index, ID, Query, Back string
	Path, URL                     string
	Lines                         int
	Matches                       int
	Body                          template.HTML // escaped by renderLines
	Error                         string
}

func (d *webDemo) doc(w http.ResponseWriter, r *http.Request) {
	qv := r.URL.Query()
	index, id, q := qv.Get("index"), qv.Get("id"), strings.TrimSpace(qv.Get("q"))
	if index == "" {
		index = d.index
	}
	page, _ := strconv.Atoi(qv.Get("page"))
	p := docPage{Title: id, Index: index, ID: id, Query: q, Back: backLink(index, q, page, d.index)}
	fail := func(code int, msg string) {
		p.Error = msg
		p.Title = http.StatusText(code)
		writeDocPage(w, code, &p)
	}
	if id == "" || ValidIndexName(index) != nil {
		fail(400, "bad index or document id")
		return
	}
	u := fmt.Sprintf("%s%s/%s/_doc/%s", d.backend, NativePrefix, index, url.PathEscape(id))
	resp, err := d.client.Get(u)
	if err != nil {
		fail(502, "search backend unreachable: "+err.Error())
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if resp.StatusCode == 404 {
		fail(404, fmt.Sprintf("No document %q in index %q.", id, index))
		return
	}
	if resp.StatusCode != 200 {
		fail(502, fmt.Sprintf("backend: %d %s", resp.StatusCode, body))
		return
	}
	var gr struct {
		Found  bool           `json:"found"`
		Source map[string]any `json:"_source"`
	}
	if err := json.Unmarshal(body, &gr); err != nil {
		fail(502, "bad backend reply: "+err.Error())
		return
	}
	if !gr.Found {
		fail(404, fmt.Sprintf("No document %q in index %q.", id, index))
		return
	}
	src := gr.Source
	if t := strField(src, "title", "name", "subject"); t != "" {
		p.Title = t
	}
	p.Path = strField(src, "path")
	p.URL = strField(src, "url", "link", "href")
	text := docBodyText(src)
	a := d.indexAnalyzer(index)
	spans := matchSpans(text, docQueryTerms(q, a), a)
	var lines string
	lines, p.Lines = renderLines(text, spans)
	p.Body, p.Matches = template.HTML(lines), len(spans)
	writeDocPage(w, 200, &p)
}

func writeDocPage(w http.ResponseWriter, code int, p *docPage) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(code)
	docTmpl.Execute(w, p)
}

var docTmpl = template.Must(template.New("doc").Funcs(template.FuncMap{
	"webURL": func(s string) bool { return strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") },
}).Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{.Title}} - brief search</title>
<style>
  body { margin:0; font-family: arial, helvetica, sans-serif; color:#202124; }
  header { position:sticky; top:0; background:#fff; display:flex; flex-wrap:wrap; align-items:center; gap:18px; padding:14px 24px; border-bottom:1px solid #ebebeb; z-index:1; }
  .logo { font-size:24px; font-weight:bold; letter-spacing:-1px; text-decoration:none; }
  .logo span:nth-child(1){color:#4285f4}.logo span:nth-child(2){color:#ea4335}.logo span:nth-child(3){color:#fbbc05}
  .logo span:nth-child(4){color:#4285f4}.logo span:nth-child(5){color:#34a853}
  a { color:#1a0dab; }
  .back { font-size:14px; }
  .nav { margin-left:auto; display:flex; gap:8px; align-items:center; font-size:14px; color:#4d5156; }
  .nav button { padding:4px 12px; border:1px solid #dadce0; background:#f8f9fa; border-radius:4px; cursor:pointer; }
  main { padding:12px 24px 60px; }
  h1 { font-size:22px; font-weight:normal; margin:6px 0; }
  .meta { color:#006621; font-size:14px; margin-bottom:14px; word-break:break-all; }
  .error { color:#c5221f; }
  .src { font-family: ui-monospace, Menlo, Consolas, monospace; font-size:13px; line-height:1.5; border:1px solid #ebebeb; border-radius:4px; padding:6px 0; }
  .l { display:flex; scroll-margin-top:80px; }
  .l:target { background:#fff8c5; }
  .ln { flex:none; width:4.5em; padding-right:1em; text-align:right; color:#9aa0a6; text-decoration:none; user-select:none; }
  .t { white-space:pre-wrap; word-break:break-word; flex:1; }
  mark.hit { background:#fde293; border-radius:2px; }
  mark.cur { background:#f9ab00; outline:2px solid #f9ab00; }
</style>
</head>
<body>
<header>
  <a class="logo" href="/" aria-label="brief"><span>b</span><span>r</span><span>i</span><span>e</span><span>f</span></a>
  <a class="back" id="back" href="{{.Back}}">&larr; Back to results{{if .Query}} for &ldquo;{{.Query}}&rdquo;{{end}}</a>
  {{if not .Error}}<div class="nav">
    <span id="pos">{{.Matches}} match{{if ne .Matches 1}}es{{end}}</span>
    <button id="prev" title="previous match (p)" {{if not .Matches}}disabled{{end}}>&uarr; Prev</button>
    <button id="next" title="next match (n)" {{if not .Matches}}disabled{{end}}>&darr; Next</button>
  </div>{{end}}
</header>
<main>
  <h1>{{.Title}}</h1>
  {{if .Error}}<p class="error">{{.Error}}</p>{{else}}
  <div class="meta">{{if .Path}}<span class="path">{{.Path}}</span> &middot; {{end}}{{if webURL .URL}}<a href="{{.URL}}">{{.URL}}</a> &middot; {{else if .URL}}{{.URL}} &middot; {{end}}{{.Lines}} line{{if ne .Lines 1}}s{{end}} &middot; index {{.Index}} &middot; id {{.ID}}</div>
  <div class="src" id="src">{{.Body}}</div>
  {{end}}
</main>
{{if not .Error}}<script>
(function () {
  const marks = Array.from(document.querySelectorAll('mark.hit'));
  const pos = document.getElementById('pos');
  let cur = -1;
  function go(i) {
    if (!marks.length) return;
    if (cur >= 0) marks[cur].classList.remove('cur');
    cur = (i + marks.length) % marks.length;
    const m = marks[cur];
    m.classList.add('cur');
    m.scrollIntoView({block: 'center'});
    pos.textContent = 'match ' + (cur + 1) + ' of ' + marks.length;
  }
  document.getElementById('next').onclick = () => go(cur + 1);
  document.getElementById('prev').onclick = () => go(cur - 1);
  document.addEventListener('keydown', ev => {
    if (ev.ctrlKey || ev.metaKey || ev.altKey) return;
    if (ev.key === 'n' || ev.key === 'j') go(cur + 1);
    else if (ev.key === 'p' || ev.key === 'k') go(cur - 1);
  });
  const h = location.hash.slice(1), hm = /^m(\d+)$/.exec(h);
  if (hm) go(+hm[1]);
  else if (!h || !document.getElementById(h)) go(0); // scroll to the first match
})();
</script>{{end}}
</body>
</html>
`))

// indexAnalyzer is the analyzer the index was built with (see the comment
// above docAnalyzerOnce), from its metadata on the backend; the standard
// analyzer if that cannot be read.
func (d *webDemo) indexAnalyzer(index string) analysis.Analyzer {
	resp, err := d.client.Get(fmt.Sprintf("%s%s/%s", d.backend, NativePrefix, url.PathEscape(index)))
	if err != nil {
		return demoAnalyzer()
	}
	defer resp.Body.Close()
	var m IndexMeta
	if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&m) != nil {
		return demoAnalyzer()
	}
	return mappingAnalyzer(m.Mapping)
}
