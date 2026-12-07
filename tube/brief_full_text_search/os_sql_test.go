package brief

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
)

// TestOS_SQLDifferential runs SQL plugin requests (OPENSEARCH_DASH_SPEC §6,
// the opensearch-sql engine of os_sql*.go) against Brief and requires the
// bytes real OpenSearch 3.10.1 answered for the same request on the same
// documents: status, content type and body (the plugin pretty-prints its
// JDBC responses and errors, so whitespace counts too).
//
// Corpus: test_vectors/os_sql/indices.json (sql-emp, sql-misc, sql-num, one
// shard each so that document order is OpenSearch's). Requests:
// test_vectors/os_sql/cases.json. Goldens: test_vectors/os_sql/golden.json;
// to re-record them against a real OpenSearch (it creates and deletes the
// sql-* indices there):
//
//	OS_SQL_RECORD=http://127.0.0.1:9278 go test -count=1 -run TestOS_SQLDifferential .
//
// Normalized before comparing: cursor values and _explain's point-in-time
// ids (opaque on both sides), and the
// cluster name (TABLE_CAT). A "loose" case compares the error's type and
// reason only: its details come from OpenSearch's legacy engine (the druid
// parser), which Brief does not reproduce word for word.
func TestOS_SQLDifferential(t *testing.T) {
	var cases []osSQLCase
	readJSON(t, "test_vectors/os_sql/cases.json", &cases)
	if rec := os.Getenv("OS_SQL_RECORD"); rec != "" {
		osSQLRecord(t, rec, cases)
	}
	var golden map[string]osSQLGolden
	readJSON(t, "test_vectors/os_sql/golden.json", &golden)

	e := newOS(t)
	osSQLLoad(t, func(method, path, body string) (int, string) {
		r := e.do(method, path, body)
		return r.status, string(r.raw)
	})
	send := func(method, path, body string) osSQLPage {
		r := e.do(method, path, body)
		return osSQLPage{Status: r.status, ContentType: r.hdr.Get("Content-Type"), Body: string(r.raw)}
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			want, ok := golden[c.Name]
			if !ok {
				t.Skip("no golden: record with OS_SQL_RECORD")
			}
			got := c.run(send)
			if len(got) != len(want.Pages) {
				t.Fatalf("%d pages, want %d:\n%s", len(got), len(want.Pages), osSQLShow(got))
			}
			for i := range got {
				g, w := got[i], want.Pages[i]
				if g.Status != w.Status {
					t.Fatalf("page %d: status %d, want %d\n got: %s\nwant: %s", i, g.Status, w.Status, g.Body, w.Body)
				}
				if !strings.EqualFold(g.ContentType, w.ContentType) {
					t.Errorf("page %d: content-type %q, want %q", i, g.ContentType, w.ContentType)
				}
				gb, wb := osSQLNorm(g.Body), osSQLNorm(strings.ReplaceAll(w.Body, `"docker-cluster"`, `"brief"`))
				if c.Loose && w.Status >= 400 {
					var gm, wm map[string]any
					json.Unmarshal([]byte(gb), &gm)
					json.Unmarshal([]byte(wb), &wm)
					for _, k := range []string{"error.type", "error.reason", "status"} {
						if fmt.Sprint(get(gm, k)) != fmt.Sprint(get(wm, k)) {
							t.Fatalf("page %d: %s %v, want %v\n got: %s\nwant: %s", i, k, get(gm, k), get(wm, k), gb, wb)
						}
					}
					continue
				}
				if strings.HasPrefix(wb, `{"`) {
					// a compact body is OpenSearch core's (router, parameter
					// and settings errors): Brief's shared error writer
					// orders keys its own way, so compare the JSON
					var gm, wm any
					json.Unmarshal([]byte(gb), &gm)
					json.Unmarshal([]byte(wb), &wm)
					if js(gm) != js(wm) {
						t.Fatalf("page %d differs from OpenSearch:\n got: %s\nwant: %s", i, gb, wb)
					}
					continue
				}
				if gb != wb {
					t.Fatalf("page %d differs from OpenSearch:\n got: %s\nwant: %s", i, trunc(gb, 4000), trunc(wb, 4000))
				}
			}
		})
	}
}

type osSQLCase struct {
	Name    string         `json:"name"`
	Method  string         `json:"method"`
	Path    string         `json:"path"`
	Params  string         `json:"params"`
	SQL     string         `json:"sql"`
	Body    map[string]any `json:"body"`
	RawBody *string        `json:"rawbody"`
	Loose   bool           `json:"loose"`
	Pages   int            `json:"pages"` // follow the cursor this many times
}

type osSQLPage struct {
	Status      int    `json:"status"`
	ContentType string `json:"content_type"`
	Body        string `json:"body"`
}

type osSQLGolden struct {
	Pages []osSQLPage `json:"pages"`
}

var osSQLCursorRE = regexp.MustCompile(`"cursor": ?"[^"]*"`)

// a point-in-time id is random on both sides
var osSQLPitRE = regexp.MustCompile(`pitId=[A-Za-z0-9+/=_-]{8,}`)

func osSQLNorm(b string) string {
	b = osSQLCursorRE.ReplaceAllString(b, `"cursor": "<cursor>"`)
	return osSQLPitRE.ReplaceAllString(b, "pitId=<pit>")
}

func osSQLShow(ps []osSQLPage) string {
	var b strings.Builder
	for _, p := range ps {
		fmt.Fprintf(&b, "[%d] %s\n", p.Status, trunc(p.Body, 1500))
	}
	return b.String()
}

// run sends the case's request, then follows its cursor up to c.Pages times.
func (c osSQLCase) run(send func(method, path, body string) osSQLPage) []osSQLPage {
	method, path := c.Method, c.Path
	if method == "" {
		method = "POST"
	}
	if path == "" {
		path = "/_plugins/_sql"
	}
	var body string
	switch {
	case c.RawBody != nil:
		body = *c.RawBody
	case c.Body != nil:
		b, _ := json.Marshal(c.Body)
		body = string(b)
	default:
		b, _ := json.Marshal(map[string]any{"query": c.SQL})
		body = string(b)
	}
	p := send(method, path+c.Params, body)
	out := []osSQLPage{p}
	for i := 0; i < c.Pages; i++ {
		var m map[string]any
		json.Unmarshal([]byte(p.Body), &m)
		cur, _ := m["cursor"].(string)
		if cur == "" {
			break
		}
		b, _ := json.Marshal(map[string]any{"cursor": cur})
		p = send("POST", path+c.Params, string(b))
		out = append(out, p)
	}
	return out
}

// osSQLLoad creates the corpus indices through do.
func osSQLLoad(t *testing.T, do func(method, path, body string) (int, string)) {
	t.Helper()
	var idx map[string]struct {
		Index map[string]any   `json:"index"`
		Docs  []map[string]any `json:"docs"`
	}
	b, err := os.ReadFile("test_vectors/os_sql/indices.json")
	if err != nil {
		t.Fatal(err)
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	if err := d.Decode(&idx); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"sql-emp", "sql-misc", "sql-num"} {
		ix := idx[name]
		do("DELETE", "/"+name, "")
		def, _ := json.Marshal(ix.Index)
		if st, body := do("PUT", "/"+name, string(def)); st != 200 {
			t.Fatalf("create %s: %d %s", name, st, body)
		}
		var bulk strings.Builder
		for _, doc := range ix.Docs {
			id := doc["_id"]
			delete(doc, "_id")
			src, _ := json.Marshal(doc)
			fmt.Fprintf(&bulk, `{"index":{"_index":%q,"_id":%q}}`+"\n%s\n", name, id, src)
			doc["_id"] = id
		}
		st, body := do("POST", "/_bulk?refresh=true", bulk.String())
		if st != 200 || strings.Contains(body, `"errors":true`) {
			t.Fatalf("bulk %s: %d %s", name, st, trunc(body, 2000))
		}
	}
}

// osSQLRecord runs the cases against a real OpenSearch and writes the goldens.
func osSQLRecord(t *testing.T, base string, cases []osSQLCase) {
	do := func(method, path, body string) osSQLPage {
		req, err := http.NewRequest(method, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(path, "_bulk") {
			req.Header.Set("Content-Type", "application/x-ndjson")
		} else if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return osSQLPage{Status: resp.StatusCode, ContentType: resp.Header.Get("Content-Type"), Body: string(raw)}
	}
	osSQLLoad(t, func(method, path, body string) (int, string) {
		p := do(method, path, body)
		return p.Status, p.Body
	})
	defer func() {
		for _, n := range []string{"sql-emp", "sql-misc", "sql-num"} {
			do("DELETE", "/"+n, "")
		}
	}()
	golden := map[string]osSQLGolden{}
	for _, c := range cases {
		golden[c.Name] = osSQLGolden{Pages: c.run(do)}
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", " ")
	if err := enc.Encode(golden); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("test_vectors/os_sql/golden.json", b.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("recorded %d cases from %s", len(cases), base)
}

// TestOS_SQLPlugin: _cat/plugins lists opensearch-sql, and the stats
// endpoint counts SQL requests.
func TestOS_SQLPlugin(t *testing.T) {
	e := newOS(t)
	r := e.do("GET", "/_cat/plugins?format=json", "")
	if !strings.Contains(string(r.raw), `"opensearch-sql"`) {
		t.Fatalf("_cat/plugins: %s", r.raw)
	}
	e.must(200, "PUT", "/sql-s", `{"mappings":{"properties":{"a":{"type":"integer"}}}}`)
	e.must(200, "POST", "/_plugins/_sql", `{"query":"SELECT a FROM sql-s"}`)
	e.do("POST", "/_plugins/_sql", `{"query":"SELECT nope FROM sql-s"}`)
	s := e.do("GET", "/_plugins/_sql/stats", "")
	if s.status != 200 || !strings.HasPrefix(s.hdr.Get("Content-Type"), "text/plain") {
		t.Fatalf("stats: %d %v %s", s.status, s.hdr, s.raw)
	}
	if get(s.body, "request_total") != float64(2) || get(s.body, "failed_request_count_cuserr") != float64(1) {
		t.Fatalf("stats: %s", s.raw)
	}
	if p := e.do("POST", "/_plugins/_sql/stats", ""); p.status != 200 {
		t.Fatalf("POST stats: %d", p.status)
	}
}
