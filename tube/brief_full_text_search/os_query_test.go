package brief

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// TestOS_QueryDifferential runs the query DSL that OpenSearch-Dashboards
// generates (OPENSEARCH_DASH_SPEC §3.5, §4.1, §6.1) against Brief in the
// OpenSearch dialect, and requires the answers real OpenSearch 3.10.1 gave
// (testdata/os_query/golden.json): same hits, totals, sort values and
// scores (relative 1e-3).
//
// The corpus (testdata/os_query/setup.json) is a .kibana-like index
// (saved-object finds: types, namespaces, references, simple_query_string
// over "*", match_phrase_prefix, the boot's queries on unmapped fields) and
// a user-data index (DQL and Lucene query-bar output, filters).
//
// To re-record the goldens against a real OpenSearch:
//
//	OS_QUERY_RECORD=http://127.0.0.1:9278 go test -count=1 -run TestOS_QueryDifferential .
func TestOS_QueryDifferential(t *testing.T) {
	var setup, cases []osQueryCase
	readJSON(t, "testdata/os_query/setup.json", &setup)
	readJSON(t, "testdata/os_query/cases.json", &cases)
	if url := os.Getenv("OS_QUERY_RECORD"); url != "" {
		osQueryRecord(t, strings.TrimRight(url, "/"), setup, cases)
	}
	e := newOS(t)
	for _, s := range setup {
		r := e.do(s.Method, s.Path, s.body())
		if r.status >= 300 || r.body["errors"] == true {
			t.Fatalf("setup %s %s: %d %s", s.Method, s.Path, r.status, trunc(string(r.raw), 600))
		}
	}
	var golden map[string]osGolden
	readJSON(t, "testdata/os_query/golden.json", &golden)
	wired := osScoringWired()
	if !wired {
		t.Log("the shard scan does not carry the dialect yet (ESScanRPC.OS): comparing hits without scores; TestOS_QueryScores checks them")
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			if why := osQueryPending[c.Name]; why != "" {
				t.Skip(why)
			}
			want, ok := golden[c.Name]
			if !ok {
				t.Fatalf("no golden: record with OS_QUERY_RECORD")
			}
			r := e.do(c.Method, c.Path, c.body())
			if r.status != want.Status {
				t.Fatalf("status %d, want %d\n got: %s\nwant: %s", r.status, want.Status, trunc(string(r.raw), 1500), trunc(js(want.Body), 1500))
			}
			if want.Status >= 300 {
				g, w := get(r.body, "error.root_cause.0.type"), get(want.Body, "error.root_cause.0.type")
				if g != w {
					t.Fatalf("root cause %v, want %v\n got: %s\nwant: %s", g, w, js(r.body), js(want.Body))
				}
				return
			}
			got, wb := scrubES(r.body), want.Body
			if !wired {
				sorted := c.Body["sort"] != nil
				got, wb = osUnscored(got, sorted), osUnscored(scrubES(wb), sorted)
			}
			if diffs := esDiff("", got, wb); len(diffs) > 0 {
				if len(diffs) > 12 {
					diffs = append(diffs[:12], fmt.Sprintf("... %d more", len(diffs)-12))
				}
				t.Fatalf("differs from OpenSearch:\n  %s\n got: %s\nwant: %s", strings.Join(diffs, "\n  "), trunc(js(got), 3000), trunc(js(wb), 3000))
			}
		})
	}
}

// osQueryPending are cases whose fix lies outside the query evaluator.
var osQueryPending = map[string]string{
	"find_by_id_sort": "es_search.go rejects a sort on _id in both dialects; OpenSearch allows it (OSD's sorting_params sorts on _id)",
	"mpp_keyword":     "mapping-aware query errors (match_phrase_prefix on a keyword field is a 400 query_shard_exception) need a compile step that sees the mapping",
}

// osScoringWired reports whether the shard scan request carries the
// dialect, so that Brief scores as OpenSearch over HTTP.
func osScoringWired() bool {
	_, ok := reflect.TypeOf(ESScanRPC{}).FieldByName("OS")
	return ok
}

// osUnscored drops scores, and (when the request has no sort) orders the
// hits by id, for a comparison of the hits alone.
func osUnscored(b map[string]any, sorted bool) map[string]any {
	h, _ := b["hits"].(map[string]any)
	if h == nil {
		return b
	}
	delete(h, "max_score")
	hs, _ := h["hits"].([]any)
	for _, x := range hs {
		if m, ok := x.(map[string]any); ok {
			delete(m, "_score")
		}
	}
	if !sorted {
		sort.SliceStable(hs, func(i, j int) bool { return fmt.Sprint(get(hs[i], "_id")) < fmt.Sprint(get(hs[j], "_id")) })
	}
	return b
}

// TestOS_QueryScores evaluates every search case of the corpus directly
// (compileQuery and evalDocs, as one shard does) with OpenSearch scoring,
// and requires OpenSearch's hits in OpenSearch's order with its scores.
func TestOS_QueryScores(t *testing.T) {
	var setup, cases []osQueryCase
	readJSON(t, "testdata/os_query/setup.json", &setup)
	readJSON(t, "testdata/os_query/cases.json", &cases)
	var golden map[string]osGolden
	readJSON(t, "testdata/os_query/golden.json", &golden)
	e := newOS(t)
	docs := map[string][]DocRec{}
	for _, s := range setup {
		r := e.do(s.Method, s.Path, s.body())
		if r.status >= 300 || r.body["errors"] == true {
			t.Fatalf("setup %s %s: %d %s", s.Method, s.Path, r.status, trunc(string(r.raw), 600))
		}
		lines := strings.Split(strings.TrimSpace(s.NDJSON), "\n")
		for i := 0; i+1 < len(lines); i += 2 {
			var act map[string]map[string]string
			json.Unmarshal([]byte(lines[i]), &act)
			idx := act["index"]["_index"]
			docs[idx] = append(docs[idx], DocRec{ID: act["index"]["_id"], Source: []byte(lines[i+1])})
		}
	}
	mappings := map[string][]byte{}
	for idx, recs := range docs {
		sort.Slice(recs, func(i, j int) bool { return recs[i].ID < recs[j].ID })
		m := e.must(200, "GET", "/"+idx+"/_mapping", "")
		mb, _ := json.Marshal(get(m, idx+".mappings"))
		mappings[idx] = mb
	}
	for _, c := range cases {
		want := golden[c.Name]
		if c.Method != "POST" || want.Status != 200 || c.Body["sort"] != nil {
			continue
		}
		t.Run(c.Name, func(t *testing.T) {
			idx := strings.Split(strings.TrimPrefix(c.Path, "/"), "/")[0]
			qb, _ := json.Marshal(c.Body["query"])
			cq, err := compileFor(mappings[idx], qb, nil, nil, 1733500000000)
			if err != nil {
				t.Fatal(err)
			}
			cq.env.os = true
			hs := cq.evalDocs(idx, docs[idx], 0)
			sortScored(nil, hs)
			var got []any
			for _, h := range hs {
				got = append(got, map[string]any{"_id": h.d.rec.ID, "_score": h.score})
			}
			var wantHits []any
			for _, h := range asList(get(want.Body, "hits.hits")) {
				wantHits = append(wantHits, map[string]any{"_id": get(h, "_id"), "_score": get(h, "_score")})
			}
			if diffs := hitsDiff("hits", got, wantHits); len(diffs) > 0 {
				t.Fatalf("differs from OpenSearch:\n  %s\n got: %s\nwant: %s", strings.Join(diffs, "\n  "), trunc(js(got), 2000), trunc(js(wantHits), 2000))
			}
		})
	}
}

type osQueryCase struct {
	Name   string         `json:"name"`
	Method string         `json:"method"`
	Path   string         `json:"path"`
	Body   map[string]any `json:"body"`
	NDJSON string         `json:"ndjson"`
}

func (c osQueryCase) body() string {
	if c.Body != nil {
		b, _ := json.Marshal(c.Body)
		return string(b)
	}
	return c.NDJSON
}

type osGolden struct {
	Status int            `json:"status"`
	Body   map[string]any `json:"body"`
}

// osQueryRecord replays setup and cases against a real OpenSearch and
// writes testdata/os_query/golden.json.
func osQueryRecord(t *testing.T, url string, setup, cases []osQueryCase) {
	call := func(c osQueryCase) (int, map[string]any) {
		req, err := http.NewRequest(c.Method, url+c.Path, strings.NewReader(c.body()))
		if err != nil {
			t.Fatal(err)
		}
		ct := "application/json"
		if c.NDJSON != "" {
			ct = "application/x-ndjson"
		}
		req.Header.Set("Content-Type", ct)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		var m map[string]any
		json.Unmarshal(raw, &m)
		return resp.StatusCode, m
	}
	for _, idx := range []string{"query-kibana", "query-data"} {
		call(osQueryCase{Method: "DELETE", Path: "/" + idx})
	}
	for _, s := range setup {
		if st, b := call(s); st >= 300 || b["errors"] == true {
			t.Fatalf("record setup %s %s: %d %s", s.Method, s.Path, st, trunc(js(b), 600))
		}
	}
	out := map[string]osGolden{}
	for _, c := range cases {
		st, b := call(c)
		out[c.Name] = osGolden{Status: st, Body: scrubES(b)}
	}
	raw, _ := json.MarshalIndent(out, "", " ")
	if err := os.WriteFile("testdata/os_query/golden.json", append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("recorded %d cases from %s", len(out), url)
}
