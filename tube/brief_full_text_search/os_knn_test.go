package brief

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
)

// TestOS_KNNDifferential replays the k-NN corpus (test_vectors/os_knn,
// written by its gen.py) against Brief and requires what real OpenSearch
// 3.10.1 with the opensearch-knn plugin answered (golden.json): the
// knn_vector mapping and its validation, index.knn settings, the knn
// query's hits and scores per space type and engine, knn_score and the
// Painless vector functions, nested vectors, k per shard on two shards,
// and the /_plugins/_knn API.
//
// To re-record (it creates and deletes knn-* indices there):
//
//	OS_KNN_RECORD=http://127.0.0.1:9278 go test -count=1 -run TestOS_KNNDifferential .
//
// A case's errors compare by status and root cause (type and reason);
// "shape" cases (stats) compare their keys, not their counters.
func TestOS_KNNDifferential(t *testing.T) {
	var setup, cases []osKNNCase
	readJSON(t, "test_vectors/os_knn/setup.json", &setup)
	readJSON(t, "test_vectors/os_knn/cases.json", &cases)
	if url := os.Getenv("OS_KNN_RECORD"); url != "" {
		osKNNRecord(t, strings.TrimRight(url, "/"), setup, cases)
	}
	var golden map[string]osGolden
	readJSON(t, "test_vectors/os_knn/golden.json", &golden)
	e := newOS(t)
	for _, s := range setup {
		r := e.do(s.Method, s.Path, s.body())
		if r.status >= 300 || r.body["errors"] == true {
			t.Fatalf("setup %s %s: %d %s", s.Method, s.Path, r.status, trunc(string(r.raw), 1500))
		}
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			if why := osKNNPending[c.Name]; why != "" {
				t.Skip(why)
			}
			want, ok := golden[c.Name]
			if c.Fixed != nil {
				want, ok = *c.Fixed, true
			}
			if !ok && c.Contains == nil {
				t.Fatalf("no golden: record with OS_KNN_RECORD")
			}
			r := e.do(c.Method, c.Path, c.body())
			if c.Contains != nil {
				var rows []map[string]any
				json.Unmarshal(r.raw, &rows)
				for _, row := range rows {
					if fmt.Sprint(row) == fmt.Sprint(c.Contains) {
						return
					}
				}
				t.Fatalf("no row %v in %s", c.Contains, r.raw)
			}
			if r.status != want.Status {
				t.Fatalf("status %d, want %d\n got: %s\nwant: %s", r.status, want.Status, trunc(string(r.raw), 2000), trunc(js(want.Body), 2000))
			}
			if want.Status >= 300 {
				for _, p := range []string{"error.root_cause.0.type", "error.root_cause.0.reason", "error"} {
					g, w := get(r.body, p), get(want.Body, p)
					if p == "error" {
						if _, isStr := w.(string); !isStr {
							continue
						}
					}
					if osKNNReason(g) != osKNNReason(w) {
						t.Fatalf("%s:\n got %v\nwant %v\n got: %s\nwant: %s", p, g, w, js(r.body), js(want.Body))
					}
				}
				return
			}
			got, wb := osKNNScrub(r.body), osKNNScrub(want.Body)
			if c.Shape {
				got, wb = osKNNShape(got).(map[string]any), osKNNShape(wb).(map[string]any)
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

// osKNNPending are cases whose fix lies outside the k-NN engine.
var osKNNPending = map[string]string{
	"named":                "named queries: Brief's search does not report matched_queries",
	"shards_k3_from2":      "max_score: Brief's search reports the page's maximum, OpenSearch the maximum of every hit (es_search.go runSearch)",
	"nested_expand_max":    "nested score_mode: Brief's nested query scores a parent by its first matching child (es_query.go nestedQuery)",
	"nested_expand_avg":    "nested score_mode: Brief's nested query scores a parent by its first matching child (es_query.go nestedQuery)",
	"nested_expand_sum_k2": "nested score_mode: Brief's nested query scores a parent by its first matching child (es_query.go nestedQuery)",
}

var (
	osKNNPos  = regexp.MustCompile(`^\[\d+:\d+\] `)
	osKNNUUID = regexp.MustCompile(`/[A-Za-z0-9_-]{20,}\]`)
)

// osKNNReason normalizes an error reason: the request's JSON positions
// ("[1:24] ") and index uuids differ between the servers.
func osKNNReason(v any) string {
	s := fmt.Sprint(v)
	return osKNNUUID.ReplaceAllString(osKNNPos.ReplaceAllString(s, ""), "/UUID]")
}

type osKNNCase struct {
	Name     string         `json:"name"`
	Method   string         `json:"method"`
	Path     string         `json:"path"`
	Body     map[string]any `json:"body"`
	NDJSON   string         `json:"ndjson"`
	Shape    bool           `json:"shape"`
	Fixed    *osGolden      `json:"fixed"`
	Contains map[string]any `json:"contains"`
}

func (c osKNNCase) body() string {
	if c.Body != nil {
		b, _ := json.Marshal(c.Body)
		return string(b)
	}
	return c.NDJSON
}

// osKNNScrub drops what differs between any two servers: timings, uuids,
// creation dates, node ids.
func osKNNScrub(v map[string]any) map[string]any {
	b := scrubES(v)
	var walk func(v any)
	walk = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, c := range x {
				switch k {
				case "uuid", "creation_date", "index.uuid", "index.creation_date", "cluster_name",
					"version", "index.version.created": // Brief reports its own OpenSearch version
					delete(x, k)
					continue
				case "nodes":
					// stats: one entry per node, keyed by node id
					if m, ok := c.(map[string]any); ok && len(m) > 0 {
						keys := sortedKeys(m)
						x[k] = map[string]any{"node": m[keys[0]]}
						walk(x[k])
						continue
					}
				}
				walk(c)
			}
		case []any:
			for _, c := range x {
				walk(c)
			}
		}
	}
	walk(b)
	return b
}

// osKNNShape replaces every leaf by its JSON kind.
func osKNNShape(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, c := range x {
			if k == "_nodes" {
				continue // Brief runs several nodes
			}
			if k == "indices_in_cache" {
				out[k] = "object"
				continue
			}
			out[k] = osKNNShape(c)
		}
		return out
	case []any:
		return "array"
	case float64:
		return "number"
	case nil:
		return "null"
	}
	return fmt.Sprintf("%T", v)
}

// osKNNRecord replays setup and cases against a real OpenSearch and
// writes test_vectors/os_knn/golden.json.
func osKNNRecord(t *testing.T, url string, setup, cases []osKNNCase) {
	call := func(c osKNNCase) (int, map[string]any) {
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
	indices := map[string]bool{"knn-bad": true}
	for _, s := range setup {
		if s.Method == "PUT" {
			indices[strings.Trim(s.Path, "/")] = true
		}
	}
	cleanup := func() {
		for ix := range indices {
			call(osKNNCase{Method: "DELETE", Path: "/" + ix})
		}
	}
	cleanup()
	defer cleanup()
	for _, s := range setup {
		if st, b := call(s); st >= 300 || b["errors"] == true {
			t.Fatalf("record setup %s %s: %d %s", s.Method, s.Path, st, trunc(js(b), 1500))
		}
	}
	out := map[string]osGolden{}
	for _, c := range cases {
		if c.Fixed != nil || c.Contains != nil {
			continue
		}
		st, b := call(c)
		out[c.Name] = osGolden{Status: st, Body: scrubES(b)}
	}
	raw, _ := json.MarshalIndent(out, "", " ")
	if err := os.WriteFile("test_vectors/os_knn/golden.json", append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("recorded %d cases from %s", len(out), url)
}

// TestOS_KNNScores checks the per-space score formulas directly, against
// values computed by hand from OpenSearch's definitions (and seen in the
// goldens).
func TestOS_KNNScores(t *testing.T) {
	q := []float32{0.5, 1, 1}
	d := []float32{-1, 0.5, 2}
	cases := []struct {
		space string
		want  float64
	}{
		{"l2", 1 / (1 + 3.5)},
		{"innerproduct", 2 + 1},
		{"l1", 1 / (1 + 3.0)},
		{"linf", 1 / (1 + 1.5)},
	}
	for _, c := range cases {
		got := knnSpaceScore(c.space, q, d)
		if math.Abs(got-c.want) > 1e-6 {
			t.Errorf("%s: %v, want %v", c.space, got, c.want)
		}
	}
	if got := knnSpaceScore("innerproduct", []float32{-0.5, -1, -1}, []float32{1, 2, 3}); math.Abs(got-1/(1+5.5)) > 1e-6 {
		t.Errorf("negative innerproduct: %v", got)
	}
	if got := knnHamming([]float32{5, 3}, []float32{7, -3}); got != 8 {
		t.Errorf("hamming: %v, want 8", got)
	}
}

// TestOS_KNNSettingsNesting: a leaf and settings under it (index.knn and
// index.knn.derived_source.enabled) nest as OpenSearch's
// Settings.getAsStructuredMap does.
func TestOS_KNNSettingsNesting(t *testing.T) {
	got := nestSettings(map[string]string{"index.knn": "true", "index.knn.derived_source.enabled": "true",
		"index.knn.algo_param.ef_search": "9", "index.number_of_shards": "1"})
	jsonEq(t, got, `{"index":{"knn":"true","knn.derived_source":{"enabled":"true"},"knn.algo_param":{"ef_search":"9"},"number_of_shards":"1"}}`)
}
