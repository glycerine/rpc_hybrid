package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"testing"
)

// TestES_SearchDifferential runs every case of test_vectors/search/cases.json
// against Brief and requires the answer real Elasticsearch 9.5.0 gave
// (test_vectors/search/golden.json, recorded by tools/esgolden.py): same
// status, same keys, same values, scores within a relative 1e-3. Hits with
// equal scores may come in either order (Lucene breaks ties by indexing
// order, Brief by id).
func TestES_SearchDifferential(t *testing.T) {
	e := newES(t)
	var setup []struct {
		Method string         `json:"method"`
		Path   string         `json:"path"`
		Body   map[string]any `json:"body"`
		NDJSON string         `json:"ndjson"`
	}
	readJSON(t, "test_vectors/search/setup.json", &setup)
	for _, s := range setup {
		body := s.NDJSON
		if s.Body != nil {
			b, _ := json.Marshal(s.Body)
			body = string(b)
		}
		r := e.do(s.Method, s.Path, body)
		if r.status >= 300 || r.body["errors"] == true {
			t.Fatalf("setup %s %s: %d %v", s.Method, s.Path, r.status, r.body)
		}
	}
	var cases []struct {
		Name   string         `json:"name"`
		Method string         `json:"method"`
		Path   string         `json:"path"`
		Body   map[string]any `json:"body"`
		NDJSON string         `json:"ndjson"`
	}
	readJSON(t, "test_vectors/search/cases.json", &cases)
	var golden map[string]struct {
		Status int            `json:"status"`
		Body   map[string]any `json:"body"`
	}
	readJSON(t, "test_vectors/search/golden.json", &golden)
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			want, ok := golden[c.Name]
			if !ok {
				t.Skip("no golden: run tools/esgolden.py")
			}
			body := c.NDJSON
			if c.Body != nil {
				b, _ := json.Marshal(c.Body)
				body = string(b)
			}
			r := e.do(c.Method, c.Path, body)
			if r.status != want.Status {
				t.Fatalf("status %d, want %d\n got: %s\nwant: %s", r.status, want.Status, js(r.body), js(want.Body))
			}
			if want.Status >= 300 {
				// errors: the root cause's type and reason
				g, w := get(r.body, "error.root_cause.0.type"), get(want.Body, "error.root_cause.0.type")
				if g != w {
					t.Fatalf("root cause %v, want %v\n got: %s\nwant: %s", g, w, js(r.body), js(want.Body))
				}
				return
			}
			got := scrubES(r.body)
			if diffs := esDiff("", got, want.Body); len(diffs) > 0 {
				if len(diffs) > 12 {
					diffs = append(diffs[:12], fmt.Sprintf("... %d more", len(diffs)-12))
				}
				t.Fatalf("differs from Elasticsearch:\n  %s\n got: %s\nwant: %s", strings.Join(diffs, "\n  "), trunc(js(got), 3000), trunc(js(want.Body), 3000))
			}
		})
	}
}

func readJSON(t *testing.T, path string, v any) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

func js(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func trunc(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// scrubES drops the fields tools/esgolden.py drops.
func scrubES(v any) map[string]any {
	var walk func(v any) any
	walk = func(v any) any {
		switch x := v.(type) {
		case map[string]any:
			m := map[string]any{}
			for k, c := range x {
				switch k {
				case "took", "_shards", "pit_id", "_scroll_id", "index_uuid":
					continue
				}
				m[k] = walk(c)
			}
			return m
		case []any:
			out := make([]any, len(x))
			for i, c := range x {
				out[i] = walk(c)
			}
			return out
		}
		return v
	}
	return walk(v).(map[string]any)
}

func closeF(a, b float64) bool {
	if a == b {
		return true
	}
	return math.Abs(a-b) <= 1e-3*math.Max(math.Abs(a), math.Abs(b))
}

// esDiff lists the differences between got and want.
func esDiff(path string, got, want any) []string {
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			return []string{fmt.Sprintf("%s: got %s, want an object", path, js(got))}
		}
		var out []string
		for k := range w {
			if _, ok := g[k]; !ok {
				out = append(out, fmt.Sprintf("%s.%s: missing", path, k))
			}
		}
		for k := range g {
			if _, ok := w[k]; !ok {
				out = append(out, fmt.Sprintf("%s.%s: unexpected (%s)", path, k, trunc(js(g[k]), 80)))
			}
		}
		keys := make([]string, 0, len(w))
		for k := range w {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if _, ok := g[k]; !ok {
				continue
			}
			if k == "hits" {
				if gh, ok := g[k].([]any); ok {
					if wh, ok := w[k].([]any); ok {
						out = append(out, hitsDiff(path+".hits", gh, wh)...)
						continue
					}
				}
			}
			out = append(out, esDiff(path+"."+k, g[k], w[k])...)
		}
		return out
	case []any:
		g, ok := got.([]any)
		if !ok {
			return []string{fmt.Sprintf("%s: got %s, want an array", path, trunc(js(got), 80))}
		}
		if len(g) != len(w) {
			return []string{fmt.Sprintf("%s: %d elements, want %d", path, len(g), len(w))}
		}
		var out []string
		for i := range w {
			out = append(out, esDiff(fmt.Sprintf("%s.%d", path, i), g[i], w[i])...)
		}
		return out
	case float64:
		g, ok := got.(float64)
		if !ok || !closeF(g, w) {
			return []string{fmt.Sprintf("%s: got %s, want %v", path, js(got), w)}
		}
		return nil
	}
	if js(got) != js(want) {
		return []string{fmt.Sprintf("%s: got %s, want %s", path, trunc(js(got), 80), trunc(js(want), 80))}
	}
	return nil
}

// hitsDiff compares hit lists, letting hits of equal score swap.
func hitsDiff(path string, got, want []any) []string {
	if len(got) != len(want) {
		return []string{fmt.Sprintf("%s: %d hits, want %d (got ids %v, want %v)", path, len(got), len(want), hitIDs(got), hitIDs(want))}
	}
	score := func(h any) (float64, bool) {
		f, ok := get(h, "_score").(float64)
		return f, ok
	}
	// pair hits by id within runs of equal score
	var out []string
	for i := 0; i < len(want); {
		j := i + 1
		if s, ok := score(want[i]); ok {
			for j < len(want) {
				s2, ok2 := score(want[j])
				if !ok2 || !closeF(s, s2) {
					break
				}
				j++
			}
		}
		// an inner hit is a nested object: its id is the parent's plus
		// its offset
		hitKey := func(h any) string {
			if off := get(h, "_nested.offset"); off != nil {
				return fmt.Sprint(get(h, "_id"), "#", off)
			}
			return fmt.Sprint(get(h, "_id"))
		}
		byID := map[string]any{}
		for _, h := range got[i:j] {
			byID[hitKey(h)] = h
		}
		for k := i; k < j; k++ {
			id := hitKey(want[k])
			g, ok := byID[id]
			if !ok {
				out = append(out, fmt.Sprintf("%s.%d: want id %s here, got ids %v", path, k, id, hitIDs(got[i:j])))
				continue
			}
			out = append(out, esDiff(fmt.Sprintf("%s.%d(%s)", path, k, id), g, want[k])...)
		}
		i = j
	}
	return out
}

func hitIDs(hs []any) []any {
	var ids []any
	for _, h := range hs {
		ids = append(ids, get(h, "_id"))
	}
	return ids
}
