package brief

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestES_KibanaReplay replays request sequences cut from Kibana 9.5.0's
// boot against real Elasticsearch 9.5.0 (testdata/replay/*.json, each a
// list of {method, path, query, reqBody, status, respBody}) and requires
// ES's recorded status and body, scrubbed as the differential test does.
func TestES_KibanaReplay(t *testing.T) {
	files, _ := filepath.Glob("testdata/replay/*.json")
	if len(files) == 0 {
		t.Fatal("no replay fixtures")
	}
	for _, f := range files {
		t.Run(strings.TrimSuffix(filepath.Base(f), ".json"), func(t *testing.T) {
			var steps []struct {
				Method   string `json:"method"`
				Path     string `json:"path"`
				Query    string `json:"query"`
				ReqBody  any    `json:"reqBody"`
				Status   int    `json:"status"`
				RespBody any    `json:"respBody"`
			}
			readJSON(t, f, &steps)
			e := newES(t)
			for i, s := range steps {
				p := s.Path
				if s.Query != "" {
					p += "?" + s.Query
				}
				body := ""
				if m, ok := s.ReqBody.(map[string]any); ok && len(m) == 1 && m["ndjson"] != nil {
					for _, line := range m["ndjson"].([]any) {
						body += js(line) + "\n"
					}
				} else if s.ReqBody != nil {
					body = js(s.ReqBody)
				}
				r := e.do(s.Method, p, body)
				if r.status != s.Status {
					t.Fatalf("step %d %s %s: status %d, want %d: %s", i, s.Method, p, r.status, s.Status, trunc(string(r.raw), 2000))
				}
				want, ok := s.RespBody.(map[string]any)
				if !ok {
					continue
				}
				if diffs := esDiff("", scrubES(r.body), scrubES(want)); len(diffs) > 0 {
					t.Fatalf("step %d %s %s differs from Elasticsearch:\n  %s\n got: %s\nwant: %s", i, s.Method, p,
						strings.Join(diffs, "\n  "), trunc(js(r.body), 3000), trunc(js(want), 3000))
				}
			}
		})
	}
}
