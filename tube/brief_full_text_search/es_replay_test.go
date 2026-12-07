package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// TestES_KibanaReplay replays request sequences recorded from a real
// server (test_vectors/replay/*.json, each a list of {method, path, query,
// reqBody, status, respBody[, check]}) and requires the recorded status
// and body from Brief, scrubbed as the differential test does.
//
//   - Files named os_*.json were recorded from real OpenSearch 3.10.1 by
//     tools/esreplay_record.py with OpenSearch-Dashboards' headers
//     (OPENSEARCH_DASH_SPEC.md §8.3). They are replayed with the same
//     headers, so Brief answers in the OpenSearch dialect, and scrubbed of
//     build hashes and dates, uuids, node ids, names and IPs, and the
//     patch version. The others were recorded from Elasticsearch 9.5.0
//     with Kibana's headers.
//   - A step with "check":"status" compares the status only.
//   - The literal $SCROLL_ID in a path, query or body is the _scroll_id of
//     the latest response that carried one.
//   - A file fails at its first differing step, as later steps depend on
//     it; REPLAY_CONTINUE=1 reports every differing step instead.
//   - Brief runs as a three-node cluster, OpenSearch was recorded on one
//     node: scrubOS keeps only the first node of a "nodes" object.
//   - REPLAY=os_core_boot[,os_migrate] runs only the named files, and
//     reports a failure even when the file is pending.
//   - Files listed in os_replay_pending.txt are expected to fail (their
//     feature has not landed): a failure is logged, and a pass fails the
//     test, so that the entry gets removed.
func TestES_KibanaReplay(t *testing.T) {
	files, _ := filepath.Glob("test_vectors/replay/*.json")
	if len(files) == 0 {
		t.Fatal("no replay fixtures")
	}
	var only map[string]bool
	if r := os.Getenv("REPLAY"); r != "" {
		only = map[string]bool{}
		for _, n := range strings.Split(r, ",") {
			only[strings.TrimSuffix(strings.TrimSpace(n), ".json")] = true
		}
	}
	pending := readReplayPending(t)
	have := map[string]bool{}
	for _, f := range files {
		name := strings.TrimSuffix(filepath.Base(f), ".json")
		have[name] = true
		if only != nil && !only[name] {
			continue
		}
		t.Run(name, func(t *testing.T) {
			fail := runReplay(t, f, strings.HasPrefix(name, "os_"))
			switch {
			case pending[name] && only == nil:
				if fail == "" {
					t.Errorf("%s passes now: remove it from os_replay_pending.txt", name)
				} else {
					t.Logf("pending (os_replay_pending.txt), fails as expected: %s", trunc(fail, 600))
				}
			case fail != "":
				t.Errorf("%s: %s", name, fail)
			}
		})
	}
	for n := range pending {
		if !have[n] {
			t.Errorf("os_replay_pending.txt names %s, which has no test_vectors/replay/%s.json", n, n)
		}
	}
	for n := range only {
		if !have[n] {
			t.Errorf("REPLAY names %s, which has no test_vectors/replay/%s.json", n, n)
		}
	}
}

// readReplayPending reads os_replay_pending.txt: one fixture name per
// line, without .json; # starts a comment.
func readReplayPending(t *testing.T) map[string]bool {
	out := map[string]bool{}
	f, err := os.Open("os_replay_pending.txt")
	if os.IsNotExist(err) {
		return out
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line, _, _ := strings.Cut(sc.Text(), "#")
		if line = strings.TrimSpace(line); line != "" {
			out[strings.TrimSuffix(line, ".json")] = true
		}
	}
	return out
}

type replayStep struct {
	Method   string `json:"method"`
	Path     string `json:"path"`
	Query    string `json:"query"`
	ReqBody  any    `json:"reqBody"`
	Status   int    `json:"status"`
	RespBody any    `json:"respBody"`
	Check    string `json:"check"` // "status": compare the status only
}

// runReplay replays one fixture against a fresh Brief cluster and returns
// "" or a description of the first differing step.
func runReplay(t *testing.T, file string, isOS bool) string {
	var steps []replayStep
	readJSON(t, file, &steps)
	e := newES(t)
	var fails []string
	fail := func(msg string) bool {
		fails = append(fails, msg)
		return os.Getenv("REPLAY_CONTINUE") == ""
	}
	vars := map[string]string{}
steps:
	for i, s := range steps {
		p := replaySubst(s.Path, vars, url.PathEscape)
		if s.Query != "" {
			p += "?" + replaySubst(s.Query, vars, url.QueryEscape)
		}
		body, nd := "", false
		if m, ok := s.ReqBody.(map[string]any); ok && len(m) == 1 && m["ndjson"] != nil {
			nd = true
			for _, line := range m["ndjson"].([]any) {
				body += js(replaySubstAny(line, vars)) + "\n"
			}
		} else if s.ReqBody != nil {
			body = js(replaySubstAny(s.ReqBody, vars))
		}
		where := fmt.Sprintf("step %d %s %s", i, s.Method, p)
		status, hdr, raw, got, err := replayDo(e.base, s.Method, p, body, nd, isOS)
		if err != "" {
			if fail(where + ": " + err) {
				break steps
			}
			continue
		}
		if m, ok := got.(map[string]any); ok {
			if id, ok := m["_scroll_id"].(string); ok {
				vars["SCROLL_ID"] = id
			}
		}
		if isOS {
			if hdr.Get("X-Elastic-Product") != "" || !strings.HasPrefix(hdr.Get("X-OpenSearch-Version"), "OpenSearch/") {
				if fail(fmt.Sprintf("%s: status %d: not the OpenSearch dialect: X-Elastic-Product %q, X-OpenSearch-Version %q",
					where, status, hdr.Get("X-Elastic-Product"), hdr.Get("X-OpenSearch-Version"))) {
					break steps
				}
				continue
			}
		} else if hdr.Get("X-Elastic-Product") != "Elasticsearch" {
			if fail(fmt.Sprintf("%s: status %d without X-Elastic-Product", where, status)) {
				break steps
			}
			continue
		}
		product := "Elasticsearch"
		if isOS {
			product = "OpenSearch"
		}
		if status != s.Status {
			if fail(fmt.Sprintf("%s: status %d, want %d (%s): %s", where, status, s.Status, product, trunc(string(raw), 2000))) {
				break steps
			}
			continue
		}
		if s.Check == "status" {
			continue
		}
		switch s.RespBody.(type) {
		case map[string]any, []any:
		default:
			continue
		}
		var g, w any
		if isOS {
			g, w = scrubOS(got), scrubOS(s.RespBody)
		} else {
			if _, ok := s.RespBody.(map[string]any); !ok {
				continue
			}
			gm, _ := got.(map[string]any)
			if gm == nil {
				gm = map[string]any{}
			}
			g, w = scrubES(gm), scrubES(s.RespBody)
		}
		if diffs := esDiff("", g, w); len(diffs) > 0 {
			if fail(fmt.Sprintf("%s differs from %s:\n  %s\n got: %s\nwant: %s", where, product,
				strings.Join(diffs, "\n  "), trunc(js(g), 3000), trunc(js(w), 3000))) {
				break steps
			}
		}
	}
	return strings.Join(fails, "\n")
}

// replayDo sends one request with OpenSearch-Dashboards' headers (isOS)
// or Kibana's, and decodes a JSON object or array body.
func replayDo(base, method, path, body string, ndjson, isOS bool) (status int, hdr http.Header, raw []byte, v any, errs string) {
	req, err := http.NewRequest(method, base+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, nil, nil, err.Error()
	}
	if isOS {
		// OSD 3.x (opensearch-js 2.13): default_headers.ts
		req.Header.Set("x-opensearch-product-origin", "opensearch-dashboards")
		if ndjson {
			req.Header.Set("Content-Type", "application/x-ndjson")
		} else if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
	} else {
		// Kibana 9.5.0's own headers (from the capture)
		if ndjson {
			req.Header.Set("Content-Type", "application/vnd.elasticsearch+x-ndjson; compatible-with=9")
		} else {
			req.Header.Set("Content-Type", "application/vnd.elasticsearch+json; compatible-with=9")
		}
		req.Header.Set("Accept", "application/vnd.elasticsearch+json; compatible-with=9,text/plain")
		req.Header.Set("X-Elastic-Product-Origin", "kibana")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, nil, nil, err.Error()
	}
	defer resp.Body.Close()
	raw, _ = io.ReadAll(resp.Body)
	if len(raw) > 0 && (raw[0] == '{' || raw[0] == '[') {
		if err := json.Unmarshal(raw, &v); err != nil {
			return resp.StatusCode, resp.Header, raw, nil, fmt.Sprintf("status %d: bad json %q", resp.StatusCode, trunc(string(raw), 500))
		}
	}
	return resp.StatusCode, resp.Header, raw, v, ""
}

// replaySubst replaces $NAME by vars[NAME], escaped by esc.
func replaySubst(s string, vars map[string]string, esc func(string) string) string {
	for k, v := range vars {
		s = strings.ReplaceAll(s, "$"+k, esc(v))
	}
	return s
}

func replaySubstAny(v any, vars map[string]string) any {
	switch x := v.(type) {
	case string:
		return replaySubst(x, vars, func(s string) string { return s })
	case []any:
		out := make([]any, len(x))
		for i, c := range x {
			out[i] = replaySubstAny(c, vars)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, c := range x {
			out[k] = replaySubstAny(c, vars)
		}
		return out
	}
	return v
}

var (
	// a server version: OpenSearch 3.10.1 recorded, Brief reports 3.11.0
	osVersionRE = regexp.MustCompile(`^3\.\d+\.\d+$`)
	osIPRE      = regexp.MustCompile(`^(\S+/)?\d{1,3}(\.\d{1,3}){3}(:\d+)?$`)
)

// osMasked are fields whose values differ between any two clusters; only
// their presence is compared.
var osMasked = map[string]bool{
	"build_hash": true, "build_date": true, "cluster_uuid": true, "cluster_name": true,
	"creation_date": true, "creation_time": true, "uuid": true, "ephemeral_id": true,
	"publish_address": true, "bound_address": true, "transport_address": true, "ip": true, "host": true,
}

// scrubOS is scrubES for the OpenSearch goldens: it also masks build and
// cluster identity, uuids, creation times, IPs, node ids (a "nodes"
// object keeps its first node only), the node name beside cluster_name, the index's
// version.created and 3.x.y server versions.
func scrubOS(v any) any {
	const mask = "<scrubbed>"
	var walk func(parent string, v any) any
	walk = func(parent string, v any) any {
		switch x := v.(type) {
		case map[string]any:
			m := map[string]any{}
			if parent == "nodes" {
				keys := make([]string, 0, len(x))
				for k := range x {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				if len(keys) > 0 {
					m["<node>"] = walk("", x[keys[0]])
				}
				return m
			}
			_, cluster := x["cluster_name"]
			_, autoExpand := x["auto_expand_replicas"]
			for k, c := range x {
				switch {
				case autoExpand && k == "number_of_replicas":
					// auto_expand_replicas sizes it to the cluster: the
					// golden's single node versus the test's three
					m[k] = mask
				case k == "took" || k == "_shards" || k == "pit_id" || k == "_scroll_id" || k == "index_uuid":
					continue
				case osMasked[k], cluster && k == "name", parent == "version" && k == "created":
					m[k] = mask
				default:
					m[k] = walk(k, c)
				}
			}
			return m
		case []any:
			out := make([]any, len(x))
			for i, c := range x {
				out[i] = walk(parent, c)
			}
			return out
		case string:
			if osVersionRE.MatchString(x) {
				return "3.x.y"
			}
			if osIPRE.MatchString(x) {
				return "<ip>"
			}
		}
		return v
	}
	return walk("", v)
}
