package brief

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// Snapshot global state (DETAILED_DESIGN §21): include_global_state as
// OpenSearch 3.10.1 does it. The expected answers are a recording of the
// real server (test_vectors/os_snapshot_global/script.json, made by
// record.py there), replayed step by step against Brief.

type osSnapStep struct {
	Method   string          `json:"method"`
	Path     string          `json:"path"`
	Body     json.RawMessage `json:"body"`
	Check    string          `json:"check"`
	Status   int             `json:"status"`
	Response json.RawMessage `json:"response"`
	Note     string          `json:"note"`
}

// osSnapVolatile are SnapshotInfo fields that differ run to run (or, for
// the version, between the real server and Brief's advertised one).
var osSnapVolatile = map[string]bool{"uuid": true, "start_time": true, "start_time_in_millis": true, "end_time": true,
	"end_time_in_millis": true, "duration_in_millis": true, "version": true, "version_id": true}

// osSnapNorm drops volatile fields (when mask) and sorts the template
// lists by name (their order is a hash order on the real server).
func osSnapNorm(v any, mask bool) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, c := range x {
			if mask && osSnapVolatile[k] {
				continue
			}
			c = osSnapNorm(c, mask)
			if l, ok := c.([]any); ok && (k == "index_templates" || k == "component_templates") {
				sort.SliceStable(l, func(i, j int) bool {
					return fmt.Sprint(get(l[i], "name")) < fmt.Sprint(get(l[j], "name"))
				})
			}
			out[k] = c
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, c := range x {
			out[i] = osSnapNorm(c, mask)
		}
		return out
	}
	return v
}

func osSnapJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// Given legacy, composable and component templates, an ingest pipeline and
// persistent and transient cluster settings, When snapshots are taken with
// and without include_global_state and restored with and without it, Then
// Brief answers each step as OpenSearch 3.10.1 did: a snapshot captures the
// global state by default; restore leaves it alone by default; restore with
// include_global_state puts the legacy templates back by name, replaces the
// composable and component templates, the pipelines and the persistent
// settings wholesale, and keeps the transient settings; a snapshot taken
// without global state, restored with it, empties the persistent settings
// only; a non-boolean include_global_state is a 400.
func TestOS_SnapshotGlobalState(t *testing.T) {
	b, err := os.ReadFile("test_vectors/os_snapshot_global/script.json")
	if err != nil {
		t.Fatal(err)
	}
	var script struct {
		Steps []osSnapStep `json:"steps"`
	}
	if err := json.Unmarshal(b, &script); err != nil {
		t.Fatal(err)
	}
	c := newTestCluster(t, "a", "b", "c")
	e := newSnapES(t, c, "", true)
	e.must(200, "PUT", "/_snapshot/r1", fmt.Sprintf(`{"type":"fs","settings":{"location":%q}}`, filepath.Join(t.TempDir(), "r1")))
	for i, s := range script.Steps {
		what := fmt.Sprintf("step %d: %s %s %s", i, s.Method, s.Path, s.Body)
		body := ""
		if len(s.Body) > 0 && string(s.Body) != "null" {
			body = string(s.Body)
		}
		r := e.do(s.Method, s.Path, body)
		if s.Check != "body" && r.status != s.Status {
			t.Fatalf("%s: status %d, want %d: %s", what, r.status, s.Status, r.raw)
		}
		var got, want any
		json.Unmarshal(r.raw, &got)
		json.Unmarshal(s.Response, &want)
		check, arg, _ := strings.Cut(s.Check, ":")
		switch check {
		case "status":
		case "full", "body", "snap":
			mask := check == "snap"
			if g, w := osSnapNorm(got, mask), osSnapNorm(want, mask); !reflect.DeepEqual(g, w) {
				t.Fatalf("%s:\ngot  %s\nwant %s", what, osSnapJSON(g), osSnapJSON(w))
			}
		case "keys":
			keys := func(v any) []string {
				var out []string
				for k := range v.(map[string]any) {
					out = append(out, k)
				}
				sort.Strings(out)
				return out
			}
			if g, w := keys(got), keys(want); !reflect.DeepEqual(g, w) {
				t.Fatalf("%s: keys %v, want %v", what, g, w)
			}
		case "names":
			names := func(v any) []string {
				var out []string
				l, _ := get(v, arg).([]any)
				for _, x := range l {
					out = append(out, fmt.Sprint(get(x, "name")))
				}
				sort.Strings(out)
				return out
			}
			if g, w := names(got), names(want); !reflect.DeepEqual(g, w) {
				t.Fatalf("%s: names %v, want %v", what, g, w)
			}
		case "paths":
			for _, p := range strings.Split(arg, ",") {
				if g, w := get(got, p), get(want, p); !reflect.DeepEqual(g, w) {
					t.Fatalf("%s: %s = %s, want %s", what, p, osSnapJSON(g), osSnapJSON(w))
				}
			}
		default:
			t.Fatalf("%s: unknown check %q", what, s.Check)
		}
	}
}

// Given a snapshot whose metadata predates global state capture (written
// with include_global_state true but no global section), When it is
// restored with include_global_state, Then the cluster's global state is
// left alone rather than emptied.
func TestOS_SnapshotGlobalState_OldFormatLeftAlone(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	e := newSnapES(t, c, "", true)
	dir := snapPutRepo(e, "r1")
	e.must(200, "PUT", "/gs-old", `{"settings":{"number_of_shards":1}}`)
	e.must(200, "PUT", "/_snapshot/r1/s1?wait_for_completion=true", `{"indices":"gs-old"}`)
	si := readSnapFile(t, dir, "s1")
	if si.Global == nil || !si.IncludeGlobalState {
		t.Fatalf("snapshot without global state: %+v", si)
	}
	si.Global = nil
	if err := writeSnapInfo(dir, si); err != nil {
		t.Fatal(err)
	}
	e.must(200, "PUT", "/_cluster/settings", `{"persistent":{"search.max_buckets":20002}}`)
	e.must(200, "PUT", "/_ingest/pipeline/keep", `{"processors":[]}`)
	e.must(200, "POST", "/_snapshot/r1/s1/_restore?wait_for_completion=true", `{"indices":"-*","include_global_state":true}`)
	if b := e.must(200, "GET", "/_cluster/settings?flat_settings=true", ""); fmt.Sprint(b["persistent"]) != "map[search.max_buckets:20002]" {
		t.Fatalf("persistent settings changed: %v", b)
	}
	if b := e.must(200, "GET", "/_ingest/pipeline/keep", ""); b["keep"] == nil {
		t.Fatalf("pipeline gone: %v", b)
	}
}

// TestOS_SnapshotGlobalSearchPipelines: search pipelines are global
// metadata (SearchPipelineMetadata): a global-state snapshot keeps them
// and a global restore puts them back, dropping ones made since.
func TestOS_SnapshotGlobalSearchPipelines(t *testing.T) {
	e := newOS(t)
	repo := t.TempDir()
	e.must(200, "PUT", "/_snapshot/r", `{"type":"fs","settings":{"location":"`+repo+`"}}`)
	e.must(200, "PUT", "/_search/pipeline/keep", `{"request_processors":[{"filter_query":{"query":{"match_all":{}}}}]}`)
	e.must(200, "PUT", "/_snapshot/r/s1?wait_for_completion=true", `{"indices":"-*"}`)
	e.must(200, "DELETE", "/_search/pipeline/keep", "")
	e.must(200, "PUT", "/_search/pipeline/later", `{"request_processors":[{"filter_query":{"query":{"match_all":{}}}}]}`)
	e.must(200, "POST", "/_snapshot/r/s1/_restore?wait_for_completion=true", `{"indices":"-*","include_global_state":true}`)
	e.must(200, "GET", "/_search/pipeline/keep", "")
	e.must(404, "GET", "/_search/pipeline/later", "")
}
