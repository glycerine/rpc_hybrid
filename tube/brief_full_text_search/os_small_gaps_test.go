package brief

import (
	"encoding/json"
	"strings"
	"testing"
)

// Small differences from OpenSearch 3.10.1 the engine agents found while
// recording their goldens.

// GET _ingest/pipeline with no pipeline at all is a 404 with {}.
func TestOS_IngestPipelineNoneIs404(t *testing.T) {
	e := newOS(t)
	r := e.do("GET", "/_ingest/pipeline", "")
	if r.status != 404 || strings.TrimSpace(string(r.raw)) != "{}" {
		t.Fatalf("no pipelines: %d %s", r.status, r.raw)
	}
	e.must(200, "PUT", "/_ingest/pipeline/p1", `{"processors":[]}`)
	e.must(200, "GET", "/_ingest/pipeline", "")
}

// PUT _cluster/settings answers only the settings of the request, not the
// whole cluster state; a reset (null) is not echoed.
func TestOS_ClusterSettingsEchoesRequestOnly(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/_cluster/settings", `{"persistent":{"cluster.routing.allocation.enable":"all"}}`)
	got := e.must(200, "PUT", "/_cluster/settings", `{"transient":{"search.default_search_timeout":"5s"},"persistent":{"cluster.max_shards_per_node":null}}`)
	b, _ := json.Marshal(got)
	want := `{"acknowledged":true,"persistent":{},"transient":{"search":{"default_search_timeout":"5s"}}}`
	if string(b) != want {
		t.Fatalf("got %s\nwant %s", b, want)
	}
	// the earlier setting is still stored
	s := e.must(200, "GET", "/_cluster/settings?flat_settings=true", "")
	if p, _ := s["persistent"].(map[string]any); p["cluster.routing.allocation.enable"] != "all" {
		t.Fatalf("stored settings: %v", s)
	}
}

// A snapshot's version_id is 3.10.1's id: 3100199 xor the 2^27 mask.
func TestOS_SnapshotVersionID(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/_snapshot/r", `{"type":"fs","settings":{"location":"`+t.TempDir()+`"}}`)
	e.must(200, "PUT", "/_snapshot/r/s1?wait_for_completion=true", `{"indices":"-*"}`)
	s := e.must(200, "GET", "/_snapshot/r/s1", "")
	snaps, _ := s["snapshots"].([]any)
	if len(snaps) != 1 {
		t.Fatalf("%v", s)
	}
	if v := snaps[0].(map[string]any)["version_id"]; v != float64(137317927) {
		t.Fatalf("version_id %v, want 137317927", v)
	}
}
