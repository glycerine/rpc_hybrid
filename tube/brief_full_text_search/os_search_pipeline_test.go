package brief

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
)

// osSPCase is one step of test_vectors/os_search_pipeline/cases.json.
type osSPCase struct {
	Name   string          `json:"name"`
	Method string          `json:"method"`
	Path   string          `json:"path"`
	Body   json.RawMessage `json:"body,omitempty"`
	Bulk   string          `json:"bulk,omitempty"`   // a file of test_vectors/os_search_pipeline sent as NDJSON
	NDJSON string          `json:"ndjson,omitempty"` // an NDJSON body
	// Mode: "" compares status and the whole body (filter_path in the
	// path picks what is compared); "type" compares status and
	// error.type; "status" only the status.
	Mode string `json:"mode,omitempty"`
}

type osSPGolden struct {
	Status int `json:"status"`
	Body   any `json:"body"`
}

func (c *osSPCase) payload(t *testing.T) string {
	switch {
	case c.Bulk != "":
		b, err := os.ReadFile("test_vectors/os_search_pipeline/" + c.Bulk)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	case c.NDJSON != "":
		return c.NDJSON
	case len(c.Body) > 0:
		return string(c.Body)
	}
	return ""
}

func osSPCases(t *testing.T) []osSPCase {
	b, err := os.ReadFile("test_vectors/os_search_pipeline/cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var cs []osSPCase
	if err := json.Unmarshal(b, &cs); err != nil {
		t.Fatal(err)
	}
	return cs
}

// TestOS_SearchPipelineDifferential replays the search-pipeline steps of
// test_vectors/os_search_pipeline/cases.json, in order, against goldens
// recorded from OpenSearch 3.10.1: the /_search/pipeline CRUD and its
// validation errors; the search_pipeline parameter, inline pipelines in
// the body and index.search.default_pipeline (with _none, conflicting
// defaults and _count, scroll, msearch); the filter_query, script and
// oversample request processors; the rename_field, sort, split, collapse
// and truncate_hits response processors; normalization-processor
// configurations; ignore_failure, tag and verbose_pipeline's
// processor_results.
//
// To re-record against a real OpenSearch (it creates and deletes the
// sp-* indices and search pipelines there):
//
//	OS_SP_RECORD=http://127.0.0.1:9278 go test -count=1 -run TestOS_SearchPipelineDifferential .
func TestOS_SearchPipelineDifferential(t *testing.T) {
	cases := osSPCases(t)
	if rec := os.Getenv("OS_SP_RECORD"); rec != "" {
		osSPRecord(t, rec, cases)
	}
	var golden map[string]osSPGolden
	readJSON(t, "test_vectors/os_search_pipeline/golden.json", &golden)
	e := newOS(t)
	for _, c := range cases {
		want, ok := golden[c.Name]
		if !ok {
			t.Errorf("%s: no golden: record with OS_SP_RECORD", c.Name)
			continue
		}
		r := e.do(c.Method, c.Path, c.payload(t))
		if r.status != want.Status {
			t.Errorf("%s: %s %s: status %d, want %d\n got  %s\n want %s", c.Name, c.Method, c.Path, r.status, want.Status, trunc(string(r.raw), 1500), trunc(js(want.Body), 1500))
			continue
		}
		var got any
		if len(r.raw) > 0 {
			if err := json.Unmarshal(r.raw, &got); err != nil {
				t.Errorf("%s: bad json %q", c.Name, r.raw)
				continue
			}
		}
		switch c.Mode {
		case "status":
		case "type":
			if g, w := get(got, "error.type"), get(want.Body, "error.type"); g != w {
				t.Errorf("%s: error.type %v, want %v: %s", c.Name, g, w, trunc(string(r.raw), 1500))
			}
		default:
			if !reflect.DeepEqual(got, want.Body) {
				t.Errorf("%s: %s %s\n got  %s\n want %s", c.Name, c.Method, c.Path, trunc(js(got), 3000), trunc(js(want.Body), 3000))
			}
		}
	}
}

func osSPRecord(t *testing.T, base string, cases []osSPCase) {
	out := map[string]osSPGolden{}
	for _, c := range cases {
		req, err := http.NewRequest(c.Method, base+c.Path, strings.NewReader(c.payload(t)))
		if err != nil {
			t.Fatal(err)
		}
		if c.Bulk != "" || c.NDJSON != "" {
			req.Header.Set("Content-Type", "application/x-ndjson")
		} else if len(c.Body) > 0 {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		g := osSPGolden{Status: resp.StatusCode}
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &g.Body); err != nil {
				t.Fatalf("%s: bad json %q", c.Name, raw)
			}
		}
		out[c.Name] = g
	}
	b, _ := json.MarshalIndent(out, "", " ")
	if err := os.WriteFile("test_vectors/os_search_pipeline/golden.json", append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestOS_SearchPipelineStore: pipelines live in the control plane, so
// every node of the cluster sees one stored through another, and a GET of
// all pipelines lists them.
func TestOS_SearchPipelineStore(t *testing.T) {
	e := newOS(t)
	e.must(404, "GET", "/_search/pipeline", "")
	e.must(200, "PUT", "/_search/pipeline/p1", `{"request_processors":[{"filter_query":{"query":{"term":{"k":"a"}}}}]}`)
	e.must(200, "PUT", "/_search/pipeline/p2", `{"description":"two"}`)
	all := e.must(200, "GET", "/_search/pipeline", "")
	if len(all) != 2 || get(all, "p2.description") != "two" {
		t.Fatalf("all pipelines: %v", all)
	}
	// another node's handler reads the same record
	srv := httptest.NewServer(NewESHandler(e.c.nodes["c"], ESConfig{}))
	t.Cleanup(srv.Close)
	other := &esClient{t: t, base: srv.URL, c: e.c, os: true}
	if r := other.must(200, "GET", "/_search/pipeline/p1", ""); get(r, "p1.request_processors.0.filter_query.query.term.k") != "a" {
		t.Fatalf("p1 from another node: %v", r)
	}
	e.must(200, "PUT", "/sp", `{"settings":{"index.search.default_pipeline":"p1"}}`)
	e.must(200, "POST", "/sp/_bulk?refresh=true", "{\"index\":{}}\n{\"k\":\"a\"}\n{\"index\":{}}\n{\"k\":\"b\"}\n")
	if r := other.must(200, "POST", "/sp/_search", `{}`); get(r, "hits.total.value") != 1.0 {
		t.Fatalf("default pipeline on another node: %v", r)
	}
	// the ES dialect serves the same routes and parameters
	es := &esClient{t: t, base: e.base, c: e.c}
	if r := es.must(200, "POST", "/sp/_search?search_pipeline=_none", `{}`); get(r, "hits.total.value") != 2.0 {
		t.Fatalf("ES dialect _none: %v", r)
	}
}

// TestOS_SearchPipelineDetails pins what the differential goldens cannot:
// OpenSearch 3.10.1 answers a search right after a settings change with
// the old default pipeline for a moment, so the steady state of an
// explicit "_none" next to another index's default (no pipeline: two
// distinct defaults) is checked here; and filter_path drops nulls in
// Brief, so a failed processor's null output_data is checked unfiltered.
func TestOS_SearchPipelineDetails(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/_search/pipeline/fq", `{"request_processors":[{"filter_query":{"query":{"term":{"k":"a"}}}}]}`)
	e.must(200, "PUT", "/d1", `{"settings":{"index.search.default_pipeline":"fq"},"mappings":{"properties":{"k":{"type":"keyword"}}}}`)
	e.must(200, "PUT", "/d2", `{"settings":{"index.search.default_pipeline":"_none"},"mappings":{"properties":{"k":{"type":"keyword"}}}}`)
	for _, ix := range []string{"d1", "d2"} {
		e.must(200, "POST", "/"+ix+"/_bulk?refresh=true", "{\"index\":{}}\n{\"k\":\"a\"}\n{\"index\":{}}\n{\"k\":\"b\"}\n")
	}
	if r := e.must(200, "POST", "/d1,d2/_search", `{}`); get(r, "hits.total.value") != 4.0 {
		t.Fatalf("_none next to fq: %v", get(r, "hits.total"))
	}
	if r := e.must(200, "POST", "/d1/_search", `{}`); get(r, "hits.total.value") != 1.0 {
		t.Fatalf("fq default: %v", get(r, "hits.total"))
	}

	e.must(200, "PUT", "/_search/pipeline/rm", `{"request_processors":[{"oversample":{"sample_factor":2}}],"response_processors":[{"rename_field":{"field":"nope","target_field":"x"}}],"phase_results_processors":[{"normalization-processor":{}}]}`)
	r := e.must(200, "POST", "/d2/_search?search_pipeline=rm&verbose_pipeline=true", `{"size":1}`)
	res, _ := r["processor_results"].([]any)
	if len(res) != 2 {
		t.Fatalf("processor_results: %v", res)
	}
	if get(res[0], "processor_name") != "oversample" || get(res[0], "input_data.size") != 1.0 || get(res[0], "output_data.size") != 2.0 {
		t.Fatalf("oversample result: %v", res[0])
	}
	fail := res[1].(map[string]any)
	if v, ok := fail["output_data"]; !ok || v != nil || fail["status"] != "fail" {
		t.Fatalf("failed processor: %v", fail)
	}
	if in, _ := fail["input_data"].([]any); len(in) != 2 {
		t.Fatalf("failed processor input_data: %v", fail["input_data"])
	}
	if get(r, "profile.shards") == nil {
		t.Fatalf("verbose without profile: %v", r)
	}
	// hybrid queries do not exist in Brief: the normalization processor
	// never sees one
	e.mustErr(400, "parsing_exception", "POST", "/d2/_search?search_pipeline=rm", `{"query":{"hybrid":{"queries":[{"match_all":{}}]}}}`)
}
