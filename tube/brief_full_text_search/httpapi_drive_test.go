package brief

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/url"
	"sort"
	"strings"
	"testing"
)

// HTTP API test drive (DETAILED_DESIGN §13.7): malformed and edge-case
// requests always get a 4xx with an Elasticsearch-shaped error body and
// never a 5xx; optimistic concurrency; and random document operations
// against an in-memory model.

func TestHTTPDrive_MalformedAndEdgeRequests(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	api.must(200, "PUT", "/books", `{"settings":{"shards":2}}`)
	api.must(201, "PUT", "/books/_doc/1", `{"title":"dune"}`)
	cases := []struct {
		method, path, body string
		code               int
		errType            string // "" = any
	}{
		{"GET", "/", "", 200, ""},
		{"PUT", "/bad", `{"settings":`, 400, "parse_exception"},
		{"PUT", "/Upper", ``, 400, "invalid_index_name_exception"},
		{"PUT", "/_hidden", ``, 400, "invalid_index_name_exception"},
		{"PUT", "/odd", `{"settings":{"shards":3}}`, 400, ""},
		{"PUT", "/books", ``, 400, "resource_already_exists_exception"},
		{"GET", "/nope", "", 404, "index_not_found_exception"},
		{"DELETE", "/nope", "", 404, "index_not_found_exception"},
		{"PUT", "/nope/_doc/1", `{"a":1}`, 404, ""},
		{"GET", "/nope/_doc/1", "", 404, ""},
		{"GET", "/nope/_search?q=x", "", 404, ""},
		{"PUT", "/books/_doc/2?if_seq_no=abc", `{"a":1}`, 400, "illegal_argument_exception"},
		{"PUT", "/books/_doc/2?if_primary_term=-x", `{"a":1}`, 400, "illegal_argument_exception"},
		{"DELETE", "/books/_doc/2?if_seq_no=1.5", "", 400, "illegal_argument_exception"},
		{"POST", "/books/_update/1", `{"nodoc":{}}`, 400, "parse_exception"},
		{"POST", "/books/_update/1", `not json`, 400, "parse_exception"},
		{"POST", "/books/_update/1?if_seq_no=q", `{"doc":{"a":1}}`, 400, "illegal_argument_exception"},
		{"POST", "/books/_update/missing", `{"doc":{"a":1}}`, 404, ""},
		{"PUT", "/books/_doc/3", `not json`, 400, ""},
		{"PUT", "/books/_doc/4", `[1,2]`, 400, ""},
		{"PUT", "/books/_create/1", `{"title":"again"}`, 409, ""},
		{"DELETE", "/books/_doc/never", "", 404, ""},
		{"GET", "/books/_doc/never", "", 404, ""},
		{"POST", "/books/_search", `{"query":`, 400, ""},
		{"GET", "/books/_search?size=x", "", 400, ""},
		{"GET", "/books/_search?from=-1", "", 400, ""},
		{"GET", "/books/_search?q=title:dune&timeout=bogus", "", 200, ""},
		{"POST", "/books/_bulk", "{\"index\":{\"_id\":\"x\"}}\n", 400, ""},
		{"POST", "/books/_bulk", "not json\n{}\n", 400, ""},
		{"POST", "/books/_bulk", "{\"frobnicate\":{\"_id\":\"x\"}}\n{}\n", 400, ""},
	}
	for _, tc := range cases {
		code, m := api.do(tc.method, tc.path, tc.body)
		if code != tc.code {
			t.Errorf("%s %s %q: status %d want %d: %v", tc.method, tc.path, tc.body, code, tc.code, m)
			continue
		}
		if code >= 500 {
			t.Errorf("%s %s: server error %v", tc.method, tc.path, m)
		}
		if code >= 400 && tc.errType != "" {
			e, _ := m["error"].(map[string]any)
			if e == nil || e["type"] != tc.errType {
				t.Errorf("%s %s: error %v, want type %s", tc.method, tc.path, m["error"], tc.errType)
			}
		}
	}
	// the cluster is unharmed
	m := api.must(200, "GET", "/books/_doc/1", "")
	if src, _ := m["_source"].(map[string]any); src["title"] != "dune" {
		t.Fatalf("doc 1 after the drive: %v", m)
	}
}

// if_seq_no / if_primary_term: a stale pair is refused with 409 and
// changes nothing; the current pair succeeds.
func TestHTTPDrive_OptimisticConcurrency(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	api.must(200, "PUT", "/cc", `{"settings":{"shards":1}}`)
	r1 := api.must(201, "PUT", "/cc/_doc/k", `{"v":1}`)
	seq, term := r1["_seq_no"], r1["_primary_term"]
	r2 := api.must(200, "PUT", fmt.Sprintf("/cc/_doc/k?if_seq_no=%v&if_primary_term=%v", seq, term), `{"v":2}`)
	api.must(409, "PUT", fmt.Sprintf("/cc/_doc/k?if_seq_no=%v&if_primary_term=%v", seq, term), `{"v":3}`)
	api.must(409, "DELETE", fmt.Sprintf("/cc/_doc/k?if_seq_no=%v&if_primary_term=%v", seq, term), "")
	api.must(409, "POST", fmt.Sprintf("/cc/_update/k?if_seq_no=%v&if_primary_term=%v", seq, term), `{"doc":{"w":1}}`)
	m := api.must(200, "GET", "/cc/_doc/k", "")
	if src, _ := m["_source"].(map[string]any); src["v"] != float64(2) || src["w"] != nil {
		t.Fatalf("stale conditional writes changed the doc: %v", m)
	}
	api.must(200, "DELETE", fmt.Sprintf("/cc/_doc/k?if_seq_no=%v&if_primary_term=%v", r2["_seq_no"], r2["_primary_term"]), "")
	api.must(404, "GET", "/cc/_doc/k", "")
}

// Random document operations through the HTTP API agree with a model.
func TestHTTPDrive_RandomOpsMatchModel(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	api := newAPI(t, c)
	api.must(200, "PUT", "/rnd", `{"settings":{"shards":4}}`)
	rng := rand.New(rand.NewSource(7))
	model := map[string]map[string]any{}
	ids := []string{"a", "b", "c", "d", "é/x", "with space", "q?x"}
	n := 300
	if testing.Short() {
		n = 120
	}
	for i := 0; i < n; i++ {
		id := ids[rng.Intn(len(ids))]
		p := "/rnd/_doc/" + url.PathEscape(id)
		_, exists := model[id]
		v := rng.Intn(1000)
		switch rng.Intn(6) {
		case 0, 1: // index
			want := 201
			if exists {
				want = 200
			}
			api.must(want, "PUT", p, fmt.Sprintf(`{"v":%d,"id":%q}`, v, id))
			model[id] = map[string]any{"v": float64(v), "id": id}
		case 2: // create
			want := 201
			if exists {
				want = 409
			}
			api.must(want, "PUT", "/rnd/_create/"+url.PathEscape(id), fmt.Sprintf(`{"v":%d,"id":%q}`, v, id))
			if !exists {
				model[id] = map[string]any{"v": float64(v), "id": id}
			}
		case 3: // partial update, sometimes upsert
			upsert := rng.Intn(2) == 0
			want := 200
			if !exists {
				want = 404
				if upsert {
					want = 201
				}
			}
			api.must(want, "POST", "/rnd/_update/"+url.PathEscape(id), fmt.Sprintf(`{"doc":{"u":%d},"doc_as_upsert":%v}`, v, upsert))
			if exists {
				model[id]["u"] = float64(v)
			} else if upsert {
				model[id] = map[string]any{"u": float64(v)}
			}
		case 4: // delete
			want := 200
			if !exists {
				want = 404
			}
			api.must(want, "DELETE", p, "")
			delete(model, id)
		case 5: // get
			code, m := api.do("GET", p, "")
			if exists != (code == 200) {
				t.Fatalf("op %d: GET %s: %d, model has it: %v", i, id, code, exists)
			}
			if exists {
				got, _ := json.Marshal(m["_source"])
				want, _ := json.Marshal(model[id])
				if string(got) != string(want) {
					t.Fatalf("op %d: %s = %s, model %s", i, id, got, want)
				}
			}
		}
	}
	m := api.must(200, "GET", "/rnd/_search?q=*&size=100", "")
	hits, _ := m["hits"].(map[string]any)
	var got []string
	for _, h := range hits["hits"].([]any) {
		got = append(got, h.(map[string]any)["_id"].(string))
	}
	var want []string
	for id := range model {
		want = append(want, id)
	}
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("search ids %v, model %v", got, want)
	}
}
