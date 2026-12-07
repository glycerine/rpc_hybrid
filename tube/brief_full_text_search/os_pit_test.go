package brief

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"
)

// OpenSearch's point-in-time API (OPENSEARCH_DASH_SPEC §4.6). Shapes and
// error texts were pinned against a real OpenSearch 3.10.1.

func osPitFixture(t *testing.T) *esClient {
	e := newOS(t)
	e.must(200, "PUT", "/p", `{"settings":{"number_of_shards":2},"mappings":{"properties":{"n":{"type":"long"},"s":{"type":"keyword"}}}}`)
	var nd strings.Builder
	for i := 1; i <= 5; i++ {
		fmt.Fprintf(&nd, "{\"index\":{\"_id\":\"%d\"}}\n{\"n\":%d,\"s\":\"v%d\"}\n", i, i, i)
	}
	e.must(200, "POST", "/p/_bulk?refresh=true", nd.String())
	return e
}

func TestOS_PitCreate(t *testing.T) {
	e := osPitFixture(t)
	// keep_alive is required
	er := e.mustErr(400, "action_request_validation_exception", "POST", "/p/_search/point_in_time", "")
	if er["reason"] != "Validation Failed: 1: keep alive not specified;" {
		t.Fatalf("reason %v", er["reason"])
	}
	before := time.Now().UnixMilli()
	r := e.do("POST", "/p/_search/point_in_time?keep_alive=1m", "")
	if r.status != 200 {
		t.Fatalf("create: %d %s", r.status, r.raw)
	}
	// {"pit_id":"...","_shards":{...},"creation_time":<ms>}, in that order
	if !bytes.HasPrefix(r.raw, []byte(`{"pit_id":"`)) || !bytes.Contains(r.raw, []byte(`},"creation_time":`)) {
		t.Fatalf("create order: %s", r.raw)
	}
	jsonEq(t, r.body["_shards"], `{"total":2,"successful":2,"skipped":0,"failed":0}`)
	ct, _ := r.body["creation_time"].(float64)
	if int64(ct) < before || int64(ct) > time.Now().UnixMilli() {
		t.Fatalf("creation_time %v", r.body["creation_time"])
	}
	if len(r.body) != 3 {
		t.Fatalf("create keys: %s", r.raw)
	}
	// a missing index
	e.mustErr(404, "index_not_found_exception", "POST", "/nope/_search/point_in_time?keep_alive=1m", "")
}

func TestOS_PitSearchListDelete(t *testing.T) {
	e := osPitFixture(t)
	b1 := e.must(200, "POST", "/p/_search/point_in_time?keep_alive=2m", "")
	p1 := b1["pit_id"].(string)
	p2 := e.must(200, "POST", "/p/_search/point_in_time?keep_alive=1m", "")["pit_id"].(string)

	// a write after the PIT is not seen through it
	e.must(201, "PUT", "/p/_doc/6?refresh=true", `{"n":6,"s":"v6"}`)
	r := e.do("POST", "/_search", fmt.Sprintf(`{"size":2,"pit":{"id":%q,"keep_alive":"1m"},"sort":[{"n":"asc"}]}`, p1))
	if r.status != 200 {
		t.Fatalf("pit search %d %s", r.status, r.raw)
	}
	// pit_id leads the response
	if !bytes.HasPrefix(r.raw, []byte(`{"pit_id":"`+p1+`","took":`)) {
		t.Fatalf("pit search order: %s", r.raw)
	}
	if get(r.body, "hits.total.value") != float64(5) || get(r.body, "hits.hits.0._id") != "1" || get(r.body, "hits.hits.1._id") != "2" {
		t.Fatalf("pit search: %s", r.raw)
	}
	// _shard_doc works with a PIT
	b := e.must(200, "POST", "/_search", fmt.Sprintf(`{"size":10,"pit":{"id":%q},"sort":["_shard_doc"]}`, p1))
	if len(get(b, "hits.hits").([]any)) != 5 {
		t.Fatalf("shard_doc: %v", b)
	}
	// path indices with a PIT; _shard_doc without one
	er := e.mustErr(400, "action_request_validation_exception", "POST", "/p/_search", fmt.Sprintf(`{"size":2,"pit":{"id":%q}}`, p1))
	if er["reason"] != "Validation Failed: 1: [indices] cannot be used with point in time;" {
		t.Fatalf("reason %v", er["reason"])
	}
	for _, s := range []string{`["_shard_doc"]`, `[{"_shard_doc":"desc"}]`} {
		er = e.mustErr(400, "action_request_validation_exception", "POST", "/p/_search", `{"sort":`+s+`}`)
		if er["reason"] != "Validation Failed: 1: _shard_doc is only supported with point-in-time (PIT). Add a PIT or remove _shard_doc.;" {
			t.Fatalf("reason %v", er["reason"])
		}
	}

	// list: {"pits":[{"pit_id","creation_time","keep_alive"}]}
	lr := e.do("GET", "/_search/point_in_time/_all", "")
	if lr.status != 200 || !bytes.HasPrefix(lr.raw, []byte(`{"pits":[{"pit_id":"`)) {
		t.Fatalf("list: %d %s", lr.status, lr.raw)
	}
	pits := lr.body["pits"].([]any)
	if len(pits) != 2 {
		t.Fatalf("list: %s", lr.raw)
	}
	byID := map[string]map[string]any{}
	for _, p := range pits {
		m := p.(map[string]any)
		if len(m) != 3 {
			t.Fatalf("list entry %v", m)
		}
		byID[m["pit_id"].(string)] = m
	}
	if byID[p1] == nil || byID[p2] == nil {
		t.Fatalf("list misses a pit: %s", lr.raw)
	}
	// keep_alive is the creation keep-alive, in ms, even after a search
	// with another keep_alive (as OpenSearch reports it)
	if byID[p1]["keep_alive"] != float64(120000) || byID[p2]["keep_alive"] != float64(60000) {
		t.Fatalf("keep_alive: %s", lr.raw)
	}
	if byID[p1]["creation_time"] != b1["creation_time"] {
		t.Fatalf("creation_time %v vs %v", byID[p1]["creation_time"], b1["creation_time"])
	}

	// delete with an array; the response is {"pits":[{"successful","pit_id"}]}
	dr := e.do("DELETE", "/_search/point_in_time", fmt.Sprintf(`{"pit_id":[%q]}`, p1))
	if dr.status != 200 || string(bytes.TrimSpace(dr.raw)) != `{"pits":[{"successful":true,"pit_id":"`+p1+`"}]}` {
		t.Fatalf("delete: %d %s", dr.status, dr.raw)
	}
	e.mustErr(404, "search_context_missing_exception", "POST", "/_search", fmt.Sprintf(`{"pit":{"id":%q}}`, p1))
	// deleting it again (a string this time) still reports success, as
	// OpenSearch 3.10.1 does
	jsonEq(t, e.must(200, "DELETE", "/_search/point_in_time", fmt.Sprintf(`{"pit_id":%q}`, p1)),
		fmt.Sprintf(`{"pits":[{"successful":true,"pit_id":%q}]}`, p1))
	// bad requests
	for _, body := range []string{"", `{}`, `{"pit_id":[]}`} {
		er = e.mustErr(400, "action_request_validation_exception", "DELETE", "/_search/point_in_time", body)
		if er["reason"] != "Validation Failed: 1: no pit ids specified;" {
			t.Fatalf("%q: reason %v", body, er["reason"])
		}
	}
	er = e.mustErr(400, "illegal_argument_exception", "DELETE", "/_search/point_in_time", `{"pit_id":["x"],"foo":1}`)
	if er["reason"] != "Unknown parameter [foo] in request body or parameter is of the wrong type[VALUE_NUMBER] " {
		t.Fatalf("reason %v", er["reason"])
	}
	er = e.mustErr(400, "illegal_argument_exception", "DELETE", "/_search/point_in_time", `{"pit_id":["bogus"]}`)
	if er["reason"] != "invalid id: [bogus]" {
		t.Fatalf("reason %v", er["reason"])
	}

	// the list now has p2 only
	pits = e.must(200, "GET", "/_search/point_in_time/_all", "")["pits"].([]any)
	if len(pits) != 1 || get(pits[0], "pit_id") != p2 {
		t.Fatalf("list after delete: %v", pits)
	}
	// delete _all
	jsonEq(t, e.must(200, "DELETE", "/_search/point_in_time/_all", ""), fmt.Sprintf(`{"pits":[{"successful":true,"pit_id":%q}]}`, p2))
	e.mustErr(404, "search_context_missing_exception", "POST", "/_search", fmt.Sprintf(`{"pit":{"id":%q}}`, p2))
	jsonEq(t, e.must(200, "GET", "/_search/point_in_time/_all", ""), `{"pits":[]}`)
	jsonEq(t, e.must(200, "DELETE", "/_search/point_in_time/_all", ""), `{"pits":[]}`)
}

// An ES _pit is listed and closed by OpenSearch's API too, and an
// OpenSearch PIT by ES's.
func TestOS_PitInteropWithESPit(t *testing.T) {
	e := osPitFixture(t)
	id := e.must(200, "POST", "/p/_pit?keep_alive=1m", "")["id"].(string)
	pits := e.must(200, "GET", "/_search/point_in_time/_all", "")["pits"].([]any)
	if len(pits) != 1 || get(pits[0], "pit_id") != id {
		t.Fatalf("list: %v", pits)
	}
	b := e.must(200, "DELETE", "/_pit", fmt.Sprintf(`{"id":%q}`, id))
	if b["succeeded"] != true {
		t.Fatalf("close: %v", b)
	}
	jsonEq(t, e.must(200, "GET", "/_search/point_in_time/_all", ""), `{"pits":[]}`)
	p := e.must(200, "POST", "/p/_search/point_in_time?keep_alive=1m", "")["pit_id"].(string)
	b = e.must(200, "DELETE", "/_pit", fmt.Sprintf(`{"id":%q}`, p))
	if b["succeeded"] != true || b["num_freed"] != float64(2) {
		t.Fatalf("close: %v", b)
	}
}

// A PIT past its keep-alive drops out of the list.
func TestOS_PitExpires(t *testing.T) {
	e := osPitFixture(t)
	e.must(200, "POST", "/p/_search/point_in_time?keep_alive=300ms", "")
	if n := len(e.must(200, "GET", "/_search/point_in_time/_all", "")["pits"].([]any)); n != 1 {
		t.Fatalf("list %d", n)
	}
	time.Sleep(500 * time.Millisecond)
	jsonEq(t, e.must(200, "GET", "/_search/point_in_time/_all", ""), `{"pits":[]}`)
}
