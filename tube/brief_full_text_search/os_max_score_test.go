package brief

import "testing"

// TestOS_MaxScoreOverAllHits: max_score is the best score of every hit,
// not of the page, as in OpenSearch 3.10.1: from 1 size 1 shows doc 2 with
// doc 1's max_score, and a page past the end still has it.
func TestOS_MaxScoreOverAllHits(t *testing.T) {
	e := newOS(t)
	e.must(200, "POST", "/msx/_bulk?refresh=true", "{\"index\":{\"_id\":\"1\"}}\n{\"t\":\"fox fox fox\"}\n{\"index\":{\"_id\":\"2\"}}\n{\"t\":\"fox dog\"}\n{\"index\":{\"_id\":\"3\"}}\n{\"t\":\"fox a b c d e\"}\n")
	top := e.must(200, "POST", "/msx/_search", `{"size":1,"query":{"match":{"t":"fox"}}}`)
	best := get(top, "hits.max_score")
	if best == nil || get(top, "hits.hits.0._id") != "1" {
		t.Fatalf("%v", top)
	}
	for _, body := range []string{
		`{"from":1,"size":1,"query":{"match":{"t":"fox"}}}`,
		`{"from":5,"size":1,"query":{"match":{"t":"fox"}}}`,
		`{"from":1,"size":1,"sort":["_id"],"track_scores":true,"query":{"match":{"t":"fox"}}}`,
	} {
		r := e.must(200, "POST", "/msx/_search", body)
		if get(r, "hits.max_score") != best {
			t.Errorf("%s: max_score %v, want %v", body, get(r, "hits.max_score"), best)
		}
	}
	r := e.must(200, "POST", "/msx/_search", `{"query":{"match":{"t":"nothing"}}}`)
	if get(r, "hits.max_score") != nil {
		t.Errorf("no hits: max_score %v", get(r, "hits.max_score"))
	}
}
