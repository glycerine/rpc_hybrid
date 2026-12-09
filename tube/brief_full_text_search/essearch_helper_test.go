package brief

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

	"github.com/glycerine/bleve/v2"
	"github.com/glycerine/bleve/v2/search/query"
)

// esReply is an ES search reply, read for tests.
type esReply struct {
	Status int
	Total  int      // hits.total.value
	IDs    []string // the hits' ids, in order
	Hits   []map[string]any
	Raw    map[string]any
	Body   string
}

// esSearchOn runs an ES _search on node n, in process (no network, so it
// runs in a synctest bubble too): body is the request body. A reply other
// than 200 is an error carrying it.
func esSearchOn(ctx context.Context, n *Node, index, body string) (*esReply, error) {
	req := httptest.NewRequest("POST", "/"+index+"/_search?track_total_hits=true", strings.NewReader(body)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	NewESHandler(n, ESConfig{}).ServeHTTP(w, req)
	r := &esReply{Status: w.Code, Body: w.Body.String()}
	if w.Code != http.StatusOK {
		return r, fmt.Errorf("search %s: %d %s", index, w.Code, r.Body)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &r.Raw); err != nil {
		return r, err
	}
	hits, _ := r.Raw["hits"].(map[string]any)
	if t, ok := hits["total"].(map[string]any); ok {
		r.Total = num(t["value"])
	}
	for _, h := range asList(hits["hits"]) {
		m, _ := h.(map[string]any)
		r.Hits = append(r.Hits, m)
		id, _ := m["_id"].(string)
		r.IDs = append(r.IDs, id)
	}
	return r, nil
}

// search is an ES search of index through any node; a failure fails the
// test.
func (c *testCluster) search(index, body string) *esReply {
	c.t.Helper()
	ctx, cancel := ctx5()
	defer cancel()
	r, err := esSearchOn(ctx, c.any(), index, body)
	if err != nil {
		c.t.Fatal(err)
	}
	return r
}

// shardIndexSearch runs req on the shard's own bleve index: what it holds,
// for tests of the shard (searches are the ES API's).
func shardIndexSearch(t testing.TB, s *Shard, req *bleve.SearchRequest) *bleve.SearchResult {
	t.Helper()
	s.imu.Lock()
	idx := s.idx
	s.imu.Unlock()
	res, err := idx.SearchInContext(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// search lists, by id, the documents of shard s whose text holds any word
// of q, as the ES standard analyzer splits it: "field:word" looks in that
// field, a bare word in every field.
func search(t *testing.T, s *Shard, q string) []string {
	t.Helper()
	s.imu.Lock()
	fs, err := s.idx.Fields()
	s.imu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	var fields []string
	for _, f := range fs {
		if !strings.HasPrefix(f, "_") && !strings.Contains(f, "\x00") {
			fields = append(fields, f)
		}
	}
	var qs []query.Query
	for _, w := range strings.Fields(q) {
		in := fields
		if i := strings.IndexByte(w, ':'); i > 0 {
			in, w = []string{w[:i]}, w[i+1:]
		}
		for _, f := range in {
			m := bleve.NewMatchQuery(w)
			m.SetField(f)
			qs = append(qs, m)
		}
	}
	req := bleve.NewSearchRequest(bleve.NewDisjunctionQuery(qs...))
	req.Size = 1000
	var ids []string
	for _, h := range shardIndexSearch(t, s, req).Hits {
		ids = append(ids, h.ID)
	}
	sort.Strings(ids)
	return ids
}
