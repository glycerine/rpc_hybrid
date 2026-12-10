package brief

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// An HTTP client sends its request again when it did not get the answer:
// the connection broke, it timed out, the node it spoke to died. To
// Brief each arrival was a new request. With an Idempotency-Key header
// the arrivals are one request: its writes are applied once, whichever
// node each arrival reaches, and every arrival is answered for that one
// application (idempotency.go, DETAILED_DESIGN §7.3d).

// idemCluster is a three-node cluster and its ES API, one handler a
// node, as a client that may speak to any node sees it.
type idemCluster struct {
	t  *testing.T
	c  *testCluster
	mu sync.Mutex
	hs map[NodeID]http.Handler
}

func newIdemCluster(t *testing.T, cfg ESConfig) *idemCluster {
	t.Helper()
	x := &idemCluster{t: t, c: newTestCluster(t, "a", "b", "c"), hs: map[NodeID]http.Handler{}}
	for _, id := range []NodeID{"a", "b", "c"} {
		x.hs[id] = NewESHandler(x.c.node(id), cfg)
	}
	return x
}

// idemAnswer is an answer of the API: its status and its JSON body.
type idemAnswer struct {
	Status int
	M      map[string]any
	Body   string
}

func (r idemAnswer) str(path string) string { s, _ := obsGet(r.M, path).(string); return s }
func (r idemAnswer) num(path string) int    { return num(obsGet(r.M, path)) }

// do sends a request to node, with the key if it is not "".
func (x *idemCluster) do(node NodeID, method, path, key, body string) idemAnswer {
	x.t.Helper()
	ctx, cancel := ctx5()
	defer cancel()
	return x.doCtx(ctx, node, method, path, key, body)
}

func (x *idemCluster) doCtx(ctx context.Context, node NodeID, method, path, key, body string) idemAnswer {
	x.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	if strings.HasSuffix(strings.SplitN(path, "?", 2)[0], "_bulk") {
		req.Header.Set("Content-Type", "application/x-ndjson")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	w := httptest.NewRecorder()
	x.mu.Lock()
	h := x.hs[node]
	x.mu.Unlock()
	h.ServeHTTP(w, req)
	r := idemAnswer{Status: w.Code, Body: w.Body.String()}
	json.Unmarshal(w.Body.Bytes(), &r.M)
	return r
}

// count is the number of documents in index.
func (x *idemCluster) count(index string) int {
	x.t.Helper()
	if r := x.do("a", "POST", "/"+index+"/_refresh", "", ""); r.Status != 200 {
		x.t.Fatalf("refresh: %d %s", r.Status, r.Body)
	}
	r := x.do("a", "GET", "/"+index+"/_count", "", "")
	if r.Status != 200 {
		x.t.Fatalf("count: %d %s", r.Status, r.Body)
	}
	return r.num("count")
}

// field is a field of document id's source.
func (x *idemCluster) field(index, id, name string) any {
	x.t.Helper()
	r := x.do("a", "GET", "/"+index+"/_doc/"+id, "", "")
	if r.Status != 200 {
		x.t.Fatalf("get %s: %d %s", id, r.Status, r.Body)
	}
	return obsGet(r.M, "_source."+name)
}

// sameWrite: two answers for one write of a document.
func sameWrite(t *testing.T, what string, first, again idemAnswer) {
	t.Helper()
	for _, f := range []string{"_id", "result"} {
		if first.str(f) != again.str(f) {
			t.Fatalf("%s: %s was %q and is %q sent again: %s", what, f, first.str(f), again.str(f), again.Body)
		}
	}
	for _, f := range []string{"_seq_no", "_version", "_primary_term"} {
		if first.num(f) != again.num(f) {
			t.Fatalf("%s: %s was %d and is %d sent again: %s", what, f, first.num(f), again.num(f), again.Body)
		}
	}
	if first.Status != again.Status {
		t.Fatalf("%s: status was %d and is %d sent again: %s", what, first.Status, again.Status, again.Body)
	}
}

// Without a key nothing changes: each arrival of an index request with
// no id makes a document.
func TestIdem_WithoutAKeyEachArrivalIsARequest(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	for i := 0; i < 2; i++ {
		if r := x.do("a", "POST", "/t/_doc", "", `{"n":1}`); r.Status != 201 {
			t.Fatalf("%d %s", r.Status, r.Body)
		}
	}
	if n := x.count("t"); n != 2 {
		t.Fatalf("%d documents after two requests without a key; want 2", n)
	}
}

// A document sent with no id gets a new id at each arrival: sent again
// it is in the index twice. With a key it is one document, and the
// second answer is the first.
func TestIdem_IndexWithoutIDSentAgain(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	first := x.do("a", "POST", "/t/_doc", "k-1", `{"n":1}`)
	if first.Status != 201 || first.str("_id") == "" {
		t.Fatalf("%d %s", first.Status, first.Body)
	}
	again := x.do("a", "POST", "/t/_doc", "k-1", `{"n":1}`)
	sameWrite(t, "an index request with no id", first, again)
	// and through a node that never saw the first arrival
	sameWrite(t, "an index request with no id, sent again to another node", first, x.do("b", "POST", "/t/_doc", "k-1", `{"n":1}`))
	if n := x.count("t"); n != 1 {
		t.Fatalf("%d documents after one request sent three times; want 1", n)
	}
	// another key is another request
	if r := x.do("a", "POST", "/t/_doc", "k-2", `{"n":1}`); r.Status != 201 || r.str("_id") == first.str("_id") {
		t.Fatalf("another key: %d %s", r.Status, r.Body)
	}
	if n := x.count("t"); n != 2 {
		t.Fatalf("%d documents after two requests; want 2", n)
	}
}

// A create answers 409 for the document it made itself, a delete 404
// for the one it deleted. With a key each answers again what it did.
func TestIdem_CreateAndDeleteSentAgain(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	first := x.do("a", "PUT", "/t/_create/d", "k-create", `{"n":1}`)
	if first.Status != 201 {
		t.Fatalf("%d %s", first.Status, first.Body)
	}
	sameWrite(t, "a create", first, x.do("c", "PUT", "/t/_create/d", "k-create", `{"n":1}`))
	del := x.do("a", "DELETE", "/t/_doc/d", "k-delete", "")
	if del.Status != 200 || del.str("result") != "deleted" {
		t.Fatalf("%d %s", del.Status, del.Body)
	}
	sameWrite(t, "a delete", del, x.do("b", "DELETE", "/t/_doc/d", "k-delete", ""))
}

// An update by script is applied at each arrival: a counter is counted
// up twice. With a key it is counted once.
func TestIdem_ScriptedUpdateSentAgain(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	if r := x.do("a", "PUT", "/t/_doc/c", "", `{"n":0}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	up := `{"script":{"source":"ctx._source.n += 1"}}`
	first := x.do("a", "POST", "/t/_update/c", "k-up", up)
	if first.Status != 200 || first.str("result") != "updated" {
		t.Fatalf("%d %s", first.Status, first.Body)
	}
	again := x.do("b", "POST", "/t/_update/c", "k-up", up)
	if n := num(x.field("t", "c", "n")); n != 1 {
		t.Fatalf("the counter is %d after one update sent twice; want 1", n)
	}
	sameWrite(t, "an update by script", first, again)
}

// The first arrival's write is applied; another client then replaces
// the document and is told so. The request arrives again and must not
// put its value back over the later write.
func TestIdem_LateArrivalDoesNotUndoALaterWrite(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	first := x.do("a", "PUT", "/t/_doc/d", "k-late", `{"v":1}`)
	if first.Status != 201 {
		t.Fatalf("%d %s", first.Status, first.Body)
	}
	if r := x.do("b", "PUT", "/t/_doc/d", "", `{"v":2}`); r.Status != 200 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	again := x.do("c", "PUT", "/t/_doc/d", "k-late", `{"v":1}`)
	if v := num(x.field("t", "d", "v")); v != 2 {
		t.Fatalf("the document is v=%d: the request, arriving again, was applied over a later write", v)
	}
	sameWrite(t, "an index request arriving after a later write", first, again)
}

// A bulk request sent again: each of its items is applied once, and
// answered as it was.
func TestIdem_BulkSentAgain(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	for _, id := range []string{"gone", "ctr"} {
		if r := x.do("a", "PUT", "/t/_doc/"+id, "", `{"n":0}`); r.Status != 201 {
			t.Fatalf("%d %s", r.Status, r.Body)
		}
	}
	body := strings.Join([]string{
		`{"index":{}}`, `{"n":1}`,
		`{"index":{}}`, `{"n":2}`,
		`{"create":{"_id":"made"}}`, `{"n":3}`,
		`{"delete":{"_id":"gone"}}`,
		`{"update":{"_id":"ctr"}}`, `{"script":{"source":"ctx._source.n += 1"}}`,
		`{"index":{"_index":"u"}}`, `{"n":4}`,
		`{"delete":{"_id":"never"}}`,
	}, "\n") + "\n"
	first := x.do("a", "POST", "/t/_bulk", "k-bulk", body)
	if first.Status != 200 {
		t.Fatalf("%d %s", first.Status, first.Body)
	}
	again := x.do("b", "POST", "/t/_bulk", "k-bulk", body)
	if again.Status != 200 {
		t.Fatalf("%d %s", again.Status, again.Body)
	}
	items := func(r idemAnswer) []string {
		var out []string
		for _, it := range asList(r.M["items"]) {
			for op, v := range it.(map[string]any) {
				m := v.(map[string]any)
				out = append(out, fmt.Sprintf("%s %v %v status=%v seq=%v version=%v", op, m["_id"], m["result"], m["status"], m["_seq_no"], m["_version"]))
			}
		}
		return out
	}
	a, b := items(first), items(again)
	if len(a) != 7 || strings.Join(a, "\n") != strings.Join(b, "\n") {
		t.Fatalf("a bulk request sent again was answered otherwise.\nfirst:\n%s\nagain:\n%s", strings.Join(a, "\n"), strings.Join(b, "\n"))
	}
	if n := x.count("t"); n != 4 { // ctr, made, and the two with no id
		t.Fatalf("%d documents in t; want 4", n)
	}
	if n := x.count("u"); n != 1 {
		t.Fatalf("%d documents in u; want 1", n)
	}
	if n := num(x.field("t", "ctr", "n")); n != 1 {
		t.Fatalf("the counter is %d after one bulk request sent twice; want 1", n)
	}
}

// The same key with another request is a client's mistake, and is
// refused: neither request's answer is the other's.
func TestIdem_KeyOfAnotherRequestIsRefused(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	if r := x.do("a", "POST", "/t/_doc", "k-same", `{"n":1}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	for _, other := range []struct{ method, path, body string }{
		{"POST", "/t/_doc", `{"n":2}`},
		{"POST", "/u/_doc", `{"n":1}`},
		{"PUT", "/t/_doc/x", `{"n":1}`},
	} {
		r := x.do("b", other.method, other.path, "k-same", other.body)
		if r.Status != 422 {
			t.Fatalf("%s %s %s with the key of another request: %d %s; want 422", other.method, other.path, other.body, r.Status, r.Body)
		}
	}
	if n := x.count("t"); n != 1 {
		t.Fatalf("%d documents; want 1", n)
	}
}

// The writes of a request by query are not those its body names: they
// depend on what the query finds at each arrival. A key cannot make
// such a request one, and it is refused rather than ignored.
func TestIdem_KeyOnARequestByQueryIsRefused(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	if r := x.do("a", "PUT", "/t/_doc/d", "", `{"n":1}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	for _, p := range []struct{ path, body string }{
		{"/t/_delete_by_query", `{"query":{"match_all":{}}}`},
		{"/t/_update_by_query", `{"query":{"match_all":{}}}`},
		{"/_reindex", `{"source":{"index":"t"},"dest":{"index":"t2"}}`},
	} {
		if r := x.do("a", "POST", p.path, "k-q", p.body); r.Status != 400 || !strings.Contains(r.Body, "Idempotency-Key") {
			t.Fatalf("%s with a key: %d %s; want 400 naming the header", p.path, r.Status, r.Body)
		}
	}
	if n := x.count("t"); n != 1 {
		t.Fatalf("%d documents: a request by query that was refused deleted some", n)
	}
}

// The client gives up on the first arrival while the node is at work on
// it (its context ends as the answer to the node's n-th write call to
// another node arrives), and sends the request again to another node.
// However far the first arrival got, there is one document, and the
// second arrival answers for it.
func TestIdem_FirstArrivalCutOffAnywhere(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	if r := x.do("a", "PUT", "/t/_doc/warm", "", `{"n":0}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	k := ShardKey{"t", 0}
	p, err := primaryOf(x.c.any().curView(), k)
	if err != nil {
		t.Fatal(err)
	}
	var co, other NodeID
	for _, id := range []NodeID{"a", "b", "c"} {
		if id != p {
			co, other = other, id
		}
	}
	if co == "" {
		co = p
	}
	for cut := int32(1); cut <= 4; cut++ {
		key := fmt.Sprintf("k-cut-%d", cut)
		body := fmt.Sprintf(`{"cut":%d}`, cut)
		before := x.count("t")
		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int32
		x.c.net.SetAfterCall(func(from, to NodeID, method string) bool {
			if from == other && method == "write" && calls.Add(1) == cut {
				cancel()
				return true // and its answer is lost
			}
			return false
		})
		first := x.doCtx(ctx, other, "POST", "/t/_doc", key, body)
		cancel()
		x.c.net.SetAfterCall(nil)
		t.Logf("cut at write call %d of the first arrival, which answered %d after %d write calls", cut, first.Status, calls.Load())
		again := x.do(co, "POST", "/t/_doc", key, body)
		if again.Status != 201 || again.str("result") != "created" {
			t.Fatalf("cut at write call %d (the first arrival answered %d): sent again, %d %s", cut, first.Status, again.Status, again.Body)
		}
		if first.Status == 201 {
			sameWrite(t, fmt.Sprintf("cut at write call %d, which was not reached", cut), first, again)
		}
		sameWrite(t, "a third arrival", again, x.do(p, "POST", "/t/_doc", key, body))
		if n := x.count("t"); n != before+1 {
			t.Fatalf("cut at write call %d: %d documents more after one request sent three times; want 1", cut, n-before)
		}
	}
}

// The arrivals of one request reach three nodes at the same time.
func TestIdem_ArrivalsAtTheSameTime(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	if r := x.do("a", "PUT", "/t/_doc/warm", "", `{"n":0}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	for round := 0; round < 5; round++ {
		key := fmt.Sprintf("k-same-time-%d", round)
		answers := make([]idemAnswer, 9)
		var wg sync.WaitGroup
		for i := range answers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				answers[i] = x.do([]NodeID{"a", "b", "c"}[i%3], "POST", "/t/_doc", key, `{"n":1}`)
			}()
		}
		wg.Wait()
		for i, r := range answers {
			if r.Status != 201 {
				t.Fatalf("arrival %d: %d %s", i, r.Status, r.Body)
			}
			sameWrite(t, fmt.Sprintf("arrival %d of nine at the same time", i), answers[0], r)
		}
		if n := x.count("t"); n != round+2 {
			t.Fatalf("round %d: %d documents; want %d", round, n, round+2)
		}
	}
}
