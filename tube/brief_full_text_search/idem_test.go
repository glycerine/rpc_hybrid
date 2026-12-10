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
	"time"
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

// An update that changes nothing answers "noop", and one whose
// if_seq_no no longer holds answers 409. Sent again after it was
// applied, an update is both: its own write made it so. It answers what
// that write did.
func TestIdem_UpdateThatItsFirstArrivalMadeNeedless(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	made := x.do("a", "PUT", "/t/_doc/c", "", `{"n":0}`)
	if made.Status != 201 {
		t.Fatalf("%d %s", made.Status, made.Body)
	}
	// a partial document: merged again it changes nothing
	first := x.do("a", "POST", "/t/_update/c", "k-merge", `{"doc":{"m":1}}`)
	if first.Status != 200 || first.str("result") != "updated" {
		t.Fatalf("%d %s", first.Status, first.Body)
	}
	sameWrite(t, "an update by partial document", first, x.do("b", "POST", "/t/_update/c", "k-merge", `{"doc":{"m":1}}`))
	// with if_seq_no: the update itself moved the document's seq on
	path := fmt.Sprintf("/t/_update/c?if_seq_no=%d&if_primary_term=%d", first.num("_seq_no"), first.num("_primary_term"))
	cond := x.do("a", "POST", path, "k-cond", `{"doc":{"m":2}}`)
	if cond.Status != 200 || cond.str("result") != "updated" {
		t.Fatalf("%d %s", cond.Status, cond.Body)
	}
	sameWrite(t, "an update with if_seq_no", cond, x.do("c", "POST", path, "k-cond", `{"doc":{"m":2}}`))
	// a script that deletes the document: sent again, the document is missing
	gone := x.do("a", "POST", "/t/_update/c", "k-gone", `{"script":{"source":"ctx.op = 'delete'"}}`)
	if gone.Status != 200 || gone.str("result") != "deleted" {
		t.Fatalf("%d %s", gone.Status, gone.Body)
	}
	sameWrite(t, "an update whose script deletes", gone, x.do("b", "POST", "/t/_update/c", "k-gone", `{"script":{"source":"ctx.op = 'delete'"}}`))
	// an update that never changed anything is a noop at every arrival
	if r := x.do("a", "PUT", "/t/_doc/e", "", `{"m":1}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	for _, node := range []NodeID{"a", "b"} {
		if r := x.do(node, "POST", "/t/_update/e", "k-noop", `{"doc":{"m":1}}`); r.Status != 200 || r.str("result") != "noop" {
			t.Fatalf("an update that changes nothing, at %s: %d %s; want noop", node, r.Status, r.Body)
		}
	}
}

// A write that failed for what the index held is not part of what a key
// remembers: a create of a document that exists answers 409 at every
// arrival, and nothing of it is applied later by another arrival's
// luck, more than once.
func TestIdem_WriteThatProducedNothing(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	if r := x.do("a", "PUT", "/t/_doc/d", "", `{"n":0}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	for _, node := range []NodeID{"a", "b"} {
		if r := x.do(node, "PUT", "/t/_create/d", "k-conflict", `{"n":1}`); r.Status != 409 {
			t.Fatalf("a create of a document that exists, at %s: %d %s; want 409", node, r.Status, r.Body)
		}
	}
	// the document is deleted; the create arrives again and is applied, once
	if r := x.do("a", "DELETE", "/t/_doc/d", "", ""); r.Status != 200 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	third := x.do("c", "PUT", "/t/_create/d", "k-conflict", `{"n":1}`)
	if third.Status != 201 {
		t.Fatalf("the create, once its document is gone: %d %s", third.Status, third.Body)
	}
	sameWrite(t, "a create that was applied at its third arrival", third, x.do("a", "PUT", "/t/_create/d", "k-conflict", `{"n":1}`))
}

// A request to an alias goes to the alias's write index. The alias is
// then pointed at another index, and the request arrives again: it is
// the request that wrote to the first index, and is answered for that
// write; it does not write to the second.
func TestIdem_AliasMovedBetweenArrivals(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	for _, ix := range []string{"t1", "t2"} {
		if r := x.do("a", "PUT", "/"+ix, "", `{}`); r.Status != 200 {
			t.Fatalf("%d %s", r.Status, r.Body)
		}
	}
	alias := func(actions string) {
		t.Helper()
		if r := x.do("a", "POST", "/_aliases", "", `{"actions":[`+actions+`]}`); r.Status != 200 {
			t.Fatalf("%d %s", r.Status, r.Body)
		}
	}
	alias(`{"add":{"index":"t1","alias":"w","is_write_index":true}}`)
	first := x.do("a", "POST", "/w/_doc", "k-alias", `{"n":1}`)
	if first.Status != 201 || first.str("_index") != "t1" {
		t.Fatalf("%d %s", first.Status, first.Body)
	}
	alias(`{"remove":{"index":"t1","alias":"w"}},{"add":{"index":"t2","alias":"w","is_write_index":true}}`)
	again := x.do("b", "POST", "/w/_doc", "k-alias", `{"n":1}`)
	sameWrite(t, "a request to an alias that was moved", first, again)
	if again.str("_index") != "t1" {
		t.Fatalf("sent again, the request went to %q; it is the request that wrote to t1", again.str("_index"))
	}
	if n1, n2 := x.count("t1"), x.count("t2"); n1 != 1 || n2 != 0 {
		t.Fatalf("%d documents in t1 and %d in t2; want 1 and 0", n1, n2)
	}
	// a new request to the alias goes where it points now
	if r := x.do("b", "POST", "/w/_doc", "k-alias-2", `{"n":2}`); r.Status != 201 || r.str("_index") != "t2" {
		t.Fatalf("a new request to the alias: %d %s", r.Status, r.Body)
	}
}

// The index a request wrote to is deleted, and made again under its
// name. The request arrives again: its writes were of the first index,
// and it is refused rather than applied to the second.
func TestIdem_IndexReplacedBetweenArrivals(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	if r := x.do("a", "POST", "/t/_doc", "k-replaced", `{"n":1}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	if r := x.do("a", "DELETE", "/t", "", ""); r.Status != 200 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	if r := x.do("a", "PUT", "/t", "", `{}`); r.Status != 200 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	if r := x.do("b", "POST", "/t/_doc", "k-replaced", `{"n":1}`); r.Status != 410 {
		t.Fatalf("a request arriving again after its index was replaced: %d %s; want 410", r.Status, r.Body)
	}
	if n := x.count("t"); n != 0 {
		t.Fatalf("%d documents in the new index; want 0", n)
	}
}

// The arrivals of a request are one request for IdempotencyKeep. A
// later arrival is refused, not applied. After twice that the record is
// deleted and the key is new; even then a document sent with no id is
// not made twice, since its id is of the key.
func TestIdem_KeyKeptForAWhile(t *testing.T) {
	// by a clock of the test's own: a loaded machine can take longer
	// between two arrivals than any time short enough to sleep through
	keep := time.Hour
	var later atomic.Int64
	now := func() time.Time { return time.Now().Add(time.Duration(later.Load())) }
	x := newIdemCluster(t, ESConfig{IdempotencyKeep: keep, idemNow: now})
	if r := x.do("a", "PUT", "/t/_doc/c", "", `{"n":0}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	up := `{"script":{"source":"ctx._source.n += 1"}}`
	first := x.do("a", "POST", "/t/_doc", "k-old", `{"n":1}`)
	if r := x.do("a", "POST", "/t/_update/c", "k-old-up", up); first.Status != 201 || r.Status != 200 {
		t.Fatalf("%d %s, %d %s", first.Status, first.Body, r.Status, r.Body)
	}
	sameWrite(t, "within the time a key is kept", first, x.do("b", "POST", "/t/_doc", "k-old", `{"n":1}`))
	later.Add(int64(keep + time.Second))
	for _, p := range []struct{ path, key, body string }{{"/t/_doc", "k-old", `{"n":1}`}, {"/t/_update/c", "k-old-up", up}} {
		if r := x.do("b", "POST", p.path, p.key, p.body); r.Status != 410 || !strings.Contains(r.Body, "idempotency_key_expired_exception") {
			t.Fatalf("%s arriving after the time its key is kept: %d %s; want 410", p.path, r.Status, r.Body)
		}
	}
	if n := num(x.field("t", "c", "n")); n != 1 {
		t.Fatalf("the counter is %d: an arrival that was too late was applied", n)
	}
	// the records are deleted after twice the time
	later.Add(int64(keep))
	api := x.hs["c"].(*esAPI)
	ctx, cancel := ctx5()
	defer cancel()
	if err := api.idemSweep(ctx); err != nil {
		t.Fatal(err)
	}
	if d, err := api.n.Get(ctx, idemIndex, idemRecID(&esReq{ctx: ctx}, "k-old")); err != nil || d != nil {
		t.Fatalf("the record of a key twice as old as keys are kept: %+v, %v; want deleted", d, err)
	}
	if r := x.do("a", "POST", "/t/_doc", "k-old", `{"n":1}`); r.Status != 409 {
		t.Fatalf("the request with no id, arriving after its record was deleted: %d %s; want 409, its document exists under the id its key gave it", r.Status, r.Body)
	}
	if n := x.count("t"); n != 2 {
		t.Fatalf("%d documents; want 2", n)
	}
	// a record that is not old is not deleted
	fresh := x.do("a", "POST", "/t/_doc", "k-fresh", `{"n":5}`)
	if err := api.idemSweep(ctx); err != nil {
		t.Fatal(err)
	}
	sameWrite(t, "a key whose record a sweep passed over", fresh, x.do("b", "POST", "/t/_doc", "k-fresh", `{"n":5}`))
}

// A key that is no key is refused, and nothing is written.
func TestIdem_BadKey(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	for _, key := range []string{`""`, strings.Repeat("k", idemMaxKey+1), "k\x01", "ключ"} {
		if r := x.do("a", "POST", "/t/_doc", key, `{"n":1}`); r.Status != 400 {
			t.Fatalf("key %q: %d %s; want 400", key, r.Status, r.Body)
		}
	}
	// quoted, as the draft writes it, or bare: one key
	first := x.do("a", "POST", "/t/_doc", `"k-quoted"`, `{"n":1}`)
	if first.Status != 201 {
		t.Fatalf("%d %s", first.Status, first.Body)
	}
	sameWrite(t, "a key sent quoted and then bare", first, x.do("a", "POST", "/t/_doc", "k-quoted", `{"n":1}`))
	if n := x.count("t"); n != 1 {
		t.Fatalf("%d documents; want 1", n)
	}
}

// The request's names are the same on every node, so a shard keeps one
// set of them: the record's client id, the place of each write in the
// request. And a shard that has forgotten them refuses the request's
// writes; it does not take them for new.
func TestIdem_ShardThatForgotRefuses(t *testing.T) {
	x := &idemCluster{t: t, c: newTestCluster(t), hs: map[NodeID]http.Handler{}}
	x.c.tweak = func(cfg *NodeConfig) { cfg.KeepWriterOps = 2 }
	for i, id := range []NodeID{"a", "b", "c"} {
		x.hs[id] = NewESHandler(x.c.add(NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i)}), ESConfig{})
	}
	if r := x.do("a", "PUT", "/t", "", `{"settings":{"number_of_shards":1}}`); r.Status != 200 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	if r := x.do("a", "PUT", "/t/_doc/c", "", `{"n":0}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	up := `{"script":{"source":"ctx._source.n += 1"}}`
	first := x.do("a", "POST", "/t/_update/c", "k-forgot", up)
	if first.Status != 200 {
		t.Fatalf("%d %s", first.Status, first.Body)
	}
	k := ShardKey{"t", 0}
	p, err := primaryOf(x.c.any().curView(), k)
	if err != nil {
		t.Fatal(err)
	}
	sh := x.c.node(p).local(k).sh
	low := sh.Meta().LCP
	eventually(t, "the shard forgot the request's names", func() bool {
		if r := x.do("a", "PUT", "/t/_doc/other", "", `{"n":0}`); r.Status >= 300 {
			t.Fatalf("%d %s", r.Status, r.Body)
		}
		return sh.Meta().ReqLow > low+1
	})
	again := x.do("b", "POST", "/t/_update/c", "k-forgot", up)
	if again.Status != 410 || !strings.Contains(again.Body, "idempotency_key_expired_exception") {
		t.Fatalf("the request arriving after its shard forgot its names: %d %s; want 410", again.Status, again.Body)
	}
	if n := num(x.field("t", "c", "n")); n != 1 {
		t.Fatalf("the counter is %d: a shard that forgot the request's names took its write for new", n)
	}
}

// The first arrival of a request cannot write: the index its delete
// names is not there. The record it leaves names no index and holds no
// token. The index is made, and the request arrives again: this arrival
// adds the index and a token of now to the record before it sends the
// shard anything, and a third arrival is answered for the second's
// write.
func TestIdem_LaterArrivalAddsToTheRecord(t *testing.T) {
	x := newIdemCluster(t, ESConfig{})
	if r := x.do("a", "DELETE", "/v/_doc/d", "k-later", ""); r.Status != 404 {
		t.Fatalf("a delete in an index that is not there: %d %s; want 404", r.Status, r.Body)
	}
	if r := x.do("a", "PUT", "/v/_doc/d", "", `{"n":1}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	second := x.do("b", "DELETE", "/v/_doc/d", "k-later", "")
	if second.Status != 200 || second.str("result") != "deleted" {
		t.Fatalf("the delete, once its index and document are there: %d %s", second.Status, second.Body)
	}
	// the document is put back; the request's third arrival does not delete it again
	if r := x.do("a", "PUT", "/v/_doc/d", "", `{"n":2}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	sameWrite(t, "a delete applied at its second arrival", second, x.do("c", "DELETE", "/v/_doc/d", "k-later", ""))
	if n := x.count("v"); n != 1 {
		t.Fatalf("%d documents; want 1: the third arrival deleted again", n)
	}
	// a bulk request whose items are for two indexes, one of them not yet
	// there for a delete: the same, item by item
	body := `{"index":{"_index":"v","_id":"e"}}` + "\n" + `{"n":1}` + "\n" + `{"delete":{"_index":"v2","_id":"f"}}` + "\n"
	if r := x.do("a", "POST", "/_bulk", "k-later-bulk", body); r.Status != 200 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	if r := x.do("a", "PUT", "/v2/_doc/f", "", `{"n":1}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	for _, node := range []NodeID{"b", "c"} {
		r := x.do(node, "POST", "/_bulk", "k-later-bulk", body)
		if r.Status != 200 || r.M["errors"] != false {
			t.Fatalf("the bulk request at %s: %d %s", node, r.Status, r.Body)
		}
	}
	if n1, n2 := x.count("v"), x.count("v2"); n1 != 2 || n2 != 0 {
		t.Fatalf("%d documents in v and %d in v2; want 2 and 0", n1, n2)
	}
}

// Over a real connection to a running server, as a client sends it.
func TestIdem_OverHTTP(t *testing.T) {
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lc.Close)
	post := func(key, body string) (int, map[string]any) {
		t.Helper()
		req, _ := http.NewRequest("POST", lc.URLs[0]+"/t/_doc", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var m map[string]any
		json.NewDecoder(resp.Body).Decode(&m)
		return resp.StatusCode, m
	}
	s1, first := post("k-http", `{"n":1}`)
	s2, again := post("k-http", `{"n":1}`)
	if s1 != 201 || s2 != 201 || first["_id"] != again["_id"] || first["_seq_no"] != again["_seq_no"] {
		t.Fatalf("one request sent twice over HTTP: %d %v, then %d %v", s1, first, s2, again)
	}
	if s, m := post("k-http", `{"n":2}`); s != 422 {
		t.Fatalf("the key with another body: %d %v; want 422", s, m)
	}
	s3, other := post("", `{"n":1}`)
	if s3 != 201 || other["_id"] == first["_id"] {
		t.Fatalf("a request without a key: %d %v", s3, other)
	}
}

// Two arrivals read the record while it names no index and holds no
// token. The second one adds its token, deletes the document, and is
// answered; the shard then forgets the request, and the document is put
// back. Now the first arrival goes on: the token it fetches is of after
// all that, and a shard that forgot would take a write under it for
// new. It must not get that token into the record: the record is no
// longer as this arrival read it, its write to the record is refused,
// and what it then reads is the second arrival's token, which the shard
// refuses. (tla/BriefRequestIds_KeyNoCAS.cfg is this run, with the
// record written over.)
func TestIdem_TokenIsAddedOnlyToTheRecordAsRead(t *testing.T) {
	x := &idemCluster{t: t, c: newTestCluster(t), hs: map[NodeID]http.Handler{}}
	x.c.tweak = func(cfg *NodeConfig) {
		cfg.KeepWriterOps = 2
		cfg.Timing.TokenFresh = time.Nanosecond // a token is asked for at each need of one
	}
	for i, id := range []NodeID{"a", "b", "c"} {
		x.hs[id] = NewESHandler(x.c.add(NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i)}), ESConfig{})
	}
	const key = "k-two-add"
	// the record, with no index and no token: the index is not there yet
	if r := x.do("a", "DELETE", "/v/_doc/d", key, ""); r.Status != 404 {
		t.Fatalf("a delete in an index that is not there: %d %s; want 404", r.Status, r.Body)
	}
	if r := x.do("a", "PUT", "/v", "", `{"settings":{"number_of_shards":1}}`); r.Status != 200 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	if r := x.do("a", "PUT", "/v/_doc/d", "", `{"n":1}`); r.Status != 201 {
		t.Fatalf("%d %s", r.Status, r.Body)
	}
	// the first arrival comes to a node that reads the record over the
	// network, and the second to another
	ctx, cancel := ctx5()
	defer cancel()
	view := x.c.any().curView()
	recID := idemRecID(&esReq{ctx: ctx}, key)
	recPrim, err := primaryOf(view, ShardKey{idemIndex, ShardOf(recID, view.catalog[idemIndex].Shards)})
	if err != nil {
		t.Fatal(err)
	}
	var first, second NodeID
	for _, id := range []NodeID{"a", "b", "c"} {
		switch {
		case id == recPrim:
		case first == "":
			first = id
		default:
			second = id
		}
	}
	k := ShardKey{"v", 0}
	p, err := primaryOf(view, k)
	if err != nil {
		t.Fatal(err)
	}
	sh := x.c.node(p).local(k).sh
	var armed atomic.Bool
	var between idemAnswer
	armed.Store(true)
	x.c.net.SetAfterCall(func(from, to NodeID, method string) bool {
		if method != "get" || from != first || !armed.CompareAndSwap(true, false) {
			return false
		}
		// the first arrival has read the record; before it goes on:
		between = x.do(second, "DELETE", "/v/_doc/d", key, "")
		low := sh.Meta().LCP
		eventually(t, "the shard forgot the request's names", func() bool {
			if r := x.do(second, "PUT", "/v/_doc/other", "", `{"n":0}`); r.Status >= 300 {
				t.Errorf("%d %s", r.Status, r.Body)
			}
			return sh.Meta().ReqLow > low+1
		})
		if r := x.do(second, "PUT", "/v/_doc/d", "", `{"n":2}`); r.Status != 201 {
			t.Errorf("putting the document back: %d %s", r.Status, r.Body)
		}
		return false
	})
	late := x.do(first, "DELETE", "/v/_doc/d", key, "")
	x.c.net.SetAfterCall(nil)
	if armed.Load() {
		t.Fatal("the first arrival did not read the record over the network: the test did not do what it is for")
	}
	if between.Status != 200 || between.str("result") != "deleted" {
		t.Fatalf("the second arrival: %d %s; want the delete", between.Status, between.Body)
	}
	if late.Status != 410 || !strings.Contains(late.Body, "idempotency_key_expired_exception") {
		t.Fatalf("the first arrival, going on after the shard forgot the request: %d %s; want 410", late.Status, late.Body)
	}
	if n := num(x.field("v", "d", "n")); n != 2 {
		t.Fatalf("the document put back after the request's delete is gone or changed (n = %d): the delete was applied twice", n)
	}
}
