package brief

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// requestMark marks a request's context, so a countingCP counts only the
// control-plane calls made on that request's behalf (a node's poll loop
// and controller read the control plane on their own, all the time).
type requestMark struct{}

// countingCP is a ControlPlane that counts the calls made with a marked
// context.
type countingCP struct {
	ControlPlane
	calls atomic.Int64
	last  atomic.Value // string: the last call counted
}

func (c *countingCP) note(ctx context.Context, op, table string) {
	if ctx.Value(requestMark{}) != nil {
		c.calls.Add(1)
		c.last.Store(op + " " + table)
	}
}

func (c *countingCP) Get(ctx context.Context, table, key string) (Versioned, error) {
	c.note(ctx, "Get", table+"/"+key)
	return c.ControlPlane.Get(ctx, table, key)
}

func (c *countingCP) CAS(ctx context.Context, table, key string, oldVersion int64, val []byte) (int64, error) {
	c.note(ctx, "CAS", table+"/"+key)
	return c.ControlPlane.CAS(ctx, table, key, oldVersion, val)
}

func (c *countingCP) Delete(ctx context.Context, table, key string, oldVersion int64) error {
	c.note(ctx, "Delete", table+"/"+key)
	return c.ControlPlane.Delete(ctx, table, key, oldVersion)
}

func (c *countingCP) List(ctx context.Context, table string) ([]Versioned, error) {
	c.note(ctx, "List", table)
	return c.ControlPlane.List(ctx, table)
}

func (c *countingCP) ListPrefix(ctx context.Context, table, prefix string) ([]Versioned, error) {
	c.note(ctx, "ListPrefix", table)
	return c.ControlPlane.ListPrefix(ctx, table, prefix)
}

// serveMarked runs one request through h with a marked context, and
// returns its status, body and the control-plane calls it made.
func serveMarked(t *testing.T, cp *countingCP, h http.Handler, method, path, body string) (int, string, int64) {
	t.Helper()
	before := cp.calls.Load()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(context.WithValue(req.Context(), requestMark{}, true))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code, rec.Body.String(), cp.calls.Load() - before
}

// TestSearch_NoControlPlaneCalls: the control plane is Tube in production,
// its leader possibly on another machine, so a call to it costs a network
// round trip or more. Serving a search or reading a document must not make
// one (a web demo search shows results, and opening one reads its
// document): every search read the whole placement view, the aliases and the data
// streams from it, 8 round trips in a row, and with a remote Tube leader
// the web demo's searches took ten times as long. What they need is in the
// node's view, which its poll loop keeps current.
func TestSearch_NoControlPlaneCalls(t *testing.T) {
	cp := &countingCP{ControlPlane: NewMemControlPlane()}
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, CP: cp})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := lc.LoadDocs(ctx, "docs", 2, SampleDocs()); err != nil {
		t.Fatal(err)
	}
	h := NewHTTPHandlerES(lc.Nodes[0], ESConfig{})
	id := SampleDocs()[0].ID
	for _, r := range []struct{ method, path, body string }{
		{"GET", "/docs/_doc/" + id, ""}, // the web demo's document page
		{"HEAD", "/docs/_doc/" + id, ""},
		{"GET", "/docs/_source/" + id, ""},
		{"POST", "/_mget", `{"docs":[{"_index":"docs","_id":"` + id + `"}]}`},
		{"GET", "/docs/_search?q=design", ""},
		{"POST", "/docs/_search", `{"query":{"match":{"body":"flush worker"}},"size":10}`},
		{"GET", "/_search?q=raft", ""},
		{"POST", "/docs/_count", `{"query":{"match_all":{}}}`},
	} {
		code, body, calls := serveMarked(t, cp, h, r.method, r.path, r.body)
		if code != 200 {
			t.Fatalf("%s %s: %d %s", r.method, r.path, code, body)
		}
		if calls != 0 {
			t.Errorf("%s %s made %d control-plane calls (the last: %v); want none", r.method, r.path, calls, cp.last.Load())
		}
	}
}

// TestSearch_SeesNewAliasAtOnce: searches resolve names with the node's
// view, not a read of the control plane, and an alias change must not
// leave them behind. The node that adds or removes an alias reloads its
// view as it does: its next search uses the change, with no control-plane
// call. Another node finds it at once too (resolving again from the
// control plane when its view does not have the name yet), and has it in
// its view within a poll.
func TestSearch_SeesNewAliasAtOnce(t *testing.T) {
	cp := &countingCP{ControlPlane: NewMemControlPlane()}
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 2, CP: cp})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := lc.LoadDocs(ctx, "docs", 2, SampleDocs()); err != nil {
		t.Fatal(err)
	}
	h0 := NewHTTPHandlerES(lc.Nodes[0], ESConfig{})
	h1 := NewHTTPHandlerES(lc.Nodes[1], ESConfig{})
	search := func(h http.Handler, name string) (int, string, int64) {
		return serveMarked(t, cp, h, "GET", "/"+name+"/_search?q=design", "")
	}
	alias := func(op, name string) {
		t.Helper()
		code, body, _ := serveMarked(t, cp, h0, "POST", "/_aliases", `{"actions":[{"`+op+`":{"index":"docs","alias":"`+name+`"}}]}`)
		if code != 200 {
			t.Fatalf("%s alias %s: %d %s", op, name, code, body)
		}
	}
	for _, a := range []string{"a1", "a2"} {
		alias("add", a)
		code, body, calls := search(h0, a)
		if code != 200 || !strings.Contains(body, `"_index":"docs"`) {
			t.Fatalf("search %s on the node that added it: %d %s", a, code, body)
		}
		if calls != 0 {
			t.Fatalf("search %s on the node that added it made %d control-plane calls: its view should have it", a, calls)
		}
		if code, body, _ := search(h1, a); code != 200 || !strings.Contains(body, `"_index":"docs"`) {
			t.Fatalf("search %s on another node at once: %d %s", a, code, body)
		}
		if code, body, _ := serveMarked(t, cp, h1, "GET", "/"+a+"/_doc/"+SampleDocs()[0].ID, ""); code != 200 {
			t.Fatalf("read a document through %s on another node at once: %d %s", a, code, body)
		}
		// a write through it lands in docs (not in a new index named
		// for the alias, auto-created by a node that did not know it)
		code, body, _ = serveMarked(t, cp, h1, "PUT", "/"+a+"/_doc/via-"+a, `{"title":"t","body":"b"}`)
		if code/100 != 2 || !strings.Contains(body, `"_index":"docs"`) {
			t.Fatalf("write through %s on another node at once: %d %s", a, code, body)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			code, body, calls := search(h1, a)
			if code != 200 {
				t.Fatalf("search %s on another node: %d %s", a, code, body)
			}
			if calls == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("another node's view never got alias %s", a)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	alias("remove", "a1")
	if code, body, _ := search(h0, "a1"); code != 404 {
		t.Fatalf("search a removed alias on the node that removed it: %d %s; want 404", code, body)
	}
	if code, body, calls := search(h0, "a2"); code != 200 || calls != 0 {
		t.Fatalf("search the alias left: %d, %d control-plane calls; %s", code, calls, body)
	}
}

// TestWrite_NoControlPlaneCalls: a document write needs the index's
// definition (its write target, mappings, block) and takes it from the
// node's view, as reads do: every index or bulk request read the whole
// placement view, the aliases and the data streams from the control plane
// (Tube), 8 round trips before its first document. A write that adds a
// field to the mapping does write the catalog; these add none.
func TestWrite_NoControlPlaneCalls(t *testing.T) {
	cp := &countingCP{ControlPlane: NewMemControlPlane()}
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, CP: cp})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := lc.LoadDocs(ctx, "docs", 2, SampleDocs()); err != nil {
		t.Fatal(err)
	}
	h := NewHTTPHandlerES(lc.Nodes[0], ESConfig{})
	doc := `{"title":"t","body":"b","url":"u","file":"f"}`
	// the first ES write maps the fields (a catalog write, as it should be)
	if code, body, _ := serveMarked(t, cp, h, "PUT", "/docs/_doc/w0", doc); code/100 != 2 {
		t.Fatalf("warm-up write: %d %s", code, body)
	}
	for _, r := range []struct{ method, path, body string }{
		{"PUT", "/docs/_doc/w1", doc},
		{"POST", "/docs/_doc", doc},
		{"PUT", "/docs/_create/w2", doc},
		{"POST", "/_bulk", `{"index":{"_index":"docs","_id":"w3"}}` + "\n" + doc + "\n" + `{"delete":{"_index":"docs","_id":"w0"}}` + "\n"},
		{"POST", "/docs/_update/w1", `{"doc":{"title":"t2"}}`},
		{"DELETE", "/docs/_doc/w2", ""},
	} {
		code, body, calls := serveMarked(t, cp, h, r.method, r.path, r.body)
		if code/100 != 2 {
			t.Fatalf("%s %s: %d %s", r.method, r.path, code, body)
		}
		if calls != 0 {
			t.Errorf("%s %s made %d control-plane calls (the last: %v); want none", r.method, r.path, calls, cp.last.Load())
		}
	}
}

// listTableCP records the tables listed whole.
type listTableCP struct {
	ControlPlane
	mu     sync.Mutex
	listed []string
}

func (c *listTableCP) List(ctx context.Context, table string) ([]Versioned, error) {
	c.mu.Lock()
	c.listed = append(c.listed, table)
	c.mu.Unlock()
	return c.ControlPlane.List(ctx, table)
}

// TestReload_ListsOnlyDataStreams: a node's reload read the whole ES table
// (every template, pipeline, security and dashboards record) to find the
// data streams in it, on every placement change. It lists the
// data_stream/ keys only.
func TestReload_ListsOnlyDataStreams(t *testing.T) {
	ctx := context.Background()
	cp := &listTableCP{ControlPlane: NewMemControlPlane()}
	lc, err := StartLocalCluster(ctx, LocalClusterConfig{Nodes: 1, CP: cp})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	n := lc.Nodes[0]
	if _, err := cp.CAS(ctx, TableES, "data_stream/logs-x", 0, []byte(`{"name":"logs-x","indices":[]}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.CAS(ctx, TableES, "index_template/big", 0, []byte(`{"index_patterns":["big-*"]}`)); err != nil {
		t.Fatal(err)
	}
	cp.mu.Lock()
	cp.listed = nil
	cp.mu.Unlock()
	if err := n.reload(ctx); err != nil {
		t.Fatal(err)
	}
	cp.mu.Lock()
	listed := slices.Clone(cp.listed)
	cp.mu.Unlock()
	if slices.Contains(listed, TableES) {
		t.Fatalf("reload listed the whole %s table (lists: %v)", TableES, listed)
	}
	if n.curView().es.streams["logs-x"] == nil {
		t.Fatal("reload did not load the data stream")
	}
}
