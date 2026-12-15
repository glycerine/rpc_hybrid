package brief

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Shard split, POST|PUT /{index}/_split/{target} (SPLIT_DESIGN.md §7).
// Expected statuses and error strings were pinned against OpenSearch
// 3.10.1 with indices named split-*.

// splitFixture loads n docs into a fresh index of the given shard count;
// every third doc is written with ?routing= (Brief routes by _id).
func splitFixture(e *esClient, index string, shards, n int) map[string]string {
	e.t.Helper()
	e.must(200, "PUT", "/"+index, fmt.Sprintf(`{"settings":{"number_of_shards":%d},"mappings":{"properties":{"tag":{"type":"keyword"},"n":{"type":"long"}}}}`, shards))
	docs := map[string]string{}
	var bulk strings.Builder
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("doc-%03d", i)
		src := fmt.Sprintf(`{"tag":"t%d","n":%d}`, i%5, i)
		docs[id] = src
		if i%3 == 0 {
			e.must(201, "PUT", fmt.Sprintf("/%s/_doc/%s?routing=r%d", index, id, i%7), src)
			continue
		}
		fmt.Fprintf(&bulk, "{\"index\":{\"_index\":%q,\"_id\":%q}}\n%s\n", index, id, src)
	}
	b := e.must(200, "POST", "/_bulk", bulk.String())
	if b["errors"] != false {
		e.t.Fatalf("bulk: %v", b)
	}
	return docs
}

// splitCheck: the target holds exactly docs, each on the child its _id
// routes to, findable by GET (with and without routing) and by search.
func splitCheck(sess *Session, t *testing.T, e *esClient, c *testCluster, src, tgt string, docs map[string]string) {
	t.Helper()
	for id, want := range docs {
		b := e.must(200, "GET", "/"+tgt+"/_doc/"+id, "")
		jsonEq(t, b["_source"], want)
		e.must(200, "GET", "/"+tgt+"/_doc/"+id+"?routing=r1", "")
	}
	if got := get(e.must(200, "GET", "/"+tgt+"/_count", ""), "count"); got != float64(len(docs)) {
		t.Fatalf("%s count %v, want %d", tgt, got, len(docs))
	}
	for i := 0; i < 5; i++ {
		q := fmt.Sprintf(`{"query":{"term":{"tag":"t%d"}}}`, i)
		a := get(e.must(200, "POST", "/"+src+"/_count", q), "count")
		b := get(e.must(200, "POST", "/"+tgt+"/_count", q), "count")
		if a != b {
			t.Fatalf("tag t%d: source %v, target %v", i, a, b)
		}
	}
	// per child: exactly the docs whose _id routes there, nothing else
	v, err := loadView(context.Background(), c.cp)
	if err != nil {
		t.Fatal(err)
	}
	meta := v.catalog[tgt]
	srcMeta := v.catalog[src]
	f := meta.Shards / srcMeta.Shards
	smT, smS := v.maps[tgt], v.maps[src]
	seen := 0
	for s := 0; s < meta.Shards; s++ {
		k := ShardKey{tgt, s}
		if smT.Copysets[s] != smS.Copysets[s/f] {
			t.Fatalf("child %d on copyset %s, parent %d on %s", s, smT.Copysets[s], s/f, smS.Copysets[s/f])
		}
		_, cfg := v.shardCfg(k)
		n := c.node(cfg.Primary)
		if n == nil {
			t.Fatalf("%s: primary %s is not running", k, cfg.Primary)
		}
		lr := n.local(k)
		after := ""
		for {
			ds, more, err := lr.sh.DocPage(sess, after, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range ds {
				if ShardOf(d.ID, meta.Shards) != s {
					t.Fatalf("doc %s on child %d, routes to %d", d.ID, s, ShardOf(d.ID, meta.Shards))
				}
				if _, ok := docs[d.ID]; !ok {
					t.Fatalf("child %d holds unknown doc %s", s, d.ID)
				}
				seen++
			}
			if len(ds) == 0 || !more {
				break
			}
			after = ds[len(ds)-1].ID
		}
	}
	if seen != len(docs) {
		t.Fatalf("children hold %d docs, want %d", seen, len(docs))
	}
}

func TestSplit_RefusedWithoutBlockAndBadRequests(t *testing.T) {
	e := newOS(t)
	splitFixture(e, "split-src", 2, 10)
	body := `{"settings":{"index.number_of_shards":4}}`
	er := e.mustErr(500, "illegal_state_exception", "POST", "/split-src/_split/split-t1", body)
	if er["reason"] != `index split-src must block write operations to resize index. use "index.blocks.write=true"` {
		t.Fatalf("reason %q", er["reason"])
	}
	e.mustErr(404, "index_not_found_exception", "GET", "/split-t1", "")
	e.must(200, "PUT", "/split-src/_settings", `{"index.blocks.write":true}`)
	for _, c := range []struct {
		code       int
		typ, body  string
		reason     string
		path       string
		targetName string
	}{
		{400, "illegal_argument_exception", `{"settings":{"index.number_of_shards":3}}`, "the number of source shards [2] must be a factor of [3]", "", ""},
		{400, "illegal_argument_exception", `{"settings":{"index.number_of_shards":1}}`, "the number of source shards [2] must be less that the number of target shards [1]", "", ""},
		{500, "illegal_state_exception", `{"settings":{"index.number_of_shards":6}}`, "the number of routing shards [65536] must be a multiple of the target shards [6]", "", ""},
		{400, "action_request_validation_exception", ``, "Validation Failed: 1: index.number_of_shards is required for split operations;", "", ""},
		{400, "x_content_parse_exception", `{"settings":{"index.number_of_shards":4},"mappings":{}}`, "[resize_request] unknown field [mappings]", "", ""},
		{400, "resource_already_exists_exception", body, "", "", "split-src"},
		{400, "invalid_index_name_exception", body, "", "", "Split-T"},
		{404, "index_not_found_exception", body, "", "/split-nope/_split/split-t1", ""},
	} {
		path := c.path
		if path == "" {
			name := c.targetName
			if name == "" {
				name = "split-t1"
			}
			path = "/split-src/_split/" + name
		}
		er := e.mustErr(c.code, c.typ, "POST", path, c.body)
		if c.reason != "" && er["reason"] != c.reason {
			t.Fatalf("%s: reason %q, want %q", c.body, er["reason"], c.reason)
		}
	}
	e.mustErr(404, "index_not_found_exception", "GET", "/split-t1", "")
}

func TestSplit_TwoToFour(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	old := setSplitPageBytes(200) // several pages per shard
	t.Cleanup(func() { setSplitPageBytes(old); setSplitSeedHook(nil) })
	e := newOS(t)
	docs := splitFixture(e, "split-src", 2, 120)
	e.must(200, "PUT", "/split-src/_block/write", "")

	// while the children are seeded, the target takes no client write
	var during atomic.Int64
	var once sync.Once
	setSplitSeedHook(func(n *Node, k ShardKey, page int) {
		once.Do(func() {
			during.Store(int64(e.do("PUT", "/split-t/_doc/intruder", `{"tag":"x"}`).status))
		})
	})
	b := e.must(200, "POST", "/split-src/_split/split-t",
		`{"settings":{"index.number_of_shards":4,"index.blocks.write":null},"aliases":{"split-al":{},"split-w":{"is_write_index":true}}}`)
	jsonEq(t, b, `{"acknowledged":true,"shards_acknowledged":true,"index":"split-t"}`)
	setSplitSeedHook(nil)
	if s := during.Load(); s != 403 {
		t.Fatalf("a write during the split got %d, want 403", s)
	}
	splitCheck(sess, t, e, e.c, "split-src", "split-t", docs)

	g := e.must(200, "GET", "/split-t", "")
	for path, want := range map[string]any{
		"split-t.settings.index.number_of_shards":   "4",
		"split-t.settings.index.resize.source.name": "split-src",
		"split-t.settings.index.blocks":             nil,
		"split-t.mappings.properties.tag.type":      "keyword",
		"split-t.aliases.split-w.is_write_index":    true,
	} {
		if got := get(g, path); got != want {
			t.Fatalf("%s = %v, want %v", path, got, want)
		}
	}
	if get(g, "split-t.aliases.split-al") == nil {
		t.Fatal("alias split-al missing")
	}
	if get(g, "split-t.settings.index.resize.source.uuid") != get(e.must(200, "GET", "/split-src", ""), "split-src.settings.index.uuid") {
		t.Fatal("resize.source.uuid")
	}
	// the source is untouched and still blocked
	e.mustErr(403, "cluster_block_exception", "PUT", "/split-src/_doc/x", `{"a":1}`)
	if got := get(e.must(200, "GET", "/split-src/_count", ""), "count"); got != float64(len(docs)) {
		t.Fatalf("source count %v", got)
	}

	// writes to the target after the split: index, update, delete, alias
	for i := 0; i < 40; i++ {
		id := fmt.Sprintf("new-%02d", i)
		src := fmt.Sprintf(`{"tag":"t9","n":%d}`, 1000+i)
		e.must(201, "PUT", "/split-t/_doc/"+id, src)
		docs[id] = src
	}
	e.must(200, "POST", "/split-t/_update/doc-007", `{"doc":{"n":7007}}`)
	docs["doc-007"] = `{"tag":"t2","n":7007}`
	e.must(200, "DELETE", "/split-t/_doc/doc-008", "")
	delete(docs, "doc-008")
	e.must(201, "PUT", "/split-w/_doc/via-alias", `{"tag":"t1","n":1}`)
	docs["via-alias"] = `{"tag":"t1","n":1}`
	e.mustErr(409, "version_conflict_engine_exception", "PUT", "/split-t/_create/doc-001", `{"a":1}`)
	splitCheck(sess, t, e, e.c, "split-t", "split-t", docs)
	if got := get(e.must(200, "POST", "/split-al/_search", `{"size":0,"query":{"term":{"tag":"t9"}}}`), "hits.total.value"); got != float64(40) {
		t.Fatalf("t9 via alias: %v", got)
	}
}

func TestSplit_OneToEight(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	e := newOS(t)
	docs := splitFixture(e, "split-one", 1, 80)
	e.must(200, "PUT", "/split-one/_settings", `{"index":{"blocks":{"write":true}}}`)
	e.must(200, "PUT", "/split-one/_split/split-eight", `{"settings":{"index":{"number_of_shards":8}}}`)
	splitCheck(sess, t, e, e.c, "split-one", "split-eight", docs)
	// ES copies the source's write block to the target
	if get(e.must(200, "GET", "/split-eight/_settings", ""), "split-eight.settings.index.blocks.write") != "true" {
		t.Fatal("write block not copied")
	}
	e.mustErr(403, "cluster_block_exception", "PUT", "/split-eight/_doc/x", `{"a":1}`)
	e.must(200, "PUT", "/split-eight/_settings", `{"index.blocks.write":false}`)
	e.must(201, "PUT", "/split-eight/_doc/x", `{"tag":"t0","n":1}`)
	docs["x"] = `{"tag":"t0","n":1}`
	splitCheck(sess, t, e, e.c, "split-eight", "split-eight", docs)
}

// A source primary dies while it seeds its children: the controller
// fails over, the split retries the shard on the new primary, and the
// target still ends up with exactly the source's documents.
func TestSplit_DuringNodeFailure(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	old := setSplitPageBytes(150)
	t.Cleanup(func() { setSplitPageBytes(old); setSplitSeedHook(nil) })
	c := newTestCluster(t, "a", "b", "c")
	srv := httptest.NewServer(NewESHandler(c.node("a"), ESConfig{}))
	t.Cleanup(srv.Close)
	e := &esClient{t: t, base: srv.URL, c: c, os: true}
	docs := splitFixture(e, "split-src", 2, 100)
	e.must(200, "PUT", "/split-src/_block/write", "")

	var victim atomic.Value
	var victimShard atomic.Int64
	var retried atomic.Bool
	victimShard.Store(-1)
	killed := make(chan struct{})
	setSplitSeedHook(func(n *Node, k ShardKey, page int) {
		if v := victim.Load(); v != nil && v != n.ID() && int64(k.Shard) == victimShard.Load() {
			retried.Store(true) // the victim's shard, seeded again elsewhere
		}
		if n.ID() == "a" || page != 2 {
			return
		}
		victimShard.CompareAndSwap(-1, int64(k.Shard))
		if victimShard.Load() == int64(k.Shard) && victim.CompareAndSwap(nil, n.ID()) {
			go func() { c.kill(n.ID()); close(killed) }()
			<-killed
		}
	})
	var b map[string]any
	done := make(chan struct{})
	go func() {
		defer close(done)
		r := e.do("POST", "/split-src/_split/split-t", `{"settings":{"index.number_of_shards":4,"index.blocks.write":null}}`)
		b = r.body
		if r.status != 200 {
			b = map[string]any{"status": r.status, "raw": string(r.raw)}
		}
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("split did not finish")
	}
	if victim.Load() == nil {
		t.Fatal("no seeder outside node a ran: the test killed nobody")
	}
	if !retried.Load() {
		t.Fatal("the dead primary's shard was not seeded again by its new primary")
	}
	jsonEq(t, b, `{"acknowledged":true,"shards_acknowledged":true,"index":"split-t"}`)
	setSplitSeedHook(nil)
	splitCheck(sess, t, e, c, "split-src", "split-t", docs)
	e.must(201, "PUT", "/split-t/_doc/after", `{"tag":"t0","n":0}`)
}

// A split whose client goes away mid-copy is resumed by the same request.
func TestSplit_ResumeAfterAbandonedRequest(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	old := setSplitPageBytes(150)
	t.Cleanup(func() { setSplitPageBytes(old); setSplitSeedHook(nil) })
	e := newOS(t)
	docs := splitFixture(e, "split-src", 2, 60)
	e.must(200, "PUT", "/split-src/_block/write", "")
	ctx, cancel := context.WithCancel(context.Background())
	var once sync.Once
	setSplitSeedHook(func(n *Node, k ShardKey, page int) { once.Do(cancel) })
	req, _ := http.NewRequestWithContext(ctx, "POST", e.base+"/split-src/_split/split-t", strings.NewReader(`{"settings":{"index.number_of_shards":4,"index.blocks.write":null}}`))
	req.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(req); err == nil {
		resp.Body.Close()
	}
	setSplitSeedHook(nil)
	// the abandoned target exists and is still write-blocked
	eventuallyFor(t, 5*time.Second, "the abandoned target exists", func() bool {
		return e.do("GET", "/split-t", "").status == 200
	})
	e.mustErr(403, "cluster_block_exception", "PUT", "/split-t/_doc/x", `{"a":1}`)
	b := e.must(200, "POST", "/split-src/_split/split-t", `{"settings":{"index.number_of_shards":4,"index.blocks.write":null}}`)
	jsonEq(t, b, `{"acknowledged":true,"shards_acknowledged":true,"index":"split-t"}`)
	splitCheck(sess, t, e, e.c, "split-src", "split-t", docs)
	e.must(201, "PUT", "/split-t/_doc/x", `{"tag":"t0","n":1}`)
	// once finished, a second split into it is refused
	e.mustErr(400, "resource_already_exists_exception", "POST", "/split-src/_split/split-t", `{"settings":{"index.number_of_shards":4}}`)
}

func TestSplit_TargetShardsAndDef(t *testing.T) {
	for _, c := range []struct {
		n, t int
		ok   bool
	}{{1, 1, true}, {1, 8, true}, {2, 4, true}, {2, 2, true}, {4, 64, true}, {2, 6, false}, {2, 3, false}, {4, 2, false}, {1, 3, false}} {
		_, err := splitTargetShards(c.n, map[string]string{"index.number_of_shards": fmt.Sprint(c.t)})
		if (err == nil) != c.ok {
			t.Fatalf("%d -> %d: %v", c.n, c.t, err)
		}
	}
	src := &esIndexDef{Mappings: map[string]any{"properties": map[string]any{}},
		Settings: map[string]string{"index.blocks.write": "true", "index.uuid": "u", "index.number_of_shards": "2",
			"index.refresh_interval": "1s", "index.resize.source.name": "older"}}
	d := splitTargetDef(src, "s", "su", 4, map[string]string{"index.blocks.write": "", "index.number_of_replicas": "2"})
	want := map[string]string{"index.number_of_shards": "4", "index.refresh_interval": "1s", "index.number_of_replicas": "2",
		"index.resize.source.name": "s", "index.resize.source.uuid": "su"}
	if fmt.Sprint(d.Settings) != fmt.Sprint(want) {
		t.Fatalf("settings %v", d.Settings)
	}
}
