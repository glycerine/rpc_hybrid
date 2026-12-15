package brief

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// Snapshots and restore (DETAILED_DESIGN §21.9).

// newSnapES is an ES client whose coordinating node is coord (default: the
// first node).
func newSnapES(t *testing.T, c *testCluster, coord NodeID, os bool) *esClient {
	n := c.any()
	if coord != "" {
		n = c.node(coord)
	}
	srv := httptest.NewServer(NewESHandler(n, ESConfig{}))
	t.Cleanup(srv.Close)
	return &esClient{t: t, base: srv.URL, c: c, os: os}
}

func snapPutRepo(e *esClient, name string) string {
	e.t.Helper()
	dir := filepath.Join(e.t.TempDir(), name)
	e.must(200, "PUT", "/_snapshot/"+name, fmt.Sprintf(`{"type":"fs","settings":{"location":%q}}`, dir))
	return dir
}

// snapAllDocs reads every doc of an index from its primaries: id -> source.
func snapAllDocs(sess *Session, t *testing.T, c *testCluster, index string) map[string]string {
	t.Helper()
	ctx, cancel := ctx5()
	defer cancel()
	n := c.any()
	if err := n.reload(ctx); err != nil {
		t.Fatal(err)
	}
	v := n.curView()
	m := v.catalog[index]
	if m == nil {
		t.Fatalf("no index %s", index)
	}
	out := map[string]string{}
	for s := 0; s < m.Shards; s++ {
		k := ShardKey{index, s}
		var docs []DocRec
		deadline := time.Now().Add(10 * time.Second)
		for {
			v = n.curView()
			p, err := primaryOf(v, k)
			var lr *localReplica
			if err == nil && c.node(p) != nil {
				lr = c.node(p).local(k)
			}
			if lr != nil {
				if docs, err = shardDocs(sess, lr.sh); err == nil {
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("shard %s: no primary to read", k)
			}
			time.Sleep(20 * time.Millisecond)
			n.reload(ctx)
		}
		for _, d := range docs {
			out[d.ID] = string(d.Source)
		}
	}
	return out
}

func sameDocs(t *testing.T, what string, got, want map[string]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s: %d docs, want %d", what, len(got), len(want))
	}
	bad := 0
	for id, w := range want {
		if g, ok := got[id]; !ok || g != w {
			if bad++; bad < 5 {
				t.Errorf("%s: doc %s = %q (present %v), want %q", what, id, g, ok, w)
			}
		}
	}
	for id := range got {
		if _, ok := want[id]; !ok {
			if bad++; bad < 5 {
				t.Errorf("%s: unexpected doc %s", what, id)
			}
		}
	}
}

func snapBulk(e *esClient, index string, from, to int) {
	e.t.Helper()
	var sb strings.Builder
	for i := from; i < to; i++ {
		fmt.Fprintf(&sb, "{\"index\":{\"_index\":%q,\"_id\":\"d%04d\"}}\n{\"title\":\"doc %d\",\"n\":%d}\n", index, i, i, i)
	}
	b := e.must(200, "POST", "/_bulk?refresh=true", sb.String())
	if b["errors"] == true {
		e.t.Fatalf("bulk errors: %v", b)
	}
}

// readSnapFile loads a snapshot's metadata straight from the repository.
func readSnapFile(t *testing.T, dir, name string) *snapInfo {
	t.Helper()
	all, err := repoSnapshots(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, si := range all {
		if si.Name == name {
			return si
		}
	}
	t.Fatalf("snapshot %s not in %s", name, dir)
	return nil
}

func blobSet(t *testing.T, dir string) map[string]bool {
	out := map[string]bool{}
	filepath.Walk(filepath.Join(dir, "blobs"), func(p string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			out[fi.Name()] = true
		}
		return nil
	})
	return out
}

func setSnapPageBytes(t *testing.T, n int) {
	old := snapPageBytesV.Swap(int64(n))
	t.Cleanup(func() { snapPageBytesV.Store(old) })
}

func setSnapHook(t *testing.T, h func(k ShardKey, page int, node NodeID)) {
	snapPageHook.Set(h)
	t.Cleanup(func() { snapPageHook.Clear() })
}

// Given no repository, When the repository APIs are used, Then they
// answer in OpenSearch's shapes; a registered fs repository is listed,
// verified and removed.
func TestSnapshot_RepositoryCRUDAndErrors(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	e := newSnapES(t, c, "", true)
	er := e.mustErr(400, "action_request_validation_exception", "PUT", "/_snapshot/snap-r", `{"settings":{"location":"/x"}}`)
	if er["reason"] != "Validation Failed: 1: type is missing;" {
		t.Fatalf("reason %v", er["reason"])
	}
	er = e.mustErr(500, "repository_exception", "PUT", "/_snapshot/snap-r", `{"type":"zzz","settings":{}}`)
	if er["reason"] != "[snap-r] repository type [zzz] does not exist" {
		t.Fatalf("reason %v", er["reason"])
	}
	er = e.mustErr(500, "repository_exception", "PUT", "/_snapshot/snap-r", `{"type":"fs","settings":{}}`)
	if er["reason"] != "[snap-r] failed to create repository" || get(er, "caused_by.reason") != "[snap-r] missing location" ||
		get(er, "root_cause.0.reason") != "[snap-r] missing location" {
		t.Fatalf("error %v", er)
	}
	er = e.mustErr(500, "repository_exception", "PUT", "/_snapshot/snap-r", `{"type":"fs","settings":{"location":"rel/dir"}}`)
	if !strings.Contains(get(er, "caused_by.reason").(string), "path.repo") {
		t.Fatalf("error %v", er)
	}
	for _, rq := range [][2]string{{"GET", "/_snapshot/snap-nope"}, {"DELETE", "/_snapshot/snap-nope"}, {"GET", "/_snapshot/snap-nope/x"},
		{"POST", "/_snapshot/snap-nope/_verify"}, {"GET", "/_cat/snapshots/snap-nope"}, {"POST", "/_snapshot/snap-nope/s1/_restore"},
		{"GET", "/_snapshot/snap-nope/s1/_status"}, {"PUT", "/_snapshot/snap-nope/s1"}} {
		er = e.mustErr(404, "repository_missing_exception", rq[0], rq[1], "")
		if er["reason"] != "[snap-nope] missing" {
			t.Fatalf("%v: reason %v", rq, er["reason"])
		}
	}
	if b := e.must(200, "GET", "/_snapshot/_status", ""); len(b["snapshots"].([]any)) != 0 {
		t.Fatalf("status %v", b)
	}
	if b := e.must(200, "GET", "/_snapshot", ""); len(b) != 0 {
		t.Fatalf("repos %v", b)
	}
	dir := snapPutRepo(e, "snap-r")
	b := e.must(200, "GET", "/_snapshot/snap-r", "")
	if get(b, "snap-r.type") != "fs" || get(b, "snap-r.settings.location") != dir {
		t.Fatalf("get repo %v", b)
	}
	if b = e.must(200, "GET", "/_snapshot", ""); b["snap-r"] == nil {
		t.Fatalf("all repos %v", b)
	}
	if b = e.must(200, "POST", "/_snapshot/snap-r/_verify", ""); len(b["nodes"].(map[string]any)) != 3 {
		t.Fatalf("verify %v", b)
	}
	if b = e.must(200, "GET", "/_snapshot/snap-r/_all", ""); len(b["snapshots"].([]any)) != 0 {
		t.Fatalf("snapshots %v", b)
	}
	e.mustErr(404, "snapshot_missing_exception", "GET", "/_snapshot/snap-r/nope", "")
	e.mustErr(400, "invalid_snapshot_name_exception", "PUT", "/_snapshot/snap-r/Upper", "")
	e.must(200, "DELETE", "/_snapshot/snap-r", "")
	e.mustErr(404, "repository_missing_exception", "GET", "/_snapshot/snap-r", "")
}

// Given an index with mappings, an alias and docs, When it is snapshotted
// and restored under a new name, Then every doc, the mapping and the alias
// come back, and GET, _status and _cat/snapshots describe the snapshot.
func TestSnapshot_RestoreUnderNewName(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	c := newTestCluster(t, "a", "b", "c")
	e := newSnapES(t, c, "", true)
	snapPutRepo(e, "snap-repo")
	e.must(200, "PUT", "/snap-src", `{"settings":{"number_of_shards":2},"mappings":{"properties":{"title":{"type":"text"},"n":{"type":"long"}}},"aliases":{"snap-al":{}}}`)
	snapBulk(e, "snap-src", 0, 60)
	b := e.must(200, "PUT", "/_snapshot/snap-repo/s1?wait_for_completion=true", `{"indices":"snap-src","include_global_state":false}`)
	if get(b, "snapshot.state") != "SUCCESS" || get(b, "snapshot.shards.total") != 2.0 || get(b, "snapshot.shards.successful") != 2.0 ||
		get(b, "snapshot.indices.0") != "snap-src" || get(b, "snapshot.include_global_state") != false {
		t.Fatalf("create %v", b)
	}
	b = e.must(200, "GET", "/_snapshot/snap-repo/s1", "")
	if get(b, "snapshots.0.snapshot") != "s1" || get(b, "snapshots.0.state") != "SUCCESS" || get(b, "snapshots.0.uuid") == nil {
		t.Fatalf("get %v", b)
	}
	b = e.must(200, "GET", "/_snapshot/snap-repo/s1/_status", "")
	if get(b, "snapshots.0.state") != "SUCCESS" || get(b, "snapshots.0.shards_stats.done") != 2.0 ||
		get(b, "snapshots.0.indices.snap-src.shards.0.stage") != "DONE" || get(b, "snapshots.0.repository") != "snap-repo" {
		t.Fatalf("status %v", b)
	}
	r := e.do("GET", "/_cat/snapshots/snap-repo", "")
	if r.status != 200 || !strings.HasPrefix(string(r.raw), "s1 SUCCESS ") {
		t.Fatalf("cat %d %q", r.status, r.raw)
	}
	b = e.must(200, "POST", "/_snapshot/snap-repo/s1/_restore?wait_for_completion=true",
		`{"indices":"snap-*","rename_pattern":"snap-(.+)","rename_replacement":"restored-$1"}`)
	if get(b, "snapshot.snapshot") != "s1" || get(b, "snapshot.indices.0") != "restored-src" || get(b, "snapshot.shards.successful") != 2.0 {
		t.Fatalf("restore %v", b)
	}
	sameDocs(t, "restored-src", snapAllDocs(sess, t, c, "restored-src"), snapAllDocs(sess, t, c, "snap-src"))
	b = e.must(200, "GET", "/restored-src/_mapping", "")
	if get(b, "restored-src.mappings.properties.n.type") != "long" {
		t.Fatalf("mapping %v", b)
	}
	b = e.must(200, "GET", "/restored-src/_alias", "")
	if get(b, "restored-src.aliases.snap-al") == nil {
		t.Fatalf("alias %v", b)
	}
	b = e.must(200, "GET", "/restored-src/_search?q=title:doc&size=0", "")
	if get(b, "hits.total.value") != 60.0 {
		t.Fatalf("search %v", get(b, "hits.total"))
	}
	// async forms
	if b = e.must(200, "PUT", "/_snapshot/snap-repo/s2", `{"indices":["snap-src"]}`); b["accepted"] != true {
		t.Fatalf("async %v", b)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		b = e.must(200, "GET", "/_snapshot/snap-repo/s2", "")
		if get(b, "snapshots.0.state") == "SUCCESS" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("s2 never finished: %v", b)
		}
		time.Sleep(20 * time.Millisecond)
	}
	e.mustErr(400, "invalid_snapshot_name_exception", "PUT", "/_snapshot/snap-repo/s2?wait_for_completion=true", "")
}

type snapWrite struct {
	id, op, src string
	seq         uint64
	shard       int
}

// Given continuous writes (index, update, delete) during a snapshot, some
// between the pages of a shard, When it is restored, Then each shard holds
// exactly the docs the acked writes at or below its point S produced:
// every write acked before the snapshot started is in, nothing after S.
func TestSnapshot_ConcurrentWritesConsistentAtPoint(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	c := newTestCluster(t, "a", "b", "c")
	e := newSnapES(t, c, "", true)
	dir := snapPutRepo(e, "snap-repo")
	e.must(200, "PUT", "/snap-cw", `{"settings":{"number_of_shards":2}}`)
	const shards = 2
	var mu sync.Mutex
	var log []snapWrite
	seqN := 0
	write := func(reqs []WriteReq) {
		ctx, cancel := ctx5()
		defer cancel()
		res, err := c.node("b").WriteDocs(ctx, "snap-cw", reqs)
		if err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for i, r := range res {
			if r.Status >= 300 && r.Status != 404 {
				t.Errorf("write %+v: %+v", reqs[i], r)
				continue
			}
			if r.Status == 404 {
				continue // delete of an absent doc: no op
			}
			log = append(log, snapWrite{id: reqs[i].ID, op: reqs[i].Op, src: string(reqs[i].Source), seq: r.Seq, shard: ShardOf(reqs[i].ID, shards)})
		}
	}
	next := func(n int) []WriteReq {
		mu.Lock()
		defer mu.Unlock()
		var reqs []WriteReq
		for i := 0; i < n; i++ {
			seqN++
			id := fmt.Sprintf("d%03d", seqN%90)
			switch seqN % 5 {
			case 0:
				reqs = append(reqs, WriteReq{Op: OpDelete, ID: id})
			default:
				reqs = append(reqs, WriteReq{Op: OpIndex, ID: id, Source: []byte(fmt.Sprintf(`{"v":%d}`, seqN))})
			}
		}
		return reqs
	}
	for i := 0; i < 20; i++ {
		write(next(10))
	}
	pre := len(log)
	setSnapPageBytes(t, 200) // many pages
	hookWrites := 0
	setSnapHook(t, func(k ShardKey, page int, node NodeID) {
		if page > 0 && page%2 == 1 {
			write(next(6))
			mu.Lock()
			hookWrites++
			mu.Unlock()
		}
	})
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			write(next(3))
			time.Sleep(time.Millisecond)
		}
	}()
	b := e.must(200, "PUT", "/_snapshot/snap-repo/cw?wait_for_completion=true", `{"indices":"snap-cw"}`)
	close(stop)
	wg.Wait()
	if get(b, "snapshot.state") != "SUCCESS" {
		t.Fatalf("snapshot %v", b)
	}
	if hookWrites == 0 {
		t.Fatal("no writes between pages")
	}
	si := readSnapFile(t, dir, "cw")
	S := map[int]uint64{}
	for _, sh := range si.Index["snap-cw"].Shard {
		S[sh.Shard] = sh.Seq
	}
	mu.Lock()
	sorted := append([]snapWrite(nil), log...)
	mu.Unlock()
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].seq < sorted[j].seq })
	want := map[string]string{}
	above := 0
	for _, w := range sorted {
		if w.seq > S[w.shard] {
			above++
			continue
		}
		if w.op == OpDelete {
			delete(want, w.id)
		} else {
			want[w.id] = w.src
		}
	}
	for i := 0; i < pre; i++ {
		if w := log[i]; w.seq > S[w.shard] {
			t.Fatalf("write acked before the snapshot (%+v) is above S %d", w, S[w.shard])
		}
	}
	if above == 0 {
		t.Fatal("no write landed above the snapshot point: the test proves nothing")
	}
	e.must(200, "POST", "/_snapshot/snap-repo/cw/_restore?wait_for_completion=true", `{"rename_pattern":"(.+)","rename_replacement":"r-$1"}`)
	sameDocs(t, "r-snap-cw", snapAllDocs(sess, t, c, "r-snap-cw"), want)
	t.Logf("%d writes, %d above the points %v, %d docs at the points", len(sorted), above, S, len(want))
}

// Given a snapshot whose shard primary is killed between pages, Then the
// snapshot is PARTIAL with a failure for that shard; restore refuses the
// index without partial and restores the other shards with it; after
// failover a new snapshot is SUCCESS and complete.
func TestSnapshot_NodeKilledMidSnapshot(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	c := newTestCluster(t, "a", "b", "c", "d")
	e0 := newSnapES(t, c, "a", true)
	e0.must(200, "PUT", "/snap-k", `{"settings":{"number_of_shards":4}}`)
	snapBulk(e0, "snap-k", 0, 120)
	ctx, cancel := ctx5()
	defer cancel()
	c.any().reload(ctx)
	v := c.any().curView()
	// the coordinator must survive: pick a victim primary and a coordinator elsewhere
	var victim NodeID
	var vk ShardKey
	for s := 0; s < 4 && victim == ""; s++ {
		k := ShardKey{"snap-k", s}
		if p, err := primaryOf(v, k); err == nil {
			victim, vk = p, k
		}
	}
	coord := NodeID("a")
	for _, id := range []NodeID{"a", "b", "c", "d"} {
		if id != victim {
			coord = id
			break
		}
	}
	e := newSnapES(t, c, coord, true)
	snapPutRepo(e, "snap-repo")
	before := snapAllDocs(sess, t, c, "snap-k")
	setSnapPageBytes(t, 300)
	var once sync.Once
	setSnapHook(t, func(k ShardKey, page int, node NodeID) {
		if k == vk && page == 1 {
			once.Do(func() { c.kill(victim) })
		}
	})
	b := e.must(200, "PUT", "/_snapshot/snap-repo/k1?wait_for_completion=true", `{"indices":"snap-k"}`)
	snapPageHook.Clear()
	if get(b, "snapshot.state") != "PARTIAL" || get(b, "snapshot.shards.failed").(float64) < 1 {
		t.Fatalf("snapshot %v", b)
	}
	failed := map[int]bool{}
	for _, f := range get(b, "snapshot.failures").([]any) {
		fm := f.(map[string]any)
		failed[int(fm["shard_id"].(float64))] = true
		if fm["index"] != "snap-k" || fm["status"] != "INTERNAL_SERVER_ERROR" || fm["reason"] == "" {
			t.Fatalf("failure %v", fm)
		}
	}
	if !failed[vk.Shard] {
		t.Fatalf("victim shard %d not among failures %v", vk.Shard, failed)
	}
	er := e.mustErr(500, "snapshot_restore_exception", "POST", "/_snapshot/snap-repo/k1/_restore?wait_for_completion=true",
		`{"rename_pattern":"(.+)","rename_replacement":"p-$1"}`)
	if !strings.HasSuffix(er["reason"].(string), "index [snap-k] wasn't fully snapshotted - cannot restore") {
		t.Fatalf("reason %v", er["reason"])
	}
	e.must(200, "POST", "/_snapshot/snap-repo/k1/_restore?wait_for_completion=true",
		`{"rename_pattern":"(.+)","rename_replacement":"p-$1","partial":true}`)
	want := map[string]string{}
	for id, src := range before {
		if !failed[ShardOf(id, 4)] {
			want[id] = src
		}
	}
	sameDocs(t, "p-snap-k", snapAllDocs(sess, t, c, "p-snap-k"), want)
	// after failover: complete
	deadline := time.Now().Add(15 * time.Second)
	for {
		b = e.must(200, "PUT", "/_snapshot/snap-repo/k2-"+fmt.Sprint(time.Now().UnixNano())+"?wait_for_completion=true", `{"indices":"snap-k"}`)
		if get(b, "snapshot.state") == "SUCCESS" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no complete snapshot after failover: %v", b)
		}
		time.Sleep(100 * time.Millisecond)
	}
	name := get(b, "snapshot.snapshot").(string)
	e.must(200, "POST", "/_snapshot/snap-repo/"+name+"/_restore?wait_for_completion=true", `{"rename_pattern":"(.+)","rename_replacement":"f-$1"}`)
	sameDocs(t, "f-snap-k", snapAllDocs(sess, t, c, "f-snap-k"), before)
}

// Given an open index of the target name, When a restore would write it,
// Then it is refused (400 in the ES dialect, 500 as OpenSearch answers)
// with OpenSearch's reason, and nothing changes.
func TestSnapshot_RestoreOverOpenIndexRefused(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	c := newTestCluster(t, "a", "b", "c")
	eos := newSnapES(t, c, "", true)
	ees := newSnapES(t, c, "", false)
	snapPutRepo(eos, "snap-repo")
	eos.must(200, "PUT", "/snap-o", "")
	snapBulk(eos, "snap-o", 0, 10)
	b := eos.must(200, "PUT", "/_snapshot/snap-repo/o1?wait_for_completion=true", "")
	uuid := get(b, "snapshot.uuid").(string)
	snapBulk(eos, "snap-o", 10, 15)
	for _, tc := range []struct {
		e    *esClient
		code int
	}{{eos, 500}, {ees, 400}} {
		er := tc.e.mustErr(tc.code, "snapshot_restore_exception", "POST", "/_snapshot/snap-repo/o1/_restore?wait_for_completion=true", `{"indices":"snap-o"}`)
		want := "[snap-repo:o1/" + uuid + "] cannot restore index [snap-o] because an open index with same name already exists in the cluster. " +
			"Either close or delete the existing index or restore the index under a different name by providing a rename pattern and replacement name"
		if er["reason"] != want {
			t.Fatalf("reason %q\nwant   %q", er["reason"], want)
		}
	}
	if got := snapAllDocs(sess, t, c, "snap-o"); len(got) != 15 {
		t.Fatalf("index changed: %d docs", len(got))
	}
	// deleted, it restores to the snapshot: the 5 later docs are not there
	eos.must(200, "DELETE", "/snap-o", "")
	eos.must(200, "POST", "/_snapshot/snap-repo/o1/_restore?wait_for_completion=true", "")
	if got := snapAllDocs(sess, t, c, "snap-o"); len(got) != 10 {
		t.Fatalf("restored %d docs, want 10", len(got))
	}
}

// Given three snapshots (the second of unchanged data), When the first is
// deleted, Then it is gone, the second wrote no blobs, exactly the blobs
// the others need remain, and the last still restores.
func TestSnapshot_DeleteAndGC(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	c := newTestCluster(t, "a", "b", "c")
	e := newSnapES(t, c, "", true)
	dir := snapPutRepo(e, "snap-repo")
	e.must(200, "PUT", "/snap-g", `{"settings":{"number_of_shards":2}}`)
	snapBulk(e, "snap-g", 0, 200)
	e.must(200, "PUT", "/_snapshot/snap-repo/g1?wait_for_completion=true", "")
	n1 := len(blobSet(t, dir))
	e.must(200, "PUT", "/_snapshot/snap-repo/g2?wait_for_completion=true", "")
	if n2 := len(blobSet(t, dir)); n2 != n1 {
		t.Fatalf("unchanged data: %d blobs after g2, %d after g1", n2, n1)
	}
	b := e.must(200, "GET", "/_snapshot/snap-repo/g2/_status", "")
	if get(b, "snapshots.0.stats.incremental.file_count") != 0.0 || get(b, "snapshots.0.stats.total.file_count").(float64) < 2 {
		t.Fatalf("g2 stats %v", get(b, "snapshots.0.stats"))
	}
	for i := 0; i < 200; i += 3 {
		e.must(200, "DELETE", fmt.Sprintf("/snap-g/_doc/d%04d", i), "")
	}
	snapBulk(e, "snap-g", 200, 260)
	e.must(200, "PUT", "/_snapshot/snap-repo/g3?wait_for_completion=true", "")
	want := snapAllDocs(sess, t, c, "snap-g")
	e.must(200, "DELETE", "/_snapshot/snap-repo/g1", "")
	e.mustErr(404, "snapshot_missing_exception", "GET", "/_snapshot/snap-repo/g1", "")
	e.mustErr(404, "snapshot_missing_exception", "DELETE", "/_snapshot/snap-repo/g1", "")
	need := map[string]bool{}
	for _, name := range []string{"g2", "g3"} {
		for _, ix := range readSnapFile(t, dir, name).Index {
			for _, sh := range ix.Shard {
				for _, h := range sh.Blobs {
					need[h] = true
				}
			}
		}
	}
	have := blobSet(t, dir)
	if len(have) != len(need) {
		t.Fatalf("%d blobs on disk, %d needed", len(have), len(need))
	}
	for h := range need {
		if !have[h] {
			t.Fatalf("needed blob %s swept", h)
		}
	}
	e.must(200, "DELETE", "/_snapshot/snap-repo/g2", "")
	e.must(200, "POST", "/_snapshot/snap-repo/g3/_restore?wait_for_completion=true", `{"rename_pattern":"(.+)","rename_replacement":"r-$1"}`)
	sameDocs(t, "r-snap-g", snapAllDocs(sess, t, c, "r-snap-g"), want)
	b = e.must(200, "GET", "/_snapshot/snap-repo/_all", "")
	if l := b["snapshots"].([]any); len(l) != 1 || get(l[0], "snapshot") != "g3" {
		t.Fatalf("left %v", b)
	}
}

// Given three indices of 4, 2 and 1 shards, When two are snapshotted by
// pattern and restored with a rename, Then each restored index has its
// shard count and all its docs, and the unselected index is not there.
func TestSnapshot_MultiIndexMultiShard(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	c := newTestCluster(t, "a", "b", "c")
	e := newSnapES(t, c, "", true)
	dir := snapPutRepo(e, "snap-repo")
	e.must(200, "PUT", "/snap-m1", `{"settings":{"number_of_shards":4}}`)
	e.must(200, "PUT", "/snap-m2", `{"settings":{"number_of_shards":2}}`)
	e.must(200, "PUT", "/other", "")
	snapBulk(e, "snap-m1", 0, 150)
	snapBulk(e, "snap-m2", 0, 70)
	snapBulk(e, "other", 0, 5)
	b := e.must(200, "PUT", "/_snapshot/snap-repo/m?wait_for_completion=true", `{"indices":"snap-m*"}`)
	if get(b, "snapshot.shards.total") != 6.0 || get(b, "snapshot.shards.successful") != 6.0 || len(get(b, "snapshot.indices").([]any)) != 2 {
		t.Fatalf("snapshot %v", b)
	}
	if si := readSnapFile(t, dir, "m"); si.Index["other"] != nil {
		t.Fatal("unselected index in the snapshot")
	}
	b = e.must(200, "POST", "/_snapshot/snap-repo/m/_restore?wait_for_completion=true", `{"rename_pattern":"snap-(.+)","rename_replacement":"x-$1"}`)
	if get(b, "snapshot.shards.total") != 6.0 {
		t.Fatalf("restore %v", b)
	}
	for _, p := range [][2]string{{"snap-m1", "x-m1"}, {"snap-m2", "x-m2"}} {
		sameDocs(t, p[1], snapAllDocs(sess, t, c, p[1]), snapAllDocs(sess, t, c, p[0]))
	}
	b = e.must(200, "GET", "/x-m1/_settings", "")
	if get(b, "x-m1.settings.index.number_of_shards") != "4" {
		t.Fatalf("settings %v", b)
	}
	e.mustErr(404, "index_not_found_exception", "GET", "/x-other", "")
	// restore only one index, by name, with index_settings
	e.must(200, "POST", "/_snapshot/snap-repo/m/_restore?wait_for_completion=true",
		`{"indices":"snap-m2","rename_pattern":"snap-(.+)","rename_replacement":"y-$1","index_settings":{"index.number_of_replicas":2}}`)
	b = e.must(200, "GET", "/y-m2/_settings", "")
	if get(b, "y-m2.settings.index.number_of_replicas") != "2" {
		t.Fatalf("index_settings %v", b)
	}
	e.mustErr(404, "index_not_found_exception", "GET", "/y-m1", "")
	e.mustErr(404, "snapshot_restore_exception", "POST", "/_snapshot/snap-repo/m/_restore", `{"indices":"nope"}`)
}

// Given a running-operation record, When another snapshot starts, Then a
// live holder makes it 409, and a dead holder's is taken over and listed
// FAILED.
func TestSnapshot_OneAtATime(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	e := newSnapES(t, c, "", true)
	snapPutRepo(e, "snap-repo")
	e.must(200, "PUT", "/snap-1", "")
	snapBulk(e, "snap-1", 0, 5)
	a := &esAPI{n: c.any()}
	ctx, cancel := ctx5()
	defer cancel()
	put := func(node string) {
		b, _ := json.Marshal(&snapRunning{Op: "snapshot", Repo: "snap-repo", Snapshot: "held", UUID: "u-" + node, Node: node,
			Start: time.Now().UnixMilli(), Indices: []string{"snap-1"}, Shards: map[string]string{"snap-1/0": "INIT"}})
		if err := a.esUpdate(ctx, snapRunningKey, func([]byte) ([]byte, error) { return b, nil }); err != nil {
			t.Fatal(err)
		}
	}
	put("b")
	er := e.mustErr(409, "concurrent_snapshot_execution_exception", "PUT", "/_snapshot/snap-repo/s?wait_for_completion=true", "")
	if !strings.Contains(er["reason"].(string), "Cannot start another operation, already running [1] operations") {
		t.Fatalf("reason %v", er["reason"])
	}
	e.mustErr(409, "concurrent_snapshot_execution_exception", "DELETE", "/_snapshot/snap-repo/s", "")
	if b := e.must(200, "GET", "/_snapshot/_status", ""); get(b, "snapshots.0.snapshot") != "held" || get(b, "snapshots.0.state") != "STARTED" {
		t.Fatalf("status %v", b)
	}
	put("gone") // a node no longer live
	b := e.must(200, "PUT", "/_snapshot/snap-repo/s?wait_for_completion=true", "")
	if get(b, "snapshot.state") != "SUCCESS" {
		t.Fatalf("after takeover %v", b)
	}
	b = e.must(200, "GET", "/_snapshot/snap-repo/held", "")
	if get(b, "snapshots.0.state") != "FAILED" || !strings.Contains(get(b, "snapshots.0.reason").(string), "node [gone] left") {
		t.Fatalf("stale %v", b)
	}
	er = e.mustErr(500, "snapshot_restore_exception", "POST", "/_snapshot/snap-repo/held/_restore", "")
	if !strings.HasSuffix(er["reason"].(string), "unsupported snapshot state [FAILED]") {
		t.Fatalf("reason %v", er["reason"])
	}
	if r, _ := a.loadRunning(ctx); r != nil {
		t.Fatalf("lock still held: %+v", r)
	}
}

// Unit: the shard page RPC, with writes between pages, yields exactly the
// docs as of the session's point.
func TestSnapshot_ShardPageAsOf(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("snap-p", 1)
	for i := 0; i < 40; i++ {
		c.bulk("snap-p", WriteReq{Op: OpIndex, ID: fmt.Sprintf("k%02d", i), Source: docSrc(i)})
	}
	k := ShardKey{"snap-p", 0}
	n := c.any()
	v := n.curView()
	p, err := primaryOf(v, k)
	if err != nil {
		t.Fatal(err)
	}
	want := snapAllDocs(sess, t, c, "snap-p")
	ctx := context.Background()
	// writes whose deletes may find nothing
	loose := func(reqs ...WriteReq) {
		ctx, cancel := ctx5()
		defer cancel()
		res, err := c.any().WriteDocs(ctx, "snap-p", reqs)
		if err != nil {
			t.Error(err)
			return
		}
		for _, r := range res {
			if r.Status >= 300 && r.Status != 404 {
				t.Errorf("write: %+v", r)
			}
		}
	}
	between := 0
	snapBetweenReads.Set(func(ShardKey) {
		// inside the page RPC, between the doc read and the op read
		between++
		loose(WriteReq{Op: OpIndex, ID: fmt.Sprintf("k%02d", (between*13+5)%40), Source: []byte(`{"between":true}`)},
			WriteReq{Op: OpIndex, ID: fmt.Sprintf("k%02d", (between*3+1)%40), Source: []byte(`{"between":true}`)},
			WriteReq{Op: OpDelete, ID: fmt.Sprintf("k%02d", (between*17+9)%40)})
	})
	t.Cleanup(func() { snapBetweenReads.Clear() })
	var open SnapShardResp
	if err := n.call(ctx, p, "snapshot_shard", &SnapShardRPC{Shard: k, Op: SnapOpen}, &open); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	after := ""
	for page := 0; ; page++ {
		// between pages: update ids on both sides of the cursor, delete some, add new ones
		loose(
			WriteReq{Op: OpIndex, ID: fmt.Sprintf("k%02d", (page*7)%40), Source: []byte(`{"changed":true}`)},
			WriteReq{Op: OpDelete, ID: fmt.Sprintf("k%02d", (page*11+3)%40)},
			WriteReq{Op: OpIndex, ID: fmt.Sprintf("new%02d", page), Source: []byte(`{"new":true}`)})
		var pr SnapShardResp
		if err := n.call(ctx, p, "snapshot_shard", &SnapShardRPC{Shard: k, Op: SnapPage, Session: open.Session, After: after, MaxBytes: 150}, &pr); err != nil {
			t.Fatal(err)
		}
		for _, d := range pr.Docs {
			if d.ID <= after {
				t.Fatalf("page out of order: %s after %s", d.ID, after)
			}
			got[d.ID] = string(d.Source)
		}
		if !pr.More {
			break
		}
		after = pr.Last
	}
	sameDocs(t, "as of S", got, want)
	var out SnapShardResp
	n.call(ctx, p, "snapshot_shard", &SnapShardRPC{Shard: k, Op: SnapClose, Session: open.Session}, &out)
	if err := n.call(ctx, p, "snapshot_shard", &SnapShardRPC{Shard: k, Op: SnapPage, Session: open.Session}, &out); err == nil ||
		!strings.Contains(err.Error(), "snapshot session lost") {
		t.Fatalf("closed session: %v", err)
	}
}
