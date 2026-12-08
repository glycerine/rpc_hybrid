package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

func localCluster(t *testing.T) *brief.LocalCluster {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	lc, err := brief.StartLocalCluster(ctx, brief.LocalClusterConfig{Nodes: 3, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lc.Close)
	return lc
}

// admin runs "brief admin" and returns exit code, stdout and stderr.
func admin(t *testing.T, base string, args ...string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), append([]string{"admin", "-url", base}, args...), strings.NewReader(""), &out, &errb)
	return code, out.String(), errb.String()
}

func mustAdmin(t *testing.T, base string, args ...string) string {
	t.Helper()
	code, out, errs := admin(t, base, args...)
	if code != 0 {
		t.Fatalf("brief admin %v: exit %d\nstdout: %s\nstderr: %s", args, code, out, errs)
	}
	return out
}

func TestUsageAndUnknownCommand(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run(context.Background(), nil, nil, &out, &errb); code != 2 || !strings.Contains(errb.String(), "serve") {
		t.Fatalf("no args: %d %q", code, errb.String())
	}
	errb.Reset()
	if code := run(context.Background(), []string{"frobnicate"}, nil, &out, &errb); code != 2 || !strings.Contains(errb.String(), "unknown command") {
		t.Fatalf("unknown: %d %q", code, errb.String())
	}
	out.Reset()
	if code := run(context.Background(), []string{"help"}, nil, &out, &errb); code != 0 || !strings.Contains(out.String(), "webdemo") {
		t.Fatalf("help: %d %q", code, out.String())
	}
	errb.Reset()
	if code := run(context.Background(), []string{"admin"}, nil, &out, &errb); code != 2 || !strings.Contains(errb.String(), "health") {
		t.Fatalf("admin usage: %d %q", code, errb.String())
	}
}

func TestAdmin_IndexDocSearchLifecycle(t *testing.T) {
	lc := localCluster(t)
	base := lc.URLs[0]
	mustAdmin(t, base, "create", "books", "-shards", "2")
	if code, _, errs := admin(t, base, "create", "books"); code == 0 || !strings.Contains(errs, "already") {
		t.Fatalf("duplicate create: %d %s", code, errs)
	}
	mustAdmin(t, base, "put", "books", "b1", `{"title":"The Go Programming Language","body":"gophers"}`)
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "b2.json"), []byte(`{"title":"Raft","body":"consensus gophers"}`), 0o644)
	mustAdmin(t, base, "put", "books", "b2", "@"+filepath.Join(dir, "b2.json"))
	out := mustAdmin(t, base, "get", "books", "b1")
	if !strings.Contains(out, "Go Programming") {
		t.Fatalf("get: %s", out)
	}
	out = mustAdmin(t, base, "search", "books", "gophers")
	if !strings.Contains(out, `"total": 2`) {
		t.Fatalf("search: %s", out)
	}
	out = mustAdmin(t, base, "search", "books", "consensus", "-size", "1")
	if !strings.Contains(out, "b2") || strings.Contains(out, `"b1"`) {
		t.Fatalf("search consensus: %s", out)
	}
	mustAdmin(t, base, "rm", "books", "b1")
	if code, _, _ := admin(t, base, "get", "books", "b1"); code == 0 {
		t.Fatal("deleted doc still found")
	}
	out = mustAdmin(t, base, "indices")
	if !strings.Contains(out, "books") {
		t.Fatalf("indices: %s", out)
	}
	mustAdmin(t, base, "delete", "books")
	if code, _, _ := admin(t, base, "search", "books", "x"); code == 0 {
		t.Fatal("search of deleted index succeeded")
	}
}

func TestAdmin_BulkAndLoad(t *testing.T) {
	lc := localCluster(t)
	base := lc.URLs[1]
	mustAdmin(t, base, "create", "b", "-shards", "2")
	dir := t.TempDir()
	nd := filepath.Join(dir, "x.ndjson")
	os.WriteFile(nd, []byte(`{"index":{"_id":"1"}}`+"\n"+`{"t":"one"}`+"\n"+`{"index":{"_id":"2"}}`+"\n"+`{"t":"two"}`+"\n"), 0o644)
	out := mustAdmin(t, base, "bulk", "b", nd)
	if !strings.Contains(out, "2 items") || !strings.Contains(out, "0 errors") {
		t.Fatalf("bulk: %s", out)
	}
	// bulk from stdin
	var o, e bytes.Buffer
	code := run(context.Background(), []string{"admin", "-url", base, "bulk", "b", "-"},
		strings.NewReader(`{"index":{"_id":"3"}}`+"\n"+`{"t":"three"}`+"\n"), &o, &e)
	if code != 0 || !strings.Contains(o.String(), "1 items") {
		t.Fatalf("stdin bulk: %d %s %s", code, o.String(), e.String())
	}
	// load a directory of text files into a new index
	src := t.TempDir()
	for i, s := range []string{"alpha gamma", "beta gamma", "delta"} {
		os.WriteFile(filepath.Join(src, string(rune('a'+i))+".txt"), []byte(s), 0o644)
	}
	out = mustAdmin(t, base, "load", "files", src, "-shards", "2")
	if !strings.Contains(out, "3 files") {
		t.Fatalf("load: %s", out)
	}
	out = mustAdmin(t, base, "search", "files", "gamma")
	if !strings.Contains(out, `"total": 2`) {
		t.Fatalf("search loaded: %s", out)
	}
	for _, c := range []string{"health", "nodes", "shards", "copysets"} {
		if out := mustAdmin(t, base, c); len(out) < 3 {
			t.Fatalf("%s: %q", c, out)
		}
	}
	if out := mustAdmin(t, base, "health"); !strings.Contains(out, "green") {
		t.Fatalf("health: %s", out)
	}
	if code, _, errs := admin(t, "http://127.0.0.1:1", "health"); code == 0 || errs == "" {
		t.Fatal("unreachable server must fail")
	}
}

// "brief serve -memonly" serves the HTTP API of one in-memory node until
// cancelled.
func TestServeLocal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan []string, 1)
	done := make(chan int, 1)
	go func() {
		done <- serve(ctx, []string{"-memonly", "-http", "127.0.0.1:0", "-sample"}, io.Discard, func(urls []string) { ready <- urls })
	}()
	var urls []string
	select {
	case urls = <-ready:
	case <-time.After(30 * time.Second):
		t.Fatal("serve did not become ready")
	}
	if len(urls) != 1 {
		t.Fatalf("urls %v", urls)
	}
	resp, err := http.Get(urls[0] + "/docs/_search?q=" + url.QueryEscape("replication"))
	if err != nil {
		t.Fatal(err)
	}
	var sr map[string]any
	json.NewDecoder(resp.Body).Decode(&sr)
	resp.Body.Close()
	// the root is the OpenSearch API
	if total := sr["hits"].(map[string]any)["total"].(map[string]any)["value"].(float64); total == 0 {
		t.Fatal("sample corpus not searchable through the ES API")
	}
	// Brief's own API is under /_brief
	resp, err = http.Get(urls[0] + "/_brief/docs/_search?q=" + url.QueryEscape("replication"))
	if err != nil {
		t.Fatal(err)
	}
	sr = nil
	json.NewDecoder(resp.Body).Decode(&sr)
	resp.Body.Close()
	if total, _ := sr["hits"].(map[string]any)["total"].(float64); total == 0 {
		t.Fatalf("sample corpus not searchable through /_brief: %v", sr)
	}
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestServe_BadFlags(t *testing.T) {
	var errb bytes.Buffer
	// -memonly keeps nothing on disk: a data directory makes no sense
	if code := run(context.Background(), []string{"serve", "-memonly", "-data", t.TempDir()}, nil, io.Discard, &errb); code != 2 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
}

// "brief webdemo -memonly" runs an in-memory node with the sample corpus
// and serves the search page.
func TestWebdemoLocal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan string, 1)
	done := make(chan int, 1)
	var errb bytes.Buffer // written before ready is called, read after
	go func() {
		done <- webdemo(ctx, []string{"-memonly", "-listen", "127.0.0.1:0"}, &errb, func(u string) { ready <- u })
	}()
	var base string
	select {
	case base = <-ready:
	case <-time.After(30 * time.Second):
		t.Fatal("webdemo did not become ready")
	}
	// The startup line says where the cluster runs and lists every node,
	// each of which answers.
	first, _, _ := strings.Cut(errb.String(), "\n")
	if !strings.Contains(first, "inside this process") || !strings.Contains(first, "no Tube") {
		t.Fatalf("startup line does not say the cluster runs in this process without Tube: %q", first)
	}
	var nodes []string
	for _, f := range strings.Fields(first) {
		if f = strings.TrimRight(f, ";,"); strings.HasPrefix(f, "http://") {
			nodes = append(nodes, f)
		}
	}
	if len(nodes) != 1 {
		t.Fatalf("startup line lists %d node URLs, want 1: %q", len(nodes), first)
	}
	for _, u := range nodes {
		r, err := http.Get(u + "/")
		if err != nil {
			t.Fatalf("node %s listed but not answering: %v", u, err)
		}
		r.Body.Close()
	}
	resp, err := http.Get(base + "/api/search?q=copyset")
	if err != nil {
		t.Fatal(err)
	}
	var d struct {
		Total   int `json:"total"`
		Results []struct {
			Title, URL, Snippet string
		} `json:"results"`
	}
	json.NewDecoder(resp.Body).Decode(&d)
	resp.Body.Close()
	if d.Total == 0 || len(d.Results) == 0 || !strings.Contains(strings.ToLower(d.Results[0].Snippet), "<b>copyset") {
		t.Fatalf("%+v", d)
	}
	page, _ := http.Get(base + "/")
	b, _ := io.ReadAll(page.Body)
	page.Body.Close()
	if !strings.Contains(string(b), "<form") {
		t.Fatal("no search page")
	}
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("webdemo exit %d", code)
	}
}

// A broken Tube client config is reported as an error, not a panic (seen
// when several nodes started at once and one read another's half-written
// config template).
func TestServe_BadTubeConfigIsAnErrorNotAPanic(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", dir)
	cfgDir := filepath.Join(dir, ".config", "tube")
	if err := os.MkdirAll(cfgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfgDir, "broken.default.config"), []byte("(tubeConfig MyName: \"x\")\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	code := serve(context.Background(), []string{"-config", "broken"}, &stderr, nil)
	if code != 1 || !strings.Contains(stderr.String(), "broken") {
		t.Fatalf("exit %d, stderr %q", code, stderr.String())
	}
}

// "brief index <index> <path>..." indexes the named files and the text
// files under the named directories into <index>, creating it if needed.
func TestIndex_FilesAndDirs(t *testing.T) {
	lc := localCluster(t)
	base := lc.URLs[0]
	index := func(args ...string) (int, string, string) {
		t.Helper()
		var out, errb bytes.Buffer
		code := run(context.Background(), append([]string{"index", "-url", base}, args...), strings.NewReader(""), &out, &errb)
		return code, out.String(), errb.String()
	}
	d1, d2, d3 := t.TempDir(), t.TempDir(), t.TempDir()
	os.WriteFile(filepath.Join(d1, "a.md"), []byte("alpha zebra"), 0o644)
	os.MkdirAll(filepath.Join(d1, "sub"), 0o755)
	os.WriteFile(filepath.Join(d1, "sub", "b.txt"), []byte("beta zebra"), 0o644)
	os.WriteFile(filepath.Join(d1, "skip.bin"), []byte("zebra"), 0o644)   // not a text type: skipped in a directory
	os.WriteFile(filepath.Join(d2, "a.md"), []byte("gamma zebra"), 0o644) // same name as d1's: a different document
	named := filepath.Join(d3, "notes.log")                               // named explicitly: indexed whatever its type
	os.WriteFile(named, []byte("delta zebra"), 0o644)

	code, out, errs := index("doc", d1, d2, named)
	if code != 0 || !strings.Contains(out, "indexed 4 files") {
		t.Fatalf("exit %d\nstdout: %s\nstderr: %s", code, out, errs)
	}
	if out := mustAdmin(t, base, "search", "doc", "zebra"); !strings.Contains(out, `"total": 4`) {
		t.Fatalf("search: %s", out)
	}
	// indexing the same paths again replaces the documents, it does not add copies
	if code, out, errs := index("doc", named, d1, d2); code != 0 {
		t.Fatalf("re-index: exit %d\n%s\n%s", code, out, errs)
	}
	if out := mustAdmin(t, base, "search", "doc", "zebra"); !strings.Contains(out, `"total": 4`) {
		t.Fatalf("search after re-index: %s", out)
	}
	// usage errors: the index and at least one path are required
	if code, _, _ := index(); code != 2 {
		t.Fatalf("no arguments: exit %d, want 2", code)
	}
	if code, _, _ := index("doc"); code != 2 {
		t.Fatalf("no paths: exit %d, want 2", code)
	}
	if code, _, errs := index("doc", filepath.Join(d3, "missing")); code != 1 || !strings.Contains(errs, "missing") {
		t.Fatalf("missing path: exit %d, stderr %q", code, errs)
	}
}

// "brief deindex <index> <path>..." removes the documents "brief index"
// made for the named files and for everything under the named
// directories, whether or not those still exist on disk.
func TestDeindex_FilesAndDirs(t *testing.T) {
	// pages of two, so that the scan of five documents spans three pages
	defer func(n int) { scanPageSize = n }(scanPageSize)
	scanPageSize = 2
	lc := localCluster(t)
	base := lc.URLs[0]
	cmd := func(args ...string) (int, string, string) {
		t.Helper()
		var out, errb bytes.Buffer
		code := run(context.Background(), append(args[:1:1], append([]string{"-url", base}, args[1:]...)...), strings.NewReader(""), &out, &errb)
		return code, out.String(), errb.String()
	}
	total := func() string {
		t.Helper()
		out := mustAdmin(t, base, "search", "doc", "zebra")
		var sr struct {
			Hits struct {
				Total json.RawMessage `json:"total"`
			} `json:"hits"`
		}
		if err := json.Unmarshal([]byte(out), &sr); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		var obj struct{ Value int }
		if json.Unmarshal(sr.Hits.Total, &obj) == nil {
			return fmt.Sprint(obj.Value)
		}
		return string(sr.Hits.Total)
	}
	root := t.TempDir()
	p, px := filepath.Join(root, "p"), filepath.Join(root, "px") // px starts with p's name
	write := func(path, s string) {
		os.MkdirAll(filepath.Dir(path), 0o755)
		os.WriteFile(path, []byte(s), 0o644)
	}
	write(filepath.Join(p, "a.md"), "alpha zebra")
	write(filepath.Join(p, "sub", "b.txt"), "beta zebra")
	write(filepath.Join(p, "sub", "c.txt"), "gamma zebra")
	write(filepath.Join(px, "d.md"), "delta zebra")
	named := filepath.Join(root, "notes.log")
	write(named, "epsilon zebra")
	if code, out, errs := cmd("index", "doc", p, px, named); code != 0 || !strings.Contains(out, "indexed 5 files") {
		t.Fatalf("index: exit %d\n%s\n%s", code, out, errs)
	}
	if got := total(); got != "5" {
		t.Fatalf("after index: total %s, want 5", got)
	}

	// a directory and a file
	code, out, errs := cmd("deindex", "doc", filepath.Join(p, "sub"), named)
	if code != 0 || !strings.Contains(out, "removed 3 documents") {
		t.Fatalf("deindex: exit %d\n%s\n%s", code, out, errs)
	}
	if got := total(); got != "2" {
		t.Fatalf("after deindex: total %s, want 2 (p/a.md and px/d.md)", got)
	}
	// a file already removed from disk; p must not take px's documents
	os.Remove(filepath.Join(p, "a.md"))
	if code, out, errs := cmd("deindex", "doc", p); code != 0 || !strings.Contains(out, "removed 1 documents") {
		t.Fatalf("deindex of a removed file's directory: exit %d\n%s\n%s", code, out, errs)
	}
	if got := total(); got != "1" {
		t.Fatalf("deindex of p touched px: total %s, want 1", got)
	}
	// nothing indexed under a path: said so, and not an error
	if code, out, errs := cmd("deindex", "doc", filepath.Join(root, "never")); code != 0 || !strings.Contains(out, "removed 0 documents") || !strings.Contains(errs, "never") {
		t.Fatalf("deindex of nothing: exit %d\n%s\n%s", code, out, errs)
	}
	// usage errors, and an index that does not exist
	if code, _, _ := cmd("deindex"); code != 2 {
		t.Fatalf("no arguments: exit %d, want 2", code)
	}
	if code, _, _ := cmd("deindex", "doc"); code != 2 {
		t.Fatalf("no paths: exit %d, want 2", code)
	}
	if code, _, _ := cmd("deindex", "nosuchindex", px); code != 1 {
		t.Fatalf("missing index: exit %d, want 1", code)
	}
}

// "brief index" says at once what it is doing, "brief -v index" lists
// each file as it sends it, and failures say why: the reason of each
// failed item, or the node's reason for refusing the index.
func TestIndex_ProgressVerboseAndReasons(t *testing.T) {
	lc := localCluster(t)
	base := lc.URLs[0]
	runBrief := func(args ...string) (int, string, string) {
		t.Helper()
		var out, errb bytes.Buffer
		code := run(context.Background(), args, strings.NewReader(""), &out, &errb)
		return code, out.String(), errb.String()
	}
	d := t.TempDir()
	os.WriteFile(filepath.Join(d, "a.md"), []byte("alpha"), 0o644)
	os.WriteFile(filepath.Join(d, "b.txt"), []byte("beta"), 0o644)

	code, out, errs := runBrief("-v", "index", "-url", base, "doc", d)
	if code != 0 {
		t.Fatalf("exit %d\n%s\n%s", code, out, errs)
	}
	if !strings.HasPrefix(errs, "brief index: indexing") {
		t.Fatalf("does not start by saying what it is doing: %q", errs)
	}
	for _, f := range []string{"a.md", "b.txt"} {
		if !strings.Contains(errs, filepath.Join(d, f)) {
			t.Fatalf("-v did not list %s: %q", f, errs)
		}
	}
	// without -v, files are not listed
	if _, _, errs := runBrief("index", "-url", base, "doc", d); strings.Contains(errs, filepath.Join(d, "a.md")) {
		t.Fatalf("files listed without -v: %q", errs)
	}

	// an item that fails says why
	a := &adminClient{base: base, http: http.DefaultClient, stdout: io.Discard}
	var eb bytes.Buffer
	err := a.loadDocs(context.Background(), "doc", 0, []brief.WriteReq{
		{Op: brief.OpIndex, ID: "good", Source: []byte(`{"t":"ok"}`)},
		{Op: brief.OpIndex, ID: "bad", Source: []byte(`[1,2]`)},
	}, &eb)
	if err == nil || !strings.Contains(eb.String(), "bad") || !strings.Contains(eb.String(), "JSON object") {
		t.Fatalf("item failure without its reason: err %v, stderr %q", err, eb.String())
	}

	// an index the cluster cannot place: the node's reason, at once
	small, err2 := brief.StartLocalCluster(context.Background(), brief.LocalClusterConfig{Nodes: 1, Replicas: 3, HTTPHost: "127.0.0.1"})
	if err2 != nil {
		t.Fatal(err2)
	}
	defer small.Close()
	for i := range 2 { // the second run finds the refused index already recorded
		t0 := time.Now()
		code, _, errs := runBrief("index", "-url", small.URLs[0], "doc", d)
		if code == 0 || !strings.Contains(errs, "-replicas") || time.Since(t0) > 20*time.Second {
			t.Fatalf("run %d on a too-small cluster: exit %d after %v: %q", i, code, time.Since(t0), errs)
		}
	}
}

// brief serve assumes one replica per shard unless -replicas N says
// otherwise: a single node can then place and serve an index.
func TestServe_DefaultIsOneReplica(t *testing.T) {
	var errb bytes.Buffer
	serve(context.Background(), []string{"-h"}, &errb, nil)
	help := errb.String()
	i := strings.Index(help, "-replicas")
	if i < 0 {
		t.Fatalf("no -replicas flag in: %s", help)
	}
	line := help[i:]
	if j := strings.Index(line, "\n  -"); j >= 0 {
		line = line[:j]
	}
	if !strings.Contains(line, "(default 1)") {
		t.Fatalf("-replicas default is not 1: %q", line)
	}
}

// "brief webdemo" alone serves the page for the node at
// http://localhost:9200 and starts no cluster; -memonly N starts one.
// Asking for both is a usage error.
func TestWebdemo_DefaultIsBackendLocalhost(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan string, 1)
	done := make(chan int, 1)
	var errb bytes.Buffer // written before ready is called, read after
	go func() {
		done <- webdemo(ctx, []string{"-listen", "127.0.0.1:0"}, &errb, func(u string) { ready <- u })
	}()
	select {
	case <-ready:
	case code := <-done:
		t.Fatalf("webdemo exited %d: %s", code, errb.String())
	case <-time.After(10 * time.Second):
		t.Fatal("webdemo did not become ready")
	}
	got := errb.String()
	cancel()
	<-done
	if strings.Contains(got, "cluster") || !strings.Contains(got, "via http://localhost:9200") {
		t.Fatalf("brief webdemo alone did not serve for http://localhost:9200 without a cluster: %q", got)
	}
	var e2 bytes.Buffer
	if code := webdemo(context.Background(), []string{"-memonly", "-backend", "http://127.0.0.1:9300"}, &e2, nil); code != 2 {
		t.Fatalf("-memonly with -backend: exit %d, want 2: %s", code, e2.String())
	}
}

// "brief webdemo -memonly" starts one node, in memory, wherever the flag
// is among the others.
func TestWebdemo_MemOnlyIsOneNode(t *testing.T) {
	for _, tc := range []struct {
		args  []string
		nodes string
	}{
		{[]string{"-memonly"}, "1-node"},
		{[]string{"-memonly", "-listen", "127.0.0.1:0"}, "1-node"},
		{[]string{"-listen", "127.0.0.1:0", "-memonly"}, "1-node"},
	} {
		args := tc.args
		if !slices.Contains(args, "-listen") {
			args = append(slices.Clone(args), "-listen", "127.0.0.1:0")
		}
		ctx, cancel := context.WithCancel(context.Background())
		ready := make(chan string, 1)
		done := make(chan int, 1)
		var errb bytes.Buffer
		go func() {
			done <- webdemo(ctx, args, &errb, func(u string) { ready <- u })
		}()
		select {
		case <-ready:
		case code := <-done:
			cancel()
			t.Fatalf("%v: exit %d: %s", tc.args, code, errb.String())
		case <-time.After(30 * time.Second):
			cancel()
			t.Fatalf("%v: not ready", tc.args)
		}
		got := errb.String()
		cancel()
		<-done
		if !strings.Contains(got, "started a "+tc.nodes+" cluster") {
			t.Fatalf("%v: want a %s cluster: %q", tc.args, tc.nodes, got)
		}
	}
}
