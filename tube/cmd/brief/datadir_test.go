package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// startServe runs "brief serve" with args until the returned stop is
// called, and gives its HTTP URLs.
func startServe(t *testing.T, args ...string) (urls []string, stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan []string, 1)
	done := make(chan int, 1)
	go func() {
		done <- serve(ctx, append([]string{"-http", "127.0.0.1:0"}, args...), io.Discard, func(u []string) { ready <- u })
	}()
	select {
	case urls = <-ready:
	case code := <-done:
		cancel()
		t.Fatalf("serve %v exited %d before it was ready", args, code)
	case <-time.After(30 * time.Second):
		cancel()
		t.Fatalf("serve %v did not become ready", args)
	}
	return urls, func() {
		t.Helper()
		cancel()
		select {
		case code := <-done:
			if code != 0 {
				t.Fatalf("serve %v exit %d", args, code)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("serve %v did not stop", args)
		}
	}
}

func docCount(t *testing.T, url, index string) int {
	t.Helper()
	resp, err := http.Get(url + "/" + index + "/_count")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var m map[string]any
	json.NewDecoder(resp.Body).Decode(&m)
	n, _ := m["count"].(float64)
	return int(n)
}

// A Tube node keeps its documents and indexes on disk by default, in the
// brief directory of the server data directory (rpc_hybrid's
// GetServerDataDir) itself. -memonly, for tests and demos, runs one node
// in memory and writes nothing to disk.
func TestServeDataDirs(t *testing.T) {
	root := t.TempDir()
	t.Setenv("RPC25519_SERVER_DATA_DIR", root)
	if d, err := defaultDataDirPath(); err != nil || d != filepath.Join(root, "brief") {
		t.Fatalf("a node's default data directory %q (%v), want %s", d, err, filepath.Join(root, "brief"))
	}
	urls, stop := startServe(t, "-memonly", "-sample")
	if len(urls) != 1 {
		t.Fatalf("-memonly runs %d nodes, want 1", len(urls))
	}
	if docCount(t, urls[0], "docs") == 0 {
		t.Fatal("the sample corpus was not indexed")
	}
	stop()
	if ents, _ := os.ReadDir(filepath.Join(root, "brief")); len(ents) != 0 {
		t.Fatalf("-memonly wrote %d entries to disk", len(ents))
	}
}
