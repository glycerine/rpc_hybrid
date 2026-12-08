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

	"github.com/glycerine/rpc_hybrid/tube"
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

// brief serve keeps its Brief data (each shard's documents and bleve
// index) on disk: in -data, else in the DataDir of its own config
// (brief.default.config, which only lives in Tube's config directory),
// else in brief-full-text-search under the XDG data directory
// ($XDG_DATA_HOME, else ~/.local/share), apart from rpc_hybrid's.
// -memonly, for tests and demos, runs one node in memory and writes
// nothing to disk.
func TestServeDataDirs(t *testing.T) {
	root := t.TempDir()
	t.Setenv("XDG_DATA_HOME", root)
	t.Setenv("RPC25519_SERVER_DATA_DIR", t.TempDir()) // rpc_hybrid's, not Brief's
	def := filepath.Join(root, "brief-full-text-search")
	// -data, else brief.default.config's DataDir, else the XDG data
	// directory's brief-full-text-search
	cfgDir := filepath.Join(t.TempDir(), "briefdata")
	for _, tc := range []struct {
		flag, cfgData, want string
	}{
		{"", "", def},
		{"", cfgDir, cfgDir},
		{"/flag/dir", cfgDir, "/flag/dir"},
	} {
		if d, err := briefDataDirPath(tc.flag, &tube.TubeConfig{DataDir: tc.cfgData}); err != nil || d != tc.want {
			t.Fatalf("-data %q, config DataDir %q: Brief data in %q (%v), want %s", tc.flag, tc.cfgData, d, err, tc.want)
		}
	}
	if d, err := briefDataDirPath("", nil); err != nil || d != def {
		t.Fatalf("no config: Brief data in %q (%v), want %s", d, err, def)
	}
	// no XDG_DATA_HOME: ~/.local/share/brief-full-text-search
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_DATA_HOME", "")
	if d, err := briefDataDirPath("", nil); err != nil || d != filepath.Join(home, ".local", "share", "brief-full-text-search") {
		t.Fatalf("no XDG_DATA_HOME: Brief data in %q (%v), want ~/.local/share/brief-full-text-search", d, err)
	}
	t.Setenv("XDG_DATA_HOME", root)
	urls, stop := startServe(t, "-memonly", "-sample")
	if len(urls) != 1 {
		t.Fatalf("-memonly runs %d nodes, want 1", len(urls))
	}
	if docCount(t, urls[0], "docs") == 0 {
		t.Fatal("the sample corpus was not indexed")
	}
	stop()
	if ents, _ := os.ReadDir(def); len(ents) != 0 {
		t.Fatalf("-memonly wrote %d entries to disk", len(ents))
	}
}
