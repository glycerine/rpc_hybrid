package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// brief wipe deletes this host's brief data: the documents and bleve
// indexes a node keeps by default in the brief directory (and any -data
// directory), never a directory that does not hold brief data, and never
// one a running brief serve holds. (-disk-only leaves Tube alone; its
// records are Wipe's, tested in the brief package.)
func TestWipeRemovesDataOnDisk(t *testing.T) {
	root := t.TempDir()
	t.Setenv("XDG_DATA_HOME", root)
	wipe := func(args ...string) (int, string) {
		var out, errb bytes.Buffer
		code := run(context.Background(), append([]string{"wipe", "-disk-only", "-y"}, args...), strings.NewReader(""), &out, &errb)
		return code, out.String() + errb.String()
	}
	// a node's data as brief serve leaves it: its name, a shard
	node := filepath.Join(root, "brief-full-text-search")
	shard := filepath.Join(node, "docs-0123456789ab", "0", "bleve")
	if err := os.MkdirAll(shard, 0o700); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(shard, "store"), []byte("segment"), 0o600)
	if _, err := nodeName(node, "brief_x"); err != nil {
		t.Fatal(err)
	}

	// a running server's directory is left alone
	unlock, err := lockDataDir(node)
	if err != nil {
		t.Fatal(err)
	}
	if code, out := wipe(); code == 0 {
		t.Fatalf("wipe under a running server succeeded: %s", out)
	}
	if _, err := os.Stat(shard); err != nil {
		t.Fatalf("wipe removed a running server's data: %v", err)
	}
	unlock()

	// a directory without brief data is not touched
	other := filepath.Join(root, "not-brief")
	os.MkdirAll(other, 0o700)
	os.WriteFile(filepath.Join(other, "keep"), []byte("x"), 0o600)
	if code, out := wipe("-data", other); code != 0 {
		t.Fatalf("wipe: exit %d: %s", code, out)
	}
	if _, err := os.Stat(filepath.Join(other, "keep")); err != nil {
		t.Fatalf("wipe removed a directory without brief data: %v", err)
	}
	if _, err := os.Stat(node); !os.IsNotExist(err) {
		t.Fatalf("the stopped node's data is still in %s (%v)", node, err)
	}
}
