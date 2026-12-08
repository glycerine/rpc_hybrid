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
// indexes kept by default (and any -data directory), never a directory
// that does not hold brief data, and never one a running brief serve
// holds. (-disk-only leaves Tube alone; its records are Wipe's, tested
// in the brief package.)
func TestWipeRemovesDataOnDisk(t *testing.T) {
	root := t.TempDir()
	t.Setenv("RPC25519_SERVER_DATA_DIR", root)
	wipe := func(args ...string) (int, string) {
		var out, errb bytes.Buffer
		code := run(context.Background(), append([]string{"wipe", "-disk-only", "-y"}, args...), strings.NewReader(""), &out, &errb)
		return code, out.String() + errb.String()
	}
	local := filepath.Join(root, "brief", "local")

	// a running server's directory is left alone
	urls, stop := startServe(t, "-local", "1", "-sample")
	if docCount(t, urls[0], "docs") == 0 {
		t.Fatal("nothing indexed")
	}
	if code, out := wipe(); code == 0 {
		t.Fatalf("wipe under a running server succeeded: %s", out)
	}
	if _, err := os.Stat(local); err != nil {
		t.Fatalf("wipe removed a running server's data: %v", err)
	}
	stop()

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
	if _, err := os.Stat(local); !os.IsNotExist(err) {
		t.Fatalf("the stopped server's data is still in %s (%v)", local, err)
	}

	// a server started afresh has nothing
	urls, stop = startServe(t, "-local", "1")
	defer stop()
	if n := docCount(t, urls[0], "docs"); n != 0 {
		t.Fatalf("after a wipe docs has %d documents", n)
	}
}
