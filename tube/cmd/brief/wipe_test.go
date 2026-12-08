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
	node := filepath.Join(root, "_brief-full-text-search")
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

// The Brief data directory may be a symlink to a directory (say on a
// bigger disk): brief serve uses the directory it points to, and brief
// wipe deletes the Brief data in that directory but leaves the symlink
// and the directory itself, so the next brief serve uses them again.
func TestWipeFollowsSymlink(t *testing.T) {
	root := t.TempDir()
	t.Setenv("XDG_DATA_HOME", root)
	target := filepath.Join(t.TempDir(), "bigdisk")
	link := filepath.Join(root, "_brief-full-text-search")
	if err := os.MkdirAll(target, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if d, err := defaultDataDirPath(); err != nil || d != link {
		t.Fatalf("default Brief data directory %q (%v), want %s", d, err, link)
	}
	// brief serve's data, as it leaves it, through the link
	unlock, err := lockDataDir(link)
	if err != nil {
		t.Fatalf("locking through the symlink: %v", err)
	}
	unlock()
	if _, err := nodeName(link, "brief_x"); err != nil {
		t.Fatal(err)
	}
	shard := filepath.Join(link, "docs-0123456789ab", "0", "bleve")
	if err := os.MkdirAll(shard, 0o700); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(shard, "store"), []byte("segment"), 0o600)
	if _, err := os.Stat(filepath.Join(target, "docs-0123456789ab", "0", "bleve", "store")); err != nil {
		t.Fatalf("the data is not in the directory the symlink points to: %v", err)
	}

	// -data naming the directory the symlink points to is the same one
	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"wipe", "-disk-only", "-y", "-data", target}, strings.NewReader(""), &out, &errb); code != 0 {
		t.Fatalf("wipe: exit %d: %s%s", code, out.String(), errb.String())
	}
	if fi, err := os.Lstat(link); err != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("wipe removed or replaced the symlink %s (%v)", link, err)
	}
	ents, err := os.ReadDir(target)
	if err != nil {
		t.Fatalf("wipe removed the directory the symlink points to: %v\n%s%s", err, out.String(), errb.String())
	}
	if len(ents) != 0 {
		var names []string
		for _, e := range ents {
			names = append(names, e.Name())
		}
		t.Fatalf("wipe left Brief data in %s: %v", target, names)
	}
	// and brief serve can use it again
	unlock, err = lockDataDir(link)
	if err != nil {
		t.Fatalf("after wipe, locking through the symlink: %v", err)
	}
	unlock()
}
