package main

import (
	"path/filepath"
	"testing"
)

// A node with a data directory keeps its name across restarts: the name
// Tube made up on its first start is kept in the directory and used again,
// so the cluster finds the restarted node's shards where it left them
// (and does not wait forever on a node that will never come back). A
// memory-only node has nothing to come back to, and takes a fresh name.
func TestServeNodeNameKeptInDataDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data") // not made yet: the first start makes it
	first, err := nodeName(dir, "brief_aaa")
	if err != nil || first != "brief_aaa" {
		t.Fatalf("first start: %q, %v; want brief_aaa", first, err)
	}
	again, err := nodeName(dir, "brief_bbb")
	if err != nil || again != "brief_aaa" {
		t.Fatalf("restart: %q, %v; want the first name, brief_aaa", again, err)
	}
	mem, err := nodeName("", "brief_ccc")
	if err != nil || mem != "brief_ccc" {
		t.Fatalf("memory only: %q, %v; want brief_ccc", mem, err)
	}
}
