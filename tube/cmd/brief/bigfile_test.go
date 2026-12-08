package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

// writeWords writes a text file of about size bytes ending in needle.
func writeWords(t *testing.T, path string, size int, needle string) {
	t.Helper()
	var b bytes.Buffer
	b.Grow(size + 64)
	words := []string{"alpha", "bravo", "charlie", "delta", "echo"}
	for i := 0; b.Len() < size-len(needle)-1; i++ {
		fmt.Fprintf(&b, "%s%d ", words[i%len(words)], i%5000)
	}
	b.WriteString(needle)
	if err := os.WriteFile(path, b.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// Text files up to 100 MB are indexed, as Elasticsearch's request
// limit allows; a larger one is skipped, saying so.
func TestIndex_FilesUpTo100MB(t *testing.T) {
	if testing.Short() {
		t.Skip("uses several GB of memory")
	}
	if brief.MaxFileDocBytes != 100<<20 {
		t.Fatalf("MaxFileDocBytes is %d, want 100 MB", brief.MaxFileDocBytes)
	}
	lc := localCluster(t)
	base := lc.URLs[0]
	d := t.TempDir()
	near := filepath.Join(d, "near.txt")
	writeWords(t, near, 100<<20-1024, "needlenear")
	over := filepath.Join(d, "over.txt")
	writeWords(t, over, 100<<20+1024, "needleover")

	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"index", "-url", base, "big", near, over}, strings.NewReader(""), &out, &errb)
	if code != 0 || !strings.Contains(out.String(), "indexed 1 files") || !strings.Contains(errb.String(), "over.txt") || !strings.Contains(errb.String(), "100 MB") {
		t.Fatalf("exit %d\nstdout: %s\nstderr: %s", code, out.String(), errb.String())
	}
	if s := mustAdmin(t, base, "search", "big", "needlenear"); !strings.Contains(s, `"total": 1`) {
		t.Fatalf("the near-limit file is not found: %.300s", s)
	}
}
