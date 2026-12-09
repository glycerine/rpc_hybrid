package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

// brief index and brief admin put/bulk/load never read from the node's
// own document storage (brief serve -data, which the node reports): a
// walk skips it, saying so, and a path named inside it is refused.
func TestIngestKeepsOutOfTheNodesStorage(t *testing.T) {
	top := t.TempDir()
	data := filepath.Join(top, "data")
	os.MkdirAll(data, 0o755)
	lc, err := brief.StartLocalCluster(context.Background(), brief.LocalClusterConfig{Nodes: 1, DataDir: data, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	base := lc.URLs[0]
	os.WriteFile(filepath.Join(top, "a.txt"), []byte("alpha zebra"), 0o644)
	inStore := filepath.Join(data, "planted.txt")
	os.WriteFile(inStore, []byte("zebra in storage"), 0o644)
	bulkFile := filepath.Join(data, "planted.ndjson")
	os.WriteFile(bulkFile, []byte("{\"index\":{\"_id\":\"p\"}}\n{\"body\":\"zebra\"}\n"), 0o644)

	runIt := func(args ...string) (int, string, string) {
		var out, errb bytes.Buffer
		code := run(context.Background(), args, strings.NewReader(""), &out, &errb)
		return code, out.String(), errb.String()
	}

	code, out, errs := runIt("index", "-url", base, "doc", top)
	if code != 0 || !strings.Contains(out, "indexed 1 files") || !strings.Contains(errs, data) || !strings.Contains(errs, "storage") {
		t.Fatalf("walking a tree holding the storage: exit %d\nstdout: %s\nstderr: %s", code, out, errs)
	}
	for _, args := range [][]string{
		{"index", "-url", base, "doc", data},
		{"index", "-url", base, "doc", inStore},
		{"admin", "-url", base, "put", "doc", "x", "@" + inStore},
		{"admin", "-url", base, "bulk", "doc", bulkFile},
		{"admin", "-url", base, "load", "doc", data},
	} {
		code, out, errs := runIt(args...)
		if code == 0 || !strings.Contains(errs, "storage") {
			t.Fatalf("%v: exit %d, want a refusal naming the storage\nstdout: %s\nstderr: %s", args, code, out, errs)
		}
	}
	if out := mustAdmin(t, base, "search", "doc", "zebra"); !strings.Contains(out, `"value": 1`) {
		t.Fatalf("documents from storage got in: %s", out)
	}
}

// A file whose name begins with _ is never indexed, even named: brief
// admin put @_file and brief admin bulk _file refuse it.
func TestAdminRefusesUnderscoreFiles(t *testing.T) {
	lc := localCluster(t)
	base := lc.URLs[0]
	d := t.TempDir()
	doc := filepath.Join(d, "_doc.json")
	os.WriteFile(doc, []byte(`{"body":"zebra"}`), 0o644)
	nd := filepath.Join(d, "_items.ndjson")
	os.WriteFile(nd, []byte("{\"index\":{\"_id\":\"p\"}}\n{\"body\":\"zebra\"}\n"), 0o644)
	for _, args := range [][]string{
		{"put", "doc", "x", "@" + doc},
		{"bulk", "doc", nd},
	} {
		code, out, errs := admin(t, base, args...)
		if code == 0 || !strings.Contains(errs, "_") || !strings.Contains(errs, "not indexed") {
			t.Fatalf("admin %v: exit %d, want a refusal\nstdout: %s\nstderr: %s", args, code, out, errs)
		}
	}
}
