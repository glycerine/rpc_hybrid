package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/blake3"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

// brief index keeps each file by its path: the node reads it again for
// its source, so once the file changes its source says so (an error
// naming it) rather than return it. brief copyin copies each file's body
// into the node, which keeps returning what was indexed. Both make the
// same documents, found the same way.
func TestIndexByPathCopyinByCopy(t *testing.T) {
	lc, err := brief.StartLocalCluster(context.Background(), brief.LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	base := lc.URLs[0]
	dir := t.TempDir()
	a, b := filepath.Join(dir, "a.txt"), filepath.Join(dir, "b.txt")
	os.WriteFile(a, []byte("alpha zebra"), 0o644)
	os.WriteFile(b, []byte("beta yak"), 0o644)
	id := func(p string) string {
		sum := blake3.Sum256([]byte(p))
		return string(bytes.ToLower([]byte(strings.ToLower(hexOf(sum[:10])))))
	}
	get := func(path string) (int, string) {
		resp, err := http.Get(base + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(out)
	}
	for _, cmd := range []string{"index", "copyin"} {
		var out, errb bytes.Buffer
		if code := run(context.Background(), []string{cmd, "-url", base, cmd + "x", dir}, strings.NewReader(""), &out, &errb); code != 0 || !strings.Contains(out.String(), "indexed 2 files") {
			t.Fatalf("brief %s: exit %d\n%s%s", cmd, code, out.String(), errb.String())
		}
		get("/" + cmd + "x/_refresh")
		if code, s := get("/" + cmd + "x/_source/" + id(a)); code != 200 || !strings.Contains(s, "alpha zebra") {
			t.Fatalf("brief %s: _source of a: %d %s", cmd, code, s)
		}
		if _, s := get("/" + cmd + "x/_search?q=body:yak"); !strings.Contains(s, `"value":1`) {
			t.Fatalf("brief %s: search yak: %s", cmd, s)
		}
	}
	later := time.Now().Add(time.Hour)
	os.Chtimes(a, later, later)
	if code, s := get("/indexx/_source/" + id(a)); code != 500 || !strings.Contains(s, a) {
		t.Fatalf("brief index, then a changes: _source %d %s", code, s)
	}
	if code, s := get("/copyinx/_source/" + id(a)); code != 200 || !strings.Contains(s, "alpha zebra") {
		t.Fatalf("brief copyin, then a changes: _source %d %s", code, s)
	}
}

func hexOf(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, 0, 2*len(b))
	for _, c := range b {
		out = append(out, digits[c>>4], digits[c&15])
	}
	return string(out)
}
