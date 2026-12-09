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

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

// brief index and brief copyin make an ES index of files whose text is
// english (stemmed): "families" finds a file saying "family", through
// the ES API, and the index's mapping says so. brief admin search goes
// through the ES API too.
func TestIndexCommandsMakeEnglishESIndexes(t *testing.T) {
	lc, err := brief.StartLocalCluster(context.Background(), brief.LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	base := lc.URLs[0]
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "a.txt"), []byte("a family camp"), 0o644)
	os.WriteFile(filepath.Join(dir, "b.txt"), []byte("beta yak"), 0o644)
	get := func(path string) string {
		resp, err := http.Get(base + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return string(out)
	}
	for _, cmd := range []string{"index", "copyin"} {
		ix := cmd + "en"
		var out, errb bytes.Buffer
		if code := run(context.Background(), []string{cmd, "-url", base, ix, dir}, strings.NewReader(""), &out, &errb); code != 0 {
			t.Fatalf("brief %s: exit %d\n%s%s", cmd, code, out.String(), errb.String())
		}
		get("/" + ix + "/_refresh")
		if m := get("/" + ix + "/_mapping"); !strings.Contains(m, `"analyzer":"english"`) {
			t.Fatalf("brief %s: mapping %s", cmd, m)
		}
		if s := get("/" + ix + "/_search?q=body:families"); !strings.Contains(s, `"value":1`) || !strings.Contains(s, "a.txt") {
			t.Fatalf("brief %s: families: %s", cmd, s)
		}
		out.Reset()
		if code := run(context.Background(), []string{"admin", "-url", base, "search", ix, "families"}, strings.NewReader(""), &out, &errb); code != 0 || !strings.Contains(out.String(), "a.txt") || !strings.Contains(out.String(), `"_source"`) {
			t.Fatalf("brief admin search %s: exit %d\n%s%s", ix, code, out.String(), errb.String())
		}
	}
}
