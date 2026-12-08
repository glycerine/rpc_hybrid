package brief

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A node says where its documents are stored (brief serve -data), so
// that ingest tools can keep out of it.
func TestNode_ReportsItsDataDir(t *testing.T) {
	data := t.TempDir()
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, DataDir: data, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	resp, err := http.Get(lc.URLs[0] + NativePrefix + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var root struct {
		DataDir string `json:"data_dir"`
	}
	json.NewDecoder(resp.Body).Decode(&root)
	if root.DataDir != data {
		t.Fatalf("data_dir %q, want the configured %q", root.DataDir, data)
	}
}

// Walking for documents never enters an excluded directory (brief's own
// storage), however it is reached, and a path named inside one is
// refused. Exclusion is by path alone, whatever the directory holds.
func TestWalkPaths_KeepsOutOfStorage(t *testing.T) {
	top := t.TempDir()
	store := filepath.Join(top, "store")
	os.MkdirAll(filepath.Join(store, "deep"), 0o755)
	os.WriteFile(filepath.Join(top, "a.txt"), []byte("alpha"), 0o644)
	os.WriteFile(filepath.Join(store, "x.txt"), []byte("in storage"), 0o644)
	os.WriteFile(filepath.Join(store, "deep", "y.md"), []byte("in storage"), 0o644)
	link := filepath.Join(t.TempDir(), "storelink") // the exclusion named through a symlink
	if err := os.Symlink(store, link); err != nil {
		t.Fatal(err)
	}
	for _, exclude := range []string{store, link} {
		var got []string
		var skipped []string
		err := WalkPathsExcluding([]string{top}, nil, []string{exclude}, func(d WriteReq, p string) error {
			got = append(got, p)
			return nil
		}, func(p, why string) { skipped = append(skipped, p+": "+why) })
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || filepath.Base(got[0]) != "a.txt" {
			t.Fatalf("exclude %s: walked %v, want only a.txt", exclude, got)
		}
		if len(skipped) != 1 || !strings.Contains(skipped[0], "store") || !strings.Contains(skipped[0], "storage") {
			t.Fatalf("exclude %s: skipped %v, want the storage directory, saying why", exclude, skipped)
		}
		for _, named := range []string{store, filepath.Join(store, "x.txt"), filepath.Join(link, "deep")} {
			err := WalkPathsExcluding([]string{named}, nil, []string{exclude}, func(WriteReq, string) error { return nil }, nil)
			if !errors.Is(err, ErrInStorage) {
				t.Fatalf("exclude %s: naming %s: err %v, want ErrInStorage", exclude, named, err)
			}
		}
		if docs, err := DocsFromDirExcluding(top, nil, []string{exclude}); err != nil || len(docs) != 1 {
			t.Fatalf("DocsFromDirExcluding: %d docs, err %v", len(docs), err)
		}
		if _, err := DocsFromDirExcluding(store, nil, []string{exclude}); !errors.Is(err, ErrInStorage) {
			t.Fatalf("DocsFromDirExcluding of the storage itself: %v", err)
		}
	}
}
