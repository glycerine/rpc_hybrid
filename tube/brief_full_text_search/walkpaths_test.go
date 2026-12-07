package brief

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A named directory that is a symlink (as ~/rpc_hybrid is, and as "."
// is when the shell's working directory was reached through one) is
// walked through: WalkDir alone sees just the link and found nothing.
// The documents' urls keep the path as named, so deindex by that path
// finds them.
func TestWalkPaths_FollowsASymlinkedRoot(t *testing.T) {
	base := t.TempDir()
	real := filepath.Join(base, "real")
	os.MkdirAll(filepath.Join(real, "sub"), 0o755)
	os.WriteFile(filepath.Join(real, "a.md"), []byte("alpha"), 0o644)
	os.WriteFile(filepath.Join(real, "sub", "b.txt"), []byte("beta"), 0o644)
	link := filepath.Join(base, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	var urls []string
	err := WalkPaths([]string{link}, nil, func(d WriteReq, path string) error {
		var src struct{ URL string }
		json.Unmarshal(d.Source, &src)
		urls = append(urls, src.URL)
		if !strings.HasPrefix(path, link+string(os.PathSeparator)) {
			t.Errorf("path %s is not under the named %s", path, link)
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(urls) != 2 {
		t.Fatalf("found %d documents through the symlinked root, want 2: %v", len(urls), urls)
	}
	for _, u := range urls {
		if !strings.HasPrefix(u, "file://"+link+"/") {
			t.Fatalf("url %s is not under the named path %s", u, link)
		}
	}
}
