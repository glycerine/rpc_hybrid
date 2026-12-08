package brief

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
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

// Like the Go tools, a walk skips files and directories whose names
// begin with _ (as it does those beginning with .). A _ directory is
// skipped even when named explicitly; a _ file named explicitly is
// indexed.
func TestWalkPaths_SkipsUnderscoreNames(t *testing.T) {
	top := t.TempDir()
	os.MkdirAll(filepath.Join(top, "_skipdir", "sub"), 0o755)
	os.MkdirAll(filepath.Join(top, "keep"), 0o755)
	os.WriteFile(filepath.Join(top, "a.txt"), []byte("alpha"), 0o644)
	os.WriteFile(filepath.Join(top, "_b.txt"), []byte("beta"), 0o644)
	os.WriteFile(filepath.Join(top, "_skipdir", "c.txt"), []byte("gamma"), 0o644)
	os.WriteFile(filepath.Join(top, "_skipdir", "sub", "d.txt"), []byte("delta"), 0o644)
	os.WriteFile(filepath.Join(top, "keep", "e.md"), []byte("epsilon"), 0o644)
	os.WriteFile(filepath.Join(top, "keep", "_f.md"), []byte("phi"), 0o644)
	walk := func(paths ...string) []string {
		var got []string
		if err := WalkPaths(paths, nil, func(d WriteReq, p string) error {
			rel, _ := filepath.Rel(top, p)
			got = append(got, rel)
			return nil
		}, nil); err != nil {
			t.Fatal(err)
		}
		sort.Strings(got)
		return got
	}
	if got := strings.Join(walk(top), " "); got != "a.txt keep/e.md" {
		t.Fatalf("walk found %q, want only a.txt and keep/e.md", got)
	}
	// A directory named _..., even named explicitly, is not walked (and
	// is reported as skipped); a file named explicitly is indexed.
	var skipped []string
	var got []string
	err := WalkPathsExcluding([]string{filepath.Join(top, "_skipdir"), filepath.Join(top, "_b.txt")}, nil, nil, func(d WriteReq, p string) error {
		got = append(got, filepath.Base(p))
		return nil
	}, func(p, why string) { skipped = append(skipped, filepath.Base(p)+": "+why) })
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, " ") != "_b.txt" || len(skipped) != 1 || !strings.HasPrefix(skipped[0], "_skipdir: ") {
		t.Fatalf("named _ paths: found %v, skipped %v; want only _b.txt found and _skipdir skipped", got, skipped)
	}
}
