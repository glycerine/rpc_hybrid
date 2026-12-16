package tube

import (
	"errors"
	"fmt"
	mathrand "math/rand"
	"testing"
)

// With AllowSymlinkBacklink false, a link may point only strictly below
// its own directory, not through itself and past no other link; and
// MoveDir carries moved links' targets along (see "Links only point
// down" in KEYSPACE.md).
func TestKVStoreLinksOnlyPointDown(t *testing.T) {
	if allowSymlinkBacklink {
		t.Fatal("this test needs AllowSymlinkBacklink false")
	}
	store := newKVStore()
	defer store.Close()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(store.MakeDir("/a/b/c"))
	must(writeThrough(store, Path{"a", "b"}, "k", "v"))

	for _, c := range []struct{ link, target string }{
		{"/a/l", "/a/b"},          // a sibling directory
		{"/a/deep", "/a/b/c/d/e"}, // below a sibling, not there yet
		{"/a/kl", "/a/b/k"},       // a key below a sibling
		{"/a/b/c/x", "/a/b/c/y"},  // a link deep in the tree
		{"/r", "/a"},              // from the root's own directory
	} {
		if err := store.MakeSymlink(Key(c.link), Key(c.target)); err != nil {
			t.Fatalf("ln -s %v %v: %v", c.target, c.link, err)
		}
	}
	for _, c := range []struct{ link, target string }{
		{"/a/up", "/a"},        // its own directory
		{"/a/up", "/"},         // the root, an ancestor
		{"/a/b/up", "/a"},      // an ancestor
		{"/a/up", "/z"},        // across the tree
		{"/a/self", "/a/self"}, // itself
		{"/a/me", "/a/me/x"},   // through itself
		{"/a/m", "/a/l/q"},     // through another link
		{"/a/m", "/a/l"},       // at another link
		{"/a/m", "/r"},         // a link elsewhere: a target written through links is refused
	} {
		err := store.MakeSymlink(Key(c.link), Key(c.target))
		if !errors.Is(err, ErrSymlinkBacklink) {
			t.Fatalf("ln -s %v %v: %v; want %v", c.target, c.link, err, ErrSymlinkBacklink)
		}
	}

	// A target written through the same links as the link's own path
	// (as tup writes a relative target against its current directory)
	// is stored as the real path.
	must(store.MakeSymlink("/a/l/n", "/a/l/c"))
	if got, err := store.Readlink("/a/b", "n"); err != nil || got != "/a/b/c" {
		t.Fatalf("Readlink(/a/b, n) = %q %v; want /a/b/c", got, err)
	}

	// Moving a directory moves its links' targets with them.
	must(store.MoveDir("/a", "/z/a2"))
	for _, c := range []struct{ dir, name, target string }{
		{"/z/a2", "l", "/z/a2/b"},
		{"/z/a2", "deep", "/z/a2/b/c/d/e"},
		{"/z/a2/b", "n", "/z/a2/b/c"},
		{"/z/a2/b/c", "x", "/z/a2/b/c/y"},
		{"/", "r", "/a"}, // not moved: it now dangles
	} {
		if got, err := store.Readlink(Key(c.dir), Key(c.name)); err != nil || string(got) != c.target {
			t.Fatalf("after the move, Readlink(%v, %v) = %q %v; want %v", c.dir, c.name, got, err, c.target)
		}
	}
	if real, vtype, err := store.Resolve("/z/a2/l/c"); err != nil || real != "/z/a2/b/c" || vtype != VtypeDir {
		t.Fatalf("Resolve(/z/a2/l/c) = %q %q %v", real, vtype, err)
	}
}

// Random mkdirs, writes, links, moves and deletes over a small
// namespace, with links only pointing down: after every step, every link
// points strictly below its directory, and a walk from the root that
// follows every link, with no visited set, goes strictly deeper in the
// real tree at each step, so it ends.
func TestKVStoreLinksOnlyPointDownNeverLoop(t *testing.T) {
	if allowSymlinkBacklink {
		t.Fatal("this test needs AllowSymlinkBacklink false")
	}
	r := mathrand.New(mathrand.NewSource(5))
	name := func() Key { return Key([]string{"a", "b", "c"}[r.Intn(3)]) }
	path := func(max int) (p Path) {
		for i := r.Intn(max + 1); i > 0; i-- {
			p = append(p, name())
		}
		return
	}
	store := newKVStore()
	defer store.Close()
	counts := map[string]int{}
	allowed := func(what string, err error) {
		t.Helper()
		if errors.Is(err, ErrLinkLoop) {
			t.Fatalf("%v: %v", what, err)
		}
	}
	// linksIn counts the links in real directory d's subtree, without
	// following any.
	var linksIn func(d Path) int
	linksIn = func(d Path) (n int) {
		scan, err := store.ListDir(d.Text())
		if err != nil {
			t.Fatalf("ListDir(%v): %v", d, err)
		}
		for nm, lf := range scan.Ascend() {
			if lf.Vtype == VtypeSymlink {
				n++
			} else {
				n += linksIn(d.Child(nm))
			}
		}
		return
	}
	var walk func(step int, p, real Path, depth int)
	walk = func(step int, p, real Path, depth int) {
		if depth > 1000 {
			t.Fatalf("step %d: the walk reached %v", step, p)
		}
		scan, err := store.ListDir(real.Text())
		if err != nil {
			t.Fatalf("step %d: ListDir(%v): %v", step, real, err)
		}
		for nm, lf := range scan.Ascend() {
			if lf.Vtype == VtypeSymlink {
				target, err := ParsePath(string(lf.Value))
				if err != nil {
					t.Fatal(err)
				}
				if len(target) <= len(real) || !real.Contains(target) || target[len(real)] == nm {
					t.Fatalf("step %d: link %v in %v points at %v, not down", step, nm, real, target)
				}
			}
			child := p.Child(nm)
			rtext, vtype, err := store.Resolve(child.Text())
			if errors.Is(err, ErrKeyNotFound) {
				continue // a dangling link
			}
			if err != nil {
				t.Fatalf("step %d: Resolve(%v): %v", step, child, err)
			}
			if vtype != VtypeDir {
				continue
			}
			creal, err := ParsePath(string(rtext))
			if err != nil {
				t.Fatal(err)
			}
			if len(creal) <= len(real) {
				t.Fatalf("step %d: %v is really %v, no deeper than its parent %v", step, child, creal, real)
			}
			counts["walked"]++
			walk(step, child, creal, depth+1)
		}
	}
	for step := 0; step < 6000; step++ {
		p := path(3)
		switch op := r.Intn(10); {
		case op < 2:
			allowed("mkdir", store.MakeDir(p.Text()))
		case op < 3:
			allowed("write", writeThrough(store, p, name(), fmt.Sprint(step)))
		case op < 6: // a link, usually to somewhere below its directory
			lp := append(path(2), name())
			target := path(3)
			if r.Intn(3) > 0 {
				target = append(append(Path(nil), lp.Parent()...), path(3)...)
			}
			err := store.MakeSymlink(lp.Text(), target.Text())
			allowed("ln", err)
			switch {
			case err == nil:
				counts["link"]++
			case errors.Is(err, ErrSymlinkBacklink):
				counts["link refused"]++
			}
		case op < 8:
			q := path(3)
			n := 0
			if real, vtype, err := store.Resolve(p.Text()); err == nil && vtype == VtypeDir {
				rp, _ := ParsePath(string(real))
				n = linksIn(rp)
			}
			err := store.MoveDir(p.Text(), q.Text())
			allowed("mv", err)
			if err == nil && n > 0 {
				counts["moved links"]++
			}
		case op < 9:
			if !p.IsRoot() {
				allowed("rmdir -r", store.DeleteDir(p.Text(), true))
			}
		default:
			allowed("del", deleteKey(store, p, name()))
		}
		walk(step, nil, nil, 0)
	}
	t.Logf("operations: %v", counts)
	for _, c := range []string{"link", "link refused", "moved links", "walked"} {
		if counts[c] < 30 {
			t.Fatalf("the random walk rarely reached %q: %v", c, counts)
		}
	}
}
