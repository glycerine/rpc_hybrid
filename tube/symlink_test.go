package tube

import (
	"errors"
	"fmt"
	mathrand "math/rand"
	"sort"
	"testing"

	"github.com/glycerine/rpc_hybrid/tube/leased"
)

// writeThrough writes as kvstoreWrite does: resolve, then put.
func writeThrough(store *KVStore, p Path, key Key, val string) error {
	rp, rk, err := store.ResolveLeaf(p.Text(), key)
	if err != nil {
		return err
	}
	return store.PutLeaf(rp, leased.NewLeaf(string(rk), []byte(val), ""))
}

// deleteKey deletes as doDeleteKey does: a key, else a link of that name.
func deleteKey(store *KVStore, p Path, key Key) error {
	_, err := store.getLeafAt(p.Text(), key, nil, false)
	if err == nil {
		return store.DeleteLeaf(p.Text(), key)
	}
	if err != ErrKeyNotFound {
		return err
	}
	_, err = store.DeleteLink(p.Text(), key)
	return err
}

func readThrough(store *KVStore, p Path, key Key) (string, error) {
	lf, err := store.GetLeaf(p.Text(), key, false)
	if err != nil {
		return "", err
	}
	return string(lf.Value), nil
}

// listing is ListDir's result as "name/" for a directory and
// "name->target" for a link.
func listing(t *testing.T, store *KVStore, p Path) []string {
	t.Helper()
	scan, err := store.ListDir(p.Text())
	if err != nil {
		t.Fatalf("ListDir(%v): %v", p, err)
	}
	var out []string
	for name, lf := range scan.Ascend() {
		switch lf.Vtype {
		case VtypeDir:
			out = append(out, string(name)+"/")
		case VtypeSymlink:
			out = append(out, string(name)+"->"+string(lf.Value))
		default:
			t.Fatalf("ListDir(%v): %q has Vtype %q", p, name, lf.Vtype)
		}
	}
	return out
}

func keysOf(t *testing.T, store *KVStore, p Path) []string {
	t.Helper()
	scan, err := store.ShowKeys(p.Text())
	if err != nil {
		t.Fatalf("ShowKeys(%v): %v", p, err)
	}
	var out []string
	for k, lf := range scan.Ascend() {
		out = append(out, string(k)+"="+string(lf.Value))
	}
	return out
}

// allowBacklinksForTest lets links point anywhere, as
// AllowSymlinkBacklink = true does, for the rest of the test: for tests
// of cycles and of links across the tree.
func allowBacklinksForTest(t *testing.T) {
	old := allowSymlinkBacklink
	allowSymlinkBacklink = true
	t.Cleanup(func() { allowSymlinkBacklink = old })
}

func TestKVStoreSymlinkEdges(t *testing.T) {
	allowBacklinksForTest(t)
	store := newKVStore()
	defer store.Close()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	wantErr := func(err, want error) {
		t.Helper()
		if !errors.Is(err, want) {
			t.Fatalf("got error %v; want %v", err, want)
		}
	}
	sys := Path{"universe", "solarsystem"}
	must(writeThrough(store, sys, "sun", "G2V"))

	// a link to a directory: reads, writes and lists go through it
	must(store.MakeSymlink("/fav/sys", sys.Text()))
	if got := listing(t, store, Path{"fav"}); fmt.Sprint(got) != "[sys->/universe/solarsystem]" {
		t.Fatalf("ls /fav = %q", got)
	}
	if v, err := readThrough(store, Path{"fav", "sys"}, "sun"); err != nil || v != "G2V" {
		t.Fatalf("read through a directory link: %q %v", v, err)
	}
	must(writeThrough(store, Path{"fav", "sys"}, "earth", "home"))
	if got := keysOf(t, store, sys); fmt.Sprint(got) != "[earth=home sun=G2V]" {
		t.Fatalf("the write did not land in the target: %q", got)
	}
	if got := keysOf(t, store, Path{"fav", "sys"}); fmt.Sprint(got) != "[earth=home sun=G2V]" {
		t.Fatalf("ShowKeys through the link: %q", got)
	}
	// making a directory below a link makes it in the target
	must(store.MakeDir("/fav/sys/moons"))
	if got := listing(t, store, sys); fmt.Sprint(got) != "[moons/]" {
		t.Fatalf("ls %v = %q", sys, got)
	}

	// a link to a key: read and write the target key
	must(store.MakeSymlink("/fav/star", "/universe/solarsystem/sun"))
	if v, err := readThrough(store, Path{"fav"}, "star"); err != nil || v != "G2V" {
		t.Fatalf("read through a key link: %q %v", v, err)
	}
	must(writeThrough(store, Path{"fav"}, "star", "G2V main sequence"))
	if v, _ := readThrough(store, sys, "sun"); v != "G2V main sequence" {
		t.Fatalf("write through a key link wrote %q to the target", v)
	}
	if got := keysOf(t, store, Path{"fav"}); len(got) != 0 {
		t.Fatalf("ShowKeys lists links as keys: %q", got)
	}
	// deleting the link's name deletes the link, not the target
	must(deleteKey(store, Path{"fav"}, "star"))
	if _, err := store.GetLeaf("/fav", "star", false); err != ErrKeyNotFound {
		t.Fatalf("the link survived its delete: %v", err)
	}
	if v, _ := readThrough(store, sys, "sun"); v != "G2V main sequence" {
		t.Fatal("deleting the link deleted its target")
	}

	// dangling links: reads find nothing; writes refuse to make the
	// target's directory; once the target exists they work
	must(store.MakeSymlink("/fav/later", "/planned/x"))
	must(store.MakeSymlink("/fav/laterdir", "/planned"))
	if _, err := store.GetLeaf("/fav", "later", false); err != ErrKeyNotFound {
		t.Fatalf("read of a dangling key link: %v", err)
	}
	if _, err := store.ShowKeys("/fav/laterdir"); err != ErrKeyNotFound {
		t.Fatalf("ls of a dangling directory link: %v", err)
	}
	wantErr(writeThrough(store, Path{"fav"}, "later", "v"), ErrKeyNotFound)
	wantErr(writeThrough(store, Path{"fav", "laterdir"}, "k", "v"), ErrKeyNotFound)
	wantErr(store.MakeDir("/fav/laterdir/sub"), ErrKeyNotFound)
	must(store.MakeDir("/planned"))
	must(writeThrough(store, Path{"fav"}, "later", "now"))
	if v, err := readThrough(store, Path{"fav", "laterdir"}, "x"); err != nil || v != "now" {
		t.Fatalf("after the target appeared: %q %v", v, err)
	}

	// loops fail with ErrLinkLoop, on reads and on writes
	must(store.MakeSymlink("/loop/a", "/loop/b"))
	must(store.MakeSymlink("/loop/b", "/loop/a"))
	_, err := store.GetLeaf("/loop/a", "k", false)
	wantErr(err, ErrLinkLoop)
	_, err = store.GetLeaf("/loop", "a", false)
	wantErr(err, ErrLinkLoop)
	wantErr(writeThrough(store, Path{"loop", "a"}, "k", "v"), ErrLinkLoop)
	_, err = store.ShowKeys("/loop/b")
	wantErr(err, ErrLinkLoop)
	must(store.MakeSymlink("/self", "/self"))
	_, err = store.ListDir("/self")
	wantErr(err, ErrLinkLoop)

	// exactly maxLinkHops links may be followed, as on Linux: l0 -> l1
	// -> ... -> l40 -> the key is 41 links from l0 and 40 from l1
	must(writeThrough(store, Path{"chain"}, "end", "reached"))
	for i := 0; i <= maxLinkHops; i++ {
		next := fmt.Sprintf("/chain/l%d", i+1)
		if i == maxLinkHops {
			next = "/chain/end"
		}
		must(store.MakeSymlink(Key(fmt.Sprintf("/chain/l%d", i)), Key(next)))
	}
	if v, err := readThrough(store, Path{"chain"}, "l1"); err != nil || v != "reached" {
		t.Fatalf("%v links: %q %v", maxLinkHops, v, err)
	}
	_, err = store.GetLeaf("/chain", "l0", false)
	wantErr(err, ErrLinkLoop)

	// a name holds one of: a key or a directory (or both), or a link
	wantErr(store.MakeSymlink("/universe/solarsystem/sun", "/x"), ErrNameInUse)
	wantErr(store.MakeSymlink("/universe/solarsystem", "/x"), ErrNameInUse)
	wantErr(store.MakeSymlink("/fav/sys", "/x"), ErrNameInUse)
	wantErr(store.MakeSymlink("/", "/x"), ErrBadPath)
	must(store.MakeDir("/elsewhere"))
	wantErr(store.MoveDir("/elsewhere", "/fav/sys"), ErrNameInUse)

	// DeleteDir and MoveDir act on directories, never on a link's name
	wantErr(store.DeleteDir("/fav/sys", true), ErrBadPath)
	wantErr(store.MoveDir("/fav/sys", "/fav/sys2"), ErrBadPath)
	if v, err := readThrough(store, sys, "sun"); err != nil || v == "" {
		t.Fatal("a refused DeleteDir of a link touched the target")
	}
	// but they follow links before the last segment
	must(store.MoveDir("/fav/sys/moons", "/fav/sys/satellites"))
	if got := listing(t, store, sys); fmt.Sprint(got) != "[satellites/]" {
		t.Fatalf("move through a link: ls %v = %q", sys, got)
	}
	// a move into itself through a link is refused
	wantErr(store.MoveDir("/universe", "/fav/sys/satellites/u"), ErrBadPath)

	// links are entries, not child directories: a non-recursive delete
	// of a directory holding only links and keys deletes them
	must(store.DeleteDir("/fav", false))
	if _, err := store.ListDir("/fav"); err != ErrKeyNotFound {
		t.Fatalf("after deleting /fav: %v", err)
	}
	if v, _ := readThrough(store, sys, "sun"); v == "" {
		t.Fatal("deleting a directory of links deleted a target")
	}

	// links move with their directory and keep their (absolute) targets
	must(store.MakeSymlink("/box/in/star", "/universe/solarsystem/sun"))
	must(store.MoveDir("/box", "/crate"))
	if v, err := readThrough(store, Path{"crate", "in"}, "star"); err != nil || v == "" {
		t.Fatalf("a moved link: %q %v", v, err)
	}
	// and a recursive delete takes them
	must(store.DeleteDir("/crate", true))
	if _, err := store.GetLeaf("/crate/in", "star", false); err != ErrKeyNotFound {
		t.Fatalf("a link survived a recursive delete: %v", err)
	}

	// a link to the root lists the root; as a key it finds nothing
	must(store.MakeSymlink("/top", "/"))
	if got := listing(t, store, Path{"top"}); len(got) == 0 {
		t.Fatal("a link to the root lists nothing")
	}
	if _, err := store.GetLeaf("/", "top", false); err != ErrKeyNotFound {
		t.Fatalf("read of a key link to the root: %v", err)
	}

	// links survive a snapshot
	clone := store.clone()
	defer clone.Close()
	if v, err := readThrough(clone, Path{"top", "universe", "solarsystem"}, "sun"); err != nil || v == "" {
		t.Fatalf("a cloned store follows links: %q %v", v, err)
	}

	// deleting the root's contents takes the root's links too
	must(store.DeleteDir("/", true))
	if got := listing(t, store, nil); len(got) != 0 {
		t.Fatalf("after deleting everything, / lists %q", got)
	}
}

// linkOracle models directories, keys and links in maps, and resolves
// links by walking every path from the root (the store first looks a path
// up literally, relying on invariant I1).
type linkOracle struct {
	dirs  map[string]Path
	keys  map[string]map[Key]string
	links map[string]map[Key]Path
}

type resolveFail int

const (
	resolvedOK resolveFail = iota
	resolvedDangling
	resolvedLoop
)

func newLinkOracle() *linkOracle {
	return &linkOracle{dirs: map[string]Path{"/": nil}, keys: map[string]map[Key]string{}, links: map[string]map[Key]Path{}}
}

func (o *linkOracle) isDir(p Path) bool { _, ok := o.dirs[p.String()]; return ok }

func (o *linkOracle) link(dir Path, name Key) (Path, bool) {
	t, ok := o.links[dir.String()][name]
	return t, ok
}

func (o *linkOracle) mkdir(p Path) {
	for i := 0; i <= len(p); i++ {
		o.dirs[p[:i].String()] = append(Path(nil), p[:i]...)
	}
}

// dir resolves p: the real path, whether it is a directory, or why not.
func (o *linkOracle) dir(p Path, hops *int) (Path, bool, resolveFail) {
	var cur Path
	for i, seg := range p {
		child := cur.Child(seg)
		if o.isDir(child) {
			cur = child
			continue
		}
		target, ok := o.link(cur, seg)
		if !ok {
			return append(child, p[i+1:]...), false, resolvedOK
		}
		if *hops++; *hops > maxLinkHops {
			return nil, false, resolvedLoop
		}
		real, isDir, fail := o.dir(target, hops)
		if fail != resolvedOK {
			return nil, false, fail
		}
		if !isDir {
			return nil, false, resolvedDangling
		}
		cur = real
	}
	return cur, true, resolvedOK
}

func (o *linkOracle) leaf(p Path, key Key) (Path, Key, resolveFail) {
	hops := 0
	d, _, fail := o.dir(p, &hops)
	for fail == resolvedOK {
		if _, ok := o.keys[d.String()][key]; ok {
			return d, key, resolvedOK
		}
		target, ok := o.link(d, key)
		if !ok {
			return d, key, resolvedOK
		}
		if hops++; hops > maxLinkHops {
			return nil, "", resolvedLoop
		}
		if target.IsRoot() {
			return nil, "", resolvedDangling
		}
		var isDir bool
		d, isDir, fail = o.dir(target.Parent(), &hops)
		if fail == resolvedOK && !isDir {
			fail = resolvedDangling
		}
		key = target[len(target)-1]
	}
	return nil, "", fail
}

func (o *linkOracle) removeSubtree(p Path) {
	for s, d := range o.dirs {
		if p.Contains(d) {
			delete(o.keys, s)
			delete(o.links, s)
			if !d.IsRoot() {
				delete(o.dirs, s)
			}
		}
	}
}

// failErr checks that err is what resolution failing as fail gives.
func failErr(t *testing.T, what string, err error, fail resolveFail) {
	t.Helper()
	switch fail {
	case resolvedLoop:
		if !errors.Is(err, ErrLinkLoop) {
			t.Fatalf("%v: %v; want a link loop", what, err)
		}
	case resolvedDangling:
		if !errors.Is(err, ErrKeyNotFound) {
			t.Fatalf("%v: %v; want not found (a dangling link)", what, err)
		}
	}
}

func (o *linkOracle) checkAgainst(t *testing.T, store *KVStore, step int) {
	t.Helper()
	n := 0
	for range store.All() {
		n++
	}
	if n != len(o.dirs) {
		t.Fatalf("step %d: store has %d directories; oracle %d", step, n, len(o.dirs))
	}
	for s, p := range o.dirs {
		var want []string
		for _, d := range o.dirs {
			if len(d) == len(p)+1 && p.Contains(d) {
				want = append(want, string(d[len(p)])+"/")
			}
		}
		for name, target := range o.links[s] {
			want = append(want, string(name)+"->"+target.String())
		}
		sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
		// ListDir sorts by name; the oracle's "/" and "->" suffixes sort
		// the same for these one-letter names
		if got := listing(t, store, p); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("step %d: ls %v = %q; want %q", step, p, got, want)
		}
		var wantKeys []string
		for k, v := range o.keys[s] {
			wantKeys = append(wantKeys, string(k)+"="+v)
		}
		sort.Strings(wantKeys)
		if got := keysOf(t, store, p); fmt.Sprint(got) != fmt.Sprint(wantKeys) {
			t.Fatalf("step %d: keys of %v = %q; want %q", step, p, got, wantKeys)
		}
	}
}

// Random writes, reads, mkdirs, links, deletes and recursive deletes on
// a namespace of three names, so links, keys and directories collide and
// loops and dangling links are common, give the results the oracle
// predicts; after every step every directory, link and key matches.
func TestKVStoreSymlinksAgainstOracle(t *testing.T) {
	allowBacklinksForTest(t)
	r := mathrand.New(mathrand.NewSource(3))
	name := func() Key { return Key([]string{"a", "b", "c"}[r.Intn(3)]) }
	path := func() (p Path) {
		for i := r.Intn(4); i > 0; i-- {
			p = append(p, name())
		}
		return
	}
	store := newKVStore()
	defer store.Close()
	o := newLinkOracle()
	counts := map[string]int{}
	for step := 0; step < 4000; step++ {
		p, key := path(), name()
		switch op := r.Intn(12); {
		case op < 3: // write through links
			val := fmt.Sprint(step)
			err := writeThrough(store, p, key, val)
			d, k, fail := o.leaf(p, key)
			what := fmt.Sprintf("step %d: write %v %q", step, p, key)
			if fail != resolvedOK {
				failErr(t, what, err, fail)
				counts["write refused"]++
				break
			}
			if err != nil {
				t.Fatalf("%v: %v", what, err)
			}
			o.mkdir(d)
			if o.keys[d.String()] == nil {
				o.keys[d.String()] = map[Key]string{}
			}
			o.keys[d.String()][k] = val
			counts["write"]++
		case op < 5: // read through links
			v, err := readThrough(store, p, key)
			d, k, fail := o.leaf(p, key)
			what := fmt.Sprintf("step %d: read %v %q", step, p, key)
			if fail != resolvedOK {
				if fail == resolvedDangling {
					fail = resolvedOK // a read of a dangling link finds nothing
					if err != ErrKeyNotFound {
						t.Fatalf("%v: %v; want not found", what, err)
					}
				}
				failErr(t, what, err, fail)
				counts["read failed"]++
				break
			}
			want, ok := o.keys[d.String()][k]
			if !ok && err != ErrKeyNotFound || ok && (err != nil || v != want) {
				t.Fatalf("%v: %q %v; want %q %v", what, v, err, want, ok)
			}
			counts["read"]++
		case op == 5:
			err := store.MakeDir(p.Text())
			hops := 0
			d, _, fail := o.dir(p, &hops)
			if fail != resolvedOK {
				failErr(t, fmt.Sprintf("step %d: mkdir %v", step, p), err, fail)
				break
			}
			if err != nil {
				t.Fatalf("step %d: mkdir %v: %v", step, p, err)
			}
			o.mkdir(d)
		case op < 9: // make a link
			lp := append(path(), name())
			target := path()
			if r.Intn(2) == 0 {
				target = append(target, name())
			}
			err := store.MakeSymlink(lp.Text(), target.Text())
			hops := 0
			d, isDir, fail := o.dir(lp.Parent(), &hops)
			what := fmt.Sprintf("step %d: ln -s %v %v", step, target, lp)
			if fail != resolvedOK {
				failErr(t, what, err, fail)
				break
			}
			n := lp[len(lp)-1]
			_, isKey := o.keys[d.String()][n]
			_, isLink := o.link(d, n)
			if isDir && (o.isDir(d.Child(n)) || isKey || isLink) {
				if !errors.Is(err, ErrNameInUse) {
					t.Fatalf("%v: %v; want name in use", what, err)
				}
				counts["link refused"]++
				break
			}
			if err != nil {
				t.Fatalf("%v: %v", what, err)
			}
			o.mkdir(d)
			if o.links[d.String()] == nil {
				o.links[d.String()] = map[Key]Path{}
			}
			o.links[d.String()][n] = target
			counts["link"]++
		case op < 11: // delete a key, or a link, by name
			err := deleteKey(store, p, key)
			hops := 0
			d, isDir, fail := o.dir(p, &hops)
			if fail == resolvedLoop {
				failErr(t, fmt.Sprintf("step %d: del %v %q", step, p, key), err, fail)
				break
			}
			if err != nil {
				t.Fatalf("step %d: del %v %q: %v", step, p, key, err)
			}
			if fail == resolvedOK && isDir {
				delete(o.keys[d.String()], key)
				delete(o.links[d.String()], key)
			}
		default: // rmdir -r
			err := store.DeleteDir(p.Text(), true)
			what := fmt.Sprintf("step %d: rmdir -r %v", step, p)
			if p.IsRoot() {
				if err != nil {
					t.Fatalf("%v: %v", what, err)
				}
				o.removeSubtree(nil)
				break
			}
			hops := 0
			d, isDir, fail := o.dir(p.Parent(), &hops)
			if fail == resolvedLoop {
				failErr(t, what, err, fail)
				break
			}
			n := p[len(p)-1]
			_, isLink := o.link(d, n)
			switch {
			case fail != resolvedOK || !isDir:
				if err != nil {
					t.Fatalf("%v: %v; want a no-op", what, err)
				}
			case o.isDir(d.Child(n)):
				if err != nil {
					t.Fatalf("%v: %v", what, err)
				}
				o.removeSubtree(d.Child(n))
				counts["rmdir"]++
			case isLink:
				if !errors.Is(err, ErrBadPath) {
					t.Fatalf("%v: %v; want refusal of a link", what, err)
				}
			default:
				if err != nil {
					t.Fatalf("%v: %v; want a no-op", what, err)
				}
			}
		}
		o.checkAgainst(t, store, step)
	}
	t.Logf("operations: %v", counts)
	for _, c := range []string{"write", "write refused", "read", "read failed", "link", "link refused", "rmdir"} {
		if counts[c] < 20 {
			t.Fatalf("the random walk rarely reached %q: %v", c, counts)
		}
	}
	clone := store.clone()
	defer clone.Close()
	o.checkAgainst(t, clone, -1)
}

// Resolve and Readlink, and a walk that follows links over a tree with
// a cycle (see "Resolving a path and reading a link" in KEYSPACE.md).
func TestKVStoreResolveAndReadlink(t *testing.T) {
	allowBacklinksForTest(t)
	store := newKVStore()
	defer store.Close()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(store.MakeDir("/a/b"))
	must(writeThrough(store, Path{"a"}, "k", "v"))
	must(writeThrough(store, Path{"a", "b"}, "x", "1"))
	must(store.MakeDir("/a/both"))                        // a directory ...
	must(writeThrough(store, Path{"a"}, "both", "a key")) // ... and a key, one name
	must(store.MakeSymlink("/l", "/a/b"))
	must(store.MakeSymlink("/a/kl", "/a/k"))
	must(store.MakeSymlink("/a/b/up", "/a")) // a cycle: /a/b/up/b/up/...
	must(store.MakeSymlink("/loop1", "/loop2"))
	must(store.MakeSymlink("/loop2", "/loop1"))
	must(store.MakeSymlink("/dang", "/nowhere"))

	for _, c := range []struct {
		path, real, vtype string
		err               error
	}{
		{"", "/", VtypeDir, nil},
		{"/", "/", VtypeDir, nil},
		{"/a/b", "/a/b", VtypeDir, nil},
		{"/l", "/a/b", VtypeDir, nil},            // a link as the last segment
		{"/l/up/b", "/a/b", VtypeDir, nil},       // links along the way
		{"/l/up/b/up/b/up", "/a", VtypeDir, nil}, // round the cycle
		{"/l/x", "/a/b/x", VtypeKey, nil},        // a key through a linked directory
		{"/a/k", "/a/k", VtypeKey, nil},          // a key
		{"/a/kl", "/a/k", VtypeKey, nil},         // a link to a key
		{"/a/both", "/a/both", VtypeDir, nil},    // the directory wins
		{"/nothing", "", "", ErrKeyNotFound},     // nothing
		{"/a/nothing/deeper", "", "", ErrKeyNotFound},
		{"/a/k/below", "", "", ErrKeyNotFound}, // a key is not a directory
		{"/dang", "", "", ErrKeyNotFound},      // a dangling link
		{"/dang/x", "", "", ErrKeyNotFound},    // below a dangling link
		{"/loop1", "", "", ErrLinkLoop},        // a loop
		{"/loop1/x", "", "", ErrLinkLoop},
	} {
		real, vtype, err := store.Resolve(Key(c.path))
		if c.err != nil {
			if !errors.Is(err, c.err) || real != "" || vtype != "" {
				t.Fatalf("Resolve(%q) = %q %q %v; want error %v", c.path, real, vtype, err, c.err)
			}
			continue
		}
		if err != nil || string(real) != c.real || vtype != c.vtype {
			t.Fatalf("Resolve(%q) = %q %q %v; want %q %q", c.path, real, vtype, err, c.real, c.vtype)
		}
	}

	for _, c := range []struct {
		path, name, target string
		err                error
	}{
		{"/", "l", "/a/b", nil},
		{"/l", "up", "/a", nil},        // through a linked directory
		{"/a", "kl", "/a/k", nil},      // a link to a key, not followed
		{"/", "dang", "/nowhere", nil}, // a dangling link has a target
		{"/", "loop1", "/loop2", nil},  // and so does a loop
		{"/a", "k", "", ErrNotSymlink}, // a key
		{"/a", "b", "", ErrNotSymlink}, // a directory
		{"/a", "none", "", ErrKeyNotFound},
		{"/none", "x", "", ErrKeyNotFound},
		{"/dang", "x", "", ErrKeyNotFound},
		{"/loop1", "x", "", ErrLinkLoop},
	} {
		target, err := store.Readlink(Key(c.path), Key(c.name))
		if c.err != nil {
			if !errors.Is(err, c.err) || target != "" {
				t.Fatalf("Readlink(%q, %q) = %q %v; want error %v", c.path, c.name, target, err, c.err)
			}
			continue
		}
		if err != nil || string(target) != c.target {
			t.Fatalf("Readlink(%q, %q) = %q %v; want %q", c.path, c.name, target, err, c.target)
		}
	}

	// The walk KEYSPACE.md sketches: follow every link, and skip a real
	// path already visited. It must end, and visit each directory once.
	visits := map[string]int{}
	var keys []string
	var walk func(p Path)
	walk = func(p Path) {
		real, vtype, err := store.Resolve(p.Text())
		if err != nil { // dangling, or a loop
			return
		}
		if vtype != VtypeDir {
			keys = append(keys, string(real))
			return
		}
		visits[string(real)]++
		if visits[string(real)] > 1 {
			return
		}
		rp, err := ParsePath(string(real))
		if err != nil {
			t.Fatal(err)
		}
		scan, err := store.ListDir(real)
		if err != nil {
			t.Fatal(err)
		}
		for name := range scan.Ascend() {
			walk(rp.Child(name))
		}
	}
	walk(nil)
	var dirs []string
	for d := range visits {
		dirs = append(dirs, d)
	}
	sort.Strings(dirs)
	if fmt.Sprint(dirs) != "[/ /a /a/b /a/both]" {
		t.Fatalf("the walk visited %q", dirs)
	}
	// "/" once from the start; /a also through up, /a/b also through l.
	if visits["/"] != 1 || visits["/a"] != 2 || visits["/a/b"] != 2 || visits["/a/both"] != 1 {
		t.Fatalf("visit counts %v", visits)
	}
	if fmt.Sprint(keys) != "[/a/k]" {
		t.Fatalf("keys reached through links: %q", keys)
	}
}
