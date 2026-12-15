package tube

import (
	"bytes"
	"errors"
	"fmt"
	mathrand "math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/glycerine/rpc_hybrid/tube/leased"
	"github.com/glycerine/yogadb"
)

func TestParsePathAndString(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want Path
		text string
	}{
		{"", nil, "/"},
		{"/", nil, "/"},
		{"a", Path{"a"}, "/a"},
		{"/a/b/c", Path{"a", "b", "c"}, "/a/b/c"},
		{"universe/solarsystem", Path{"universe", "solarsystem"}, "/universe/solarsystem"},
		{`a\/b/c`, Path{"a/b", "c"}, `/a\/b/c`},
		{`back\\slash`, Path{`back\slash`}, `/back\\slash`},
		{"nul\x00byte/x", Path{"nul\x00byte", "x"}, "/nul\x00byte/x"},
	} {
		got, err := ParsePath(tc.in)
		if err != nil {
			t.Fatalf("ParsePath(%q): %v", tc.in, err)
		}
		if !got.Equal(tc.want) {
			t.Fatalf("ParsePath(%q) = %q; want %q", tc.in, got, tc.want)
		}
		if s := got.String(); s != tc.text {
			t.Fatalf("Path(%q).String() = %q; want %q", got, s, tc.text)
		}
		again, err := ParsePath(got.String())
		if err != nil || !again.Equal(got) {
			t.Fatalf("round trip of %q: got %q, %v", got.String(), again, err)
		}
	}
	for _, bad := range []string{"a//b", "a/", "//", `a\b`, `a\`, "/a//"} {
		if _, err := ParsePath(bad); !errors.Is(err, ErrBadPath) {
			t.Fatalf("ParsePath(%q) = %v; want ErrBadPath", bad, err)
		}
	}
}

func TestPathRelations(t *testing.T) {
	p := Path{"a", "b"}
	if !p.Parent().Equal(Path{"a"}) || !Path(nil).Parent().IsRoot() {
		t.Fatal("Parent")
	}
	c := p.Child("c")
	if !c.Equal(Path{"a", "b", "c"}) || !p.Equal(Path{"a", "b"}) {
		t.Fatal("Child changed its receiver or built the wrong path")
	}
	if !p.Contains(c) || !p.Contains(p) || c.Contains(p) || !Path(nil).Contains(p) || p.Contains(Path{"a", "bb"}) {
		t.Fatal("Contains")
	}
}

// rowToken is one element of the order the row encoding must keep: the
// path segment by segment, then the marker, a leaf, a link, or a child
// segment.
type rowToken struct {
	kind  int // 0 marker, 1 leaf key, 2 link name, 3 path segment
	bytes string
}

func rowTokens(p Path, kind rowKind, key Key) (toks []rowToken) {
	for _, seg := range p {
		toks = append(toks, rowToken{3, string(seg)})
	}
	switch kind {
	case rowMarker:
		return append(toks, rowToken{0, ""})
	case rowLink:
		return append(toks, rowToken{2, string(key)})
	}
	return append(toks, rowToken{1, string(key)})
}

func compareTokens(a, b []rowToken) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i].kind != b[i].kind {
			return a[i].kind - b[i].kind
		}
		if c := strings.Compare(a[i].bytes, b[i].bytes); c != 0 {
			return c
		}
	}
	return len(a) - len(b)
}

// randomName draws from a tiny alphabet that includes the bytes the
// encoding must escape or tell apart: 0x00, 0x01, 0x02, 0xff and '/'.
func randomName(r *mathrand.Rand, allowEmpty bool) Key {
	alphabet := []byte{0x00, 0x01, 0x02, 0xff, 'a', 'b', '/'}
	n := r.Intn(3)
	if !allowEmpty && n == 0 {
		n = 1
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = alphabet[r.Intn(len(alphabet))]
	}
	return Key(b)
}

func randomPath(r *mathrand.Rand) (p Path) {
	for i := r.Intn(4); i > 0; i-- {
		p = append(p, randomName(r, false))
	}
	return
}

// Row keys sort as (path segment by segment, then marker < leaves <
// links < children, then key or name); they decode back to what made them; and every
// group the store scans is the key range the encoding promises.
func TestRowEncodingOrderAndRanges(t *testing.T) {
	r := mathrand.New(mathrand.NewSource(1))
	type row struct {
		p    Path
		kind rowKind
		key  Key
		enc  string
	}
	var rows []row
	for i := 0; i < 3000; i++ {
		p := randomPath(r)
		switch r.Intn(4) {
		case 0:
			rows = append(rows, row{p, rowMarker, "", dirMarkerRow(p)})
		case 1:
			k := randomName(r, true)
			rows = append(rows, row{p, rowLink, k, linkRow(p, k)})
		default:
			k := randomName(r, true)
			rows = append(rows, row{p, rowLeaf, k, leafRow(p, k)})
		}
	}
	for _, x := range rows {
		p, kind, key, ok := decodeRow(x.enc)
		if !ok || !p.Equal(x.p) || kind != x.kind || key != x.key {
			t.Fatalf("decodeRow(%q) = %q %v %q %v; want %q %v %q", x.enc, p, kind, key, ok, x.p, x.kind, x.key)
		}
		if x.enc < kvRowPrefix || x.enc >= kvRowEnd {
			t.Fatalf("row %q outside the tree's range", x.enc)
		}
	}
	for i := 0; i < 20000; i++ {
		a, b := rows[r.Intn(len(rows))], rows[r.Intn(len(rows))]
		want := compareTokens(rowTokens(a.p, a.kind, a.key), rowTokens(b.p, b.kind, b.key))
		got := strings.Compare(a.enc, b.enc)
		if (want < 0) != (got < 0) || (want == 0) != (got == 0) {
			t.Fatalf("order of %q vs %q: encoded %v, want %v", a.enc, b.enc, got, want)
		}
	}
	for i := 0; i < 2000; i++ {
		x, d := rows[r.Intn(len(rows))], randomPath(r)
		inSubtree := x.enc >= subtreeStart(d) && x.enc < subtreeEnd(d)
		if inSubtree != d.Contains(x.p) {
			t.Fatalf("row %q in subtree range of %q: %v; contains: %v", x.enc, d, inSubtree, d.Contains(x.p))
		}
		inLeaves := x.enc >= leafRowBase(d) && x.enc < leafRowsEnd(d)
		if inLeaves != (x.kind == rowLeaf && x.p.Equal(d)) {
			t.Fatalf("row %q in leaf range of %q: %v", x.enc, d, inLeaves)
		}
		inLinks := x.enc >= linkRowBase(d) && x.enc < linkRowsEnd(d)
		if inLinks != (x.kind == rowLink && x.p.Equal(d)) {
			t.Fatalf("row %q in link range of %q: %v", x.enc, d, inLinks)
		}
		inChildren := x.enc >= linkRowsEnd(d) && x.enc < subtreeEnd(d)
		if inChildren != (len(x.p) > len(d) && d.Contains(x.p)) {
			t.Fatalf("row %q in children range of %q: %v", x.enc, d, inChildren)
		}
		if inChildren {
			name, ok := firstSegmentAfter(x.enc, subtreeStart(d))
			if !ok || name != x.p[len(d)] {
				t.Fatalf("firstSegmentAfter(%q, %q) = %q %v; want %q", x.enc, d, name, ok, x.p[len(d)])
			}
		}
	}
	for _, other := range []string{parApplicationKey, "", "K", "K\x00", "K\x00\x01", "Kab", "L"} {
		if _, _, _, ok := decodeRow(other); ok {
			t.Fatalf("decodeRow accepted %q", other)
		}
	}
	if parApplicationKey >= kvRowPrefix && parApplicationKey < kvRowEnd {
		t.Fatal("the PAR checkpoint row lies inside the key-value tree")
	}
}

// kvOracle is the key-value tree as maps: the model the store is
// checked against.
type kvOracle struct {
	dirs map[string]Path           // Path.String() -> path, root included
	keys map[string]map[Key][]byte // directory -> key -> value
}

func newKVOracle() *kvOracle {
	return &kvOracle{dirs: map[string]Path{"/": nil}, keys: map[string]map[Key][]byte{}}
}

func (o *kvOracle) mkdir(p Path) {
	for i := 0; i <= len(p); i++ {
		o.dirs[p[:i].String()] = append(Path(nil), p[:i]...)
	}
}

func (o *kvOracle) exists(p Path) bool { _, ok := o.dirs[p.String()]; return ok }

func (o *kvOracle) children(p Path) (names []Key) {
	for _, d := range o.dirs {
		if len(d) == len(p)+1 && p.Contains(d) {
			names = append(names, d[len(p)])
		}
	}
	sort.Slice(names, func(i, j int) bool { return names[i] < names[j] })
	return
}

func (o *kvOracle) remove(p Path, recursive bool) {
	for s, d := range o.dirs {
		if (recursive && p.Contains(d)) || d.Equal(p) {
			delete(o.keys, s)
			if !d.IsRoot() {
				delete(o.dirs, s)
			}
		}
	}
}

func (o *kvOracle) move(from, to Path) {
	var moved []Path
	for _, d := range o.dirs {
		if from.Contains(d) {
			moved = append(moved, d)
		}
	}
	o.mkdir(to.Parent())
	for _, d := range moved {
		nd := append(append(Path(nil), to...), d[len(from):]...)
		o.dirs[nd.String()] = nd
		if ks, ok := o.keys[d.String()]; ok {
			o.keys[nd.String()] = ks
		}
		delete(o.dirs, d.String())
		delete(o.keys, d.String())
	}
}

// checkAgainst compares every directory and key of store with o, and
// checks invariant I1: every marker's parent directory exists.
func (o *kvOracle) checkAgainst(t *testing.T, store *KVStore, step int) {
	t.Helper()
	var got []string
	for text, dir := range store.All() {
		got = append(got, string(text))
		p := dir.path
		if !o.exists(p) {
			t.Fatalf("step %d: store has directory %q the oracle lacks", step, p)
		}
		if !p.IsRoot() {
			if _, err := store.ListDir(p.Parent().Text()); err != nil {
				t.Fatalf("step %d: I1: parent of %q missing: %v", step, p, err)
			}
		}
	}
	if len(got) != len(o.dirs) {
		t.Fatalf("step %d: store has %d directories %q; oracle has %d", step, len(got), got, len(o.dirs))
	}
	for s, p := range o.dirs {
		scan, err := store.ListDir(p.Text())
		if err != nil {
			t.Fatalf("step %d: ListDir(%q): %v", step, s, err)
		}
		var names []Key
		for name := range scan.Ascend() {
			names = append(names, name)
		}
		if want := o.children(p); fmt.Sprintf("%q", names) != fmt.Sprintf("%q", want) {
			t.Fatalf("step %d: children of %q = %q; want %q", step, s, names, want)
		}
		keys, err := store.ShowKeys(p.Text())
		if err != nil {
			t.Fatalf("step %d: ShowKeys(%q): %v", step, s, err)
		}
		if keys.Size() != len(o.keys[s]) {
			t.Fatalf("step %d: %q holds %d keys; want %d", step, s, keys.Size(), len(o.keys[s]))
		}
		for k, lf := range keys.Ascend() {
			if v, ok := o.keys[s][k]; !ok || !bytes.Equal(v, lf.Value) {
				t.Fatalf("step %d: %q key %q = %q; oracle %q %v", step, s, k, lf.Value, v, ok)
			}
		}
	}
}

// Random directory and key operations on paths drawn from a tiny
// alphabet, so they collide often, give the same results on the store
// and on the oracle; after each one every directory, child list and key
// matches.
func TestKVStoreDirectoriesAgainstOracle(t *testing.T) {
	r := mathrand.New(mathrand.NewSource(2))
	store := newKVStore()
	defer store.Close()
	o := newKVOracle()
	for step := 0; step < 1500; step++ {
		p := randomPath(r)
		switch op := r.Intn(10); {
		case op < 4: // put a leaf, making its directories
			k := randomName(r, true)
			v := []byte(fmt.Sprint(step))
			if err := store.PutLeaf(p.Text(), leased.NewLeaf(string(k), v, "")); err != nil {
				t.Fatalf("step %d: PutLeaf: %v", step, err)
			}
			o.mkdir(p)
			if o.keys[p.String()] == nil {
				o.keys[p.String()] = map[Key][]byte{}
			}
			o.keys[p.String()][k] = v
		case op == 4: // delete a leaf that may not exist
			k := randomName(r, true)
			if err := store.DeleteLeaf(p.Text(), k); err != nil {
				t.Fatalf("step %d: DeleteLeaf: %v", step, err)
			}
			delete(o.keys[p.String()], k)
		case op == 5:
			if err := store.MakeDir(p.Text()); err != nil {
				t.Fatalf("step %d: MakeDir: %v", step, err)
			}
			o.mkdir(p)
		case op == 6, op == 7:
			recursive := op == 7
			err := store.DeleteDir(p.Text(), recursive)
			wantRefused := o.exists(p) && !recursive && len(o.children(p)) > 0
			if wantRefused != errors.Is(err, ErrDirHasChildren) || (!wantRefused && err != nil) {
				t.Fatalf("step %d: DeleteDir(%q, %v): %v; want refusal: %v", step, p, recursive, err, wantRefused)
			}
			if !wantRefused && o.exists(p) {
				o.remove(p, recursive)
			}
		default:
			to := randomPath(r)
			err := store.MoveDir(p.Text(), to.Text())
			wantOK := p.Equal(to) && !p.IsRoot() ||
				!p.IsRoot() && !to.IsRoot() && !p.Contains(to) && o.exists(p) && !o.exists(to)
			if wantOK != (err == nil) {
				t.Fatalf("step %d: MoveDir(%q, %q): %v; want success: %v", step, p, to, err, wantOK)
			}
			if wantOK && !p.Equal(to) {
				o.move(p, to)
			}
		}
		o.checkAgainst(t, store, step)
	}
	// the portable image (rows) carries the whole tree: a clone, and a
	// store opened from the clone's image, both match the oracle
	clone := store.clone()
	defer clone.Close()
	o.checkAgainst(t, clone, -1)
	image := &KVStore{Rows: cloneRows(clone.Rows), SnapshotValid: true}
	panicOn(image.Open("", true))
	defer image.Close()
	o.checkAgainst(t, image, -2)
}

func TestKVStoreDirectoryEdges(t *testing.T) {
	store := newKVStore()
	defer store.Close()

	// a missing directory is "not found"; an empty one lists nothing
	if _, err := store.ShowKeys("a"); err != ErrKeyNotFound {
		t.Fatalf("ShowKeys of a missing directory: %v", err)
	}
	if err := store.MakeDir("a/b/c"); err != nil {
		t.Fatal(err)
	}
	for _, d := range []Key{"a", "a/b", "a/b/c", "/a/b/c"} {
		scan, err := store.ShowKeys(d)
		if err != nil || scan.Size() != 0 {
			t.Fatalf("empty directory %q: %v %v", d, scan.Size(), err)
		}
	}

	// the root holds keys, and a key and a directory may share a name
	if err := store.PutLeaf("", leased.NewLeaf("a", []byte("root key"), "")); err != nil {
		t.Fatal(err)
	}
	lf, err := store.GetLeaf("/", "a", false)
	if err != nil || string(lf.Value) != "root key" {
		t.Fatalf("root key: %v %v", lf, err)
	}
	scan, err := store.ListDir("")
	if err != nil || scan.Size() != 1 {
		t.Fatalf("root's directories: %v %v", scan.Size(), err)
	}

	// a deep move keeps leaves, and refuses moving into itself
	if err := store.PutLeaf("a/b/c", leased.NewLeaf("k", []byte("deep"), "")); err != nil {
		t.Fatal(err)
	}
	if err := store.MoveDir("a", "a/b/z"); !errors.Is(err, ErrBadPath) {
		t.Fatalf("move into itself: %v", err)
	}
	if err := store.MoveDir("a/b", "x/y"); err != nil {
		t.Fatal(err)
	}
	if lf, err := store.GetLeaf("x/y/c", "k", false); err != nil || string(lf.Value) != "deep" {
		t.Fatalf("moved leaf: %v %v", lf, err)
	}
	if _, err := store.ShowKeys("a/b"); err != ErrKeyNotFound {
		t.Fatalf("old place after move: %v", err)
	}
	if _, err := store.ShowKeys("a"); err != nil {
		t.Fatalf("the moved directory's parent must stay: %v", err)
	}

	// deleting the root empties it but keeps the PAR checkpoint row
	if err := store.session().Update(func(tx *yogadb.WriteTx) error {
		_, err := tx.Put(parApplicationKey, []byte("checkpoint"), 0)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteDir("", false); !errors.Is(err, ErrDirHasChildren) {
		t.Fatalf("non-recursive delete of a root with directories: %v", err)
	}
	if err := store.DeleteDir("/", true); err != nil {
		t.Fatal(err)
	}
	if store.Len() != 0 {
		t.Fatalf("%d leaves left after deleting the root", store.Len())
	}
	if scan, err := store.ListDir(""); err != nil || scan.Size() != 0 {
		t.Fatalf("root after delete: %v %v", scan.Size(), err)
	}
	if v, found, _, _, err := store.session().Get(parApplicationKey); err != nil || !found || string(v) != "checkpoint" {
		t.Fatalf("deleting the root removed the PAR checkpoint row: %v %v", found, err)
	}

	// paths that do not parse, and keys too long to store, are refused
	if err := store.MakeDir("a//b"); !errors.Is(err, ErrBadPath) {
		t.Fatalf("bad path: %v", err)
	}
	long := Key(strings.Repeat("x", 1100))
	deep := Path{long, long}
	if err := store.PutLeaf(deep.Text(), leased.NewLeaf("k", nil, "")); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("over-long path: %v", err)
	}
	if err := store.MakeDir(deep.Text()); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("over-long directory: %v", err)
	}
	if _, err := store.ShowKeys(Path{long}.Text()); err != ErrKeyNotFound {
		t.Fatalf("a refused write left a directory behind: %v", err)
	}
}
