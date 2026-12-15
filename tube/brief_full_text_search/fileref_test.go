package brief

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/yogadb"
)

// keysWith is the store's keys that begin with prefix.
func keysWith(sess *Session, s *Shard, prefix string) []string {
	var out []string
	sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
		tx.AscendRange(prefix, prefix+"\xff", func(k string, _ []byte, _ uint64, _ yogadb.HLC) bool {
			out = append(out, k)
			return true
		})
		return nil
	})
	return out
}

// writeText writes a text file of about n bytes, holding word, and
// returns its absolute path.
func writeText(t *testing.T, dir, name, word string, n int) string {
	t.Helper()
	p := filepath.Join(dir, name)
	body := word + " " + strings.Repeat("filler text line\n", n/17)
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func byRefShard(t *testing.T, uuid string) *Shard {
	t.Helper()
	s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: uuid, KeepOps: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func searchCount(t *testing.T, s *Shard, word string) uint64 {
	t.Helper()
	return uint64(len(search(t, s, word)))
}

func waitIndexed(t *testing.T, s *Shard, seq uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := s.WaitIndexed(ctx, seq); err != nil {
		t.Fatal(err)
	}
}

// A document written by path keeps the file's path, size, mtime and
// hash under f/<seq>, not its body under v/<seq>; it reads back as the
// same source brief copyin would have stored, and is searchable.
func TestFileRef_StoresThePathNotTheBody(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	dir := t.TempDir()
	p := writeText(t, dir, "a.txt", "zebra", 1<<20)
	s := byRefShard(t, "u1")
	r, err := FileRefDoc(p, "a.txt")
	if err != nil {
		t.Fatal(err)
	}
	if r.Ref == nil || r.Ref.Path != p || r.Ref.Size != 1<<20/17*17+6 {
		t.Fatalf("ref %+v", r.Ref)
	}
	mustApply(sess, t, s, 1, r)
	if v, f := keysWith(sess, s, "v/"), keysWith(sess, s, "f/"); len(v) != 0 || len(f) != 1 {
		t.Fatalf("v/ keys %v, f/ keys %v; want none and one", v, f)
	}
	if got := storedBytes(sess, s); got > 16<<10 {
		t.Fatalf("a 1 MB file stored by path takes %d bytes", got)
	}
	cp, ok := fileDoc(p, "a.txt")
	if !ok {
		t.Fatal("fileDoc")
	}
	if cp.ID != r.ID {
		t.Fatalf("id %s, copyin's %s", r.ID, cp.ID)
	}
	d, err := s.Get(sess, r.ID)
	if err != nil || d == nil {
		t.Fatalf("get: %v", err)
	}
	if string(d.Source) != string(cp.Source) || d.FileErr() != nil {
		t.Fatalf("source read back differs from copyin's (%v)", d.FileErr())
	}
	waitIndexed(t, s, 1)
	if n := searchCount(t, s, "zebra"); n != 1 {
		t.Fatalf("search zebra: %d hits", n)
	}
}

// Indexing a file again after it changed does not read the old
// version's file (it no longer holds that version); the op log still
// ships, and the old version reads back without its body.
func TestFileRef_ReindexChangedFile(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	dir := t.TempDir()
	p := writeText(t, dir, "a.txt", "zebra", 4096)
	s := byRefShard(t, "u1")
	r1, _ := FileRefDoc(p, "a.txt")
	mustApply(sess, t, s, 1, r1)
	writeText(t, dir, "a.txt", "yak", 8192)
	r2, err := FileRefDoc(p, "a.txt")
	if err != nil {
		t.Fatal(err)
	}
	_, res := mustApply(sess, t, s, 1, r2)
	if res[0].Status != 200 || res[0].Version != 2 {
		t.Fatalf("re-index: %+v", res[0])
	}
	d, _ := s.Get(sess, r2.ID)
	if d == nil || !strings.Contains(string(d.Source), "yak") || d.FileErr() != nil {
		t.Fatalf("current version: %v", d.FileErr())
	}
	waitIndexed(t, s, 2)
	if searchCount(t, s, "zebra") != 0 || searchCount(t, s, "yak") != 1 {
		t.Fatal("index does not hold the new version only")
	}
	// indexed, the versions' bodies are no longer held (pendingBodies):
	// the old one is read from its file, which has moved on
	ops, err := s.OpsFrom(sess, 1, 10, 1<<30)
	if err != nil || len(ops) != 2 {
		t.Fatalf("ops %d: %v", len(ops), err)
	}
	if ops[1].Prev == nil || strings.Contains(string(ops[1].Prev.Source), "zebra") || !strings.Contains(string(ops[1].Prev.Source), `"url":"file://`) {
		t.Fatalf("before-image of a changed file: %s", ops[1].Prev.Source)
	}
	if ops[1].Prev.FileErr() == nil {
		t.Fatal("before-image of a changed file reports no error")
	}
}

// A file changed or removed after it was indexed: the doc reads back
// with its title, url and path but no body, and an error that names the
// file, rather than with the file's new content.
func TestFileRef_ChangedOrMissingFile(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	dir := t.TempDir()
	p := writeText(t, dir, "a.txt", "zebra", 4096)
	s := byRefShard(t, "u1")
	r, _ := FileRefDoc(p, "a.txt")
	mustApply(sess, t, s, 1, r)
	later := time.Now().Add(time.Hour)
	os.Chtimes(p, later, later) // same size, new mtime
	d, err := s.Get(sess, r.ID)
	if err != nil || d == nil {
		t.Fatalf("get: %v", err)
	}
	if d.FileErr() == nil || !strings.Contains(d.FileErr().Error(), p) || !strings.Contains(d.FileErr().Error(), "changed") {
		t.Fatalf("changed file: error %v", d.FileErr())
	}
	if strings.Contains(string(d.Source), "zebra") || !strings.Contains(string(d.Source), `"path":"a.txt"`) {
		t.Fatalf("changed file: source %s", d.Source)
	}
	os.Remove(p)
	d, _ = s.Get(sess, r.ID)
	if d.FileErr() == nil || !strings.Contains(d.FileErr().Error(), "missing") {
		t.Fatalf("removed file: error %v", d.FileErr())
	}
}

// The version records of truncated ops go, by path as by copy.
func TestFileRef_TruncateDropsRefs(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	dir := t.TempDir()
	s := byRefShard(t, "u1")
	var id string
	for i, w := range []string{"ant", "bee", "cat"} {
		p := writeText(t, dir, "a.txt", w, 1000+100*i)
		r, _ := FileRefDoc(p, "a.txt")
		id = r.ID
		mustApply(sess, t, s, 1, r)
	}
	if f := keysWith(sess, s, "f/"); len(f) != 3 {
		t.Fatalf("f/ keys %v", f)
	}
	s.SetGCP(3)
	waitIndexed(t, s, 3)
	if err := s.Truncate(sess, 3); err != nil {
		t.Fatal(err)
	}
	if f := keysWith(sess, s, "f/"); len(f) != 2 {
		t.Fatalf("after truncation, f/ keys %v; want 2", f)
	}
	if v := keysWith(sess, s, "v/"); len(v) != 0 {
		t.Fatalf("v/ keys %v", v)
	}
	if d, _ := s.Get(sess, id); d == nil || !strings.Contains(string(d.Source), "cat") {
		t.Fatal("current doc")
	}
}

// A replica receives the body with the op and stores the path: it
// indexes the body it was sent, so it need not have the file yet (jsync
// may not have copied it).
func TestFileRef_ReplicaStoresPathIndexesShippedBody(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	dir := t.TempDir()
	p := writeText(t, dir, "a.txt", "zebra", 4096)
	prim := byRefShard(t, "u1")
	r, _ := FileRefDoc(p, "a.txt")
	mustApply(sess, t, prim, 1, r)
	ops, err := prim.OpsFrom(sess, 1, 10, 1<<30)
	if err != nil || len(ops) != 1 || ops[0].Ref == nil {
		t.Fatalf("shipped ops %d (%v): want one, with its file ref", len(ops), err)
	}
	os.Remove(p) // not on the replica's disk yet
	rep := byRefShard(t, "u1")
	if err := rep.ApplyReplica(sess, 1, ops, 1); err != nil {
		t.Fatal(err)
	}
	if v, f := keysWith(sess, rep, "v/"), keysWith(sess, rep, "f/"); len(v) != 0 || len(f) != 1 {
		t.Fatalf("replica v/ keys %v, f/ keys %v", v, f)
	}
	waitIndexed(t, rep, 1)
	if n := searchCount(t, rep, "zebra"); n != 1 {
		t.Fatalf("replica search zebra: %d hits", n)
	}
}
