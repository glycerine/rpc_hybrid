package brief

import (
	"context"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/glycerine/yogadb"
)

// storedBytes is the size of every value in the shard's store.
func storedBytes(sess *Session, s *Shard) int {
	n := 0
	sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
		tx.AscendRange("", "\xff", func(_ string, v []byte, _ uint64, _ yogadb.HLC) bool {
			n += len(v)
			return true
		})
		return nil
	})
	return n
}

func bigSource(c byte, n int) []byte {
	return []byte(`{"t":"` + strings.Repeat(string(c), n) + `"}`)
}

// Each version of a document's source is stored once, however many
// records refer to it: the doc, the op that wrote it, and the op that
// replaced it (whose before-image it is). Once the op log no longer
// reaches a replaced version, it is gone.
func TestStore_EachSourceStoredOnce(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	const n = 1 << 20
	s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", KeepOps: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	for _, c := range []byte("abc") {
		mustApply(sess, t, s, 1, WriteReq{Op: OpIndex, ID: "d", Source: bigSource(c, n)})
	}
	// three versions; ops 2 and 3 hold 1 and 2 as before-images
	if got := storedBytes(sess, s); got > 3*n+n/5 {
		t.Fatalf("3 versions of a %d byte doc take %d bytes: sources stored more than once", n, got)
	}
	d, err := s.Get(sess, "d")
	if err != nil || d == nil || string(d.Source) != string(bigSource('c', n)) {
		t.Fatalf("current doc: %v", err)
	}
	ops, err := s.OpsFrom(sess, 1, 10, 1<<30)
	if err != nil || len(ops) != 3 {
		t.Fatalf("ops: %d, %v", len(ops), err)
	}
	for i, c := range []byte("abc") {
		if string(ops[i].Source) != string(bigSource(c, n)) {
			t.Fatalf("op %d source", i+1)
		}
		if i > 0 && (ops[i].Prev == nil || string(ops[i].Prev.Source) != string(bigSource("abc"[i-1], n))) {
			t.Fatalf("op %d before-image", i+1)
		}
	}
	s.SetGCP(3)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := s.WaitIndexed(ctx, 3); err != nil {
		t.Fatal(err)
	}
	if err := s.Truncate(sess, 3); err != nil {
		t.Fatal(err)
	}
	// ops 1 and 2 are gone, so version a is unreachable; b is op 3's
	// before-image and c is the doc
	if got := storedBytes(sess, s); got > 2*n+n/5 {
		t.Fatalf("after truncation, %d bytes stored for 2 reachable versions of %d", got, n)
	}
}

// A store written before sources moved out of line keeps them inline in
// its doc and op records: they still read, ship and roll back, and a
// rewrite moves the source out of line.
func TestStore_ReadsInlineSources(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := memShard(t)
	old := src("w", "old")
	nm := s.Meta()
	nm.LCP, nm.KnownTerm, nm.SyncedTerm = 1, 1, 1
	s.mu.Lock()
	err := s.commitMeta(sess, &nm, func(tx *storeTx) error {
		if err := putMsg(tx, docKey("d"), &DocRec{ID: "d", Term: 1, Seq: 1, Version: 1, Source: old}); err != nil {
			return err
		}
		return putMsg(tx, opKey(1), &OpRec{Seq: 1, Term: 1, DocID: "d", Kind: KindIndex, Version: 1, Source: old})
	})
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if d, err := s.Get(sess, "d"); err != nil || d == nil || string(d.Source) != string(old) {
		t.Fatalf("inline doc: %+v %v", d, err)
	}
	mustApply(sess, t, s, 1, idx("d", "w", "new"))
	ops, err := s.OpsFrom(sess, 1, 10, 1<<30)
	if err != nil || len(ops) != 2 || string(ops[0].Source) != string(old) ||
		ops[1].Prev == nil || string(ops[1].Prev.Source) != string(old) {
		t.Fatalf("ops: %+v %v", ops, err)
	}
	// roll op 2 back: the old version is the doc again
	s.mu.Lock()
	err = s.update(sess, func(tx *storeTx) error { return rollbackAbove(tx, 1, 2, map[string]bool{}) })
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if d, err := s.Get(sess, "d"); err != nil || d == nil || string(d.Source) != string(old) {
		t.Fatalf("after rollback: %+v %v", d, err)
	}
}

// Writing a large, already compact document copies its source not at
// all: its compressed form is all a write allocates (the codec's
// encoder and scratch are the shard's, so warmed by a first large write), handed
// to the store rather than copied into its batch or a write buffer. (On
// disk: an in-memory store's file is heap memory and would count the
// stored bytes themselves.)
func TestStore_WriteCostsOneCopy(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	const n = 8 << 20
	s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	src := bigSource('w', n)
	warm, _ := mustApply(sess, t, s, 1, WriteReq{Op: OpIndex, ID: "warm", Source: src})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := s.WaitIndexed(ctx, warm[len(warm)-1].Seq); err != nil { // (it reads the source)
		t.Fatal(err)
	}
	s.imu.Lock() // keep the indexer (bleve analysis) out of the count
	got := allocOf(func() { mustApply(sess, t, s, 1, WriteReq{Op: OpIndex, ID: "big", Source: src}) })
	s.imu.Unlock()
	t.Logf("writing a %d byte doc allocated %d bytes", len(src), got)
	if got > uint64(n)/2 {
		t.Fatalf("writing a %d byte doc allocated %d bytes: its source was copied", len(src), got)
	}
}

// compactJSON returns compact JSON as is, and compacts the rest, keeping
// whitespace inside strings (escaped quotes included).
func TestCompactJSON(t *testing.T) {
	for in, want := range map[string]string{
		`{"a":1}`:                         `{"a":1}`,
		`{"a": "x y","b":[1, 2]}`:         `{"a":"x y","b":[1,2]}`,
		`{"a":"q\" ,  r"}`:                `{"a":"q\" ,  r"}`,
		"{\n \"a\" : \"\\\\\" , \"b\":1}": `{"a":"\\","b":1}`,
		`{"a":"\\"}`:                      `{"a":"\\"}`,
	} {
		b := []byte(in)
		got := compactJSON(b)
		if string(got) != want {
			t.Errorf("compactJSON(%s) = %s, want %s", in, got, want)
		}
		if in == want && unsafe.SliceData(got) != unsafe.SliceData(b) {
			t.Errorf("compact %s was copied", in)
		}
	}
}
