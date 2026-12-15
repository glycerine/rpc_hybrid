package brief

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/glycerine/yogadb"
)

// allocOf is the bytes allocated while fn runs.
func allocOf(fn func()) uint64 {
	runtime.GC()
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	fn()
	runtime.ReadMemStats(&b)
	return b.TotalAlloc - a.TotalAlloc
}

// bigDocShard is a shard holding one indexed doc whose source is about
// n bytes, with the indexer idle.
func bigDocShard(sess *Session, t *testing.T, n int) *Shard {
	t.Helper()
	s := memShard(t)
	ops := mustApplyOps(sess, t, s, WriteReq{Op: OpIndex, ID: "big", Source: []byte(`{"t":"` + strings.Repeat("w ", n/2) + `"}`)})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := s.WaitIndexed(ctx, ops[len(ops)-1].Seq); err != nil {
		t.Fatal(err)
	}
	return s
}

func mustApplyOps(sess *Session, t *testing.T, s *Shard, reqs ...WriteReq) []OpRec {
	ops, _ := mustApply(sess, t, s, 1, reqs...)
	return ops
}

// Reading a live doc costs the store's own (S2-compressed) copy of it
// and the one decompressed source, no more: decoding the record does
// not copy the source out again.
func TestGetLive_DoesNotCopyTheSource(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	const n = 8 << 20
	s := bigDocShard(sess, t, n)
	store := allocOf(func() {
		sess.on(s.db).Get(docKey("big"))
		sess.on(s.db).Get(verKey(1))
	})
	var d *DocRec
	got := allocOf(func() {
		var err error
		if d, err = s.getLive(sess, "big"); err != nil || d == nil {
			t.Fatal(err)
		}
	})
	t.Logf("store Get %d MB, getLive %d MB", store>>20, got>>20)
	if got > store+n+n/2 {
		t.Fatalf("getLive allocated %d bytes over the store's %d: the source was copied again", got-store, store)
	}
	if len(d.Source) < n {
		t.Fatalf("source is %d bytes, want over %d", len(d.Source), n)
	}
}

// The indexer reads only which docs the next ops touched: scanning the
// op log for them does not decode (copy) each op's source.
func TestOpHeads_DoNotCopySources(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	const n = 8 << 20
	s := bigDocShard(sess, t, n)
	var heads []opHead
	got := allocOf(func() {
		var err error
		if heads, err = s.opHeadsFrom(sess, 1, 100, 16<<20); err != nil {
			t.Fatal(err)
		}
	})
	var raw uint64
	raw = allocOf(func() {
		sess.on(s.db).View(func(tx *yogadb.ReadOnlyTx) error {
			tx.AscendRange(opKey(1), "o0", func(string, []byte, uint64, yogadb.HLC) bool { return true })
			return nil
		})
	})
	t.Logf("op scan: store %d MB, opHeadsFrom %d MB", raw>>20, got>>20)
	if len(heads) != 1 || heads[0].DocID != "big" || heads[0].Seq != 1 {
		t.Fatalf("heads = %+v", heads)
	}
	if got > raw+n/2 {
		t.Fatalf("opHeadsFrom allocated %d bytes over the store's %d: sources were copied", got-raw, raw)
	}
}

func within(v, b []byte) bool {
	p := uintptr(unsafe.Pointer(unsafe.SliceData(v)))
	lo := uintptr(unsafe.Pointer(unsafe.SliceData(b)))
	return len(v) > 0 && p >= lo && p < lo+uintptr(len(b))
}

// A received request or reply is the receiver's own buffer: decoding it
// leaves sources pointing into it rather than copying them out.
func TestDecode_AliasesReceivedBytes(t *testing.T) {
	big := []byte(strings.Repeat("s", 1<<20))
	b, err := encode(&DocRec{ID: "d", Source: big})
	if err != nil {
		t.Fatal(err)
	}
	var d DocRec
	if err := decode(b, &d); err != nil || string(d.Source) != string(big) {
		t.Fatalf("decode: %v", err)
	}
	if !within(d.Source, b) {
		t.Fatal("decode copied the source out of the request")
	}
	env := envelopeOf(b, nil)
	var r DocRec
	if err := openEnvelope(env, &r); err != nil || string(r.Source) != string(big) {
		t.Fatalf("openEnvelope: %v", err)
	}
	if !within(r.Source, env) {
		t.Fatal("openEnvelope copied the source out of the reply")
	}
}

// Checking that a source is a JSON object does not build it in memory.
func TestIsJSONObject_DoesNotDecode(t *testing.T) {
	const n = 8 << 20
	b := []byte(`{"t":"` + strings.Repeat("w ", n/2) + `","n":[1,2,{"x":null}]}`)
	var ok bool
	got := allocOf(func() { ok = isJSONObject(b) })
	if !ok {
		t.Fatal("a JSON object was refused")
	}
	if got > n/8 {
		t.Fatalf("isJSONObject allocated %d bytes for a %d byte source", got, len(b))
	}
	for _, c := range []string{``, `null`, `[]`, `"s"`, `1`, `{`, `{"a":1}x`, ` [{"a":1}]`} {
		if isJSONObject([]byte(c)) {
			t.Errorf("%q accepted as a JSON object", c)
		}
	}
	for _, c := range []string{`{}`, ` {"a":1} `, "\n{\"a\":{\"b\":[]}}"} {
		if !isJSONObject([]byte(c)) {
			t.Errorf("%q refused", c)
		}
	}
}
