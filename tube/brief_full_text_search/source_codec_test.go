package brief

import (
	"bytes"
	"strings"
	"testing"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
)

// A document's source is stored compressed in its version record, by
// the shard's SourceCodec: zstd at level 7 by default, or S2 (block
// format). The record's value type names the codec it was written
// with, and the source reads back as it was written.
func TestSourceIsStoredCompressed(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	src := []byte(`{"t":"` + strings.Repeat("the quick brown fox ", 500) + `"}`)
	zd, _ := zstd.NewReader(nil)
	defer zd.Close()
	for _, c := range []struct {
		codec string
		vtyp  uint64
		dec   func([]byte) ([]byte, error)
	}{
		{"", vtypZstd, func(b []byte) ([]byte, error) { return zd.DecodeAll(b, nil) }},
		{"zstd:07", vtypZstd, func(b []byte) ([]byte, error) { return zd.DecodeAll(b, nil) }},
		{"zstd:01", vtypZstd, func(b []byte) ([]byte, error) { return zd.DecodeAll(b, nil) }},
		{"s2", vtypS2, func(b []byte) ([]byte, error) { return s2.Decode(nil, b) }},
	} {
		s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", SourceCodec: c.codec})
		if err != nil {
			t.Fatalf("codec %q: %v", c.codec, err)
		}
		mustApplyOps(sess, t, s, WriteReq{Op: OpIndex, ID: "a", Source: src})
		raw, found, vtyp, _, err := sess.on(s.db).Get(verKey(1))
		if err != nil || !found {
			t.Fatalf("codec %q: v/1: found %v, err %v", c.codec, found, err)
		}
		if vtyp != c.vtyp {
			t.Fatalf("codec %q: value type %d, want %d", c.codec, vtyp, c.vtyp)
		}
		if len(raw) >= len(src)/4 {
			t.Fatalf("codec %q: stored %d bytes of a %d-byte repetitive source: not compressed", c.codec, len(raw), len(src))
		}
		if dec, err := c.dec(raw); err != nil || !bytes.Equal(dec, src) {
			t.Fatalf("codec %q: stored record is not the source in that codec: %v", c.codec, err)
		}
		d, err := s.getLive(sess, "a")
		if err != nil || d == nil || !bytes.Equal(d.Source, src) {
			t.Fatalf("codec %q: getLive: %v", c.codec, err)
		}
		s.Close()
	}
	for _, bad := range []string{"lz4", "zstd", "zstd:0", "zstd:23", "zstd:x"} {
		if s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", SourceCodec: bad}); err == nil {
			s.Close()
			t.Fatalf("codec %q accepted", bad)
		}
	}
}
