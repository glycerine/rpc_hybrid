package brief

import (
	"bytes"
	"strings"
	"testing"

	"github.com/klauspost/compress/s2"
)

// A document's source is stored S2-compressed (block format) in its
// version record, and read back as it was written.
func TestSourceIsStoredS2Compressed(t *testing.T) {
	src := []byte(`{"t":"` + strings.Repeat("the quick brown fox ", 500) + `"}`)
	s := memShard(t)
	mustApplyOps(t, s, WriteReq{Op: OpIndex, ID: "a", Source: src})
	raw, found, _, _, err := s.db.Get(verKey(1))
	if err != nil || !found {
		t.Fatalf("v/1: found %v, err %v", found, err)
	}
	if len(raw) >= len(src)/4 {
		t.Fatalf("stored %d bytes of a %d-byte repetitive source: not compressed", len(raw), len(src))
	}
	dec, err := s2.Decode(nil, raw)
	if err != nil || !bytes.Equal(dec, src) {
		t.Fatalf("stored record is not the source in S2 block format: %v", err)
	}
	d, err := s.getLive("a")
	if err != nil || d == nil || !bytes.Equal(d.Source, src) {
		t.Fatalf("getLive: %v; source %d bytes, want %d", err, len(d.Source), len(src))
	}
}
