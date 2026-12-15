package brief

import (
	"context"
	"testing"
)

// The shard phase keeps decoded sources in a cache of bounded size
// (sourceCache): a search repeated over unchanged documents decodes
// none; a document written since is decoded again; the cache stays
// within its budget, evicting the least recently used.
func TestES_SourceCacheReusesDecodes(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := allocTestShard(sess, t)
	defer s.Close()
	ctx := context.Background()
	q := []byte(`{"bool":{"must":[{"match":{"body":"fox river"}}],"filter":[{"term":{"tag":"b"}}]}}`)
	search := func() (hits int, decodes int64) {
		before := sourceDecodes.Load()
		v, release, err := ixViewOf(ctx, s, []byte(corpusMapping))
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		c, _ := compileFor([]byte(corpusMapping), q, nil, nil, 0)
		return len(c.evalView(sess, "c", v, 0)), sourceDecodes.Load() - before
	}
	n, _ := search()
	if n == 0 {
		t.Fatal("no hits")
	}
	if n2, d := search(); n2 != n || d != 0 {
		t.Fatalf("repeated search: %d hits (want %d), %d sources decoded (want 0)", n2, n, d)
	}
	// rewrite one hit: only it is decoded again
	v, release, _ := ixViewOf(ctx, s, []byte(corpusMapping))
	c, _ := compileFor([]byte(corpusMapping), q, nil, nil, 0)
	hit := c.evalView(sess, "c", v, 0)[0].d.rec
	release()
	src := `{"title":"changed","body":"fox river fox","tag":"b","n":1}`
	if _, _, err := s.ApplyPrimary(sess, 1, []WriteReq{{Op: OpIndex, ID: hit.ID, Source: []byte(src)}}); err != nil {
		t.Fatal(err)
	}
	if _, d := search(); d != 1 {
		t.Fatalf("after one doc changed: %d sources decoded, want 1", d)
	}
	// a budget smaller than the hits: it is kept to
	defer setSourceCacheBytes(setSourceCacheBytes(64 << 10))
	search()
	if b := theSourceCache.bytes(); b > 64<<10 {
		t.Fatalf("cache holds %d bytes, budget %d", b, 64<<10)
	}
}
