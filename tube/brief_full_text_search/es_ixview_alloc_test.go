package brief

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"testing"
)

// TestES_ShardSearchAllocs: a scored match over a 5000-doc shard's
// bleve view allocates per candidate, not per document of the shard:
// only the candidates' sources are read and decoded.
func TestES_ShardSearchAllocs(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := allocTestShard(sess, t)
	defer s.Close()
	q := []byte(`{"bool":{"must":[{"match":{"body":"fox river"}}],"filter":[{"term":{"tag":"b"}}]}}`)
	var hits int
	// the fewest of several measures: the count is of the whole process,
	// and other tests' goroutines only add to it
	allocs := -1.0
	for range 5 {
		a := testing.AllocsPerRun(5, func() {
			v, release, _ := ixViewOf(context.Background(), s, []byte(corpusMapping))
			c, _ := compileFor([]byte(corpusMapping), q, nil, nil, 0)
			hits = len(c.evalView(sess, "c", v, 0))
			release()
		})
		if allocs < 0 || a < allocs {
			allocs = a
		}
	}
	t.Logf("%d hits, %.0f allocations a search", hits, allocs)
	if hits == 0 {
		t.Fatal("no hits")
	}
	// each candidate's source is read and decoded, and its fields
	// analyzed, for this search (nothing is kept between searches):
	// about 60 allocations a hit; a full scan's 5000 docs make several
	// times as many
	if allocs > 80*float64(hits) {
		t.Fatalf("%.0f allocations a search, want at most %d (80 a hit)", allocs, 80*hits)
	}
}

// TestES_ShardSearchBytes: the same search allocates for its candidates
// (918 of 5000 docs), not a doc struct for every document of the shard;
// the full list is made only if statistics need it (3.4 MB a search,
// reading and decoding the candidates' sources, which the corpus once
// kept decoded at several times the shard's size).
func TestES_ShardSearchBytes(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := allocTestShard(sess, t)
	defer s.Close()
	q := []byte(`{"bool":{"must":[{"match":{"body":"fox river"}}],"filter":[{"term":{"tag":"b"}}]}}`)
	var made, lazy bool
	search := func() int {
		v, release, _ := ixViewOf(context.Background(), s, []byte(corpusMapping))
		defer release()
		c, _ := compileFor([]byte(corpusMapping), q, nil, nil, 0)
		n := len(c.evalView(sess, "c", v, 0))
		made, lazy = c.env.stats.docs != nil, c.env.stats.lazy != nil
		return n
	}
	if search() == 0 {
		t.Fatal("no hits")
	}
	// deterministic: the full list was not made
	if made || !lazy {
		t.Fatalf("the search made the shard's full doc list (made %v, deferred %v)", made, lazy)
	}
	// and what it saves (logged only: the count is of the whole process)
	best := uint64(0)
	for range 10 {
		var a, b runtime.MemStats
		runtime.ReadMemStats(&a)
		search()
		runtime.ReadMemStats(&b)
		if d := b.TotalAlloc - a.TotalAlloc; best == 0 || d < best {
			best = d
		}
	}
	t.Logf("%d bytes allocated a search", best)
}

func allocTestShard(sess *Session, t *testing.T) *Shard {
	s := esTestShard(t, corpusMapping)
	r := rand.New(rand.NewSource(1))
	for k := 0; k < 50; k++ {
		var reqs []WriteReq
		for i := 0; i < 100; i++ {
			w := corpusDoc(r, k*100+i)
			w.ID = fmt.Sprintf("d%05d", k*100+i)
			reqs = append(reqs, w)
		}
		if _, _, err := s.ApplyPrimary(sess, 1, reqs); err != nil {
			t.Fatal(err)
		}
	}
	return s
}
