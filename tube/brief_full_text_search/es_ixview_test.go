package brief

import (
	"context"
	"math/rand"
	"testing"
)

// esTestShard opens an in-memory shard of an ES index with mappings.
func esTestShard(t testing.TB, mappings string) *Shard {
	t.Helper()
	s, err := OpenShard(ShardConfig{Key: ShardKey{"c", 0}, UUID: "u", ES: []byte(`{"mappings":` + mappings + `}`)})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestES_IxViewEqualsFullScan: the shard phase over bleve (esIxView:
// candidates from bleve's postings, BM25 statistics from its field
// statistics, sources from the store per candidate, nothing kept between
// searches) returns exactly what a full scan of decoded documents does,
// hits and scores, in both dialects, as random writes, updates and
// deletes go on.
func TestES_IxViewEqualsFullScan(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := esTestShard(t, corpusMapping)
	defer s.Close()
	ctx := context.Background()
	r := rand.New(rand.NewSource(7))
	for round := 0; round < 6; round++ {
		var reqs []WriteReq
		for i := 0; i < 120; i++ {
			w := corpusDoc(r, round*1000+i)
			if r.Intn(6) == 0 {
				w = WriteReq{Op: OpDelete, ID: w.ID}
			}
			reqs = append(reqs, w)
		}
		if _, _, err := s.ApplyPrimary(sess, 1, reqs); err != nil {
			t.Fatal(err)
		}
		recs, err := shardDocs(sess, s)
		if err != nil {
			t.Fatal(err)
		}
		for _, os := range []bool{false, true} {
			for _, qs := range corpusQueries {
				for _, sortJSON := range []string{"", `[{"n":"desc"}]`, `[{"tag":"asc"},"_score"]`, `["_shard_doc"]`, `["_score","_shard_doc"]`} {
					var sb []byte
					if sortJSON != "" {
						sb = []byte(sortJSON)
					}
					full, err := compileFor([]byte(corpusMapping), []byte(qs), sb, nil, 0)
					if err != nil {
						t.Fatalf("%s: %v", qs, err)
					}
					full.env.os = os
					want := full.evalDocs("c", recs, 0)
					sortScored(full.sort, want)
					v, release, err := ixViewOf(ctx, s, []byte(corpusMapping))
					if err != nil {
						t.Fatal(err)
					}
					viewed, _ := compileFor([]byte(corpusMapping), []byte(qs), sb, nil, 0)
					viewed.env.os = os
					got := viewed.evalView(sess, "c", v, 0)
					sortScored(viewed.sort, got)
					release()
					if len(got) != len(want) {
						t.Fatalf("round %d os %v %s %s: %d hits, full scan %d", round, os, qs, sortJSON, len(got), len(want))
					}
					for i := range got {
						if got[i].d.rec.ID != want[i].d.rec.ID || got[i].score != want[i].score {
							t.Fatalf("round %d os %v %s %s: hit %d %s/%v, full scan %s/%v", round, os, qs, sortJSON, i,
								got[i].d.rec.ID, got[i].score, want[i].d.rec.ID, want[i].score)
						}
					}
				}
			}
		}
	}
	// docs installed without ops (a copy) are seen
	if err := s.InstallDocs(sess, []DocRec{{ID: "zzz", Source: []byte(`{"tag":"copied","body":"copied text"}`)}}); err != nil {
		t.Fatal(err)
	}
	if err := s.RebuildIndex(sess); err != nil {
		t.Fatal(err)
	}
	v, release, err := ixViewOf(ctx, s, []byte(corpusMapping))
	if err != nil {
		t.Fatal(err)
	}
	c, _ := compileFor([]byte(corpusMapping), []byte(`{"term":{"tag":"copied"}}`), nil, nil, 0)
	hs := c.evalView(sess, "c", v, 0)
	release()
	if len(hs) != 1 || hs[0].d.rec.ID != "zzz" {
		t.Fatalf("installed doc not seen: %v", hs)
	}
}
