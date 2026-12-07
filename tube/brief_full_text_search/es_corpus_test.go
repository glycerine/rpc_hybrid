package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"testing"
)

const corpusMapping = `{"properties":{"title":{"type":"text","fields":{"raw":{"type":"keyword"}}},
 "body":{"type":"text"},"tag":{"type":"keyword"},"n":{"type":"long"}}}`

var corpusWords = []string{"quick", "brown", "fox", "lazy", "dog", "sun", "moon", "star", "river", "stone", "forest", "night"}

func corpusDoc(r *rand.Rand, i int) WriteReq {
	words := func(k int) string {
		s := ""
		for j := 0; j < k; j++ {
			if j > 0 {
				s += " "
			}
			s += corpusWords[r.Intn(len(corpusWords))]
		}
		return s
	}
	src, _ := json.Marshal(map[string]any{"title": words(1 + r.Intn(3)), "body": words(3 + r.Intn(12)),
		"tag": []string{"a", "b", "c", "d"}[r.Intn(4)], "n": i})
	return WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%04d", r.Intn(400)), Source: src}
}

var corpusQueries = []string{
	`{"match_all":{}}`,
	`{"term":{"tag":"b"}}`,
	`{"terms":{"tag":["a","c"]}}`,
	`{"term":{"body":"fox"}}`,
	`{"term":{"nope":"x"}}`,
	`{"match":{"body":"fox dog"}}`,
	`{"match":{"body":{"query":"fox dog river","operator":"and"}}}`,
	`{"match":{"body":{"query":"fox dog river","minimum_should_match":2}}}`,
	`{"match":{"title":"quick"}}`,
	`{"match":{"title.raw":"quick"}}`,
	`{"match_phrase":{"body":"lazy dog"}}`,
	`{"match_phrase":{"body":{"query":"fox river","slop":3}}}`,
	`{"match_phrase_prefix":{"body":"brown fo"}}`,
	`{"match_bool_prefix":{"body":"sun mo"}}`,
	`{"bool":{"must":[{"match":{"body":"fox"}}],"filter":[{"term":{"tag":"a"}}]}}`,
	`{"bool":{"should":[{"match":{"body":"moon"}},{"term":{"tag":"d"}}]}}`,
	`{"bool":{"should":[{"match":{"body":"moon"}},{"range":{"n":{"gte":50}}}]}}`,
	`{"bool":{"must":[{"match":{"title":"star"}}],"should":[{"match":{"body":"night"}}]}}`,
	`{"bool":{"filter":[{"range":{"n":{"lt":100}}}],"must_not":[{"term":{"tag":"a"}}]}}`,
	`{"bool":{"should":[{"match":{"body":"moon"}},{"match":{"body":"star"}}],"minimum_should_match":2}}`,
	`{"constant_score":{"filter":{"term":{"tag":"c"}},"boost":3}}`,
	`{"query_string":{"query":"fox AND title:quick"}}`,
	`{"prefix":{"body":"st"}}`,
	`{"bool":{"must":[{"bool":{"should":[{"term":{"tag":"a"}},{"term":{"tag":"b"}}]}},{"match":{"body":"stone"}}]}}`,
}

// TestES_CorpusPruningEqualsFullScan: the shard phase over the cached
// corpus (es_corpus.go), with postings-based statistics and candidate
// pruning, returns exactly what a full scan of decoded documents does,
// hits and scores, in both dialects, as random writes, updates and
// deletes go on.
func TestES_CorpusPruningEqualsFullScan(t *testing.T) {
	s, err := OpenShard(ShardConfig{Key: ShardKey{"c", 0}, UUID: "u"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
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
		if _, _, err := s.ApplyPrimary(1, reqs); err != nil {
			t.Fatal(err)
		}
		recs, err := shardDocs(s)
		if err != nil {
			t.Fatal(err)
		}
		for _, os := range []bool{false, true} {
			for _, qs := range corpusQueries {
				full, err := compileFor([]byte(corpusMapping), []byte(qs), nil, nil, 0)
				if err != nil {
					t.Fatalf("%s: %v", qs, err)
				}
				full.env.os = os
				want := full.evalDocs("c", recs, 0)
				v, release, err := corpusOf(s).view(s, []byte(corpusMapping))
				if err != nil {
					t.Fatal(err)
				}
				cached, _ := compileFor([]byte(corpusMapping), []byte(qs), nil, nil, 0)
				cached.env.os = os
				got := cached.evalView("c", v, 0)
				release()
				if len(got) != len(want) {
					t.Fatalf("round %d os %v %s: %d hits, full scan %d", round, os, qs, len(got), len(want))
				}
				for i := range got {
					if got[i].d.rec.ID != want[i].d.rec.ID || got[i].score != want[i].score {
						t.Fatalf("round %d os %v %s: hit %d %s/%v, full scan %s/%v", round, os, qs, i,
							got[i].d.rec.ID, got[i].score, want[i].d.rec.ID, want[i].score)
					}
				}
			}
		}
	}
	// docs installed without ops (a copy) are seen: the doc epoch moves
	if err := s.InstallDocs([]DocRec{{ID: "zzz", Source: []byte(`{"tag":"copied","body":"copied text"}`)}}); err != nil {
		t.Fatal(err)
	}
	v, release, _ := corpusOf(s).view(s, []byte(corpusMapping))
	c, _ := compileFor([]byte(corpusMapping), []byte(`{"term":{"tag":"copied"}}`), nil, nil, 0)
	hs := c.evalView("c", v, 0)
	release()
	if len(hs) != 1 || hs[0].d.rec.ID != "zzz" {
		t.Fatalf("installed doc not seen: %v", hs)
	}
}

// BenchmarkES_ShardSearch: a scored match query over a 5000-doc replica,
// as the shard phase runs it per request: through the corpus cache, and
// the full scan it replaces.
func BenchmarkES_ShardSearch(b *testing.B) {
	s, err := OpenShard(ShardConfig{Key: ShardKey{"c", 0}, UUID: "u"})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	r := rand.New(rand.NewSource(1))
	for k := 0; k < 50; k++ {
		var reqs []WriteReq
		for i := 0; i < 100; i++ {
			w := corpusDoc(r, k*100+i)
			w.ID = fmt.Sprintf("d%05d", k*100+i)
			reqs = append(reqs, w)
		}
		if _, _, err := s.ApplyPrimary(1, reqs); err != nil {
			b.Fatal(err)
		}
	}
	q := []byte(`{"bool":{"must":[{"match":{"body":"fox river"}}],"filter":[{"term":{"tag":"b"}}]}}`)
	b.Run("corpus", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			v, release, _ := corpusOf(s).view(s, []byte(corpusMapping))
			c, _ := compileFor([]byte(corpusMapping), q, nil, nil, 0)
			c.evalView("c", v, 0)
			release()
		}
	})
	b.Run("fullscan", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			recs, _ := shardDocs(s)
			c, _ := compileFor([]byte(corpusMapping), q, nil, nil, 0)
			c.evalDocs("c", recs, 0)
		}
	})
}
