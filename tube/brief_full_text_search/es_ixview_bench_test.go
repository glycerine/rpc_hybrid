package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"context"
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
	`{"multi_match":{"query":"star night","fields":["title","body"]}}`,
	`{"multi_match":{"query":"star night","fields":["title^2","body"],"type":"most_fields"}}`,
	`{"multi_match":{"query":"lazy dog","fields":["title","body"],"type":"phrase"}}`,
	`{"multi_match":{"query":"fox moon","fields":["title","body"],"type":"cross_fields","operator":"and"}}`,
	`{"multi_match":{"query":"sun mo","fields":["title","body"],"type":"bool_prefix"}}`,
	`{"bool":{"must":[{"bool":{"should":[{"term":{"tag":"a"}},{"term":{"tag":"b"}}]}},{"match":{"body":"stone"}}]}}`,
}

// BenchmarkES_ShardSearch: a scored match query over a 5000-doc replica,
// as the shard phase runs it per request: over bleve, and the full scan.
func BenchmarkES_ShardSearch(b *testing.B) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := esTestShard(b, corpusMapping)
	defer s.Close()
	r := rand.New(rand.NewSource(1))
	for k := 0; k < 50; k++ {
		var reqs []WriteReq
		for i := 0; i < 100; i++ {
			w := corpusDoc(r, k*100+i)
			w.ID = fmt.Sprintf("d%05d", k*100+i)
			reqs = append(reqs, w)
		}
		if _, _, err := s.ApplyPrimary(sess, 1, reqs); err != nil {
			b.Fatal(err)
		}
	}
	q := []byte(`{"bool":{"must":[{"match":{"body":"fox river"}}],"filter":[{"term":{"tag":"b"}}]}}`)
	b.Run("bleve", func(b *testing.B) {
		sess := NewSession() // this goroutine's
		defer sess.Close()
		for i := 0; i < b.N; i++ {
			v, release, _ := ixViewOf(context.Background(), s, []byte(corpusMapping))
			c, _ := compileFor([]byte(corpusMapping), q, nil, nil, 0)
			c.evalView(sess, "c", v, 0)
			release()
		}
	})
	b.Run("fullscan", func(b *testing.B) {
		sess := NewSession() // this goroutine's
		defer sess.Close()
		for i := 0; i < b.N; i++ {
			recs, _ := shardDocs(sess, s)
			c, _ := compileFor([]byte(corpusMapping), q, nil, nil, 0)
			c.evalDocs("c", recs, 0)
		}
	})
}
