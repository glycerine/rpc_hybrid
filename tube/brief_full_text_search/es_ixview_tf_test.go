package brief

import (
	"context"
	"testing"
)

// Scoring a match-family query over the view (match, term on text,
// multi_match) takes each candidate's term frequencies and field length
// from bleve (postings with frequencies; the norm, which zapx keeps as
// the field's length) rather than tokenizing the candidate's source.
// TestES_IxViewEqualsFullScan holds the scores to a full scan's.
func TestES_MatchScoresFromBleve(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := allocTestShard(sess, t)
	defer s.Close()
	ctx := context.Background()
	for _, q := range []string{
		`{"match":{"body":"fox river"}}`,
		`{"bool":{"must":[{"match":{"body":"fox river"}}],"filter":[{"term":{"tag":"b"}}]}}`,
		`{"term":{"body":"moon"}}`,
		`{"multi_match":{"query":"star night","fields":["title","body"]}}`,
	} {
		v, release, err := ixViewOf(ctx, s, []byte(corpusMapping))
		if err != nil {
			t.Fatal(err)
		}
		before := docTokenizations.Load()
		c, err := compileFor([]byte(corpusMapping), []byte(q), nil, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		hits := len(c.evalView(sess, "c", v, 0))
		release()
		if hits == 0 {
			t.Fatalf("%s: no hits", q)
		}
		if n := docTokenizations.Load() - before; n != 0 {
			t.Fatalf("%s: %d hits, %d documents' fields tokenized, want none", q, hits, n)
		}
	}
}
