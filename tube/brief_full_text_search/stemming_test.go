package brief

import (
	"context"
	"testing"

	"github.com/glycerine/bleve/v2"
)

// TestStemming_NativeDefaultEnglish: a native index created without a
// mapping analyzes text with bleve's English analyzer (Porter stemming,
// STEMMING.md), so "families" finds "family" and "camp" finds
// "camping"; stop words still do not match.
func TestStemming_NativeDefaultEnglish(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	c.createIndex("stem", 2)
	c.bulk("stem",
		WriteReq{Op: OpIndex, ID: "d1", Source: []byte(`{"title":"The Smith family went camping."}`)},
		WriteReq{Op: OpIndex, ID: "d2", Source: []byte(`{"title":"Running dogs"}`)})
	for q, want := range map[string]int{"families": 1, "family": 1, "camp": 1, "run": 1, "dog": 1, "the": 0} {
		sr := c.search("stem", bleve.NewSearchRequest(bleve.NewMatchQuery(q)))
		if int(sr.Total) != want {
			t.Fatalf("match %q: %d hits, want %d", q, sr.Total, want)
		}
	}
	sr := c.search("stem", bleve.NewSearchRequest(bleve.NewQueryStringQuery("families")))
	if sr.Total != 1 {
		t.Fatalf("query string families: %d hits", sr.Total)
	}
	m, err := c.any().indexMeta(context.Background(), "stem")
	if err != nil {
		t.Fatal(err)
	}
	if im, err := buildMapping(m.Mapping); err != nil || im.DefaultAnalyzer != en255AnalyzerName {
		t.Fatalf("stored mapping %s: default analyzer %v, %v", m.Mapping, im, err)
	}
}

// TestStemming_LegacyEmptyMappingStaysStandard: an index whose stored
// mapping is empty (created before English became the default) keeps the
// standard analyzer, so its existing unstemmed tokens stay searchable.
func TestStemming_LegacyEmptyMappingStaysStandard(t *testing.T) {
	im, err := buildMapping(nil)
	if err != nil {
		t.Fatal(err)
	}
	if im.DefaultAnalyzer != "standard" {
		t.Fatalf("empty mapping analyzer %q", im.DefaultAnalyzer)
	}
}
