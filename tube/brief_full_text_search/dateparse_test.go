package brief

import (
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/blevesearch/bleve/v2"
	"github.com/blevesearch/bleve/v2/document"
)

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	tm, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatal(err)
	}
	return tm
}

// Indexing a large string field must not try to parse it as a date:
// bleve's dynamic mapping tries each date layout with time.Parse, and
// every failure copies the whole string into its error, six layouts over
// for each large field. Short strings are still detected as dates.
func TestIndexing_LargeStringIsNotDateParsed(t *testing.T) {
	im, err := buildMapping(DefaultNativeMapping())
	if err != nil {
		t.Fatal(err)
	}
	idx, err := bleve.NewMemOnly(im)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	big := strings.Repeat("word ", 4<<20) // 20 MB
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	err = im.MapDocument(document.NewDocument("big"), map[string]any{"body": big})
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	// mapping alone (no analysis) of a 20 MB field: well under one copy
	// per layout tried
	if got := after.TotalAlloc - before.TotalAlloc; got > 3*uint64(len(big)) {
		t.Fatalf("mapping a %d MB string allocated %d MB", len(big)>>20, got>>20)
	}
	if err := idx.Index("when", map[string]any{"at": "2026-12-07T10:00:00Z"}); err != nil {
		t.Fatal(err)
	}
	r, err := idx.Search(bleve.NewSearchRequest(bleve.NewDateRangeQuery(mustTime(t, "2026-12-01T00:00:00Z"), mustTime(t, "2026-12-31T00:00:00Z"))))
	if err != nil || r.Total != 1 {
		t.Fatalf("a short date string is still a date: %v %v", err, r)
	}
}
