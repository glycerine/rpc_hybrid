package brief

import (
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glycerine/bleve/v2"
	"github.com/glycerine/bleve/v2/analysis/analyzer/custom"
	"github.com/glycerine/bleve/v2/analysis/token/lowercase"
	"github.com/glycerine/bleve/v2/analysis/tokenizer/unicode"
)

// TestMemCorpusBleve measures bleve alone, on one node, indexing the
// same 100 MB as TestMemCorpus (BRIEF_MEM_CORPUS) with the work tantivy's
// benchmark does: body tokenized and lowercased, positions indexed, text
// stored; n indexed and stored; no doc values, no _all; one index on
// disk. No HTTP, no JSON, no op log, no document store: what is left is
// the search engine's own cost, to set beside tantivy's.
//
//	BRIEF_MEM_CORPUS=/path/to/english.txt go test -run TestMemCorpusBleve -v .
func TestMemCorpusBleve(t *testing.T) {
	path := os.Getenv("BRIEF_MEM_CORPUS")
	if path == "" {
		t.Skip("BRIEF_MEM_CORPUS names no text file")
	}
	docs := memCorpusDocs(t, path)
	const corpus = 100 << 20
	strs := make([]string, len(docs))
	for i, d := range docs {
		strs[i] = string(d)
	}

	im := bleve.NewIndexMapping()
	if err := im.AddCustomAnalyzer("lower", map[string]any{
		"type": custom.Name, "tokenizer": unicode.Name, "token_filters": []string{lowercase.Name},
	}); err != nil {
		t.Fatal(err)
	}
	text := bleve.NewTextFieldMapping()
	text.Analyzer = "lower"
	text.Store = true
	text.IncludeTermVectors = true
	text.DocValues = false
	text.IncludeInAll = false
	num := bleve.NewNumericFieldMapping()
	num.Store = true
	num.DocValues = false
	num.IncludeInAll = false
	dm := bleve.NewDocumentStaticMapping()
	dm.AddFieldMappingsAt("body", text)
	dm.AddFieldMappingsAt("n", num)
	im.DefaultMapping = dm
	dir := filepath.Join(t.TempDir(), "idx")

	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/heap/allocs:bytes"}}
	read := func() (heap, alloc uint64) {
		metrics.Read(samples)
		return samples[0].Value.Uint64(), samples[1].Value.Uint64()
	}
	runtime.GC()
	debug.FreeOSMemory()
	h0, a0 := read()
	rss0 := procStatusKB("VmRSS")
	resetPeakRSS()
	var peak atomic.Uint64
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tk := time.NewTicker(2 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tk.C:
				if h, _ := read(); h > peak.Load() {
					peak.Store(h)
				}
			}
		}
	}()
	t0 := time.Now()
	idx, err := bleve.New(dir, im)
	if err != nil {
		t.Fatal(err)
	}
	b := idx.NewBatch()
	for i, s := range strs {
		if err := b.Index(strconv.Itoa(i), map[string]any{"body": s, "n": float64(i)}); err != nil {
			t.Fatal(err)
		}
		if b.Size() == 1000 || i == len(strs)-1 {
			if err := idx.Batch(b); err != nil {
				t.Fatal(err)
			}
			b.Reset()
		}
	}
	batched := time.Since(t0)
	// scorch persists and merges after Batch returns: measure until
	// allocation goes quiet, as TestMemCorpus does
	_, last := read()
	for {
		time.Sleep(500 * time.Millisecond)
		_, a := read()
		if a-last < 4<<20 {
			break
		}
		last = a
	}
	took := time.Since(t0)
	close(stop)
	<-done
	_, a1 := read()
	rssPeak := procStatusKB("VmHWM")
	var disk int64
	filepath.Walk(dir, func(_ string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			disk += fi.Size()
		}
		return nil
	})
	if n, err := idx.DocCount(); err != nil || n != uint64(len(strs)) {
		t.Fatalf("doc count %d (%v), want %d", n, err, len(strs))
	}
	idx.Close()
	x := func(b float64) float64 { return b / corpus }
	ph := float64(peak.Load()) - float64(h0)
	t.Logf("bleve alone: %d docs of 100 MB: batches done %v, indexed %v", len(strs), batched.Round(time.Millisecond), took.Round(100*time.Millisecond))
	t.Logf("peak heap growth %.0f MB (%.2fx); allocated %.0f MB (%.2fx); RSS start %d MB, peak %d MB, growth %d MB (%.2fx); on disk %.0f MB (%.2fx)",
		ph/(1<<20), x(ph), float64(a1-a0)/(1<<20), x(float64(a1-a0)), rss0>>10, rssPeak>>10, (rssPeak-rss0)>>10, x(float64((rssPeak-rss0)<<10)),
		float64(disk)/(1<<20), x(float64(disk)))
}
