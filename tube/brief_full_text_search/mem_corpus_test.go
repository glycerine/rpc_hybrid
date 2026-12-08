package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"runtime/pprof"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestMemCorpus measures the memory a one-node Brief uses to index the
// first 100 MB of a text file (BRIEF_MEM_CORPUS; skipped without it),
// as 4 KB documents sent in 4 MB _bulk requests, against an on-disk
// node. _bulk answers once writes are logged, and the shard indexes
// them after; the measure runs until allocation goes quiet. It logs the
// peak live heap above the start, the bytes allocated, the process's
// peak RSS and the bytes on disk, each also as a multiple of the input.
//
//	BRIEF_MEM_CORPUS=/path/to/english.txt go test -run TestMemCorpus -v .
func TestMemCorpus(t *testing.T) {
	path := os.Getenv("BRIEF_MEM_CORPUS")
	if path == "" {
		t.Skip("BRIEF_MEM_CORPUS names no text file")
	}
	docs := memCorpusDocs(t, path)
	// the client's work, the _bulk bodies, is done before measuring: only
	// the node's is measured
	var bodies [][]byte
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for i, d := range docs {
		body.WriteString(`{"index":{}}` + "\n")
		enc.Encode(map[string]any{"n": i, "body": string(d)})
		if body.Len() > 4<<20 || i == len(docs)-1 {
			bodies = append(bodies, bytes.Clone(body.Bytes()))
			body.Reset()
		}
	}
	memCorpusMeasure(t, esCorpusIndex, "/corpus/_bulk", bodies, len(docs))
}

// esCorpusIndex creates TestMemCorpus's index: an ES one, its body text.
const esCorpusIndex = `PUT /corpus {"settings":{"number_of_shards":1},"mappings":{"properties":{"body":{"type":"text"},"n":{"type":"long"}}}}`

// nativeCorpusIndex creates the index as brief index and brief copyin do:
// a native one (DefaultNativeMapping).
const nativeCorpusIndex = `PUT /_brief/corpus {"settings":{"shards":1}}`

// TestMemCorpusFiles is TestMemCorpus over files: the same documents,
// each written to a file (outside the node's data directory), indexed by
// path as brief index does (BRIEF_MEM_MODE=index, the default) or with
// their text copied in as brief copyin does (BRIEF_MEM_MODE=copyin).
// The documents are alike either way (title, url, path, body). As the
// two commands do, by default it creates a native index and writes
// through the native _bulk, in batches of at most 200 documents and 16
// MB of text; BRIEF_MEM_API=es uses an ES index and the ES _bulk.
//
//	BRIEF_MEM_CORPUS=/path/to/english.txt BRIEF_MEM_MODE=index go test -run TestMemCorpusFiles -v .
func TestMemCorpusFiles(t *testing.T) {
	path := os.Getenv("BRIEF_MEM_CORPUS")
	if path == "" {
		t.Skip("BRIEF_MEM_CORPUS names no text file")
	}
	mode := os.Getenv("BRIEF_MEM_MODE")
	if mode == "" {
		mode = "index"
	}
	api := os.Getenv("BRIEF_MEM_API")
	if api == "" {
		api = "native"
	}
	create, bulk := nativeCorpusIndex, "/_brief/corpus/_bulk"
	maxDocs, maxText := 200, 16<<20 // brief index's batches (cmd/brief docBatcher)
	switch api {
	case "native":
	case "es":
		create, bulk = esCorpusIndex, "/corpus/_bulk"
		maxDocs, maxText = 1<<30, 4<<20
	default:
		t.Fatalf("BRIEF_MEM_API %q: want native or es", api)
	}
	docs := memCorpusDocs(t, path)
	dir := t.TempDir()
	var bodies [][]byte
	var body bytes.Buffer
	content, n := 0, 0 // a request's documents, by path or not: batched alike
	for i, d := range docs {
		p := filepath.Join(dir, fmt.Sprintf("d%05d.txt", i))
		if err := os.WriteFile(p, d, 0o644); err != nil {
			t.Fatal(err)
		}
		var line []byte
		switch mode {
		case "index":
			w, ok := FileRefSpec(p, filepath.Base(p))
			if !ok {
				t.Fatalf("%s makes no document", p)
			}
			line = FileRefLine(w.Ref)
		case "copyin":
			w, ok := fileDoc(p, filepath.Base(p))
			if !ok {
				t.Fatalf("%s makes no document", p)
			}
			line = w.Source
		default:
			t.Fatalf("BRIEF_MEM_MODE %q: want index or copyin", mode)
		}
		body.WriteString(`{"index":{}}` + "\n")
		body.Write(line)
		body.WriteByte('\n')
		content += len(d)
		n++
		if content >= maxText || n >= maxDocs || i == len(docs)-1 {
			bodies = append(bodies, bytes.Clone(body.Bytes()))
			body.Reset()
			content, n = 0, 0
		}
	}
	if mode == "index" {
		bulk += "?brief_files=true"
	}
	t.Logf("brief %s, %s API: %d files in %d requests", mode, api, len(docs), len(bodies))
	memCorpusMeasure(t, create, bulk, bodies, len(docs))
}

// memCorpusMeasure starts a one-node on-disk cluster, sends bodies to
// bulk, and logs what the node took to index them, then to search.
func memCorpusMeasure(t *testing.T, create, bulk string, bodies [][]byte, ndocs int) {
	const corpus = 100 << 20
	data := t.TempDir()
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, DataDir: data, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	do := func(method, path string, body []byte) []byte {
		req, _ := http.NewRequest(method, lc.URLs[0]+path, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			t.Fatalf("%s %s: %d %s", method, path, resp.StatusCode, b[:min(len(b), 500)])
		}
		return b
	}
	method, rest, _ := strings.Cut(create, " ")
	path, cbody, _ := strings.Cut(rest, " ")
	do(method, path, []byte(cbody))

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
	// BRIEF_MEM_PEAKPROF names a file for a heap profile taken near the
	// peak (each time the live heap grows 32 MB past the last profile)
	peakProf := os.Getenv("BRIEF_MEM_PEAKPROF")
	var profiled uint64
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
					if peakProf != "" && h > profiled+32<<20 {
						profiled = h
						if f, err := os.Create(peakProf); err == nil {
							pprof.WriteHeapProfile(f)
							f.Close()
						}
					}
				}
			}
		}
	}()
	t0 := time.Now()
	for _, b := range bodies {
		r := do("POST", bulk, b)
		if bytes.Contains(r[:min(len(r), 200)], []byte(`"errors":true`)) {
			t.Fatalf("bulk errors: %s", r[:min(len(r), 1000)])
		}
	}
	bulkDone := time.Since(t0)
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
	var disk int64
	filepath.Walk(data, func(_ string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			disk += fi.Size()
		}
		return nil
	})
	var cnt struct{ Count int }
	json.Unmarshal(do("GET", "/corpus/_count", nil), &cnt)
	if cnt.Count != ndocs {
		t.Fatalf("count %d, want %d", cnt.Count, ndocs)
	}
	x := func(b float64) float64 { return b / corpus }
	ph := float64(peak.Load()) - float64(h0)
	t.Logf("%d docs of 100 MB: _bulk done %v, indexed %v", ndocs, bulkDone.Round(time.Millisecond), took.Round(100*time.Millisecond))
	rssPeak := procStatusKB("VmHWM")
	t.Logf("peak heap growth %.0f MB (%.2fx); allocated %.0f MB (%.2fx); RSS start %d MB, peak %d MB, growth %d MB (%.2fx); on disk %.0f MB (%.2fx)",
		ph/(1<<20), x(ph), float64(a1-a0)/(1<<20), x(float64(a1-a0)), rss0>>10, rssPeak>>10, (rssPeak-rss0)>>10, x(float64((rssPeak-rss0)<<10)),
		float64(disk)/(1<<20), x(float64(disk)))

	// searches: what they leave live (once, the shard phase kept a
	// decoded copy of every source), and their peak
	runtime.GC()
	h1, _ := read()
	peak.Store(0)
	stop, done = make(chan struct{}), make(chan struct{})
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
	t1 := time.Now()
	for _, q := range []string{
		`{"query":{"match":{"body":"whale"}},"size":10}`,
		`{"query":{"match_phrase":{"body":"the sea"}},"size":10}`,
		`{"query":{"bool":{"must":[{"match":{"body":"captain"}}],"filter":[{"range":{"n":{"lt":10000}}}]}},"size":10}`,
		`{"query":{"match":{"body":"whale"}},"size":10}`,
	} {
		do("POST", "/corpus/_search", []byte(q))
	}
	took = time.Since(t1)
	close(stop)
	<-done
	runtime.GC()
	h2, _ := read()
	t.Logf("4 searches %v: peak heap above the index's %.0f MB (%.2fx); left live %.0f MB (%.2fx)",
		took.Round(time.Millisecond), (float64(peak.Load())-float64(h1))/(1<<20), x(float64(peak.Load())-float64(h1)),
		(float64(h2)-float64(h1))/(1<<20), x(float64(h2)-float64(h1)))
}

// memCorpusDocs splits the first 100 MB of the text file at path into
// documents of about 4 KB, at a space; tantivy's benchmark splits alike.
func memCorpusDocs(t *testing.T, path string) [][]byte {
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const corpus = 100 << 20
	if len(raw) < corpus {
		t.Fatalf("%s: %d bytes, want at least 100 MB", path, len(raw))
	}
	raw = raw[:corpus]
	var docs [][]byte
	for len(raw) > 0 {
		n := min(4096, len(raw))
		if n < len(raw) {
			if i := bytes.LastIndexByte(raw[:n], ' '); i > 2048 {
				n = i + 1
			}
		}
		docs = append(docs, raw[:n])
		raw = raw[n:]
	}
	return docs
}

// resetPeakRSS restarts the process's peak RSS (VmHWM) from its current
// RSS, so a measure's peak excludes what came before it (Linux).
func resetPeakRSS() { os.WriteFile("/proc/self/clear_refs", []byte("5"), 0) }

func procStatusKB(key string) int64 {
	b, _ := os.ReadFile("/proc/self/status")
	for _, l := range bytes.Split(b, []byte("\n")) {
		if f := bytes.Fields(l); len(f) >= 2 && string(f[0]) == key+":" {
			var n int64
			for _, c := range f[1] {
				n = n*10 + int64(c-'0')
			}
			return n
		}
	}
	return 0
}
