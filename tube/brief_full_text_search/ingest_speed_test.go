package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestIngestSpeed times ingesting a directory of files into brief and,
// with docker and Quickwit's image (BRIEF_QUICKWIT_IMAGE, pulled
// beforehand), into Quickwit: the same documents (the sources brief
// copyin stores) in the same _bulk requests (up to 200 documents or
// 4 MB each, BRIEF_INGEST_INFLIGHT at a time, default 4), from the first
// request until a search finds them all. The request bodies are built
// before the clock starts. brief is timed copied in (fc) and by path
// (fi, its bodies file references: the server reads the files); Quickwit
// through its Elasticsearch-compatible _bulk, the last request forcing a
// commit (refresh=true), as its documents are searchable only once
// committed. Documents Quickwit turns away as rate limited are sent
// again, as a client of it must (bulk). Then it logs each one's data
// directory on disk: the space allocated (as du counts it) and the
// files' sizes, by part. Run it on any directory, or .tar.gz of one:
//
//	BRIEF_COMPARE_INGEST=test_vectors/corpus.tar.gz go test -run TestIngestSpeed -v
func TestIngestSpeed(t *testing.T) {
	corpus := testCorpus(t, "BRIEF_COMPARE_INGEST", "times ingesting it into brief and Quickwit")
	inflight := 4
	if v, err := strconv.Atoi(os.Getenv("BRIEF_INGEST_INFLIGHT")); err == nil && v > 0 {
		inflight = v
	}
	tmp := t.TempDir()

	// the request bodies: brief's fc and fi, Quickwit's
	type bodies struct {
		reqs [][]byte
		cur  []byte
		n    int
	}
	add := func(b *bodies, action, doc []byte) {
		b.cur = append(append(append(append(b.cur, action...), '\n'), doc...), '\n')
		if b.n++; b.n%200 == 0 || len(b.cur) > 4<<20 {
			b.reqs, b.cur = append(b.reqs, b.cur), nil
		}
	}
	var fc, fi, qw bodies
	var srcBytes int64
	err := walkDirDocs(corpus, nil, nil, FileRefSpec, func(d WriteReq, p string) error {
		rel, _ := filepath.Rel(corpus, p)
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		src := fileSource(p, rel, b)
		srcBytes += int64(len(src))
		action := fmt.Appendf(nil, `{"index":{"_id":%q}}`, d.ID)
		add(&fc, action, src)
		add(&fi, action, FileRefLine(d.Ref))
		add(&qw, []byte(`{"create":{"_index":"brief"}}`), src)
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	n := fc.n
	if n == 0 {
		t.Fatalf("%s: no documents", corpus)
	}
	for _, b := range []*bodies{&fc, &fi, &qw} {
		if len(b.cur) > 0 {
			b.reqs, b.cur = append(b.reqs, b.cur), nil
		}
	}

	post := func(url string, body []byte, ctype string) []byte {
		resp, err := http.Post(url, ctype, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != 200 {
			t.Fatalf("POST %s: %d %.400s", url, resp.StatusCode, out)
		}
		return out
	}
	// bulk posts a _bulk body until every document is taken: items the
	// server turns away as rate limited (Quickwit, when its ingest shards
	// are full: 429, rate_limited_exception, in a 200 reply) are sent
	// again after a pause, as an Elasticsearch client retries them; any
	// other item error fails the test.
	var retried atomic.Int64
	bulk := func(url string, body []byte) {
		for pause := 50 * time.Millisecond; ; pause = min(2*pause, time.Second) {
			var r struct {
				Errors bool
				Items  []map[string]struct {
					Status int
					Error  *struct{ Type, Reason string }
				}
			}
			out := post(url, body, "application/x-ndjson")
			if err := json.Unmarshal(out, &r); err != nil {
				t.Fatalf("POST %s: %v: %.400s", url, err, out)
			}
			if !r.Errors {
				return
			}
			lines := bytes.Split(bytes.TrimSuffix(body, []byte("\n")), []byte("\n"))
			var again []byte
			for i, it := range r.Items {
				for _, res := range it {
					if res.Error == nil {
						continue
					}
					if res.Status != 429 && res.Error.Type != "rate_limited_exception" {
						t.Fatalf("POST %s: item %d: %d %s: %s", url, i, res.Status, res.Error.Type, res.Error.Reason)
					}
					again = append(append(append(append(again, lines[2*i]...), '\n'), lines[2*i+1]...), '\n')
					retried.Add(1)
				}
			}
			body = again
			time.Sleep(pause)
		}
	}
	// send posts reqs to url, inflight at a time; the last alone, after
	// the rest, to lastURL. It returns when the rest were answered.
	send := func(url, lastURL string, reqs [][]byte) time.Time {
		sem := make(chan struct{}, inflight)
		var wg sync.WaitGroup
		for _, r := range reqs[:len(reqs)-1] {
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer func() { <-sem; wg.Done() }()
				bulk(url, r)
			}()
		}
		wg.Wait()
		rest := time.Now()
		bulk(lastURL, reqs[len(reqs)-1])
		return rest
	}
	mb := float64(srcBytes) / 1e6
	// d: until searchable; rest, acked: until all requests but the last,
	// and all, were answered
	report := func(name string, d, rest, acked time.Duration) {
		t.Logf("%-22s %8v  %7.0f docs/s  %6.1f MB/s of sources  (requests answered: all but the last %v, all %v; %d documents sent again)",
			name, d.Round(time.Millisecond), float64(n)/d.Seconds(), mb/d.Seconds(),
			rest.Round(time.Millisecond), acked.Round(time.Millisecond), retried.Swap(0))
	}
	t.Logf("%s: %d documents, %.2f MB of sources, %d requests, %d in flight", corpus, n, mb, len(fc.reqs), inflight)

	// brief: one node on disk
	data := filepath.Join(tmp, "brief")
	if err := os.MkdirAll(data, 0o700); err != nil {
		t.Fatal(err)
	}
	lc, err := StartLocalCluster(context.Background(), LocalClusterConfig{Nodes: 1, DataDir: data, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			lc.Close()
		}
	}()
	base := lc.URLs[0]
	for _, ix := range []struct {
		name, q, label string
		b              *bodies
	}{{"fc", "", "brief copied in (fc)", &fc}, {"fi", "?brief_files=true", "brief by path (fi)", &fi}} {
		req, _ := http.NewRequest("PUT", base+"/"+ix.name, bytes.NewReader(FilesIndexBody(0)))
		req.Header.Set("Content-Type", "application/json")
		if resp, err := http.DefaultClient.Do(req); err != nil || resp.StatusCode != 200 {
			t.Fatalf("creating %s: %v %v", ix.name, err, resp)
		} else {
			resp.Body.Close()
		}
		t0 := time.Now()
		url := base + "/" + ix.name + "/_bulk" + ix.q
		rest := send(url, url, ix.b.reqs).Sub(t0)
		acked := time.Since(t0)
		post(base+"/"+ix.name+"/_refresh", nil, "application/json")
		d := time.Since(t0)
		var c struct{ Count int }
		json.Unmarshal(post(base+"/"+ix.name+"/_count", []byte(`{}`), "application/json"), &c)
		if c.Count != n {
			t.Fatalf("brief %s: %d documents searchable, want %d", ix.name, c.Count, n)
		}
		report(ix.label, d, rest, acked)
	}
	// on disk: each index's shard directories once persisting and
	// merging settle (the segments on disk hold the n documents,
	// unchanged a moment), and the store is flushed (the cluster closes)
	for _, ix := range []string{"fc", "fi"} {
		var size int64
		var segs int
		var docs uint64
		for k, stable := 0, 0; stable < 2; k++ {
			if k == 600 {
				t.Fatalf("brief %s: segments on disk hold %d documents of %d", ix, docs, n)
			}
			time.Sleep(100 * time.Millisecond)
			s2, g2, d2, _ := briefIndexSize(t, data, ix)
			if d2 == uint64(n) && s2 == size && g2 == segs {
				stable++
			} else {
				stable = 0
			}
			size, segs, docs = s2, g2, d2
		}
		t.Logf("brief %s: %d segment(s) on disk", ix, segs)
	}
	lc.Close()
	closed = true
	for _, ix := range []string{"fc", "fi"} {
		shards, _ := filepath.Glob(filepath.Join(data, "*", ix+"-*"))
		t.Logf("brief %s on disk: %s", ix, treeSizes(shards, 2))
	}

	// Quickwit
	docker, image, why := quickwitImage()
	if why != "" {
		t.Logf("quickwit: not run: %s", why)
		return
	}
	qwdata := filepath.Join(tmp, "qwdata")
	if err := os.MkdirAll(qwdata, 0o700); err != nil {
		t.Fatal(err)
	}
	url, _ := startQuickwit(t, docker, image, qwdata)
	t0 := time.Now()
	rest := send(url+"/api/v1/_elastic/_bulk", url+"/api/v1/_elastic/_bulk?refresh=true", qw.reqs).Sub(t0)
	acked := time.Since(t0)
	for k := 0; ; k++ {
		resp, err := http.Get(url + "/api/v1/brief/search?query=*&max_hits=0")
		if err != nil {
			t.Fatal(err)
		}
		var r struct {
			NumHits int `json:"num_hits"`
		}
		json.NewDecoder(resp.Body).Decode(&r)
		resp.Body.Close()
		if r.NumHits == n {
			break
		}
		if k == 6000 {
			t.Fatalf("quickwit: %d documents searchable after 10 minutes, want %d", r.NumHits, n)
		}
		time.Sleep(100 * time.Millisecond)
	}
	report("quickwit", time.Since(t0), rest, acked)
	// on disk, as the import left it: splits and metastore (indexes),
	// write-ahead log (queues), and the rest
	splits, _ := filepath.Glob(filepath.Join(qwdata, "indexes", "brief", "*.split"))
	t.Logf("quickwit on disk, %d split(s): %s", len(splits), treeSizes([]string{qwdata}, 1))
}

// treeSizes describes the files under roots on disk: the space they
// take (allocated, as du counts it) and their sizes, in all and by their
// first depth path levels below a root (e.g. 2: "0/docs.yoga" in a
// shard directory), most space first.
func treeSizes(roots []string, depth int) string {
	type sz struct{ alloc, size int64 }
	by := map[string]*sz{}
	var total sz
	for _, root := range roots {
		filepath.WalkDir(root, func(p string, e fs.DirEntry, err error) error {
			if err != nil || !e.Type().IsRegular() {
				return nil
			}
			fi, err := e.Info()
			if err != nil {
				return nil
			}
			rel, _ := filepath.Rel(root, p)
			parts := strings.Split(rel, string(filepath.Separator))
			key := strings.Join(parts[:min(depth, len(parts)-1)], "/")
			if key == "" {
				key = "(top)"
			}
			if by[key] == nil {
				by[key] = &sz{}
			}
			a := allocBytes(fi)
			by[key].alloc += a
			by[key].size += fi.Size()
			total.alloc += a
			total.size += fi.Size()
			return nil
		})
	}
	keys := make([]string, 0, len(by))
	for k := range by {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return by[keys[i]].alloc > by[keys[j]].alloc })
	mb := func(b int64) string { return fmt.Sprintf("%.2f MB", float64(b)/1e6) }
	var b strings.Builder
	fmt.Fprintf(&b, "%s allocated, files %s:", mb(total.alloc), mb(total.size))
	for i, k := range keys {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, " %s %s (files %s)", k, mb(by[k].alloc), mb(by[k].size))
	}
	return b.String()
}
