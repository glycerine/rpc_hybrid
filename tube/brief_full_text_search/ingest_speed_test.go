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
// again, as a client of it must (bulk). Run it on any directory:
//
//	BRIEF_COMPARE_INGEST=~/rpc_hybrid go test -run TestIngestSpeed -v
func TestIngestSpeed(t *testing.T) {
	corpus := os.Getenv("BRIEF_COMPARE_INGEST")
	if corpus == "" {
		t.Skip("BRIEF_COMPARE_INGEST=dir times ingesting dir into brief and Quickwit")
	}
	if strings.HasPrefix(corpus, "~/") {
		home, _ := os.UserHomeDir()
		corpus = filepath.Join(home, corpus[2:])
	}
	corpus, err := filepath.Abs(corpus)
	if err != nil {
		t.Fatal(err)
	}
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
	err = walkDirDocs(corpus, nil, nil, FileRefSpec, func(d WriteReq, p string) error {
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
	defer lc.Close()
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
}
