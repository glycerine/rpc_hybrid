package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

// brief index and copyin keep several bulk requests in flight, rather
// than waiting for each before walking on: the node indexes one batch
// while the next is read and sent. Every file is still indexed.
func TestIndexKeepsBulksInFlight(t *testing.T) {
	lc, err := brief.StartLocalCluster(context.Background(), brief.LocalClusterConfig{Nodes: 1, HTTPHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close()
	target, _ := url.Parse(lc.URLs[0])
	rp := httputil.NewSingleHostReverseProxy(target)
	var cur, most atomic.Int64
	var mu sync.Mutex
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/_bulk") {
			n := cur.Add(1)
			mu.Lock()
			most.Store(max(most.Load(), n))
			mu.Unlock()
			time.Sleep(30 * time.Millisecond)
			defer cur.Add(-1)
		}
		rp.ServeHTTP(w, r)
	}))
	defer proxy.Close()
	dir := t.TempDir()
	for i := 0; i < 1000; i++ {
		os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%04d.txt", i)), []byte(fmt.Sprintf("file %d words", i)), 0o644)
	}
	for _, cmd := range []string{"index", "copyin"} {
		most.Store(0)
		var out, errb bytes.Buffer
		if code := run(context.Background(), []string{cmd, "-url", proxy.URL, cmd + "p", dir}, strings.NewReader(""), &out, &errb); code != 0 || !strings.Contains(out.String(), "indexed 1000 files") {
			t.Fatalf("brief %s: exit %d\n%s%s", cmd, code, out.String(), errb.String())
		}
		if m := most.Load(); m < 2 {
			t.Errorf("brief %s: at most %d bulk request in flight", cmd, m)
		}
		resp, err := http.Get(lc.URLs[0] + "/" + cmd + "p/_count")
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if !strings.Contains(string(b), `"count":1000`) {
			t.Fatalf("brief %s: %s", cmd, b)
		}
	}
}
