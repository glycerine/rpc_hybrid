// Command esproxy sits between Kibana and a real Elasticsearch and logs
// every exchange as one JSON line (OPENSEARCH_DASH_SPEC §8.2): the capture that is
// the source of truth for what Brief's Elasticsearch API must answer.
//
//	esproxy -listen :9201 -target http://127.0.0.1:9200 -out capture.jsonl
package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"flag"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"sync"
	"time"
)

type exchange struct {
	TS         time.Time         `json:"ts"`
	Method     string            `json:"method"`
	Path       string            `json:"path"`
	Query      string            `json:"query,omitempty"`
	ReqHeaders map[string]string `json:"reqHeaders,omitempty"`
	ReqBody    any               `json:"reqBody,omitempty"`
	Status     int               `json:"status"`
	RespHeader map[string]string `json:"respHeaders,omitempty"`
	RespBody   any               `json:"respBody,omitempty"`
	DurationMs float64           `json:"durationMs"`
}

var keepHeaders = []string{"Content-Type", "Accept", "X-Opaque-Id", "X-Elastic-Product-Origin",
	"X-Elastic-Product", "X-Elasticsearch-Async-Id", "X-Elasticsearch-Async-Is-Running", "Warning"}

func headers(h http.Header) map[string]string {
	m := map[string]string{}
	for _, k := range keepHeaders {
		if v := h.Get(k); v != "" {
			m[k] = v
		}
	}
	return m
}

// body decodes JSON or NDJSON for readability; otherwise a string.
func body(b []byte, enc string) any {
	if enc == "gzip" {
		if r, err := gzip.NewReader(bytes.NewReader(b)); err == nil {
			if d, err := io.ReadAll(r); err == nil {
				b = d
			}
		}
	}
	if len(bytes.TrimSpace(b)) == 0 {
		return nil
	}
	var v any
	if json.Unmarshal(b, &v) == nil {
		return v
	}
	var lines []any
	for _, l := range bytes.Split(bytes.TrimSpace(b), []byte("\n")) {
		var x any
		if json.Unmarshal(l, &x) != nil {
			return string(b)
		}
		lines = append(lines, x)
	}
	return map[string]any{"ndjson": lines}
}

type recorder struct {
	http.ResponseWriter
	status int
	buf    bytes.Buffer
}

func (r *recorder) WriteHeader(c int)           { r.status = c; r.ResponseWriter.WriteHeader(c) }
func (r *recorder) Write(b []byte) (int, error) { r.buf.Write(b); return r.ResponseWriter.Write(b) }
func (r *recorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func main() {
	listen := flag.String("listen", ":9201", "listen address")
	target := flag.String("target", "http://127.0.0.1:9200", "Elasticsearch URL")
	out := flag.String("out", "capture.jsonl", "output file")
	flag.Parse()
	u, err := url.Parse(*target)
	if err != nil {
		log.Fatal(err)
	}
	f, err := os.Create(*out)
	if err != nil {
		log.Fatal(err)
	}
	var mu sync.Mutex
	enc := json.NewEncoder(f)
	proxy := httputil.NewSingleHostReverseProxy(u)
	http.ListenAndServe(*listen, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rb, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(rb))
		r.Header.Del("Accept-Encoding") // keep responses readable
		rec := &recorder{ResponseWriter: w, status: 200}
		proxy.ServeHTTP(rec, r)
		ex := exchange{TS: start, Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery,
			ReqHeaders: headers(r.Header), ReqBody: body(rb, r.Header.Get("Content-Encoding")),
			Status: rec.status, RespHeader: headers(w.Header()),
			RespBody:   body(rec.buf.Bytes(), w.Header().Get("Content-Encoding")),
			DurationMs: float64(time.Since(start).Microseconds()) / 1000}
		mu.Lock()
		enc.Encode(ex)
		mu.Unlock()
	}))
}
