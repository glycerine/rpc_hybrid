package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-rod/rod"
	"github.com/go-rod/rod/lib/launcher"
	"github.com/go-rod/rod/lib/proto"

	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

// TestOSDOnBrief runs OpenSearch-Dashboards on a Brief node with brief
// osd, as a user would, and uses it as a user would: it installs the
// three sample data sets (flights, logs, ecommerce), searches as Discover
// does, and opens every sample dashboard, Discover and the visualization
// list in a headless browser (Chrome), waiting for each to finish
// rendering. A recording proxy between OSD and Brief logs every call OSD
// makes. It fails on what a user would see go wrong: a call Brief
// answers 5xx, an OSD API call from the browser that fails, a panel in
// error, an error toast, a page that does not finish rendering.
//
// It is slow (a minute or two for each OSD), so it runs only when asked:
//
//	BRIEF_OSD_TEST=core       OSD without its bundled plugins
//	BRIEF_OSD_TEST=full       the official image, all its plugins
//	BRIEF_OSD_TEST=core,full  both
//
// It needs docker with the OSD image pulled (BRIEF_OSD_IMAGE, default
// opensearchproject/opensearch-dashboards:latest: the test does not pull
// it), or BRIEF_OSD_HOME, a local OSD installation (as brief osd -home);
// and Chrome (BRIEF_CHROME, default: found on the PATH) for the browser
// part, skipped without it.
func TestOSDOnBrief(t *testing.T) {
	modes := os.Getenv("BRIEF_OSD_TEST")
	if modes == "" {
		t.Skip("BRIEF_OSD_TEST=core, full or core,full runs OpenSearch-Dashboards on Brief")
	}
	image := os.Getenv("BRIEF_OSD_IMAGE")
	if image == "" {
		image = brief.DefaultOSDImage
	}
	home := os.Getenv("BRIEF_OSD_HOME")
	if home == "" {
		if err := exec.Command("docker", "image", "inspect", image).Run(); err != nil {
			t.Skipf("no docker image %s (docker pull %s), and no BRIEF_OSD_HOME", image, image)
		}
	}
	for _, mode := range strings.Split(modes, ",") {
		t.Run(mode, func(t *testing.T) { osdOnBrief(t, mode == "core", home, image) })
	}
}

// osdCall is one call OSD made to Brief.
type osdCall struct {
	method, path string
	status       int
	took         time.Duration
	req, resp    string // bodies, for a call that failed
}

// recordingProxy forwards to its target (a Brief node, which may restart
// on another port) and records each call.
type recordingProxy struct {
	mu     sync.Mutex
	calls  []osdCall
	target *httputil.ReverseProxy
}

func (rp *recordingProxy) setTarget(u string) {
	tu, err := url.Parse(u)
	if err != nil {
		panic(err)
	}
	rp.mu.Lock()
	rp.target = httputil.NewSingleHostReverseProxy(tu)
	rp.mu.Unlock()
}

func (rp *recordingProxy) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rp.mu.Lock()
		px := rp.target
		rp.mu.Unlock()
		var reqBody []byte
		if r.Body != nil {
			reqBody, _ = io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(reqBody))
		}
		rec := &statusRecorder{ResponseWriter: w, status: 200}
		t0 := time.Now()
		px.ServeHTTP(rec, r)
		c := osdCall{method: r.Method, path: r.URL.Path, status: rec.status, took: time.Since(t0)}
		if rec.status >= 400 {
			if r.Header.Get("Content-Encoding") == "gzip" {
				if zr, err := gzip.NewReader(bytes.NewReader(reqBody)); err == nil {
					if b, err := io.ReadAll(zr); err == nil {
						reqBody = b
					}
				}
			}
			c.req, c.resp = fmt.Sprintf("(%d bytes, %s %q) %s", len(reqBody), r.URL.RawQuery, r.Header.Get("Content-Type"), clip(string(reqBody), 3000)), clip(rec.body.String(), 600)
		}
		rp.mu.Lock()
		rp.calls = append(rp.calls, c)
		rp.mu.Unlock()
	})
}

func (rp *recordingProxy) snapshot() []osdCall {
	rp.mu.Lock()
	defer rp.mu.Unlock()
	return append([]osdCall(nil), rp.calls...)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
	body   bytes.Buffer // of an error response
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status >= 400 && s.body.Len() < 4096 {
		s.body.Write(b)
	}
	return s.ResponseWriter.Write(b)
}

func (s *statusRecorder) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func osdOnBrief(t *testing.T, core bool, home, image string) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rig := newOSDRig(t, ctx, core, home, image)
	rp, backend, launch := rig.rp, rig.backend, rig.launch
	osdURL, stopOSD := launch()
	stopped := false
	defer func() {
		if !stopped {
			stopOSD()
		}
	}()

	osd := &osdAPI{t: t, base: osdURL}

	// the sample data sets
	for _, ds := range []string{"flights", "logs", "ecommerce"} {
		st, body := osd.do("POST", "/api/sample_data/"+ds, nil)
		if st != 200 {
			t.Errorf("installing sample data %s: %d %s", ds, st, clip(body, 400))
		}
	}

	// Discover's search, through OSD
	var sr struct {
		RawResponse struct {
			Hits struct {
				Total any
				Hits  []json.RawMessage
			}
			Aggregations map[string]struct{ Buckets []any }
		}
	}
	st, body := osd.do("POST", "/internal/search/opensearch-with-long-numerals", map[string]any{"params": map[string]any{
		"index": "opensearch_dashboards_sample_data_flights",
		"body": map[string]any{
			"size": 500, "version": true, "sort": []any{map[string]any{"timestamp": map[string]any{"order": "desc", "unmapped_type": "boolean"}}},
			"aggs":            map[string]any{"2": map[string]any{"date_histogram": map[string]any{"field": "timestamp", "fixed_interval": "3h", "time_zone": "UTC", "min_doc_count": 1}}},
			"stored_fields":   []any{"*"},
			"docvalue_fields": []any{map[string]any{"field": "timestamp", "format": "date_time"}},
			"_source":         map[string]any{"excludes": []any{}},
			"query":           map[string]any{"bool": map[string]any{"filter": []any{map[string]any{"range": map[string]any{"timestamp": map[string]any{"gte": "now-60d", "lte": "now+60d", "format": "strict_date_optional_time"}}}}, "must": []any{map[string]any{"query_string": map[string]any{"query": "Carrier:\"Logstash Airways\"", "analyze_wildcard": true}}}}},
			"highlight":       map[string]any{"pre_tags": []any{"@opensearch-dashboards-highlighted-field@"}, "post_tags": []any{"@/opensearch-dashboards-highlighted-field@"}, "fields": map[string]any{"*": map[string]any{}}, "fragment_size": 2147483647},
		},
	}})
	if st != 200 || json.Unmarshal([]byte(body), &sr) != nil || len(sr.RawResponse.Hits.Hits) == 0 || len(sr.RawResponse.Aggregations["2"].Buckets) == 0 {
		t.Errorf("Discover's search: %d %s", st, clip(body, 600))
	} else {
		t.Logf("Discover's search: %v hits, %d buckets", sr.RawResponse.Hits.Total, len(sr.RawResponse.Aggregations["2"].Buckets))
	}

	// in a browser: every sample dashboard, Discover, the visualizations,
	// over eight days of the sample data (which spans from ten days back
	// to fifty ahead): over months, the logs dashboard's hourly TSVB table
	// asks for more than search.max_buckets, and OpenSearch fails it too.
	// The window is tall so a dashboard's lower panels render as well.
	// home first: the browser's first page loads OSD's bundles
	pages := []osdPage{{name: "home", path: "/app/home#/", selector: `[data-test-subj="homeApp"], .homWelcome, .home-app, #opensearch-dashboards-body`}}
	var dashes struct {
		SavedObjects []struct {
			ID         string
			Attributes struct{ Title string }
		} `json:"saved_objects"`
	}
	_, body = osd.do("GET", "/api/saved_objects/_find?type=dashboard&per_page=100", nil)
	json.Unmarshal([]byte(body), &dashes)
	for _, d := range dashes.SavedObjects {
		pages = append(pages, osdPage{name: "dashboard " + d.Attributes.Title, path: "/app/dashboards#/view/" + d.ID + "?_g=(time:(from:now-7d,to:now%2B1d))", panels: true})
	}
	if len(dashes.SavedObjects) == 0 {
		t.Errorf("no sample dashboards: %s", clip(body, 400))
	}
	pages = append(pages, discoverQueries(t, osd, backend)...)
	pages = append(pages,
		osdPage{name: "discover", path: "/app/data-explorer/discover#?_g=(time:(from:now-7d,to:now%2B1d))", selector: `[data-test-subj="discoverTable"], [data-test-subj="docTableHeader"], .osdDocTable, [data-test-subj="osdDocTableCellDataField"]`},
		osdPage{name: "visualize list", path: "/app/visualize#/", selector: `[data-test-subj="visualizationLandingPage"], [data-test-subj="itemsInMemTable"], .euiBasicTable`},
	)
	if !core {
		// the bundled plugins whose OpenSearch side Brief serves
		const any = `.euiPageBody, .euiPage, [class*="euiPageTemplate"], .euiPanel, .euiTitle`
		for _, pg := range []osdPage{
			{name: "index management: indices", path: "/app/opensearch_index_management_dashboards#/indices"},
			{name: "index management: policies", path: "/app/opensearch_index_management_dashboards#/index-policies"},
			{name: "alerting", path: "/app/alerting#/dashboard"},
			{name: "alerting: monitors", path: "/app/alerting#/monitors"},
			{name: "query workbench", path: "/app/opensearch-query-workbench#/"},
			{name: "notebooks", path: "/app/observability-notebooks#/"},
			{name: "notifications: channels", path: "/app/notifications-dashboards#/channels"},
			{name: "reports", path: "/app/reports-dashboards#/"},
		} {
			pg.selector = any
			pages = append(pages, pg)
		}
	}
	browse(t, osdURL, pages)

	osdFlows(t, osd)

	// OSD again, on the same Brief data after Brief restarts: the saved
	// objects are all there, with no migration, and a dashboard renders
	stopOSD()
	stopped = true
	nDash := len(dashes.SavedObjects)
	rig.restartBrief()
	osdURL, stopOSD = launch()
	stopped = false
	osd = &osdAPI{t: t, base: osdURL}
	_, body = osd.do("GET", "/api/saved_objects/_find?type=dashboard&per_page=100", nil)
	dashes.SavedObjects = nil
	json.Unmarshal([]byte(body), &dashes)
	if len(dashes.SavedObjects) != nDash {
		t.Errorf("after restarts: %d dashboards, want %d: %s", len(dashes.SavedObjects), nDash, clip(body, 300))
	}
	var again []osdPage
	for _, pg := range pages {
		if strings.Contains(pg.name, "Web Traffic") || pg.name == "discover" {
			pg.name += " after restarts"
			again = append(again, pg)
		}
	}
	browse(t, osdURL, again)

	// what Brief answered
	calls := rp.snapshot()
	t.Logf("%d calls to Brief in all\n%s", len(calls), reportCalls(calls))
	for _, c := range calls {
		if c.status >= 500 {
			t.Errorf("Brief answered %s %s with %d: %s\n  request: %s", c.method, c.path, c.status, c.resp, c.req)
		}
	}
}

// osdRig is a Brief node on disk, behind a recording proxy, and a way
// to run OSD on it with brief osd.
type osdRig struct {
	t       *testing.T
	ctx     context.Context
	dataDir string
	lc      *brief.LocalCluster
	rp      *recordingProxy
	backend string // the proxy's URL, which OSD is given
	args    []string
}

func newOSDRig(t *testing.T, ctx context.Context, core bool, home, image string) *osdRig {
	r := &osdRig{t: t, ctx: ctx, dataDir: t.TempDir(), rp: &recordingProxy{}}
	r.startBrief()
	t.Cleanup(func() { r.lc.Close() })
	pl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	psrv := &http.Server{Handler: r.rp.handler()}
	go psrv.Serve(pl)
	t.Cleanup(func() { psrv.Close() })
	r.backend = "http://" + pl.Addr().String()
	r.args = []string{"-backend", r.backend, "-listen", freePort(t), "-no-pull", "-image", image, "-log", "-wait", "8m"}
	if core {
		r.args = append(r.args, "-core")
	}
	if home != "" {
		r.args = append(r.args, "-home", home)
	}
	return r
}

// startBrief starts the Brief node on the rig's data, and points the
// proxy at it.
func (r *osdRig) startBrief() {
	lc, err := brief.StartLocalCluster(r.ctx, brief.LocalClusterConfig{Nodes: 1, DataDir: r.dataDir, HTTPHost: "127.0.0.1"})
	if err != nil {
		r.t.Fatal(err)
	}
	r.lc = lc
	r.rp.setTarget(lc.URLs[0])
}

func (r *osdRig) restartBrief() {
	r.lc.Close()
	r.startBrief()
}

// launch runs OSD by brief osd until it is ready, returning its URL and
// how to stop it.
func (r *osdRig) launch() (string, func()) {
	t, rp := r.t, r.rp
	octx, ocancel := context.WithCancel(r.ctx)
	var osdLog bytes.Buffer
	var logMu sync.Mutex
	logw := writerFunc(func(b []byte) (int, error) { logMu.Lock(); defer logMu.Unlock(); return osdLog.Write(b) })
	readyc := make(chan string, 1)
	exited := make(chan int, 1)
	go func() { exited <- osdCmd(octx, r.args, io.Discard, logw, func(u string) { readyc <- u }) }()
	t0, n0 := time.Now(), len(rp.snapshot())
	select {
	case u := <-readyc:
		t.Logf("OSD ready at %s in %v (%d calls to Brief)", u, time.Since(t0).Round(time.Second), len(rp.snapshot())-n0)
		return u, func() {
			ocancel()
			select {
			case <-exited:
			case <-time.After(time.Minute):
				t.Error("brief osd did not stop")
			}
		}
	case code := <-exited:
		ocancel()
		logMu.Lock()
		t.Fatalf("brief osd exited %d before OSD was ready; its log ends:\n%s\n%s", code, tail(osdLog.String(), 40), reportCalls(rp.snapshot()))
	}
	return "", nil
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(b []byte) (int, error) { return f(b) }

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// reportCalls tabulates the calls: each method and path (ids folded)
// by status, and every one Brief answered with an error.
func reportCalls(calls []osdCall) string {
	type key struct {
		mp     string
		status int
	}
	n := map[key]int{}
	for _, c := range calls {
		n[key{c.method + " " + foldPath(c.path), c.status}]++
	}
	keys := make([]key, 0, len(n))
	for k := range n {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].mp != keys[j].mp {
			return keys[i].mp < keys[j].mp
		}
		return keys[i].status < keys[j].status
	})
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "  %4d x %d %s\n", n[k], k.status, k.mp)
	}
	for _, c := range calls {
		if c.status >= 400 {
			fmt.Fprintf(&b, "  error %d %s %s: %s\n    request: %s\n", c.status, c.method, c.path, c.resp, c.req)
		}
	}
	return b.String()
}

// foldPath folds a path's ids (long, or with digits) into {id}, so like
// calls tabulate together.
func foldPath(p string) string {
	parts := strings.Split(p, "/")
	for i, s := range parts {
		if len(s) > 24 || (strings.ContainsAny(s, "0123456789") && len(s) > 8 && !strings.HasPrefix(s, "_")) {
			parts[i] = "{id}"
		}
	}
	return strings.Join(parts, "/")
}

// osdAPI calls OSD's HTTP API as its browser code does.
type osdAPI struct {
	t    *testing.T
	base string
}

func (o *osdAPI) do(method, path string, body any) (int, string) {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, o.base+path, rd)
	req.Header.Set("osd-xsrf", "true")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		o.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// osdPage is a page to open: done when every element marked
// data-render-complete is "true" (panels: a dashboard's), else when
// selector matches.
type osdPage struct {
	name, path, selector string
	panels               bool
	hits                 int64 // Discover: the hit count it must show; -1 or 0: not checked
	// kb: Discover's columns are bytes and the scripted bytes_kb, which
	// every row must show as bytes/1024
	kb bool
}

// browse opens each page in headless Chrome and fails on what goes
// wrong: OSD API calls that fail, JavaScript exceptions, error toasts,
// panels in error, pages that do not finish rendering.
func browse(t *testing.T, base string, pages []osdPage) {
	bin := os.Getenv("BRIEF_CHROME")
	if bin == "" {
		var ok bool
		if bin, ok = launcher.LookPath(); !ok {
			t.Log("no Chrome: the browser part is skipped (BRIEF_CHROME)")
			return
		}
	}
	// a time zone: without one (TZ unset, no /etc/localtime) Chrome
	// reports "Etc/Unknown", which OSD's moment-timezone rejects
	u, err := launcher.New().Bin(bin).Headless(true).UserDataDir(filepath.Join(t.TempDir(), "chrome")).
		Env(append(os.Environ(), "TZ=UTC")...).
		Set("no-sandbox").Set("window-size", "1600,6000").Launch()
	if err != nil {
		t.Fatalf("starting Chrome %s: %v", bin, err)
	}
	browser := rod.New().ControlURL(u)
	if err := browser.Connect(); err != nil {
		t.Fatal(err)
	}
	defer browser.Close()
	for _, pg := range pages {
		t.Run(strings.ReplaceAll(pg.name, "/", "_"), func(t *testing.T) { openPage(t, browser, base, pg) })
	}
}

func openPage(t *testing.T, browser *rod.Browser, base string, pg osdPage) {
	page, err := browser.Page(proto.TargetCreateTarget{URL: "about:blank"})
	if err != nil {
		t.Fatal(err)
	}
	defer page.Close()
	var mu sync.Mutex
	var problems []string
	note := func(f string, a ...any) {
		mu.Lock()
		problems = append(problems, fmt.Sprintf(f, a...))
		mu.Unlock()
	}
	proto.EmulationSetTimezoneOverride{TimezoneID: "UTC"}.Call(page)
	proto.NetworkEnable{}.Call(page)
	proto.RuntimeEnable{}.Call(page)
	urls := map[proto.NetworkRequestID]string{}
	go page.EachEvent(func(e *proto.NetworkRequestWillBeSent) {
		mu.Lock()
		urls[e.RequestID] = e.Request.Method + " " + e.Request.URL
		mu.Unlock()
	}, func(e *proto.NetworkResponseReceived) {
		// the security dashboards plugin is off (brief osd disables it, as
		// Brief's security is off), so OSD itself has no such route
		if strings.Contains(e.Response.URL, "/api/v1/auth/resource_sharing_enabled") {
			return
		}
		if e.Response.Status >= 500 || (e.Response.Status >= 400 && (strings.Contains(e.Response.URL, "/api/") || strings.Contains(e.Response.URL, "/internal/"))) {
			mu.Lock()
			u := urls[e.RequestID]
			mu.Unlock()
			note("HTTP %d: %s", e.Response.Status, u)
		}
	}, func(e *proto.RuntimeExceptionThrown) {
		note("exception: %s", clip(e.ExceptionDetails.Text+" "+exceptionText(e), 400))
	})()

	t0 := time.Now()
	if err := page.Timeout(time.Minute).Navigate(base + pg.path); err != nil {
		t.Fatalf("%s: %v", pg.path, err)
	}
	page.Timeout(time.Minute).WaitLoad()
	// wait until it has rendered: up to 90s
	done := false
	var state string
	for time.Since(t0) < 90*time.Second {
		if pg.panels {
			res, err := page.Eval(`() => { const els = [...document.querySelectorAll('[data-render-complete]')];
				return els.length + ' ' + els.filter(e => e.getAttribute('data-render-complete') === 'true').length }`)
			if err == nil {
				state = res.Value.String()
				var all, ok int
				fmt.Sscan(state, &all, &ok)
				if all > 0 && all == ok {
					done = true
					break
				}
			}
		} else if has, _, _ := page.Has(pg.selector); has {
			done = true
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	time.Sleep(time.Second) // late toasts and calls
	if !done {
		note("did not finish rendering in 90s (rendered elements, of all marked: %s)", state)
	}
	if pg.hits > 0 {
		var shown string
		for time.Since(t0) < 90*time.Second {
			if has, el, _ := page.Has(`[data-test-subj="discoverQueryHits"]`); has {
				if shown, _ = el.Text(); shown != "" {
					break
				}
			}
			time.Sleep(250 * time.Millisecond)
		}
		if strings.ReplaceAll(shown, ",", "") != strconv.FormatInt(pg.hits, 10) {
			note("Discover shows %q hits, want %d (Brief's own count)", shown, pg.hits)
		}
	}
	if pg.kb {
		// each row: time, bytes, bytes_kb
		cells, _ := page.Elements(`td[data-test-subj="docTableField"]`)
		rows := 0
		for i := 0; i+2 < len(cells); i += 3 {
			b, kb := cells[i+1].MustText(), cells[i+2].MustText()
			bn, err1 := strconv.Atoi(strings.ReplaceAll(strings.TrimSpace(b), ",", ""))
			kn, err2 := strconv.Atoi(strings.ReplaceAll(strings.TrimSpace(kb), ",", ""))
			if err1 != nil || err2 != nil || kn != bn/1024 {
				note("scripted field: row %d shows bytes %q, bytes_kb %q; want bytes/1024", rows, b, kb)
				break
			}
			rows++
		}
		if rows == 0 && len(cells) < 3 {
			note("scripted field: no rows (%d cells)", len(cells))
		}
	}
	res, err := page.Eval(`() => {
		const panelOf = e => { const p = e.closest('[data-test-subj="dashboardPanel"], .embPanel');
			const t = p && p.querySelector('[data-test-subj="dashboardPanelTitle"], .embPanel__titleText, [data-test-embeddable-id]');
			const id = p && (p.getAttribute('data-test-embeddable-id') || (p.querySelector('[data-test-embeddable-id]')||{getAttribute:()=>''}).getAttribute('data-test-embeddable-id'));
			return p ? '[' + ((t && t.innerText) || '') + (id ? ' ' + id : '') + '] ' : '' };
		const out = [];
		for (const e of document.querySelectorAll('.euiToast--danger, [data-test-subj="embeddableStackError"], [data-test-subj="embeddableErrorLabel"], .visError, [data-test-subj="visualization-error"]'))
			out.push(panelOf(e) + e.innerText.replace(/\s+/g, ' ').slice(0, 300));
		for (const e of document.querySelectorAll('[data-render-complete="false"]'))
			out.push(panelOf(e) + 'not rendered');
		return out.join(' | ') }`)
	if err == nil && res.Value.String() != "" {
		note("errors shown: %s", res.Value.String())
	}
	mu.Lock()
	defer mu.Unlock()
	t.Logf("%s: %v", pg.name, time.Since(t0).Round(100*time.Millisecond))
	for _, p := range problems {
		t.Errorf("%s: %s", pg.name, p)
	}
}

func exceptionText(e *proto.RuntimeExceptionThrown) string {
	if e.ExceptionDetails.Exception != nil {
		return e.ExceptionDetails.Exception.Description
	}
	return ""
}

// osdFlows drives OSD's server APIs a user reaches from the UI, each
// answered by Brief: PPL and SQL in Discover (query enhancements), the
// Dev Tools console, filter value suggestions, saved objects export and
// import, and an index pattern's creation and fields.
func osdFlows(t *testing.T, osd *osdAPI) {
	const logs = "opensearch_dashboards_sample_data_logs"
	ds := map[string]any{"id": logs, "title": logs, "type": "INDEXES"}
	var frame struct {
		Body struct {
			Fields []struct {
				Name   string
				Values []any
			}
		}
	}
	for lang, q := range map[string]string{"ppl": "source=" + logs + " | stats count()", "sql": "SELECT count(*) FROM " + logs} {
		st, body := osd.do("POST", "/api/enhancements/search/"+lang, map[string]any{
			"query": map[string]any{"query": q, "language": strings.ToUpper(lang), "format": "jdbc", "dataset": ds}, "aggConfig": nil})
		frame.Body.Fields = nil
		if st != 200 || json.Unmarshal([]byte(body), &frame) != nil || len(frame.Body.Fields) != 1 ||
			len(frame.Body.Fields[0].Values) != 1 || fmt.Sprint(frame.Body.Fields[0].Values[0]) != "14074" {
			t.Errorf("%s in Discover: %d %s", lang, st, clip(body, 400))
		}
	}
	st, body := osd.do("POST", "/api/console/proxy?path="+logs+"/_count&method=POST", map[string]any{"query": map[string]any{"match_all": map[string]any{}}})
	if st != 200 || !strings.Contains(body, `"count":14074`) {
		t.Errorf("console: %d %s", st, clip(body, 300))
	}
	st, body = osd.do("POST", "/api/opensearch-dashboards/suggestions/values/"+logs, map[string]any{"field": "machine.os.keyword", "query": "wi", "boolFilter": []any{}})
	if st != 200 || body != `["win xp","win 7","win 8"]` {
		t.Errorf("value suggestions: %d %s", st, clip(body, 300))
	}
	st, export := osd.do("POST", "/api/saved_objects/_export", map[string]any{"type": []string{"dashboard", "visualization", "index-pattern", "search"}, "includeReferencesDeep": true})
	n := strings.Count(strings.TrimSpace(export), "\n") // the last line is the export summary
	if st != 200 || n < 60 {
		t.Errorf("export: %d, %d objects: %s", st, n, clip(export, 300))
	} else {
		var mp bytes.Buffer
		w := multipart.NewWriter(&mp)
		fw, _ := w.CreateFormFile("file", "export.ndjson")
		fw.Write([]byte(export))
		w.Close()
		req, _ := http.NewRequest("POST", osd.base+"/api/saved_objects/_import?overwrite=true", &mp)
		req.Header.Set("osd-xsrf", "true")
		req.Header.Set("Content-Type", w.FormDataContentType())
		var imp struct {
			Success      bool
			SuccessCount int
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if json.Unmarshal(b, &imp) != nil || !imp.Success || imp.SuccessCount != n {
			t.Errorf("import: %d %s (exported %d)", resp.StatusCode, clip(string(b), 400), n)
		}
	}
	st, body = osd.do("POST", "/api/saved_objects/index-pattern", map[string]any{"attributes": map[string]any{"title": "opensearch_dashboards_sample_data_*", "timeFieldName": "timestamp"}})
	if st != 200 {
		t.Errorf("index pattern: %d %s", st, clip(body, 300))
	}
	var fields struct{ Fields []any }
	st, body = osd.do("GET", "/api/index_patterns/_fields_for_wildcard?pattern=opensearch_dashboards_sample_data_*&meta_fields=_source&meta_fields=_id&meta_fields=_index&meta_fields=_score", nil)
	if st != 200 || json.Unmarshal([]byte(body), &fields) != nil || len(fields.Fields) < 30 {
		t.Errorf("index pattern fields: %d %s", st, clip(body, 300))
	}
}

// discoverQueries are Discover pages over the logs sample with a DQL
// query, a Lucene query and a filter pill, each to show the hit count
// Brief gives the same query directly. The time range is absolute, so
// both see the same documents.
func discoverQueries(t *testing.T, osd *osdAPI, backend string) []osdPage {
	const logs = "opensearch_dashboards_sample_data_logs"
	var ips struct {
		SavedObjects []struct {
			ID         string
			Attributes struct{ Title string }
		} `json:"saved_objects"`
	}
	_, body := osd.do("GET", "/api/saved_objects/_find?type=index-pattern&per_page=100", nil)
	json.Unmarshal([]byte(body), &ips)
	ip := ""
	for _, o := range ips.SavedObjects {
		if o.Attributes.Title == logs {
			ip = o.ID
		}
	}
	if ip == "" {
		t.Errorf("no index pattern %s: %s", logs, clip(body, 300))
		return nil
	}
	now := time.Now().UTC()
	from, to := now.Add(-7*24*time.Hour).Format("2006-01-02T15:04:05.000Z"), now.Add(24*time.Hour).Format("2006-01-02T15:04:05.000Z")
	count := func(q map[string]any) int64 {
		b, _ := json.Marshal(map[string]any{"query": map[string]any{"bool": map[string]any{"filter": []any{q,
			map[string]any{"range": map[string]any{"timestamp": map[string]any{"gte": from, "lte": to}}}}}}})
		resp, err := http.Post(backend+"/"+logs+"/_count", "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var c struct{ Count int64 }
		json.NewDecoder(resp.Body).Decode(&c)
		return c.Count
	}
	page := func(name, q, filters string, hits int64) osdPage {
		if hits <= 0 {
			t.Errorf("%s: Brief counts %d hits; the check needs some", name, hits)
		}
		return osdPage{name: name, hits: hits, selector: `[data-test-subj="discoverQueryHits"]`,
			path: "/app/data-explorer/discover#?_a=(discover:(columns:!(_source),isDirty:!f,sort:!()),metadata:(indexPattern:'" + ip + "',view:discover))" +
				"&_g=(filters:!(),refreshInterval:(pause:!t,value:0),time:(from:'" + from + "',to:'" + to + "'))&_q=(filters:!(" + filters + ")," + q + ")"}
	}
	// a scripted field, stored in the index pattern as OSD's management
	// page stores it; Discover asks for it as script_fields
	var so struct {
		Version    string
		Attributes struct{ Fields string }
	}
	_, body = osd.do("GET", "/api/saved_objects/index-pattern/"+ip, nil)
	json.Unmarshal([]byte(body), &so)
	var fields []any
	json.Unmarshal([]byte(so.Attributes.Fields), &fields)
	fields = append(fields, map[string]any{"name": "bytes_kb", "type": "number", "count": 0, "scripted": true,
		"script": "doc['bytes'].value / 1024", "lang": "painless", "searchable": true, "aggregatable": true, "readFromDocValues": false})
	fb, _ := json.Marshal(fields)
	if st, body := osd.do("PUT", "/api/saved_objects/index-pattern/"+ip, map[string]any{"attributes": map[string]any{"fields": string(fb)}, "version": so.Version}); st != 200 {
		t.Errorf("adding a scripted field: %d %s", st, clip(body, 300))
	}
	kb := page("discover: scripted field", "query:(language:kuery,query:'')", "", count(map[string]any{"match_all": map[string]any{}}))
	kb.path = strings.Replace(kb.path, "columns:!(_source)", "columns:!(bytes,bytes_kb)", 1)
	kb.kb = true
	return []osdPage{
		kb,
		page("discover: DQL", "query:(language:kuery,query:'machine.os:ios')", "",
			count(map[string]any{"match": map[string]any{"machine.os": "ios"}})),
		page("discover: Lucene", "query:(language:lucene,query:'response:503')", "",
			count(map[string]any{"query_string": map[string]any{"query": "response:503"}})),
		page("discover: filter", "query:(language:kuery,query:'')",
			"(meta:(alias:!n,disabled:!f,index:'"+ip+"',key:geo.src,negate:!f,params:(query:US),type:phrase),query:(match_phrase:(geo.src:US)))",
			count(map[string]any{"match_phrase": map[string]any{"geo.src": "US"}})),
	}
}

// TestOSDUpgradeMigration starts OSD on saved objects an older version
// wrote (test_vectors/osd_migrate), as on an upgrade: OSD migrates them
// to a new .kibana_N index and moves the .kibana alias to it. kibana7 is
// a .kibana_1 at Kibana 7.3-7.8 migration versions; legacy10k a legacy
// .kibana index (not an alias) of 10000 objects, which OSD first
// reindexes to .kibana_1 and replaces by an alias, then migrates on (it
// reads each by scroll: past the 10000-hit window). Every object must
// come through, at a migration version no older than it had, and the
// saved objects page must list them (kibana7). BRIEF_OSD_TEST (any mode) runs it,
// on OSD without its plugins.
func TestOSDUpgradeMigration(t *testing.T) {
	if os.Getenv("BRIEF_OSD_TEST") == "" {
		t.Skip("BRIEF_OSD_TEST runs OpenSearch-Dashboards on Brief")
	}
	image := os.Getenv("BRIEF_OSD_IMAGE")
	if image == "" {
		image = brief.DefaultOSDImage
	}
	home := os.Getenv("BRIEF_OSD_HOME")
	if home == "" {
		if err := exec.Command("docker", "image", "inspect", image).Run(); err != nil {
			t.Skipf("no docker image %s (docker pull %s), and no BRIEF_OSD_HOME", image, image)
		}
	}
	for _, name := range []string{"kibana7", "legacy10k"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			rig := newOSDRig(t, ctx, true, home, image)
			docs := loadArchive(t, rig.lc.URLs[0], filepath.Join("test_vectors", "osd_migrate", name), name == "legacy10k")
			osdURL, stop := rig.launch()
			defer stop()
			osd := &osdAPI{t: t, base: osdURL}

			// the alias moved to the migrated index; the legacy index is gone
			var al map[string]any
			_, body := httpDo(t, "GET", rig.lc.URLs[0]+"/_alias/.kibana", "")
			json.Unmarshal([]byte(body), &al)
			if len(al) != 1 || al[".kibana_1"] != nil || al[".kibana"] != nil {
				t.Errorf(".kibana is an alias of %v, want one migrated index past .kibana_1", body)
			}

			// every object, at a migration version no older than before
			for typ, before := range docs {
				st, body := osd.do("GET", "/api/saved_objects/_find?per_page=10000&type="+typ, nil)
				var found struct {
					Total        int
					SavedObjects []struct {
						ID               string
						MigrationVersion map[string]string `json:"migrationVersion"`
					} `json:"saved_objects"`
				}
				json.Unmarshal([]byte(body), &found)
				if st != 200 || found.Total != len(before) {
					t.Errorf("%s: %d objects after the migration, want %d (%d %s)", typ, found.Total, len(before), st, clip(body, 300))
					continue
				}
				for _, o := range found.SavedObjects {
					was, ok := before[o.ID]
					now := o.MigrationVersion[typ]
					if !ok {
						t.Errorf("%s %s: not in the archive", typ, o.ID)
					} else if was != "" && (now == "" || versionLess(now, was)) {
						t.Errorf("%s %s: migration version %q, was %q", typ, o.ID, now, was)
						break
					}
				}
			}
			if name == "kibana7" {
				// not legacy10k: OSD's saved objects page pages through
				// the objects by from and size, past the 10000-hit window
				// once a browser's visit adds the config object, and fails
				// on OpenSearch the same way
				browse(t, osdURL, []osdPage{{name: "saved objects", path: "/app/management/opensearch-dashboards/objects", selector: `[data-test-subj="savedObjectsTable"]`}})
			}
			for _, c := range rig.rp.snapshot() {
				if c.status >= 500 {
					t.Errorf("Brief answered %s %s with %d: %s\n  request: %s", c.method, c.path, c.status, c.resp, c.req)
				}
			}
		})
	}
}

// loadArchive loads an opensearch_archiver directory (mappings.json:
// index records; data.json or data.json.gz: document records) into
// Brief at base. It returns, by saved object type, each object's id (as
// the saved objects API gives it: without the "type:" prefix) and its
// migration version for its type ("" if none). many: the archive's one
// visualization stands for 9998 (legacy10k).
func loadArchive(t *testing.T, base, dir string, many bool) map[string]map[string]string {
	t.Helper()
	records := func(name string) []map[string]any {
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			return nil
		}
		defer f.Close()
		var r io.Reader = f
		if strings.HasSuffix(name, ".gz") {
			if r, err = gzip.NewReader(f); err != nil {
				t.Fatal(err)
			}
		}
		var out []map[string]any
		dec := json.NewDecoder(r)
		for {
			var rec map[string]any
			if err := dec.Decode(&rec); err == io.EOF {
				return out
			} else if err != nil {
				t.Fatalf("%s/%s: %v", dir, name, err)
			}
			out = append(out, rec)
		}
	}
	for _, rec := range records("mappings.json") {
		v := rec["value"].(map[string]any)
		body := map[string]any{"settings": v["settings"], "mappings": v["mappings"]}
		if a, ok := v["aliases"].(map[string]any); ok && len(a) > 0 {
			body["aliases"] = a
		}
		b, _ := json.Marshal(body)
		if st, resp := httpDo(t, "PUT", base+"/"+v["index"].(string), string(b)); st != 200 {
			t.Fatalf("creating %s: %d %s", v["index"], st, clip(resp, 300))
		}
	}
	docs := records("data.json")
	if docs == nil {
		docs = records("data.json.gz")
	}
	out := map[string]map[string]string{}
	var bulk strings.Builder
	add := func(index, id string, src map[string]any) {
		typ, _ := src["type"].(string)
		mv, _ := src["migrationVersion"].(map[string]any)
		ver, _ := mv[typ].(string)
		if out[typ] == nil {
			out[typ] = map[string]string{}
		}
		out[typ][strings.TrimPrefix(id, typ+":")] = ver
		meta, _ := json.Marshal(map[string]any{"index": map[string]any{"_index": index, "_id": id}})
		sb, _ := json.Marshal(src)
		bulk.Write(meta)
		bulk.WriteByte('\n')
		bulk.Write(sb)
		bulk.WriteByte('\n')
	}
	for _, rec := range docs {
		v := rec["value"].(map[string]any)
		src := v["source"].(map[string]any)
		id := v["id"].(string)
		add(v["index"].(string), id, src)
		if many && src["type"] == "visualization" {
			for i := 1; i < 9998; i++ {
				add(v["index"].(string), fmt.Sprintf("visualization:copy-%05d", i), src)
			}
		}
	}
	if st, resp := httpDo(t, "POST", base+"/_bulk?refresh=true", bulk.String()); st != 200 || strings.Contains(clip(resp, 200), `"errors":true`) {
		t.Fatalf("loading %s: %d %s", dir, st, clip(resp, 300))
	}
	return out
}

func httpDo(t *testing.T, method, url, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// versionLess compares dotted versions ("7.3.0" < "7.10.0"); "" is the
// oldest.
func versionLess(a, b string) bool {
	pa, pb := strings.Split(a, "."), strings.Split(b, ".")
	for i := 0; i < len(pa) || i < len(pb); i++ {
		var x, y int
		if i < len(pa) {
			x, _ = strconv.Atoi(pa[i])
		}
		if i < len(pb) {
			y, _ = strconv.Atoi(pb[i])
		}
		if x != y {
			return x < y
		}
	}
	return false
}
