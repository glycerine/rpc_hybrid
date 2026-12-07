package brief

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"
)

// The reports-scheduler plugin's API, /_plugins/_reports (OPENSEARCH_DASH_SPEC
// §6): report definitions, report instances, on-demand creation and the
// scheduled runs. TestOS_ReportsGolden replays test_vectors/os_reports/
// cases.json, a sequence of calls, and requires each answer real
// OpenSearch 3.10.1 gave, byte for byte after normalization: generated ids
// become <id1>, <id2>... in order of first appearance, epoch-millisecond
// times become <ms>, and a 405's allowed-method list is sorted (OpenSearch
// lists a hash set). To re-record against a real OpenSearch (it deletes and
// recreates the plugin's two indices there; a scheduled step waits up to two
// minutes for the job scheduler):
//
//	OS_REPORTS_RECORD=http://127.0.0.1:9278 go test -count=1 -run TestOS_ReportsGolden .

type osReportsCase struct {
	Name   string            `json:"name"`
	Method string            `json:"method"`
	Path   string            `json:"path"`
	Body   json.RawMessage   `json:"body"`
	Raw    *string           `json:"raw"`
	Save   map[string]string `json:"save"`
	Wait   string            `json:"wait"` // a definition variable: wait for its first scheduled instance, saved as instS
	// TypeOnly: compare the status and error type, not the reason (the
	// reason is Jackson's own parser message)
	TypeOnly bool `json:"typeOnly"`
}

type osReportsGolden struct {
	Status int             `json:"status"`
	Body   json.RawMessage `json:"body"`
}

func osReportsCases(t *testing.T) []osReportsCase {
	var cases []osReportsCase
	readJSON(t, "test_vectors/os_reports/cases.json", &cases)
	return cases
}

func (c osReportsCase) request(vars map[string]string) (method, path, body string) {
	subst := func(s string) string {
		for k, v := range vars {
			s = strings.ReplaceAll(s, "${"+k+"}", v)
		}
		return s
	}
	switch {
	case c.Raw != nil:
		body = *c.Raw
	case len(c.Body) > 0:
		body = string(c.Body)
	}
	return c.Method, subst(c.Path), subst(body)
}

var (
	osReportsIDRe   = regexp.MustCompile(`[A-Za-z0-9_-]+`)
	osReportsMsRe   = regexp.MustCompile(`\b1[6-9]\d{11}\b`)
	osReportsAllowR = regexp.MustCompile(`allowed: \[([A-Z, ]*)\]`)
)

// osReportsNorm normalizes one answer; ids maps generated ids to their
// placeholders across the whole run.
type osReportsNorm struct {
	ids  map[string]string
	keep map[string]bool // literal 20-character strings of the cases
}

func newOSReportsNorm(cases []osReportsCase) *osReportsNorm {
	n := &osReportsNorm{ids: map[string]string{}, keep: map[string]bool{}}
	for _, c := range cases {
		for _, s := range osReportsIDRe.FindAllString(c.Path+string(c.Body), -1) {
			if len(s) == 20 {
				n.keep[s] = true
			}
		}
	}
	return n
}

func (n *osReportsNorm) norm(raw []byte) json.RawMessage {
	s := strings.TrimSpace(string(raw))
	s = osReportsIDRe.ReplaceAllStringFunc(s, func(id string) string {
		if len(id) != 20 || n.keep[id] {
			return id
		}
		p, ok := n.ids[id]
		if !ok {
			p = fmt.Sprintf("<id%d>", len(n.ids)+1)
			n.ids[id] = p
		}
		return p
	})
	s = osReportsMsRe.ReplaceAllString(s, `"<ms>"`)
	s = osReportsAllowR.ReplaceAllStringFunc(s, func(m string) string {
		ms := strings.Split(osReportsAllowR.FindStringSubmatch(m)[1], ", ")
		sort.Strings(ms)
		return "allowed: [" + strings.Join(ms, ", ") + "]"
	})
	s = strings.ReplaceAll(s, `""<ms>""`, `"<ms>"`)
	if !json.Valid([]byte(s)) {
		b, _ := json.Marshal(s)
		return b
	}
	return json.RawMessage(s)
}

// osReportsSave reads the case's saved variables from an answer.
func osReportsSave(t *testing.T, c osReportsCase, raw []byte, vars map[string]string) {
	t.Helper()
	if len(c.Save) == 0 {
		return
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("%s: %v: %s", c.Name, err, raw)
	}
	for k, p := range c.Save {
		v, _ := get(m, p).(string)
		if v == "" {
			t.Fatalf("%s: no %s in %s", c.Name, p, raw)
		}
		vars[k] = v
	}
}

// osReportsScheduledOf finds the first instance a definition's schedule made.
func osReportsScheduledOf(raw []byte, def string) string {
	var m map[string]any
	json.Unmarshal(raw, &m)
	l, _ := m["reportInstanceList"].([]any)
	for _, x := range l {
		if get(x, "reportDefinitionDetails.id") == def {
			id, _ := get(x, "id").(string)
			return id
		}
	}
	return ""
}

func osReportsRecord(t *testing.T, base string, cases []osReportsCase) {
	call := func(method, path, body string) (int, []byte) {
		req, err := http.NewRequest(method, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, raw
	}
	const ixs = "/.opendistro-reports-definitions,.opendistro-reports-instances?ignore_unavailable=true"
	call("DELETE", ixs, "")
	defer call("DELETE", ixs, "")
	vars := map[string]string{}
	nm := newOSReportsNorm(cases)
	golden := map[string]osReportsGolden{}
	for _, c := range cases {
		if c.Wait != "" {
			deadline := time.Now().Add(150 * time.Second)
			for {
				_, raw := call("GET", "/_plugins/_reports/instances?maxItems=1000", "")
				if id := osReportsScheduledOf(raw, vars[c.Wait]); id != "" {
					vars["instS"] = id
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("%s: no scheduled instance", c.Name)
				}
				time.Sleep(time.Second)
			}
			continue
		}
		if c.Method == "GET" && (strings.Contains(c.Path, "/definitions") || strings.Contains(c.Path, "/instances")) {
			// the plugin does not refresh its writes: let them become
			// visible to search (Brief writes with refresh)
			time.Sleep(1500 * time.Millisecond)
		}
		st, raw := call(c.request(vars))
		if st == 200 {
			osReportsSave(t, c, raw, vars)
		}
		golden[c.Name] = osReportsGolden{Status: st, Body: nm.norm(raw)}
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", " ")
	if err := enc.Encode(golden); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("test_vectors/os_reports/golden.json", buf.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}
}

// newReports is newOS with the *esAPI at hand, its report runner driven
// only by reportsTick.
func newReports(t *testing.T) (*esClient, *esAPI) {
	c := newTestCluster(t, "a", "b", "c")
	a := NewESHandler(c.any(), ESConfig{}).(*esAPI)
	reportsManual(a)
	srv := httptest.NewServer(a)
	t.Cleanup(srv.Close)
	return &esClient{t: t, base: srv.URL, c: c, os: true}, a
}

func reportsTickT(t *testing.T, a *esAPI) {
	t.Helper()
	if err := reportsTick(a); err != nil {
		t.Fatalf("reportsTick: %v", err)
	}
}

func TestOS_ReportsGolden(t *testing.T) {
	cases := osReportsCases(t)
	if rec := os.Getenv("OS_REPORTS_RECORD"); rec != "" {
		osReportsRecord(t, rec, cases)
	}
	var golden map[string]osReportsGolden
	readJSON(t, "test_vectors/os_reports/golden.json", &golden)

	e, a := newReports(t)
	vars := map[string]string{}
	nm := newOSReportsNorm(cases)
	for _, c := range cases {
		if c.Wait != "" {
			// the next minute boundary after the definition was made
			reportsAdvance(a, time.Minute+time.Second)
			reportsTickT(t, a)
			r := e.do("GET", "/_plugins/_reports/instances?maxItems=1000", "")
			id := osReportsScheduledOf(r.raw, vars[c.Wait])
			if id == "" {
				t.Fatalf("%s: no scheduled instance: %s", c.Name, r.raw)
			}
			vars["instS"] = id
			continue
		}
		want, ok := golden[c.Name]
		if !ok {
			t.Fatalf("%s: no golden: record with OS_REPORTS_RECORD", c.Name)
		}
		r := e.do(c.request(vars))
		if r.status == 200 {
			osReportsSave(t, c, r.raw, vars)
		}
		got := nm.norm(r.raw)
		if c.TypeOnly {
			var gm, wm map[string]any
			json.Unmarshal(got, &gm)
			json.Unmarshal(want.Body, &wm)
			if r.status != want.Status || get(gm, "error.type") != get(wm, "error.type") {
				t.Errorf("%s: got %d %s\nwant %d %s", c.Name, r.status, got, want.Status, want.Body)
			}
			continue
		}
		var wb bytes.Buffer
		json.Compact(&wb, want.Body)
		same := string(got) == wb.String()
		if !same && r.status >= 400 {
			// Brief renders an error's fields in its own order (es_http.go);
			// errors compare as values, answers byte for byte
			var g, w any
			json.Unmarshal(got, &g)
			json.Unmarshal(want.Body, &w)
			same = reflect.DeepEqual(g, w)
		}
		if r.status != want.Status || !same {
			t.Errorf("%s: %s %s\n got %d %s\nwant %d %s", c.Name, c.Method, c.Path, r.status, got, want.Status, wb.String())
		}
	}
}

// reportsDef is a definition body with the given trigger.
func reportsDef(name, duration, trigger string) string {
	return fmt.Sprintf(`{"reportDefinition":{"name":%q,"isEnabled":true,"source":{"description":"d","type":"Dashboard","origin":"o","id":"i"},
		"format":{"duration":%q,"fileFormat":"Pdf"},"trigger":%s}}`, name, duration, trigger)
}

// reportsScheduled lists the instances made for def, oldest first.
func reportsScheduled(e *esClient, def string) []map[string]any {
	e.t.Helper()
	b := e.must(200, "GET", "/_plugins/_reports/instances?maxItems=1000", "")
	var out []map[string]any
	for _, x := range b["reportInstanceList"].([]any) {
		m := x.(map[string]any)
		if get(m, "reportDefinitionDetails.id") == def {
			out = append(out, m)
		}
	}
	return out
}

func TestOS_ReportsIntervalSchedule(t *testing.T) {
	e, a := newReports(t)
	start := reportsNow(a).Add(-time.Hour).Truncate(time.Minute).UnixMilli()
	def := e.must(200, "POST", "/_plugins/_reports/definition", reportsDef("report-int", "PT1H",
		fmt.Sprintf(`{"triggerType":"IntervalSchedule","schedule":{"interval":{"start_time":%d,"period":5,"unit":"Minutes"}}}`, start)))["reportDefinitionId"].(string)
	reportsTickT(t, a)
	if l := reportsScheduled(e, def); len(l) != 0 {
		t.Fatalf("ran before its time: %v", l)
	}
	reportsAdvance(a, 5*time.Minute)
	reportsTickT(t, a)
	reportsTickT(t, a) // a second pass at the same time runs nothing
	l := reportsScheduled(e, def)
	if len(l) != 1 {
		t.Fatalf("want one run, got %d: %v", len(l), l)
	}
	in := l[0]
	end := int64(in["endTimeMs"].(float64))
	if (end-start)%(5*60000) != 0 || end > reportsNow(a).UnixMilli() || end <= reportsNow(a).Add(-5*time.Minute).UnixMilli() {
		t.Fatalf("end %d: not the latest boundary of start %d", end, start)
	}
	if begin := int64(in["beginTimeMs"].(float64)); end-begin != 3600000 {
		t.Fatalf("begin %d end %d: want the format's duration apart", begin, end)
	}
	if in["status"] != "Success" || in["statusText"] != nil || get(in, "reportDefinitionDetails.reportDefinition.name") != "report-int" {
		t.Fatalf("instance %v", in)
	}
	// three more periods: one run per pass, not one per missed boundary
	reportsAdvance(a, 15*time.Minute)
	reportsTickT(t, a)
	if l := reportsScheduled(e, def); len(l) != 2 {
		t.Fatalf("want two runs, got %d", len(l))
	}
	// disabled: no more runs
	e.must(200, "PUT", "/_plugins/_reports/definition/"+def, strings.Replace(reportsDef("report-int", "PT1H",
		fmt.Sprintf(`{"triggerType":"IntervalSchedule","schedule":{"interval":{"start_time":%d,"period":5,"unit":"Minutes"}}}`, start)), `"isEnabled":true`, `"isEnabled":false`, 1))
	reportsAdvance(a, 10*time.Minute)
	reportsTickT(t, a)
	if l := reportsScheduled(e, def); len(l) != 2 {
		t.Fatalf("disabled definition ran: %d runs", len(l))
	}
	// deleted: none
	e.must(200, "DELETE", "/_plugins/_reports/definition/"+def, "")
	reportsAdvance(a, 10*time.Minute)
	reportsTickT(t, a)
}

func TestOS_ReportsCronSchedule(t *testing.T) {
	e, a := newReports(t)
	// every hour at minute 7, in a zone with a non-whole-hour offset
	def := e.must(200, "POST", "/_plugins/_reports/definition", reportsDef("report-cron", "PT10M",
		`{"triggerType":"CronSchedule","schedule":{"cron":{"expression":"7 * * * *","timezone":"Asia/Kolkata"}}}`))["reportDefinitionId"].(string)
	reportsAdvance(a, time.Hour+time.Second)
	reportsTickT(t, a)
	l := reportsScheduled(e, def)
	if len(l) != 1 {
		t.Fatalf("want one run, got %d", len(l))
	}
	end := time.UnixMilli(int64(l[0]["endTimeMs"].(float64)))
	loc, _ := time.LoadLocation("Asia/Kolkata")
	if end.In(loc).Minute() != 7 || end.Second() != 0 {
		t.Fatalf("end %v: not minute 7 in Asia/Kolkata", end.In(loc))
	}
	if begin := int64(l[0]["beginTimeMs"].(float64)); end.UnixMilli()-begin != 600000 {
		t.Fatalf("begin %d", begin)
	}
	// On-demand and download triggers never run on a schedule.
	od := e.must(200, "POST", "/_plugins/_reports/definition", reportsDef("report-od", "PT10M", `{"triggerType":"OnDemand"}`))["reportDefinitionId"].(string)
	reportsAdvance(a, 2*time.Hour)
	reportsTickT(t, a)
	if l := reportsScheduled(e, od); len(l) != 0 {
		t.Fatalf("on-demand definition ran: %v", l)
	}
}

// The background runner, at a short interval, with the real clock.
func TestOS_ReportsBackgroundRunner(t *testing.T) {
	old := reportsJobInterval
	reportsJobInterval = 20 * time.Millisecond
	defer func() { reportsJobInterval = old }()
	e := newOS(t)
	start := time.Now().Add(-time.Hour).Truncate(time.Second).UnixMilli()
	def := e.must(200, "POST", "/_plugins/_reports/definition", reportsDef("report-bg", "PT1M",
		fmt.Sprintf(`{"triggerType":"IntervalSchedule","schedule":{"interval":{"start_time":%d,"period":1,"unit":"Seconds"}}}`, start)))["reportDefinitionId"].(string)
	deadline := time.Now().Add(10 * time.Second)
	for len(reportsScheduled(e, def)) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("the background runner made %d instances", len(reportsScheduled(e, def)))
		}
		time.Sleep(50 * time.Millisecond)
	}
	e.must(200, "DELETE", "/_plugins/_reports/definition/"+def, "")
}

// Each scheduled run has one instance even when several runners pass.
func TestOS_ReportsRunOnce(t *testing.T) {
	e, a := newReports(t)
	start := reportsNow(a).Truncate(time.Minute).UnixMilli()
	def := e.must(200, "POST", "/_plugins/_reports/definition", reportsDef("report-once", "PT1M",
		fmt.Sprintf(`{"triggerType":"IntervalSchedule","schedule":{"interval":{"start_time":%d,"period":1,"unit":"Minutes"}}}`, start)))["reportDefinitionId"].(string)
	reportsAdvance(a, time.Minute)
	reportsTickT(t, a)
	reportsForget(a) // as a runner that restarted, or another node's
	reportsTickT(t, a)
	if l := reportsScheduled(e, def); len(l) != 1 {
		t.Fatalf("want one instance, got %d", len(l))
	}
}

// The stats are the node's counters since start (like the plugin's), so
// the test reads differences.
func TestOS_ReportsStats(t *testing.T) {
	e := newOS(t)
	before := e.must(200, "GET", "/_plugins/_reports/_local/stats", "")
	e.must(200, "GET", "/_plugins/_reports/definitions", "")
	e.must(404, "GET", "/_plugins/_reports/definition/nope", "")
	b := e.must(200, "GET", "/_plugins/_reports/_local/stats", "")
	for _, p := range []string{"request_total", "report_definition.list.total", "report_definition.info.total",
		"report_definition.info.user_error.missing_report_def_details", "on_demand.create.user_error.invalid_status",
		"exception.index_not_found", "report_instance.update.user_error.invalid_status"} {
		if get(b, p) == nil {
			t.Fatalf("stats: no %s: %v", p, b)
		}
	}
	for p, want := range map[string]float64{"request_total": 2, "report_definition.list.total": 1, "report_definition.info.total": 1,
		"report_definition.info.user_error.missing_report_def_details": 1, "report_definition.create.total": 0} {
		if d := get(b, p).(float64) - get(before, p).(float64); d != want {
			t.Fatalf("stats %s grew by %v, want %v", p, d, want)
		}
	}
}

func TestOS_ReportsNotInESDialect(t *testing.T) {
	e := newES(t)
	r := e.do("GET", "/_plugins/_reports/definitions", "")
	if r.status != 400 || !strings.Contains(string(r.raw), "no handler found") {
		t.Fatalf("ES dialect: %d %s", r.status, r.raw)
	}
}

func TestOS_ReportsCatPlugins(t *testing.T) {
	e := newOS(t)
	r := e.do("GET", "/_cat/plugins?h=component", "")
	if !strings.Contains(string(r.raw), "opensearch-reports-scheduler") {
		t.Fatalf("_cat/plugins: %s", r.raw)
	}
	if strings.Contains(string(r.raw), "opensearch-job-scheduler") {
		t.Fatalf("_cat/plugins lists a job scheduler Brief does not serve: %s", r.raw)
	}
}
