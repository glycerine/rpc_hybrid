package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The reports-scheduler plugin (opensearch-reports-scheduler), the server
// side of OSD's Reporting app (reportsDashboards; OPENSEARCH_DASH_SPEC §6):
// /_plugins/_reports (and /_opendistro/_reports).
//
// Division of labour, as in OpenSearch 3.10.1: the plugin only stores.
// Report definitions live in .opendistro-reports-definitions, report
// instances in .opendistro-reports-instances. A definition with a
// CronSchedule or IntervalSchedule trigger is also a job: on each fire time
// the job runner (os_reports_run.go here; the job-scheduler plugin there)
// stores an instance with status Success and the time range
// [fire time - format.duration, fire time]. Nothing is rendered and
// nothing is sent: the definition's delivery block (title, descriptions,
// notification configIds) is stored and returned, never acted on by the
// server. reportsDashboards makes the CSV/XLSX/PDF/PNG in the Dashboards
// server (or the browser) when a user opens an instance, from the stored
// definition and the instance's time range.
//
// Shapes, statuses and reasons are pinned against OpenSearch 3.10.1
// (os_reports_test.go, test_vectors/os_reports/). Bodies are parsed the way
// the plugin's Kotlin parsers read them: fields in any order, unknown
// fields skipped, "<field> field absent" for a missing required one, Java
// enum names, java.time.Duration text. Every answer is re-rendered from
// the model, so a stored field the model does not show (a schedule under
// an OnDemand trigger, say) is kept in the index but not returned.

const (
	reportsDefIndex  = ".opendistro-reports-definitions"
	reportsInstIndex = ".opendistro-reports-instances"
	// reportsDefaultMax is opensearch.reports.general.defaultItemsQueryCount.
	reportsDefaultMax = 100
)

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) { a.reportsRoutes() })
	osRegisterPlugin(osPlugin{Component: "opensearch-reports-scheduler", Description: "Scheduler for Dashboards Reports Plugin"})
}

func (a *esAPI) reportsRoutes() {
	for _, base := range []string{"/_plugins/_reports", "/_opendistro/_reports"} {
		a.route("POST", base+"/definition", "", osObsOnly(a.reportsDefCreate))
		a.route("GET", base+"/definition/{reportDefinitionId}", "", osObsOnly(a.reportsDefGet))
		a.route("PUT", base+"/definition/{reportDefinitionId}", "", osObsOnly(a.reportsDefUpdate))
		a.route("DELETE", base+"/definition/{reportDefinitionId}", "", osObsOnly(a.reportsDefDelete))
		a.route("GET", base+"/definitions", "fromIndex maxItems", osObsOnly(a.reportsDefList))
		a.route("POST", base+"/on_demand/{reportDefinitionId}", "", osObsOnly(a.reportsOnDemand))
		a.route("PUT", base+"/on_demand", "", osObsOnly(a.reportsInContext))
		a.route("GET", base+"/instance/{reportInstanceId}", "", osObsOnly(a.reportsInstGet))
		a.route("POST", base+"/instance/{reportInstanceId}", "", osObsOnly(a.reportsInstUpdate))
		a.route("GET", base+"/instances", "fromIndex maxItems", osObsOnly(a.reportsInstList))
		a.route("GET", base+"/_local/stats", "", osObsOnly(a.reportsStats))
	}
	reportsStartRunner(a)
}

// ---------------- JSON with token positions ----------------

// rpV is a parsed JSON value that keeps key order and where its token
// starts (1-based line and column, as Jackson reports them). kind: o
// object, a array, s string, n number, b boolean, z null.
type rpV struct {
	kind      byte
	s         string
	keys      []string
	vals      []*rpV
	line, col int
}

type rpDecoder struct {
	d   *json.Decoder
	src []byte
}

func rpDecode(b []byte) (*rpV, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	rd := &rpDecoder{d: d, src: b}
	v, err := rd.value()
	if err != nil {
		typ := "json_parse_exception"
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			typ = "unexpected_end_of_input_exception"
		}
		e := esErr(400, typ, "%v", err)
		e.Cause = esErr(400, typ, "%v", err)
		return nil, e
	}
	return v, nil
}

// pos is where the next token starts.
func (rd *rpDecoder) pos() (int, int) {
	off := int(rd.d.InputOffset())
	for off < len(rd.src) && strings.IndexByte(" \t\r\n:,", rd.src[off]) >= 0 {
		off++
	}
	line, col := 1, 1
	for _, c := range rd.src[:min(off, len(rd.src))] {
		if c == '\n' {
			line, col = line+1, 1
		} else {
			col++
		}
	}
	return line, col
}

func (rd *rpDecoder) value() (*rpV, error) {
	line, col := rd.pos()
	t, err := rd.d.Token()
	if err != nil {
		return nil, err
	}
	v := &rpV{line: line, col: col}
	switch x := t.(type) {
	case json.Delim:
		switch x {
		case '{':
			v.kind = 'o'
			for rd.d.More() {
				kt, err := rd.d.Token()
				if err != nil {
					return nil, err
				}
				k, _ := kt.(string)
				c, err := rd.value()
				if err != nil {
					return nil, err
				}
				v.keys = append(v.keys, k)
				v.vals = append(v.vals, c)
			}
		case '[':
			v.kind = 'a'
			for rd.d.More() {
				c, err := rd.value()
				if err != nil {
					return nil, err
				}
				v.vals = append(v.vals, c)
			}
		default:
			return nil, fmt.Errorf("unexpected %v", x)
		}
		if _, err := rd.d.Token(); err != nil {
			return nil, err
		}
	case string:
		v.kind, v.s = 's', x
	case json.Number:
		v.kind, v.s = 'n', string(x)
	case bool:
		v.kind, v.s = 'b', strconv.FormatBool(x)
	case nil:
		v.kind = 'z'
	}
	return v, nil
}

// rpFromAny turns a decoded stored document into an rpV.
func rpFromAny(x any) *rpV {
	switch y := x.(type) {
	case map[string]any:
		v := &rpV{kind: 'o', line: 1, col: 1}
		for _, k := range sortedKeys(y) {
			v.keys = append(v.keys, k)
			v.vals = append(v.vals, rpFromAny(y[k]))
		}
		return v
	case []any:
		v := &rpV{kind: 'a', line: 1, col: 1}
		for _, c := range y {
			v.vals = append(v.vals, rpFromAny(c))
		}
		return v
	case string:
		return &rpV{kind: 's', s: y}
	case json.Number:
		return &rpV{kind: 'n', s: string(y)}
	case float64:
		return &rpV{kind: 'n', s: strconv.FormatFloat(y, 'f', -1, 64)}
	case int64:
		return &rpV{kind: 'n', s: strconv.FormatInt(y, 10)}
	case bool:
		return &rpV{kind: 'b', s: strconv.FormatBool(y)}
	}
	return &rpV{kind: 'z'}
}

func (v *rpV) token() string {
	switch v.kind {
	case 'o':
		return "START_OBJECT"
	case 'a':
		return "START_ARRAY"
	case 's':
		return "VALUE_STRING"
	case 'n':
		if strings.ContainsAny(v.s, ".eE") {
			return "VALUE_NUMBER_FLOAT"
		}
		return "VALUE_NUMBER_INT"
	case 'b':
		if v.s == "true" {
			return "VALUE_TRUE"
		}
		return "VALUE_FALSE"
	}
	return "VALUE_NULL"
}

// ---------------- the parser's primitives ----------------

func rpAbsent(field string) *esError {
	return esErr(400, "illegal_argument_exception", "%s field absent", field)
}

// rpObject is ensureExpectedToken(START_OBJECT, ...).
func rpObject(v *rpV) *esError {
	if v.kind == 'o' {
		return nil
	}
	return esErr(400, "parsing_exception", "Failed to parse object: expecting token of type [START_OBJECT] but found [%s]", v.token()).
		with("line", v.line).with("col", v.col)
}

// rpText is XContentParser.text().
func rpText(v *rpV) (string, *esError) {
	switch v.kind {
	case 's', 'n', 'b':
		return v.s, nil
	}
	return "", esErr(500, "illegal_state_exception", "Can't get text on a %s at %d:%d", v.token(), v.line, v.col)
}

// rpTextOrNull is XContentParser.textOrNull().
func rpTextOrNull(v *rpV) (*string, *esError) {
	if v.kind == 'z' {
		return nil, nil
	}
	s, e := rpText(v)
	if e != nil {
		return nil, e
	}
	return &s, nil
}

// rpLong is XContentParser.longValue() (numbers coerced, as the parser does).
func rpLong(v *rpV) (int64, *esError) {
	switch v.kind {
	case 'n':
		if n, err := strconv.ParseInt(v.s, 10, 64); err == nil {
			return n, nil
		}
		f, err := strconv.ParseFloat(v.s, 64)
		if err != nil || math.IsInf(f, 0) || math.Abs(f) > math.MaxInt64 {
			return 0, esErr(400, "input_coercion_exception", "Numeric value (%s) out of range of long", v.s)
		}
		return int64(math.Trunc(f)), nil
	case 's':
		s := strings.TrimSpace(v.s)
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n, nil
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil && !math.IsInf(f, 0) {
			return int64(math.Trunc(f)), nil
		}
		return 0, esErr(400, "number_format_exception", "For input string: \"%s\"", v.s)
	}
	return 0, esErr(400, "input_coercion_exception", "Current token (%s) not numeric, cannot use numeric value accessors", v.token())
}

func rpInt(v *rpV) (int64, *esError) {
	n, e := rpLong(v)
	if e == nil && (n > math.MaxInt32 || n < math.MinInt32) {
		return 0, esErr(400, "input_coercion_exception", "Numeric value (%s) out of range of int", v.s)
	}
	return n, e
}

// rpBool is XContentParser.booleanValue().
func rpBool(v *rpV) (bool, *esError) {
	switch v.kind {
	case 'b':
		return v.s == "true", nil
	case 's':
		switch v.s {
		case "true":
			return true, nil
		case "false":
			return false, nil
		}
		return false, esErr(400, "illegal_argument_exception", "Failed to parse value [%s] as only [true] or [false] are allowed.", v.s)
	}
	return false, esErr(400, "json_parse_exception", "Current token (%s) not of boolean type", v.token())
}

// rpEnum is Enum.valueOf(text()).
func rpEnum(v *rpV, class string, names ...string) (string, *esError) {
	s, e := rpText(v)
	if e != nil {
		return "", e
	}
	for _, n := range names {
		if n == s {
			return s, nil
		}
	}
	return "", esErr(400, "illegal_argument_exception", "No enum constant %s.%s", class, s)
}

func rpStrings(v *rpV) ([]string, *esError) {
	if v.kind != 'a' {
		return nil, esErr(400, "parsing_exception", "Failed to parse list: expecting token of type [START_ARRAY] but found [%s]", v.token()).
			with("line", v.line).with("col", v.col)
	}
	out := []string{}
	for _, c := range v.vals {
		s, e := rpText(c)
		if e != nil {
			return nil, e
		}
		out = append(out, s)
	}
	return out, nil
}

// ---------------- java.time.Duration ----------------

var rpDurRe = regexp.MustCompile(`(?i)^([-+]?)P(?:([-+]?[0-9]+)D)?(T(?:([-+]?[0-9]+)H)?(?:([-+]?[0-9]+)M)?(?:([-+]?[0-9]+)(?:[.,]([0-9]{0,9}))?S)?)?$`)

// rpParseDuration is Duration.parse: the duration in nanoseconds.
func rpParseDuration(s string) (int64, *esError) {
	bad := esErr(500, "date_time_parse_exception", "Text cannot be parsed to a Duration")
	m := rpDurRe.FindStringSubmatch(s)
	if m == nil || (m[3] != "" && len(m[3]) == 1) || (m[2] == "" && m[3] == "") {
		return 0, bad
	}
	var total float64
	num := func(x string, unit float64) error {
		if x == "" {
			return nil
		}
		n, err := strconv.ParseInt(x, 10, 64)
		if err != nil {
			return err
		}
		total += float64(n) * unit
		return nil
	}
	sec := float64(time.Second)
	if num(m[2], 86400*sec) != nil || num(m[4], 3600*sec) != nil || num(m[5], 60*sec) != nil || num(m[6], sec) != nil {
		return 0, bad
	}
	if m[7] != "" {
		frac := (m[7] + "000000000")[:9]
		n, _ := strconv.ParseInt(frac, 10, 64)
		if strings.HasPrefix(m[6], "-") {
			n = -n
		}
		total += float64(n)
	}
	if m[1] == "-" {
		total = -total
	}
	if math.Abs(total) > math.MaxInt64 {
		return 0, bad
	}
	return int64(total), nil
}

// rpDurationString is Duration.toString.
func rpDurationString(ns int64) string {
	if ns == 0 {
		return "PT0S"
	}
	secs := ns / int64(time.Second)
	nanos := ns % int64(time.Second)
	if nanos < 0 { // Java keeps nanos in [0, 1e9)
		nanos += int64(time.Second)
		secs--
	}
	hours := secs / 3600
	minutes := (secs % 3600) / 60
	s := secs % 60
	var b strings.Builder
	b.WriteString("PT")
	if hours != 0 {
		fmt.Fprintf(&b, "%dH", hours)
	}
	if minutes != 0 {
		fmt.Fprintf(&b, "%dM", minutes)
	}
	if s == 0 && nanos == 0 && b.Len() > 2 {
		return b.String()
	}
	if s < 0 && nanos > 0 {
		if s == -1 {
			b.WriteString("-0")
		} else {
			fmt.Fprintf(&b, "%d", s+1)
		}
	} else {
		fmt.Fprintf(&b, "%d", s)
	}
	if nanos > 0 {
		var f int64
		if s < 0 {
			f = 2*int64(time.Second) - nanos
		} else {
			f = nanos + int64(time.Second)
		}
		fs := strings.TrimRight(strconv.FormatInt(f, 10), "0")
		b.WriteString("." + fs[1:])
	}
	b.WriteString("S")
	return b.String()
}

// ---------------- the model ----------------

type rpSource struct{ description, typ, origin, id string }

type rpFormat struct {
	duration                         int64 // nanoseconds
	fileFormat                       string
	limit                            *int64
	header, footer, timeFrom, timeTo *string
}

// rpSchedule is a job-scheduler schedule: interval or cron.
type rpSchedule struct {
	cron   bool
	start  int64 // interval: start_time, epoch ms
	period int64
	unit   string // interval: ChronoUnit's name, e.g. Minutes
	expr   string // cron
	tz     string
	delay  *int64 // schedule_delay, ms
}

type rpTrigger struct {
	typ   string
	sched *rpSchedule
}

func rpScheduleType(t string) bool { return t == "CronSchedule" || t == "IntervalSchedule" }

type rpDelivery struct {
	title, text string
	html        *string
	configIds   []string
}

type rpDef struct {
	name     string
	enabled  bool
	source   rpSource
	format   rpFormat
	trigger  rpTrigger
	delivery *rpDelivery
}

type rpDetails struct {
	id               string
	updated, created int64
	tenant           string
	access           []string
	def              *rpDef
}

type rpInst struct {
	id                        string
	updated, created          int64
	begin, end                int64
	tenant                    string
	access                    []string
	details                   *rpDetails
	status                    string
	statusText, inContextPath *string
}

var rpStatuses = []string{"Scheduled", "Executing", "Success", "Failed"}

const rpModel = "org.opensearch.reportsscheduler.model."

// rpFields walks an object's fields in order, skipping unknown ones as the
// plugin's parsers do.
func rpFields(v *rpV, f func(k string, c *rpV) *esError) *esError {
	if e := rpObject(v); e != nil {
		return e
	}
	for i, k := range v.keys {
		if e := f(k, v.vals[i]); e != nil {
			return e
		}
	}
	return nil
}

func rpParseSource(v *rpV) (rpSource, *esError) {
	var s rpSource
	var have [4]bool
	e := rpFields(v, func(k string, c *rpV) *esError {
		var e *esError
		switch k {
		case "description":
			s.description, e = rpText(c)
			have[0] = true
		case "type":
			s.typ, e = rpEnum(c, rpModel+"ReportDefinition.SourceType", "Dashboard", "Visualization", "SavedSearch", "Notebook")
			have[1] = true
		case "origin":
			s.origin, e = rpText(c)
			have[2] = true
		case "id":
			s.id, e = rpText(c)
			have[3] = true
		}
		return e
	})
	if e != nil {
		return s, e
	}
	for i, n := range []string{"description", "type", "origin", "id"} {
		if !have[i] {
			return s, rpAbsent(n)
		}
	}
	return s, nil
}

func rpParseFormat(v *rpV) (rpFormat, *esError) {
	var f rpFormat
	var haveDur, haveFF bool
	e := rpFields(v, func(k string, c *rpV) *esError {
		var e *esError
		switch k {
		case "duration":
			var s string
			if s, e = rpText(c); e == nil {
				f.duration, e = rpParseDuration(s)
			}
			haveDur = true
		case "fileFormat":
			f.fileFormat, e = rpEnum(c, rpModel+"ReportDefinition.FileFormat", "Pdf", "Png", "Csv", "Xlsx")
			haveFF = true
		case "limit":
			var n int64
			if n, e = rpInt(c); e == nil {
				f.limit = &n
			}
		case "header":
			f.header, e = rpTextOrNull(c)
		case "footer":
			f.footer, e = rpTextOrNull(c)
		case "timeFrom":
			f.timeFrom, e = rpTextOrNull(c)
		case "timeTo":
			f.timeTo, e = rpTextOrNull(c)
		}
		return e
	})
	if e != nil {
		return f, e
	}
	if !haveDur {
		return f, rpAbsent("duration")
	}
	if !haveFF {
		return f, rpAbsent("fileFormat")
	}
	return f, nil
}

// rpUnits are the interval units job-scheduler supports, by ChronoUnit name.
var rpUnits = map[string]time.Duration{"SECONDS": time.Second, "MINUTES": time.Minute, "HOURS": time.Hour, "DAYS": 24 * time.Hour}

var rpChronoUnits = []string{"NANOS", "MICROS", "MILLIS", "SECONDS", "MINUTES", "HOURS", "HALF_DAYS", "DAYS",
	"WEEKS", "MONTHS", "YEARS", "DECADES", "CENTURIES", "MILLENNIA", "ERAS", "FOREVER"}

// rpChronoName is ChronoUnit.toString: MINUTES -> Minutes, HALF_DAYS -> HalfDays.
func rpChronoName(u string) string {
	var b strings.Builder
	for _, w := range strings.Split(strings.ToLower(u), "_") {
		if w != "" {
			b.WriteString(strings.ToUpper(w[:1]) + w[1:])
		}
	}
	return b.String()
}

// rpZone is ZoneId.of.
func rpZone(tz string) (*time.Location, *esError) {
	bad := esErr(500, "zone_rules_exception", "Unknown time-zone ID: %s", tz)
	if tz == "Z" {
		return time.UTC, nil
	}
	for _, p := range []string{"", "UTC", "GMT", "UT"} {
		rest, ok := strings.CutPrefix(tz, p)
		if !ok || rest == "" || (rest[0] != '+' && rest[0] != '-') {
			continue
		}
		m := regexp.MustCompile(`^([+-])(\d{1,2})(?::?(\d{2}))?$`).FindStringSubmatch(rest)
		if m == nil {
			return nil, esErr(500, "date_time_exception", "Invalid ID for offset-based ZoneId: %s", tz)
		}
		h, _ := strconv.Atoi(m[2])
		mi, _ := strconv.Atoi(m[3])
		off := h*3600 + mi*60
		if m[1] == "-" {
			off = -off
		}
		return time.FixedZone(tz, off), nil
	}
	if tz == "" || tz == "Local" || strings.HasPrefix(tz, "/") || strings.Contains(tz, "..") {
		return nil, bad
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, bad
	}
	return loc, nil
}

// rpParseSchedule is job-scheduler's ScheduleParser.parse.
func rpParseSchedule(v *rpV) (*rpSchedule, *esError) {
	if v.kind != 'o' {
		return nil, esErr(400, "illegal_argument_exception", "Invalid schedule document object.")
	}
	var s *rpSchedule
	var delay *int64
	for i, k := range v.keys {
		c := v.vals[i]
		switch k {
		case "cron":
			if e := rpObject(c); e != nil {
				return nil, e
			}
			s = &rpSchedule{cron: true}
			for j, ck := range c.keys {
				var e *esError
				switch ck {
				case "expression":
					s.expr, e = rpText(c.vals[j])
				case "timezone":
					s.tz, e = rpText(c.vals[j])
				default:
					e = esErr(400, "illegal_argument_exception", "Unknown cron field %s", ck)
				}
				if e != nil {
					return nil, e
				}
			}
			if _, err := ismParseCron(s.expr); err != nil {
				return nil, esErr(400, "illegal_argument_exception", "%s", err.Error())
			}
			if _, e := rpZone(s.tz); e != nil {
				return nil, e
			}
		case "interval":
			if e := rpObject(c); e != nil {
				return nil, e
			}
			s = &rpSchedule{}
			for j, ik := range c.keys {
				var e *esError
				switch ik {
				case "start_time":
					s.start, e = rpLong(c.vals[j])
				case "period":
					s.period, e = rpInt(c.vals[j])
				case "unit":
					var u string
					if u, e = rpText(c.vals[j]); e == nil {
						up := strings.ToUpper(u)
						if !rpContains(rpChronoUnits, up) {
							e = esErr(400, "illegal_argument_exception", "No enum constant java.time.temporal.ChronoUnit.%s", up)
						} else if _, ok := rpUnits[up]; !ok {
							e = esErr(400, "illegal_argument_exception", "Interval unit %s is not supported, expects [Minutes, Days, Hours, Seconds]", rpChronoName(up))
						}
						s.unit = rpChronoName(up)
					}
				default:
					e = esErr(400, "illegal_argument_exception", "Unknown interval field %s", ik)
				}
				if e != nil {
					return nil, e
				}
			}
			if s.unit == "" {
				return nil, esErr(500, "null_pointer_exception", "unit")
			}
		case "schedule_delay":
			n, e := rpLong(c)
			if e != nil {
				return nil, e
			}
			delay = &n
		default:
			return nil, esErr(400, "illegal_argument_exception", "Unknown schedule type %s", k)
		}
	}
	if s == nil {
		return nil, esErr(400, "illegal_argument_exception", "Invalid schedule document object.")
	}
	_ = delay // read and dropped: 3.10.1 neither stores nor applies a schedule-level schedule_delay
	return s, nil
}

func rpParseTrigger(v *rpV) (rpTrigger, *esError) {
	var t rpTrigger
	e := rpFields(v, func(k string, c *rpV) *esError {
		var e *esError
		switch k {
		case "triggerType":
			t.typ, e = rpEnum(c, rpModel+"ReportDefinition.TriggerType", "Download", "OnDemand", "CronSchedule", "IntervalSchedule")
		case "schedule":
			t.sched, e = rpParseSchedule(c)
		}
		return e
	})
	if e != nil {
		return t, e
	}
	if t.typ == "" {
		return t, rpAbsent("triggerType")
	}
	if rpScheduleType(t.typ) && t.sched == nil {
		return t, rpAbsent("schedule")
	}
	return t, nil
}

func rpParseDelivery(v *rpV) (*rpDelivery, *esError) {
	d := &rpDelivery{configIds: []string{}}
	var haveTitle, haveText bool
	e := rpFields(v, func(k string, c *rpV) *esError {
		var e *esError
		switch k {
		case "title":
			d.title, e = rpText(c)
			haveTitle = true
		case "textDescription":
			d.text, e = rpText(c)
			haveText = true
		case "htmlDescription":
			d.html, e = rpTextOrNull(c)
		case "configIds":
			d.configIds, e = rpStrings(c)
		}
		return e
	})
	if e != nil {
		return nil, e
	}
	if !haveTitle {
		return nil, rpAbsent("title")
	}
	if !haveText {
		return nil, rpAbsent("textDescription")
	}
	return d, nil
}

func rpParseDef(v *rpV) (*rpDef, *esError) {
	d := &rpDef{}
	var have [4]bool
	e := rpFields(v, func(k string, c *rpV) *esError {
		var e *esError
		switch k {
		case "name":
			d.name, e = rpText(c)
			have[0] = true
		case "isEnabled":
			d.enabled, e = rpBool(c)
		case "source":
			d.source, e = rpParseSource(c)
			have[1] = true
		case "format":
			d.format, e = rpParseFormat(c)
			have[2] = true
		case "trigger":
			d.trigger, e = rpParseTrigger(c)
			have[3] = true
		case "delivery":
			d.delivery, e = rpParseDelivery(c)
		}
		return e
	})
	if e != nil {
		return nil, e
	}
	for i, n := range []string{"name", "source", "format", "trigger"} {
		if !have[i] {
			return nil, rpAbsent(n)
		}
	}
	return d, nil
}

func rpParseDetails(v *rpV) (*rpDetails, *esError) {
	d := &rpDetails{access: []string{}}
	var have [3]bool
	e := rpFields(v, func(k string, c *rpV) *esError {
		var e *esError
		switch k {
		case "id":
			d.id, e = rpText(c)
		case "lastUpdatedTimeMs":
			d.updated, e = rpLong(c)
			have[0] = true
		case "createdTimeMs":
			d.created, e = rpLong(c)
			have[1] = true
		case "tenant":
			d.tenant, e = rpText(c)
		case "access":
			d.access, e = rpStrings(c)
		case "reportDefinition":
			d.def, e = rpParseDef(c)
			have[2] = true
		}
		return e
	})
	if e != nil {
		return nil, e
	}
	if d.id == "" {
		return nil, rpAbsent("id")
	}
	for i, n := range []string{"lastUpdatedTimeMs", "createdTimeMs", "reportDefinition"} {
		if !have[i] {
			return nil, rpAbsent(n)
		}
	}
	return d, nil
}

// rpParseInst reads a stored instance (its id is the document's).
func rpParseInst(id string, v *rpV) (*rpInst, *esError) {
	in := &rpInst{id: id, access: []string{}}
	e := rpFields(v, func(k string, c *rpV) *esError {
		var e *esError
		switch k {
		case "lastUpdatedTimeMs":
			in.updated, e = rpLong(c)
		case "createdTimeMs":
			in.created, e = rpLong(c)
		case "beginTimeMs":
			in.begin, e = rpLong(c)
		case "endTimeMs":
			in.end, e = rpLong(c)
		case "tenant":
			in.tenant, e = rpText(c)
		case "access":
			in.access, e = rpStrings(c)
		case "reportDefinitionDetails":
			in.details, e = rpParseDetails(c)
		case "status":
			in.status, e = rpEnum(c, rpModel+"ReportInstance.Status", rpStatuses...)
		case "statusText":
			in.statusText, e = rpTextOrNull(c)
		case "inContextDownloadUrlPath":
			in.inContextPath, e = rpTextOrNull(c)
		}
		return e
	})
	return in, e
}

// ---------------- rendering, in the plugin's field order ----------------

func (s *rpSchedule) render() obsObj {
	if s.cron {
		o := obsObj{{"expression", s.expr}, {"timezone", s.tz}}
		if s.delay != nil {
			o = append(o, obsKV{"schedule_delay", *s.delay})
		}
		return obsObj{{"cron", o}}
	}
	o := obsObj{{"start_time", s.start}, {"period", s.period}, {"unit", s.unit}}
	if s.delay != nil {
		o = append(o, obsKV{"schedule_delay", *s.delay})
	}
	return obsObj{{"interval", o}}
}

func (d *rpDef) render() obsObj {
	f := d.format
	fo := obsObj{{"duration", rpDurationString(f.duration)}, {"fileFormat", f.fileFormat}}
	if f.limit != nil {
		fo = append(fo, obsKV{"limit", *f.limit})
	}
	if f.header != nil {
		fo = append(fo, obsKV{"header", *f.header})
	}
	if f.footer != nil {
		fo = append(fo, obsKV{"footer", *f.footer})
	}
	fo = append(fo, obsKV{"timeFrom", f.timeFrom}, obsKV{"timeTo", f.timeTo})
	tr := obsObj{{"triggerType", d.trigger.typ}}
	if rpScheduleType(d.trigger.typ) && d.trigger.sched != nil {
		tr = append(tr, obsKV{"schedule", d.trigger.sched.render()})
	}
	o := obsObj{{"name", d.name}, {"isEnabled", d.enabled},
		{"source", obsObj{{"description", d.source.description}, {"type", d.source.typ}, {"origin", d.source.origin}, {"id", d.source.id}}},
		{"format", fo}, {"trigger", tr}}
	if dl := d.delivery; dl != nil {
		do := obsObj{{"title", dl.title}, {"textDescription", dl.text}}
		if dl.html != nil {
			do = append(do, obsKV{"htmlDescription", *dl.html})
		}
		do = append(do, obsKV{"configIds", dl.configIds})
		o = append(o, obsKV{"delivery", do})
	}
	return o
}

// render is the details' answer; withID false gives the stored document.
func (d *rpDetails) render(withID bool) obsObj {
	o := obsObj{}
	if withID {
		o = append(o, obsKV{"id", d.id})
	}
	return append(o, obsKV{"lastUpdatedTimeMs", d.updated}, obsKV{"createdTimeMs", d.created},
		obsKV{"tenant", d.tenant}, obsKV{"reportDefinition", d.def.render()})
}

func (in *rpInst) render(withID bool) obsObj {
	o := obsObj{}
	if withID {
		o = append(o, obsKV{"id", in.id})
	}
	o = append(o, obsKV{"lastUpdatedTimeMs", in.updated}, obsKV{"createdTimeMs", in.created},
		obsKV{"beginTimeMs", in.begin}, obsKV{"endTimeMs", in.end}, obsKV{"tenant", in.tenant})
	if in.details != nil {
		o = append(o, obsKV{"reportDefinitionDetails", in.details.render(true)})
	}
	o = append(o, obsKV{"status", in.status})
	if in.statusText != nil {
		o = append(o, obsKV{"statusText", *in.statusText})
	}
	if in.inContextPath != nil {
		o = append(o, obsKV{"inContextDownloadUrlPath", *in.inContextPath})
	}
	return o
}

// ---------------- the indices ----------------

var reportsKeyword = map[string]any{"type": "keyword"}
var reportsEpoch = map[string]any{"type": "date", "format": "epoch_millis"}

// reportsMappings are the plugin's report-*-mapping.yml.
var reportsMappings = map[string]map[string]any{
	reportsDefIndex: {"dynamic": "false", "properties": map[string]any{
		"lastUpdatedTimeMs": reportsEpoch, "createdTimeMs": reportsEpoch,
		"tenant": reportsKeyword, "access": reportsKeyword, "all_shared_principals": reportsKeyword,
		"reportDefinition": map[string]any{"type": "object", "enabled": false},
	}},
	reportsInstIndex: {"dynamic": "false", "properties": map[string]any{
		"lastUpdatedTimeMs": reportsEpoch, "createdTimeMs": reportsEpoch,
		"tenant": reportsKeyword, "access": reportsKeyword, "all_shared_principals": reportsKeyword,
		"status":                  reportsKeyword,
		"reportDefinitionDetails": map[string]any{"properties": map[string]any{"id": reportsKeyword}},
	}},
}

func (a *esAPI) reportsEnsureIndex(ctx context.Context, index string) error {
	if a.n.curView().catalog[index] != nil {
		return nil
	}
	code, m, err := a.obsCall(ctx, "PUT", "/"+index, map[string]any{
		"settings": map[string]any{"index": map[string]any{"number_of_shards": 1, "auto_expand_replicas": "0-2"}},
		"mappings": reportsMappings[index],
	})
	if err != nil {
		return err
	}
	if code != 200 && obsGet(m, "error.type") != "resource_already_exists_exception" {
		return obsCallErr(code, m)
	}
	return nil
}

func reportsDocPath(index, id string) string { return "/" + index + "/_doc/" + url.PathEscape(id) }

// reportsGetDoc reads a stored document; nil when there is none.
func (a *esAPI) reportsGetDoc(ctx context.Context, index, id string) (map[string]any, error) {
	if err := a.reportsEnsureIndex(ctx, index); err != nil {
		return nil, err
	}
	code, m, err := a.obsCall(ctx, "GET", reportsDocPath(index, id), nil)
	if err != nil {
		return nil, err
	}
	if code == 404 || m["found"] == false {
		return nil, nil
	}
	if code != 200 {
		return nil, obsCallErr(code, m)
	}
	src, _ := m["_source"].(map[string]any)
	return src, nil
}

func reportsDefNotFound(id string) *esError {
	return esErr(404, "status_exception", "Report Definition %s not found", id)
}

func reportsInstNotFound(id string) *esError {
	return esErr(404, "status_exception", "Report Instance %s not found", id)
}

// reportsLoadDef reads a definition; nil when there is none.
func (a *esAPI) reportsLoadDef(ctx context.Context, id string) (*rpDetails, error) {
	src, err := a.reportsGetDoc(ctx, reportsDefIndex, id)
	if err != nil || src == nil {
		return nil, err
	}
	return reportsDefOf(id, src)
}

func reportsDefOf(id string, src map[string]any) (*rpDetails, error) {
	src = cloneMap(src)
	src["id"] = id
	d, e := rpParseDetails(rpFromAny(src))
	if e != nil {
		return nil, e
	}
	return d, nil
}

func (a *esAPI) reportsLoadInst(ctx context.Context, id string) (*rpInst, error) {
	src, err := a.reportsGetDoc(ctx, reportsInstIndex, id)
	if err != nil || src == nil {
		return nil, err
	}
	in, e := rpParseInst(id, rpFromAny(src))
	if e != nil {
		return nil, e
	}
	return in, nil
}

// reportsCreate stores doc under id (a new id when empty); it returns the
// id, or a 409 error when id is taken.
func (a *esAPI) reportsCreate(ctx context.Context, index, id string, doc any) (string, error) {
	if err := a.reportsEnsureIndex(ctx, index); err != nil {
		return "", err
	}
	if id == "" {
		id = obsAutoID()
	}
	code, m, err := a.obsCall(ctx, "PUT", "/"+index+"/_create/"+url.PathEscape(id)+"?refresh=true", doc)
	if err != nil {
		return "", err
	}
	if code >= 300 {
		return "", obsCallErr(code, m)
	}
	return id, nil
}

// reportsUpdate merges doc into a stored document, as the plugin's
// UpdateRequest does: fields the new document leaves out keep their stored
// values.
func (a *esAPI) reportsUpdate(ctx context.Context, index, id string, doc any) error {
	code, m, err := a.obsCall(ctx, "POST", "/"+index+"/_update/"+url.PathEscape(id)+"?refresh=true", map[string]any{"doc": doc})
	if err != nil {
		return err
	}
	if code >= 300 {
		return obsCallErr(code, m)
	}
	return nil
}

type reportsHit struct {
	id  string
	src map[string]any
}

// reportsSearch lists an index's documents oldest-updated first.
func (a *esAPI) reportsSearch(ctx context.Context, index string, from, size int) (int64, []reportsHit, error) {
	if err := a.reportsEnsureIndex(ctx, index); err != nil {
		return 0, nil, err
	}
	body := map[string]any{"from": from, "size": size, "track_total_hits": true,
		"query": map[string]any{"match_all": map[string]any{}},
		"sort":  []any{map[string]any{"lastUpdatedTimeMs": map[string]any{"order": "asc"}}, map[string]any{"_id": map[string]any{"order": "asc"}}}}
	code, m, err := a.obsCall(ctx, "POST", "/"+index+"/_search", body)
	if err != nil {
		return 0, nil, err
	}
	if code != 200 {
		return 0, nil, obsCallErr(code, m)
	}
	var total int64
	if n, ok := obsGet(m, "hits.total.value").(json.Number); ok {
		total, _ = n.Int64()
	}
	var out []reportsHit
	hits, _ := obsGet(m, "hits.hits").([]any)
	for _, h := range hits {
		hm, _ := h.(map[string]any)
		id, _ := hm["_id"].(string)
		src, _ := hm["_source"].(map[string]any)
		out = append(out, reportsHit{id, src})
	}
	return total, out, nil
}

// ---------------- request bodies ----------------

func reportsBody(q *esReq) (*rpV, error) {
	if len(bytes.TrimSpace(q.body)) == 0 {
		return nil, esErr(400, "parse_exception", "request body is required")
	}
	v, err := rpDecode(q.body)
	if err != nil {
		return nil, err
	}
	if e := rpObject(v); e != nil {
		return nil, e
	}
	return v, nil
}

// reportsDefRequest reads a create or update body: reportDefinition, and
// a reportDefinitionId that overrides id.
func reportsDefRequest(q *esReq, id string) (string, *rpDef, error) {
	v, err := reportsBody(q)
	if err != nil {
		return "", nil, err
	}
	var def *rpDef
	for i, k := range v.keys {
		c := v.vals[i]
		var e *esError
		switch k {
		case "reportDefinitionId":
			id, e = rpText(c)
		case "reportDefinition":
			def, e = rpParseDef(c)
		}
		if e != nil {
			return "", nil, e
		}
	}
	if def == nil {
		return "", nil, rpAbsent("reportDefinition")
	}
	return id, def, nil
}

// ---------------- handlers: definitions ----------------

func (a *esAPI) reportsDefCreate(q *esReq) error {
	reportsCount("report_definition.create")
	_, def, err := reportsDefRequest(q, "")
	if err != nil {
		return err
	}
	now := reportsNow(a).UnixMilli()
	d := &rpDetails{updated: now, created: now, tenant: "", access: []string{}, def: def}
	id, err := a.reportsCreate(q.ctx, reportsDefIndex, "", d.render(false))
	if err != nil {
		return err
	}
	return q.ok(obsObj{{"reportDefinitionId", id}})
}

func (a *esAPI) reportsDefGet(q *esReq) error {
	reportsCount("report_definition.info")
	id := q.vars["reportDefinitionId"]
	d, err := a.reportsLoadDef(q.ctx, id)
	if err != nil {
		return err
	}
	if d == nil {
		reportsCount("report_definition.info.user_error.missing_report_def_details")
		return reportsDefNotFound(id)
	}
	return q.ok(obsObj{{"reportDefinitionDetails", d.render(true)}})
}

func (a *esAPI) reportsDefUpdate(q *esReq) error {
	reportsCount("report_definition.update")
	id, def, err := reportsDefRequest(q, q.vars["reportDefinitionId"])
	if err != nil {
		return err
	}
	cur, err := a.reportsLoadDef(q.ctx, id)
	if err != nil {
		return err
	}
	if cur == nil {
		reportsCount("report_definition.update.user_error.missing_report_def_details")
		return reportsDefNotFound(id)
	}
	d := &rpDetails{id: id, updated: reportsNow(a).UnixMilli(), created: cur.created, tenant: cur.tenant, access: cur.access, def: def}
	if err := a.reportsUpdate(q.ctx, reportsDefIndex, id, d.render(false)); err != nil {
		var ee *esError
		if errors.As(err, &ee) && ee.Status == 404 {
			return reportsDefNotFound(id)
		}
		return err
	}
	return q.ok(obsObj{{"reportDefinitionId", id}})
}

func (a *esAPI) reportsDefDelete(q *esReq) error {
	reportsCount("report_definition.delete")
	id := q.vars["reportDefinitionId"]
	cur, err := a.reportsLoadDef(q.ctx, id)
	if err != nil {
		return err
	}
	if cur == nil {
		reportsCount("report_definition.delete.user_error.missing_report_def_details")
		return reportsDefNotFound(id)
	}
	code, m, err := a.obsCall(q.ctx, "DELETE", reportsDocPath(reportsDefIndex, id)+"?refresh=true", nil)
	if err != nil {
		return err
	}
	if code == 404 {
		return reportsDefNotFound(id)
	}
	if code >= 300 {
		return obsCallErr(code, m)
	}
	return q.ok(obsObj{{"reportDefinitionId", id}})
}

// reportsPage reads fromIndex and maxItems as the plugin does (a value
// that is not an integer is the default) and validates them.
func reportsPage(q *esReq, metric string) (int, int, error) {
	from, size := 0, reportsDefaultMax
	if n, err := strconv.Atoi(q.param("fromIndex")); err == nil {
		from = n
	}
	if n, err := strconv.Atoi(q.param("maxItems")); err == nil {
		size = n
	}
	if from < 0 {
		reportsCount(metric + ".user_error.invalid_from_index")
		return 0, 0, esErr(400, "action_request_validation_exception", "Validation Failed: 1: fromIndex should be greater than 0;")
	}
	if size < 0 {
		return 0, 0, esErr(400, "status_exception", "[size] parameter cannot be negative, found [%d]", size)
	}
	if from+size > 10000 { // the index's max_result_window
		return 0, 0, esErr(500, "status_exception", "all shards failed")
	}
	return from, size, nil
}

func reportsList(from int, total int64, field string, objs []any) obsObj {
	if objs == nil {
		objs = []any{}
	}
	return obsObj{{"startIndex", from}, {"totalHits", total}, {"totalHitRelation", "eq"}, {field, objs}}
}

func (a *esAPI) reportsDefList(q *esReq) error {
	reportsCount("report_definition.list")
	from, size, err := reportsPage(q, "report_definition.list")
	if err != nil {
		return err
	}
	total, hits, err := a.reportsSearch(q.ctx, reportsDefIndex, from, size)
	if err != nil {
		return err
	}
	var objs []any
	for _, h := range hits {
		d, err := reportsDefOf(h.id, h.src)
		if err != nil {
			return err
		}
		objs = append(objs, d.render(true))
	}
	return q.ok(reportsList(from, total, "reportDefinitionDetailsList", objs))
}

// ---------------- handlers: instances ----------------

func (a *esAPI) reportsStoreInst(ctx context.Context, id string, in *rpInst) (string, error) {
	id, err := a.reportsCreate(ctx, reportsInstIndex, id, in.render(false))
	if err != nil {
		return "", err
	}
	in.id = id
	return id, nil
}

// reportsOnDemand makes an instance of a stored definition: its time range
// ends now and spans the definition's format.duration.
func (a *esAPI) reportsOnDemand(q *esReq) error {
	reportsCount("on_demand_from_definition.create")
	v, err := reportsBody(q)
	if err != nil {
		return err
	}
	id := q.vars["reportDefinitionId"]
	for i, k := range v.keys {
		if k == "reportDefinitionId" {
			var e *esError
			if id, e = rpText(v.vals[i]); e != nil {
				return e
			}
		}
	}
	d, err := a.reportsLoadDef(q.ctx, id)
	if err != nil {
		return err
	}
	if d == nil {
		return reportsDefNotFound(id)
	}
	now := reportsNow(a)
	in := &rpInst{updated: now.UnixMilli(), created: now.UnixMilli(),
		begin: now.Add(-time.Duration(d.def.format.duration)).UnixMilli(), end: now.UnixMilli(),
		tenant: d.tenant, access: d.access, details: d, status: "Success"}
	if _, err := a.reportsStoreInst(q.ctx, "", in); err != nil {
		return err
	}
	return q.ok(obsObj{{"reportInstance", in.render(true)}})
}

// reportsInContext stores an instance the Dashboards server made itself
// (a download from the context menu): the request carries the time range
// and, optionally, a definition. The plugin records it as Success
// whatever status the request names.
func (a *esAPI) reportsInContext(q *esReq) error {
	reportsCount("on_demand.create")
	v, err := reportsBody(q)
	if err != nil {
		return err
	}
	in := &rpInst{tenant: "", access: []string{}, status: "Success"}
	var have [3]bool
	for i, k := range v.keys {
		c := v.vals[i]
		var e *esError
		switch k {
		case "beginTimeMs":
			in.begin, e = rpLong(c)
			have[0] = true
		case "endTimeMs":
			in.end, e = rpLong(c)
			have[1] = true
		case "reportDefinitionDetails":
			in.details, e = rpParseDetails(c)
		case "status":
			_, e = rpEnum(c, rpModel+"ReportInstance.Status", rpStatuses...)
			have[2] = true
		case "statusText":
			in.statusText, e = rpTextOrNull(c)
		case "inContextDownloadUrlPath":
			in.inContextPath, e = rpTextOrNull(c)
		}
		if e != nil {
			return e
		}
	}
	for i, n := range []string{"beginTimeMs", "endTimeMs", "status"} {
		if !have[i] {
			return rpAbsent(n)
		}
	}
	now := reportsNow(a).UnixMilli()
	in.updated, in.created = now, now
	if _, err := a.reportsStoreInst(q.ctx, "", in); err != nil {
		return err
	}
	return q.ok(obsObj{{"reportInstance", in.render(true)}})
}

func (a *esAPI) reportsInstGet(q *esReq) error {
	reportsCount("report_instance.info")
	id := q.vars["reportInstanceId"]
	in, err := a.reportsLoadInst(q.ctx, id)
	if err != nil {
		return err
	}
	if in == nil {
		reportsCount("report_instance.info.user_error.missing_report_instance")
		return reportsInstNotFound(id)
	}
	return q.ok(obsObj{{"reportInstance", in.render(true)}})
}

func (a *esAPI) reportsInstUpdate(q *esReq) error {
	reportsCount("report_instance.update")
	v, err := reportsBody(q)
	if err != nil {
		return err
	}
	id := q.vars["reportInstanceId"]
	var status string
	var text *string
	for i, k := range v.keys {
		c := v.vals[i]
		var e *esError
		switch k {
		case "reportInstanceId":
			id, e = rpText(c)
		case "status":
			status, e = rpEnum(c, rpModel+"ReportInstance.Status", rpStatuses...)
		case "statusText":
			text, e = rpTextOrNull(c)
		}
		if e != nil {
			return e
		}
	}
	if status == "" {
		return rpAbsent("status")
	}
	if status == "Scheduled" {
		reportsCount("report_instance.update.user_error.invalid_status")
		return esErr(400, "status_exception", "Status cannot be updated to Scheduled")
	}
	in, err := a.reportsLoadInst(q.ctx, id)
	if err != nil {
		return err
	}
	if in == nil {
		reportsCount("report_instance.update.user_error.missing_report_instance")
		return reportsInstNotFound(id)
	}
	doc := obsObj{{"lastUpdatedTimeMs", reportsNow(a).UnixMilli()}, {"status", status}}
	if text != nil {
		doc = append(doc, obsKV{"statusText", *text})
	}
	if err := a.reportsUpdate(q.ctx, reportsInstIndex, id, doc); err != nil {
		var ee *esError
		if errors.As(err, &ee) && ee.Status == 404 {
			return reportsInstNotFound(id)
		}
		return err
	}
	return q.ok(obsObj{{"reportInstanceId", id}})
}

func (a *esAPI) reportsInstList(q *esReq) error {
	reportsCount("report_instance.list")
	from, size, err := reportsPage(q, "report_instance.list")
	if err != nil {
		return err
	}
	total, hits, err := a.reportsSearch(q.ctx, reportsInstIndex, from, size)
	if err != nil {
		return err
	}
	var objs []any
	for _, h := range hits {
		in, e := rpParseInst(h.id, rpFromAny(h.src))
		if e != nil {
			return e
		}
		objs = append(objs, in.render(true))
	}
	return q.ok(reportsList(from, total, "reportInstanceList", objs))
}

// ---------------- stats ----------------

// The plugin's metrics (_local/stats): a total per counter since start,
// and a count over the last minute.
var reportsMetrics = struct {
	sync.Mutex
	total map[string]int64
	times map[string][]time.Time
}{total: map[string]int64{}, times: map[string][]time.Time{}}

// reportsCount counts one event of a metric; a counter that is a group
// ("report_definition.info") counts under its total and count.
func reportsCount(metric string) {
	m := &reportsMetrics
	m.Lock()
	defer m.Unlock()
	now := time.Now()
	keys := []string{metric, "request"}
	if strings.Contains(metric, ".user_error") {
		keys = keys[:1]
	}
	for _, k := range keys {
		m.total[k]++
		ts := append(m.times[k], now)
		for len(ts) > 0 && now.Sub(ts[0]) > time.Minute {
			ts = ts[1:]
		}
		m.times[k] = ts
	}
}

func reportsMetric(key string, rolling bool) int64 {
	m := &reportsMetrics
	if !rolling {
		return m.total[key]
	}
	n := int64(0)
	for _, t := range m.times[key] {
		if time.Since(t) <= time.Minute {
			n++
		}
	}
	return n
}

func (a *esAPI) reportsStats(q *esReq) error {
	m := &reportsMetrics
	m.Lock()
	defer m.Unlock()
	group := func(name string, userErrors ...string) obsObj {
		o := obsObj{{"total", reportsMetric(name, false)}, {"count", reportsMetric(name, true)}, {"system_error", m.total[name+".system_error"]}}
		if len(userErrors) == 1 && userErrors[0] == "" {
			return append(o, obsKV{"user_error", m.total[name+".user_error"]})
		}
		ue := obsObj{}
		for _, u := range userErrors {
			ue = append(ue, obsKV{u, m.total[name+".user_error."+u]})
		}
		return append(o, obsKV{"user_error", ue})
	}
	var exceptions obsObj
	for _, x := range []string{"illegal_state", "illegal_argument", "io", "es_security", "es_status", "version_conflict_engine", "invalid_index_name", "index_not_found", "internal_server_error"} {
		exceptions = append(exceptions, obsKV{x, m.total["exception."+x]})
	}
	out := obsObj{
		{"on_demand_from_definition", obsObj{{"create", group("on_demand_from_definition.create", "invalid_report_def_id")}}},
		{"report_instance", obsObj{
			{"info", group("report_instance.info", "invalid_report_id", "missing_report_instance")},
			{"update", group("report_instance.update", "missing_report_instance", "invalid_report_id", "invalid_status")},
			{"list", group("report_instance.list", "invalid_from_index")}}},
		{"permission_user_error", int64(0)},
		{"request_total", reportsMetric("request", false)},
		{"report_definition", obsObj{
			{"info", group("report_definition.info", "invalid_report_def_id", "missing_report_def_details")},
			{"delete", group("report_definition.delete", "invalid_report_def_id", "missing_report_def_details")},
			{"update", group("report_definition.update", "invalid_report_def_id", "invalid_report_definition", "missing_report_def_details")},
			{"create", group("report_definition.create", "")},
			{"list", group("report_definition.list", "invalid_from_index")}}},
		{"on_demand", obsObj{{"create", group("on_demand.create", "invalid_begin_time", "invalid_status", "invalid_end_time")}}},
		{"exception", exceptions},
		{"es_security_permission_error", int64(0)},
		{"failed_request_count_system_error", int64(0)},
		{"success_count", int64(0)},
		{"request_count", reportsMetric("request", true)},
		{"failed_request_count_user_error", int64(0)},
	}
	return q.ok(out)
}

// ---------------- small helpers ----------------

func rpContains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}
