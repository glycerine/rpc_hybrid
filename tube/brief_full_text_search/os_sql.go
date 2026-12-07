package brief

import (
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The OpenSearch SQL plugin (opensearch-sql, OPENSEARCH_DASH_SPEC §6):
// /_plugins/_sql, its _explain, cursor close and stats, and
// /_plugins/_query/settings. The Query Workbench and OSD's
// query_enhancements (Discover in SQL mode) are its clients. Shapes,
// statuses, error texts and the JDBC body's bytes are pinned against
// OpenSearch 3.10.1 (os_sql_test.go, test_vectors/os_sql/).
//
// Files: os_sql_parse.go (the language), os_sql_exec.go (analysis and
// execution), os_sql_func.go (functions), os_sql_value.go (types, values
// and their Java renderings), os_sql_explain.go (_explain).

func init() {
	esRouteHooks = append(esRouteHooks, registerOSSQL)
	osRegisterPlugin(osPlugin{Component: "opensearch-sql", Description: "OpenSearch SQL"})
}

func registerOSSQL(a *esAPI) {
	const params = "format sanitize"
	a.route("POST", "/_plugins/_sql", params, osObsOnly(a.osSQLQuery))
	a.route("POST", "/_plugins/_sql/_explain", params, osObsOnly(a.osSQLExplain))
	a.route("POST", "/_plugins/_sql/close", params, osObsOnly(a.osSQLClose))
	a.route("GET,POST", "/_plugins/_sql/stats", params, osObsOnly(a.osSQLStats))
	a.route("PUT", "/_plugins/_query/settings", "flat_settings", osObsOnly(a.osSQLSettings))
}

// ---------------- stats ----------------

type sqlStats struct {
	mu                  sync.Mutex
	total, cursorTotal  int64
	failedCU, failedSys int64
	recent, recentCur   []time.Time
	recentCU, recentSys []time.Time
}

var sqlStatsByAPI sync.Map // *esAPI -> *sqlStats

func (a *esAPI) sqlStats() *sqlStats {
	v, _ := sqlStatsByAPI.LoadOrStore(a, &sqlStats{})
	return v.(*sqlStats)
}

func sqlWindow(ts []time.Time, now time.Time) []time.Time {
	cut := now.Add(-60 * time.Second)
	i := 0
	for i < len(ts) && ts[i].Before(cut) {
		i++
	}
	return ts[i:]
}

func (s *sqlStats) note(cursor bool, status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.total++
	s.recent = append(sqlWindow(s.recent, now), now)
	if cursor {
		s.cursorTotal++
		s.recentCur = append(sqlWindow(s.recentCur, now), now)
	}
	switch {
	case status >= 500:
		s.failedSys++
		s.recentSys = append(sqlWindow(s.recentSys, now), now)
	case status >= 400:
		s.failedCU++
		s.recentCU = append(sqlWindow(s.recentCU, now), now)
	}
}

// the plugin's metric names, in the order it prints them
var sqlStatKeys = []string{"async_query_get_api_failed_request_count_cuserr", "emr_interactive_jobs_creation_count",
	"default_cursor_request_count", "async_query_create_api_failed_request_count_syserr",
	"async_query_cancel_api_failed_request_count_cuserr", "default_cursor_request_total", "ppl_failed_request_count_syserr",
	"datasource_failed_request_count_cuserr", "request_total", "datasource_failed_request_count_syserr",
	"datasource_delete_request_count", "streaming_job_housekeeper_task_failure_count", "failed_request_count_cb",
	"async_query_cancel_api_failed_request_count_syserr", "datasource_patch_request_count", "datasource_put_request_count",
	"ppl_failed_request_count_cuserr", "async_query_create_api_failed_request_count_cuserr", "active_async_query_sessions_count",
	"ppl_request_total", "emr_streaming_jobs_creation_count", "datasource_get_request_count", "circuit_breaker",
	"request_count", "async_query_get_api_failed_request_count_syserr", "emr_cancel_job_request_failure_count",
	"emr_batch_jobs_creation_count", "active_async_query_statements_count", "emr_get_job_request_failure_count",
	"async_query_create_api_request_count", "failed_request_count_cuserr", "async_query_get_api_request_count",
	"emr_start_job_request_failure_count", "ppl_request_count", "failed_request_count_syserr",
	"datasource_create_request_count", "async_query_cancel_api_request_count"}

func (a *esAPI) osSQLStats(q *esReq) error {
	s := a.sqlStats()
	s.mu.Lock()
	now := time.Now()
	vals := map[string]int64{
		"request_total":                s.total,
		"request_count":                int64(len(sqlWindow(s.recent, now))),
		"default_cursor_request_total": s.cursorTotal,
		"default_cursor_request_count": int64(len(sqlWindow(s.recentCur, now))),
		"failed_request_count_cuserr":  int64(len(sqlWindow(s.recentCU, now))),
		"failed_request_count_syserr":  int64(len(sqlWindow(s.recentSys, now))),
	}
	s.mu.Unlock()
	var b strings.Builder
	b.WriteByte('{')
	for i, k := range sqlStatKeys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`"` + k + `":` + strconv.FormatInt(vals[k], 10))
	}
	b.WriteByte('}')
	q.w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	q.w.WriteHeader(200)
	_, err := io.WriteString(q.w, b.String())
	return err
}

// ---------------- responses ----------------

func sqlPretty(v any) []byte {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	enc.Encode(v)
	return bytes.TrimRight(b.Bytes(), "\n")
}

func (a *esAPI) sqlFail(q *esReq, err error, cursor bool) error {
	se, ok := err.(*sqlError)
	if !ok {
		if ee, ok := err.(*esError); ok {
			return ee
		}
		se = &sqlError{status: 503, typ: "OpenSearchException", details: err.Error(), reason: "There was internal problem at backend"}
	}
	a.sqlStats().note(cursor, se.status)
	reason := se.reason
	if reason == "" {
		reason = "Invalid SQL query"
		if se.status >= 500 {
			reason = "There was internal problem at backend"
		}
	}
	body := obsObj{{"error", obsObj{{"reason", reason}, {"details", se.details}, {"type", se.typ}}}, {"status", se.status}}
	ct := "text/plain; charset=UTF-8"
	if se.jsonCT {
		ct = osJSONContentType
	}
	q.w.Header().Set("Content-Type", ct)
	q.w.WriteHeader(se.status)
	_, werr := q.w.Write(sqlPretty(body))
	return werr
}

func sqlPayloadErr() *sqlError {
	return &sqlError{status: 400, typ: "IllegalArgumentException", details: "Failed to parse request payload"}
}

// sqlRejectParams: the plugin's routes take neither timeout nor
// master_timeout, which Brief's router accepts everywhere.
func sqlRejectParams(q *esReq) error {
	for _, p := range []string{"timeout", "master_timeout"} {
		if _, ok := q.params[p]; ok {
			return esErr(400, "illegal_argument_exception", "request [%s] contains unrecognized parameter: [%s]", q.r.URL.Path, p)
		}
	}
	return nil
}

type sqlRequest struct {
	Query     string          `json:"q"`
	FetchSize int             `json:"s,omitempty"`
	Params    json.RawMessage `json:"p,omitempty"`
	Filter    json.RawMessage `json:"f,omitempty"`
	Offset    int             `json:"o,omitempty"`
}

func sqlParseBody(body []byte) (map[string]any, error) {
	var m map[string]any
	if err := decodeJSONNumber(body, &m); err != nil || m == nil {
		return nil, sqlPayloadErr()
	}
	return m, nil
}

func (a *esAPI) osSQLQuery(q *esReq) error {
	if err := sqlRejectParams(q); err != nil {
		return err
	}
	format := "jdbc"
	if v, ok := q.params["format"]; ok {
		format = ""
		if len(v) > 0 {
			format = v[0]
		}
	}
	m, err := sqlParseBody(q.body)
	if err != nil {
		return a.sqlFail(q, err, false)
	}
	var req sqlRequest
	isCursor := false
	if c, ok := m["cursor"].(string); ok {
		isCursor = true
		r, err := sqlDecodeCursor(c)
		if err != nil {
			return a.sqlFail(q, err, true)
		}
		req = *r
	} else {
		qs, ok := m["query"].(string)
		if !ok {
			return a.sqlFail(q, sqlPayloadErr(), false)
		}
		req.Query = qs
		if fs, ok := m["fetch_size"]; ok {
			n, err := strconv.Atoi(scalarString(fs))
			if err != nil {
				return a.sqlFail(q, sqlPayloadErr(), false)
			}
			if n < 0 {
				return a.sqlFail(q, &sqlError{status: 400, typ: "IllegalArgumentException", details: "Fetch_size must be greater or equal to 0"}, false)
			}
			req.FetchSize = n
		}
		if p, ok := m["parameters"]; ok {
			req.Params, _ = json.Marshal(p)
		}
		if f, ok := m["filter"]; ok {
			req.Filter, _ = json.Marshal(f)
		}
	}
	switch strings.ToLower(format) {
	case "jdbc", "csv", "raw":
	default:
		return a.sqlFail(q, &sqlError{status: 400, typ: "IllegalArgumentException", details: "Failed to create executor due to unknown response format: " + format}, isCursor)
	}
	res, next, err := a.sqlExecute(q, &req)
	if err != nil {
		return a.sqlFail(q, err, isCursor)
	}
	a.sqlStats().note(isCursor, 200)
	switch strings.ToLower(format) {
	case "csv":
		return sqlWriteFlat(q, res, ",", q.param("sanitize") != "false", true)
	case "raw":
		return sqlWriteFlat(q, res, "|", false, false)
	}
	return sqlWriteJDBC(q, res, next)
}

func sqlParams(raw json.RawMessage) ([]any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var ps []map[string]any
	if err := decodeJSONNumber(raw, &ps); err != nil {
		return nil, sqlPayloadErr()
	}
	out := make([]any, len(ps))
	for i, p := range ps {
		typ := strings.ToLower(scalarString(p["type"]))
		v := p["value"]
		lit := &sqlLit{}
		switch typ {
		case "integer", "int", "short", "byte":
			n, _ := strconv.ParseInt(scalarString(v), 10, 64)
			lit.v, lit.typ = n, "INTEGER"
		case "long":
			n, _ := strconv.ParseInt(scalarString(v), 10, 64)
			lit.v, lit.typ = n, "LONG"
		case "float", "double":
			f, _ := strconv.ParseFloat(scalarString(v), 64)
			lit.v, lit.typ = f, "DOUBLE"
		case "boolean":
			lit.v, lit.typ = scalarString(v) == "true", "BOOLEAN"
		case "null":
			lit.typ = "UNDEFINED"
		default:
			lit.v, lit.typ = scalarString(v), "STRING"
		}
		out[i] = lit
	}
	return out, nil
}

// sqlExecute runs a request; next is the cursor of the following page.
func (a *esAPI) sqlExecute(q *esReq, req *sqlRequest) (*sqlResult, string, error) {
	params, err := sqlParams(req.Params)
	if err != nil {
		return nil, "", err
	}
	stmt, err := parseSQL(req.Query, params)
	if err != nil {
		return nil, "", err
	}
	switch s := stmt.(type) {
	case *sqlShow:
		res, err := a.sqlShow(q.ctx, s)
		return res, "", err
	case *sqlDescribe:
		res, err := a.sqlDescribe(q.ctx, s)
		return res, "", err
	}
	sel := stmt.(*sqlSelect)
	p, st, err := a.sqlAnalyze(q.ctx, req.Query, sel)
	if err != nil {
		return nil, "", err
	}
	if len(req.Filter) > 0 {
		var fv map[string]any
		decodeJSONNumber(req.Filter, &fv)
		p.extra = &sqlFilter{kind: 'd', dsl: fv}
	}
	res, err := a.sqlRun(q.ctx, st, p)
	if err != nil {
		return nil, "", err
	}
	if req.FetchSize <= 0 || p.aggMode || sel.limit >= 0 || sel.table == "" {
		return res, "", nil
	}
	rows := res.rows
	if req.Offset > len(rows) {
		rows = nil
	} else {
		rows = rows[req.Offset:]
	}
	if len(rows) > req.FetchSize {
		rows = rows[:req.FetchSize]
	}
	res.rows = rows
	next := ""
	if len(rows) == req.FetchSize {
		nr := *req
		nr.Offset = req.Offset + req.FetchSize
		next = sqlEncodeCursor(&nr)
	}
	return res, next, nil
}

func sqlWriteJDBC(q *esReq, res *sqlResult, cursor string) error {
	schema := make([]any, len(res.cols))
	for i, c := range res.cols {
		o := obsObj{{"name", c.name}}
		if c.alias != "" {
			o = append(o, obsKV{"alias", c.alias})
		}
		o = append(o, obsKV{"type", sqlTypeName(c.typ)})
		schema[i] = o
	}
	rows := make([]any, len(res.rows))
	for i, r := range res.rows {
		out := make([]any, len(r))
		for j, v := range r {
			out[j] = sqlJSONValue(v)
		}
		rows[i] = out
	}
	body := obsObj{{"schema", schema}, {"datarows", rows}, {"total", len(res.rows)}, {"size", len(res.rows)}, {"status", 200}}
	if cursor != "" {
		body = append(body, obsKV{"cursor", cursor})
	}
	q.w.Header().Set("Content-Type", osJSONContentType)
	q.w.WriteHeader(200)
	_, err := q.w.Write(sqlPretty(body))
	return err
}

func sqlFlatCell(s, sep string, sanitize, quote bool) string {
	if sanitize && s != "" && strings.ContainsRune("=+-@", rune(s[0])) {
		s = "'" + s
	}
	if quote && (strings.Contains(s, sep) || strings.Contains(s, `"`)) {
		s = `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
	}
	return s
}

// sqlWriteFlat writes the csv and raw formats.
func sqlWriteFlat(q *esReq, res *sqlResult, sep string, sanitize, quote bool) error {
	var lines []string
	head := make([]string, len(res.cols))
	for i, c := range res.cols {
		n := c.name
		if c.alias != "" {
			n = c.alias
		}
		head[i] = sqlFlatCell(n, sep, sanitize, quote)
	}
	lines = append(lines, strings.Join(head, sep))
	for _, r := range res.rows {
		cells := make([]string, len(r))
		for i, v := range r {
			cells[i] = sqlFlatCell(sqlString(v), sep, sanitize, quote)
		}
		lines = append(lines, strings.Join(cells, sep))
	}
	q.w.Header().Set("Content-Type", "plain/text; charset=UTF-8")
	q.w.WriteHeader(200)
	_, err := io.WriteString(q.w, strings.Join(lines, "\n"))
	return err
}

// ---------------- cursors ----------------

// A cursor carries its query: Brief re-runs it for each page (the plugin
// keeps a point in time instead). "n:" + hex of the gzipped request.
func sqlEncodeCursor(r *sqlRequest) string {
	raw, _ := json.Marshal(r)
	var b bytes.Buffer
	zw := gzip.NewWriter(&b)
	zw.Write(raw)
	zw.Close()
	return "n:" + hex.EncodeToString(b.Bytes())
}

func sqlBadCursor() *sqlError {
	return &sqlError{status: 500, typ: "UnsupportedOperationException", details: "Unsupported cursor"}
}

func sqlDecodeCursor(c string) (*sqlRequest, error) {
	if !strings.HasPrefix(c, "n:") {
		return nil, sqlBadCursor()
	}
	gz, err := hex.DecodeString(c[2:])
	if err != nil {
		return nil, sqlBadCursor()
	}
	zr, err := gzip.NewReader(bytes.NewReader(gz))
	if err != nil {
		return nil, sqlBadCursor()
	}
	raw, err := io.ReadAll(io.LimitReader(zr, 1<<20))
	if err != nil {
		return nil, sqlBadCursor()
	}
	var r sqlRequest
	if err := json.Unmarshal(raw, &r); err != nil || r.Query == "" || r.FetchSize <= 0 {
		return nil, sqlBadCursor()
	}
	return &r, nil
}

func (a *esAPI) osSQLClose(q *esReq) error {
	if err := sqlRejectParams(q); err != nil {
		return err
	}
	m, err := sqlParseBody(q.body)
	if err != nil {
		return a.sqlFail(q, err, true)
	}
	c, ok := m["cursor"].(string)
	if !ok {
		return a.sqlFail(q, sqlPayloadErr(), true)
	}
	if _, err := sqlDecodeCursor(c); err != nil {
		return a.sqlFail(q, err, true)
	}
	a.sqlStats().note(true, 200)
	q.w.Header().Set("Content-Type", osJSONContentType)
	q.w.WriteHeader(200)
	_, err = q.w.Write(sqlPretty(obsObj{{"succeeded", true}}))
	return err
}

// ---------------- settings ----------------

func (a *esAPI) osSQLSettings(q *esReq) error {
	m, err := q.bodyMap()
	if err != nil {
		return err
	}
	n := 0
	for _, k := range []string{"transient", "persistent"} {
		if s, ok := m[k].(map[string]any); ok {
			n += len(s)
		}
	}
	if n == 0 {
		return esErr(400, "action_request_validation_exception", "Validation Failed: 1: no settings to update;")
	}
	return a.putClusterSettings(q)
}
