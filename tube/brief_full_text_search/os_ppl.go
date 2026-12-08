package brief

import (
	"bytes"
	"compress/gzip"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The opensearch-sql plugin's PPL endpoint (OPENSEARCH_DASH_SPEC §6):
// POST /_plugins/_ppl and /_plugins/_ppl/_explain, which OSD's Discover
// (query_enhancements, PPL mode) and the Query Workbench call.
//
// Brief parses the query (os_ppl_parse.go), scans the source indices'
// documents and evaluates the commands in Go (os_ppl_exec.go,
// os_ppl_expr.go). Schemas, types, row order, number formatting, the
// response formats (jdbc, csv, raw, viz) and the error bodies are pinned
// against OpenSearch 3.10.1 (os_ppl_test.go, test_vectors/os_ppl/).
// OpenSearch 3.10.1 has no /_opendistro/_ppl route, so neither does Brief.

func init() { esRouteHooks = append(esRouteHooks, registerOSPPL) }

func registerOSPPL(a *esAPI) {
	a.route("POST", "/_plugins/_ppl", "format sanitize", osObsOnly(a.pplQuery))
	a.route("POST", "/_plugins/_ppl/_explain", "format", osObsOnly(a.pplExplain))
	a.route("GET", "/_plugins/_ppl/_grammar", "", osObsOnly(pplGrammar))
}

// os_ppl_grammar.json.gz is OpenSearch 3.10.1's answer to GET
// /_plugins/_ppl/_grammar: the PPL grammar's serialized ANTLR lexer and
// parser, its rule and token names, for OSD's PPL autocomplete. It
// describes the grammar Brief's parser follows.
//
//go:embed os_ppl_grammar.json.gz
var pplGrammarGz []byte

var pplGrammarJSON = sync.OnceValue(func() json.RawMessage {
	zr, err := gzip.NewReader(bytes.NewReader(pplGrammarGz))
	if err != nil {
		panic(err)
	}
	b, err := io.ReadAll(zr)
	if err != nil {
		panic(err)
	}
	return b
})

func pplGrammar(q *esReq) error { return q.ok(pplGrammarJSON()) }

// ---------------- errors ----------------

// pplError is one of the plugin's own error bodies (not OpenSearch's
// generic error shape).
type pplError struct {
	status     int
	syntax     bool   // SyntaxCheckException: reason "Invalid Query"
	plainType  string // another exception with reason "Invalid Query"
	typ        string
	reason     string
	details    string
	code       string
	suggestion string
	context    obsObj
	location   []string
}

func (e *pplError) Error() string { return e.typ + ": " + e.reason + e.details }

func pplSemantic(typ, reason string) *pplError {
	return &pplError{status: 400, typ: typ, reason: reason, details: reason, code: "UNKNOWN",
		context:  obsObj{{"stage", "analyzing"}, {"stage_description", "Parsing and validating the query"}},
		location: []string{"while preparing and validating the query plan"}}
}

func pplSemanticCheck(reason string) *pplError { return pplSemantic("SemanticCheckException", reason) }

func (e *pplError) body() obsObj {
	var o obsObj
	switch {
	case e.syntax:
		o = obsObj{{"reason", "Invalid Query"}, {"details", e.details}, {"type", "SyntaxCheckException"}}
	case e.plainType != "":
		o = obsObj{{"reason", "Invalid Query"}, {"details", e.details}, {"type", e.plainType}}
	case e.code == "FIELD_NOT_FOUND" || e.suggestion != "":
		o = obsObj{{"reason", e.reason}, {"code", e.code}}
		if e.suggestion != "" {
			o = append(o, obsKV{"suggestion", e.suggestion})
		}
		o = append(o, obsKV{"context", e.context}, obsKV{"details", e.details}, obsKV{"location", e.location}, obsKV{"type", e.typ})
	default:
		o = obsObj{{"context", e.context}, {"reason", e.reason}, {"details", e.details}, {"location", e.location},
			{"code", e.code}, {"type", e.typ}}
	}
	return obsObj{{"error", o}, {"status", e.status}}
}

// pplFail writes err: the plugin's errors in its own shape (pretty, as
// text/plain), others the usual way.
func (q *esReq) pplFail(err error) error {
	var pe *pplError
	if !errors.As(err, &pe) {
		return err
	}
	b, _ := json.Marshal(pe.body())
	var out bytes.Buffer
	json.Indent(&out, b, "", "  ")
	q.w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	q.w.WriteHeader(pe.status)
	_, werr := q.w.Write(out.Bytes())
	return werr
}

// ---------------- requests ----------------

type pplRequest struct {
	query     string
	fetchSize int
}

func (q *esReq) pplRequest() (*pplRequest, error) {
	var body map[string]any
	d := json.NewDecoder(bytes.NewReader(q.body))
	d.UseNumber()
	err := d.Decode(&body)
	var query string
	ok := false
	if err == nil {
		query, ok = body["query"].(string)
	}
	if !ok {
		e := esErr(400, "illegal_argument_exception", "Failed to parse request payload")
		e.Cause = esErr(400, "j_s_o_n_exception", `JSONObject["query"] not found.`)
		return nil, e
	}
	r := &pplRequest{query: query}
	if n, ok := body["fetch_size"].(json.Number); ok {
		v, _ := n.Int64()
		r.fetchSize = int(v)
	}
	return r, nil
}

// pplRun parses and evaluates a query.
func (a *esAPI) pplRun(q *esReq, src string) (t *pplTable, err error) {
	defer func() { // evaluation errors that fail the query
		if r := recover(); r != nil {
			pe, ok := r.(*pplError)
			if !ok {
				panic(r)
			}
			t, err = nil, pe
		}
	}()
	cmds, err := pplParse(src)
	if err != nil {
		return nil, err
	}
	return a.pplEval(q, cmds, src)
}

// pplEval evaluates parsed commands (a query, or a subsearch).
func (a *esAPI) pplEval(q *esReq, cmds []pplCmd, src string) (t *pplTable, err error) {
	// the plugin pushes a sort below a head on the index scan: head N |
	// sort sorts the documents, then takes N
	pushable := true
	for i := 1; i+1 < len(cmds); i++ {
		switch cmds[i].(type) {
		case *pplWhereCmd, *pplFieldsCmd:
			continue
		case *pplHeadCmd:
			if _, ok := cmds[i+1].(*pplSortCmd); ok && pushable {
				cmds[i], cmds[i+1] = cmds[i+1], cmds[i]
			}
		}
		pushable = false
	}
	switch c := cmds[0].(type) {
	case *pplSourceCmd:
		t, err = a.pplSource(q.ctx, c, src)
	case *pplDescribeCmd:
		t, err = a.pplDescribe(q, c, src)
	case *pplShowDSCmd:
		t = &pplTable{pplSchema: pplSchema{src: src, cols: []pplCol{{name: "DATASOURCE_NAME", typ: "string"}, {name: "CONNECTOR_TYPE", typ: "string"}}}}
	}
	if err != nil {
		return nil, err
	}
	for _, c := range cmds[1:] {
		if err := a.pplApply(q, t, c, src); err != nil {
			return nil, err
		}
	}
	if len(t.rows) > pplSizeLimit {
		t.rows = t.rows[:pplSizeLimit]
	}
	return t, nil
}

func (a *esAPI) pplDescribe(q *esReq, c *pplDescribeCmd, src string) (*pplTable, error) {
	st, err := a.state(q.ctx)
	if err != nil {
		return nil, err
	}
	names, err := st.resolve(c.index.name, resolveOpts{open: true, allowNoIndices: true})
	if err != nil || len(names) == 0 {
		reason := fmt.Sprintf("java.sql.SQLException: exception while executing query: no such index [%s]", c.index.name)
		return nil, &pplError{status: 500, typ: "RuntimeException", reason: reason, details: reason, code: "UNKNOWN",
			context:  obsObj{{"stage", "executing"}, {"stage_description", "Running the query"}},
			location: []string{"while running the query"}}
	}
	var maps []map[string]any
	for _, n := range names {
		maps = append(maps, st.defs[n].Mappings)
	}
	cols, _ := pplIndexSchemaX(maps, true)
	t := &pplTable{pplSchema: pplSchema{src: src}}
	for _, n := range []string{"TABLE_CAT:string", "TABLE_SCHEM:string", "TABLE_NAME:string", "COLUMN_NAME:string",
		"DATA_TYPE:int", "TYPE_NAME:string", "COLUMN_SIZE:int", "BUFFER_LENGTH:int", "DECIMAL_DIGITS:int",
		"NUM_PREC_RADIX:int", "NULLABLE:int", "REMARKS:string", "COLUMN_DEF:string", "SQL_DATA_TYPE:int",
		"SQL_DATETIME_SUB:int", "CHAR_OCTET_LENGTH:int", "ORDINAL_POSITION:int", "IS_NULLABLE:string",
		"SCOPE_CATALOG:string", "SCOPE_SCHEMA:string", "SCOPE_TABLE:string", "SOURCE_DATA_TYPE:smallint",
		"IS_AUTOINCREMENT:string", "IS_GENERATEDCOLUMN:string"} {
		name, typ, _ := strings.Cut(n, ":")
		t.cols = append(t.cols, pplCol{name: name, typ: typ})
	}
	pos := int64(0)
	for _, col := range cols {
		if col.meta {
			continue
		}
		t.rows = append(t.rows, []any{a.cfg.ClusterName, nil, c.index.name, col.name, nil, col.typ, nil, nil, nil,
			int64(10), int64(2), nil, nil, nil, nil, nil, pos, "", nil, nil, nil, nil, "NO", ""})
		pos++
	}
	return t, nil
}

func (a *esAPI) pplQuery(q *esReq) error {
	format := strings.ToLower(q.param("format"))
	if format == "" {
		format = "jdbc"
	}
	switch format {
	case "jdbc", "csv", "raw", "viz":
	default:
		return esErr(400, "illegal_argument_exception", "Failed to create executor due to unknown response format: %s", format)
	}
	req, err := q.pplRequest()
	if err != nil {
		return err
	}
	t, err := a.pplRun(q, req.query)
	if err != nil {
		return q.pplFail(err)
	}
	if req.fetchSize > 0 && len(t.rows) > req.fetchSize {
		t.rows = t.rows[:req.fetchSize]
	}
	vis := t.visible()
	var out []byte
	switch format {
	case "jdbc":
		out = pplJDBC(t, vis)
	case "csv":
		out = pplDelimited(t, vis, ",", q.boolParam("sanitize", true))
	case "raw":
		out = pplDelimited(t, vis, "|", false)
	case "viz":
		out = pplViz(t, vis)
	}
	q.w.Header().Set("Content-Type", osJSONContentType)
	q.w.WriteHeader(200)
	_, err = q.w.Write(out)
	return err
}

// ---------------- response formats ----------------

func pplWriteValue(b *bytes.Buffer, v any, typ string) {
	switch x := v.(type) {
	case nil:
		b.WriteString("null")
	case string:
		pplWriteString(b, x)
	case int64:
		b.WriteString(strconv.FormatInt(x, 10))
	case float64:
		if typ == "float" {
			b.WriteString(pplJavaFloat(x, 32))
		} else {
			b.WriteString(pplJavaFloat(x, 64))
		}
	case bool:
		b.WriteString(strconv.FormatBool(x))
	case time.Time:
		if !pplIsTime(typ) {
			typ = "timestamp"
		}
		pplWriteString(b, pplFmtTime(x, typ))
	case pplNumText:
		b.WriteString(string(x))
	case *pplStruct:
		b.WriteByte('{')
		for i, k := range x.keys {
			if i > 0 {
				b.WriteByte(',')
			}
			pplWriteString(b, k)
			b.WriteByte(':')
			pplWriteValue(b, x.vals[i], x.typs[i])
		}
		b.WriteByte('}')
	case []any:
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteByte(',')
			}
			pplWriteValue(b, e, typ)
		}
		b.WriteByte(']')
	default:
		j, _ := json.Marshal(x)
		b.Write(j)
	}
}

func pplWriteString(b *bytes.Buffer, s string) {
	enc := json.NewEncoder(b)
	enc.SetEscapeHTML(false)
	enc.Encode(s)
	b.Truncate(b.Len() - 1)
}

// pplJDBC is the default format, pretty-printed as the plugin does.
func pplJDBC(t *pplTable, vis []int) []byte {
	var b bytes.Buffer
	b.WriteString(`{"schema":[`)
	for k, i := range vis {
		if k > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"name":`)
		pplWriteString(&b, t.cols[i].name)
		b.WriteString(`,"type":`)
		pplWriteString(&b, t.cols[i].typ)
		b.WriteByte('}')
	}
	b.WriteString(`],"datarows":[`)
	for n, r := range t.rows {
		if n > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('[')
		for k, i := range vis {
			if k > 0 {
				b.WriteByte(',')
			}
			pplWriteValue(&b, r[i], t.cols[i].typ)
		}
		b.WriteByte(']')
	}
	fmt.Fprintf(&b, `],"total":%d,"size":%d}`, len(t.rows), len(t.rows))
	var out bytes.Buffer
	json.Indent(&out, b.Bytes(), "", "  ")
	return out.Bytes()
}

// pplDelimited is the csv (sanitized against formula injection) and raw
// formats.
func pplDelimited(t *pplTable, vis []int, sep string, sanitize bool) []byte {
	cell := func(s string) string {
		if sanitize && s != "" && strings.ContainsRune("=+-@", rune(s[0])) {
			s = "'" + s
		}
		if strings.Contains(s, sep) || strings.Contains(s, `"`) || strings.ContainsAny(s, "\n\r") {
			s = `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
		}
		return s
	}
	var lines []string
	var hdr []string
	for _, i := range vis {
		hdr = append(hdr, cell(t.cols[i].name))
	}
	lines = append(lines, strings.Join(hdr, sep))
	for _, r := range t.rows {
		var cs []string
		for _, i := range vis {
			if r[i] == nil {
				cs = append(cs, "")
				continue
			}
			cs = append(cs, cell(pplText(r[i], t.cols[i].typ)))
		}
		lines = append(lines, strings.Join(cs, sep))
	}
	return []byte(strings.Join(lines, "\n"))
}

// pplViz is the viz format: columns of values, OpenSearch type names.
func pplViz(t *pplTable, vis []int) []byte {
	var b bytes.Buffer
	b.WriteString(`{"data":{`)
	for k, i := range vis {
		if k > 0 {
			b.WriteByte(',')
		}
		pplWriteString(&b, t.cols[i].name)
		b.WriteString(":[")
		for n, r := range t.rows {
			if n > 0 {
				b.WriteByte(',')
			}
			pplWriteValue(&b, r[i], t.cols[i].typ)
		}
		b.WriteByte(']')
	}
	b.WriteString(`},"metadata":{"fields":[`)
	for k, i := range vis {
		if k > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"name":`)
		pplWriteString(&b, t.cols[i].name)
		b.WriteString(`,"type":`)
		pplWriteString(&b, pplVizType(t.cols[i]))
		b.WriteByte('}')
	}
	fmt.Fprintf(&b, `]},"size":%d,"status":200}`, len(t.rows))
	return b.Bytes()
}

// ---------------- explain ----------------

// pplExplain answers with a Calcite-shaped plan. Brief has no Calcite:
// the logical plan lists the commands as Calcite operators and the
// physical plan says the scan is evaluated by Brief.
func (a *esAPI) pplExplain(q *esReq) error {
	req, err := q.pplRequest()
	if err != nil {
		return err
	}
	cmds, err := pplParse(req.query)
	if err != nil {
		return q.pplFail(err)
	}
	if _, err := a.pplRun(q, req.query); err != nil {
		return q.pplFail(err)
	}
	var ops []string
	table := ""
	for _, c := range cmds {
		switch x := c.(type) {
		case *pplSourceCmd:
			var ns []string
			for _, n := range x.indices {
				ns = append(ns, n.name)
			}
			table = strings.Join(ns, ",")
			if x.search != "" {
				ops = append(ops, fmt.Sprintf("LogicalFilter(condition=[query_string(MAP('query', '%s'))])", x.search))
			}
		case *pplDescribeCmd:
			table = x.index.name
		case *pplWhereCmd:
			ops = append(ops, "LogicalFilter(condition=[...])")
		case *pplFieldsCmd:
			ops = append(ops, "LogicalProject(...)")
		case *pplStatsCmd:
			ops = append(ops, "LogicalAggregate(...)")
		case *pplSortCmd:
			ops = append(ops, "LogicalSort(...)")
		case *pplHeadCmd:
			ops = append(ops, fmt.Sprintf("LogicalSort(offset=[%d], fetch=[%d])", x.from, x.n))
		default:
			ops = append(ops, "LogicalProject(...)")
		}
	}
	lines := []string{"LogicalSystemLimit(fetch=[10000], type=[QUERY_SIZE_LIMIT])"}
	for i := len(ops) - 1; i >= 0; i-- {
		lines = append(lines, ops[i])
	}
	lines = append(lines, fmt.Sprintf("CalciteLogicalIndexScan(table=[[OpenSearch, %s]])", table))
	var logical strings.Builder
	for i, l := range lines {
		logical.WriteString(strings.Repeat("  ", i) + l + "\n")
	}
	physical := fmt.Sprintf("BriefEnumerableIndexScan(table=[[OpenSearch, %s]], evaluation=[brief ppl])\n", table)
	body, _ := json.Marshal(obsObj{{"calcite", obsObj{{"logical", logical.String()}, {"physical", physical}}}})
	var out bytes.Buffer
	json.Indent(&out, body, "", "  ")
	q.w.Header().Set("Content-Type", osJSONContentType)
	q.w.WriteHeader(http.StatusOK)
	_, err = q.w.Write(out.Bytes())
	return err
}

// pplApply applies a command; lookup, join and append read another
// source first.
func (a *esAPI) pplApply(q *esReq, t *pplTable, c pplCmd, src string) error {
	switch c := c.(type) {
	case *pplLookupCmd:
		rt, err := a.pplSource(q.ctx, &pplSourceCmd{indices: []pplName{c.index}}, src)
		if err != nil {
			return err
		}
		return t.lookupWith(c, rt)
	case *pplJoinCmd:
		var rt *pplTable
		var err error
		if c.sub != nil {
			rt, err = a.pplEval(q, c.sub, src)
		} else {
			rt, err = a.pplSource(q.ctx, &pplSourceCmd{indices: c.index}, src)
		}
		if err != nil {
			return err
		}
		return t.joinWith(c, rt)
	case *pplAppendCmd:
		rt, err := a.pplEval(q, c.sub, src)
		if err != nil {
			return err
		}
		t.appendWith(rt)
		return nil
	case *pplAppendcolCmd:
		rt := t.copyTable()
		for _, sc := range c.sub {
			if err := a.pplApply(q, rt, sc, src); err != nil {
				return err
			}
		}
		t.appendcolWith(rt)
		return nil
	case *pplAppendpipeCmd:
		rt := t.copyTable()
		for _, sc := range c.sub {
			if err := a.pplApply(q, rt, sc, src); err != nil {
				return err
			}
		}
		t.appendWith(rt)
		return nil
	}
	return t.apply(c)
}
