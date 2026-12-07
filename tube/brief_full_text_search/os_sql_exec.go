package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The SQL plugin's executor (OPENSEARCH_DASH_SPEC §6). Like the plugin's
// v2 engine it splits WHERE into the query DSL it would push down to the
// index (term, range, exists, wildcard, bool, the relevance queries) and
// the rest it would run as a script; Brief evaluates the pushed part with
// its own DSL evaluator (es_query.go), so mapping semantics (a term on a
// text field matches analysed tokens, LIKE on a keyword is a
// case-insensitive wildcard) are OpenSearch's. Rows come in document order
// (the plugin scans with a point in time sorted by _doc), sorting and
// aggregation read doc values (keyword sub-fields of text fields, float
// precision of float fields), and projections read _source.

// sqlSizeLimit is plugins.query.size_limit.
const sqlSizeLimit = 10000

// ---------------- the table ----------------

type sqlField struct {
	path    string
	typ     string // SQL type
	fm      map[string]any
	src     string // _source path (an alias's target)
	dv      string // doc-values path: the keyword sub-field of a text field
	kids    []string
	mapType string
	meta    bool
}

type sqlTable struct {
	name   string // as written in FROM
	alias  string
	names  []string
	fields map[string]*sqlField
	top    []string // SELECT * order
	desc   []string // DESCRIBE order
	maps   map[string]map[string]any
}

func sqlIndexNotFound(name string) *sqlError {
	return &sqlError{status: 404, reason: "Error occurred in OpenSearch engine: no such index [" + name + "]",
		details: "[" + name + "] IndexNotFoundException[no such index [" + name + "]]\nFor more details, please send request for Json format to see the raw response from OpenSearch engine.",
		typ:     "IndexNotFoundException"}
}

func (a *esAPI) sqlLoadTable(ctx context.Context, st *esState, name string) (*sqlTable, error) {
	names, err := st.resolve(name, resolveOpts{open: true, allowNoIndices: true})
	if err != nil {
		var ee *esError
		if e, ok := err.(*esError); ok {
			ee = e
		}
		if ee != nil && ee.Type == "index_not_found_exception" {
			missing, _ := ee.Extra["index"].(string)
			if missing == "" {
				missing = name
			}
			return nil, sqlIndexNotFound(missing)
		}
		return nil, err
	}
	t := &sqlTable{name: name, names: names, fields: map[string]*sqlField{}, maps: map[string]map[string]any{}}
	var top []string
	for _, ix := range names {
		m := st.defs[ix].Mappings
		t.maps[ix] = m
		props, _ := m["properties"].(map[string]any)
		for _, k := range sortedKeysS(props) {
			if t.fields[k] != nil {
				continue
			}
			if t.addField(props, k, k) {
				top = append(top, k)
			}
		}
	}
	t.top = javaHashOrderSorted(top)
	for _, k := range t.top {
		t.desc = append(t.desc, t.descOrder(k)...)
	}
	return t, nil
}

// addField adds a mapped field (and its object children) to the type env.
func (t *sqlTable) addField(props map[string]any, name, path string) bool {
	fm, _ := props[name].(map[string]any)
	if fm == nil {
		return false
	}
	mt, _ := fm["type"].(string)
	src := path
	target := fm
	if mt == "alias" {
		p, _ := fm["path"].(string)
		tfm := t.lookupMapping(p)
		if tfm == nil {
			return false
		}
		target, src = tfm, p
	}
	typ := sqlMapType(target)
	if typ == "" {
		return false
	}
	f := &sqlField{path: path, typ: typ, fm: target, src: src, dv: src, mapType: sqlDescribeType(target)}
	if typ == "TEXT" {
		f.dv = ""
		if subs, ok := target["fields"].(map[string]any); ok {
			for _, sn := range sortedKeysS(subs) {
				if sm, _ := subs[sn].(map[string]any); sm != nil && sm["type"] == "keyword" {
					f.dv = src + "." + sn
					break
				}
			}
		}
	}
	t.fields[path] = f
	if sub, ok := target["properties"].(map[string]any); ok {
		for _, k := range sortedKeysS(sub) {
			if t.addField(sub, k, path+"."+k) {
				f.kids = append(f.kids, k)
			}
		}
	}
	return true
}

func (t *sqlTable) lookupMapping(path string) map[string]any {
	for _, m := range t.maps {
		props, _ := m["properties"].(map[string]any)
		parts := strings.Split(path, ".")
		var fm map[string]any
		for i, p := range parts {
			fm, _ = props[p].(map[string]any)
			if fm == nil {
				break
			}
			if i < len(parts)-1 {
				props, _ = fm["properties"].(map[string]any)
			}
		}
		if fm != nil {
			return fm
		}
	}
	return nil
}

func (t *sqlTable) descOrder(path string) []string {
	out := []string{path}
	for _, k := range t.fields[path].kids {
		out = append(out, t.descOrder(path+"."+k)...)
	}
	return out
}

var sqlMetaFields = map[string]string{"_id": "STRING", "_index": "STRING", "_score": "FLOAT", "_maxscore": "FLOAT", "_sort": "LONG", "_routing": "STRING"}

// ---------------- values from _source ----------------

func sqlRawAt(src any, path string) any {
	m, ok := src.(map[string]any)
	if !ok {
		if arr, ok := src.([]any); ok {
			var out []any
			for _, e := range arr {
				if v := sqlRawAt(e, path); v != nil {
					if va, ok := v.([]any); ok {
						out = append(out, va...)
					} else {
						out = append(out, v)
					}
				}
			}
			if len(out) == 0 {
				return nil
			}
			return out
		}
		return nil
	}
	if v, ok := m[path]; ok {
		return v
	}
	for i := 0; i < len(path); i++ {
		if path[i] == '.' {
			if v, ok := m[path[:i]]; ok {
				if r := sqlRawAt(v, path[i+1:]); r != nil {
					return r
				}
			}
		}
	}
	return nil
}

// sqlPlain converts an unmapped JSON value.
func sqlPlain(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := strconv.ParseInt(string(x), 10, 64); err == nil {
			return i
		}
		f, _ := x.Float64()
		return f
	case map[string]any:
		keys := javaHashOrderSorted(sortedKeysS(x))
		t := &sqlTuple{keys: keys}
		for _, k := range keys {
			t.vals = append(t.vals, sqlPlain(x[k]))
		}
		return t
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = sqlPlain(e)
		}
		return out
	}
	return v
}

func (t *sqlTable) value(f *sqlField, src map[string]any) any {
	return t.conv(f, sqlRawAt(src, f.src))
}

func (t *sqlTable) conv(f *sqlField, raw any) any {
	if raw == nil {
		return nil
	}
	if arr, ok := raw.([]any); ok && f.typ != "ARRAY" && f.typ != "GEO_POINT" {
		if len(arr) == 0 {
			return nil
		}
		out := make([]any, 0, len(arr))
		for _, e := range arr {
			out = append(out, t.conv(f, e))
		}
		return out
	}
	switch f.typ {
	case "STRUCT":
		m, ok := raw.(map[string]any)
		if !ok {
			return sqlPlain(raw)
		}
		return t.tuple(f.path, m)
	case "ARRAY":
		var elems []any
		switch x := raw.(type) {
		case []any:
			elems = x
		default:
			elems = []any{x}
		}
		out := make([]any, 0, len(elems))
		for _, e := range elems {
			if m, ok := e.(map[string]any); ok {
				out = append(out, t.tuple(f.path, m))
			} else {
				out = append(out, sqlPlain(e))
			}
		}
		return out
	case "GEO_POINT":
		lat, lon, ok := sqlGeo(raw)
		if !ok {
			return nil
		}
		return &sqlTuple{keys: []string{"lat", "lon"}, vals: []any{lat, lon}}
	case "BYTE", "SHORT", "INTEGER":
		f, ok := sqlRawNum(raw)
		if !ok {
			return nil
		}
		return int64(javaD2I(f))
	case "LONG":
		if n, ok := raw.(json.Number); ok {
			if i, err := strconv.ParseInt(string(n), 10, 64); err == nil {
				return i
			}
		}
		if s, ok := raw.(string); ok {
			if i, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil {
				return i
			}
		}
		f, ok := sqlRawNum(raw)
		if !ok {
			return nil
		}
		return javaD2L(f)
	case "FLOAT":
		f, ok := sqlRawNum(raw)
		if !ok {
			return nil
		}
		return float32(f)
	case "DOUBLE":
		f, ok := sqlRawNum(raw)
		if !ok {
			return nil
		}
		return f
	case "BOOLEAN":
		switch x := raw.(type) {
		case bool:
			return x
		case string:
			return x == "true"
		}
		return nil
	case "TIMESTAMP", "DATE", "TIME":
		format, _ := f.fm["format"].(string)
		tm, ok := sqlParseSourceDate(raw, format)
		if !ok {
			return nil
		}
		return sqlTime{t: tm, kind: f.typ}
	case "STRING", "TEXT", "IP", "BINARY":
		switch x := raw.(type) {
		case string:
			return x
		case json.Number:
			return string(x)
		case bool:
			return strconv.FormatBool(x)
		case map[string]any:
			return sqlPlain(x)
		}
		return sqlString(sqlPlain(raw))
	}
	return sqlPlain(raw)
}

func (t *sqlTable) tuple(path string, m map[string]any) *sqlTuple {
	keys := javaHashOrderSorted(sortedKeysS(m))
	tp := &sqlTuple{keys: keys}
	for _, k := range keys {
		if cf := t.fields[path+"."+k]; cf != nil {
			tp.vals = append(tp.vals, t.conv(cf, m[k]))
		} else {
			tp.vals = append(tp.vals, sqlPlain(m[k]))
		}
	}
	return tp
}

func sqlRawNum(raw any) (float64, bool) {
	switch x := raw.(type) {
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case float64:
		return x, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	}
	return 0, false
}

func sqlGeo(raw any) (float64, float64, bool) {
	switch x := raw.(type) {
	case map[string]any:
		lat, ok1 := sqlRawNum(x["lat"])
		lon, ok2 := sqlRawNum(x["lon"])
		return lat, lon, ok1 && ok2
	case string:
		parts := strings.Split(x, ",")
		if len(parts) == 2 {
			lat, e1 := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
			lon, e2 := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
			return lat, lon, e1 == nil && e2 == nil
		}
	case []any:
		if len(x) == 2 {
			lon, ok1 := sqlRawNum(x[0])
			lat, ok2 := sqlRawNum(x[1])
			return lat, lon, ok1 && ok2
		}
	}
	return 0, 0, false
}

var sqlDateLayouts = []string{
	time.RFC3339Nano, "2006-01-02T15:04:05.999999999", "2006-01-02T15:04:05.999999999Z0700",
	"2006-01-02 15:04:05.999999999", "2006-01-02T15:04", "2006-01-02", "2006-01", "2006", "15:04:05.999999999",
}

func sqlParseSourceDate(raw any, format string) (time.Time, bool) {
	switch x := raw.(type) {
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			return time.Time{}, false
		}
		if strings.Contains(format, "epoch_second") && !strings.Contains(format, "epoch_millis") {
			return time.Unix(0, int64(f*1e9)).UTC(), true
		}
		return time.UnixMilli(int64(f)).UTC(), true
	case string:
		for _, l := range sqlDateLayouts {
			if tm, err := time.Parse(l, x); err == nil {
				return tm.UTC(), true
			}
		}
		if ms, ok := toEpochMillis(x, format); ok {
			return time.UnixMilli(ms).UTC(), true
		}
	}
	return time.Time{}, false
}

// sqlParseLiteralTime parses a string the way the plugin casts a string
// to TIMESTAMP/DATE/TIME.
func sqlParseLiteralTime(s string) (time.Time, bool) {
	for _, l := range []string{"2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05", "2006-01-02", time.RFC3339Nano, "2006-01-02T15:04:05.999999999", "15:04:05.999999999"} {
		if tm, err := time.Parse(l, strings.TrimSpace(s)); err == nil {
			return tm.UTC(), true
		}
	}
	return time.Time{}, false
}

// ---------------- doc values ----------------

// sqlDocNum is a numeric doc value at the precision the field stores.
func sqlDocNum(f *sqlField, v float64) float64 {
	switch mt, _ := f.fm["type"].(string); mt {
	case "float":
		return float64(float32(v))
	case "half_float":
		return float64(sqlHalf(float32(v)))
	case "scaled_float":
		sf, _ := sqlRawNum(f.fm["scaling_factor"])
		if sf > 0 {
			return math.Round(v*sf) / sf
		}
	}
	return v
}

// sqlHalf rounds a float32 to IEEE half precision.
func sqlHalf(f float32) float32 {
	if f == 0 || math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
		return f
	}
	b := math.Float32bits(f)
	// keep 10 mantissa bits, round half to even
	const drop = 13
	rem := b & (1<<drop - 1)
	b &^= 1<<drop - 1
	half := uint32(1 << (drop - 1))
	if rem > half || (rem == half && b&(1<<drop) != 0) {
		b += 1 << drop
	}
	return math.Float32frombits(b)
}

// sqlDocValue turns a doc value into the field type's value.
func sqlDocValue(f *sqlField, v any) any {
	switch f.typ {
	case "BYTE", "SHORT", "INTEGER", "LONG":
		x, _ := v.(float64)
		if f.typ == "LONG" {
			return javaD2L(x)
		}
		return int64(javaD2I(x))
	case "FLOAT":
		x, _ := v.(float64)
		return float32(x)
	case "DOUBLE":
		x, _ := v.(float64)
		return sqlDocNum(f, x)
	case "TIMESTAMP", "DATE", "TIME":
		x, _ := v.(float64)
		return sqlTime{t: time.UnixMilli(int64(x)).UTC(), kind: f.typ}
	case "BOOLEAN":
		b, _ := v.(bool)
		return b
	}
	return v
}

// ---------------- bound expressions ----------------

type sqlRow struct {
	ix    *sqlIx
	doc   *esDoc
	group map[string]any
	aggs  map[string]any
}

type sqlBound struct {
	typ   string
	text  string
	field *sqlField // a plain column
	lit   *sqlLit
	eval  func(r *sqlRow) (any, error)
	rel   bool // a relevance function: only valid as a filter
	gexpr bool // a GROUP BY expression (not a plain column)
	src   sqlExpr
}

type sqlAgg struct {
	key      string
	text     string
	fn       string
	distinct bool
	star     bool
	arg      *sqlBound
	typ      string
}

type sqlBinder struct {
	q       string
	t       *sqlTable
	aggMode bool
	groups  map[string]*sqlBound // normalized text -> group expression
	aggs    map[string]*sqlAgg
	aggList []*sqlAgg
	aliases map[string]sqlExpr // select aliases (HAVING, ORDER BY, GROUP BY)
}

func sqlNorm(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		if r != ' ' && r != '\t' && r != '\n' && r != '`' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func sqlEvalErr(format string, args ...any) *sqlError {
	return &sqlError{status: 400, typ: "ExpressionEvaluationException", details: fmt.Sprintf(format, args...)}
}

func constEval(v any) func(*sqlRow) (any, error) {
	return func(*sqlRow) (any, error) { return v, nil }
}

var sqlAggNames = map[string]bool{"count": true, "sum": true, "avg": true, "min": true, "max": true}

func (b *sqlBinder) bind(e sqlExpr) (*sqlBound, error) {
	text := sqlText(b.q, e)
	if b.aggMode && b.groups != nil {
		if g := b.groups[sqlNorm(text)]; g != nil {
			key := sqlNorm(text)
			return &sqlBound{typ: g.typ, text: text, field: g.field, gexpr: g.field == nil, src: e, eval: func(r *sqlRow) (any, error) {
				return r.group[key], nil
			}}, nil
		}
	}
	switch x := e.(type) {
	case *sqlLit:
		return &sqlBound{typ: x.typ, text: text, lit: x, eval: constEval(x.v), src: e}, nil
	case *sqlCol:
		return b.bindCol(x, text)
	case *sqlFunc:
		name := strings.ToLower(x.name)
		if sqlAggNames[name] {
			return b.bindAgg(x, name, text)
		}
		if sqlRelevance[name] {
			if err := b.checkRelevance(x, name); err != nil {
				return nil, err
			}
			return &sqlBound{typ: "BOOLEAN", text: text, rel: true, src: e, eval: func(*sqlRow) (any, error) {
				return nil, &sqlError{status: 400, typ: "SemanticCheckException", details: "relevance function " + x.name + " can only be used in a WHERE clause"}
			}}, nil
		}
		args := make([]*sqlBound, len(x.args))
		for i, a := range x.args {
			ab, err := b.bind(a)
			if err != nil {
				return nil, err
			}
			args[i] = ab
		}
		bd, err := sqlBindFunc(x.name, name, args)
		if err != nil {
			return nil, err
		}
		bd.text, bd.src = text, e
		return bd, nil
	case *sqlBin:
		l, err := b.bind(x.l)
		if err != nil {
			return nil, err
		}
		r, err := b.bind(x.r)
		if err != nil {
			return nil, err
		}
		var bd *sqlBound
		switch x.op {
		case "AND", "OR":
			bd, err = sqlBindLogic(x.op, l, r)
		case "+", "-", "*", "/", "%":
			bd, err = sqlBindArith(x.op, l, r)
		default:
			bd, err = sqlBindCmp(x.op, l, r)
		}
		if err != nil {
			return nil, err
		}
		bd.text, bd.src = text, e
		return bd, nil
	case *sqlNot:
		in, err := b.bind(x.x)
		if err != nil {
			return nil, err
		}
		if in.typ != "BOOLEAN" && in.typ != "UNDEFINED" {
			return nil, sqlEvalErr("not function expected {[BOOLEAN]}, but got [%s]", sqlErrTypeName(in.typ))
		}
		return &sqlBound{typ: "BOOLEAN", text: text, src: e, eval: func(r *sqlRow) (any, error) {
			v, err := in.eval(r)
			if v == nil || err != nil {
				return nil, err
			}
			return !v.(bool), nil
		}}, nil
	case *sqlNeg:
		in, err := b.bind(x.x)
		if err != nil {
			return nil, err
		}
		zero := &sqlBound{typ: "INTEGER", eval: constEval(int64(0))}
		bd, err := sqlBindArith("-", zero, in)
		if err != nil {
			return nil, err
		}
		bd.text, bd.src = text, e
		return bd, nil
	case *sqlIsNull:
		in, err := b.bind(x.x)
		if err != nil {
			return nil, err
		}
		return &sqlBound{typ: "BOOLEAN", text: text, src: e, eval: func(r *sqlRow) (any, error) {
			v, err := in.eval(r)
			if err != nil {
				return nil, err
			}
			return (v == nil) != x.not, nil
		}}, nil
	case *sqlIn:
		in, err := b.bind(x.x)
		if err != nil {
			return nil, err
		}
		var list []*sqlBound
		for _, le := range x.list {
			lb, err := b.bind(le)
			if err != nil {
				return nil, err
			}
			if _, err := sqlBindCmp("=", in, lb); err != nil {
				return nil, err
			}
			list = append(list, lb)
		}
		return &sqlBound{typ: "BOOLEAN", text: text, src: e, eval: func(r *sqlRow) (any, error) {
			v, err := in.eval(r)
			if v == nil || err != nil {
				return nil, err
			}
			for _, lb := range list {
				w, err := lb.eval(r)
				if err != nil {
					return nil, err
				}
				if w != nil && sqlEqual(v, w) {
					return !x.not, nil
				}
			}
			return x.not, nil
		}}, nil
	case *sqlBetween:
		in, err := b.bind(x.x)
		if err != nil {
			return nil, err
		}
		lo, err := b.bind(x.lo)
		if err != nil {
			return nil, err
		}
		hi, err := b.bind(x.hi)
		if err != nil {
			return nil, err
		}
		ge, err := sqlBindCmp(">=", in, lo)
		if err != nil {
			return nil, err
		}
		le, err := sqlBindCmp("<=", in, hi)
		if err != nil {
			return nil, err
		}
		and, _ := sqlBindLogic("AND", ge, le)
		bd := and
		if x.not {
			bd = &sqlBound{typ: "BOOLEAN", eval: func(r *sqlRow) (any, error) {
				v, err := and.eval(r)
				if v == nil || err != nil {
					return nil, err
				}
				return !v.(bool), nil
			}}
		}
		bd.text, bd.src = text, e
		return bd, nil
	case *sqlLike:
		in, err := b.bind(x.x)
		if err != nil {
			return nil, err
		}
		pat, err := b.bind(x.pat)
		if err != nil {
			return nil, err
		}
		if !sqlIsStr(in.typ) && in.typ != "UNDEFINED" || !sqlIsStr(pat.typ) && pat.typ != "UNDEFINED" {
			return nil, sqlEvalErr("like function expected {[STRING,STRING]}, but got [%s,%s]", sqlErrTypeName(in.typ), sqlErrTypeName(pat.typ))
		}
		return &sqlBound{typ: "BOOLEAN", text: text, src: e, eval: func(r *sqlRow) (any, error) {
			v, err := in.eval(r)
			if v == nil || err != nil {
				return nil, err
			}
			p, err := pat.eval(r)
			if p == nil || err != nil {
				return nil, err
			}
			return sqlLikeMatch(sqlString(v), sqlString(p)) != x.not, nil
		}}, nil
	case *sqlCase:
		return b.bindCase(x, text)
	case *sqlCastE:
		in, err := b.bind(x.x)
		if err != nil {
			return nil, err
		}
		bd, err := sqlBindCast(in, x.to)
		if err != nil {
			return nil, err
		}
		bd.text, bd.src = text, e
		return bd, nil
	case *sqlStar:
		return nil, sqlSemantic("* is not allowed here")
	case *sqlArray:
		return &sqlBound{typ: "ARRAY", text: text, src: e, eval: constEval(nil)}, nil
	}
	return nil, sqlSemantic("unsupported expression %s", text)
}

func (b *sqlBinder) bindCol(x *sqlCol, text string) (*sqlBound, error) {
	parts := x.parts
	if len(parts) > 1 && b.t != nil && (parts[0] == b.t.alias || parts[0] == b.t.name) {
		parts = parts[1:]
		text = strings.Join(parts, ".")
	}
	path := strings.Join(parts, ".")
	if len(parts) == 1 && b.aliases != nil {
		if ae, ok := b.aliases[path]; ok && b.t != nil && b.t.fields[path] == nil {
			bd, err := b.bind(ae)
			if err != nil {
				return nil, err
			}
			return bd, nil
		}
	}
	if b.t != nil {
		if mt, ok := sqlMetaFields[path]; ok {
			return &sqlBound{typ: mt, text: text, src: x, eval: func(r *sqlRow) (any, error) {
				if r.doc == nil {
					return nil, nil
				}
				switch path {
				case "_id":
					return r.doc.rec.ID, nil
				case "_index":
					return r.doc.index, nil
				}
				return nil, nil
			}}, nil
		}
		if f := b.t.fields[path]; f != nil {
			if b.aggMode {
				// a column outside GROUP BY reads null in a group row
				return &sqlBound{typ: f.typ, text: text, field: f, src: x, eval: constEval(nil)}, nil
			}
			t := b.t
			return &sqlBound{typ: f.typ, text: text, field: f, src: x, eval: func(r *sqlRow) (any, error) {
				if r.doc == nil {
					return nil, nil
				}
				return t.value(f, r.doc.src), nil
			}}, nil
		}
	}
	return nil, sqlSemantic("can't resolve Symbol(namespace=FIELD_NAME, name=%s) in type env", strings.Join(x.parts, "."))
}

func (b *sqlBinder) bindAgg(x *sqlFunc, name, text string) (*sqlBound, error) {
	key := sqlNorm(text)
	if a := b.aggs[key]; a != nil {
		return &sqlBound{typ: a.typ, text: text, src: x, eval: func(r *sqlRow) (any, error) { return r.aggs[key], nil }}, nil
	}
	a := &sqlAgg{key: key, text: text, fn: name, distinct: x.distinct, star: x.star}
	if !x.star {
		if len(x.args) != 1 {
			return nil, sqlEvalErr("%s function expected 1 argument, but got %d", name, len(x.args))
		}
		inner := &sqlBinder{q: b.q, t: b.t}
		arg, err := inner.bind(x.args[0])
		if err != nil {
			return nil, err
		}
		a.arg = arg
	}
	switch name {
	case "count":
		a.typ = "LONG"
	case "avg":
		if !sqlIsNum(a.arg.typ) {
			return nil, sqlEvalErr("avg function expected {[INTEGER],[LONG],[FLOAT],[DOUBLE]}, but got [%s]", sqlErrTypeName(a.arg.typ))
		}
		a.typ = "DOUBLE"
	case "sum":
		switch a.arg.typ {
		case "BYTE", "SHORT", "INTEGER":
			a.typ = "INTEGER"
		case "LONG", "FLOAT", "DOUBLE":
			a.typ = a.arg.typ
		default:
			return nil, sqlEvalErr("sum function expected {[INTEGER],[LONG],[FLOAT],[DOUBLE]}, but got [%s]", sqlErrTypeName(a.arg.typ))
		}
	case "min", "max":
		a.typ = a.arg.typ
		if a.typ == "TEXT" {
			a.typ = "STRING"
		}
	}
	if b.aggs == nil {
		b.aggs = map[string]*sqlAgg{}
	}
	b.aggs[key] = a
	b.aggList = append(b.aggList, a)
	return &sqlBound{typ: a.typ, text: text, src: x, eval: func(r *sqlRow) (any, error) { return r.aggs[key], nil }}, nil
}

func (b *sqlBinder) bindCase(x *sqlCase, text string) (*sqlBound, error) {
	var op *sqlBound
	var err error
	if x.operand != nil {
		if op, err = b.bind(x.operand); err != nil {
			return nil, err
		}
	}
	type wt struct{ w, t *sqlBound }
	var whens []wt
	typ := ""
	for _, w := range x.whens {
		wb, err := b.bind(w[0])
		if err != nil {
			return nil, err
		}
		tb, err := b.bind(w[1])
		if err != nil {
			return nil, err
		}
		if typ == "" || typ == "UNDEFINED" {
			typ = tb.typ
		}
		whens = append(whens, wt{wb, tb})
	}
	var els *sqlBound
	if x.els != nil {
		if els, err = b.bind(x.els); err != nil {
			return nil, err
		}
		if typ == "UNDEFINED" {
			typ = els.typ
		}
	}
	if typ == "TEXT" {
		typ = "STRING"
	}
	return &sqlBound{typ: typ, text: text, src: x, eval: func(r *sqlRow) (any, error) {
		var ov any
		if op != nil {
			v, err := op.eval(r)
			if err != nil {
				return nil, err
			}
			ov = v
		}
		for _, w := range whens {
			v, err := w.w.eval(r)
			if err != nil {
				return nil, err
			}
			hit := false
			if op != nil {
				hit = ov != nil && v != nil && sqlEqual(ov, v)
			} else {
				hit = v == true
			}
			if hit {
				return w.t.eval(r)
			}
		}
		if els != nil {
			return els.eval(r)
		}
		return nil, nil
	}}, nil
}

// ---------------- operators ----------------

func sqlEqual(a, b any) bool { return sqlCmpValues(a, b) == 0 }

// sqlCmpValues compares values, casting a string to a temporal one.
func sqlCmpValues(a, b any) int {
	if ta, ok := a.(sqlTime); ok {
		if s, ok := b.(string); ok {
			if tb, ok := sqlParseLiteralTime(s); ok {
				return ta.t.Compare(tb)
			}
		}
	}
	if tb, ok := b.(sqlTime); ok {
		if s, ok := a.(string); ok {
			if ta, ok := sqlParseLiteralTime(s); ok {
				return ta.Compare(tb.t)
			}
		}
	}
	return sqlCompare(a, b)
}

const sqlCmpSigs = "{[BYTE,BYTE],[SHORT,SHORT],[INTEGER,INTEGER],[LONG,LONG],[FLOAT,FLOAT],[DOUBLE,DOUBLE],[STRING,STRING],[BOOLEAN,BOOLEAN],[DATE,DATE],[TIME,TIME],[TIMESTAMP,TIMESTAMP],[INTERVAL,INTERVAL],[IP,IP],[GEO_POINT,GEO_POINT],[BINARY,BINARY],[STRUCT,STRUCT],[ARRAY,ARRAY]}"

func sqlComparable(a, b string) bool {
	switch {
	case a == "UNDEFINED" || b == "UNDEFINED":
		return true
	case sqlIsNum(a) && sqlIsNum(b):
		return true
	case sqlIsStr(a) && sqlIsStr(b):
		return true
	case sqlIsTime(a) && (sqlIsTime(b) || sqlIsStr(b)), sqlIsTime(b) && sqlIsStr(a):
		return true
	case a == "IP" && sqlIsStr(b), b == "IP" && sqlIsStr(a):
		return true
	}
	return a == b
}

func sqlBindCmp(op string, l, r *sqlBound) (*sqlBound, error) {
	if !sqlComparable(l.typ, r.typ) {
		return nil, sqlEvalErr("%s function expected %s, but got [%s,%s]", op, sqlCmpSigs, sqlErrTypeName(l.typ), sqlErrTypeName(r.typ))
	}
	return &sqlBound{typ: "BOOLEAN", eval: func(row *sqlRow) (any, error) {
		a, err := l.eval(row)
		if a == nil || err != nil {
			return nil, err
		}
		b, err := r.eval(row)
		if b == nil || err != nil {
			return nil, err
		}
		c := sqlCmpValues(a, b)
		switch op {
		case "=":
			return c == 0, nil
		case "!=":
			return c != 0, nil
		case "<":
			return c < 0, nil
		case "<=":
			return c <= 0, nil
		case ">":
			return c > 0, nil
		}
		return c >= 0, nil
	}}, nil
}

func sqlBindLogic(op string, l, r *sqlBound) (*sqlBound, error) {
	for _, x := range []*sqlBound{l, r} {
		if x.typ != "BOOLEAN" && x.typ != "UNDEFINED" {
			return nil, sqlEvalErr("%s function expected {[BOOLEAN,BOOLEAN]}, but got [%s,%s]", strings.ToLower(op), sqlErrTypeName(l.typ), sqlErrTypeName(r.typ))
		}
	}
	and := op == "AND"
	return &sqlBound{typ: "BOOLEAN", eval: func(row *sqlRow) (any, error) {
		a, err := l.eval(row)
		if err != nil {
			return nil, err
		}
		if a != nil && a.(bool) != and {
			return !and, nil
		}
		b, err := r.eval(row)
		if err != nil {
			return nil, err
		}
		if b != nil && b.(bool) != and {
			return !and, nil
		}
		if a == nil || b == nil {
			return nil, nil
		}
		return and, nil
	}}, nil
}

const sqlArithSigs = "{[BYTE,BYTE],[SHORT,SHORT],[INTEGER,INTEGER],[LONG,LONG],[FLOAT,FLOAT],[DOUBLE,DOUBLE]}"

func sqlBindArith(op string, l, r *sqlBound) (*sqlBound, error) {
	lt, rt := l.typ, r.typ
	if lt == "UNDEFINED" {
		lt = rt
	}
	if rt == "UNDEFINED" {
		rt = lt
	}
	if !sqlIsNum(lt) || !sqlIsNum(rt) {
		return nil, sqlEvalErr("%s function expected %s, but got [%s,%s]", op, sqlArithSigs, sqlErrTypeName(l.typ), sqlErrTypeName(r.typ))
	}
	typ := sqlWider(lt, rt)
	return &sqlBound{typ: typ, eval: func(row *sqlRow) (any, error) {
		a, err := l.eval(row)
		if a == nil || err != nil {
			return nil, err
		}
		b, err := r.eval(row)
		if b == nil || err != nil {
			return nil, err
		}
		return sqlArith(op, typ, a, b)
	}}, nil
}

func sqlOverflow(typ string) *sqlError {
	w := "integer"
	if typ == "LONG" {
		w = "long"
	}
	return &sqlError{status: 500, typ: "ArithmeticException", details: w + " overflow"}
}

func sqlArith(op, typ string, a, b any) (any, error) {
	if sqlIsIntish(typ) {
		x, y := sqlAsInt(a), sqlAsInt(b)
		var z int64
		switch op {
		case "+":
			z = x + y
			if typ == "LONG" && ((x > 0 && y > 0 && z < 0) || (x < 0 && y < 0 && z >= 0)) {
				return nil, sqlOverflow(typ)
			}
		case "-":
			z = x - y
			if typ == "LONG" && ((x >= 0 && y < 0 && z < 0) || (x < 0 && y > 0 && z >= 0)) {
				return nil, sqlOverflow(typ)
			}
		case "*":
			z = x * y
			if typ == "LONG" && x != 0 && (z/x != y || (x == -1 && y == math.MinInt64)) {
				return nil, sqlOverflow(typ)
			}
		case "/":
			if y == 0 {
				return nil, nil
			}
			z = x / y
		case "%":
			if y == 0 {
				return nil, nil
			}
			z = x % y
		}
		if typ != "LONG" && (z > math.MaxInt32 || z < math.MinInt32) {
			if op == "+" || op == "-" || op == "*" {
				return nil, sqlOverflow(typ)
			}
		}
		return z, nil
	}
	x, _ := sqlToFloat(a)
	y, _ := sqlToFloat(b)
	if typ == "FLOAT" {
		fx, fy := float32(x), float32(y)
		switch op {
		case "+":
			return fx + fy, nil
		case "-":
			return fx - fy, nil
		case "*":
			return fx * fy, nil
		case "/":
			if fy == 0 {
				return nil, nil
			}
			return fx / fy, nil
		}
		if fy == 0 {
			return nil, nil
		}
		return float32(math.Mod(float64(fx), float64(fy))), nil
	}
	switch op {
	case "+":
		return x + y, nil
	case "-":
		return x - y, nil
	case "*":
		return x * y, nil
	case "/":
		if y == 0 {
			return nil, nil
		}
		return x / y, nil
	}
	if y == 0 {
		return nil, nil
	}
	return math.Mod(x, y), nil
}

func sqlAsInt(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case float32:
		return javaD2L(float64(x))
	case float64:
		return javaD2L(x)
	}
	return 0
}

// sqlLikeMatch is SQL LIKE, case-insensitive as the plugin's.
func sqlLikeMatch(s, pat string) bool {
	re := sqlLikeRegexp(pat)
	return re.MatchString(s)
}

// ---------------- the filter tree ----------------

// sqlFilter is WHERE as the plugin pushes it down: DSL leaves the index
// evaluates, script leaves (anything else) evaluated per document, and
// bool nodes. A script leaf is true only when its value is true, so NOT
// over a leaf is the DSL's must_not, not SQL's three-valued NOT.
type sqlFilter struct {
	kind  byte // 'd' DSL, 's' script, '&', '|', '!'
	dsl   map[string]any
	expr  *sqlBound
	kids  []*sqlFilter
	compl map[string]esQuery // per index
}

var sqlRelevance = map[string]bool{"match": true, "match_query": true, "matchquery": true, "match_phrase": true,
	"matchphrase": true, "matchphrasequery": true, "match_bool_prefix": true, "match_phrase_prefix": true,
	"multi_match": true, "multimatch": true, "multimatchquery": true, "query_string": true, "simple_query_string": true,
	"wildcard_query": true, "wildcardquery": true, "query": true}

func (b *sqlBinder) checkRelevance(x *sqlFunc, name string) error {
	if len(x.args) < 2 {
		return &sqlError{status: 400, typ: "SyntaxCheckException", details: "Failed to parse query due to offending symbol [)]"}
	}
	for _, f := range sqlRelFields(b.q, x.args[0]) {
		if b.t == nil || (b.t.fields[f] == nil && !strings.Contains(f, "*")) {
			if b.t != nil && b.t.fields[strings.SplitN(f, ".", 2)[0]] != nil {
				continue // a multi-field such as name.keyword
			}
			return sqlSemantic("can't resolve Symbol(namespace=FIELD_NAME, name=%s) in type env", f)
		}
	}
	return nil
}

// sqlRelFields reads a relevance function's field argument: a column, a
// string, or an array of them.
func sqlRelFields(q string, e sqlExpr) []string {
	switch x := e.(type) {
	case *sqlCol:
		return []string{strings.Join(x.parts, ".")}
	case *sqlLit:
		if s, ok := x.v.(string); ok {
			return []string{s}
		}
	case *sqlArray:
		var out []string
		for _, el := range x.elems {
			out = append(out, sqlRelFields(q, el)...)
		}
		return out
	}
	return nil
}

func sqlLitValue(e sqlExpr) (any, bool) {
	l, ok := e.(*sqlLit)
	if !ok {
		return nil, false
	}
	return l.v, true
}

func (b *sqlBinder) buildFilter(e sqlExpr) (*sqlFilter, error) {
	switch x := e.(type) {
	case *sqlBin:
		if x.op == "AND" || x.op == "OR" {
			l, err := b.buildFilter(x.l)
			if err != nil {
				return nil, err
			}
			r, err := b.buildFilter(x.r)
			if err != nil {
				return nil, err
			}
			k := byte('&')
			if x.op == "OR" {
				k = '|'
			}
			return &sqlFilter{kind: k, kids: []*sqlFilter{l, r}}, nil
		}
	case *sqlNot:
		in, err := b.buildFilter(x.x)
		if err != nil {
			return nil, err
		}
		return &sqlFilter{kind: '!', kids: []*sqlFilter{in}}, nil
	case *sqlFunc:
		name := strings.ToLower(x.name)
		if sqlRelevance[name] {
			d, err := b.relevanceDSL(x, name)
			if err != nil {
				return nil, err
			}
			return &sqlFilter{kind: 'd', dsl: d}, nil
		}
	}
	if d := b.leafDSL(e); d != nil {
		return &sqlFilter{kind: 'd', dsl: d}, nil
	}
	bd, err := b.bind(e)
	if err != nil {
		return nil, err
	}
	return &sqlFilter{kind: 's', expr: bd}, nil
}

// leafDSL is the query a pushable predicate becomes, or nil.
func (b *sqlBinder) leafDSL(e sqlExpr) map[string]any {
	col := func(x sqlExpr) *sqlField {
		c, ok := x.(*sqlCol)
		if !ok || b.t == nil {
			return nil
		}
		parts := c.parts
		if len(parts) > 1 && (parts[0] == b.t.alias || parts[0] == b.t.name) {
			parts = parts[1:]
		}
		f := b.t.fields[strings.Join(parts, ".")]
		if f == nil || f.typ == "STRUCT" || f.typ == "ARRAY" {
			return nil
		}
		return f
	}
	switch x := e.(type) {
	case *sqlBin:
		f, lit := col(x.l), x.r
		op := x.op
		if f == nil {
			f, lit = col(x.r), x.l
			op = map[string]string{"<": ">", "<=": ">=", ">": "<", ">=": "<=", "=": "=", "!=": "!="}[op]
		}
		v, ok := sqlLitValue(lit)
		if f == nil || !ok || v == nil {
			return nil
		}
		dv, ok := sqlDSLValue(f, v)
		if !ok {
			return nil
		}
		switch op {
		case "=":
			path := f.src
			if f.typ == "TEXT" && f.dv != "" {
				path = f.dv
			}
			return map[string]any{"term": map[string]any{path: map[string]any{"value": dv}}}
		case "<", "<=", ">", ">=":
			if f.typ == "TEXT" {
				return nil
			}
			k := map[string]string{"<": "lt", "<=": "lte", ">": "gt", ">=": "gte"}[op]
			return map[string]any{"range": map[string]any{f.src: map[string]any{k: dv}}}
		}
	case *sqlIsNull:
		f := col(x.x)
		if f == nil {
			return nil
		}
		ex := map[string]any{"exists": map[string]any{"field": f.src}}
		if x.not {
			return ex
		}
		return map[string]any{"bool": map[string]any{"must_not": []any{ex}}}
	case *sqlIn:
		f := col(x.x)
		if f == nil {
			return nil
		}
		var should []any
		for _, le := range x.list {
			d := b.leafDSL(&sqlBin{op: "=", l: x.x, r: le})
			if d == nil {
				return nil
			}
			should = append(should, d)
		}
		q := map[string]any{"bool": map[string]any{"should": should}}
		if x.not {
			return map[string]any{"bool": map[string]any{"must_not": []any{q}}}
		}
		return q
	case *sqlBetween:
		lo := b.leafDSL(&sqlBin{op: ">=", l: x.x, r: x.lo})
		hi := b.leafDSL(&sqlBin{op: "<=", l: x.x, r: x.hi})
		if lo == nil || hi == nil {
			return nil
		}
		q := map[string]any{"bool": map[string]any{"filter": []any{lo, hi}}}
		if x.not {
			return map[string]any{"bool": map[string]any{"must_not": []any{q}}}
		}
		return q
	case *sqlLike:
		f := col(x.x)
		v, ok := sqlLitValue(x.pat)
		s, isStr := v.(string)
		if f == nil || !ok || !isStr {
			return nil
		}
		path := f.src
		if f.typ == "TEXT" {
			if f.dv == "" {
				return nil
			}
			path = f.dv
		} else if f.typ != "STRING" {
			return nil
		}
		q := map[string]any{"wildcard": map[string]any{path: map[string]any{"wildcard": sqlLikeToWildcard(s), "case_insensitive": true}}}
		if x.not {
			return map[string]any{"bool": map[string]any{"must_not": []any{q}}}
		}
		return q
	}
	return nil
}

func sqlLikeToWildcard(p string) string {
	var b strings.Builder
	for i := 0; i < len(p); i++ {
		c := p[i]
		switch c {
		case '\\':
			if i+1 < len(p) {
				i++
				if p[i] == '*' || p[i] == '?' {
					b.WriteByte('\\')
				}
				b.WriteByte(p[i])
				continue
			}
			b.WriteByte(c)
		case '%':
			b.WriteByte('*')
		case '_':
			b.WriteByte('?')
		case '*', '?':
			b.WriteByte('\\')
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// sqlDSLValue is a literal as the pushed-down query carries it.
func sqlDSLValue(f *sqlField, v any) (any, bool) {
	switch f.typ {
	case "TIMESTAMP", "DATE", "TIME":
		s, ok := v.(string)
		if !ok {
			return nil, false
		}
		tm, ok := sqlParseLiteralTime(s)
		if !ok {
			return nil, false
		}
		return json.Number(strconv.FormatInt(tm.UnixMilli(), 10)), true
	}
	switch x := v.(type) {
	case int64:
		return json.Number(strconv.FormatInt(x, 10)), true
	case float64:
		return json.Number(strconv.FormatFloat(x, 'g', -1, 64)), true
	}
	return v, true
}

func (b *sqlBinder) relevanceDSL(x *sqlFunc, name string) (map[string]any, error) {
	if err := b.checkRelevance(x, name); err != nil {
		return nil, err
	}
	fields := sqlRelFields(b.q, x.args[0])
	qv, _ := sqlLitValue(x.args[1])
	qs := sqlString(qv)
	opts := map[string]any{}
	for k, v := range x.named {
		if lv, ok := sqlLitValue(v); ok {
			if i, ok := lv.(int64); ok {
				opts[k] = json.Number(strconv.FormatInt(i, 10))
			} else {
				opts[k] = lv
			}
		}
	}
	one := func(kind, key string) map[string]any {
		body := map[string]any{key: qs}
		for k, v := range opts {
			body[k] = v
		}
		return map[string]any{kind: map[string]any{fields[0]: body}}
	}
	multi := func(kind string) map[string]any {
		fs := make([]any, len(fields))
		for i, f := range fields {
			fs[i] = f
		}
		body := map[string]any{"query": qs, "fields": fs}
		for k, v := range opts {
			body[k] = v
		}
		return map[string]any{kind: body}
	}
	switch name {
	case "match", "match_query", "matchquery":
		return one("match", "query"), nil
	case "match_phrase", "matchphrase", "matchphrasequery":
		return one("match_phrase", "query"), nil
	case "match_bool_prefix":
		return one("match_bool_prefix", "query"), nil
	case "match_phrase_prefix":
		return one("match_phrase_prefix", "query"), nil
	case "wildcard_query", "wildcardquery":
		return one("wildcard", "value"), nil
	case "multi_match", "multimatch", "multimatchquery":
		return multi("multi_match"), nil
	case "query_string":
		return multi("query_string"), nil
	case "simple_query_string":
		return multi("simple_query_string"), nil
	}
	return map[string]any{"query_string": map[string]any{"query": qs}}, nil
}

// ---------------- scanning ----------------

type sqlIx struct {
	name string
	env  *esEnv
	docs []*esDoc
}

func (a *esAPI) sqlScan(ctx context.Context, st *esState, t *sqlTable) ([]*sqlIx, error) {
	hits, err := a.scanAll(ctx, st, t.names, map[string]any{"query": map[string]any{"match_all": map[string]any{}}})
	if err != nil {
		return nil, err
	}
	byName := map[string]*sqlIx{}
	var out []*sqlIx
	now := time.Now().UnixMilli()
	for i := range hits {
		h := &hits[i]
		ix := byName[h.index]
		if ix == nil {
			ix = &sqlIx{name: h.index, env: &esEnv{fields: esFieldTable(t.maps[h.index]), now: now, os: true}}
			byName[h.index] = ix
			out = append(out, ix)
		}
		var src map[string]any
		if decodeJSONNumber(h.Doc.Source, &src) != nil || src == nil {
			src = map[string]any{}
		}
		ix.docs = append(ix.docs, &esDoc{index: h.index, rec: &h.Doc, src: src, ord: len(ix.docs)})
	}
	for _, ix := range out {
		ix.env.stats = newESStats(ix.docs)
	}
	return out, nil
}

func (f *sqlFilter) match(ix *sqlIx, d *esDoc) (bool, error) {
	switch f.kind {
	case '&':
		for _, k := range f.kids {
			ok, err := k.match(ix, d)
			if !ok || err != nil {
				return false, err
			}
		}
		return true, nil
	case '|':
		for _, k := range f.kids {
			ok, err := k.match(ix, d)
			if ok || err != nil {
				return ok, err
			}
		}
		return false, nil
	case '!':
		ok, err := f.kids[0].match(ix, d)
		return !ok && err == nil, err
	case 'd':
		if f.compl == nil {
			f.compl = map[string]esQuery{}
		}
		q := f.compl[ix.name]
		if q == nil {
			raw, _ := json.Marshal(f.dsl)
			var qv any
			if err := decodeJSONNumber(raw, &qv); err != nil {
				return false, err
			}
			c, err := compileQuery(qv)
			if err != nil {
				return false, err
			}
			q = c
			f.compl[ix.name] = q
		}
		ok, _ := q.match(ix.env, d)
		return ok, nil
	}
	v, err := f.expr.eval(&sqlRow{ix: ix, doc: d})
	return v == true, err
}

// ---------------- the query ----------------

type sqlCol0 struct {
	name  string
	alias string
	typ   string
}

type sqlResult struct {
	cols []sqlCol0
	rows [][]any
}

type sqlSortKey struct {
	b          *sqlBound
	desc       bool
	nullsFirst bool
	dv         *sqlField // sort by doc values of a plain column
	str        bool      // a GROUP BY expression: the composite aggregation's
	// script source orders its keys as strings
}

func sqlTextNoKeyword(field string) *sqlError {
	return &sqlError{status: 400, reason: "Error occurred in OpenSearch engine: all shards failed",
		details: "Shard[0]: java.lang.IllegalArgumentException: Text fields are not optimised for operations that require per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead. Alternatively, set fielddata=true on [" + field + "] in order to load field data by uninverting the inverted index. Note that this can use significant memory.\n\nFor more details, please send request for Json format to see the raw response from OpenSearch engine.",
		typ:     "SearchPhaseExecutionException"}
}

// sqlPlan is an analysed SELECT.
type sqlPlan struct {
	s       *sqlSelect
	t       *sqlTable
	b       *sqlBinder
	items   []*sqlBound
	cols    []sqlCol0
	filter  *sqlFilter
	extra   *sqlFilter // the request's "filter" DSL
	groups  []*sqlBound
	having  *sqlBound
	order   []sqlSortKey
	aggMode bool
}

func (a *esAPI) sqlAnalyze(ctx context.Context, q string, s *sqlSelect) (*sqlPlan, *esState, error) {
	p := &sqlPlan{s: s}
	var st *esState
	if s.table != "" {
		var err error
		if st, err = a.state(ctx); err != nil {
			return nil, nil, err
		}
		if p.t, err = a.sqlLoadTable(ctx, st, s.table); err != nil {
			return nil, nil, err
		}
		p.t.alias = s.alias
	}
	b := &sqlBinder{q: q, t: p.t}
	p.b = b
	// expand *
	var items []sqlSelItem
	for _, it := range s.items {
		if !it.star {
			items = append(items, it)
			continue
		}
		if p.t == nil {
			return nil, nil, sqlSemantic("* requires a FROM clause")
		}
		for _, k := range p.t.top {
			items = append(items, sqlSelItem{expr: &sqlCol{sqlPos{-1, -1}, []string{k}}, alias: "\x00" + k})
		}
	}
	aliases := map[string]sqlExpr{}
	for _, it := range items {
		if it.alias != "" && !strings.HasPrefix(it.alias, "\x00") {
			aliases[it.alias] = it.expr
		}
	}
	if s.where != nil {
		wb, err := b.bind(s.where)
		if err != nil {
			return nil, nil, err
		}
		if wb.typ != "BOOLEAN" && wb.typ != "UNDEFINED" {
			return nil, nil, sqlSemantic("FILTER expected {[BOOLEAN]}, but got [%s]", wb.typ)
		}
		if p.filter, err = b.buildFilter(s.where); err != nil {
			return nil, nil, err
		}
	}
	groupExprs := s.groupBy
	if s.distinct && len(groupExprs) == 0 {
		for _, it := range items {
			groupExprs = append(groupExprs, it.expr)
		}
	}
	// aggregation mode?
	hasAgg := false
	var walk func(e sqlExpr)
	walk = func(e sqlExpr) {
		switch x := e.(type) {
		case *sqlFunc:
			if sqlAggNames[strings.ToLower(x.name)] {
				hasAgg = true
			}
			for _, a := range x.args {
				walk(a)
			}
		case *sqlBin:
			walk(x.l)
			walk(x.r)
		case *sqlNot:
			walk(x.x)
		case *sqlCase:
			for _, w := range x.whens {
				walk(w[0])
				walk(w[1])
			}
			if x.els != nil {
				walk(x.els)
			}
		case *sqlCastE:
			walk(x.x)
		}
	}
	for _, it := range items {
		walk(it.expr)
	}
	if s.having != nil {
		walk(s.having)
	}
	p.aggMode = hasAgg || len(groupExprs) > 0
	if p.aggMode {
		b.groups = map[string]*sqlBound{}
		for _, g := range groupExprs {
			if c, ok := g.(*sqlCol); ok && len(c.parts) == 1 {
				if ae, ok := aliases[c.parts[0]]; ok && (p.t == nil || p.t.fields[c.parts[0]] == nil) {
					g = ae
				}
			}
			gb, err := b.bind(g)
			if err != nil {
				return nil, nil, err
			}
			if gb.field != nil && gb.field.typ == "TEXT" && gb.field.dv == "" {
				return nil, nil, sqlTextNoKeyword(gb.field.path)
			}
			p.groups = append(p.groups, gb)
		}
		b.aggMode = true
		for i, g := range groupExprs {
			b.groups[sqlNorm(sqlText(q, g))] = p.groups[i]
			if c, ok := g.(*sqlCol); ok {
				b.groups[sqlNorm(strings.Join(c.parts, "."))] = p.groups[i]
			}
		}
		for _, it := range items {
			if it.alias != "" && !strings.HasPrefix(it.alias, "\x00") {
				if g := b.groups[sqlNorm(sqlText(q, it.expr))]; g != nil {
					b.groups[sqlNorm(it.alias)] = g
				}
			}
		}
	}
	for _, it := range items {
		ib, err := b.bind(it.expr)
		if err != nil {
			return nil, nil, err
		}
		if ib.rel {
			return nil, nil, sqlSemantic("relevance functions are only allowed in WHERE")
		}
		p.items = append(p.items, ib)
		c := sqlCol0{name: ib.text, typ: ib.typ}
		if strings.HasPrefix(it.alias, "\x00") {
			c.name = it.alias[1:]
		} else {
			c.alias = it.alias
		}
		if ib.field != nil {
			c.typ = ib.field.typ
		}
		if c.typ == "TEXT" && ib.field == nil {
			c.typ = "STRING"
		}
		p.cols = append(p.cols, c)
	}
	b.aliases = aliases
	if s.having != nil {
		hb, err := b.bind(s.having)
		if err != nil {
			return nil, nil, err
		}
		p.having = hb
	}
	for _, o := range s.orderBy {
		e := o.expr
		ob, err := b.bind(e)
		if err != nil {
			return nil, nil, err
		}
		k := sqlSortKey{b: ob, desc: o.desc, nullsFirst: !o.desc, str: ob.gexpr}
		if o.nullsFirst != nil {
			k.nullsFirst = *o.nullsFirst
		}
		if !p.aggMode && ob.field != nil && !ob.field.meta {
			if ob.field.typ == "TEXT" && ob.field.dv == "" {
				return nil, nil, sqlTextNoKeyword(ob.field.path)
			}
			k.dv = ob.field
		}
		p.order = append(p.order, k)
	}
	return p, st, nil
}

// sqlRun executes an analysed SELECT.
func (a *esAPI) sqlRun(ctx context.Context, st *esState, p *sqlPlan) (*sqlResult, error) {
	var ixs []*sqlIx
	if p.t != nil {
		var err error
		if ixs, err = a.sqlScan(ctx, st, p.t); err != nil {
			return nil, err
		}
	}
	type docRef struct {
		ix *sqlIx
		d  *esDoc
	}
	var docs []docRef
	if p.t == nil {
		docs = []docRef{{}}
	}
	for _, ix := range ixs {
		for _, d := range ix.docs {
			if p.filter != nil {
				ok, err := p.filter.match(ix, d)
				if err != nil {
					return nil, sqlWrapES(err)
				}
				if !ok {
					continue
				}
			}
			if p.extra != nil {
				ok, err := p.extra.match(ix, d)
				if err != nil {
					return nil, sqlWrapES(err)
				}
				if !ok {
					continue
				}
			}
			docs = append(docs, docRef{ix, d})
		}
	}
	var rows []*sqlRow
	if p.aggMode {
		var err error
		if rows, err = p.aggregate(docs2rows(docs, func(r docRef) *sqlRow { return &sqlRow{ix: r.ix, doc: r.d} })); err != nil {
			return nil, err
		}
		if p.having != nil {
			kept := rows[:0]
			for _, r := range rows {
				v, err := p.having.eval(r)
				if err != nil {
					return nil, err
				}
				if v == true {
					kept = append(kept, r)
				}
			}
			rows = kept
		}
	} else {
		rows = docs2rows(docs, func(r docRef) *sqlRow { return &sqlRow{ix: r.ix, doc: r.d} })
	}
	if len(p.order) > 0 {
		keys := make([][]any, len(rows))
		for i, r := range rows {
			keys[i] = make([]any, len(p.order))
			for j, k := range p.order {
				v, err := k.value(r)
				if err != nil {
					return nil, err
				}
				keys[i][j] = v
			}
		}
		idx := make([]int, len(rows))
		for i := range idx {
			idx[i] = i
		}
		cmp := func(x, y int) int {
			for j, k := range p.order {
				if c := sqlOrderCmp(keys[x][j], keys[y][j], k); c != 0 {
					return c
				}
			}
			return 0
		}
		pushed := !p.aggMode
		for _, k := range p.order {
			if k.dv == nil {
				pushed = false
			}
		}
		if pushed {
			// the sort is pushed down to the index: stable in doc order
			sort.SliceStable(idx, func(x, y int) bool { return cmp(idx[x], idx[y]) < 0 })
		} else {
			// the plugin's SortOperator drains a java.util.PriorityQueue,
			// which orders ties its own way
			idx = javaPQOrder(idx, cmp)
		}
		sorted := make([]*sqlRow, len(rows))
		for i, j := range idx {
			sorted[i] = rows[j]
		}
		rows = sorted
	}
	off := p.s.offset
	if off > len(rows) {
		off = len(rows)
	}
	rows = rows[off:]
	if p.s.limit >= 0 && p.s.limit < len(rows) {
		rows = rows[:p.s.limit]
	}
	if !p.aggMode && len(rows) > sqlSizeLimit {
		rows = rows[:sqlSizeLimit]
	}
	res := &sqlResult{cols: p.cols}
	for _, r := range rows {
		out := make([]any, len(p.items))
		for i, ib := range p.items {
			v, err := ib.eval(r)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		res.rows = append(res.rows, out)
	}
	return res, nil
}

func docs2rows[T any](in []T, f func(T) *sqlRow) []*sqlRow {
	out := make([]*sqlRow, len(in))
	for i, x := range in {
		out[i] = f(x)
	}
	return out
}

func sqlWrapES(err error) error {
	if se, ok := err.(*sqlError); ok {
		return se
	}
	if ee, ok := err.(*esError); ok {
		return &sqlError{status: ee.Status, reason: "Error occurred in OpenSearch engine: all shards failed",
			details: "Shard[0]: " + ee.Reason + "\n\nFor more details, please send request for Json format to see the raw response from OpenSearch engine.",
			typ:     "SearchPhaseExecutionException"}
	}
	return err
}

// value is a row's sort key: for a plain column its doc values (the min
// ascending, the max descending), as the pushed-down sort reads them.
func (k sqlSortKey) value(r *sqlRow) (any, error) {
	if k.dv != nil && r.doc != nil {
		path := k.dv.dv
		vals := r.ix.env.docValues(r.doc, path)
		var best any
		for _, v := range vals {
			if f, ok := v.(float64); ok {
				v = sqlDocNum(k.dv, f)
			}
			if best == nil || (sqlCompare(v, best) < 0) != k.desc {
				best = v
			}
		}
		return best, nil
	}
	return k.b.eval(r)
}

func sqlOrderCmp(a, b any, k sqlSortKey) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		if k.nullsFirst {
			return -1
		}
		return 1
	case b == nil:
		if k.nullsFirst {
			return 1
		}
		return -1
	}
	var c int
	if k.str {
		c = strings.Compare(sqlString(a), sqlString(b))
	} else {
		c = sqlCmpValues(a, b)
	}
	if k.desc {
		return -c
	}
	return c
}

// ---------------- aggregation ----------------

type sqlGroup struct {
	key  []any
	rows []*sqlRow
}

// aggregate groups rows like the plugin's composite aggregation: one
// bucket per combination of key values (a multi-valued field contributes
// each value), null keys first, keys ascending.
func (p *sqlPlan) aggregate(rows []*sqlRow) ([]*sqlRow, error) {
	groups := map[string]*sqlGroup{}
	var order []*sqlGroup
	if len(p.groups) == 0 {
		g := &sqlGroup{rows: rows}
		groups[""] = g
		order = append(order, g)
	}
	for _, r := range rows {
		if len(p.groups) == 0 {
			break
		}
		combos := [][]any{{}}
		for _, gb := range p.groups {
			vals, err := p.groupValues(gb, r)
			if err != nil {
				return nil, err
			}
			if len(vals) == 0 {
				vals = []any{nil}
			}
			var next [][]any
			for _, c := range combos {
				for _, v := range vals {
					next = append(next, append(append([]any{}, c...), v))
				}
			}
			combos = next
		}
		for _, c := range combos {
			kb, _ := json.Marshal(sqlKeyJSON(c))
			g := groups[string(kb)]
			if g == nil {
				g = &sqlGroup{key: c}
				groups[string(kb)] = g
				order = append(order, g)
			}
			g.rows = append(g.rows, r)
		}
	}
	if len(p.groups) > 0 {
		sort.SliceStable(order, func(i, j int) bool {
			for x := range p.groups {
				c := sqlOrderCmp(order[i].key[x], order[j].key[x], sqlSortKey{nullsFirst: true})
				if c != 0 {
					return c < 0
				}
			}
			return false
		})
	}
	out := make([]*sqlRow, 0, len(order))
	for _, g := range order {
		gr := &sqlRow{group: map[string]any{}, aggs: map[string]any{}}
		for x, gb := range p.groups {
			gr.group[sqlNorm(gb.text)] = g.key[x]
			if gb.src != nil {
				gr.group[sqlNorm(sqlText(p.b.q, gb.src))] = g.key[x]
				if c, ok := gb.src.(*sqlCol); ok {
					gr.group[sqlNorm(strings.Join(c.parts, "."))] = g.key[x]
				}
			}
		}
		// aliases of group expressions share the group's value
		for k, gb := range p.b.groups {
			for x, pg := range p.groups {
				if gb == pg {
					gr.group[k] = g.key[x]
				}
			}
		}
		for _, a := range p.b.aggList {
			v, err := a.compute(g.rows)
			if err != nil {
				return nil, err
			}
			gr.aggs[a.key] = v
		}
		if len(g.rows) > 0 {
			gr.ix, gr.doc = g.rows[0].ix, nil
		}
		out = append(out, gr)
	}
	return out, nil
}

func sqlKeyJSON(c []any) []any {
	out := make([]any, len(c))
	for i, v := range c {
		switch x := v.(type) {
		case sqlTime:
			out[i] = x.t.UnixNano()
		case nil:
			out[i] = "\x00null"
		default:
			out[i] = sqlJSONValue(v)
		}
	}
	return out
}

func (p *sqlPlan) groupValues(gb *sqlBound, r *sqlRow) ([]any, error) {
	if f := gb.field; f != nil {
		if f.typ == "TEXT" {
			vals := r.ix.env.docValues(r.doc, f.dv)
			return vals, nil
		}
		vals := r.ix.env.docValues(r.doc, f.dv)
		out := make([]any, 0, len(vals))
		seen := map[string]bool{}
		for _, v := range vals {
			if fv, ok := v.(float64); ok {
				v = sqlDocNum(f, fv)
			}
			sv := sqlDocValue(f, v)
			k := sqlString(sv)
			if seen[k] {
				continue
			}
			seen[k] = true
			out = append(out, sv)
		}
		return out, nil
	}
	// a group expression is evaluated per document
	inner := &sqlBinder{q: p.b.q, t: p.t}
	eb, err := inner.bind(gb.src)
	if err != nil {
		return nil, err
	}
	v, err := eb.eval(r)
	if err != nil || v == nil {
		return nil, err
	}
	return []any{v}, nil
}

// compute runs one aggregation over a group's rows.
func (a *sqlAgg) compute(rows []*sqlRow) (any, error) {
	if a.star {
		return int64(len(rows)), nil
	}
	var vals []any
	f := a.arg.field
	for _, r := range rows {
		if f != nil && r.doc != nil {
			path := f.dv
			if f.typ == "TEXT" {
				if path == "" {
					return nil, sqlTextNoKeyword(f.path)
				}
			}
			for _, v := range r.ix.env.docValues(r.doc, path) {
				if fv, ok := v.(float64); ok {
					v = sqlDocNum(f, fv)
				}
				vals = append(vals, v)
			}
			continue
		}
		v, err := a.arg.eval(r)
		if err != nil {
			return nil, err
		}
		if v == nil {
			continue
		}
		if arr, ok := v.([]any); ok {
			vals = append(vals, arr...)
		} else {
			vals = append(vals, v)
		}
	}
	switch a.fn {
	case "count":
		if a.distinct {
			seen := map[string]bool{}
			for _, v := range vals {
				seen[sqlString(v)] = true
			}
			return int64(len(seen)), nil
		}
		return int64(len(vals)), nil
	case "sum", "avg":
		var sum, comp float64
		n := 0
		for _, v := range vals {
			x, ok := sqlToFloat(v)
			if !ok {
				continue
			}
			// Kahan summation, as OpenSearch's CompensatedSum
			y := x - comp
			t := sum + y
			comp = (t - sum) - y
			sum = t
			n++
		}
		if a.fn == "avg" {
			if n == 0 {
				return nil, nil
			}
			return sum / float64(n), nil
		}
		if n == 0 {
			return nil, nil
		}
		return sqlNumAs(sum, a.typ), nil
	case "min", "max":
		var best any
		for _, v := range vals {
			if best == nil || (sqlCompare(v, best) < 0) == (a.fn == "min") && sqlCompare(v, best) != 0 {
				best = v
			}
		}
		if best == nil {
			return nil, nil
		}
		if f != nil {
			return sqlDocValue(f, best), nil
		}
		return best, nil
	}
	return nil, nil
}

// ---------------- SHOW and DESCRIBE ----------------

var sqlShowCols = []string{"TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE", "REMARKS", "TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME", "SELF_REFERENCING_COL_NAME", "REF_GENERATION"}

func (a *esAPI) sqlShow(ctx context.Context, s *sqlShow) (*sqlResult, error) {
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	re := sqlLikeRegexp(s.pattern)
	res := &sqlResult{}
	for _, c := range sqlShowCols {
		res.cols = append(res.cols, sqlCol0{name: c, typ: "STRING"})
	}
	var names []string
	for n := range st.defs {
		if re.MatchString(n) {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	var als []string
	for n := range st.aliases {
		if re.MatchString(n) {
			als = append(als, n)
		}
	}
	sort.Strings(als)
	for _, n := range append(names, als...) {
		res.rows = append(res.rows, []any{a.cfg.ClusterName, nil, n, "BASE TABLE", nil, nil, nil, nil, nil, nil})
	}
	return res, nil
}

var sqlDescCols = []struct{ n, t string }{{"TABLE_CAT", "STRING"}, {"TABLE_SCHEM", "STRING"}, {"TABLE_NAME", "STRING"},
	{"COLUMN_NAME", "STRING"}, {"DATA_TYPE", "INTEGER"}, {"TYPE_NAME", "STRING"}, {"COLUMN_SIZE", "INTEGER"},
	{"BUFFER_LENGTH", "INTEGER"}, {"DECIMAL_DIGITS", "INTEGER"}, {"NUM_PREC_RADIX", "INTEGER"}, {"NULLABLE", "INTEGER"},
	{"REMARKS", "STRING"}, {"COLUMN_DEF", "STRING"}, {"SQL_DATA_TYPE", "INTEGER"}, {"SQL_DATETIME_SUB", "INTEGER"},
	{"CHAR_OCTET_LENGTH", "INTEGER"}, {"ORDINAL_POSITION", "INTEGER"}, {"IS_NULLABLE", "STRING"}, {"SCOPE_CATALOG", "STRING"},
	{"SCOPE_SCHEMA", "STRING"}, {"SCOPE_TABLE", "STRING"}, {"SOURCE_DATA_TYPE", "SHORT"}, {"IS_AUTOINCREMENT", "STRING"},
	{"IS_GENERATEDCOLUMN", "STRING"}}

func (a *esAPI) sqlDescribe(ctx context.Context, d *sqlDescribe) (*sqlResult, error) {
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	res := &sqlResult{}
	for _, c := range sqlDescCols {
		res.cols = append(res.cols, sqlCol0{name: c.n, typ: c.t})
	}
	re := sqlLikeRegexp(d.pattern)
	var names []string
	for n := range st.defs {
		if re.MatchString(n) {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	var colRE interface{ MatchString(string) bool }
	if d.column != "" {
		colRE = sqlLikeRegexp(d.column)
	}
	for _, n := range names {
		t, err := a.sqlLoadTable(ctx, st, n)
		if err != nil {
			return nil, err
		}
		for i, path := range t.desc {
			if colRE != nil && !colRE.MatchString(path) {
				continue
			}
			f := t.fields[path]
			res.rows = append(res.rows, []any{a.cfg.ClusterName, nil, n, path, nil, f.mapType, nil, nil, nil,
				int64(10), int64(2), nil, nil, nil, nil, nil, int64(i), "", nil, nil, nil, nil, "NO", ""})
		}
	}
	return res, nil
}

// ---------------- misc ----------------

func sqlCompactJSON(v any) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.Encode(v)
	return strings.TrimSpace(b.String())
}

// javaPQOrder is the order java.util.PriorityQueue polls items offered in
// the given order.
func javaPQOrder(items []int, cmp func(a, b int) int) []int {
	q := make([]int, 0, len(items))
	for _, x := range items {
		k := len(q)
		q = append(q, x)
		for k > 0 {
			parent := (k - 1) >> 1
			if cmp(x, q[parent]) >= 0 {
				break
			}
			q[k] = q[parent]
			k = parent
		}
		q[k] = x
	}
	out := make([]int, 0, len(items))
	for len(q) > 0 {
		out = append(out, q[0])
		n := len(q) - 1
		x := q[n]
		q = q[:n]
		if n == 0 {
			break
		}
		k, half := 0, n>>1
		for k < half {
			child := 2*k + 1
			if right := child + 1; right < n && cmp(q[child], q[right]) > 0 {
				child = right
			}
			if cmp(x, q[child]) <= 0 {
				break
			}
			q[k] = q[child]
			k = child
		}
		q[k] = x
	}
	return out
}
