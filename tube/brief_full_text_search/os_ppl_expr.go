package brief

import (
	"fmt"
	"math"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// PPL expressions: static typing (the column types of the response
// schema, and OpenSearch's analysis errors) and evaluation. Values are
// nil, string, int64 (every integer width), float64 (float and double),
// bool, time.Time (timestamp, date and time, in UTC), *pplStruct and
// []any.

// pplCExpr is a compiled expression.
type pplCExpr struct {
	typ  string
	eval func(row []any) any
	lit  *pplLit // a literal, for literal coercions
}

func pplIsInt(t string) bool {
	return t == "tinyint" || t == "smallint" || t == "int" || t == "bigint"
}

func pplIsNum(t string) bool { return pplIsInt(t) || t == "float" || t == "double" }

func pplIsTime(t string) bool { return t == "timestamp" || t == "date" || t == "time" }

func pplRank(t string) int {
	switch t {
	case "tinyint":
		return 1
	case "smallint":
		return 2
	case "int":
		return 3
	case "bigint":
		return 4
	case "float":
		return 5
	case "double":
		return 6
	}
	return 0
}

// pplSQLType is the type's name in OpenSearch's analysis errors.
func pplSQLType(t string) string {
	switch t {
	case "string":
		return "STRING"
	case "int":
		return "INTEGER"
	case "":
		return "UNDEFINED"
	}
	return strings.ToUpper(t)
}

// pplCalciteType is the type's name in Calcite's messages (fillnull).
func pplCalciteType(t string) string {
	switch t {
	case "string":
		return "VARCHAR"
	case "int":
		return "INTEGER"
	}
	return strings.ToUpper(t)
}

func pplWiden(t string) string {
	switch t {
	case "tinyint", "smallint":
		return "int"
	case "int", "bigint":
		return "bigint"
	}
	return t
}

func pplMaxNum(a, b string) string {
	if pplRank(a) >= pplRank(b) {
		return a
	}
	return b
}

// ---------------- value helpers ----------------

func pplF(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case float64:
		return x, true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	}
	return 0, false
}

func pplI(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case float64:
		return int64(x), true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case string:
		s := strings.TrimSpace(x)
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n, true
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return int64(f), true
		}
	}
	return 0, false
}

// pplNumOf converts v to the numeric type t (int64 or float64).
func pplNumOf(v any, t string) any {
	if v == nil {
		return nil
	}
	if pplIsInt(t) {
		if n, ok := pplI(v); ok {
			return n
		}
		return nil
	}
	if f, ok := pplF(v); ok {
		if t == "float" {
			return float64(float32(f))
		}
		return f
	}
	return nil
}

var pplTimeLayouts = []string{
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999Z07:00",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04",
	"2006-01-02",
}

func pplParseTime(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	for _, l := range pplTimeLayouts {
		if t, err := time.ParseInLocation(l, s, time.UTC); err == nil {
			return t.UTC(), true
		}
	}
	if t, err := time.ParseInLocation("15:04:05.999999999", s, time.UTC); err == nil {
		return time.Date(1970, 1, 1, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC), true
	}
	return time.Time{}, false
}

func pplTime(v any) (time.Time, bool) {
	switch x := v.(type) {
	case time.Time:
		return x, true
	case string:
		return pplParseTime(x)
	}
	return time.Time{}, false
}

func pplFrac(t time.Time) string {
	if ns := t.Nanosecond(); ns != 0 {
		return "." + strings.TrimRight(fmt.Sprintf("%09d", ns), "0")
	}
	return ""
}

func pplFmtTime(t time.Time, typ string) string {
	switch typ {
	case "date":
		return t.Format("2006-01-02")
	case "time":
		return t.Format("15:04:05") + pplFrac(t)
	}
	return t.Format("2006-01-02 15:04:05") + pplFrac(t)
}

func pplTruthy(v any) bool {
	b, ok := v.(bool)
	return ok && b
}

// pplCompare orders two non-null values of comparable types.
func pplCompare(a, b any) (int, bool) {
	switch x := a.(type) {
	case int64:
		if y, ok := b.(int64); ok {
			return cmpOrd(x, y), true
		}
	case string:
		if y, ok := b.(string); ok {
			return strings.Compare(x, y), true
		}
	case bool:
		if y, ok := b.(bool); ok {
			xi, yi := 0, 0
			if x {
				xi = 1
			}
			if y {
				yi = 1
			}
			return cmpOrd(xi, yi), true
		}
	case time.Time:
		if y, ok := b.(time.Time); ok {
			return x.Compare(y), true
		}
	}
	xf, ok1 := a.(float64)
	if !ok1 {
		if n, ok := a.(int64); ok {
			xf, ok1 = float64(n), true
		}
	}
	yf, ok2 := b.(float64)
	if !ok2 {
		if n, ok := b.(int64); ok {
			yf, ok2 = float64(n), true
		}
	}
	if ok1 && ok2 {
		switch {
		case xf < yf:
			return -1, true
		case xf > yf:
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

func cmpOrd[T int | int64](a, b T) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// pplSortCmp orders values with nulls first.
func pplSortCmp(a, b any) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return -1
	case b == nil:
		return 1
	}
	if c, ok := pplCompare(a, b); ok {
		return c
	}
	return strings.Compare(pplText(a, ""), pplText(b, ""))
}

// ---------------- compilation ----------------

type pplCompiler struct {
	sch *pplSchema
	src string
}

func (c *pplCompiler) compile(e pplExpr) (*pplCExpr, error) {
	switch x := e.(type) {
	case *pplLit:
		v := x.v
		return &pplCExpr{typ: x.typ, eval: func([]any) any { return v }, lit: x}, nil
	case *pplField:
		i, err := c.sch.lookup(x.name, x.pos)
		if err != nil {
			return nil, err
		}
		return &pplCExpr{typ: c.sch.cols[i].typ, eval: func(r []any) any { return r[i] }}, nil
	case *pplNot:
		a, err := c.compile(x.e)
		if err != nil {
			return nil, err
		}
		return &pplCExpr{typ: "boolean", eval: func(r []any) any {
			v := a.eval(r)
			if v == nil {
				return nil
			}
			return !pplTruthy(v)
		}}, nil
	case *pplIsNull:
		a, err := c.compile(x.e)
		if err != nil {
			return nil, err
		}
		not := x.not
		return &pplCExpr{typ: "boolean", eval: func(r []any) any { return (a.eval(r) == nil) != not }}, nil
	case *pplIn:
		a, err := c.compile(x.e)
		if err != nil {
			return nil, err
		}
		var eqs []*pplCExpr
		for _, it := range x.list {
			eq, err := c.compileBin(&pplBin{op: "=", l: x.e, r: it, pos: x.pos}, a, nil)
			if err != nil {
				return nil, err
			}
			eqs = append(eqs, eq)
		}
		not := x.not
		return &pplCExpr{typ: "boolean", eval: func(r []any) any {
			var res any = false
			for _, eq := range eqs {
				v := eq.eval(r)
				if v == nil {
					res = nil
					continue
				}
				if pplTruthy(v) {
					return !not
				}
			}
			if res == nil {
				return nil
			}
			return not
		}}, nil
	case *pplBetween:
		ge, err := c.compile(&pplBin{op: ">=", l: x.e, r: x.lo, pos: x.pos})
		if err != nil {
			return nil, err
		}
		le, err := c.compile(&pplBin{op: "<=", l: x.e, r: x.hi, pos: x.pos})
		if err != nil {
			return nil, err
		}
		not := x.not
		return &pplCExpr{typ: "boolean", eval: func(r []any) any {
			a, b := ge.eval(r), le.eval(r)
			if a == nil || b == nil {
				return nil
			}
			return (pplTruthy(a) && pplTruthy(b)) != not
		}}, nil
	case *pplBin:
		return c.compileBin(x, nil, nil)
	case *pplCase:
		var conds, vals []*pplCExpr
		for i := range x.conds {
			cd, err := c.compile(x.conds[i])
			if err != nil {
				return nil, err
			}
			v, err := c.compile(x.vals[i])
			if err != nil {
				return nil, err
			}
			conds, vals = append(conds, cd), append(vals, v)
		}
		var els *pplCExpr
		if x.els != nil {
			e, err := c.compile(x.els)
			if err != nil {
				return nil, err
			}
			els = e
		}
		typ := vals[0].typ
		for _, v := range vals[1:] {
			typ = pplCommonType(typ, v.typ)
		}
		if els != nil {
			typ = pplCommonType(typ, els.typ)
		}
		return &pplCExpr{typ: typ, eval: func(r []any) any {
			for i, cd := range conds {
				if pplTruthy(cd.eval(r)) {
					return pplConvert(vals[i].eval(r), vals[i].typ, typ)
				}
			}
			if els != nil {
				return pplConvert(els.eval(r), els.typ, typ)
			}
			return nil
		}}, nil
	case *pplCast:
		a, err := c.compile(x.e)
		if err != nil {
			return nil, err
		}
		to := pplCastTypes[x.to]
		from := a.typ
		return &pplCExpr{typ: to, eval: func(r []any) any { return pplCastValue(a.eval(r), from, to) }}, nil
	case *pplInterval:
		n, err := c.compile(x.n)
		if err != nil {
			return nil, err
		}
		unit := x.unit
		return &pplCExpr{typ: "interval", eval: func(r []any) any {
			v, ok := pplI(n.eval(r))
			if !ok {
				return nil
			}
			return pplIntervalVal{n: v, unit: unit}
		}}, nil
	case *pplCall:
		return c.compileCall(x)
	}
	return nil, fmt.Errorf("ppl: unknown expression %T", e)
}

type pplIntervalVal struct {
	n    int64
	unit string
}

func pplCommonType(a, b string) string {
	switch {
	case a == b:
		return a
	case a == "":
		return b
	case b == "":
		return a
	case pplIsNum(a) && pplIsNum(b):
		return pplMaxNum(a, b)
	}
	return a
}

// pplConvert converts a value of type from to type to (numbers only).
func pplConvert(v any, from, to string) any {
	if v == nil || from == to {
		return v
	}
	if pplIsNum(to) && pplIsNum(from) {
		return pplNumOf(v, to)
	}
	return v
}

func pplTypeErr(fn string, sig string, got ...string) error {
	var g []string
	for _, t := range got {
		g = append(g, pplSQLType(t))
	}
	return pplSemantic("ExpressionEvaluationException", fmt.Sprintf("%s function expects {%s}, but got [%s]", fn, sig, strings.Join(g, ",")))
}

// coerceOther: the operand types for a comparison: a string literal
// compared with a time or a number is read as one.
func (c *pplCompiler) compileBin(x *pplBin, l, r *pplCExpr) (*pplCExpr, error) {
	var err error
	if l == nil {
		if l, err = c.compile(x.l); err != nil {
			return nil, err
		}
	}
	if r == nil {
		if r, err = c.compile(x.r); err != nil {
			return nil, err
		}
	}
	switch x.op {
	case "and", "or", "xor":
		op := x.op
		return &pplCExpr{typ: "boolean", eval: func(row []any) any {
			a, b := l.eval(row), r.eval(row)
			switch op {
			case "and":
				if a == false || b == false {
					return false
				}
				if a == nil || b == nil {
					return nil
				}
				return true
			case "or":
				if pplTruthy(a) || pplTruthy(b) {
					return true
				}
				if a == nil || b == nil {
					return nil
				}
				return false
			}
			if a == nil || b == nil {
				return nil
			}
			return pplTruthy(a) != pplTruthy(b)
		}}, nil
	case "like":
		pat := r
		return &pplCExpr{typ: "boolean", eval: func(row []any) any {
			a, p := l.eval(row), pat.eval(row)
			if a == nil || p == nil {
				return nil
			}
			re := pplLikeRegexp(pplText(p, pat.typ))
			return pplAnyElem(a, func(e any) bool { return re.MatchString(pplText(e, l.typ)) })
		}}, nil
	case "=", "!=", "<", "<=", ">", ">=":
		return c.compileCmp(x.op, l, r), nil
	case "+", "-", "*", "/", "%":
		return c.compileArith(x.op, l, r)
	}
	return nil, fmt.Errorf("ppl: unknown operator %s", x.op)
}

// pplAnyElem applies f to v, or to its elements when v is an array.
func pplAnyElem(v any, f func(any) bool) bool {
	if a, ok := v.([]any); ok {
		for _, e := range a {
			if e != nil && f(e) {
				return true
			}
		}
		return false
	}
	return f(v)
}

// pplCoerce turns b (of type tb) into a value comparable with values of
// type ta: strings read as numbers or times, numbers widened.
func pplCoerce(b any, ta, tb string) any {
	if b == nil {
		return nil
	}
	switch {
	case pplIsNum(ta) && !pplIsNum(tb):
		if f, ok := pplF(b); ok {
			return f
		}
		return nil
	case pplIsTime(ta) && !pplIsTime(tb):
		t, ok := pplTime(b)
		if !ok {
			return nil
		}
		return t
	case ta == "ip":
		return pplText(b, tb)
	case ta == "string" && tb != "string":
		return pplText(b, tb)
	}
	return b
}

func (c *pplCompiler) compileCmp(op string, l, r *pplCExpr) *pplCExpr {
	lt, rt := l.typ, r.typ
	// the side to read the other in: a number or a time wins over a string
	target := lt
	if (pplIsNum(rt) || pplIsTime(rt)) && !(pplIsNum(lt) || pplIsTime(lt)) {
		target = rt
	}
	if pplIsTime(lt) && pplIsTime(rt) {
		target = "timestamp"
	}
	ip := lt == "ip" || rt == "ip"
	return &pplCExpr{typ: "boolean", eval: func(row []any) any {
		a, b := l.eval(row), r.eval(row)
		if a == nil || b == nil {
			return nil
		}
		test := func(a any) bool {
			a2, b2 := a, b
			if lt != target {
				a2 = pplCoerce(a, target, lt)
			}
			if rt != target {
				b2 = pplCoerce(b, target, rt)
			}
			if a2 == nil || b2 == nil {
				return false
			}
			var cmp int
			ok := true
			if ip {
				cmp, ok = pplIPCompare(pplText(a2, ""), pplText(b2, ""))
			} else {
				cmp, ok = pplCompare(a2, b2)
			}
			if !ok {
				return false
			}
			switch op {
			case "=":
				return cmp == 0
			case "!=":
				return cmp != 0
			case "<":
				return cmp < 0
			case "<=":
				return cmp <= 0
			case ">":
				return cmp > 0
			}
			return cmp >= 0
		}
		if arr, ok := a.([]any); ok { // a multi-valued field: any value
			for _, e := range arr {
				if e != nil && test(e) {
					return true
				}
			}
			return false
		}
		return test(a)
	}}
}

func pplIPCompare(a, b string) (int, bool) {
	x, err1 := netip.ParseAddr(a)
	y, err2 := netip.ParseAddr(b)
	if err1 != nil || err2 != nil {
		return strings.Compare(a, b), true
	}
	return x.Unmap().Compare(y.Unmap()), true
}

const pplAddSig = "[STRING,STRING],[INTEGER,INTEGER]|[INTEGER,DOUBLE]|[DOUBLE,INTEGER]|[DOUBLE,DOUBLE]"

func (c *pplCompiler) compileArith(op string, l, r *pplCExpr) (*pplCExpr, error) {
	lt, rt := l.typ, r.typ
	names := map[string]string{"+": "ADD", "-": "SUBTRACT", "*": "MULTIPLY", "/": "DIVIDE", "%": "MOD"}
	if op == "+" && lt == "string" && rt == "string" {
		return &pplCExpr{typ: "string", eval: func(row []any) any {
			a, b := l.eval(row), r.eval(row)
			if a == nil || b == nil {
				return nil
			}
			return a.(string) + b.(string)
		}}, nil
	}
	// a string operand is cast to a double
	if lt == "string" && pplIsNum(rt) || rt == "string" && pplIsNum(lt) {
		if lt == "string" {
			lt = "double"
		}
		if rt == "string" {
			rt = "double"
		}
	}
	if !pplIsNum(lt) || !pplIsNum(rt) {
		sig := "[INTEGER,INTEGER]|[INTEGER,DOUBLE]|[DOUBLE,INTEGER]|[DOUBLE,DOUBLE]"
		if op == "+" {
			sig = pplAddSig
		}
		return nil, pplTypeErr(names[op], sig, lt, rt)
	}
	var typ string
	m := pplMaxNum(lt, rt)
	switch {
	case m == "double" || m == "float":
		typ = m
	case op == "/" || op == "%":
		typ = m
	default:
		typ = pplWiden(m)
	}
	isInt := pplIsInt(typ)
	return &pplCExpr{typ: typ, eval: func(row []any) any {
		a, b := l.eval(row), r.eval(row)
		if a == nil || b == nil {
			return nil
		}
		if isInt {
			x, _ := pplI(a)
			y, _ := pplI(b)
			switch op {
			case "+":
				return x + y
			case "-":
				return x - y
			case "*":
				return x * y
			case "/":
				if y == 0 {
					return nil
				}
				return x / y
			}
			if y == 0 {
				return nil
			}
			return x % y
		}
		x, ok1 := pplF(a)
		y, ok2 := pplF(b)
		if !ok1 || !ok2 {
			return nil
		}
		var v float64
		switch op {
		case "+":
			v = x + y
		case "-":
			v = x - y
		case "*":
			v = x * y
		case "/":
			if y == 0 {
				return nil
			}
			v = x / y
		case "%":
			if y == 0 {
				return nil
			}
			v = math.Mod(x, y)
		}
		if typ == "float" {
			return float64(float32(v))
		}
		return v
	}}, nil
}

// pplLikeRegexp: % and _ wildcards, \ escapes; case-insensitive, as
// OpenSearch 3.x's PPL like.
func pplLikeRegexp(p string) *regexp.Regexp {
	var b strings.Builder
	b.WriteString("(?is)^")
	for i := 0; i < len(p); i++ {
		switch c := p[i]; c {
		case '%':
			b.WriteString(".*")
		case '_':
			b.WriteString(".")
		case '\\':
			if i+1 < len(p) {
				i++
				b.WriteString(regexp.QuoteMeta(string(p[i])))
			}
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString("$")
	return regexp.MustCompile(b.String())
}

// pplCastTypes are the grammar's cast targets.
var pplCastTypes = map[string]string{
	"string": "string", "int": "int", "integer": "int", "long": "bigint",
	"double": "double", "float": "float", "boolean": "boolean",
	"date": "date", "timestamp": "timestamp", "time": "time", "ip": "ip",
}

func pplCastValue(v any, from, to string) any {
	if v == nil {
		return nil
	}
	switch {
	case to == "string":
		return pplText(v, from)
	case pplIsInt(to):
		if s, ok := v.(string); ok {
			if n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil {
				return n
			}
			f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
			if err != nil {
				return nil
			}
			return int64(f)
		}
		if t, ok := v.(time.Time); ok {
			return t.UnixMilli()
		}
		n, ok := pplI(v)
		if !ok {
			return nil
		}
		return n
	case to == "double" || to == "float":
		if t, ok := v.(time.Time); ok {
			return float64(t.UnixMilli())
		}
		return pplNumOf(v, to)
	case to == "boolean":
		switch x := v.(type) {
		case bool:
			return x
		case string:
			switch strings.ToLower(strings.TrimSpace(x)) {
			case "true":
				return true
			case "false":
				return false
			}
			return nil
		}
		f, ok := pplF(v)
		if !ok {
			return nil
		}
		return f != 0
	case pplIsTime(to):
		t, ok := pplTime(v)
		if !ok {
			return nil
		}
		switch to {
		case "date":
			return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
		case "time":
			return time.Date(1970, 1, 1, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
		}
		return t
	case to == "ip":
		return pplText(v, from)
	}
	return v
}

// pplText is v as a string, as OpenSearch prints it (CAST AS STRING,
// concat of non-strings, csv cells).
func pplText(v any, typ string) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		if typ == "float" {
			return pplJavaFloat(x, 32)
		}
		return pplJavaFloat(x, 64)
	case bool:
		return strconv.FormatBool(x)
	case time.Time:
		if !pplIsTime(typ) {
			typ = "timestamp"
		}
		return pplFmtTime(x, typ)
	case *pplStruct:
		return x.javaString()
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = pplText(e, "")
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case pplNumText:
		return string(x)
	}
	return fmt.Sprint(v)
}

// pplJavaFloat formats like Java's Double.toString / Float.toString.
func pplJavaFloat(f float64, bits int) string {
	if math.IsNaN(f) {
		return "NaN"
	}
	if math.IsInf(f, 1) {
		return "Infinity"
	}
	if math.IsInf(f, -1) {
		return "-Infinity"
	}
	if bits == 32 {
		f = float64(float32(f))
	}
	if f == 0 {
		if math.Signbit(f) {
			return "-0.0"
		}
		return "0.0"
	}
	a := math.Abs(f)
	if a >= 1e-3 && a < 1e7 {
		s := strconv.FormatFloat(f, 'f', -1, bits)
		if !strings.Contains(s, ".") {
			s += ".0"
		}
		return s
	}
	s := strconv.FormatFloat(f, 'e', -1, bits) // d.ddde+XX
	mant, exp, _ := strings.Cut(s, "e")
	if !strings.Contains(mant, ".") {
		mant += ".0"
	}
	e, _ := strconv.Atoi(exp)
	return mant + "E" + strconv.Itoa(e)
}

// ---------------- functions ----------------

var pplFuncs = map[string]bool{}

func init() {
	for _, f := range strings.Fields(`abs ceil ceiling floor round sqrt cbrt pow power exp ln log log2 log10 mod sign
		truncate conv pi e sin cos tan asin acos atan atan2 cot degrees radians rand
		upper lower length char_length trim ltrim rtrim reverse substring substr left right locate position
		replace concat concat_ws ascii strcmp
		year month day dayofmonth hour minute second microsecond dayofweek day_of_week dayofyear day_of_year week
		week_of_year quarter monthname dayname date time timestamp date_format datediff date_add date_sub adddate
		subdate unix_timestamp from_unixtime now current_timestamp sysdate localtimestamp curdate current_date
		str_to_date last_day makedate timestampdiff timestampadd extract to_days
		if ifnull nullif isnull isnotnull coalesce case cast isempty isblank ispresent
		like match match_phrase query_string array`) {
		pplFuncs[f] = true
	}
}

func pplKnownFunc(fn string) bool { return pplFuncs[fn] }

func (c *pplCompiler) compileCall(x *pplCall) (*pplCExpr, error) {
	var args []*pplCExpr
	for _, a := range x.args {
		ca, err := c.compile(a)
		if err != nil {
			return nil, err
		}
		args = append(args, ca)
	}
	fn := x.fn
	up := strings.ToUpper(fn)
	types := func() []string {
		var ts []string
		for _, a := range args {
			ts = append(ts, a.typ)
		}
		return ts
	}
	nargs := func(ns ...int) error {
		for _, n := range ns {
			if len(args) == n {
				return nil
			}
		}
		return pplSemantic("ExpressionEvaluationException", fmt.Sprintf("%s function expects %d arguments, but got %d", up, ns[0], len(args)))
	}
	// strict: a function of non-null arguments
	strict := func(typ string, f func(v []any) any) *pplCExpr {
		return &pplCExpr{typ: typ, eval: func(r []any) any {
			vs := make([]any, len(args))
			for i, a := range args {
				vs[i] = a.eval(r)
				if vs[i] == nil {
					return nil
				}
			}
			return f(vs)
		}}
	}
	needString := func() error {
		for _, a := range args {
			if a.typ != "string" {
				sig := "[STRING]"
				if len(args) > 1 {
					sig = "[" + strings.TrimSuffix(strings.Repeat("STRING,", len(args)), ",") + "]"
				}
				return pplTypeErr(up, sig, types()...)
			}
		}
		return nil
	}
	needNum := func() error {
		for _, a := range args {
			if a.typ == "string" { // cast to a double
				a.typ = "double"
			}
			if !pplIsNum(a.typ) {
				return pplTypeErr(up, "[INTEGER]|[DOUBLE]", types()...)
			}
		}
		return nil
	}
	math1 := func(f func(float64) float64) (*pplCExpr, error) {
		if err := nargs(1); err != nil {
			return nil, err
		}
		if err := needNum(); err != nil {
			return nil, err
		}
		return strict("double", func(v []any) any {
			x, ok := pplF(v[0])
			if !ok {
				return nil
			}
			r := f(x)
			if math.IsNaN(r) || math.IsInf(r, 0) {
				return nil
			}
			return r
		}), nil
	}
	sameNum := func(f func(float64) float64) (*pplCExpr, error) {
		if err := nargs(1); err != nil {
			return nil, err
		}
		if err := needNum(); err != nil {
			return nil, err
		}
		t := args[0].typ
		return strict(t, func(v []any) any {
			if pplIsInt(t) {
				n, _ := pplI(v[0])
				return int64(f(float64(n)))
			}
			x, ok := pplF(v[0])
			if !ok {
				return nil
			}
			return pplNumOf(f(x), t)
		}), nil
	}
	timeArg := func(i int) error {
		if i >= len(args) {
			return nargs(i + 1)
		}
		t := args[i].typ
		if !pplIsTime(t) && t != "string" {
			return pplTypeErr(up, "[DATE]|[TIME]|[TIMESTAMP]|[STRING]", types()...)
		}
		return nil
	}
	timePart := func(f func(t time.Time) int64) (*pplCExpr, error) {
		if err := nargs(1); err != nil {
			return nil, err
		}
		if err := timeArg(0); err != nil {
			return nil, err
		}
		return strict("int", func(v []any) any {
			t, ok := pplTime(v[0])
			if !ok {
				return nil
			}
			return f(t)
		}), nil
	}

	switch fn {
	// ---- math
	case "abs":
		return sameNum(math.Abs)
	case "ceil", "ceiling":
		return sameNum(math.Ceil)
	case "floor":
		return sameNum(math.Floor)
	case "sign":
		return sameNum(func(x float64) float64 {
			switch {
			case x > 0:
				return 1
			case x < 0:
				return -1
			}
			return 0
		})
	case "round", "truncate":
		if err := nargs(1, 2); err != nil {
			return nil, err
		}
		if err := needNum(); err != nil {
			return nil, err
		}
		t := args[0].typ
		trunc := fn == "truncate"
		return strict(t, func(v []any) any {
			d := int64(0)
			if len(v) > 1 {
				d, _ = pplI(v[1])
			}
			x, _ := pplF(v[0])
			p := math.Pow(10, float64(d))
			var r float64
			if trunc {
				r = math.Trunc(x*p) / p
			} else {
				r = pplRoundHalfUp(x*p) / p
			}
			if pplIsInt(t) {
				return int64(r)
			}
			return pplNumOf(r, t)
		}), nil
	case "sqrt":
		return math1(math.Sqrt)
	case "cbrt":
		return math1(math.Cbrt)
	case "exp":
		return math1(math.Exp)
	case "ln":
		return math1(pplLog(math.Log))
	case "log2":
		return math1(pplLog(math.Log2))
	case "log10":
		return math1(pplLog(math.Log10))
	case "sin":
		return math1(math.Sin)
	case "cos":
		return math1(math.Cos)
	case "tan":
		return math1(math.Tan)
	case "asin":
		return math1(math.Asin)
	case "acos":
		return math1(math.Acos)
	case "atan":
		if len(args) == 2 {
			return strict("double", func(v []any) any {
				y, _ := pplF(v[0])
				x, _ := pplF(v[1])
				return math.Atan2(y, x)
			}), nil
		}
		return math1(math.Atan)
	case "cot":
		return math1(func(x float64) float64 { return 1 / math.Tan(x) })
	case "degrees":
		return math1(func(x float64) float64 { return x * 180 / math.Pi })
	case "radians":
		return math1(func(x float64) float64 { return x * math.Pi / 180 })
	case "log":
		if len(args) == 2 {
			return strict("double", func(v []any) any {
				b, _ := pplF(v[0])
				x, _ := pplF(v[1])
				return math.Log(x) / math.Log(b)
			}), nil
		}
		return math1(pplLog(math.Log))
	case "atan2":
		if err := nargs(2); err != nil {
			return nil, err
		}
		return strict("double", func(v []any) any {
			y, _ := pplF(v[0])
			x, _ := pplF(v[1])
			return math.Atan2(y, x)
		}), nil
	case "pow", "power":
		if err := nargs(2); err != nil {
			return nil, err
		}
		if err := needNum(); err != nil {
			return nil, err
		}
		return strict("double", func(v []any) any {
			x, _ := pplF(v[0])
			y, _ := pplF(v[1])
			return math.Pow(x, y)
		}), nil
	case "mod":
		if err := nargs(2); err != nil {
			return nil, err
		}
		return c.compileArith("%", args[0], args[1])
	case "pi":
		return &pplCExpr{typ: "double", eval: func([]any) any { return math.Pi }}, nil
	case "e":
		return &pplCExpr{typ: "double", eval: func([]any) any { return math.E }}, nil
	case "conv":
		if err := nargs(3); err != nil {
			return nil, err
		}
		return strict("string", func(v []any) any {
			from, _ := pplI(v[1])
			to, _ := pplI(v[2])
			n, err := strconv.ParseInt(strings.ToLower(pplText(v[0], args[0].typ)), int(from), 64)
			if err != nil || to < 2 || to > 36 {
				return nil
			}
			return strconv.FormatInt(n, int(to))
		}), nil

	// ---- strings
	case "upper", "lower", "trim", "ltrim", "rtrim", "reverse":
		if err := nargs(1); err != nil {
			return nil, err
		}
		if err := needString(); err != nil {
			return nil, err
		}
		return strict("string", func(v []any) any {
			s := v[0].(string)
			switch fn {
			case "upper":
				return strings.ToUpper(s)
			case "lower":
				return strings.ToLower(s)
			case "trim":
				return strings.Trim(s, " ")
			case "ltrim":
				return strings.TrimLeft(s, " ")
			case "rtrim":
				return strings.TrimRight(s, " ")
			}
			r := []rune(s)
			for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
				r[i], r[j] = r[j], r[i]
			}
			return string(r)
		}), nil
	case "length", "char_length", "ascii":
		if err := nargs(1); err != nil {
			return nil, err
		}
		if err := needString(); err != nil {
			return nil, err
		}
		return strict("int", func(v []any) any {
			s := v[0].(string)
			if fn == "ascii" {
				if s == "" {
					return int64(0)
				}
				return int64(s[0])
			}
			if fn == "length" {
				return int64(len(s))
			}
			return int64(utf8.RuneCountInString(s))
		}), nil
	case "substring", "substr":
		if err := nargs(2, 3); err != nil {
			return nil, err
		}
		return strict("string", func(v []any) any {
			r := []rune(pplText(v[0], args[0].typ))
			pos, _ := pplI(v[1])
			n := int64(len(r))
			if len(v) > 2 {
				n, _ = pplI(v[2])
			}
			var start int64
			switch {
			case pos > 0:
				start = pos - 1
			default: // OpenSearch's PPL: no characters before the first
				return ""
			}
			if start < 0 || start >= int64(len(r)) || n <= 0 {
				return ""
			}
			end := min(start+n, int64(len(r)))
			return string(r[start:end])
		}), nil
	case "left", "right":
		if err := nargs(2); err != nil {
			return nil, err
		}
		return strict("string", func(v []any) any {
			r := []rune(pplText(v[0], args[0].typ))
			n, _ := pplI(v[1])
			n = max(0, min(n, int64(len(r))))
			if fn == "left" {
				return string(r[:n])
			}
			return string(r[int64(len(r))-n:])
		}), nil
	case "locate", "position":
		if err := nargs(2, 3); err != nil {
			return nil, err
		}
		return strict("int", func(v []any) any {
			sub, s := []rune(pplText(v[0], "")), []rune(pplText(v[1], ""))
			from := int64(1)
			if len(v) > 2 {
				from, _ = pplI(v[2])
			}
			if from < 1 {
				return int64(0)
			}
			for i := int(from - 1); i+len(sub) <= len(s); i++ {
				if string(s[i:i+len(sub)]) == string(sub) {
					return int64(i + 1)
				}
			}
			return int64(0)
		}), nil
	case "replace":
		if err := nargs(3); err != nil {
			return nil, err
		}
		return strict("string", func(v []any) any {
			return strings.ReplaceAll(pplText(v[0], args[0].typ), pplText(v[1], ""), pplText(v[2], ""))
		}), nil
	case "concat":
		for _, a := range args {
			if a.typ != "string" {
				return nil, pplSemantic("ExpressionEvaluationException", fmt.Sprintf("CONCAT function expects {[STRING...]}, but got [%s]", strings.Join(pplSQLTypes(types()), ",")))
			}
		}
		return strict("string", func(v []any) any {
			var b strings.Builder
			for _, s := range v {
				b.WriteString(s.(string))
			}
			return b.String()
		}), nil
	case "array":
		return &pplCExpr{typ: "array", eval: func(r []any) any {
			out := make([]any, len(args))
			for i, a := range args {
				out[i] = a.eval(r)
			}
			return out
		}}, nil
	case "concat_ws":
		if len(args) < 2 {
			return nil, nargs(2)
		}
		return &pplCExpr{typ: "string", eval: func(r []any) any {
			sep := args[0].eval(r)
			if sep == nil {
				return nil
			}
			var parts []string
			for _, a := range args[1:] {
				if v := a.eval(r); v != nil {
					parts = append(parts, pplText(v, a.typ))
				}
			}
			return strings.Join(parts, sep.(string))
		}}, nil
	case "strcmp":
		if err := nargs(2); err != nil {
			return nil, err
		}
		return strict("int", func(v []any) any {
			return int64(strings.Compare(pplText(v[0], ""), pplText(v[1], "")))
		}), nil

	// ---- conditions
	case "isnull", "isnotnull", "ispresent":
		if err := nargs(1); err != nil {
			return nil, err
		}
		not := fn != "isnull"
		return &pplCExpr{typ: "boolean", eval: func(r []any) any { return (args[0].eval(r) == nil) != not }}, nil
	case "isempty", "isblank":
		if err := nargs(1); err != nil {
			return nil, err
		}
		return &pplCExpr{typ: "boolean", eval: func(r []any) any {
			v := args[0].eval(r)
			if v == nil {
				return true
			}
			s := pplText(v, args[0].typ)
			if fn == "isblank" {
				s = strings.TrimSpace(s)
			}
			return s == ""
		}}, nil
	case "if":
		if err := nargs(3); err != nil {
			return nil, err
		}
		t := pplCommonType(args[1].typ, args[2].typ)
		return &pplCExpr{typ: t, eval: func(r []any) any {
			if pplTruthy(args[0].eval(r)) {
				return pplConvert(args[1].eval(r), args[1].typ, t)
			}
			return pplConvert(args[2].eval(r), args[2].typ, t)
		}}, nil
	case "ifnull", "coalesce":
		if len(args) == 0 {
			return nil, nargs(2)
		}
		t := args[0].typ
		for _, a := range args[1:] {
			t = pplCommonType(t, a.typ)
		}
		return &pplCExpr{typ: t, eval: func(r []any) any {
			for _, a := range args {
				if v := a.eval(r); v != nil {
					return pplConvert(v, a.typ, t)
				}
			}
			return nil
		}}, nil
	case "nullif":
		if err := nargs(2); err != nil {
			return nil, err
		}
		eq := c.compileCmp("=", args[0], args[1])
		return &pplCExpr{typ: args[0].typ, eval: func(r []any) any {
			if pplTruthy(eq.eval(r)) {
				return nil
			}
			return args[0].eval(r)
		}}, nil
	case "like":
		if err := nargs(2); err != nil {
			return nil, err
		}
		return c.compileBin(&pplBin{op: "like", pos: x.pos}, args[0], args[1])
	case "match", "match_phrase", "query_string":
		if len(args) < 2 {
			return nil, nargs(2)
		}
		phrase := fn == "match_phrase"
		return &pplCExpr{typ: "boolean", eval: func(r []any) any {
			v, q := args[0].eval(r), args[1].eval(r)
			if v == nil || q == nil {
				return false
			}
			qt := pplTokens(pplText(q, ""))
			return pplAnyElem(v, func(e any) bool {
				return pplMatchTokens(pplTokens(pplText(e, args[0].typ)), qt, phrase)
			})
		}}, nil

	// ---- dates and times
	case "year":
		return timePart(func(t time.Time) int64 { return int64(t.Year()) })
	case "month":
		return timePart(func(t time.Time) int64 { return int64(t.Month()) })
	case "day", "dayofmonth":
		return timePart(func(t time.Time) int64 { return int64(t.Day()) })
	case "hour":
		return timePart(func(t time.Time) int64 { return int64(t.Hour()) })
	case "minute":
		return timePart(func(t time.Time) int64 { return int64(t.Minute()) })
	case "second":
		return timePart(func(t time.Time) int64 { return int64(t.Second()) })
	case "microsecond":
		return timePart(func(t time.Time) int64 { return int64(t.Nanosecond() / 1000) })
	case "dayofweek", "day_of_week":
		return timePart(func(t time.Time) int64 { return int64(t.Weekday()) + 1 })
	case "dayofyear", "day_of_year":
		return timePart(func(t time.Time) int64 { return int64(t.YearDay()) })
	case "quarter":
		return timePart(func(t time.Time) int64 { return int64(t.Month()-1)/3 + 1 })
	case "week", "week_of_year":
		return timePart(pplWeek0)
	case "to_days":
		e, err := timePart(func(t time.Time) int64 { return pplEpochDay(t) + 719528 })
		if e != nil {
			e.typ = "bigint"
		}
		return e, err
	case "monthname", "dayname":
		if err := nargs(1); err != nil {
			return nil, err
		}
		if err := timeArg(0); err != nil {
			return nil, err
		}
		return strict("string", func(v []any) any {
			t, ok := pplTime(v[0])
			if !ok {
				return nil
			}
			if fn == "monthname" {
				return t.Month().String()
			}
			return t.Weekday().String()
		}), nil
	case "date", "time", "timestamp":
		if err := nargs(1); err != nil {
			return nil, err
		}
		if err := timeArg(0); err != nil {
			return nil, err
		}
		from := args[0].typ
		return strict(fn, func(v []any) any { return pplCastValue(v[0], from, fn) }), nil
	case "date_format":
		if err := nargs(2); err != nil {
			return nil, err
		}
		return strict("string", func(v []any) any {
			t, ok := pplTime(v[0])
			if !ok {
				return nil
			}
			return pplDateFormat(t, pplText(v[1], ""))
		}), nil
	case "str_to_date":
		if err := nargs(2); err != nil {
			return nil, err
		}
		return strict("timestamp", func(v []any) any {
			t, ok := pplStrToDate(pplText(v[0], ""), pplText(v[1], ""))
			if !ok {
				return nil
			}
			return t
		}), nil
	case "datediff":
		if err := nargs(2); err != nil {
			return nil, err
		}
		return strict("bigint", func(v []any) any {
			a, ok1 := pplTime(v[0])
			b, ok2 := pplTime(v[1])
			if !ok1 || !ok2 {
				return nil
			}
			return pplEpochDay(a) - pplEpochDay(b)
		}), nil
	case "date_add", "date_sub", "adddate", "subdate":
		if err := nargs(2); err != nil {
			return nil, err
		}
		sub := fn == "date_sub" || fn == "subdate"
		typ := "timestamp"
		if args[0].typ == "date" && args[1].typ != "interval" {
			typ = "date"
		}
		return strict(typ, func(v []any) any {
			t, ok := pplTime(v[0])
			if !ok {
				return nil
			}
			iv, isIv := v[1].(pplIntervalVal)
			if !isIv {
				n, _ := pplI(v[1])
				iv = pplIntervalVal{n: n, unit: "DAY"}
			}
			if sub {
				iv.n = -iv.n
			}
			return pplAddUnit(t, iv.unit, iv.n)
		}), nil
	case "timestampadd":
		if err := nargs(2); err != nil {
			return nil, err
		}
		unit := x.unit
		return strict("timestamp", func(v []any) any {
			n, _ := pplI(v[0])
			t, ok := pplTime(v[1])
			if !ok {
				return nil
			}
			return pplAddUnit(t, unit, n)
		}), nil
	case "timestampdiff":
		if err := nargs(2); err != nil {
			return nil, err
		}
		unit := x.unit
		return strict("bigint", func(v []any) any {
			a, ok1 := pplTime(v[0])
			b, ok2 := pplTime(v[1])
			if !ok1 || !ok2 {
				return nil
			}
			return pplDiffUnit(unit, a, b)
		}), nil
	case "extract":
		unit := x.unit
		return strict("bigint", func(v []any) any {
			t, ok := pplTime(v[0])
			if !ok {
				return nil
			}
			switch unit {
			case "YEAR":
				return int64(t.Year())
			case "QUARTER":
				return int64(t.Month()-1)/3 + 1
			case "MONTH":
				return int64(t.Month())
			case "WEEK":
				return pplWeek0(t)
			case "DAY":
				return int64(t.Day())
			case "HOUR":
				return int64(t.Hour())
			case "MINUTE":
				return int64(t.Minute())
			case "SECOND":
				return int64(t.Second())
			}
			return int64(t.Nanosecond() / 1000)
		}), nil
	case "unix_timestamp":
		if err := nargs(0, 1); err != nil {
			return nil, err
		}
		if len(args) == 0 {
			return &pplCExpr{typ: "double", eval: func([]any) any { return float64(time.Now().Unix()) }}, nil
		}
		return strict("double", func(v []any) any {
			t, ok := pplTime(v[0])
			if !ok {
				return nil
			}
			return float64(t.UnixNano()) / 1e9
		}), nil
	case "from_unixtime":
		if err := nargs(1, 2); err != nil {
			return nil, err
		}
		if len(args) == 2 {
			return strict("string", func(v []any) any {
				f, _ := pplF(v[0])
				return pplDateFormat(time.Unix(0, int64(f*1e9)).UTC(), pplText(v[1], ""))
			}), nil
		}
		return strict("timestamp", func(v []any) any {
			f, _ := pplF(v[0])
			return time.Unix(0, int64(math.Round(f*1e6))*1000).UTC()
		}), nil
	case "now", "current_timestamp", "sysdate", "localtimestamp":
		now := time.Now().UTC().Truncate(time.Millisecond)
		return &pplCExpr{typ: "timestamp", eval: func([]any) any { return now }}, nil
	case "curdate", "current_date":
		n := time.Now().UTC()
		d := time.Date(n.Year(), n.Month(), n.Day(), 0, 0, 0, 0, time.UTC)
		return &pplCExpr{typ: "date", eval: func([]any) any { return d }}, nil
	case "last_day":
		if err := nargs(1); err != nil {
			return nil, err
		}
		return strict("date", func(v []any) any {
			t, ok := pplTime(v[0])
			if !ok {
				return nil
			}
			return time.Date(t.Year(), t.Month()+1, 0, 0, 0, 0, 0, time.UTC)
		}), nil
	case "makedate":
		if err := nargs(2); err != nil {
			return nil, err
		}
		return strict("date", func(v []any) any {
			y, _ := pplF(v[0])
			d, _ := pplF(v[1])
			if d <= 0 {
				return nil
			}
			return time.Date(int(math.Round(y)), 1, int(math.Round(d)), 0, 0, 0, 0, time.UTC)
		}), nil
	}
	return nil, pplSemantic("ExpressionEvaluationException", fmt.Sprintf("unsupported function %s", up))
}

// pplLog: OpenSearch fails the query on the logarithm of a non-positive
// number.
func pplLog(f func(float64) float64) func(float64) float64 {
	return func(x float64) float64 {
		if x <= 0 {
			panic(&pplError{status: 400, plainType: "IllegalArgumentException", details: "Cannot take logarithm of zero or negative number"})
		}
		return f(x)
	}
}

func pplSQLTypes(ts []string) []string {
	out := make([]string, len(ts))
	for i, t := range ts {
		out[i] = pplSQLType(t)
	}
	return out
}

func pplRoundHalfUp(x float64) float64 {
	if x < 0 {
		return -math.Floor(-x + 0.5)
	}
	return math.Floor(x + 0.5)
}

func pplEpochDay(t time.Time) int64 {
	d := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	return d.Unix() / 86400
}

// pplWeek0 is MySQL's WEEK(date, 0): weeks start on Sunday, and days
// before the year's first Sunday are week 0.
func pplWeek0(t time.Time) int64 {
	jan1 := time.Date(t.Year(), 1, 1, 0, 0, 0, 0, time.UTC)
	firstSunday := (7 - int(jan1.Weekday())) % 7 // days after jan 1
	doy := t.YearDay() - 1
	if doy < firstSunday {
		return 0
	}
	return int64((doy-firstSunday)/7 + 1)
}

func pplAddUnit(t time.Time, unit string, n int64) time.Time {
	switch unit {
	case "MICROSECOND":
		return t.Add(time.Duration(n) * time.Microsecond)
	case "SECOND":
		return t.Add(time.Duration(n) * time.Second)
	case "MINUTE":
		return t.Add(time.Duration(n) * time.Minute)
	case "HOUR":
		return t.Add(time.Duration(n) * time.Hour)
	case "DAY":
		return t.AddDate(0, 0, int(n))
	case "WEEK":
		return t.AddDate(0, 0, 7*int(n))
	case "MONTH":
		return pplAddMonths(t, int(n))
	case "QUARTER":
		return pplAddMonths(t, 3*int(n))
	case "YEAR":
		return pplAddMonths(t, 12*int(n))
	}
	return t
}

// pplAddMonths clamps the day to the target month's last day, as Java's
// plusMonths does.
func pplAddMonths(t time.Time, n int) time.Time {
	y, m := t.Year(), int(t.Month())-1+n
	y += m / 12
	m %= 12
	if m < 0 {
		m += 12
		y--
	}
	last := time.Date(y, time.Month(m+2), 0, 0, 0, 0, 0, time.UTC).Day()
	d := min(t.Day(), last)
	return time.Date(y, time.Month(m+1), d, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
}

func pplDiffUnit(unit string, a, b time.Time) int64 {
	switch unit {
	case "MICROSECOND":
		return b.Sub(a).Microseconds()
	case "SECOND":
		return int64(b.Sub(a) / time.Second)
	case "MINUTE":
		return int64(b.Sub(a) / time.Minute)
	case "HOUR":
		return int64(b.Sub(a) / time.Hour)
	case "DAY":
		return int64(b.Sub(a) / (24 * time.Hour))
	case "WEEK":
		return int64(b.Sub(a) / (7 * 24 * time.Hour))
	}
	months := int64((b.Year()-a.Year())*12 + int(b.Month()) - int(a.Month()))
	if months > 0 && pplAddMonths(a, int(months)).After(b) {
		months--
	} else if months < 0 && pplAddMonths(a, int(months)).Before(b) {
		months++
	}
	switch unit {
	case "QUARTER":
		return months / 3
	case "YEAR":
		return months / 12
	}
	return months
}

var pplShortDays = []string{"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"}

// pplDateFormat is MySQL's DATE_FORMAT.
func pplDateFormat(t time.Time, f string) string {
	var b strings.Builder
	for i := 0; i < len(f); i++ {
		if f[i] != '%' || i+1 >= len(f) {
			b.WriteByte(f[i])
			continue
		}
		i++
		h12 := t.Hour() % 12
		if h12 == 0 {
			h12 = 12
		}
		ampm := "AM"
		if t.Hour() >= 12 {
			ampm = "PM"
		}
		switch f[i] {
		case 'a':
			b.WriteString(pplShortDays[t.Weekday()])
		case 'b':
			b.WriteString(t.Month().String()[:3])
		case 'c':
			fmt.Fprintf(&b, "%02d", int(t.Month()))
		case 'D':
			d := t.Day()
			suf := "th"
			if d%100 < 11 || d%100 > 13 {
				switch d % 10 {
				case 1:
					suf = "st"
				case 2:
					suf = "nd"
				case 3:
					suf = "rd"
				}
			}
			b.WriteString(strconv.Itoa(d) + suf)
		case 'd':
			fmt.Fprintf(&b, "%02d", t.Day())
		case 'e':
			b.WriteString(strconv.Itoa(t.Day()))
		case 'f':
			fmt.Fprintf(&b, "%06d", t.Nanosecond()/1000)
		case 'H':
			fmt.Fprintf(&b, "%02d", t.Hour())
		case 'h', 'I':
			fmt.Fprintf(&b, "%02d", h12)
		case 'i':
			fmt.Fprintf(&b, "%02d", t.Minute())
		case 'j':
			fmt.Fprintf(&b, "%03d", t.YearDay())
		case 'k':
			b.WriteString(strconv.Itoa(t.Hour()))
		case 'l':
			b.WriteString(strconv.Itoa(h12))
		case 'M':
			b.WriteString(t.Month().String())
		case 'm':
			fmt.Fprintf(&b, "%02d", int(t.Month()))
		case 'p':
			b.WriteString(ampm)
		case 'r':
			fmt.Fprintf(&b, "%02d:%02d:%02d %s", h12, t.Minute(), t.Second(), ampm)
		case 'S', 's':
			fmt.Fprintf(&b, "%02d", t.Second())
		case 'T':
			fmt.Fprintf(&b, "%02d:%02d:%02d", t.Hour(), t.Minute(), t.Second())
		case 'U':
			b.WriteString(strconv.FormatInt(pplWeek0(t), 10))
		case 'W':
			b.WriteString(t.Weekday().String())
		case 'w':
			b.WriteString(strconv.Itoa(int(t.Weekday())))
		case 'Y':
			fmt.Fprintf(&b, "%04d", t.Year())
		case 'y':
			fmt.Fprintf(&b, "%02d", t.Year()%100)
		default:
			b.WriteByte(f[i])
		}
	}
	return b.String()
}

// pplStrToDate parses s per a MySQL format.
func pplStrToDate(s, f string) (time.Time, bool) {
	y, mo, d, h, mi, sec := 0, 1, 1, 0, 0, 0
	pm := -1
	j := 0
	num := func(maxDigits int) (int, bool) {
		k := j
		for k < len(s) && k-j < maxDigits && s[k] >= '0' && s[k] <= '9' {
			k++
		}
		if k == j {
			return 0, false
		}
		n, _ := strconv.Atoi(s[j:k])
		j = k
		return n, true
	}
	for i := 0; i < len(f); i++ {
		if f[i] != '%' || i+1 >= len(f) {
			if j >= len(s) || s[j] != f[i] {
				return time.Time{}, false
			}
			j++
			continue
		}
		i++
		var ok bool
		switch f[i] {
		case 'Y':
			y, ok = num(4)
		case 'y':
			y, ok = num(2)
			y += 2000
			if y > 2069 {
				y -= 100
			}
		case 'm', 'c':
			mo, ok = num(2)
		case 'd', 'e':
			d, ok = num(2)
		case 'H', 'k', 'h', 'I', 'l':
			h, ok = num(2)
		case 'i':
			mi, ok = num(2)
		case 's', 'S':
			sec, ok = num(2)
		case 'p':
			if j+2 <= len(s) {
				switch strings.ToUpper(s[j : j+2]) {
				case "AM":
					pm, ok = 0, true
				case "PM":
					pm, ok = 1, true
				}
				j += 2
			}
		case 'b', 'M':
			for k := 1; k <= 12; k++ {
				name := time.Month(k).String()
				if f[i] == 'b' {
					name = name[:3]
				}
				if j+len(name) <= len(s) && strings.EqualFold(s[j:j+len(name)], name) {
					mo, ok = k, true
					j += len(name)
					break
				}
			}
		default:
			ok = j < len(s) && s[j] == f[i]
			j++
		}
		if !ok {
			return time.Time{}, false
		}
	}
	if pm == 1 && h < 12 {
		h += 12
	} else if pm == 0 && h == 12 {
		h = 0
	}
	return time.Date(y, time.Month(mo), d, h, mi, sec, 0, time.UTC), true
}

// pplTokens is a standard-analyzer-like tokenization: lower-cased runs of
// letters and digits.
func pplTokens(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r > 127 && r != ' ')
	})
}

func pplMatchTokens(doc, q []string, phrase bool) bool {
	if len(q) == 0 {
		return false
	}
	if phrase {
		for i := 0; i+len(q) <= len(doc); i++ {
			ok := true
			for k := range q {
				if doc[i+k] != q[k] {
					ok = false
					break
				}
			}
			if ok {
				return true
			}
		}
		return false
	}
	set := map[string]bool{}
	for _, t := range doc {
		set[t] = true
	}
	for _, t := range q {
		if set[t] {
			return true
		}
	}
	return false
}
