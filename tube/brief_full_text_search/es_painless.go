package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
)

// A small Painless interpreter for doc-value scripts (runtime fields,
// script sorts and queries), DETAILED_DESIGN §20.7. It covers the subset
// Kibana's telemetry and Fleet scripts are written in: null-guarded
// navigation of params._source and doc values ending in emit or return.
//
// It also runs update scripts (_update, _update_by_query): ctx._source
// read and written through .f and ['f'], ctx.op, assignment with = += -=,
// and the list and map mutators (removeAll, add, remove, put), with
// Collections.singleton. OSD core's scripts (OPENSEARCH_DASH_SPEC §5) are
// in this subset.
//
//	statements: [def|long|int|double|boolean|String|var] x = e;  x = e;
//	            if (e) s [else s]   for (x in e) s   for (def x : e) s
//	            emit(e);  return [e];  { s... }
//	expressions: literals (null, true, false, 'str', "str", 12, 12L, 1.5),
//	            params, params._source, params['k'], doc['f'], x, e['k'], e[i],
//	            e.name (map key), e.m(args) for a few methods, (long|int|double|
//	            float|String|def) e, !e, -e, e op e for == != < <= > >= && ||,
//	            c ? a : b, Instant.parse(e), Instant.ofEpochMilli(e),
//	            System.currentTimeMillis()
//
// Anything else does not parse, and the script stays a 400
// script_exception. A runtime error (a null dereference, a bad cast)
// makes the script produce no value for that document.

type plTok struct {
	kind byte // 'i' ident, 'n' number, 's' string, 'p' punctuation, 0 end
	s    string
}

func plLex(src string) ([]plTok, error) {
	var out []plTok
	i := 0
	for i < len(src) {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '/' && i+1 < len(src) && src[i+1] == '/':
			for i < len(src) && src[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < len(src) && src[i+1] == '*':
			j := strings.Index(src[i+2:], "*/")
			if j < 0 {
				return nil, fmt.Errorf("unterminated comment")
			}
			i += j + 4
		case c == '_' || unicode.IsLetter(rune(c)):
			j := i
			for j < len(src) && (src[j] == '_' || unicode.IsLetter(rune(src[j])) || unicode.IsDigit(rune(src[j]))) {
				j++
			}
			out = append(out, plTok{'i', src[i:j]})
			i = j
		case c >= '0' && c <= '9':
			j := i
			for j < len(src) && (src[j] >= '0' && src[j] <= '9' || src[j] == '.') {
				j++
			}
			num := src[i:j]
			if j < len(src) && strings.ContainsRune("lLdDfF", rune(src[j])) {
				j++
			}
			out = append(out, plTok{'n', num})
			i = j
		case c == '\'' || c == '"':
			j := i + 1
			var sb strings.Builder
			for j < len(src) && src[j] != c {
				if src[j] == '\\' && j+1 < len(src) {
					j++
				}
				sb.WriteByte(src[j])
				j++
			}
			if j >= len(src) {
				return nil, fmt.Errorf("unterminated string")
			}
			out = append(out, plTok{'s', sb.String()})
			i = j + 1
		default:
			two := ""
			if i+1 < len(src) {
				two = src[i : i+2]
			}
			switch two {
			case "==", "!=", "<=", ">=", "&&", "||", "+=", "-=":
				out = append(out, plTok{'p', two})
				i += 2
				continue
			}
			if !strings.ContainsRune("(){}[];,.!<>=?:-+*/%", rune(c)) {
				return nil, fmt.Errorf("unsupported character %q", c)
			}
			out = append(out, plTok{'p', string(c)})
			i++
		}
	}
	return out, nil
}

// plEnv is one evaluation: the document, the script's params, locals.
// An update script has src (ctx._source) and op (ctx.op) instead of e, d.
type plEnv struct {
	e      *esEnv
	d      *esDoc
	params map[string]any
	vars   map[string]any
	emits  []any
	src    map[string]any
	op     string
}

type plExpr func(*plEnv) any
type plStmt func(*plEnv) bool // false: return

// plReturn carries a return value out of the statement list.
type plReturn struct{ v any }

type plParser struct {
	toks []plTok
	pos  int
	vars map[string]bool // declared names (a reference to any other fails to parse)
}

func (p *plParser) peek() plTok {
	if p.pos < len(p.toks) {
		return p.toks[p.pos]
	}
	return plTok{}
}

func (p *plParser) peekAt(k int) plTok {
	if p.pos+k < len(p.toks) {
		return p.toks[p.pos+k]
	}
	return plTok{}
}

func (p *plParser) is(s string) bool {
	t := p.peek()
	return (t.kind == 'p' || t.kind == 'i') && t.s == s
}

func (p *plParser) accept(s string) bool {
	if p.is(s) {
		p.pos++
		return true
	}
	return false
}

func (p *plParser) expect(s string) {
	if !p.accept(s) {
		panic(fmt.Errorf("expected %q at %q", s, p.peek().s))
	}
}

var plTypes = map[string]bool{"def": true, "var": true, "long": true, "int": true, "double": true, "float": true, "boolean": true, "String": true, "Object": true}

// compilePainless parses src; a parse error means the script is outside
// the supported subset.
func compilePainless(src string) (body []plStmt, err error) {
	toks, err := plLex(src)
	if err != nil {
		return nil, err
	}
	p := &plParser{toks: toks, vars: map[string]bool{}}
	defer func() {
		if r := recover(); r != nil {
			body, err = nil, fmt.Errorf("%v", r)
		}
	}()
	for p.peek().kind != 0 {
		body = append(body, p.stmt())
	}
	return body, nil
}

func (p *plParser) block() []plStmt {
	if p.accept("{") {
		var out []plStmt
		for !p.accept("}") {
			if p.peek().kind == 0 {
				panic(fmt.Errorf("unterminated block"))
			}
			out = append(out, p.stmt())
		}
		return out
	}
	return []plStmt{p.stmt()}
}

func runStmts(ss []plStmt, env *plEnv) bool {
	for _, s := range ss {
		if !s(env) {
			return false
		}
	}
	return true
}

func (p *plParser) stmt() plStmt {
	t := p.peek()
	switch {
	case p.is("{"):
		b := p.block()
		return func(env *plEnv) bool { return runStmts(b, env) }
	case p.is(";"):
		p.pos++
		return func(*plEnv) bool { return true }
	case p.is("if"):
		p.pos++
		p.expect("(")
		c := p.expr()
		p.expect(")")
		then := p.block()
		var els []plStmt
		if p.accept("else") {
			els = p.block()
		}
		return func(env *plEnv) bool {
			if plTruth(c(env)) {
				return runStmts(then, env)
			}
			return runStmts(els, env)
		}
	case p.is("for"):
		p.pos++
		p.expect("(")
		if plTypes[p.peek().s] && p.peekAt(1).kind == 'i' {
			p.pos++
		}
		name := p.ident()
		p.vars[name] = true
		if !p.accept("in") {
			p.expect(":")
		}
		coll := p.expr()
		p.expect(")")
		body := p.block()
		return func(env *plEnv) bool {
			for _, x := range plIterate(coll(env)) {
				env.vars[name] = x
				if !runStmts(body, env) {
					return false
				}
			}
			return true
		}
	case p.is("return"):
		p.pos++
		if p.accept(";") {
			return func(env *plEnv) bool { return false }
		}
		e := p.expr()
		p.accept(";")
		return func(env *plEnv) bool { panic(plReturn{e(env)}) }
	case p.is("emit") && p.peekAt(1).s == "(":
		p.pos += 2
		e := p.expr()
		p.expect(")")
		p.accept(";")
		return func(env *plEnv) bool {
			if v := e(env); v != nil {
				env.emits = append(env.emits, v)
			}
			return true
		}
	case t.kind == 'i' && plTypes[t.s] && p.peekAt(1).kind == 'i':
		p.pos++
		name := p.ident()
		p.vars[name] = true
		var e plExpr = func(*plEnv) any { return nil }
		if p.accept("=") {
			e = p.expr()
		}
		p.accept(";")
		cast := plCast(t.s)
		return func(env *plEnv) bool { env.vars[name] = cast(e(env)); return true }
	case t.kind == 'i' && p.peekAt(1).s == "=" && p.peekAt(1).kind == 'p' && p.vars[t.s]:
		name := p.ident()
		p.expect("=")
		e := p.expr()
		p.accept(";")
		return func(env *plEnv) bool { env.vars[name] = e(env); return true }
	}
	if t.kind == 'i' {
		start := p.pos
		_, lv := p.postfixLV(p.primary())
		if asg := p.peek().s; lv != nil && p.peek().kind == 'p' && (asg == "=" || asg == "+=" || asg == "-=") {
			p.pos++
			rhs := p.expr()
			p.endStmt()
			return func(env *plEnv) bool {
				par, k := lv.target(env)
				v := rhs(env)
				if asg != "=" {
					v = plAddAssign(asg, lv.get(env, par, k), v)
				}
				lv.set(env, par, k, v)
				return true
			}
		}
		p.pos = start
		e := p.expr()
		p.endStmt()
		return func(env *plEnv) bool { e(env); return true }
	}
	panic(fmt.Errorf("unsupported statement at %q", t.s))
}

// endStmt ends an expression statement: ";", or the end of a block or
// of the script.
func (p *plParser) endStmt() {
	if !p.accept(";") && !p.is("}") && p.peek().kind != 0 {
		panic(fmt.Errorf("unsupported statement at %q", p.peek().s))
	}
}

func (p *plParser) ident() string {
	t := p.peek()
	if t.kind != 'i' {
		panic(fmt.Errorf("expected a name at %q", t.s))
	}
	p.pos++
	return t.s
}

func (p *plParser) expr() plExpr { return p.ternary() }

func (p *plParser) ternary() plExpr {
	c := p.or()
	if !p.accept("?") {
		return c
	}
	a := p.ternary()
	p.expect(":")
	b := p.ternary()
	return func(env *plEnv) any {
		if plTruth(c(env)) {
			return a(env)
		}
		return b(env)
	}
}

func (p *plParser) or() plExpr {
	l := p.and()
	for p.accept("||") {
		l0, r := l, p.and()
		l = func(env *plEnv) any { return plTruth(l0(env)) || plTruth(r(env)) }
	}
	return l
}

func (p *plParser) and() plExpr {
	l := p.cmp()
	for p.accept("&&") {
		l0, r := l, p.cmp()
		l = func(env *plEnv) any { return plTruth(l0(env)) && plTruth(r(env)) }
	}
	return l
}

func (p *plParser) cmp() plExpr {
	l := p.add()
	for {
		t := p.peek()
		if t.kind != 'p' {
			return l
		}
		switch t.s {
		case "==", "!=", "<", "<=", ">", ">=":
			p.pos++
			l0, r, op := l, p.add(), t.s
			l = func(env *plEnv) any { return plCompare(op, l0(env), r(env)) }
		default:
			return l
		}
	}
}

// add is + and -: numbers add, + with a string concatenates.
func (p *plParser) add() plExpr {
	l := p.mul()
	for p.is("+") || p.is("-") {
		op := p.peek().s
		p.pos++
		l0, r := l, p.mul()
		l = func(env *plEnv) any { return plAddAssign(op+"=", l0(env), r(env)) }
	}
	return l
}

// mul is *, / and %. The interpreter keeps numbers as float64, so / and
// % of two whole numbers truncate as Painless' long arithmetic does (a
// double that happens to be whole truncates too: an approximation).
func (p *plParser) mul() plExpr {
	l := p.unary()
	for p.is("*") || p.is("/") || p.is("%") {
		op := p.peek().s
		p.pos++
		l0, r := l, p.unary()
		l = func(env *plEnv) any {
			a, b := plNum(plNorm(l0(env))), plNum(plNorm(r(env)))
			whole := a == math.Trunc(a) && b == math.Trunc(b)
			switch op {
			case "*":
				return a * b
			case "/":
				if whole {
					if b == 0 {
						panic(fmt.Errorf("/ by zero"))
					}
					return math.Trunc(a / b)
				}
				return a / b
			}
			if whole && b == 0 {
				panic(fmt.Errorf("/ by zero"))
			}
			return math.Mod(a, b)
		}
	}
	return l
}

func (p *plParser) unary() plExpr {
	switch {
	case p.accept("!"):
		e := p.unary()
		return func(env *plEnv) any { return !plTruth(e(env)) }
	case p.accept("-"):
		e := p.unary()
		return func(env *plEnv) any { return -plNum(e(env)) }
	case p.is("(") && p.peekAt(1).kind == 'i' && plTypes[p.peekAt(1).s] && p.peekAt(2).s == ")":
		typ := p.peekAt(1).s
		p.pos += 3
		e := p.unary()
		cast := plCast(typ)
		return func(env *plEnv) any { return cast(e(env)) }
	}
	return p.postfix(p.primary())
}

func (p *plParser) primary() plExpr {
	t := p.peek()
	switch t.kind {
	case 'n':
		p.pos++
		f, err := strconv.ParseFloat(t.s, 64)
		if err != nil {
			panic(err)
		}
		return func(*plEnv) any { return f }
	case 's':
		p.pos++
		return func(*plEnv) any { return t.s }
	case 'p':
		if p.accept("(") {
			e := p.expr()
			p.expect(")")
			return e
		}
	case 'i':
		p.pos++
		switch t.s {
		case "null":
			return func(*plEnv) any { return nil }
		case "true", "false":
			b := t.s == "true"
			return func(*plEnv) any { return b }
		case "params":
			return func(env *plEnv) any { return plParams{env} }
		case "doc":
			return func(env *plEnv) any { return plDoc{env} }
		case "ctx":
			return func(env *plEnv) any { return plCtx{env} }
		case "Collections":
			p.expect(".")
			m := p.ident()
			p.expect("(")
			switch m {
			case "singleton", "singletonList":
				a := p.expr()
				p.expect(")")
				return func(env *plEnv) any { return []any{a(env)} }
			case "emptyList":
				p.expect(")")
				return func(env *plEnv) any { return []any{} }
			}
			panic(fmt.Errorf("unsupported Collections.%s", m))
		case "Instant":
			p.expect(".")
			m := p.ident()
			p.expect("(")
			a := p.expr()
			p.expect(")")
			switch m {
			case "parse":
				return func(env *plEnv) any {
					s, ok := a(env).(string)
					if !ok {
						panic(fmt.Errorf("Instant.parse of a non-string"))
					}
					t, ok := parseESDate(s)
					if !ok {
						panic(fmt.Errorf("Text '%s' could not be parsed", s))
					}
					return plInstant(t.UnixMilli())
				}
			case "ofEpochMilli":
				return func(env *plEnv) any { return plInstant(int64(plNum(a(env)))) }
			}
			panic(fmt.Errorf("unsupported Instant.%s", m))
		case "System":
			p.expect(".")
			if p.ident() != "currentTimeMillis" {
				panic(fmt.Errorf("unsupported System method"))
			}
			p.expect("(")
			p.expect(")")
			return func(env *plEnv) any {
				if env.e.now != 0 {
					return float64(env.e.now)
				}
				return float64(time.Now().UnixMilli())
			}
		}
		name := t.s
		if !p.vars[name] {
			panic(fmt.Errorf("cannot resolve symbol [%s]", name))
		}
		return func(env *plEnv) any {
			v, ok := env.vars[name]
			if !ok {
				panic(fmt.Errorf("unknown variable [%s]", name))
			}
			return v
		}
	}
	panic(fmt.Errorf("unsupported expression at %q", t.s))
}

func (p *plParser) postfix(e plExpr) plExpr {
	e, _ = p.postfixLV(e)
	return e
}

// plLV is an assignable place: a local (parent nil), e[k] or e.name.
type plLV struct {
	parent plExpr
	key    plExpr
	dot    bool
	local  string
}

// target evaluates the parent and the key.
func (lv *plLV) target(env *plEnv) (any, any) {
	if lv.parent == nil {
		return nil, lv.local
	}
	return lv.parent(env), lv.key(env)
}

func (lv *plLV) get(env *plEnv, par, k any) any {
	switch {
	case lv.parent == nil:
		return env.vars[lv.local]
	case lv.dot:
		return plField(env, par, k.(string))
	}
	return plIndex(env, par, k)
}

func (lv *plLV) set(env *plEnv, par, k, v any) {
	if lv.parent == nil {
		env.vars[lv.local] = v
		return
	}
	plSet(env, par, k, v)
}

// postfixLV parses the accessors after a primary. It also returns the
// place the expression denotes, when it is one (for assignment and for
// the list mutators, which write the new list back).
func (p *plParser) postfixLV(e plExpr) (plExpr, *plLV) {
	var lv *plLV
	if t := p.toks[p.pos-1]; t.kind == 'i' && p.vars[t.s] && (p.pos < 2 || p.toks[p.pos-2].s != ".") {
		lv = &plLV{local: t.s}
	}
	for {
		switch {
		case p.accept("["):
			k := p.expr()
			p.expect("]")
			e0 := e
			e = func(env *plEnv) any { return plIndex(env, e0(env), k(env)) }
			lv = &plLV{parent: e0, key: k}
		case p.accept("."):
			name := p.ident()
			if p.accept("(") {
				var args []plExpr
				for !p.accept(")") {
					args = append(args, p.expr())
					p.accept(",")
				}
				e0 := e
				eval := func(env *plEnv) []any {
					vals := make([]any, len(args))
					for i, a := range args {
						vals[i] = a(env)
					}
					return vals
				}
				if place := lv; place != nil && plListMutators[name] {
					e = func(env *plEnv) any {
						par, k := place.target(env)
						cur := place.get(env, par, k)
						l, ok := cur.([]any)
						if !ok {
							return plCall(env, cur, name, eval(env))
						}
						nl, ret := plMutateList(l, name, eval(env))
						place.set(env, par, k, nl)
						return ret
					}
				} else {
					e = func(env *plEnv) any { return plCall(env, e0(env), name, eval(env)) }
				}
				lv = nil
			} else {
				e0 := e
				e = func(env *plEnv) any { return plField(env, e0(env), name) }
				lv = &plLV{parent: e0, key: func(*plEnv) any { return name }, dot: true}
			}
		default:
			return e, lv
		}
	}
}

// ---------------- runtime ----------------

type plParams struct{ env *plEnv }
type plDoc struct{ env *plEnv }
type plCtx struct{ env *plEnv }
type plDocField struct{ vals []any }
type plInstant int64

func plTruth(v any) bool {
	b, ok := v.(bool)
	if !ok {
		panic(fmt.Errorf("not a boolean: %v", v))
	}
	return b
}

func plNum(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			panic(err)
		}
		return f
	case plInstant:
		return float64(x)
	case int:
		return float64(x)
	case int64:
		return float64(x)
	case bool, string, nil:
	}
	panic(fmt.Errorf("not a number: %v", v))
}

// plNorm turns decoded JSON numbers into float64.
func plNorm(v any) any {
	if n, ok := v.(json.Number); ok {
		f, err := n.Float64()
		if err == nil {
			return f
		}
	}
	return v
}

func plCast(typ string) func(any) any {
	switch typ {
	case "long", "int":
		return func(v any) any {
			if v == nil {
				panic(fmt.Errorf("cannot cast null to %s", typ))
			}
			return math.Trunc(plNum(v))
		}
	case "double", "float":
		return func(v any) any { return plNum(v) }
	case "String":
		return func(v any) any {
			if v == nil {
				return nil
			}
			if s, ok := v.(string); ok {
				return s
			}
			panic(fmt.Errorf("cannot cast %v to String", v))
		}
	case "boolean":
		return func(v any) any { return plTruth(v) }
	}
	return func(v any) any { return v }
}

func plCompare(op string, a, b any) any {
	a, b = plNorm(a), plNorm(b)
	if ia, ok := a.(plInstant); ok {
		a = float64(ia)
	}
	if ib, ok := b.(plInstant); ok {
		b = float64(ib)
	}
	switch op {
	case "==":
		return plEqual(a, b)
	case "!=":
		return !plEqual(a, b)
	}
	if sa, ok := a.(string); ok {
		sb, ok := b.(string)
		if !ok {
			panic(fmt.Errorf("cannot compare %v and %v", a, b))
		}
		c := strings.Compare(sa, sb)
		switch op {
		case "<":
			return c < 0
		case "<=":
			return c <= 0
		case ">":
			return c > 0
		}
		return c >= 0
	}
	x, y := plNum(a), plNum(b)
	switch op {
	case "<":
		return x < y
	case "<=":
		return x <= y
	case ">":
		return x > y
	}
	return x >= y
}

func plEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if fa, ok := a.(float64); ok {
		fb, ok := b.(float64)
		return ok && fa == fb
	}
	switch a.(type) {
	case string, bool:
		return a == b
	}
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return string(ja) == string(jb)
}

func plIterate(v any) []any {
	switch x := v.(type) {
	case []any:
		return x
	case plDocField:
		return x.vals
	case nil:
		panic(fmt.Errorf("cannot iterate over null"))
	}
	panic(fmt.Errorf("cannot iterate over %T", v))
}

func plIndex(env *plEnv, v, k any) any {
	switch x := v.(type) {
	case plCtx:
		key, _ := k.(string)
		return plField(env, x, key)
	case plParams:
		key, _ := k.(string)
		return plParamValue(x.env, key)
	case plDoc:
		key, _ := k.(string)
		return plDocField{vals: env.e.docValues(env.d, key)}
	case map[string]any:
		key, ok := k.(string)
		if !ok {
			panic(fmt.Errorf("map key must be a string"))
		}
		return plNorm(x[key])
	case []any:
		i := int(plNum(k))
		if i < 0 || i >= len(x) {
			panic(fmt.Errorf("index %d out of bounds", i))
		}
		return plNorm(x[i])
	case plDocField:
		i := int(plNum(k))
		if i < 0 || i >= len(x.vals) {
			panic(fmt.Errorf("index %d out of bounds", i))
		}
		return x.vals[i]
	case nil:
		panic(fmt.Errorf("cannot index null"))
	}
	panic(fmt.Errorf("cannot index %T", v))
}

func plParamValue(env *plEnv, key string) any {
	if key == "_source" && env.d != nil {
		return map[string]any(env.d.src)
	}
	return plNorm(env.params[key])
}

func plField(env *plEnv, v any, name string) any {
	switch x := v.(type) {
	case plParams:
		return plParamValue(x.env, name)
	case plCtx:
		switch name {
		case "_source":
			if x.env.src == nil {
				panic(fmt.Errorf("ctx._source outside an update script"))
			}
			return x.env.src
		case "op":
			return x.env.op
		}
	case plDocField:
		switch name {
		case "value":
			if len(x.vals) == 0 {
				panic(fmt.Errorf("A document doesn't have a value for a field!"))
			}
			return x.vals[0]
		case "empty":
			return len(x.vals) == 0
		case "length":
			return float64(len(x.vals))
		}
	case map[string]any:
		return plNorm(x[name])
	case []any:
		switch name {
		case "length":
			return float64(len(x))
		case "empty":
			return len(x) == 0
		}
	case nil:
		panic(fmt.Errorf("cannot access [%s] of null", name))
	}
	panic(fmt.Errorf("unsupported field [%s] of %T", name, v))
}

func plCall(env *plEnv, v any, name string, args []any) any {
	arg := func(i int) any {
		if i >= len(args) {
			panic(fmt.Errorf("%s: missing argument", name))
		}
		return args[i]
	}
	switch x := v.(type) {
	case plDoc:
		if name == "containsKey" {
			f, _ := arg(0).(string)
			return env.e.fields[f] != nil || env.e.runtime[f] != nil
		}
	case plDocField:
		switch name {
		case "size":
			return float64(len(x.vals))
		case "isEmpty":
			return len(x.vals) == 0
		case "getValue":
			return plField(env, x, "value")
		case "get":
			return plIndex(env, x, arg(0))
		}
	case map[string]any:
		switch name {
		case "size":
			return float64(len(x))
		case "isEmpty":
			return len(x) == 0
		case "containsKey":
			k, _ := arg(0).(string)
			_, ok := x[k]
			return ok
		case "get":
			return plIndex(env, x, arg(0))
		case "remove":
			k, _ := arg(0).(string)
			old := x[k]
			delete(x, k)
			return plNorm(old)
		case "put":
			k, _ := arg(0).(string)
			old := x[k]
			x[k] = plStore(arg(1))
			return plNorm(old)
		}
	case []any:
		switch name {
		case "size":
			return float64(len(x))
		case "isEmpty":
			return len(x) == 0
		case "contains":
			for _, y := range x {
				if plEqual(plNorm(y), plNorm(arg(0))) {
					return true
				}
			}
			return false
		case "get":
			return plIndex(env, x, arg(0))
		}
	case string:
		switch name {
		case "toLowerCase":
			return strings.ToLower(x)
		case "toUpperCase":
			return strings.ToUpper(x)
		case "length":
			return float64(len(x))
		case "isEmpty":
			return x == ""
		case "equals":
			return plEqual(x, arg(0))
		case "startsWith":
			s, _ := arg(0).(string)
			return strings.HasPrefix(x, s)
		case "endsWith":
			s, _ := arg(0).(string)
			return strings.HasSuffix(x, s)
		case "contains":
			s, _ := arg(0).(string)
			return strings.Contains(x, s)
		case "trim":
			return strings.TrimSpace(x)
		}
	case float64:
		// a date doc value (epoch millis) as a ZonedDateTime
		switch name {
		case "toInstant":
			return plInstant(int64(x))
		case "toEpochMilli", "getMillis":
			return x
		}
	case plInstant:
		switch name {
		case "toEpochMilli":
			return float64(x)
		case "plusMillis":
			return plInstant(int64(x) + int64(plNum(arg(0))))
		case "minusMillis":
			return plInstant(int64(x) - int64(plNum(arg(0))))
		case "toString":
			return javaInstant(time.UnixMilli(int64(x)).UTC())
		case "isBefore":
			return int64(x) < int64(plNum(arg(0)))
		case "isAfter":
			return int64(x) > int64(plNum(arg(0)))
		}
	case nil:
		panic(fmt.Errorf("cannot invoke [%s] on null", name))
	}
	panic(fmt.Errorf("unsupported method [%s] of %T", name, v))
}

// painlessDocScript runs a compiled script over one document: its emitted
// values, else its return value. A runtime error yields no value.
func painlessDocScript(body []plStmt, params map[string]any) docScript {
	return func(e *esEnv, d *esDoc) (out []any) {
		env := &plEnv{e: e, d: d, params: params, vars: map[string]any{}}
		defer func() {
			if r := recover(); r != nil {
				if ret, ok := r.(plReturn); ok {
					out = env.emits
					if len(out) == 0 && ret.v != nil {
						out = []any{plOut(ret.v)}
					}
					return
				}
				out = nil
			}
		}()
		runStmts(body, env)
		for i := range env.emits {
			env.emits[i] = plOut(env.emits[i])
		}
		return env.emits
	}
}

// plOut is a script value as a doc value: instants as epoch millis.
func plOut(v any) any {
	switch x := v.(type) {
	case plInstant:
		return float64(x)
	case json.Number:
		return plNorm(x)
	}
	return v
}

// ---------------- update scripts ----------------

// plListMutators change a list; postfixLV writes the new list back to
// the place it came from (a Go slice cannot shrink in place).
var plListMutators = map[string]bool{"removeAll": true, "add": true, "addAll": true, "clear": true}

func plMutateList(l []any, name string, args []any) ([]any, any) {
	arg := func(i int) any {
		if i >= len(args) {
			panic(fmt.Errorf("%s: missing argument", name))
		}
		return args[i]
	}
	switch name {
	case "removeAll":
		rm := plIterate(arg(0))
		var keep []any
		for _, x := range l {
			drop := false
			for _, y := range rm {
				if plEqual(plNorm(x), plNorm(y)) {
					drop = true
					break
				}
			}
			if !drop {
				keep = append(keep, x)
			}
		}
		if keep == nil {
			keep = []any{}
		}
		return keep, len(keep) != len(l)
	case "add":
		return append(l, plStore(arg(0))), true
	case "addAll":
		add := plIterate(arg(0))
		out := l
		for _, x := range add {
			out = append(out, plStore(x))
		}
		return out, len(add) > 0
	case "clear":
		return []any{}, nil
	}
	panic(fmt.Errorf("unsupported method [%s]", name))
}

// plStore is a script value as stored in a source: numbers as JSON
// numbers, instants as their string.
func plStore(v any) any {
	switch x := v.(type) {
	case float64:
		return jsonNum(x)
	case plInstant:
		return javaInstant(time.UnixMilli(int64(x)).UTC())
	case plParams, plDoc, plCtx, plDocField:
		panic(fmt.Errorf("cannot store %T", v))
	}
	return v
}

func plSet(env *plEnv, par, k, v any) {
	switch x := par.(type) {
	case map[string]any:
		key, ok := k.(string)
		if !ok {
			panic(fmt.Errorf("map key must be a string"))
		}
		x[key] = plStore(v)
		return
	case []any:
		i := int(plNum(k))
		if i < 0 || i >= len(x) {
			panic(fmt.Errorf("index %d out of bounds", i))
		}
		x[i] = plStore(v)
		return
	case plCtx:
		switch k {
		case "op":
			op, ok := v.(string)
			if !ok {
				panic(fmt.Errorf("ctx.op must be a string"))
			}
			env.op = op
			return
		case "_source":
			m, ok := v.(map[string]any)
			if !ok {
				panic(fmt.Errorf("ctx._source must be a map"))
			}
			env.src = m
			return
		}
	case nil:
		panic(fmt.Errorf("cannot set [%v] of null", k))
	}
	panic(fmt.Errorf("cannot set [%v] of %T", k, par))
}

// plAddAssign is x += v and x -= v: numbers add, strings concatenate.
func plAddAssign(op string, cur, v any) any {
	cur, v = plNorm(cur), plNorm(v)
	if s, ok := cur.(string); ok && op == "+=" {
		if v == nil {
			return s + "null"
		}
		if f, ok := v.(float64); ok {
			return s + strconv.FormatFloat(f, 'f', -1, 64)
		}
		return s + fmt.Sprint(v)
	}
	if cur == nil {
		panic(fmt.Errorf("null_pointer: %s on null", op))
	}
	if op == "-=" {
		return plNum(cur) - plNum(v)
	}
	return plNum(cur) + plNum(v)
}

// plCompiled caches compiled update scripts by normalized source (an
// _update_by_query runs one per document).
var plCompiled struct {
	sync.Mutex
	m map[string]plCompileResult
}

type plCompileResult struct {
	body []plStmt
	err  error
}

func compilePainlessCached(src string) ([]plStmt, error) {
	plCompiled.Lock()
	r, ok := plCompiled.m[src]
	plCompiled.Unlock()
	if ok {
		return r.body, r.err
	}
	body, err := compilePainless(src)
	plCompiled.Lock()
	if plCompiled.m == nil || len(plCompiled.m) >= 512 {
		plCompiled.m = map[string]plCompileResult{}
	}
	plCompiled.m[src] = plCompileResult{body, err}
	plCompiled.Unlock()
	return body, err
}

// painlessUpdateScript interprets an update script over src, with ctx.op
// starting as op. ok is false when the script is outside the subset; a
// runtime error is OpenSearch's 400.
func painlessUpdateScript(s *scriptSpec, src map[string]any, op string) (_ map[string]any, _ string, ok bool, _ *esError) {
	body, err := compilePainlessCached(s.source)
	if err != nil {
		return nil, "", false, nil
	}
	env := &plEnv{params: s.params, vars: map[string]any{}, src: src, op: op}
	var rerr *esError
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(plReturn); !ok {
					rerr = plRuntimeError(s.source, r)
				}
			}
		}()
		runStmts(body, env)
	}()
	if rerr != nil {
		return nil, "", true, rerr
	}
	return env.src, env.op, true, nil
}

// plRuntimeError is OpenSearch's error for a script that fails while
// running (pinned against OpenSearch 3.10.1).
func plRuntimeError(src string, cause any) *esError {
	msg := fmt.Sprint(cause)
	typ := "illegal_argument_exception"
	if strings.Contains(msg, "null") {
		typ = "null_pointer_exception"
	}
	se := esErr(400, "script_exception", "runtime error").with("script", truncate(src, 200)).with("lang", "painless")
	se.Cause = esErr(400, typ, "%s", msg)
	e := esErr(400, "illegal_argument_exception", "failed to execute script")
	e.Cause = se
	return e
}
