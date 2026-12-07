package brief

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// A small Painless interpreter for doc-value scripts (runtime fields,
// script sorts and queries), DETAILED_DESIGN §20.7. It covers the subset
// Kibana's telemetry and Fleet scripts are written in: null-guarded
// navigation of params._source and doc values ending in emit or return.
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
			case "==", "!=", "<=", ">=", "&&", "||":
				out = append(out, plTok{'p', two})
				i += 2
				continue
			}
			if !strings.ContainsRune("(){}[];,.!<>=?:-", rune(c)) {
				return nil, fmt.Errorf("unsupported character %q", c)
			}
			out = append(out, plTok{'p', string(c)})
			i++
		}
	}
	return out, nil
}

// plEnv is one evaluation: the document, the script's params, locals.
type plEnv struct {
	e      *esEnv
	d      *esDoc
	params map[string]any
	vars   map[string]any
	emits  []any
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
	panic(fmt.Errorf("unsupported statement at %q", t.s))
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
	l := p.unary()
	for {
		t := p.peek()
		if t.kind != 'p' {
			return l
		}
		switch t.s {
		case "==", "!=", "<", "<=", ">", ">=":
			p.pos++
			l0, r, op := l, p.unary(), t.s
			l = func(env *plEnv) any { return plCompare(op, l0(env), r(env)) }
		default:
			return l
		}
	}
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
	for {
		switch {
		case p.accept("["):
			k := p.expr()
			p.expect("]")
			e0 := e
			e = func(env *plEnv) any { return plIndex(env, e0(env), k(env)) }
		case p.accept("."):
			name := p.ident()
			if p.accept("(") {
				var args []plExpr
				for !p.accept(")") {
					args = append(args, p.expr())
					p.accept(",")
				}
				e0 := e
				e = func(env *plEnv) any {
					vals := make([]any, len(args))
					for i, a := range args {
						vals[i] = a(env)
					}
					return plCall(env, e0(env), name, vals)
				}
			} else {
				e0 := e
				e = func(env *plEnv) any { return plField(env, e0(env), name) }
			}
		default:
			return e
		}
	}
}

// ---------------- runtime ----------------

type plParams struct{ env *plEnv }
type plDoc struct{ env *plEnv }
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
	if key == "_source" {
		return map[string]any(env.d.src)
	}
	return plNorm(env.params[key])
}

func plField(env *plEnv, v any, name string) any {
	switch x := v.(type) {
	case plParams:
		return plParamValue(x.env, name)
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
		if name == "length" {
			return float64(len(x))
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
