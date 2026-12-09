package brief

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// Aggregation scripts: the expressions bucket_script and bucket_selector
// evaluate over params (OSD's TSVB "math" and filter-ratio panels, and
// hand-written ones), and the one-line doc-value scripts OSD's scripted
// fields send as terms/histogram scripts, such as the logs sample's
// hour_of_day, doc['timestamp'].value.getHour(). It is a small expression
// language with Painless' arithmetic:
//
//	[return] e [;]
//	e: literals, params.x, params['x'], doc['f'].value, doc['f'].size(),
//	   doc['f'].empty, Math.f(...), ZonedDateTime getters (getHour, ...),
//	   + - * / % (integer division of integers), comparisons, && || !,
//	   c ? a : b, (int|long|double|float) e
//
// Integers are int64 and doubles float64, as in Painless.

type aggExpr func(env *aggScriptEnv) (any, error)

type aggScriptEnv struct {
	params map[string]any
	doc    func(field string) aggDocField
	score  float64 // _score, in a script_score script
}

// aggScriptFuncs are top-level functions engines add to the language
// (the k-NN plugin's vector functions, os_knn_query.go).
var aggScriptFuncs = map[string]func(name string, args []any) (any, error){}

type aggDocField struct {
	vals []any
	typ  string
}

var errAggScriptNull = fmt.Errorf("null value")

// compileAggScript parses source; a script object's params are returned too.
func compileAggScript(v any) (aggExpr, map[string]any, error) {
	var src string
	bare := false // lang expression: variables and functions are bare names
	params := map[string]any{}
	switch x := v.(type) {
	case string:
		src = x
	case map[string]any:
		src, _ = x["source"].(string)
		if src == "" {
			src, _ = x["inline"].(string)
		}
		if lang, _ := x["lang"].(string); lang != "" && lang != "painless" && lang != "expression" {
			return nil, nil, fmt.Errorf("unsupported script language [%s]", lang)
		}
		bare = x["lang"] == "expression"
		if p, ok := x["params"].(map[string]any); ok {
			params = p
		}
	default:
		return nil, nil, fmt.Errorf("bad script")
	}
	p := &aggScriptParser{src: strings.TrimSpace(src), bare: bare}
	p.lex()
	if p.err != nil {
		return nil, nil, p.err
	}
	if p.peekIs("return") {
		p.pos++
	}
	e := p.expr()
	p.accept(";")
	if p.err == nil && p.pos < len(p.toks) {
		p.err = fmt.Errorf("unexpected [%s]", p.toks[p.pos].s)
	}
	if p.err != nil {
		return nil, nil, p.err
	}
	return e, params, nil
}

// aggDocScript is a doc-values script from compileAggScript, for the aggs'
// valuesFn.
func aggDocScript(v any) (docScript, error) {
	e, params, err := compileAggScript(v)
	if err != nil {
		return nil, err
	}
	return func(env *esEnv, d *esDoc) []any {
		r, err := e(&aggScriptEnv{params: params, doc: func(f string) aggDocField {
			typ := ""
			if fd := env.field(f); fd != nil {
				typ = fd.Type
			}
			return aggDocField{vals: env.docValues(d, f), typ: typ}
		}})
		if err != nil || r == nil {
			return nil
		}
		switch x := r.(type) {
		case int64:
			return []any{float64(x)}
		case time.Time:
			return []any{float64(x.UnixMilli())}
		}
		return []any{r}
	}, nil
}

type aggTok struct {
	kind byte // 'n' number, 's' string, 'i' ident, 'p' punctuation
	s    string
}

type aggScriptParser struct {
	bare bool // Lucene expression: count, not params.count; abs(x), not Math.abs(x)
	src  string
	toks []aggTok
	pos  int
	err  error
}

func (p *aggScriptParser) lex() {
	s := p.src
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c >= '0' && c <= '9' || c == '.' && i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9':
			j := i
			for j < len(s) && (s[j] >= '0' && s[j] <= '9' || s[j] == '.' || s[j] == 'e' || s[j] == 'E' ||
				(s[j] == '-' || s[j] == '+') && (s[j-1] == 'e' || s[j-1] == 'E')) {
				j++
			}
			num := s[i:j]
			for j < len(s) && strings.ContainsRune("lLdDfF", rune(s[j])) {
				if s[j] == 'd' || s[j] == 'D' || s[j] == 'f' || s[j] == 'F' {
					if !strings.ContainsAny(num, ".eE") {
						num += ".0"
					}
				}
				j++
			}
			p.toks = append(p.toks, aggTok{'n', num})
			i = j
		case c == '\'' || c == '"':
			j := i + 1
			var b strings.Builder
			for j < len(s) && s[j] != c {
				if s[j] == '\\' && j+1 < len(s) {
					j++
				}
				b.WriteByte(s[j])
				j++
			}
			if j >= len(s) {
				p.err = fmt.Errorf("unterminated string")
				return
			}
			p.toks = append(p.toks, aggTok{'s', b.String()})
			i = j + 1
		case c == '_' || c == '$' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z':
			j := i
			for j < len(s) && (s[j] == '_' || s[j] == '$' || s[j] >= 'a' && s[j] <= 'z' || s[j] >= 'A' && s[j] <= 'Z' || s[j] >= '0' && s[j] <= '9') {
				j++
			}
			p.toks = append(p.toks, aggTok{'i', s[i:j]})
			i = j
		default:
			two := ""
			if i+1 < len(s) {
				two = s[i : i+2]
			}
			switch two {
			case "==", "!=", "<=", ">=", "&&", "||":
				p.toks = append(p.toks, aggTok{'p', two})
				i += 2
				continue
			}
			if !strings.ContainsRune("+-*/%<>!?:()[].,;", rune(c)) {
				p.err = fmt.Errorf("unexpected character [%c]", c)
				return
			}
			p.toks = append(p.toks, aggTok{'p', string(c)})
			i++
		}
	}
}

func (p *aggScriptParser) peekIs(s string) bool {
	return p.pos < len(p.toks) && p.toks[p.pos].s == s && p.toks[p.pos].kind != 's'
}

func (p *aggScriptParser) accept(s string) bool {
	if p.peekIs(s) {
		p.pos++
		return true
	}
	return false
}

func (p *aggScriptParser) expect(s string) {
	if !p.accept(s) && p.err == nil {
		p.err = fmt.Errorf("expected [%s]", s)
	}
}

func (p *aggScriptParser) expr() aggExpr {
	c := p.or()
	if p.accept("?") {
		a := p.expr()
		p.expect(":")
		b := p.expr()
		return func(env *aggScriptEnv) (any, error) {
			v, err := c(env)
			if err != nil {
				return nil, err
			}
			if t, _ := v.(bool); t {
				return a(env)
			}
			return b(env)
		}
	}
	return c
}

func (p *aggScriptParser) or() aggExpr {
	l := p.and()
	for p.accept("||") {
		a, b := l, p.and()
		l = func(env *aggScriptEnv) (any, error) {
			x, err := a(env)
			if err != nil {
				return nil, err
			}
			if t, _ := x.(bool); t {
				return true, nil
			}
			y, err := b(env)
			t, _ := y.(bool)
			return t, err
		}
	}
	return l
}

func (p *aggScriptParser) and() aggExpr {
	l := p.cmp()
	for p.accept("&&") {
		a, b := l, p.cmp()
		l = func(env *aggScriptEnv) (any, error) {
			x, err := a(env)
			if err != nil {
				return nil, err
			}
			if t, _ := x.(bool); !t {
				return false, nil
			}
			y, err := b(env)
			t, _ := y.(bool)
			return t, err
		}
	}
	return l
}

func (p *aggScriptParser) cmp() aggExpr {
	l := p.add()
	for _, op := range []string{"==", "!=", "<=", ">=", "<", ">"} {
		if p.accept(op) {
			a, b, op := l, p.add(), op
			return func(env *aggScriptEnv) (any, error) {
				x, err := a(env)
				if err != nil {
					return nil, err
				}
				y, err := b(env)
				if err != nil {
					return nil, err
				}
				if op == "==" || op == "!=" {
					eq := fmt.Sprint(aggNumNorm(x)) == fmt.Sprint(aggNumNorm(y))
					return eq == (op == "=="), nil
				}
				fx, ok1 := aggF(x)
				fy, ok2 := aggF(y)
				if !ok1 || !ok2 {
					return nil, errAggScriptNull
				}
				switch op {
				case "<":
					return fx < fy, nil
				case "<=":
					return fx <= fy, nil
				case ">":
					return fx > fy, nil
				}
				return fx >= fy, nil
			}
		}
	}
	return l
}

func (p *aggScriptParser) add() aggExpr {
	l := p.mul()
	for {
		var op string
		switch {
		case p.accept("+"):
			op = "+"
		case p.accept("-"):
			op = "-"
		default:
			return l
		}
		l = aggArith(op, l, p.mul())
	}
}

func (p *aggScriptParser) mul() aggExpr {
	l := p.unary()
	for {
		var op string
		switch {
		case p.accept("*"):
			op = "*"
		case p.accept("/"):
			op = "/"
		case p.accept("%"):
			op = "%"
		default:
			return l
		}
		l = aggArith(op, l, p.unary())
	}
}

func aggArith(op string, a, b aggExpr) aggExpr {
	return func(env *aggScriptEnv) (any, error) {
		x, err := a(env)
		if err != nil {
			return nil, err
		}
		y, err := b(env)
		if err != nil {
			return nil, err
		}
		if op == "+" {
			if xs, ok := x.(string); ok {
				return xs + scalarString(aggNumNorm(y)), nil
			}
			if ys, ok := y.(string); ok {
				return scalarString(aggNumNorm(x)) + ys, nil
			}
		}
		xi, xInt := x.(int64)
		yi, yInt := y.(int64)
		if xInt && yInt {
			switch op {
			case "+":
				return xi + yi, nil
			case "-":
				return xi - yi, nil
			case "*":
				return xi * yi, nil
			case "/", "%":
				if yi == 0 {
					return nil, fmt.Errorf("/ by zero")
				}
				if op == "/" {
					return xi / yi, nil
				}
				return xi % yi, nil
			}
		}
		fx, ok1 := aggF(x)
		fy, ok2 := aggF(y)
		if !ok1 || !ok2 {
			return nil, errAggScriptNull
		}
		switch op {
		case "+":
			return fx + fy, nil
		case "-":
			return fx - fy, nil
		case "*":
			return fx * fy, nil
		case "/":
			return fx / fy, nil
		}
		return math.Mod(fx, fy), nil
	}
}

func (p *aggScriptParser) unary() aggExpr {
	switch {
	case p.accept("-"):
		e := p.unary()
		return func(env *aggScriptEnv) (any, error) {
			v, err := e(env)
			if err != nil {
				return nil, err
			}
			switch x := v.(type) {
			case int64:
				return -x, nil
			case float64:
				return -x, nil
			}
			return nil, errAggScriptNull
		}
	case p.accept("!"):
		e := p.unary()
		return func(env *aggScriptEnv) (any, error) {
			v, err := e(env)
			t, _ := v.(bool)
			return !t, err
		}
	case p.peekIs("(") && p.pos+2 < len(p.toks) && p.toks[p.pos+2].s == ")" &&
		strings.Contains(" int long double float short byte Integer Long Double Float ", " "+p.toks[p.pos+1].s+" "):
		typ := p.toks[p.pos+1].s
		p.pos += 3
		e := p.unary()
		return func(env *aggScriptEnv) (any, error) {
			v, err := e(env)
			if err != nil {
				return nil, err
			}
			f, ok := aggF(v)
			if !ok {
				return nil, errAggScriptNull
			}
			switch typ {
			case "double", "float", "Double", "Float":
				return f, nil
			}
			return int64(f), nil
		}
	}
	return p.postfix(p.primary())
}

func (p *aggScriptParser) primary() aggExpr {
	if p.pos >= len(p.toks) {
		if p.err == nil {
			p.err = fmt.Errorf("unexpected end of script")
		}
		return nil
	}
	t := p.toks[p.pos]
	p.pos++
	switch t.kind {
	case 'n':
		if !strings.ContainsAny(t.s, ".eE") {
			n, err := strconv.ParseInt(t.s, 10, 64)
			if err != nil {
				p.err = err
			}
			return func(*aggScriptEnv) (any, error) { return n, nil }
		}
		f, err := strconv.ParseFloat(t.s, 64)
		if err != nil {
			p.err = err
		}
		return func(*aggScriptEnv) (any, error) { return f, nil }
	case 's':
		return func(*aggScriptEnv) (any, error) { return t.s, nil }
	case 'i':
		switch t.s {
		case "true", "false":
			b := t.s == "true"
			return func(*aggScriptEnv) (any, error) { return b, nil }
		case "null":
			return func(*aggScriptEnv) (any, error) { return nil, nil }
		case "params":
			return func(env *aggScriptEnv) (any, error) { return env.params, nil }
		case "doc":
			return func(env *aggScriptEnv) (any, error) { return env, nil }
		case "Math":
			return func(*aggScriptEnv) (any, error) { return aggMathNS{}, nil }
		case "_score":
			return func(env *aggScriptEnv) (any, error) { return env.score, nil }
		}
		if fn := aggScriptFuncs[t.s]; fn != nil && p.accept("(") {
			var args []aggExpr
			for !p.accept(")") && p.err == nil {
				args = append(args, p.expr())
				if !p.peekIs(")") {
					p.expect(",")
				}
			}
			name := t.s
			return func(env *aggScriptEnv) (any, error) {
				av := make([]any, len(args))
				for i, a := range args {
					v, err := a(env)
					if err != nil {
						return nil, err
					}
					av[i] = v
				}
				return fn(name, av)
			}
		}
		if p.bare && p.accept("(") {
			var args []aggExpr
			for !p.accept(")") && p.err == nil {
				args = append(args, p.expr())
				if !p.peekIs(")") {
					p.expect(",")
				}
			}
			name := t.s
			if name == "ln" {
				name = "log"
			}
			return func(env *aggScriptEnv) (any, error) {
				av := make([]any, len(args))
				for i, a := range args {
					v, err := a(env)
					if err != nil {
						return nil, err
					}
					av[i] = v
				}
				return aggCall(aggMathNS{}, name, av)
			}
		}
		if p.bare {
			name := t.s
			return func(env *aggScriptEnv) (any, error) {
				v, ok := env.params[name]
				if !ok {
					return nil, fmt.Errorf("unknown variable [%s]", name)
				}
				return v, nil
			}
		}
		p.err = fmt.Errorf("unknown variable [%s]", t.s)
		return nil
	}
	if t.s == "(" {
		e := p.expr()
		p.expect(")")
		return e
	}
	if p.err == nil {
		p.err = fmt.Errorf("unexpected [%s]", t.s)
	}
	return nil
}

type aggMathNS struct{}

func (p *aggScriptParser) postfix(e aggExpr) aggExpr {
	for p.err == nil {
		switch {
		case p.accept("["):
			k := p.expr()
			p.expect("]")
			base := e
			e = func(env *aggScriptEnv) (any, error) {
				v, err := base(env)
				if err != nil {
					return nil, err
				}
				key, err := k(env)
				if err != nil {
					return nil, err
				}
				return aggMember(v, key)
			}
		case p.accept("."):
			if p.pos >= len(p.toks) || p.toks[p.pos].kind != 'i' {
				p.err = fmt.Errorf("expected a name after [.]")
				return e
			}
			name := p.toks[p.pos].s
			p.pos++
			base := e
			if p.accept("(") {
				var args []aggExpr
				for !p.accept(")") && p.err == nil {
					args = append(args, p.expr())
					if !p.peekIs(")") {
						p.expect(",")
					}
				}
				e = func(env *aggScriptEnv) (any, error) {
					v, err := base(env)
					if err != nil {
						return nil, err
					}
					var av []any
					for _, a := range args {
						x, err := a(env)
						if err != nil {
							return nil, err
						}
						av = append(av, x)
					}
					return aggCall(v, name, av)
				}
			} else {
				e = func(env *aggScriptEnv) (any, error) {
					v, err := base(env)
					if err != nil {
						return nil, err
					}
					return aggMember(v, name)
				}
			}
		default:
			return e
		}
	}
	return e
}

// aggMember is v[key] / v.key.
func aggMember(v, key any) (any, error) {
	switch x := v.(type) {
	case map[string]any:
		return aggNum(x[scalarString(key)]), nil
	case *aggScriptEnv:
		return x.doc(scalarString(key)), nil
	case aggDocField:
		switch key {
		case "value":
			if len(x.vals) == 0 {
				return nil, fmt.Errorf("A document doesn't have a value for a field!")
			}
			return aggDocValue(x, 0), nil
		case "empty":
			return len(x.vals) == 0, nil
		case "length":
			return int64(len(x.vals)), nil
		}
		if i, ok := key.(int64); ok && int(i) < len(x.vals) {
			return aggDocValue(x, int(i)), nil
		}
	case time.Time:
		return aggCall(x, "get"+strings.ToUpper(scalarString(key)[:1])+scalarString(key)[1:], nil)
	case []any:
		if i, ok := key.(int64); ok && int(i) < len(x) {
			return aggNum(x[i]), nil
		}
	case nil:
		return nil, errAggScriptNull
	}
	return nil, fmt.Errorf("no member [%v]", key)
}

func aggDocValue(f aggDocField, i int) any {
	v := f.vals[i]
	switch f.typ {
	case "date", "date_nanos":
		if ms, ok := v.(float64); ok {
			return time.UnixMilli(int64(ms)).UTC()
		}
	case "long", "integer", "short", "byte", "unsigned_long":
		if x, ok := v.(float64); ok {
			return int64(x)
		}
	}
	return aggNum(v)
}

// aggNum normalizes a JSON value: integral JSON numbers are int64.
func aggNum(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		f, _ := x.Float64()
		return f
	case int:
		return int64(x)
	}
	return v
}

func aggNumNorm(v any) any {
	if f, ok := v.(float64); ok && f == math.Trunc(f) && math.Abs(f) < 1e15 {
		return int64(f)
	}
	return v
}

func aggF(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case float64:
		return x, true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case bool:
		return 0, false
	}
	return 0, false
}

func aggCall(v any, name string, args []any) (any, error) {
	switch x := v.(type) {
	case aggMathNS:
		fs := make([]float64, len(args))
		for i, a := range args {
			f, ok := aggF(a)
			if !ok {
				return nil, errAggScriptNull
			}
			fs[i] = f
		}
		one := map[string]func(float64) float64{"abs": math.Abs, "floor": math.Floor, "ceil": math.Ceil,
			"sqrt": math.Sqrt, "log": math.Log, "log10": math.Log10, "exp": math.Exp, "cbrt": math.Cbrt,
			"sin": math.Sin, "cos": math.Cos, "tan": math.Tan, "signum": func(f float64) float64 {
				switch {
				case f > 0:
					return 1
				case f < 0:
					return -1
				}
				return f
			}}
		if f, ok := one[name]; ok && len(fs) == 1 {
			return f(fs[0]), nil
		}
		switch {
		case name == "round" && len(fs) == 1:
			return int64(math.Floor(fs[0] + 0.5)), nil
		case name == "pow" && len(fs) == 2:
			return math.Pow(fs[0], fs[1]), nil
		case (name == "max" || name == "min") && len(fs) == 2:
			_, i1 := args[0].(int64)
			_, i2 := args[1].(int64)
			r := math.Max(fs[0], fs[1])
			if name == "min" {
				r = math.Min(fs[0], fs[1])
			}
			if i1 && i2 {
				return int64(r), nil
			}
			return r, nil
		}
	case aggDocField:
		switch name {
		case "size":
			return int64(len(x.vals)), nil
		case "isEmpty":
			return len(x.vals) == 0, nil
		case "getValue":
			return aggMember(x, "value")
		case "get":
			if len(args) == 1 {
				return aggMember(x, args[0])
			}
		}
	case map[string]any:
		switch name {
		case "get":
			if len(args) == 1 {
				return aggMember(x, args[0])
			}
		case "containsKey":
			if len(args) == 1 {
				_, ok := x[scalarString(args[0])]
				return ok, nil
			}
		}
	case time.Time:
		switch name {
		case "getHour":
			return int64(x.Hour()), nil
		case "getMinute":
			return int64(x.Minute()), nil
		case "getSecond":
			return int64(x.Second()), nil
		case "getYear":
			return int64(x.Year()), nil
		case "getMonthValue":
			return int64(x.Month()), nil
		case "getDayOfMonth":
			return int64(x.Day()), nil
		case "getDayOfYear":
			return int64(x.YearDay()), nil
		case "getDayOfWeekValue":
			return int64((int(x.Weekday())+6)%7 + 1), nil
		case "getMillis", "toEpochMilli":
			return x.UnixMilli(), nil
		case "toInstant":
			return x, nil
		}
	case string:
		switch name {
		case "length":
			return int64(len([]rune(x))), nil
		case "toLowerCase":
			return strings.ToLower(x), nil
		case "toUpperCase":
			return strings.ToUpper(x), nil
		}
	case nil:
		return nil, errAggScriptNull
	}
	return nil, fmt.Errorf("unknown method [%s]", name)
}
