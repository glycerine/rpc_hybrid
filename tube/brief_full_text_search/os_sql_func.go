package brief

import (
	"fmt"
	"math"
	"math/rand"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// Scalar functions and CAST of the SQL plugin (os_sql*.go): the common
// string, math, date and conditional functions of the v2 engine, with its
// return types and its signature errors.

type sqlFn struct {
	sigs string                                     // the signature list its type errors print
	ret  func(ts []string) (string, bool)           // the return type, or false for bad argument types
	eval func(args []any, ts []string) (any, error) // with no null argument (unless keepNull)
	keep bool                                       // eval sees null arguments
}

func sqlArgsAre(ts []string, n int, pred func(string) bool) bool {
	if n >= 0 && len(ts) != n {
		return false
	}
	for _, t := range ts {
		if t != "UNDEFINED" && !pred(t) {
			return false
		}
	}
	return true
}

func sqlStrArgs(n int, ret string) func(ts []string) (string, bool) {
	return func(ts []string) (string, bool) { return ret, sqlArgsAre(ts, n, sqlIsStr) }
}

func sqlNumArgs(n int, ret string) func(ts []string) (string, bool) {
	return func(ts []string) (string, bool) { return ret, sqlArgsAre(ts, n, sqlIsNum) }
}

func sqlTimeArg(ts []string) bool {
	return len(ts) == 1 && (ts[0] == "UNDEFINED" || sqlIsTime(ts[0]) || sqlIsStr(ts[0]))
}

func sqlAsTime(v any) (time.Time, bool) {
	switch x := v.(type) {
	case sqlTime:
		return x.t, true
	case string:
		return sqlParseLiteralTime(x)
	}
	return time.Time{}, false
}

func sqlDatePart(f func(t time.Time) int64) sqlFn {
	return sqlFn{sigs: "{[STRING],[DATE],[TIMESTAMP]}",
		ret: func(ts []string) (string, bool) { return "INTEGER", sqlTimeArg(ts) },
		eval: func(a []any, _ []string) (any, error) {
			t, ok := sqlAsTime(a[0])
			if !ok {
				return nil, sqlTimeParseErr(a[0])
			}
			return f(t), nil
		}}
}

func sqlTimeParseErr(v any) *sqlError {
	return &sqlError{status: 400, typ: "SemanticCheckException", details: fmt.Sprintf("timestamp:%s in unsupported format, please use 'yyyy-MM-dd HH:mm:ss[.SSSSSSSSS]'", sqlString(v))}
}

func sqlMath1(f func(float64) float64) sqlFn {
	return sqlFn{sigs: "{[INTEGER],[LONG],[FLOAT],[DOUBLE]}", ret: sqlNumArgs(1, "DOUBLE"),
		eval: func(a []any, _ []string) (any, error) {
			x, _ := sqlToFloat(a[0])
			r := f(x)
			if math.IsNaN(r) || math.IsInf(r, 0) {
				return nil, nil
			}
			return r, nil
		}}
}

var sqlFns map[string]sqlFn

var sqlRand = struct {
	sync.Mutex
	r *rand.Rand
}{r: rand.New(rand.NewSource(time.Now().UnixNano()))}

func init() {
	str := func(f func(s string) any, ret string) sqlFn {
		return sqlFn{sigs: "{[STRING]}", ret: sqlStrArgs(1, ret), eval: func(a []any, _ []string) (any, error) { return f(sqlString(a[0])), nil }}
	}
	sqlFns = map[string]sqlFn{
		"upper":  str(func(s string) any { return strings.ToUpper(s) }, "STRING"),
		"lower":  str(func(s string) any { return strings.ToLower(s) }, "STRING"),
		"length": str(func(s string) any { return int64(len(s)) }, "INTEGER"),
		"trim":   str(func(s string) any { return strings.Trim(s, " ") }, "STRING"),
		"ltrim":  str(func(s string) any { return strings.TrimLeft(s, " ") }, "STRING"),
		"rtrim":  str(func(s string) any { return strings.TrimRight(s, " ") }, "STRING"),
		"reverse": str(func(s string) any {
			r := []rune(s)
			for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
				r[i], r[j] = r[j], r[i]
			}
			return string(r)
		}, "STRING"),
		"ascii": str(func(s string) any {
			if s == "" {
				return int64(0)
			}
			return int64(s[0])
		}, "INTEGER"),
		"concat": {sigs: "{[STRING,STRING]}", ret: func(ts []string) (string, bool) { return "STRING", len(ts) >= 1 && sqlArgsAre(ts, -1, sqlIsStr) },
			eval: func(a []any, _ []string) (any, error) {
				var b strings.Builder
				for _, x := range a {
					b.WriteString(sqlString(x))
				}
				return b.String(), nil
			}},
		"concat_ws": {sigs: "{[STRING,STRING,STRING]}", ret: func(ts []string) (string, bool) { return "STRING", len(ts) >= 2 && sqlArgsAre(ts, -1, sqlIsStr) },
			eval: func(a []any, _ []string) (any, error) {
				parts := make([]string, 0, len(a)-1)
				for _, x := range a[1:] {
					parts = append(parts, sqlString(x))
				}
				return strings.Join(parts, sqlString(a[0])), nil
			}},
		"replace": {sigs: "{[STRING,STRING,STRING]}", ret: sqlStrArgs(3, "STRING"),
			eval: func(a []any, _ []string) (any, error) {
				return strings.ReplaceAll(sqlString(a[0]), sqlString(a[1]), sqlString(a[2])), nil
			}},
		"left": {sigs: "{[STRING,INTEGER]}", ret: func(ts []string) (string, bool) {
			return "STRING", len(ts) == 2 && sqlArgsAre(ts[:1], 1, sqlIsStr) && sqlArgsAre(ts[1:], 1, sqlIsIntish)
		}, eval: func(a []any, _ []string) (any, error) {
			r := []rune(sqlString(a[0]))
			n := int(sqlAsInt(a[1]))
			if n < 0 {
				n = 0
			}
			if n > len(r) {
				n = len(r)
			}
			return string(r[:n]), nil
		}},
		"right": {sigs: "{[STRING,INTEGER]}", ret: func(ts []string) (string, bool) {
			return "STRING", len(ts) == 2 && sqlArgsAre(ts[:1], 1, sqlIsStr) && sqlArgsAre(ts[1:], 1, sqlIsIntish)
		}, eval: func(a []any, _ []string) (any, error) {
			r := []rune(sqlString(a[0]))
			n := int(sqlAsInt(a[1]))
			if n < 0 {
				n = 0
			}
			if n > len(r) {
				n = len(r)
			}
			return string(r[len(r)-n:]), nil
		}},
		"locate": {sigs: "{[STRING,STRING],[STRING,STRING,INTEGER]}", ret: func(ts []string) (string, bool) {
			return "INTEGER", (len(ts) == 2 || len(ts) == 3) && sqlArgsAre(ts[:2], 2, sqlIsStr) && (len(ts) == 2 || sqlArgsAre(ts[2:], 1, sqlIsIntish))
		}, eval: func(a []any, _ []string) (any, error) {
			sub, s := []rune(sqlString(a[0])), []rune(sqlString(a[1]))
			start := 1
			if len(a) == 3 {
				start = int(sqlAsInt(a[2]))
			}
			if start < 1 || start > len(s)+1 {
				return int64(0), nil
			}
			i := strings.Index(string(s[start-1:]), string(sub))
			if i < 0 {
				return int64(0), nil
			}
			return int64(utf8.RuneCountInString(string(s[start-1:])[:i]) + start), nil
		}},
		"abs": {sigs: "{[BYTE],[SHORT],[INTEGER],[LONG],[FLOAT],[DOUBLE]}",
			ret: func(ts []string) (string, bool) { return ts[0], len(ts) == 1 && sqlIsNum(ts[0]) },
			eval: func(a []any, _ []string) (any, error) {
				switch x := a[0].(type) {
				case int64:
					if x < 0 {
						return -x, nil
					}
					return x, nil
				case float32:
					return float32(math.Abs(float64(x))), nil
				case float64:
					return math.Abs(x), nil
				}
				return nil, nil
			}},
		"round": {sigs: "{[LONG],[DOUBLE],[LONG,INTEGER],[DOUBLE,INTEGER]}",
			ret: func(ts []string) (string, bool) {
				ok := (len(ts) == 1 || len(ts) == 2 && sqlIsIntish(ts[1])) && sqlIsNum(ts[0])
				if sqlIsIntish(ts[0]) {
					return "LONG", ok
				}
				return "DOUBLE", ok
			},
			eval: func(a []any, ts []string) (any, error) {
				d := 0
				if len(a) == 2 {
					d = int(sqlAsInt(a[1]))
				}
				if i, ok := a[0].(int64); ok {
					if d >= 0 {
						return i, nil
					}
					f := sqlRoundHalfUp(float64(i)/math.Pow10(-d), 0) * math.Pow10(-d)
					return int64(f), nil
				}
				x, _ := sqlToFloat(a[0])
				if _, ok := a[0].(float32); ok {
					x, _ = strconv.ParseFloat(sqlJavaFloat(a[0].(float32)), 64)
				}
				return sqlRoundHalfUp(x, d), nil
			}},
		"truncate": {sigs: "{[INTEGER,INTEGER],[LONG,INTEGER],[FLOAT,INTEGER],[DOUBLE,INTEGER]}",
			ret: func(ts []string) (string, bool) {
				ok := len(ts) == 2 && sqlIsNum(ts[0]) && sqlIsIntish(ts[1])
				if ok && sqlIsIntish(ts[0]) {
					return "LONG", ok
				}
				return "DOUBLE", ok
			},
			eval: func(a []any, _ []string) (any, error) {
				d := int(sqlAsInt(a[1]))
				if i, ok := a[0].(int64); ok {
					return i, nil
				}
				x, _ := sqlToFloat(a[0])
				p := math.Pow10(d)
				return math.Trunc(x*p) / p, nil
			}},
		"floor": {sigs: "{[INTEGER],[LONG],[FLOAT],[DOUBLE]}", ret: sqlNumArgs(1, "LONG"),
			eval: func(a []any, _ []string) (any, error) {
				x, _ := sqlToFloat(a[0])
				return javaD2L(math.Floor(x)), nil
			}},
		"ceil": {sigs: "{[INTEGER],[LONG],[FLOAT],[DOUBLE]}", ret: sqlNumArgs(1, "LONG"),
			eval: func(a []any, _ []string) (any, error) {
				x, _ := sqlToFloat(a[0])
				return javaD2L(math.Ceil(x)), nil
			}},
		"sqrt":    sqlMath1(math.Sqrt),
		"exp":     sqlMath1(math.Exp),
		"ln":      sqlMath1(math.Log),
		"log10":   sqlMath1(math.Log10),
		"log2":    sqlMath1(math.Log2),
		"cbrt":    sqlMath1(math.Cbrt),
		"sin":     sqlMath1(math.Sin),
		"cos":     sqlMath1(math.Cos),
		"tan":     sqlMath1(math.Tan),
		"asin":    sqlMath1(math.Asin),
		"acos":    sqlMath1(math.Acos),
		"atan":    sqlMath1(math.Atan),
		"degrees": sqlMath1(func(x float64) float64 { return x * 180 / math.Pi }),
		"radians": sqlMath1(func(x float64) float64 { return x * math.Pi / 180 }),
		"log": {sigs: "{[DOUBLE],[DOUBLE,DOUBLE]}", ret: func(ts []string) (string, bool) {
			return "DOUBLE", (len(ts) == 1 || len(ts) == 2) && sqlArgsAre(ts, -1, sqlIsNum)
		}, eval: func(a []any, _ []string) (any, error) {
			x, _ := sqlToFloat(a[len(a)-1])
			var r float64
			if len(a) == 1 {
				r = math.Log(x)
			} else {
				b, _ := sqlToFloat(a[0])
				r = math.Log(x) / math.Log(b)
			}
			if math.IsNaN(r) || math.IsInf(r, 0) {
				return nil, nil
			}
			return r, nil
		}},
		"pi": {sigs: "{[]}", ret: func(ts []string) (string, bool) { return "DOUBLE", len(ts) == 0 },
			eval: func([]any, []string) (any, error) { return math.Pi, nil }},
		"e": {sigs: "{[]}", ret: func(ts []string) (string, bool) { return "DOUBLE", len(ts) == 0 },
			eval: func([]any, []string) (any, error) { return math.E, nil }},
		"rand": {sigs: "{[],[INTEGER]}", ret: func(ts []string) (string, bool) {
			return "FLOAT", len(ts) == 0 || len(ts) == 1 && sqlIsIntish(ts[0])
		}, eval: func(a []any, _ []string) (any, error) {
			if len(a) == 1 {
				return float32(sqlJavaRandom(sqlAsInt(a[0]))), nil
			}
			sqlRand.Lock()
			defer sqlRand.Unlock()
			return sqlRand.r.Float32(), nil
		}},
		"power": {sigs: "{[INTEGER,INTEGER],[LONG,LONG],[FLOAT,FLOAT],[DOUBLE,DOUBLE]}", ret: sqlNumArgs(2, "DOUBLE"),
			eval: func(a []any, _ []string) (any, error) {
				x, _ := sqlToFloat(a[0])
				y, _ := sqlToFloat(a[1])
				r := math.Pow(x, y)
				if math.IsNaN(r) || math.IsInf(r, 0) {
					return nil, nil
				}
				return r, nil
			}},
		"mod": {sigs: "{[BYTE,BYTE],[SHORT,SHORT],[INTEGER,INTEGER],[LONG,LONG],[FLOAT,FLOAT],[DOUBLE,DOUBLE]}",
			ret: func(ts []string) (string, bool) {
				if len(ts) != 2 || !sqlArgsAre(ts, 2, sqlIsNum) {
					return "", false
				}
				return sqlWider(ts[0], ts[1]), true
			},
			eval: func(a []any, ts []string) (any, error) { return sqlArith("%", sqlWider(ts[0], ts[1]), a[0], a[1]) }},
		"sign": {sigs: "{[INTEGER],[LONG],[FLOAT],[DOUBLE]}", ret: sqlNumArgs(1, "INTEGER"),
			eval: func(a []any, _ []string) (any, error) {
				x, _ := sqlToFloat(a[0])
				switch {
				case x > 0:
					return int64(1), nil
				case x < 0:
					return int64(-1), nil
				}
				return int64(0), nil
			}},
		"year":        sqlDatePart(func(t time.Time) int64 { return int64(t.Year()) }),
		"month":       sqlDatePart(func(t time.Time) int64 { return int64(t.Month()) }),
		"dayofmonth":  sqlDatePart(func(t time.Time) int64 { return int64(t.Day()) }),
		"hour":        sqlDatePart(func(t time.Time) int64 { return int64(t.Hour()) }),
		"minute":      sqlDatePart(func(t time.Time) int64 { return int64(t.Minute()) }),
		"second":      sqlDatePart(func(t time.Time) int64 { return int64(t.Second()) }),
		"dayofweek":   sqlDatePart(func(t time.Time) int64 { return int64(t.Weekday()) + 1 }),
		"dayofyear":   sqlDatePart(func(t time.Time) int64 { return int64(t.YearDay()) }),
		"quarter":     sqlDatePart(func(t time.Time) int64 { return int64(t.Month()+2) / 3 }),
		"microsecond": sqlDatePart(func(t time.Time) int64 { return int64(t.Nanosecond() / 1000) }),
		"date": {sigs: "{[STRING],[DATE],[TIMESTAMP]}", ret: func(ts []string) (string, bool) { return "DATE", sqlTimeArg(ts) },
			eval: func(a []any, _ []string) (any, error) {
				t, ok := sqlAsTime(a[0])
				if !ok {
					return nil, sqlTimeParseErr(a[0])
				}
				return sqlTime{t: time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC), kind: "DATE"}, nil
			}},
		"timestamp": {sigs: "{[STRING],[DATE],[TIMESTAMP]}", ret: func(ts []string) (string, bool) { return "TIMESTAMP", sqlTimeArg(ts) },
			eval: func(a []any, _ []string) (any, error) {
				t, ok := sqlAsTime(a[0])
				if !ok {
					return nil, sqlTimeParseErr(a[0])
				}
				return sqlTime{t: t, kind: "TIMESTAMP"}, nil
			}},
		"date_format": {sigs: "{[STRING,STRING],[DATE,STRING],[TIMESTAMP,STRING]}",
			ret: func(ts []string) (string, bool) {
				return "STRING", len(ts) == 2 && sqlTimeArg(ts[:1]) && sqlArgsAre(ts[1:], 1, sqlIsStr)
			},
			eval: func(a []any, _ []string) (any, error) {
				t, ok := sqlAsTime(a[0])
				if !ok {
					return nil, sqlTimeParseErr(a[0])
				}
				return sqlDateFormat(t, sqlString(a[1])), nil
			}},
		"if": {sigs: "{[BOOLEAN,ANY,ANY]}", keep: true,
			ret: func(ts []string) (string, bool) {
				if len(ts) != 3 || (ts[0] != "BOOLEAN" && ts[0] != "UNDEFINED") {
					return "", false
				}
				if ts[1] == "UNDEFINED" {
					return ts[2], true
				}
				return ts[1], true
			},
			eval: func(a []any, _ []string) (any, error) {
				if a[0] == true {
					return a[1], nil
				}
				return a[2], nil
			}},
		"ifnull": {sigs: "{[ANY,ANY]}", keep: true,
			ret: func(ts []string) (string, bool) {
				if len(ts) != 2 {
					return "", false
				}
				if ts[0] == "UNDEFINED" {
					return ts[1], true
				}
				return ts[0], true
			},
			eval: func(a []any, _ []string) (any, error) {
				if a[0] == nil {
					return a[1], nil
				}
				return a[0], nil
			}},
		"nullif": {sigs: "{[ANY,ANY]}", keep: true,
			ret: func(ts []string) (string, bool) { return ts[0], len(ts) == 2 },
			eval: func(a []any, _ []string) (any, error) {
				if a[0] != nil && a[1] != nil && sqlEqual(a[0], a[1]) {
					return nil, nil
				}
				return a[0], nil
			}},
		"isnull": {sigs: "{[ANY]}", keep: true,
			ret:  func(ts []string) (string, bool) { return "BOOLEAN", len(ts) == 1 },
			eval: func(a []any, _ []string) (any, error) { return a[0] == nil, nil }},
	}
	sqlFns["substring"] = sqlFn{sigs: "{[STRING,INTEGER],[STRING,INTEGER,INTEGER]}",
		ret: func(ts []string) (string, bool) {
			return "STRING", (len(ts) == 2 || len(ts) == 3) && sqlArgsAre(ts[:1], 1, sqlIsStr) && sqlArgsAre(ts[1:], -1, sqlIsIntish)
		},
		eval: func(a []any, _ []string) (any, error) {
			r := []rune(sqlString(a[0]))
			start := int(sqlAsInt(a[1]))
			n := len(r)
			if start < 0 {
				start = n + start + 1
			}
			if start < 1 || start > n {
				return "", nil
			}
			end := n
			if len(a) == 3 {
				l := int(sqlAsInt(a[2]))
				if l <= 0 {
					return "", nil
				}
				if start-1+l < end {
					end = start - 1 + l
				}
			}
			return string(r[start-1 : end]), nil
		}}
	sqlFns["substr"] = sqlFns["substring"]
	sqlFns["day"] = sqlFns["dayofmonth"]
	sqlFns["day_of_month"] = sqlFns["dayofmonth"]
	sqlFns["day_of_week"] = sqlFns["dayofweek"]
	sqlFns["day_of_year"] = sqlFns["dayofyear"]
	sqlFns["ceiling"] = sqlFns["ceil"]
	sqlFns["pow"] = sqlFns["power"]
}

// sqlJavaRandom is new java.util.Random(seed).nextFloat().
func sqlJavaRandom(seed int64) float32 {
	s := (seed ^ 0x5DEECE66D) & (1<<48 - 1)
	s = (s*0x5DEECE66D + 0xB) & (1<<48 - 1)
	return float32(int32(s>>(48-24))) / float32(1<<24)
}

func sqlBindFunc(written, name string, args []*sqlBound) (*sqlBound, error) {
	fn, ok := sqlFns[name]
	if !ok {
		return nil, &sqlError{status: 400, typ: "UnsupportedOperationException", jsonCT: true,
			details: "The following method is not supported in Schema: " + written}
	}
	ts := make([]string, len(args))
	for i, a := range args {
		ts[i] = a.typ
	}
	ret, ok := fn.ret(ts)
	if !ok {
		names := make([]string, len(ts))
		for i, t := range ts {
			names[i] = sqlErrTypeName(t)
		}
		return nil, sqlEvalErr("%s function expected %s, but got [%s]", name, fn.sigs, strings.Join(names, ","))
	}
	if ret == "TEXT" {
		ret = "STRING"
	}
	return &sqlBound{typ: ret, eval: func(r *sqlRow) (any, error) {
		vals := make([]any, len(args))
		for i, a := range args {
			v, err := a.eval(r)
			if err != nil {
				return nil, err
			}
			if v == nil && !fn.keep {
				return nil, nil
			}
			vals[i] = v
		}
		return fn.eval(vals, ts)
	}}, nil
}

// ---------------- CAST ----------------

var sqlCastTypes = map[string]string{"INT": "INTEGER", "INTEGER": "INTEGER", "LONG": "LONG", "BIGINT": "LONG",
	"SHORT": "SHORT", "SMALLINT": "SHORT", "BYTE": "BYTE", "TINYINT": "BYTE", "FLOAT": "FLOAT", "REAL": "FLOAT",
	"DOUBLE": "DOUBLE", "STRING": "STRING", "VARCHAR": "STRING", "CHAR": "STRING", "TEXT": "STRING",
	"BOOLEAN": "BOOLEAN", "BOOL": "BOOLEAN", "DATE": "DATE", "TIME": "TIME", "TIMESTAMP": "TIMESTAMP", "DATETIME": "TIMESTAMP", "IP": "IP"}

func sqlBindCast(in *sqlBound, to string) (*sqlBound, error) {
	typ, ok := sqlCastTypes[to]
	if !ok {
		return nil, sqlSyntax("ERROR. token : " + to)
	}
	return &sqlBound{typ: typ, eval: func(r *sqlRow) (any, error) {
		v, err := in.eval(r)
		if v == nil || err != nil {
			return nil, err
		}
		return sqlCast(v, typ)
	}}, nil
}

func sqlCast(v any, typ string) (any, error) {
	bad := func() error {
		return &sqlError{status: 400, typ: "ExpressionEvaluationException", details: fmt.Sprintf("invalid to get %sValue from value of type %s", strings.ToLower(typ), sqlValueType(v))}
	}
	switch typ {
	case "STRING", "IP":
		return sqlString(v), nil
	case "BOOLEAN":
		switch x := v.(type) {
		case bool:
			return x, nil
		case string:
			return strings.EqualFold(x, "true"), nil
		}
		f, ok := sqlToFloat(v)
		if !ok {
			return nil, bad()
		}
		return f != 0, nil
	case "TIMESTAMP", "DATE", "TIME":
		t, ok := sqlAsTime(v)
		if !ok {
			return nil, sqlTimeParseErr(v)
		}
		if typ == "DATE" {
			t = time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
		}
		return sqlTime{t: t, kind: typ}, nil
	}
	var f float64
	switch x := v.(type) {
	case string:
		s := strings.TrimSpace(x)
		if sqlIsIntish(typ) {
			i, err := strconv.ParseInt(s, 10, 64)
			if err != nil {
				return nil, &sqlError{status: 400, typ: "NumberFormatException", details: fmt.Sprintf("For input string: \"%s\"", x)}
			}
			if typ == "LONG" {
				return i, nil
			}
			return int64(int32(i)), nil
		}
		p, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, &sqlError{status: 400, typ: "NumberFormatException", details: fmt.Sprintf("For input string: \"%s\"", x)}
		}
		f = p
	case bool:
		if x {
			f = 1
		}
	case int64:
		if typ == "LONG" {
			return x, nil
		}
		if sqlIsIntish(typ) {
			return int64(int32(x)), nil
		}
		f = float64(x)
	default:
		var ok bool
		if f, ok = sqlToFloat(v); !ok {
			return nil, bad()
		}
	}
	return sqlNumAs(f, typ), nil
}

func sqlValueType(v any) string {
	switch v.(type) {
	case int64:
		return "INTEGER"
	case float32:
		return "FLOAT"
	case float64:
		return "DOUBLE"
	case string:
		return "STRING"
	case bool:
		return "BOOLEAN"
	case sqlTime:
		return "TIMESTAMP"
	}
	return "UNDEFINED"
}

// ---------------- LIKE ----------------

var sqlLikeCache sync.Map

// sqlLikeRegexp compiles a LIKE pattern (% any run, _ one char, \ escapes),
// matched case-insensitively.
func sqlLikeRegexp(p string) *regexp.Regexp {
	if re, ok := sqlLikeCache.Load(p); ok {
		return re.(*regexp.Regexp)
	}
	var b strings.Builder
	b.WriteString("(?is)^")
	for i := 0; i < len(p); i++ {
		c := p[i]
		switch c {
		case '\\':
			if i+1 < len(p) {
				i++
				b.WriteString(regexp.QuoteMeta(string(p[i])))
				continue
			}
			b.WriteString(`\\`)
		case '%':
			b.WriteString(".*")
		case '_':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString("$")
	re := regexp.MustCompile(b.String())
	sqlLikeCache.Store(p, re)
	return re
}

// ---------------- DATE_FORMAT ----------------

func sqlOrdinal(d int) string {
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
	return strconv.Itoa(d) + suf
}

// sqlDateFormat is MySQL's DATE_FORMAT.
func sqlDateFormat(t time.Time, f string) string {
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
		switch f[i] {
		case 'a':
			b.WriteString(t.Format("Mon"))
		case 'b':
			b.WriteString(t.Format("Jan"))
		case 'c':
			b.WriteString(strconv.Itoa(int(t.Month())))
		case 'D':
			b.WriteString(sqlOrdinal(t.Day()))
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
			b.WriteString(t.Format("January"))
		case 'm':
			fmt.Fprintf(&b, "%02d", int(t.Month()))
		case 'p':
			b.WriteString(t.Format("PM"))
		case 'r':
			fmt.Fprintf(&b, "%02d:%02d:%02d %s", h12, t.Minute(), t.Second(), t.Format("PM"))
		case 'S', 's':
			fmt.Fprintf(&b, "%02d", t.Second())
		case 'T':
			b.WriteString(t.Format("15:04:05"))
		case 'W':
			b.WriteString(t.Format("Monday"))
		case 'w':
			b.WriteString(strconv.Itoa(int(t.Weekday())))
		case 'Y':
			fmt.Fprintf(&b, "%04d", t.Year())
		case 'y':
			fmt.Fprintf(&b, "%02d", t.Year()%100)
		case 'u', 'v':
			_, w := t.ISOWeek()
			fmt.Fprintf(&b, "%02d", w)
		case 'x':
			y, _ := t.ISOWeek()
			fmt.Fprintf(&b, "%04d", y)
		case '%':
			b.WriteByte('%')
		default:
			b.WriteByte(f[i])
		}
	}
	return b.String()
}
