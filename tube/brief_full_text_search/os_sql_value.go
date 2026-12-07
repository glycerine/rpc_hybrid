package brief

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Values and types of the SQL plugin (os_sql*.go). Types are the v2
// engine's ExprCoreType names; values are Go values:
//
//	BYTE SHORT INTEGER LONG  int64
//	FLOAT                    float32
//	DOUBLE                   float64
//	STRING TEXT IP BINARY    string
//	BOOLEAN                  bool
//	TIMESTAMP DATE TIME      sqlTime
//	STRUCT GEO_POINT         *sqlTuple
//	ARRAY                    []any
//	(null)                   nil

type sqlTime struct {
	t    time.Time
	kind string // TIMESTAMP, DATE, TIME
}

// sqlTuple is an object value; the plugin keeps object fields in a Java
// HashMap, so they print in its iteration order.
type sqlTuple struct {
	keys []string
	vals []any
}

func (t *sqlTuple) get(k string) (any, bool) {
	for i, kk := range t.keys {
		if kk == k {
			return t.vals[i], true
		}
	}
	return nil, false
}

var sqlNumRank = map[string]int{"BYTE": 1, "SHORT": 2, "INTEGER": 3, "LONG": 4, "FLOAT": 5, "DOUBLE": 6}

func sqlIsNum(t string) bool    { return sqlNumRank[t] > 0 }
func sqlIsStr(t string) bool    { return t == "STRING" || t == "TEXT" }
func sqlIsTime(t string) bool   { return t == "TIMESTAMP" || t == "DATE" || t == "TIME" }
func sqlIsIntish(t string) bool { r := sqlNumRank[t]; return r > 0 && r <= 4 }

func sqlWider(a, b string) string {
	if sqlNumRank[a] >= sqlNumRank[b] {
		return a
	}
	return b
}

// sqlTypeName is a type as the JDBC schema names it.
func sqlTypeName(t string) string {
	switch t {
	case "STRING":
		return "keyword"
	case "STRUCT":
		return "object"
	case "ARRAY":
		return "nested"
	case "":
		return "undefined"
	}
	return strings.ToLower(t)
}

// sqlErrTypeName is a type as the plugin's signature errors name it.
func sqlErrTypeName(t string) string {
	if t == "TEXT" {
		return "STRING"
	}
	return t
}

// ---------------- mapping types ----------------

// sqlMapType maps an OpenSearch field mapping to its SQL type; "" for a
// type the plugin leaves out of its schema.
func sqlMapType(fm map[string]any) string {
	typ, _ := fm["type"].(string)
	switch typ {
	case "", "object":
		return "STRUCT"
	case "nested":
		return "ARRAY"
	case "text", "match_only_text":
		return "TEXT"
	case "keyword", "constant_keyword":
		return "STRING"
	case "long":
		return "LONG"
	case "integer":
		return "INTEGER"
	case "short":
		return "SHORT"
	case "byte":
		return "BYTE"
	case "double", "scaled_float":
		return "DOUBLE"
	case "float", "half_float":
		return "FLOAT"
	case "boolean":
		return "BOOLEAN"
	case "date", "date_nanos":
		f, _ := fm["format"].(string)
		return sqlDateKind(f)
	case "ip":
		return "IP"
	case "geo_point":
		return "GEO_POINT"
	case "binary":
		return "BINARY"
	case "flat_object":
		return "STRUCT"
	}
	return ""
}

// sqlDescribeType is DESCRIBE's TYPE_NAME for a mapping.
func sqlDescribeType(fm map[string]any) string {
	typ, _ := fm["type"].(string)
	switch typ {
	case "", "object":
		return "object"
	case "date", "date_nanos":
		f, _ := fm["format"].(string)
		return strings.ToLower(sqlDateKind(f))
	case "match_only_text":
		return "text"
	}
	return typ
}

var sqlDateOnlyFormats = map[string]bool{"date": true, "strict_date": true, "basic_date": true, "basic_ordinal_date": true,
	"ordinal_date": true, "strict_ordinal_date": true, "week_date": true, "strict_week_date": true, "basic_week_date": true,
	"strict_basic_week_date": true, "year": true, "strict_year": true, "year_month": true, "strict_year_month": true,
	"year_month_day": true, "strict_year_month_day": true, "weekyear": true, "strict_weekyear": true, "weekyear_week": true,
	"strict_weekyear_week": true, "weekyear_week_day": true, "strict_weekyear_week_day": true}

var sqlTimeOnlyFormats = map[string]bool{"time": true, "strict_time": true, "basic_time": true, "basic_time_no_millis": true,
	"time_no_millis": true, "strict_time_no_millis": true, "hour": true, "strict_hour": true, "hour_minute": true,
	"strict_hour_minute": true, "hour_minute_second": true, "strict_hour_minute_second": true,
	"hour_minute_second_millis": true, "strict_hour_minute_second_millis": true, "hour_minute_second_fraction": true,
	"strict_hour_minute_second_fraction": true, "t_time": true, "strict_t_time": true, "basic_t_time": true,
	"t_time_no_millis": true, "strict_t_time_no_millis": true, "basic_t_time_no_millis": true}

// sqlDateKind: a date field whose formats all hold only a date is DATE,
// only a time TIME, anything else TIMESTAMP.
func sqlDateKind(format string) string {
	if format == "" {
		return "TIMESTAMP"
	}
	dates, times := 0, 0
	fs := strings.Split(format, "||")
	for _, f := range fs {
		f = strings.TrimSpace(f)
		switch {
		case sqlDateOnlyFormats[f]:
			dates++
		case sqlTimeOnlyFormats[f]:
			times++
		case strings.HasPrefix(f, "epoch_") || strings.Contains(f, "_") || f == "":
			return "TIMESTAMP"
		default:
			hasDate := strings.ContainsAny(f, "yMdDuLQqwWEe")
			hasTime := strings.ContainsAny(f, "HhmsSaKkAnN")
			switch {
			case hasDate && !hasTime:
				dates++
			case hasTime && !hasDate:
				times++
			default:
				return "TIMESTAMP"
			}
		}
	}
	switch {
	case dates == len(fs):
		return "DATE"
	case times == len(fs):
		return "TIME"
	}
	return "TIMESTAMP"
}

// ---------------- Java formatting ----------------

// javaFloat is Float.toString.
func sqlJavaFloat(f float32) string { return javaFloatStr(float64(f), 32) }

func javaFloatStr(f float64, bits int) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	case f == 0:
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
	s := strconv.FormatFloat(f, 'e', -1, bits) // 1.2345e+07
	i := strings.IndexByte(s, 'e')
	mant, exp := s[:i], s[i+1:]
	if !strings.Contains(mant, ".") {
		mant += ".0"
	}
	if exp[0] == '+' {
		exp = exp[1:]
	}
	neg := strings.HasPrefix(exp, "-")
	exp = strings.TrimLeft(strings.TrimPrefix(exp, "-"), "0")
	if neg {
		exp = "-" + exp
	}
	return mant + "E" + exp
}

// sqlFmtTime renders a temporal value the way the plugin does.
func sqlFmtTime(v sqlTime) string {
	t := v.t.UTC()
	frac := ""
	if ns := t.Nanosecond(); ns != 0 {
		frac = "." + strings.TrimRight(fmt.Sprintf("%09d", ns), "0")
	}
	switch v.kind {
	case "DATE":
		return t.Format("2006-01-02")
	case "TIME":
		return t.Format("15:04:05") + frac
	}
	return t.Format("2006-01-02 15:04:05") + frac
}

// sqlJSONValue converts a value to what the JDBC body marshals.
func sqlJSONValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case int64:
		return json.Number(strconv.FormatInt(x, 10))
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return sqlJavaFloat(x)
		}
		return json.Number(sqlJavaFloat(x))
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return javaDouble(x)
		}
		return json.Number(javaDouble(x))
	case sqlTime:
		return sqlFmtTime(x)
	case *sqlTuple:
		o := make(obsObj, len(x.keys))
		for i, k := range x.keys {
			o[i] = obsKV{k, sqlJSONValue(x.vals[i])}
		}
		return o
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = sqlJSONValue(e)
		}
		return out
	}
	return v
}

// sqlString is a value as text (CSV, CAST to STRING, Java toString).
func sqlString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case int64:
		return strconv.FormatInt(x, 10)
	case float32:
		return sqlJavaFloat(x)
	case float64:
		return javaDouble(x)
	case bool:
		return strconv.FormatBool(x)
	case string:
		return x
	case sqlTime:
		return sqlFmtTime(x)
	case *sqlTuple:
		var b strings.Builder
		b.WriteByte('{')
		for i, k := range x.keys {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(k + "=" + sqlString(x.vals[i]))
		}
		b.WriteByte('}')
		return b.String()
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = sqlString(e)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	}
	return fmt.Sprint(v)
}

// ---------------- Java HashMap order ----------------

// javaHashOrder is the iteration order of a java.util.HashMap sized for
// len(keys) and filled by put()s of keys in the given order (no treeified
// bins).
func javaHashOrder(keys []string) []string {
	// new HashMap<>(n): the table is n rounded up to a power of two,
	// doubled while n exceeds its 0.75 load factor
	n := len(keys)
	capa := 1
	for capa < n {
		capa *= 2
	}
	for n > capa*3/4 {
		capa *= 2
	}
	buckets := make([][]string, capa)
	for _, k := range keys {
		h := uint32(javaStringHash(k))
		h ^= h >> 16
		i := int(h & uint32(capa-1))
		buckets[i] = append(buckets[i], k)
	}
	out := make([]string, 0, n)
	for _, b := range buckets {
		out = append(out, b...)
	}
	return out
}

func javaHashOrderSorted(keys []string) []string {
	s := append([]string(nil), keys...)
	sort.Strings(s)
	return javaHashOrder(s)
}

// ---------------- conversions ----------------

func sqlToFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case float32:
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

// sqlNumAs converts a float64 to a numeric type's Go value (Java casts).
func sqlNumAs(f float64, t string) any {
	switch t {
	case "FLOAT":
		return float32(f)
	case "DOUBLE":
		return f
	case "LONG":
		return javaD2L(f)
	case "INTEGER", "SHORT", "BYTE":
		return int64(javaD2I(f))
	}
	return f
}

func javaD2L(f float64) int64 {
	switch {
	case math.IsNaN(f):
		return 0
	case f >= 9.223372036854775807e18:
		return math.MaxInt64
	case f <= -9.223372036854775808e18:
		return math.MinInt64
	}
	return int64(f)
}

func javaD2I(f float64) int32 {
	switch {
	case math.IsNaN(f):
		return 0
	case f >= 2147483647:
		return math.MaxInt32
	case f <= -2147483648:
		return math.MinInt32
	}
	return int32(f)
}

// sqlRoundHalfUp is BigDecimal(x).setScale(d, HALF_UP).doubleValue().
func sqlRoundHalfUp(x float64, d int) float64 {
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return x
	}
	exact := new(big.Float).SetPrec(2000).SetFloat64(x).Text('f', 1100)
	neg := strings.HasPrefix(exact, "-")
	exact = strings.TrimPrefix(exact, "-")
	dot := strings.IndexByte(exact, '.')
	intPart, frac := exact, ""
	if dot >= 0 {
		intPart, frac = exact[:dot], exact[dot+1:]
	}
	if d < 0 {
		d = 0 // negative scales are rare; treat as 0
	}
	for len(frac) <= d {
		frac += "0"
	}
	keep := intPart + frac[:d]
	digits := []byte(keep)
	if frac[d] >= '5' {
		i := len(digits) - 1
		for i >= 0 {
			if digits[i] == '9' {
				digits[i] = '0'
				i--
				continue
			}
			digits[i]++
			break
		}
		if i < 0 {
			digits = append([]byte{'1'}, digits...)
		}
	}
	s := string(digits)
	s = s[:len(s)-d] + "." + s[len(s)-d:]
	if neg {
		s = "-" + s
	}
	f, _ := strconv.ParseFloat(s, 64)
	return f
}

// sqlCompare orders two non-null values of comparable types.
func sqlCompare(a, b any) int {
	if fa, ok := sqlToFloat(a); ok {
		if fb, ok := sqlToFloat(b); ok {
			// exact for longs beyond 2^53
			if ia, ok := a.(int64); ok {
				if ib, ok := b.(int64); ok {
					switch {
					case ia < ib:
						return -1
					case ia > ib:
						return 1
					}
					return 0
				}
			}
			switch {
			case fa < fb:
				return -1
			case fa > fb:
				return 1
			}
			return 0
		}
	}
	switch x := a.(type) {
	case string:
		y := sqlString(b)
		return strings.Compare(x, y)
	case bool:
		y, _ := b.(bool)
		switch {
		case x == y:
			return 0
		case !x:
			return -1
		}
		return 1
	case sqlTime:
		if y, ok := b.(sqlTime); ok {
			return x.t.Compare(y.t)
		}
	}
	return strings.Compare(sqlString(a), sqlString(b))
}
