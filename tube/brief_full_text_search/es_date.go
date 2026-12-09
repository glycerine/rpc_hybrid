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
	"time"
)

// Dates the Elasticsearch way: parsing of the default format
// (strict_date_optional_time||epoch_millis), named and custom formats,
// date math ("now-15m/d", "2026-01-01||+1M"), and rendering.

var esDateLayouts = []string{
	"2006-01-02T15:04:05.999999999Z07:00",
	"2006-01-02T15:04:05.999999999Z0700",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02T15:04:05Z07:00",
	"2006-01-02T15:04:05",
	"2006-01-02T15:04Z07:00",
	"2006-01-02T15:04",
	"2006-01-02T15Z07:00",
	"2006-01-02T15",
	// a 'T' with the time left out (strict_date_optional_time's time is
	// optional after it): OSD's flights sample data sends "2018-01-02T"
	"2006-01-02TZ07:00",
	"2006-01-02T",
	"2006-01-02Z07:00",
	"2006-01-02",
	"2006-01",
	"2006",
	"2006/01/02 15:04:05 Z07:00",
	"2006/01/02 15:04:05 -0700",
	"2006/01/02 15:04:05",
	"2006/01/02 Z07:00",
	"2006/01/02",
	"2006-01-02 15:04:05",
	"2006-01-02 15:04:05.999999999",
}

// parseESDate parses an ES date string in UTC (or its own offset).
func parseESDate(s string) (time.Time, bool) {
	return parseESDateIn(s, time.UTC)
}

func parseESDateIn(s string, loc *time.Location) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false
	}
	for _, l := range esDateLayouts {
		if t, err := time.ParseInLocation(l, s, loc); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// toEpochMillis converts a stored value to epoch ms per format ("" =
// strict_date_optional_time||epoch_millis).
func toEpochMillis(v any, format string) (int64, bool) {
	switch x := v.(type) {
	case json.Number:
		if f, err := x.Float64(); err == nil {
			if strings.Contains(format, "epoch_second") && !strings.Contains(format, "epoch_millis") {
				return int64(f * 1000), true
			}
			return int64(f), true
		}
	case float64:
		return int64(x), true
	case int64:
		return x, true
	case int:
		return int64(x), true
	case string:
		if t, ok := parseDateFormatted(x, format, time.UTC); ok {
			return t.UnixMilli(), true
		}
	}
	return 0, false
}

// parseDateFormatted parses s per an ES format list ("a||b").
func parseDateFormatted(s, format string, loc *time.Location) (time.Time, bool) {
	if format == "" {
		format = "strict_date_optional_time||epoch_millis"
	}
	for _, f := range strings.Split(format, "||") {
		switch f {
		case "epoch_millis":
			if n, err := strconv.ParseFloat(s, 64); err == nil {
				return time.UnixMilli(int64(n)).UTC(), true
			}
		case "epoch_second":
			if n, err := strconv.ParseFloat(s, 64); err == nil {
				return time.UnixMilli(int64(n * 1000)).UTC(), true
			}
		case "strict_date_optional_time", "date_optional_time", "strict_date_optional_time_nanos", "date_time",
			"strict_date_time", "date", "strict_date", "basic_date", "date_hour_minute_second", "yyyy-MM-dd",
			"dateOptionalTime", "strict_date_hour_minute_second", "date_time_no_millis", "strict_date_time_no_millis":
			if t, ok := parseESDateIn(s, loc); ok {
				return t, true
			}
		default:
			if l := javaToGoLayout(f); l != "" {
				if t, err := time.ParseInLocation(l, s, loc); err == nil {
					return t, true
				}
			}
			if t, ok := parseESDateIn(s, loc); ok {
				return t, true
			}
		}
	}
	return time.Time{}, false
}

// javaToGoLayout translates the common Java DateTimeFormatter letters.
func javaToGoLayout(f string) string {
	r := strings.NewReplacer("yyyy", "2006", "uuuu", "2006", "yy", "06", "MMMM", "January", "MMM", "Jan", "MM", "01",
		"dd", "02", "HH", "15", "hh", "03", "mm", "04", "ss", "05", "SSSSSS", "000000", "SSS", "000", "a", "PM",
		"XXX", "Z07:00", "xxx", "-07:00", "Z", "-0700", "EEE", "Mon", "'T'", "T", "'", "")
	return r.Replace(f)
}

// formatESDate renders epoch ms like ES's strict_date_optional_time.
func formatESDate(ms int64, loc *time.Location) string {
	t := time.UnixMilli(ms).In(loc)
	if loc == time.UTC || loc == nil {
		return t.UTC().Format("2006-01-02T15:04:05.000Z")
	}
	return t.Format("2006-01-02T15:04:05.000Z07:00")
}

// formatDateAs renders per a custom format (used by agg "format" and
// docvalue_fields), defaulting to formatESDate.
func formatDateAs(ms int64, format string, loc *time.Location) string {
	if loc == nil {
		loc = time.UTC
	}
	f := strings.Split(format, "||")[0]
	switch f {
	case "", "strict_date_optional_time", "date_optional_time", "strict_date_optional_time_nanos", "date_time", "strict_date_time":
		return formatESDate(ms, loc)
	case "epoch_millis":
		return strconv.FormatInt(ms, 10)
	case "epoch_second":
		return strconv.FormatInt(ms/1000, 10)
	case "date", "strict_date", "yyyy-MM-dd":
		return time.UnixMilli(ms).In(loc).Format("2006-01-02")
	}
	if l := javaToGoLayout(f); l != "" {
		return time.UnixMilli(ms).In(loc).Format(l)
	}
	return formatESDate(ms, loc)
}

func esLocation(tz string) (*time.Location, error) {
	if tz == "" || tz == "Z" || tz == "UTC" || tz == "utc" {
		return time.UTC, nil
	}
	if (tz[0] == '+' || tz[0] == '-') && len(tz) >= 3 {
		s := strings.ReplaceAll(tz[1:], ":", "")
		if len(s) == 2 {
			s += "00"
		}
		h, err1 := strconv.Atoi(s[:2])
		m, err2 := strconv.Atoi(s[2:])
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("bad time zone %q", tz)
		}
		off := h*3600 + m*60
		if tz[0] == '-' {
			off = -off
		}
		return time.FixedZone(tz, off), nil
	}
	return time.LoadLocation(tz)
}

// dateMath evaluates an ES date math expression. roundUp selects the end
// of a rounded unit (for gt and lte bounds).
func dateMath(expr string, now int64, format string, loc *time.Location, roundUp bool) (int64, error) {
	var base time.Time
	rest := ""
	switch {
	case strings.HasPrefix(expr, "now"):
		base = time.UnixMilli(now).In(loc)
		rest = expr[3:]
	default:
		anchor := expr
		if i := strings.Index(expr, "||"); i >= 0 {
			anchor, rest = expr[:i], expr[i+2:]
		}
		t, ok := parseDateFormatted(anchor, format, loc)
		if !ok {
			return 0, fmt.Errorf("failed to parse date field [%s] with format [%s]", anchor, orDefault(format, "strict_date_optional_time||epoch_millis"))
		}
		base = t.In(loc)
	}
	for rest != "" {
		op := rest[0]
		rest = rest[1:]
		switch op {
		case '+', '-':
			i := 0
			for i < len(rest) && rest[i] >= '0' && rest[i] <= '9' {
				i++
			}
			n := 1
			if i > 0 {
				n, _ = strconv.Atoi(rest[:i])
			}
			if i >= len(rest) {
				return 0, fmt.Errorf("truncated date math [%s]", expr)
			}
			unit := rest[i]
			rest = rest[i+1:]
			if op == '-' {
				n = -n
			}
			base = addUnit(base, unit, n)
		case '/':
			if rest == "" {
				return 0, fmt.Errorf("truncated date math [%s]", expr)
			}
			unit := rest[0]
			rest = rest[1:]
			start := roundDown(base, unit)
			if roundUp {
				base = addUnit(start, unit, 1).Add(-time.Millisecond)
			} else {
				base = start
			}
		default:
			return 0, fmt.Errorf("unsupported date math [%s]", expr)
		}
	}
	return base.UnixMilli(), nil
}

func orDefault(s, d string) string {
	if s == "" {
		return d
	}
	return s
}

func addUnit(t time.Time, unit byte, n int) time.Time {
	switch unit {
	case 'y':
		return t.AddDate(n, 0, 0)
	case 'M':
		return t.AddDate(0, n, 0)
	case 'w':
		return t.AddDate(0, 0, 7*n)
	case 'd':
		return t.AddDate(0, 0, n)
	case 'h', 'H':
		return t.Add(time.Duration(n) * time.Hour)
	case 'm':
		return t.Add(time.Duration(n) * time.Minute)
	case 's':
		return t.Add(time.Duration(n) * time.Second)
	}
	return t
}

func roundDown(t time.Time, unit byte) time.Time {
	y, mo, d := t.Date()
	loc := t.Location()
	switch unit {
	case 'y':
		return time.Date(y, 1, 1, 0, 0, 0, 0, loc)
	case 'M':
		return time.Date(y, mo, 1, 0, 0, 0, 0, loc)
	case 'w':
		wd := (int(t.Weekday()) + 6) % 7 // Monday first
		return time.Date(y, mo, d-wd, 0, 0, 0, 0, loc)
	case 'd':
		return time.Date(y, mo, d, 0, 0, 0, 0, loc)
	case 'h', 'H':
		return time.Date(y, mo, d, t.Hour(), 0, 0, 0, loc)
	case 'm':
		return time.Date(y, mo, d, t.Hour(), t.Minute(), 0, 0, loc)
	case 's':
		return time.Date(y, mo, d, t.Hour(), t.Minute(), t.Second(), 0, loc)
	}
	return t
}

// parseInterval reads a date_histogram interval: calendar units (1d, day,
// 1M, month, ...) or fixed ones (30s, 12h, 90m).
func parseInterval(s string, calendar bool) (unit byte, fixed time.Duration, err error) {
	names := map[string]byte{"minute": 'm', "hour": 'h', "day": 'd', "week": 'w', "month": 'M', "quarter": 'q', "year": 'y', "second": 's'}
	if u, ok := names[s]; ok {
		return u, 0, nil
	}
	if calendar {
		if len(s) >= 2 && s[0] == '1' {
			u := s[len(s)-1]
			if s[1:len(s)-1] == "" && strings.ContainsRune("smhdwMqy", rune(u)) {
				return u, 0, nil
			}
		}
		return 0, 0, fmt.Errorf("The supplied interval [%s] could not be parsed as a calendar interval.", s)
	}
	d, perr := parseESDuration(s)
	if perr != nil || d <= 0 {
		return 0, 0, fmt.Errorf("failed to parse setting [date_histogram.fixedInterval] with value [%s] as a time value", s)
	}
	return 0, d, nil
}

// bucketKey returns the start (epoch ms) of the bucket holding ms.
func bucketKey(ms int64, unit byte, fixed time.Duration, offset time.Duration, loc *time.Location) int64 {
	if fixed > 0 {
		f := fixed.Milliseconds()
		// fixed intervals are aligned in the time zone too
		_, off := time.UnixMilli(ms).In(loc).Zone()
		x := ms + int64(off)*1000 - offset.Milliseconds()
		k := int64(math.Floor(float64(x)/float64(f))) * f
		return k - int64(off)*1000 + offset.Milliseconds()
	}
	t := time.UnixMilli(ms - offset.Milliseconds()).In(loc)
	var r time.Time
	if unit == 'q' {
		y, mo, _ := t.Date()
		r = time.Date(y, ((mo-1)/3)*3+1, 1, 0, 0, 0, 0, loc)
	} else {
		r = roundDown(t, unit)
	}
	return r.UnixMilli() + offset.Milliseconds()
}

func nextBucket(k int64, unit byte, fixed time.Duration, loc *time.Location) int64 {
	if fixed > 0 {
		return k + fixed.Milliseconds()
	}
	t := time.UnixMilli(k).In(loc)
	if unit == 'q' {
		return t.AddDate(0, 3, 0).UnixMilli()
	}
	return addUnit(t, unit, 1).UnixMilli()
}
