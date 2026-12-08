package brief

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// More PPL 3.x commands: streamstats, chart, bin, appendcol, appendpipe,
// addtotals, mvcombine, transpose, flatten, expand and spath, as
// OpenSearch 3.10.1 answers them (test_vectors/os_ppl).

type pplStreamstatsCmd struct {
	window  int
	current bool // the current row counts in its own statistics
	global  bool // a window counts all rows, not the group's
	// reset every group's statistics before or after a row where the
	// expression holds
	resetBefore, resetAfter pplExpr
	stats                   *pplStatsCmd
}

// pplChartCmd: limit (0 none) keeps the top (or bottom) limit values
// of the column split, by their aggregate; the rest are otherstr
// (dropped without useother); a null column value is nullstr (dropped
// without usenull).
type pplChartCmd struct {
	stats    *pplStatsCmd
	limit    int
	bottom   bool
	useother bool
	otherstr string
	usenull  bool
	nullstr  string
}

type pplBinCmd struct {
	field      pplName
	span       float64
	spanUnit   string // a time span's unit ("" a number)
	bins       int
	minspan    float64
	start, end *float64
	aligntime  string
	alias      string
}

type pplAppendcolCmd struct{ sub []pplCmd }

type pplAppendpipeCmd struct{ sub []pplCmd }

type pplAddtotalsCmd struct {
	row       bool
	col       bool
	fieldname string
	label     string
	fields    []pplName
}

type pplMvcombineCmd struct{ field pplName }

type pplTransposeCmd struct{ n int }

type pplFlattenCmd struct{ field pplName }

type pplExpandCmd struct{ field pplName }

type pplSpathCmd struct {
	input pplName
	path  string
	out   string
}

func init() {
	for _, k := range []string{"streamstats", "chart", "bin", "appendcol", "appendpipe", "addtotals", "mvcombine", "transpose",
		"flatten", "expand", "spath", "semi", "anti", "right", "full", "cross", "outer"} {
		pplMoreCommands[k] = true
	}
}

// options reads key=value options (the keys given) before a command's
// arguments.
func (p *pplParser) options(keys ...string) (map[string]pplTok, error) {
	out := map[string]pplTok{}
	for p.tok.kind == ptIdent && p.peek2().is("=") {
		k := strings.ToLower(p.tok.text)
		ok := false
		for _, x := range keys {
			ok = ok || x == k
		}
		if !ok {
			break
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
		out[k] = p.tok
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func pplTokBool(t pplTok, def bool) bool {
	switch strings.ToLower(t.text) {
	case "true":
		return true
	case "false":
		return false
	}
	return def
}

// pipe: [ cmd | cmd ... ] with no source
func (p *pplParser) pipe() ([]pplCmd, error) {
	if err := p.expectOp("["); err != nil {
		return nil, err
	}
	var cmds []pplCmd
	for {
		c, err := p.command()
		if err != nil {
			return nil, err
		}
		cmds = append(cmds, c)
		if !p.tok.is("|") {
			break
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
	if err := p.expectOp("]"); err != nil {
		return nil, err
	}
	return cmds, nil
}

func (p *pplParser) moreCommand2(kw string, kwTok pplTok) (pplCmd, bool, error) {
	switch kw {
	case "semi", "anti", "right", "full", "cross", "outer":
		if err := p.expectKw("join"); err != nil {
			return nil, true, err
		}
		c, err := p.join(kw)
		return c, true, err
	case "streamstats":
		c := &pplStreamstatsCmd{current: true, global: true}
		o := map[string]pplTok{}
		for p.tok.kind == ptIdent && p.peek2().is("=") {
			k := strings.ToLower(p.tok.text)
			if k != "window" && k != "current" && k != "global" && k != "reset_before" && k != "reset_after" {
				break
			}
			if err := p.advance(); err != nil {
				return nil, true, err
			}
			if err := p.advance(); err != nil {
				return nil, true, err
			}
			if k == "reset_before" || k == "reset_after" {
				// an expression: (e), or one comparison bound tighter
				// than the aggregations after it
				e, err := p.expr()
				if err != nil {
					return nil, true, err
				}
				if k == "reset_before" {
					c.resetBefore = e
				} else {
					c.resetAfter = e
				}
				continue
			}
			o[k] = p.tok
			if err := p.advance(); err != nil {
				return nil, true, err
			}
		}
		if w, ok := o["window"]; ok {
			c.window, _ = strconv.Atoi(w.text)
		}
		if v, ok := o["current"]; ok {
			c.current = pplTokBool(v, true)
		}
		if v, ok := o["global"]; ok {
			c.global = pplTokBool(v, true)
		}
		s, err := p.stats()
		if err != nil {
			return nil, true, err
		}
		c.stats = s.(*pplStatsCmd)
		return c, true, nil
	case "chart":
		o, err := p.options("limit", "useother", "otherstr", "nullstr", "usenull")
		if err != nil {
			return nil, true, err
		}
		cc := &pplChartCmd{limit: 10, useother: true, otherstr: "OTHER", usenull: true, nullstr: "NULL"}
		if v, ok := o["limit"]; ok {
			lt := strings.ToLower(v.text)
			switch {
			case strings.HasPrefix(lt, "top"):
				lt = lt[3:]
			case strings.HasPrefix(lt, "bottom"):
				lt, cc.bottom = lt[6:], true
			}
			n, err := strconv.Atoi(lt)
			if err != nil || n < 0 {
				return nil, true, p.syntaxErr(v.pos, v.text, "Expecting a limit like 10, top10 or bottom10.")
			}
			cc.limit = n
		}
		if v, ok := o["useother"]; ok {
			cc.useother = pplTokBool(v, true)
		}
		if v, ok := o["usenull"]; ok {
			cc.usenull = pplTokBool(v, true)
		}
		if v, ok := o["otherstr"]; ok {
			cc.otherstr = v.text
		}
		if v, ok := o["nullstr"]; ok {
			cc.nullstr = v.text
		}
		s, err := p.stats()
		if err != nil {
			return nil, true, err
		}
		sc := s.(*pplStatsCmd)
		if p.tok.is("over") && p.tok.kind == ptIdent {
			if err := p.advance(); err != nil {
				return nil, true, err
			}
			var by []pplGroupSpec
			for _, want := range []bool{true, false} {
				if !want {
					if !(p.tok.is("by") && p.tok.kind == ptIdent) {
						break
					}
					if err := p.advance(); err != nil {
						return nil, true, err
					}
				}
				n, err := p.fieldName()
				if err != nil {
					return nil, true, err
				}
				by = append(by, pplGroupSpec{e: &pplField{name: n.name, pos: n.pos}, text: n.name, fieldPos: n.pos})
			}
			sc.by = by
		}
		cc.stats = sc
		return cc, true, nil
	case "bin":
		f, err := p.fieldName()
		if err != nil {
			return nil, true, err
		}
		c := &pplBinCmd{field: f}
		o, err := p.options("span", "bins", "minspan", "start", "end", "aligntime")
		if err != nil {
			return nil, true, err
		}
		if s, ok := o["span"]; ok {
			i := 0
			for i < len(s.text) && (s.text[i] >= '0' && s.text[i] <= '9' || s.text[i] == '.') {
				i++
			}
			c.span, _ = strconv.ParseFloat(s.text[:i], 64)
			if i < len(s.text) {
				if c.spanUnit = pplSpanUnit(s.text[i:]); c.spanUnit == "" {
					return nil, true, p.syntaxErr(s.pos, s.text, "Expecting a span like 1h.")
				}
			}
		}
		if s, ok := o["bins"]; ok {
			c.bins, _ = strconv.Atoi(s.text)
		}
		if s, ok := o["minspan"]; ok {
			c.minspan, _ = strconv.ParseFloat(s.text, 64)
		}
		for _, k := range []string{"start", "end"} {
			if s, ok := o[k]; ok {
				f, err := strconv.ParseFloat(s.text, 64)
				if err != nil {
					return nil, true, p.syntaxErr(s.pos, s.text, "Expecting a number.")
				}
				if k == "start" {
					c.start = &f
				} else {
					c.end = &f
				}
			}
		}
		if s, ok := o["aligntime"]; ok {
			c.aligntime = strings.ToLower(s.text)
		}
		if p.tok.is("as") && p.tok.kind == ptIdent {
			if err := p.advance(); err != nil {
				return nil, true, err
			}
			a, err := p.fieldName()
			if err != nil {
				return nil, true, err
			}
			c.alias = a.name
		}
		return c, true, nil
	case "appendcol":
		if _, err := p.options("override"); err != nil {
			return nil, true, err
		}
		sub, err := p.pipe()
		return &pplAppendcolCmd{sub: sub}, true, err
	case "appendpipe":
		sub, err := p.pipe()
		return &pplAppendpipeCmd{sub: sub}, true, err
	case "addtotals":
		c := &pplAddtotalsCmd{row: true, fieldname: "Total", label: "Total"}
		for p.tok.kind == ptIdent && p.peek2().is("=") {
			k := strings.ToLower(p.tok.text)
			if err := p.advance(); err != nil {
				return nil, true, err
			}
			if err := p.advance(); err != nil {
				return nil, true, err
			}
			v := p.tok
			if k == "labelfield" {
				// OpenSearch 3.10.1's grammar refuses it
				return nil, true, p.syntaxErr(v.pos, p.src[v.pos:v.end], "Expecting tokens: 'ADDTOTALS'")
			}
			switch k {
			case "row":
				c.row = pplTokBool(v, true)
			case "col":
				c.col = pplTokBool(v, false)
			case "fieldname":
				c.fieldname = v.text
			case "label":
				c.label = v.text
			}
			if err := p.advance(); err != nil {
				return nil, true, err
			}
		}
		if p.tok.kind == ptIdent || p.tok.kind == ptQuoted {
			fs, err := p.fieldList()
			if err != nil {
				return nil, true, err
			}
			c.fields = fs
		}
		return c, true, nil
	case "mvcombine":
		f, err := p.fieldName()
		return &pplMvcombineCmd{field: f}, true, err
	case "transpose":
		c := &pplTransposeCmd{n: 5}
		if p.tok.kind == ptInt {
			c.n, _ = strconv.Atoi(p.tok.text)
			if err := p.advance(); err != nil {
				return nil, true, err
			}
		}
		return c, true, nil
	case "flatten":
		f, err := p.fieldName()
		return &pplFlattenCmd{field: f}, true, err
	case "expand":
		f, err := p.fieldName()
		return &pplExpandCmd{field: f}, true, err
	case "spath":
		o, err := p.options("input", "output", "path")
		if err != nil {
			return nil, true, err
		}
		in, ok := o["input"]
		if !ok {
			return nil, true, p.unexpected()
		}
		c := &pplSpathCmd{input: pplName{name: in.text, pos: in.pos}, path: o["path"].text, out: o["output"].text}
		return c, true, nil
	}
	return nil, false, nil
}

// ---------------- execution ----------------

func (t *pplTable) applyMore2(cmd pplCmd) (bool, error) {
	switch c := cmd.(type) {
	case *pplStreamstatsCmd:
		return true, t.streamstats(c)
	case *pplChartCmd:
		return true, t.chart(c)
	case *pplBinCmd:
		return true, t.bin(c)
	case *pplAddtotalsCmd:
		return true, t.addtotals(c)
	case *pplMvcombineCmd:
		return true, t.mvcombine(c)
	case *pplTransposeCmd:
		t.transpose(c)
		return true, nil
	case *pplFlattenCmd:
		_, err := t.lookup(c.field.name, c.field.pos)
		return true, err // OpenSearch 3.10.1 keeps the struct as it is
	case *pplExpandCmd:
		return true, t.expand(c)
	case *pplSpathCmd:
		return true, t.spath(c)
	}
	return false, nil
}

func (t *pplTable) streamstats(c *pplStreamstatsCmd) error {
	var aggs []*pplAgg
	for _, a := range c.stats.aggs {
		g, err := t.compileAgg(a)
		if err != nil {
			return err
		}
		aggs = append(aggs, g)
	}
	keys, err := t.groupKeys(c.stats.by)
	if err != nil {
		return err
	}
	var before, after *pplCExpr
	for _, x := range []struct {
		e   pplExpr
		out **pplCExpr
	}{{c.resetBefore, &before}, {c.resetAfter, &after}} {
		if x.e != nil {
			if *x.out, err = t.compiler().compile(x.e); err != nil {
				return err
			}
		}
	}
	holds := func(e *pplCExpr, r []any) bool {
		b, _ := e.eval(r).(bool)
		return b
	}
	tsCol := t.find("@timestamp")
	// since the last reset: each group's rows, and all rows with their
	// group (for a global window)
	type keyed struct {
		k string
		r []any
	}
	seen := map[string][][]any{}
	var all []keyed
	out := make([][]any, len(t.rows))
	for k, r := range t.rows {
		if before != nil && holds(before, r) {
			seen, all = map[string][][]any{}, nil
		}
		kv, skip := keyOf(keys, r)
		vals := make([]any, len(aggs))
		if !skip {
			b, _ := json.Marshal(pplJSONable(kv))
			key := string(b)
			g := append(seen[key], r)
			seen[key] = g
			all = append(all, keyed{key, r})
			var win [][]any
			switch {
			case c.window > 0 && c.global && len(keys) > 0:
				// the last window rows of all, then this group's
				w := all
				if !c.current {
					w = w[:len(w)-1]
				}
				if len(w) > c.window {
					w = w[len(w)-c.window:]
				}
				for _, x := range w {
					if x.k == key {
						win = append(win, x.r)
					}
				}
			default:
				win = g
				if !c.current {
					win = g[:len(g)-1]
				}
				if c.window > 0 && len(win) > c.window {
					win = win[len(win)-c.window:]
				}
			}
			for i, a := range aggs {
				if len(win) == 0 && !strings.HasPrefix(strings.ToLower(a.spec.text), "count") {
					continue // only a count is defined over no rows
				}
				vals[i] = a.compute(win, tsCol)
			}
		}
		out[k] = vals
		if after != nil && holds(after, r) {
			seen, all = map[string][][]any{}, nil
		}
	}
	for i, a := range aggs {
		name := a.spec.text
		if a.spec.alias != "" {
			name = a.spec.alias
		}
		t.cols = append(t.cols, pplCol{name: name, typ: a.typ})
		for k := range t.rows {
			t.rows[k] = append(t.rows[k], out[k][i])
		}
	}
	return nil
}

// chart: stats with the group columns first, the grouping columns after
// the first as strings (booleans upper-case), groups with a null key
// dropped.
func (t *pplTable) chart(c *pplChartCmd) error {
	if len(c.stats.by) == 2 {
		if err := t.chartSplit(c); err != nil {
			return err
		}
	}
	if err := t.stats(c.stats); err != nil {
		return err
	}
	na := len(c.stats.aggs)
	nk := len(t.cols) - na
	cols := append(append([]pplCol{}, t.cols[na:]...), t.cols[:na]...)
	for i := 1; i < nk; i++ {
		cols[i].typ = "string"
	}
	var rows [][]any
	for _, r := range t.rows {
		nr := append(append([]any{}, r[na:]...), r[:na]...)
		null := false
		for i := 0; i < nk; i++ {
			null = null || nr[i] == nil
			if i > 0 && nr[i] != nil {
				if b, ok := nr[i].(bool); ok {
					nr[i] = strings.ToUpper(strconv.FormatBool(b))
				} else {
					nr[i] = pplText(nr[i], t.cols[na+i].typ)
				}
			}
		}
		if !null {
			rows = append(rows, nr)
		}
	}
	t.cols, t.rows = cols, rows
	return nil
}

// chartSplit readies the column split of chart over x by y: its values
// as strings (booleans upper-case), nulls nullstr (or dropped), and those
// outside the top (or bottom) limit by their aggregate over all rows
// otherstr (or dropped).
func (t *pplTable) chartSplit(c *pplChartCmd) error {
	split := c.stats.by[1]
	j, err := t.lookup(split.text, split.fieldPos)
	if err != nil {
		return err
	}
	str := func(v any) any {
		if v == nil {
			return nil
		}
		if b, ok := v.(bool); ok {
			return strings.ToUpper(strconv.FormatBool(b))
		}
		return pplText(v, t.cols[j].typ)
	}
	var rows [][]any
	for _, r := range t.rows {
		r[j] = str(r[j])
		if r[j] == nil {
			if !c.usenull {
				continue
			}
			r[j] = c.nullstr
		}
		rows = append(rows, r)
	}
	t.rows = rows
	t.cols[j].typ = "string"
	if c.limit <= 0 || len(c.stats.aggs) == 0 {
		return nil
	}
	// each value's aggregate over all rows
	rank := t.copyTable()
	rs := &pplStatsCmd{aggs: c.stats.aggs[:1], by: []pplGroupSpec{split}}
	if err := rank.stats(rs); err != nil {
		return err
	}
	type val struct {
		v     string
		total float64
	}
	var vals []val
	for _, r := range rank.rows {
		v, _ := r[1].(string)
		if v == c.nullstr && c.usenull {
			continue // null keeps its own column
		}
		f, _ := pplF(r[0])
		vals = append(vals, val{v, f})
	}
	if len(vals) <= c.limit {
		return nil
	}
	sort.SliceStable(vals, func(a, b int) bool {
		if vals[a].total != vals[b].total {
			return (vals[a].total > vals[b].total) != c.bottom
		}
		return vals[a].v < vals[b].v
	})
	keep := map[string]bool{}
	for _, v := range vals[:c.limit] {
		keep[v.v] = true
	}
	rows = rows[:0]
	for _, r := range t.rows {
		v, _ := r[j].(string)
		if !keep[v] && !(c.usenull && v == c.nullstr) {
			if !c.useother {
				continue
			}
			r[j] = c.otherstr
		}
		rows = append(rows, r)
	}
	t.rows = rows
	return nil
}

func pplBinNum(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e15 {
		return strconv.FormatInt(int64(f), 10)
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

func (t *pplTable) bin(c *pplBinCmd) error {
	i, err := t.lookup(c.field.name, c.field.pos)
	if err != nil {
		return err
	}
	if pplIsTime(t.cols[i].typ) {
		return t.binTime(c, i)
	}
	width := c.span
	if width <= 0 {
		// the range, widened by start and end
		lo, hi, any := math.Inf(1), math.Inf(-1), false
		for _, r := range t.rows {
			if f, ok := pplF(r[i]); ok && r[i] != nil {
				lo, hi, any = math.Min(lo, f), math.Max(hi, f), true
			}
		}
		if c.start != nil {
			lo, any = math.Min(lo, *c.start), true
		}
		if c.end != nil {
			hi, any = math.Max(hi, *c.end), true
		}
		switch {
		case !any || hi <= lo:
			width = 1
		case c.bins > 0:
			width = math.Pow(10, math.Ceil(math.Log10((hi-lo)/float64(c.bins))))
		default:
			// a tenth of the range's power of ten
			width = math.Pow(10, math.Ceil(math.Log10(hi-lo))-1)
		}
		for c.minspan > 0 && width < c.minspan {
			width *= 10
		}
	}
	if width <= 0 {
		width = 1
	}
	for _, r := range t.rows {
		f, ok := pplF(r[i])
		if r[i] == nil || !ok {
			r[i] = nil
			continue
		}
		lo := math.Floor(f/width) * width
		r[i] = pplBinNum(lo) + "-" + pplBinNum(lo+width)
	}
	name := c.field.name
	if c.alias != "" {
		name = c.alias
	}
	t.cols[i] = pplCol{name: name, typ: "string"}
	return nil
}

// binTime floors a time column to the span, aligned to the epoch, or
// to the earliest or latest time (aligntime).
func (t *pplTable) binTime(c *pplBinCmd, i int) error {
	if c.bins > 0 && c.span <= 0 {
		return &pplError{status: 500, typ: "SQLException", code: "UNSUPPORTED_OPERATION",
			reason:     "The 'bins' parameter is not supported on a timestamp field in this context.",
			suggestion: "check pushdown is enabled and review the aggregation",
			context:    obsObj{{"is_window_bin_on_time_field", true}},
			details: "The 'bins' parameter on timestamp fields requires: (1) pushdown to be enabled (controlled by " +
				"plugins.calcite.pushdown.enabled, enabled by default), and (2) the timestamp field to be used as an " +
				"aggregation bucket (e.g., 'stats count() by @timestamp').",
			location: []string{"while compiling the optimized query plan for physical execution"}}
	}
	sp := &pplSpan{value: c.span, unit: c.spanUnit}
	if sp.unit == "" {
		sp.unit = "ms"
	}
	var off time.Duration
	if c.aligntime == "earliest" || c.aligntime == "latest" {
		var ref time.Time
		for _, r := range t.rows {
			if tv, ok := r[i].(time.Time); ok {
				if ref.IsZero() || (c.aligntime == "earliest") == tv.Before(ref) {
					ref = tv
				}
			}
		}
		if b, ok := pplSpanKey(ref, sp).(time.Time); ok && !ref.IsZero() {
			off = ref.Sub(b)
		}
	}
	for _, r := range t.rows {
		tv, ok := r[i].(time.Time)
		if !ok {
			r[i] = nil
			continue
		}
		b, _ := pplSpanKey(tv.Add(-off), sp).(time.Time)
		r[i] = b.Add(off)
	}
	if c.alias != "" {
		t.cols[i].name = c.alias
	}
	return nil
}

func (t *pplTable) addtotals(c *pplAddtotalsCmd) error {
	var idx []int
	if len(c.fields) > 0 {
		for _, f := range c.fields {
			i, err := t.lookup(f.name, f.pos)
			if err != nil {
				return err
			}
			idx = append(idx, i)
		}
	} else {
		for _, i := range t.visibleCols() {
			if pplIsNumericType(t.cols[i].typ) {
				idx = append(idx, i)
			}
		}
	}
	allInt := true
	for _, i := range idx {
		allInt = allInt && pplIsInt(t.cols[i].typ)
	}
	typ := "double"
	if allInt {
		typ = "bigint"
	}
	sumOf := func(r []any) any {
		var si int64
		var sf float64
		for _, i := range idx {
			if r[i] == nil {
				return nil
			}
			if allInt {
				n, _ := pplI(r[i])
				si += n
			} else {
				f, _ := pplF(r[i])
				sf += f
			}
		}
		if allInt {
			return si
		}
		return sf
	}
	if c.row {
		t.cols = append(t.cols, pplCol{name: c.fieldname, typ: typ})
		for k, r := range t.rows {
			t.rows[k] = append(r, sumOf(r))
		}
	}
	if c.col {
		tot := make([]any, len(t.cols))
		for _, i := range idx {
			var si int64
			var sf float64
			for _, r := range t.rows {
				if pplIsInt(t.cols[i].typ) {
					n, _ := pplI(r[i])
					si += n
				} else {
					f, _ := pplF(r[i])
					sf += f
				}
			}
			if pplIsInt(t.cols[i].typ) {
				tot[i] = si
			} else {
				tot[i] = sf
			}
		}
		t.rows = append(t.rows, tot)
	}
	return nil
}

func pplIsNumericType(typ string) bool {
	switch typ {
	case "bigint", "int", "smallint", "tinyint", "double", "float":
		return true
	}
	return false
}

// mvcombine: rows equal on the other columns become one, the field's
// non-null values in an array (null if none), in first-appearance order.
func (t *pplTable) mvcombine(c *pplMvcombineCmd) error {
	i, err := t.lookup(c.field.name, c.field.pos)
	if err != nil {
		return err
	}
	type grp struct {
		row  []any
		vals []any
	}
	byKey := map[string]*grp{}
	var order []*grp
	for _, r := range t.rows {
		kr := append(append([]any{}, r[:i]...), r[i+1:]...)
		b, _ := json.Marshal(pplJSONable(kr))
		g := byKey[string(b)]
		if g == nil {
			g = &grp{row: append([]any{}, r...)}
			byKey[string(b)] = g
			order = append(order, g)
		}
		if r[i] != nil {
			g.vals = append(g.vals, r[i])
		}
	}
	var rows [][]any
	for _, g := range order {
		if g.vals != nil {
			g.row[i] = g.vals
		} else {
			g.row[i] = nil
		}
		rows = append(rows, g.row)
	}
	t.cols[i].typ = "array"
	t.rows = rows
	return nil
}

// transpose: one row per column, its first n rows' values as strings.
func (t *pplTable) transpose(c *pplTransposeCmd) {
	cols := []pplCol{{name: "column", typ: "string"}}
	for k := 1; k <= c.n; k++ {
		cols = append(cols, pplCol{name: fmt.Sprintf("row %d", k), typ: "string"})
	}
	var rows [][]any
	for _, i := range t.visibleCols() {
		r := []any{t.cols[i].name}
		for k := 0; k < c.n; k++ {
			if k < len(t.rows) && t.rows[k][i] != nil {
				r = append(r, pplText(t.rows[k][i], t.cols[i].typ))
			} else {
				r = append(r, nil)
			}
		}
		rows = append(rows, r)
	}
	t.cols, t.rows, t.implicit, t.sorted = cols, rows, false, false
}

func (t *pplTable) expand(c *pplExpandCmd) error {
	i, err := t.lookup(c.field.name, c.field.pos)
	if err != nil {
		return err
	}
	typ := ""
	var rows [][]any
	for _, r := range t.rows {
		arr, ok := r[i].([]any)
		if !ok {
			rows = append(rows, r)
			continue
		}
		for _, v := range arr {
			nr := append([]any{}, r...)
			nr[i] = v
			rows = append(rows, nr)
			if typ == "" && v != nil {
				switch v.(type) {
				case int64, int:
					typ = "int"
				case float64:
					typ = "double"
				case bool:
					typ = "boolean"
				default:
					typ = "string"
				}
			}
		}
	}
	if typ != "" {
		t.cols[i].typ = typ
	}
	t.rows = rows
	return nil
}

// spath: the input's JSON text as a struct (an empty one when it is not
// a JSON object).
func (t *pplTable) spath(c *pplSpathCmd) error {
	i, err := t.lookup(c.input.name, c.input.pos)
	if err != nil {
		return err
	}
	for _, r := range t.rows {
		if r[i] == nil {
			continue
		}
		v, err := pplDecodeOrdered([]byte(pplText(r[i], t.cols[i].typ)))
		if o, ok := v.(*pplJObj); ok && err == nil {
			r[i] = o
		} else {
			r[i] = &pplJObj{m: map[string]any{}}
		}
	}
	t.cols[i] = pplCol{name: t.cols[i].name, typ: "struct"}
	return nil
}

// ---------------- with sub-pipelines ----------------

// copyTable is a deep enough copy for a sub-pipeline to change.
func (t *pplTable) copyTable() *pplTable {
	n := *t
	n.cols = append([]pplCol{}, t.cols...)
	n.rows = make([][]any, len(t.rows))
	for k, r := range t.rows {
		n.rows[k] = append([]any{}, r...)
	}
	return &n
}

// appendcolWith adds the sub-result's columns beside the table's, row by
// row.
func (t *pplTable) appendcolWith(rt *pplTable) {
	var rc []int
	for _, j := range rt.visibleCols() {
		rc = append(rc, j)
	}
	n := len(t.cols)
	for _, j := range rc {
		t.cols = append(t.cols, rt.cols[j])
	}
	for len(t.rows) < len(rt.rows) {
		t.rows = append(t.rows, make([]any, n))
	}
	for k := range t.rows {
		for _, j := range rc {
			var v any
			if k < len(rt.rows) {
				v = rt.rows[k][j]
			}
			t.rows[k] = append(t.rows[k], v)
		}
	}
}
