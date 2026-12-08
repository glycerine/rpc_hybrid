package brief

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// More PPL commands of OpenSearch 3.10.1's engine: reverse, regex, rex,
// replace, trendline, and the commands that read another source:
// lookup, join and append (run by pplRun, which can reach indices).
// Shapes and orders are pinned by test_vectors/os_ppl (the ppl-h index
// is the lookup and join table).

type pplReverseCmd struct{}

type pplRegexCmd struct {
	field pplName
	neg   bool
	pat   string
}

type pplRexCmd struct {
	field pplName
	sed   bool
	pat   string
}

type pplReplaceCmd struct {
	pairs  [][2]string
	fields []pplName
}

type pplTrend struct {
	fn    string // sma or wma
	n     int
	field pplName
	alias string
}

type pplTrendlineCmd struct{ items []pplTrend }

type pplLookupKey struct{ lk, sk pplName }

type pplLookupOut struct {
	f  pplName
	as string
}

type pplLookupCmd struct {
	index  pplName
	keys   []pplLookupKey
	append bool
	outs   []pplLookupOut
}

type pplJoinCmd struct {
	typ            string // inner or left
	lalias, ralias string
	on             [][2]pplName // left field, right field
	index          []pplName
	sub            []pplCmd
}

type pplAppendCmd struct{ sub []pplCmd }

var pplMoreCommands = map[string]bool{"reverse": true, "regex": true, "rex": true, "replace": true, "trendline": true,
	"lookup": true, "join": true, "append": true, "left": true, "inner": true}

// moreCommand parses the commands of this file; the keyword is consumed.
func (p *pplParser) moreCommand(kw string, kwTok pplTok) (pplCmd, error) {
	if c, ok, err := p.moreCommand2(kw, kwTok); ok {
		return c, err
	}
	switch kw {
	case "reverse":
		return &pplReverseCmd{}, nil
	case "regex":
		f, err := p.fieldName()
		if err != nil {
			return nil, err
		}
		c := &pplRegexCmd{field: f}
		switch {
		case p.tok.is("!="):
			c.neg = true
		case p.tok.is("="):
		default:
			return nil, p.unexpected()
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
		if p.tok.kind != ptString {
			return nil, p.unexpected()
		}
		c.pat = p.tok.text
		return c, p.advance()
	case "rex":
		c := &pplRexCmd{}
		for p.tok.kind == ptIdent && p.peek2().is("=") {
			k := strings.ToLower(p.tok.text)
			if err := p.advance(); err != nil {
				return nil, err
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
			switch k {
			case "field":
				f, err := p.fieldName()
				if err != nil {
					return nil, err
				}
				c.field = f
				continue
			case "mode":
				c.sed = p.tok.is("sed")
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		if p.tok.kind != ptString || c.field.name == "" {
			return nil, p.unexpected()
		}
		c.pat = p.tok.text
		return c, p.advance()
	case "replace":
		c := &pplReplaceCmd{}
		for {
			if p.tok.kind != ptString {
				return nil, p.unexpected()
			}
			from := p.tok.text
			if err := p.advance(); err != nil {
				return nil, err
			}
			if err := p.expectKw("with"); err != nil {
				return nil, err
			}
			if p.tok.kind != ptString {
				return nil, p.unexpected()
			}
			c.pairs = append(c.pairs, [2]string{from, p.tok.text})
			if err := p.advance(); err != nil {
				return nil, err
			}
			if !p.tok.is(",") {
				break
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		if err := p.expectKw("in"); err != nil {
			return nil, err
		}
		fs, err := p.fieldList()
		if err != nil {
			return nil, err
		}
		c.fields = fs
		return c, nil
	case "trendline":
		c := &pplTrendlineCmd{}
		for p.tok.is("sma") || p.tok.is("wma") {
			it := pplTrend{fn: strings.ToLower(p.tok.text)}
			if err := p.advance(); err != nil {
				return nil, err
			}
			if err := p.expectOp("("); err != nil {
				return nil, err
			}
			if p.tok.kind != ptInt {
				return nil, p.unexpected()
			}
			it.n, _ = strconv.Atoi(p.tok.text)
			if err := p.advance(); err != nil {
				return nil, err
			}
			if err := p.expectOp(","); err != nil {
				return nil, err
			}
			f, err := p.fieldName()
			if err != nil {
				return nil, err
			}
			it.field = f
			if err := p.expectOp(")"); err != nil {
				return nil, err
			}
			it.alias = f.name + "_trendline"
			if p.tok.is("as") && p.tok.kind == ptIdent {
				if err := p.advance(); err != nil {
					return nil, err
				}
				a, err := p.fieldName()
				if err != nil {
					return nil, err
				}
				it.alias = a.name
			}
			c.items = append(c.items, it)
		}
		if len(c.items) == 0 {
			return nil, p.unexpected()
		}
		return c, nil
	case "lookup":
		// the index name is read raw (it may hold '-')
		p.nxt = kwTok.end
		names, err := p.indexNames()
		if err != nil {
			return nil, err
		}
		c := &pplLookupCmd{index: names[0]}
		for {
			lk, err := p.fieldName()
			if err != nil {
				return nil, err
			}
			k := pplLookupKey{lk: lk, sk: lk}
			if p.tok.is("as") && p.tok.kind == ptIdent {
				if err := p.advance(); err != nil {
					return nil, err
				}
				if k.sk, err = p.fieldName(); err != nil {
					return nil, err
				}
			}
			c.keys = append(c.keys, k)
			if !p.tok.is(",") {
				break
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		if p.tok.is("replace") || p.tok.is("append") {
			c.append = p.tok.is("append")
			if err := p.advance(); err != nil {
				return nil, err
			}
			for {
				f, err := p.fieldName()
				if err != nil {
					return nil, err
				}
				o := pplLookupOut{f: f, as: f.name}
				if p.tok.is("as") && p.tok.kind == ptIdent {
					if err := p.advance(); err != nil {
						return nil, err
					}
					a, err := p.fieldName()
					if err != nil {
						return nil, err
					}
					o.as = a.name
				}
				c.outs = append(c.outs, o)
				if !p.tok.is(",") {
					break
				}
				if err := p.advance(); err != nil {
					return nil, err
				}
			}
		}
		return c, nil
	case "left", "inner":
		if err := p.expectKw("join"); err != nil {
			return nil, err
		}
		return p.join(kw)
	case "join":
		return p.join("inner")
	case "append":
		sub, err := p.subsearch()
		if err != nil {
			return nil, err
		}
		return &pplAppendCmd{sub: sub}, nil
	}
	return nil, p.unexpected()
}

// join [type=..] [left=a] [right=b] (on <l> = <r> [and ...] | <fields>) (<index> | [subsearch])
func (p *pplParser) join(typ string) (pplCmd, error) {
	c := &pplJoinCmd{typ: typ}
	for p.tok.kind == ptIdent && p.peek2().is("=") && !p.tok.is("on") {
		k := strings.ToLower(p.tok.text)
		if err := p.advance(); err != nil {
			return nil, err
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
		v := p.tok.text
		if err := p.advance(); err != nil {
			return nil, err
		}
		switch k {
		case "type":
			c.typ = strings.ToLower(v)
		case "left":
			c.lalias = v
		case "right":
			c.ralias = v
		}
	}
	switch c.typ {
	case "outer":
		c.typ = "left"
	case "right", "full":
		return nil, &pplError{status: 400, plainType: "SemanticCheckException",
			details: fmt.Sprintf("Join type %s is performance sensitive. Set plugins.calcite.all_join_types.allowed to true to enable it.", strings.ToUpper(c.typ))}
	}
	if (c.lalias != "" || c.ralias != "") && !p.tok.is("on") && !p.tok.is("[") {
		t := p.tok
		end := t.pos // the index name, raw
		for end < len(p.src) && !strings.ContainsRune(" \t\n\r|,()=", rune(p.src[end])) {
			end++
		}
		return nil, p.syntaxErr(t.pos, p.src[t.pos:end], "Expecting tokens: 'WHERE', 'ON', 'HINT.LEFT', 'HINT.RIGHT'")
	}
	side := func(n pplName) (string, bool) { // the name without its alias, and whether it names the right side
		if c.ralias != "" && strings.HasPrefix(n.name, c.ralias+".") {
			return strings.TrimPrefix(n.name, c.ralias+"."), true
		}
		if c.lalias != "" && strings.HasPrefix(n.name, c.lalias+".") {
			return strings.TrimPrefix(n.name, c.lalias+"."), false
		}
		return n.name, false
	}
	if p.tok.is("on") {
		if err := p.advance(); err != nil {
			return nil, err
		}
		for {
			a, err := p.fieldName()
			if err != nil {
				return nil, err
			}
			if err := p.expectOp("="); err != nil {
				return nil, err
			}
			b, err := p.fieldName()
			if err != nil {
				return nil, err
			}
			an, ar := side(a)
			bn, br := side(b)
			if ar && !br {
				an, bn = bn, an
			}
			c.on = append(c.on, [2]pplName{{name: an, pos: a.pos}, {name: bn, pos: b.pos}})
			if !(p.tok.is("and") && p.tok.kind == ptIdent) {
				break
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
	} else if !p.tok.is("[") {
		// a field list, then the index: the last name is the index
		start := p.tok
		var fs []pplName
		for p.tok.kind == ptIdent || p.tok.kind == ptQuoted {
			nxt := p.peek2()
			if !nxt.is(",") {
				break // this is the index
			}
			f, err := p.fieldName()
			if err != nil {
				return nil, err
			}
			fs = append(fs, f)
			if err := p.advance(); err != nil { // the comma
				return nil, err
			}
		}
		if p.tok.kind == ptIdent || p.tok.kind == ptQuoted {
			// one more field before the index?
			if p.peek2().kind == ptIdent || p.peek2().is("[") {
				f, err := p.fieldName()
				if err != nil {
					return nil, err
				}
				fs = append(fs, f)
			}
		}
		if len(fs) == 0 {
			return nil, p.syntaxErr(start.pos, start.text, "Expecting join criteria.")
		}
		for _, f := range fs {
			c.on = append(c.on, [2]pplName{f, f})
		}
	}
	if p.tok.is("[") {
		sub, err := p.subsearch()
		if err != nil {
			return nil, err
		}
		c.sub = sub
		return c, nil
	}
	// the index name, read raw from the current token
	p.nxt = p.tok.pos
	names, err := p.indexNames()
	if err != nil {
		return nil, err
	}
	c.index = names
	return c, nil
}

// subsearch: [ source=... | ... ]
func (p *pplParser) subsearch() ([]pplCmd, error) {
	if err := p.expectOp("["); err != nil {
		return nil, err
	}
	if p.tok.is("search") {
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
	first, err := p.source()
	if err != nil {
		return nil, err
	}
	cmds := []pplCmd{first}
	for p.tok.is("|") {
		if err := p.advance(); err != nil {
			return nil, err
		}
		c, err := p.command()
		if err != nil {
			return nil, err
		}
		cmds = append(cmds, c)
	}
	if err := p.expectOp("]"); err != nil {
		return nil, err
	}
	return cmds, nil
}

// ---------------- execution: one table ----------------

func (t *pplTable) applyMore(cmd pplCmd) (bool, error) {
	switch c := cmd.(type) {
	case *pplReverseCmd:
		// OpenSearch reverses the order a sort set; with none, it is kept
		if t.sorted {
			for i, j := 0, len(t.rows)-1; i < j; i, j = i+1, j-1 {
				t.rows[i], t.rows[j] = t.rows[j], t.rows[i]
			}
		}
	case *pplRegexCmd:
		i, err := t.lookup(c.field.name, c.field.pos)
		if err != nil {
			return true, err
		}
		re, rerr := regexp.Compile(c.pat)
		if rerr != nil {
			return true, pplSemantic("IllegalArgumentException", fmt.Sprintf("Invalid regex pattern: %v", rerr))
		}
		var out [][]any
		for _, r := range t.rows {
			if r[i] == nil {
				continue
			}
			if re.MatchString(pplText(r[i], t.cols[i].typ)) != c.neg {
				out = append(out, r)
			}
		}
		t.rows = out
	case *pplRexCmd:
		return true, t.rex(c)
	case *pplReplaceCmd:
		var idx []int
		for _, f := range c.fields {
			i, err := t.lookup(f.name, f.pos)
			if err != nil {
				return true, err
			}
			idx = append(idx, i)
		}
		for _, r := range t.rows {
			for _, i := range idx {
				s, ok := r[i].(string)
				if !ok {
					continue
				}
				for _, pr := range c.pairs {
					s = strings.ReplaceAll(s, pr[0], pr[1])
				}
				r[i] = s
			}
		}
	case *pplTrendlineCmd:
		return true, t.trendline(c)
	default:
		return t.applyMore2(cmd)
	}
	return true, nil
}

func (t *pplTable) rex(c *pplRexCmd) error {
	i := t.find(c.field.name)
	if i < 0 {
		err := t.fieldNotFound(c.field.name, c.field.pos)
		if pe, ok := err.(*pplError); ok {
			var ctx obsObj
			for _, kv := range pe.context {
				ctx = append(ctx, kv)
				if kv.k == "requested_field" {
					ctx = append(ctx, obsKV{k: "command", v: "rex"})
				}
			}
			pe.context = ctx
			pe.location = append(pe.location, "while processing the rex command")
		}
		return err
	}
	typ := t.cols[i].typ
	if c.sed {
		re, repl, all, err := pplSedExpr(c.pat)
		if err != nil {
			return err
		}
		for _, r := range t.rows {
			if r[i] == nil {
				continue
			}
			s := pplText(r[i], typ)
			if all {
				s = re.ReplaceAllString(s, repl)
			} else if loc := re.FindStringSubmatchIndex(s); loc != nil {
				s = s[:loc[0]] + string(re.ExpandString(nil, repl, s, loc)) + s[loc[1]:]
			}
			r[i] = s
		}
		return nil
	}
	re, rerr := regexp.Compile(c.pat)
	if rerr != nil {
		return pplSemantic("IllegalArgumentException", fmt.Sprintf("Invalid regex pattern: %v", rerr))
	}
	names := re.SubexpNames()
	var targets []int
	for _, name := range names[1:] {
		if name == "" {
			continue
		}
		j := t.find(name)
		if j < 0 {
			t.cols = append(t.cols, pplCol{name: name, typ: "string"})
			for k, r := range t.rows {
				t.rows[k] = append(r, nil)
			}
			j = len(t.cols) - 1
		} else {
			t.cols[j] = pplCol{name: name, typ: "string"}
		}
		targets = append(targets, j)
	}
	for _, r := range t.rows {
		var m []string
		if r[i] != nil {
			m = re.FindStringSubmatch(pplText(r[i], typ))
		}
		k := 0
		for g := 1; g < len(names); g++ {
			if names[g] == "" {
				continue
			}
			if m != nil {
				r[targets[k]] = m[g]
			} else {
				r[targets[k]] = nil
			}
			k++
		}
	}
	return nil
}

// pplSedExpr parses s/regex/replacement/flags (Java's $1 groups).
func pplSedExpr(s string) (*regexp.Regexp, string, bool, error) {
	bad := pplSemantic("IllegalArgumentException", "Invalid sed expression: "+s)
	if len(s) < 2 || s[0] != 's' {
		return nil, "", false, bad
	}
	parts := strings.Split(s[2:], string(s[1]))
	if len(parts) != 3 {
		return nil, "", false, bad
	}
	re, err := regexp.Compile(parts[0])
	if err != nil {
		return nil, "", false, bad
	}
	repl := regexp.MustCompile(`\$(\d+)`).ReplaceAllString(parts[1], "$${$1}")
	repl = regexp.MustCompile(`\\(\d)`).ReplaceAllString(repl, "$${$1}")
	return re, repl, strings.Contains(parts[2], "g"), nil
}

// trendline: moving averages over the rows in order; rows where an
// averaged field is null are dropped first.
func (t *pplTable) trendline(c *pplTrendlineCmd) error {
	var idx []int
	for _, it := range c.items {
		i, err := t.lookup(it.field.name, it.field.pos)
		if err != nil {
			return err
		}
		idx = append(idx, i)
	}
	var rows [][]any
	for _, r := range t.rows {
		ok := true
		for _, i := range idx {
			if r[i] == nil {
				ok = false
			}
		}
		if ok {
			rows = append(rows, r)
		}
	}
	for n, it := range c.items {
		vals := make([]float64, len(rows))
		for k, r := range rows {
			vals[k], _ = pplF(r[idx[n]])
		}
		out := make([]any, len(rows))
		for k := range rows {
			if k+1 < it.n || it.n <= 0 {
				continue
			}
			w := vals[k+1-it.n : k+1]
			if it.fn == "wma" {
				sum, wsum := 0.0, 0.0
				for j, v := range w {
					sum += v * float64(j+1)
					wsum += float64(j + 1)
				}
				out[k] = sum / wsum
			} else {
				sum := 0.0
				for _, v := range w {
					sum += v
				}
				out[k] = sum / float64(it.n)
			}
		}
		j := t.find(it.alias)
		if j < 0 {
			t.cols = append(t.cols, pplCol{name: it.alias, typ: "double"})
			for k := range rows {
				rows[k] = append(rows[k], out[k])
			}
			continue
		}
		t.cols[j] = pplCol{name: it.alias, typ: "double"}
		for k := range rows {
			rows[k][j] = out[k]
		}
	}
	t.rows = rows
	return nil
}

// ---------------- execution: other sources ----------------

// pplKeyOf is a row's join key (false when a part is null).
func pplKeyOf(r []any, idx []int) (string, bool) {
	var b strings.Builder
	for _, i := range idx {
		if r[i] == nil {
			return "", false
		}
		fmt.Fprintf(&b, "%T:%v\x00", r[i], r[i])
	}
	return b.String(), true
}

// pplJoinRows pairs left rows with right rows on keys, in OpenSearch's
// order: by right row, the matching left rows in their order; then, for
// a left join, the unmatched left rows (paired with nil).
func pplJoinRows(left [][]any, lidx []int, right [][]any, ridx []int, outer bool) (pairs [][2][]any) {
	byKey := map[string][]int{}
	for i, r := range left {
		if k, ok := pplKeyOf(r, lidx); ok {
			byKey[k] = append(byKey[k], i)
		}
	}
	matched := make([]bool, len(left))
	for _, rr := range right {
		k, ok := pplKeyOf(rr, ridx)
		if !ok {
			continue
		}
		for _, i := range byKey[k] {
			pairs = append(pairs, [2][]any{left[i], rr})
			matched[i] = true
		}
	}
	if outer {
		for i, r := range left {
			if !matched[i] {
				pairs = append(pairs, [2][]any{r, nil})
			}
		}
	}
	return pairs
}

// visibleCols are a table's columns a joined table takes: not metadata.
func (t *pplTable) visibleCols() []int {
	var out []int
	for i, c := range t.cols {
		if !c.meta {
			out = append(out, i)
		}
	}
	return out
}

func (t *pplTable) lookupWith(c *pplLookupCmd, rt *pplTable) error {
	var lidx, ridx []int
	keyNames := map[string]bool{}
	for _, k := range c.keys {
		i, err := t.lookup(k.sk.name, k.sk.pos)
		if err != nil {
			return err
		}
		j, err := rt.lookup(k.lk.name, k.lk.pos)
		if err != nil {
			return err
		}
		lidx, ridx = append(lidx, i), append(ridx, j)
		keyNames[k.lk.name] = true
	}
	outs := c.outs
	if outs == nil {
		for _, j := range rt.visibleCols() {
			if n := rt.cols[j].name; !keyNames[n] && !rt.cols[j].sub {
				outs = append(outs, pplLookupOut{f: pplName{name: n}, as: n})
			}
		}
	}
	type tgt struct{ from, to int }
	var tg []tgt
	for _, o := range outs {
		j, err := rt.lookup(o.f.name, o.f.pos)
		if err != nil {
			return err
		}
		i := t.find(o.as)
		if i < 0 {
			t.cols = append(t.cols, pplCol{name: o.as, typ: rt.cols[j].typ, esT: rt.cols[j].esT})
			for k := range t.rows {
				t.rows[k] = append(t.rows[k], nil)
			}
			i = len(t.cols) - 1
		} else if !c.append {
			t.cols[i] = pplCol{name: o.as, typ: rt.cols[j].typ, esT: rt.cols[j].esT}
		}
		tg = append(tg, tgt{j, i})
	}
	var rows [][]any
	for _, pr := range pplJoinRows(t.rows, lidx, rt.rows, ridx, true) {
		r := append([]any(nil), pr[0]...)
		for _, x := range tg {
			var v any
			if pr[1] != nil {
				v = pr[1][x.from]
			}
			if c.append && r[x.to] != nil {
				continue
			}
			r[x.to] = v
		}
		rows = append(rows, r)
	}
	t.rows = rows
	return nil
}

func (t *pplTable) joinWith(c *pplJoinCmd, rt *pplTable) error {
	var lidx, ridx []int
	for _, on := range c.on {
		i, err := t.lookup(on[0].name, on[0].pos)
		if err != nil {
			return err
		}
		j, err := rt.lookup(on[1].name, on[1].pos)
		if err != nil {
			return err
		}
		lidx, ridx = append(lidx, i), append(ridx, j)
	}
	if c.typ == "semi" || c.typ == "anti" {
		keys := map[string]bool{}
		for _, rr := range rt.rows {
			if k, ok := pplKeyOf(rr, ridx); ok {
				keys[k] = true
			}
		}
		var rows [][]any
		for _, r := range t.rows {
			k, ok := pplKeyOf(r, lidx)
			if (ok && keys[k]) == (c.typ == "semi") {
				rows = append(rows, r)
			}
		}
		t.rows = rows
		return nil
	}
	// a field-list join keeps one copy of its fields
	skip := map[int]bool{}
	if c.lalias == "" && c.ralias == "" {
		for k, on := range c.on {
			if on[0].name == on[1].name {
				skip[ridx[k]] = true
			}
		}
	}
	prefix := c.ralias
	if prefix == "" {
		prefix = "r"
	}
	var rcols []int
	for _, j := range rt.visibleCols() {
		if skip[j] || rt.cols[j].sub {
			continue
		}
		rcols = append(rcols, j)
	}
	names := map[string]bool{}
	for _, col := range t.cols {
		names[col.name] = true
	}
	for _, j := range rcols {
		col := rt.cols[j]
		if names[col.name] {
			col.name = prefix + "." + col.name
		}
		col.meta = false
		t.cols = append(t.cols, col)
	}
	var rows [][]any
	for _, pr := range pplJoinRows(t.rows, lidx, rt.rows, ridx, c.typ == "left") {
		r := append([]any(nil), pr[0]...)
		for _, j := range rcols {
			var v any
			if pr[1] != nil {
				v = pr[1][j]
			}
			r = append(r, v)
		}
		rows = append(rows, r)
	}
	t.rows = rows
	t.aliases = map[string]string{}
	if c.lalias != "" {
		t.aliases[c.lalias] = ""
	}
	t.aliases[prefix] = prefix + "."
	return nil
}

// appendWith adds the rows of another table: its columns the table lacks
// come after the table's.
func (t *pplTable) appendWith(rt *pplTable) {
	n := len(t.cols)
	at := make([]int, len(rt.cols))
	for j, col := range rt.cols {
		if col.meta && !rt.implicit {
			at[j] = -1
			continue
		}
		i := t.find(col.name)
		if i < 0 {
			t.cols = append(t.cols, col)
			i = len(t.cols) - 1
		}
		at[j] = i
	}
	for k := range t.rows {
		for len(t.rows[k]) < len(t.cols) {
			t.rows[k] = append(t.rows[k], nil)
		}
	}
	_ = n
	for _, rr := range rt.rows {
		r := make([]any, len(t.cols))
		for j, i := range at {
			if i >= 0 {
				r[i] = rr[j]
			}
		}
		t.rows = append(t.rows, r)
	}
	t.sorted = false
}
