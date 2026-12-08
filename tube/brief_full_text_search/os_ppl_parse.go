package brief

import (
	"fmt"
	"strconv"
	"strings"
)

// PPL (the opensearch-sql plugin's Piped Processing Language) lexer and
// parser: a hand-written subset of OpenSearch 3.10.1's ANTLR grammar
// (OpenSearchPPLParser.g4). See os_ppl.go.

// ---------------- tokens ----------------

const (
	ptEOF   = iota
	ptIdent // a name; may hold '.', '@' and '*' (wildcards)
	ptQuoted
	ptString
	ptInt
	ptDec
	ptSpanLit // a number glued to letters: 1d, 30m, 1e10
	ptOp
)

type pplTok struct {
	kind int
	text string // the name, the string's value, the number or the operator
	pos  int    // byte offset in the query
	end  int
}

// is reports whether t is the keyword (case-insensitive) or operator s.
func (t pplTok) is(s string) bool {
	switch t.kind {
	case ptIdent:
		return strings.EqualFold(t.text, s)
	case ptOp:
		return t.text == s
	}
	return false
}

type pplParser struct {
	src string
	pos int
	tok pplTok // the current token (lexed at pos)
	nxt int    // the offset after tok
}

func pplIdentStart(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c == '@'
}

func pplIdentPart(c byte) bool {
	return pplIdentStart(c) || c >= '0' && c <= '9' || c == '.' || c == '*'
}

func (p *pplParser) lexAt(i int) (pplTok, int, error) {
	s := p.src
	for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r') {
		i++
	}
	if i >= len(s) {
		return pplTok{kind: ptEOF, text: "<EOF>", pos: i, end: i}, i, nil
	}
	c := s[i]
	start := i
	switch {
	case c == '\'' || c == '"':
		var b strings.Builder
		i++
		for {
			if i >= len(s) {
				return pplTok{}, i, p.syntaxErr(start, s[start:], "token recognition error")
			}
			if s[i] == '\\' && i+1 < len(s) && (s[i+1] == c || s[i+1] == '\\') {
				b.WriteByte(s[i+1])
				i += 2
				continue
			}
			if s[i] == c {
				if i+1 < len(s) && s[i+1] == c { // doubled quote
					b.WriteByte(c)
					i += 2
					continue
				}
				i++
				break
			}
			b.WriteByte(s[i])
			i++
		}
		return pplTok{kind: ptString, text: b.String(), pos: start, end: i}, i, nil
	case c == '`':
		j := strings.IndexByte(s[i+1:], '`')
		if j < 0 {
			return pplTok{}, i, p.syntaxErr(start, s[start:], "token recognition error")
		}
		return pplTok{kind: ptQuoted, text: s[i+1 : i+1+j], pos: start, end: i + j + 2}, i + j + 2, nil
	case c >= '0' && c <= '9':
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		kind := ptInt
		if i+1 < len(s) && s[i] == '.' && s[i+1] >= '0' && s[i+1] <= '9' {
			i++
			for i < len(s) && s[i] >= '0' && s[i] <= '9' {
				i++
			}
			kind = ptDec
		}
		if i < len(s) && (s[i] >= 'a' && s[i] <= 'z' || s[i] >= 'A' && s[i] <= 'Z') {
			for i < len(s) && (s[i] >= 'a' && s[i] <= 'z' || s[i] >= 'A' && s[i] <= 'Z' || s[i] >= '0' && s[i] <= '9') {
				i++
			}
			kind = ptSpanLit
		}
		return pplTok{kind: kind, text: s[start:i], pos: start, end: i}, i, nil
	case pplIdentStart(c):
		for i < len(s) && pplIdentPart(s[i]) {
			i++
		}
		return pplTok{kind: ptIdent, text: s[start:i], pos: start, end: i}, i, nil
	}
	for _, op := range []string{"!=", "<=", ">=", "<>", "==", "|", ",", "=", "<", ">", "+", "-", "*", "/", "%", "(", ")", "[", "]"} {
		if strings.HasPrefix(s[i:], op) {
			return pplTok{kind: ptOp, text: op, pos: start, end: i + len(op)}, i + len(op), nil
		}
	}
	return pplTok{}, i, p.syntaxErr(start, s[start:start+1], "token recognition error")
}

func (p *pplParser) advance() error {
	t, n, err := p.lexAt(p.nxt)
	if err != nil {
		return err
	}
	p.pos = t.pos
	p.tok, p.nxt = t, n
	return nil
}

// peek2 is the token after the current one.
func (p *pplParser) peek2() pplTok {
	t, _, err := p.lexAt(p.nxt)
	if err != nil {
		return pplTok{kind: ptEOF}
	}
	return t
}

// syntaxErr is OpenSearch's SyntaxCheckException for the token at pos.
func (p *pplParser) syntaxErr(pos int, tok, msg string) *pplError {
	// ANTLR's context: up to 20 characters before the token, and it
	ctx := p.src[:min(len(p.src), pos+len(tok))]
	if pos > 20 {
		ctx = "..." + p.src[pos-20:min(len(p.src), pos+len(tok))]
	}
	if tok == "" {
		tok = "<EOF>"
	}
	return &pplError{status: 400, syntax: true,
		details: fmt.Sprintf("[%s] is not a valid term at this part of the query: '%s' <-- HERE. %s", tok, ctx, msg)}
}

func (p *pplParser) unexpected() *pplError {
	t := p.tok
	if t.kind == ptEOF {
		return p.syntaxErr(t.pos, "<EOF>", "Expecting one of the grammar's possible tokens.")
	}
	return p.syntaxErr(t.pos, p.src[t.pos:t.end], fmt.Sprintf("extraneous input '%s'", p.src[t.pos:t.end]))
}

func (p *pplParser) expectOp(op string) error {
	if !p.tok.is(op) || p.tok.kind != ptOp {
		return p.unexpected()
	}
	return p.advance()
}

func (p *pplParser) expectKw(kw string) error {
	if !p.tok.is(kw) || p.tok.kind != ptIdent {
		return p.unexpected()
	}
	return p.advance()
}

// ---------------- AST ----------------

type pplName struct {
	name string
	pos  int
}

type pplCmd interface{}

type pplSourceCmd struct {
	indices []pplName
	search  string // a query_string query, or ""
}
type pplWhereCmd struct{ cond pplExpr }
type pplFieldsCmd struct {
	minus bool
	names []pplName
}
type pplAggSpec struct {
	fn    string // lower-case
	args  []pplExpr
	alias string
	text  string // the call as written, the column's default name
	pos   int
}
type pplGroupSpec struct {
	e        pplExpr
	span     *pplSpan
	alias    string
	text     string
	fieldPos int
}
type pplSpan struct {
	field pplName
	value float64
	unit  string // "" (numeric), ms s m h d w M q y
	lit   string
}
type pplStatsCmd struct {
	aggs []pplAggSpec
	by   []pplGroupSpec
}

// pplEventstatsCmd adds its aggregations, over each row's group, to
// every row.
type pplEventstatsCmd struct{ *pplStatsCmd }

// pplTimechartCmd aggregates by span(@timestamp) and, optionally, a field
// whose values beyond the top limit fold into OTHER.
type pplTimechartCmd struct {
	span     *pplSpan
	limit    int
	useOther bool
	agg      pplAggSpec
	by       *pplName
}
type pplSortKey struct {
	e    pplExpr
	desc bool
}
type pplSortCmd struct {
	count int
	keys  []pplSortKey
}
type pplHeadCmd struct{ n, from int }
type pplAssign struct {
	name pplName
	e    pplExpr
}
type pplEvalCmd struct{ assigns []pplAssign }
type pplRenameCmd struct{ from, to []pplName }
type pplDedupCmd struct {
	n           int
	fields      []pplName
	keepEmpty   bool
	consecutive bool
}
type pplTopCmd struct {
	rare       bool
	n          int
	countField string
	showCount  bool
	fields     []pplName
	by         []pplName
}
type pplParseCmd struct {
	field   pplExpr
	pattern string
}
type pplFillnullCmd struct {
	value  pplExpr
	fields []pplName
	using  []pplAssign
}
type pplDescribeCmd struct{ index pplName }
type pplShowDSCmd struct{}

// ---------------- expressions ----------------

type pplExpr interface{ exprPos() int }

type pplLit struct {
	v    any    // string, int64, float64, bool
	typ  string // string, int, bigint, double, boolean
	pos  int
	text string
}
type pplField struct {
	name string
	pos  int
}
type pplCall struct {
	fn   string // lower-case
	args []pplExpr
	pos  int
	unit string // timestampdiff/timestampadd/extract unit
}
type pplBin struct {
	op   string // + - * / % = != < <= > >= and or xor like
	l, r pplExpr
	pos  int
}
type pplNot struct {
	e   pplExpr
	pos int
}
type pplIn struct {
	e    pplExpr
	list []pplExpr
	not  bool
	pos  int
}
type pplBetween struct {
	e, lo, hi pplExpr
	not       bool
	pos       int
}
type pplIsNull struct {
	e   pplExpr
	not bool
	pos int
}
type pplCase struct {
	conds, vals []pplExpr
	els         pplExpr
	pos         int
}
type pplCast struct {
	e   pplExpr
	to  string
	pos int
}
type pplInterval struct {
	n    pplExpr
	unit string
	pos  int
}

func (e *pplLit) exprPos() int      { return e.pos }
func (e *pplField) exprPos() int    { return e.pos }
func (e *pplCall) exprPos() int     { return e.pos }
func (e *pplBin) exprPos() int      { return e.pos }
func (e *pplNot) exprPos() int      { return e.pos }
func (e *pplIn) exprPos() int       { return e.pos }
func (e *pplBetween) exprPos() int  { return e.pos }
func (e *pplIsNull) exprPos() int   { return e.pos }
func (e *pplCase) exprPos() int     { return e.pos }
func (e *pplCast) exprPos() int     { return e.pos }
func (e *pplInterval) exprPos() int { return e.pos }

// ---------------- commands ----------------

func pplParse(src string) ([]pplCmd, error) {
	p := &pplParser{src: src}
	if err := p.advance(); err != nil {
		return nil, err
	}
	var cmds []pplCmd
	first, err := p.firstCommand()
	if err != nil {
		return nil, err
	}
	cmds = append(cmds, first)
	for p.tok.is("|") {
		if err := p.advance(); err != nil {
			return nil, err
		}
		if p.tok.kind == ptEOF { // a trailing pipe
			break
		}
		c, err := p.command()
		if err != nil {
			return nil, err
		}
		cmds = append(cmds, c)
	}
	if p.tok.kind != ptEOF {
		t := p.tok
		return nil, p.syntaxErr(t.pos, p.src[t.pos:t.end], fmt.Sprintf("extraneous input '%s' expecting <EOF>", p.src[t.pos:t.end]))
	}
	return cmds, nil
}

func (p *pplParser) firstCommand() (pplCmd, error) {
	switch {
	case p.tok.is("describe"):
		p.nxt = p.tok.end
		names, err := p.indexNames()
		if err != nil {
			return nil, err
		}
		return &pplDescribeCmd{index: names[0]}, nil
	case p.tok.is("show"):
		if err := p.advance(); err != nil {
			return nil, err
		}
		if err := p.expectKw("datasources"); err != nil {
			return nil, err
		}
		return &pplShowDSCmd{}, nil
	case p.tok.is("search"):
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
	return p.source()
}

// indexNames reads a comma-separated list of index names from p.nxt: they
// may hold '-', '*' and so on, or be backquoted.
func (p *pplParser) indexNames() ([]pplName, error) {
	s := p.src
	i := p.nxt
	var out []pplName
	for {
		for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n') {
			i++
		}
		start := i
		var name string
		if i < len(s) && s[i] == '`' {
			j := strings.IndexByte(s[i+1:], '`')
			if j < 0 {
				return nil, p.syntaxErr(i, s[i:], "token recognition error")
			}
			name = s[i+1 : i+1+j]
			i += j + 2
		} else {
			for i < len(s) && !strings.ContainsRune(" \t\n\r|,()=", rune(s[i])) {
				i++
			}
			name = s[start:i]
		}
		if name == "" {
			t, _, _ := p.lexAt(start)
			return nil, p.syntaxErr(start, t.text, "Expecting an index name.")
		}
		out = append(out, pplName{name: name, pos: start})
		j := i
		for j < len(s) && (s[j] == ' ' || s[j] == '\t') {
			j++
		}
		if j < len(s) && s[j] == ',' {
			i = j + 1
			continue
		}
		break
	}
	p.nxt = i
	return out, p.advance()
}

func (p *pplParser) source() (pplCmd, error) {
	if !p.tok.is("source") && !p.tok.is("index") {
		return nil, p.unexpected()
	}
	if err := p.advance(); err != nil {
		return nil, err
	}
	if !p.tok.is("=") {
		return nil, p.unexpected()
	}
	p.nxt = p.tok.end
	names, err := p.indexNames()
	if err != nil {
		return nil, err
	}
	c := &pplSourceCmd{indices: names}
	if !p.tok.is("|") && p.tok.kind != ptEOF {
		qs, err := p.searchExpr()
		if err != nil {
			return nil, err
		}
		c.search = qs
	}
	return c, nil
}

// searchExpr is the search command's expression, as the query_string
// query OpenSearch's PPL builds from it: terms are ANDed, OR and NOT bind
// as in Lucene.
func (p *pplParser) searchExpr() (string, error) {
	var parts []string
	for !p.tok.is("|") && p.tok.kind != ptEOF && !p.tok.is(")") {
		s, err := p.searchOr()
		if err != nil {
			return "", err
		}
		parts = append(parts, s)
	}
	if len(parts) == 1 {
		return parts[0], nil
	}
	for i := range parts {
		parts[i] = "(" + parts[i] + ")"
	}
	return strings.Join(parts, " AND "), nil
}

func (p *pplParser) searchOr() (string, error) {
	l, err := p.searchAnd()
	if err != nil {
		return "", err
	}
	parts := []string{l}
	for p.tok.is("or") && p.tok.kind == ptIdent {
		if err := p.advance(); err != nil {
			return "", err
		}
		r, err := p.searchAnd()
		if err != nil {
			return "", err
		}
		parts = append(parts, r)
	}
	if len(parts) == 1 {
		return l, nil
	}
	return "(" + strings.Join(parts, " OR ") + ")", nil
}

func (p *pplParser) searchAnd() (string, error) {
	l, err := p.searchNot()
	if err != nil {
		return "", err
	}
	parts := []string{l}
	for p.tok.is("and") && p.tok.kind == ptIdent {
		if err := p.advance(); err != nil {
			return "", err
		}
		r, err := p.searchNot()
		if err != nil {
			return "", err
		}
		parts = append(parts, r)
	}
	if len(parts) == 1 {
		return l, nil
	}
	return "(" + strings.Join(parts, " AND ") + ")", nil
}

func (p *pplParser) searchNot() (string, error) {
	if p.tok.is("not") && p.tok.kind == ptIdent {
		if err := p.advance(); err != nil {
			return "", err
		}
		s, err := p.searchNot()
		if err != nil {
			return "", err
		}
		return "NOT (" + s + ")", nil
	}
	if p.tok.is("(") {
		if err := p.advance(); err != nil {
			return "", err
		}
		s, err := p.searchExpr()
		if err != nil {
			return "", err
		}
		if err := p.expectOp(")"); err != nil {
			return "", err
		}
		return "(" + s + ")", nil
	}
	t := p.tok
	val := func(t pplTok) string {
		switch t.kind {
		case ptString:
			return `"` + strings.ReplaceAll(t.text, `"`, `\"`) + `"`
		}
		return t.text
	}
	switch t.kind {
	case ptIdent, ptQuoted, ptString, ptInt, ptDec, ptSpanLit:
	default:
		return "", p.unexpected()
	}
	if err := p.advance(); err != nil {
		return "", err
	}
	op := p.tok
	if (t.kind == ptIdent || t.kind == ptQuoted) && op.kind == ptOp && strings.Contains("= != < <= > >=", op.text) {
		if err := p.advance(); err != nil {
			return "", err
		}
		v := p.tok
		switch v.kind {
		case ptIdent, ptQuoted, ptString, ptInt, ptDec, ptSpanLit:
		default:
			return "", p.unexpected()
		}
		if err := p.advance(); err != nil {
			return "", err
		}
		f := t.text
		switch op.text {
		case "=":
			return f + ":" + val(v), nil
		case "!=":
			return "( _exists_:" + f + " AND NOT " + f + ":" + val(v) + " )", nil
		default:
			return f + ":" + op.text + val(v), nil
		}
	}
	return val(t), nil
}

func (p *pplParser) command() (pplCmd, error) {
	t := p.tok
	if t.kind != ptIdent {
		return nil, p.unexpected()
	}
	kw := strings.ToLower(t.text)
	switch kw {
	case "where", "fields", "table", "stats", "sort", "head", "eval", "rename", "dedup", "top", "rare", "parse", "fillnull",
		"eventstats", "timechart":
	default:
		if pplMoreCommands[kw] {
			if err := p.advance(); err != nil {
				return nil, err
			}
			return p.moreCommand(kw, t)
		}
		return nil, p.syntaxErr(t.pos, t.text, fmt.Sprintf("extraneous input '%s' expecting <EOF>", t.text))
	}
	if err := p.advance(); err != nil {
		return nil, err
	}
	switch kw {
	case "where":
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		return &pplWhereCmd{cond: e}, nil
	case "fields", "table":
		c := &pplFieldsCmd{}
		if p.tok.is("-") {
			c.minus = true
			if err := p.advance(); err != nil {
				return nil, err
			}
		} else if p.tok.is("+") {
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		names, err := p.fieldList()
		if err != nil {
			return nil, err
		}
		c.names = names
		return c, nil
	case "stats":
		return p.stats()
	case "eventstats":
		c, err := p.stats()
		if err != nil {
			return nil, err
		}
		return &pplEventstatsCmd{c.(*pplStatsCmd)}, nil
	case "timechart":
		return p.timechart()
	case "sort":
		c := &pplSortCmd{}
		if p.tok.kind == ptInt {
			c.count, _ = strconv.Atoi(p.tok.text)
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		for {
			k := pplSortKey{}
			if p.tok.is("-") {
				k.desc = true
				if err := p.advance(); err != nil {
					return nil, err
				}
			} else if p.tok.is("+") {
				if err := p.advance(); err != nil {
					return nil, err
				}
			}
			n, err := p.fieldName()
			if err != nil {
				return nil, err
			}
			k.e = &pplField{name: n.name, pos: n.pos}
			if p.tok.is("asc") && p.tok.kind == ptIdent {
				if err := p.advance(); err != nil {
					return nil, err
				}
			} else if (p.tok.is("desc") || p.tok.is("d")) && p.tok.kind == ptIdent {
				k.desc = !k.desc
				if err := p.advance(); err != nil {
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
		return c, nil
	case "head":
		c := &pplHeadCmd{n: 10}
		if p.tok.is("-") && p.peek2().kind == ptInt { // a negative count: no limit
			if err := p.advance(); err != nil {
				return nil, err
			}
			c.n = -1
			if err := p.advance(); err != nil {
				return nil, err
			}
		} else if p.tok.kind == ptInt {
			c.n, _ = strconv.Atoi(p.tok.text)
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		if p.tok.is("from") && p.tok.kind == ptIdent {
			if err := p.advance(); err != nil {
				return nil, err
			}
			if p.tok.kind != ptInt {
				return nil, p.unexpected()
			}
			c.from, _ = strconv.Atoi(p.tok.text)
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		return c, nil
	case "eval":
		c := &pplEvalCmd{}
		for {
			n, err := p.fieldName()
			if err != nil {
				return nil, err
			}
			if err := p.expectOp("="); err != nil {
				return nil, err
			}
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			c.assigns = append(c.assigns, pplAssign{name: n, e: e})
			if !p.tok.is(",") {
				break
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		return c, nil
	case "rename":
		c := &pplRenameCmd{}
		for {
			a, err := p.fieldName()
			if err != nil {
				return nil, err
			}
			if err := p.expectKw("as"); err != nil {
				return nil, err
			}
			b, err := p.fieldName()
			if err != nil {
				return nil, err
			}
			c.from = append(c.from, a)
			c.to = append(c.to, b)
			if !p.tok.is(",") {
				break
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		return c, nil
	case "dedup":
		c := &pplDedupCmd{n: 1}
		if p.tok.kind == ptInt {
			c.n, _ = strconv.Atoi(p.tok.text)
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		names, err := p.fieldList()
		if err != nil {
			return nil, err
		}
		c.fields = names
		for {
			if p.tok.is("keepempty") || p.tok.is("consecutive") {
				kw := strings.ToLower(p.tok.text)
				b, err := p.optBool()
				if err != nil {
					return nil, err
				}
				if kw == "keepempty" {
					c.keepEmpty = b
				} else {
					c.consecutive = b
				}
				continue
			}
			break
		}
		return c, nil
	case "top", "rare":
		c := &pplTopCmd{rare: kw == "rare", n: 10, countField: "count", showCount: true}
		if p.tok.kind == ptInt {
			c.n, _ = strconv.Atoi(p.tok.text)
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		for {
			if p.tok.is("countfield") && p.tok.kind == ptIdent {
				if err := p.advance(); err != nil {
					return nil, err
				}
				if err := p.expectOp("="); err != nil {
					return nil, err
				}
				if p.tok.kind != ptString && p.tok.kind != ptIdent {
					return nil, p.unexpected()
				}
				c.countField = p.tok.text
				if err := p.advance(); err != nil {
					return nil, err
				}
				continue
			}
			if p.tok.is("showcount") && p.tok.kind == ptIdent {
				b, err := p.optBool()
				if err != nil {
					return nil, err
				}
				c.showCount = b
				continue
			}
			break
		}
		names, err := p.fieldList()
		if err != nil {
			return nil, err
		}
		c.fields = names
		if p.tok.is("by") && p.tok.kind == ptIdent {
			if err := p.advance(); err != nil {
				return nil, err
			}
			by, err := p.fieldList()
			if err != nil {
				return nil, err
			}
			c.by = by
		}
		return c, nil
	case "parse":
		e, err := p.primary()
		if err != nil {
			return nil, err
		}
		if p.tok.kind != ptString {
			return nil, p.unexpected()
		}
		c := &pplParseCmd{field: e, pattern: p.tok.text}
		return c, p.advance()
	case "fillnull":
		c := &pplFillnullCmd{}
		switch {
		case p.tok.is("with") && p.tok.kind == ptIdent:
			if err := p.advance(); err != nil {
				return nil, err
			}
			e, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			c.value = e
			if p.tok.is("in") && p.tok.kind == ptIdent {
				if err := p.advance(); err != nil {
					return nil, err
				}
				names, err := p.fieldList()
				if err != nil {
					return nil, err
				}
				c.fields = names
			}
		case p.tok.is("using") && p.tok.kind == ptIdent:
			if err := p.advance(); err != nil {
				return nil, err
			}
			for {
				n, err := p.fieldName()
				if err != nil {
					return nil, err
				}
				if err := p.expectOp("="); err != nil {
					return nil, err
				}
				e, err := p.expr()
				if err != nil {
					return nil, err
				}
				c.using = append(c.using, pplAssign{name: n, e: e})
				if !p.tok.is(",") {
					break
				}
				if err := p.advance(); err != nil {
					return nil, err
				}
			}
		case p.tok.is("value") && p.tok.kind == ptIdent:
			if err := p.advance(); err != nil {
				return nil, err
			}
			if err := p.expectOp("="); err != nil {
				return nil, err
			}
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			c.value = e
			for p.tok.kind == ptIdent || p.tok.kind == ptQuoted {
				n, err := p.fieldName()
				if err != nil {
					return nil, err
				}
				c.fields = append(c.fields, n)
				if p.tok.is(",") {
					if err := p.advance(); err != nil {
						return nil, err
					}
				}
			}
		default:
			return nil, p.unexpected()
		}
		return c, nil
	}
	return nil, p.unexpected()
}

func (p *pplParser) optBool() (bool, error) {
	if err := p.advance(); err != nil {
		return false, err
	}
	if err := p.expectOp("="); err != nil {
		return false, err
	}
	var b bool
	switch {
	case p.tok.is("true"):
		b = true
	case p.tok.is("false"):
	default:
		return false, p.unexpected()
	}
	return b, p.advance()
}

func (p *pplParser) fieldName() (pplName, error) {
	t := p.tok
	if t.kind != ptIdent && t.kind != ptQuoted {
		return pplName{}, p.unexpected()
	}
	return pplName{name: t.text, pos: t.pos}, p.advance()
}

func (p *pplParser) fieldList() ([]pplName, error) {
	var out []pplName
	for {
		n, err := p.fieldName()
		if err != nil {
			return nil, err
		}
		out = append(out, n)
		if !p.tok.is(",") {
			return out, nil
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
}

// pplAggFuncs are the stats functions the grammar knows.
var pplAggFuncs = map[string]bool{
	"count": true, "sum": true, "avg": true, "min": true, "max": true, "distinct_count": true, "dc": true,
	"distinct_count_approx": true, "percentile": true, "percentile_approx": true, "median": true,
	"stddev_pop": true, "stddev_samp": true, "var_pop": true, "var_samp": true, "take": true,
	"values": true, "list": true, "earliest": true, "latest": true,
}

// timechart [span=<interval>] [limit=<n>] [useother=<bool>] <agg> [by <field>]
func (p *pplParser) timechart() (pplCmd, error) {
	c := &pplTimechartCmd{limit: 10, useOther: true,
		span: &pplSpan{field: pplName{name: "@timestamp"}, value: 1, unit: "m", lit: "1m"}}
	for p.tok.kind == ptIdent && p.peek2().is("=") {
		opt := strings.ToLower(p.tok.text)
		if err := p.advance(); err != nil {
			return nil, err
		}
		if err := p.expectOp("="); err != nil {
			return nil, err
		}
		v := p.tok
		switch opt {
		case "span":
			i := 0
			for i < len(v.text) && (v.text[i] >= '0' && v.text[i] <= '9' || v.text[i] == '.') {
				i++
			}
			n, err := strconv.ParseFloat(v.text[:i], 64)
			unit := pplSpanUnit(v.text[i:])
			if v.kind != ptSpanLit || err != nil || unit == "" {
				return nil, p.syntaxErr(v.pos, v.text, "Expecting a span like 1h.")
			}
			c.span.value, c.span.unit, c.span.lit = n, unit, v.text
		case "limit":
			n, err := strconv.Atoi(v.text)
			if v.kind != ptInt || err != nil {
				return nil, p.syntaxErr(v.pos, v.text, "Expecting an integer.")
			}
			c.limit = n
		case "useother":
			switch strings.ToLower(v.text) {
			case "true", "t":
				c.useOther = true
			case "false", "f":
				c.useOther = false
			default:
				return nil, p.syntaxErr(v.pos, v.text, "Expecting true or false.")
			}
		default:
			return nil, p.syntaxErr(v.pos, opt, fmt.Sprintf("Unknown timechart option '%s'.", opt))
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
	sc, err := p.stats()
	if err != nil {
		return nil, err
	}
	s := sc.(*pplStatsCmd)
	if len(s.aggs) != 1 {
		return nil, p.syntaxErr(s.aggs[0].pos, s.aggs[0].text, "timechart takes one aggregation.")
	}
	c.agg = s.aggs[0]
	if len(s.by) > 1 || len(s.by) == 1 && s.by[0].span != nil {
		return nil, p.syntaxErr(s.by[0].fieldPos, s.by[0].text, "timechart groups by one field.")
	}
	if len(s.by) == 1 {
		f := s.by[0].e.(*pplField)
		c.by = &pplName{name: f.name, pos: f.pos}
	}
	return c, nil
}

func (p *pplParser) stats() (pplCmd, error) {
	c := &pplStatsCmd{}
	for {
		t := p.tok
		if t.kind != ptIdent || !(pplAggFuncs[strings.ToLower(t.text)] || pplPercentileShorthand(t.text) >= 0) {
			return nil, p.syntaxErr(t.pos, p.src[t.pos:t.end], "Expecting an aggregation function.")
		}
		a := pplAggSpec{fn: strings.ToLower(t.text), pos: t.pos}
		if err := p.advance(); err != nil {
			return nil, err
		}
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		for !p.tok.is(")") {
			if p.tok.is("*") {
				return nil, p.syntaxErr(p.tok.pos, "*", "Expecting an expression.")
			}
			// an aggregation's argument is no call of a non-function
			// (sum(count()))
			if nx := p.peek2(); p.tok.kind == ptIdent && nx.is("(") && !pplKnownFunc(strings.ToLower(p.tok.text)) {
				return nil, p.syntaxErr(nx.pos, "(", "extraneous input '(' expecting ')'")
			}
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			a.args = append(a.args, e)
			if !p.tok.is(",") {
				break
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		end := p.tok.end
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		a.text = p.src[t.pos:end]
		if p.tok.is("as") && p.tok.kind == ptIdent {
			if err := p.advance(); err != nil {
				return nil, err
			}
			n, err := p.fieldName()
			if err != nil {
				return nil, err
			}
			a.alias = n.name
		}
		c.aggs = append(c.aggs, a)
		if !p.tok.is(",") {
			break
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
	if p.tok.is("by") && p.tok.kind == ptIdent {
		if err := p.advance(); err != nil {
			return nil, err
		}
		for {
			g := pplGroupSpec{}
			t := p.tok
			if t.is("span") && p.peek2().is("(") {
				if err := p.advance(); err != nil {
					return nil, err
				}
				if err := p.expectOp("("); err != nil {
					return nil, err
				}
				f, err := p.fieldName()
				if err != nil {
					return nil, err
				}
				if err := p.expectOp(","); err != nil {
					return nil, err
				}
				sp := &pplSpan{field: f}
				lt := p.tok
				switch lt.kind {
				case ptInt, ptDec:
					sp.value, _ = strconv.ParseFloat(lt.text, 64)
					sp.lit = lt.text
					if err := p.advance(); err != nil {
						return nil, err
					}
					if p.tok.kind == ptIdent && pplSpanUnit(p.tok.text) != "" { // span(ts, 1 d)
						sp.unit = pplSpanUnit(p.tok.text)
						sp.lit += p.tok.text
						if err := p.advance(); err != nil {
							return nil, err
						}
					}
				case ptSpanLit:
					i := 0
					for i < len(lt.text) && (lt.text[i] >= '0' && lt.text[i] <= '9' || lt.text[i] == '.') {
						i++
					}
					sp.value, _ = strconv.ParseFloat(lt.text[:i], 64)
					sp.unit = pplSpanUnit(lt.text[i:])
					if sp.unit == "" {
						return nil, p.syntaxErr(lt.pos, lt.text, "Expecting a span unit.")
					}
					sp.lit = lt.text
					if err := p.advance(); err != nil {
						return nil, err
					}
				default:
					return nil, p.unexpected()
				}
				if err := p.expectOp(")"); err != nil {
					return nil, err
				}
				g.span = sp
				g.fieldPos = f.pos
				g.text = "span(" + f.name + "," + sp.lit + ")"
			} else {
				n, err := p.fieldName()
				if err != nil {
					return nil, err
				}
				g.e = &pplField{name: n.name, pos: n.pos}
				g.text = n.name
				g.fieldPos = n.pos
			}
			if p.tok.is("as") && p.tok.kind == ptIdent {
				if err := p.advance(); err != nil {
					return nil, err
				}
				n, err := p.fieldName()
				if err != nil {
					return nil, err
				}
				g.alias = n.name
			}
			c.by = append(c.by, g)
			if !p.tok.is(",") {
				break
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
	}
	return c, nil
}

// pplPercentileShorthand is N for pN (p50, p95), or -1.
func pplPercentileShorthand(s string) int {
	if len(s) < 2 || (s[0] != 'p' && s[0] != 'P') {
		return -1
	}
	n, err := strconv.Atoi(s[1:])
	if err != nil || n < 0 || n > 100 {
		return -1
	}
	return n
}

func pplSpanUnit(u string) string {
	switch u {
	case "ms", "s", "m", "h", "d", "w", "M", "q", "y":
		return u
	}
	switch strings.ToLower(u) {
	case "millisecond", "milliseconds":
		return "ms"
	case "second", "seconds", "sec", "secs":
		return "s"
	case "minute", "minutes", "min", "mins":
		return "m"
	case "hour", "hours", "hr", "hrs":
		return "h"
	case "day", "days":
		return "d"
	case "week", "weeks":
		return "w"
	case "month", "months", "mon":
		return "M"
	case "quarter", "quarters", "qtr":
		return "q"
	case "year", "years", "yr":
		return "y"
	}
	return ""
}

// ---------------- expression grammar ----------------

func (p *pplParser) expr() (pplExpr, error) { return p.orExpr() }

func (p *pplParser) binKw(kw string, next func() (pplExpr, error)) (pplExpr, error) {
	l, err := next()
	if err != nil {
		return nil, err
	}
	for p.tok.is(kw) && p.tok.kind == ptIdent {
		pos := p.tok.pos
		if err := p.advance(); err != nil {
			return nil, err
		}
		r, err := next()
		if err != nil {
			return nil, err
		}
		l = &pplBin{op: kw, l: l, r: r, pos: pos}
	}
	return l, nil
}

func (p *pplParser) orExpr() (pplExpr, error) { return p.binKw("or", p.xorExpr) }

func (p *pplParser) xorExpr() (pplExpr, error) { return p.binKw("xor", p.andExpr) }

func (p *pplParser) andExpr() (pplExpr, error) { return p.binKw("and", p.notExpr) }

func (p *pplParser) notExpr() (pplExpr, error) {
	if p.tok.is("not") && p.tok.kind == ptIdent {
		pos := p.tok.pos
		if err := p.advance(); err != nil {
			return nil, err
		}
		e, err := p.notExpr()
		if err != nil {
			return nil, err
		}
		return &pplNot{e: e, pos: pos}, nil
	}
	return p.cmpExpr()
}

func (p *pplParser) cmpExpr() (pplExpr, error) {
	l, err := p.addExpr()
	if err != nil {
		return nil, err
	}
	for {
		t := p.tok
		pos := t.pos
		switch {
		case t.kind == ptOp && (t.text == "=" || t.text == "==" || t.text == "!=" || t.text == "<>" || t.text == "<" || t.text == "<=" || t.text == ">" || t.text == ">="):
			if err := p.advance(); err != nil {
				return nil, err
			}
			r, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			op := t.text
			if op == "==" {
				op = "="
			} else if op == "<>" {
				op = "!="
			}
			l = &pplBin{op: op, l: l, r: r, pos: pos}
		case t.is("like") && t.kind == ptIdent:
			if err := p.advance(); err != nil {
				return nil, err
			}
			r, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			l = &pplBin{op: "like", l: l, r: r, pos: pos}
		case t.is("not") && t.kind == ptIdent && (p.peek2().is("in") || p.peek2().is("like") || p.peek2().is("between")):
			if err := p.advance(); err != nil {
				return nil, err
			}
			inner, err := p.cmpTail(l)
			if err != nil {
				return nil, err
			}
			switch x := inner.(type) {
			case *pplIn:
				x.not = true
			case *pplBetween:
				x.not = true
			default:
				inner = &pplNot{e: inner, pos: pos}
			}
			l = inner
		case (t.is("in") || t.is("between")) && t.kind == ptIdent:
			l, err = p.cmpTail(l)
			if err != nil {
				return nil, err
			}
		case t.is("is") && t.kind == ptIdent:
			if err := p.advance(); err != nil {
				return nil, err
			}
			n := &pplIsNull{e: l, pos: pos}
			if p.tok.is("not") {
				n.not = true
				if err := p.advance(); err != nil {
					return nil, err
				}
			}
			if err := p.expectKw("null"); err != nil {
				return nil, err
			}
			l = n
		default:
			return l, nil
		}
	}
}

func (p *pplParser) cmpTail(l pplExpr) (pplExpr, error) {
	t := p.tok
	pos := t.pos
	if err := p.advance(); err != nil {
		return nil, err
	}
	switch {
	case t.is("in"):
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		in := &pplIn{e: l, pos: pos}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			in.list = append(in.list, e)
			if !p.tok.is(",") {
				break
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		return in, p.expectOp(")")
	case t.is("like"):
		r, err := p.addExpr()
		if err != nil {
			return nil, err
		}
		return &pplBin{op: "like", l: l, r: r, pos: pos}, nil
	case t.is("between"):
		lo, err := p.addExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectKw("and"); err != nil {
			return nil, err
		}
		hi, err := p.addExpr()
		if err != nil {
			return nil, err
		}
		return &pplBetween{e: l, lo: lo, hi: hi, pos: pos}, nil
	}
	return nil, p.unexpected()
}

func (p *pplParser) addExpr() (pplExpr, error) {
	l, err := p.mulExpr()
	if err != nil {
		return nil, err
	}
	for p.tok.kind == ptOp && (p.tok.text == "+" || p.tok.text == "-") {
		op, pos := p.tok.text, p.tok.pos
		if err := p.advance(); err != nil {
			return nil, err
		}
		r, err := p.mulExpr()
		if err != nil {
			return nil, err
		}
		l = &pplBin{op: op, l: l, r: r, pos: pos}
	}
	return l, nil
}

func (p *pplParser) mulExpr() (pplExpr, error) {
	l, err := p.unary()
	if err != nil {
		return nil, err
	}
	for p.tok.kind == ptOp && (p.tok.text == "*" || p.tok.text == "/" || p.tok.text == "%") {
		op, pos := p.tok.text, p.tok.pos
		if err := p.advance(); err != nil {
			return nil, err
		}
		r, err := p.unary()
		if err != nil {
			return nil, err
		}
		l = &pplBin{op: op, l: l, r: r, pos: pos}
	}
	return l, nil
}

// unary: PPL has only negative numeric literals, no unary minus on an
// expression.
func (p *pplParser) unary() (pplExpr, error) {
	if p.tok.is("-") || p.tok.is("+") {
		neg := p.tok.is("-")
		pos := p.tok.pos
		if err := p.advance(); err != nil {
			return nil, err
		}
		t := p.tok
		if t.kind != ptInt && t.kind != ptDec {
			return nil, p.syntaxErr(t.pos, p.src[t.pos:t.end], "Expecting one of 27 possible tokens.")
		}
		l, err := p.numLit(t, neg)
		if err != nil {
			return nil, err
		}
		l.pos = pos
		return l, p.advance()
	}
	return p.primary()
}

func (p *pplParser) numLit(t pplTok, neg bool) (*pplLit, error) {
	text := t.text
	if neg {
		text = "-" + text
	}
	if t.kind == ptInt {
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return nil, &pplError{status: 400, plainType: "NumberFormatException", reason: "Invalid Query",
				details: fmt.Sprintf("For input string: \"%s\"", t.text)}
		}
		typ := "int"
		if n > 2147483647 || n < -2147483648 {
			typ = "bigint"
		}
		return &pplLit{v: n, typ: typ, pos: t.pos, text: text}, nil
	}
	f, _ := strconv.ParseFloat(text, 64)
	return &pplLit{v: f, typ: "double", pos: t.pos, text: text}, nil
}

// pplTimeUnits are the units of INTERVAL, extract, timestampadd/diff.
var pplTimeUnits = map[string]bool{"MICROSECOND": true, "SECOND": true, "MINUTE": true, "HOUR": true, "DAY": true,
	"WEEK": true, "MONTH": true, "QUARTER": true, "YEAR": true}

func (p *pplParser) timeUnit() (string, error) {
	u := strings.ToUpper(p.tok.text)
	if p.tok.kind != ptIdent || !pplTimeUnits[u] {
		return "", p.unexpected()
	}
	return u, p.advance()
}

func (p *pplParser) primary() (pplExpr, error) {
	t := p.tok
	switch t.kind {
	case ptString:
		return &pplLit{v: t.text, typ: "string", pos: t.pos, text: t.text}, p.advance()
	case ptInt, ptDec:
		l, err := p.numLit(t, false)
		if err != nil {
			return nil, err
		}
		return l, p.advance()
	case ptSpanLit:
		return nil, p.syntaxErr(t.pos, t.text, "Expecting one of 453 possible tokens.")
	case ptQuoted:
		return &pplField{name: t.text, pos: t.pos}, p.advance()
	case ptOp:
		if t.text == "(" {
			if err := p.advance(); err != nil {
				return nil, err
			}
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			return e, p.expectOp(")")
		}
		return nil, p.unexpected()
	case ptEOF:
		return nil, p.syntaxErr(t.pos, "<EOF>", "Expecting one of 453 possible tokens.")
	}
	// an identifier: a literal keyword, a function call or a field
	name := strings.ToLower(t.text)
	if p.peek2().is("(") && !strings.ContainsAny(t.text, ".*@") {
		return p.call(t)
	}
	switch name {
	case "true", "false":
		return &pplLit{v: name == "true", typ: "boolean", pos: t.pos, text: name}, p.advance()
	case "interval":
		if err := p.advance(); err != nil {
			return nil, err
		}
		n, err := p.addExpr()
		if err != nil {
			return nil, err
		}
		u, err := p.timeUnit()
		if err != nil {
			return nil, err
		}
		return &pplInterval{n: n, unit: u, pos: t.pos}, nil
	}
	return &pplField{name: t.text, pos: t.pos}, p.advance()
}

func (p *pplParser) call(t pplTok) (pplExpr, error) {
	fn := strings.ToLower(t.text)
	if !pplKnownFunc(fn) {
		nx := p.peek2()
		return nil, p.syntaxErr(nx.pos, "(", "Expecting one of 27 possible tokens. Some examples: EOF, 'IN', 'IS', 'NOT', 'OR', ...")
	}
	if err := p.advance(); err != nil { // the name
		return nil, err
	}
	if err := p.advance(); err != nil { // (
		return nil, err
	}
	c := &pplCall{fn: fn, pos: t.pos}
	switch fn {
	case "case":
		cs := &pplCase{pos: t.pos}
		for {
			cond, err := p.expr()
			if err != nil {
				return nil, err
			}
			if err := p.expectOp(","); err != nil {
				return nil, err
			}
			v, err := p.expr()
			if err != nil {
				return nil, err
			}
			cs.conds = append(cs.conds, cond)
			cs.vals = append(cs.vals, v)
			if p.tok.is(",") {
				if err := p.advance(); err != nil {
					return nil, err
				}
				continue
			}
			break
		}
		if p.tok.is("else") && p.tok.kind == ptIdent {
			if err := p.advance(); err != nil {
				return nil, err
			}
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			cs.els = e
		}
		return cs, p.expectOp(")")
	case "cast":
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		if err := p.expectKw("as"); err != nil {
			return nil, err
		}
		if p.tok.kind != ptIdent {
			return nil, p.unexpected()
		}
		to := strings.ToLower(p.tok.text)
		if _, ok := pplCastTypes[to]; !ok {
			return nil, p.syntaxErr(p.tok.pos, p.tok.text, "Expecting a cast type.")
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
		return &pplCast{e: e, to: to, pos: t.pos}, p.expectOp(")")
	case "extract":
		u, err := p.timeUnit()
		if err != nil {
			return nil, err
		}
		if err := p.expectKw("from"); err != nil {
			return nil, err
		}
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		c.unit, c.args = u, []pplExpr{e}
		return c, p.expectOp(")")
	case "position":
		a, err := p.addExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectKw("in"); err != nil {
			return nil, err
		}
		b, err := p.expr()
		if err != nil {
			return nil, err
		}
		c.args = []pplExpr{a, b}
		return c, p.expectOp(")")
	case "timestampdiff", "timestampadd":
		u, err := p.timeUnit()
		if err != nil {
			return nil, err
		}
		c.unit = u
		if err := p.expectOp(","); err != nil {
			return nil, err
		}
	}
	for !p.tok.is(")") {
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		c.args = append(c.args, e)
		if !p.tok.is(",") {
			break
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
	return c, p.expectOp(")")
}
