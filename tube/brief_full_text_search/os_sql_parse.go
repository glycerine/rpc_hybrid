package brief

import (
	"fmt"
	"strconv"
	"strings"
)

// The SQL plugin's language (OPENSEARCH_DASH_SPEC §6): a parser for the
// subset of OpenSearch's v2 SQL grammar that os_sql_exec.go runs. Every
// expression keeps its source text, because the plugin names a column
// after the text of its expression ("ABS(0 - age)", "count(*)").

// ---------------- lexer ----------------

type sqlTokKind int

const (
	sqlEOF sqlTokKind = iota
	sqlIdent
	sqlQuotedIdent // `name`
	sqlStr         // 'x' or "x"
	sqlNum
	sqlOp
	sqlParam // ?
)

type sqlTok struct {
	kind       sqlTokKind
	text       string // identifier, unquoted string, number literal or operator
	start, end int    // byte offsets in the query
}

// upper is the token as a keyword (identifiers only).
func (t sqlTok) upper() string {
	if t.kind != sqlIdent {
		return ""
	}
	return strings.ToUpper(t.text)
}

type sqlLexer struct {
	src string
	pos int
}

func sqlIdentStart(r byte) bool {
	return r == '_' || r == '@' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r >= 0x80
}

func sqlIdentPart(r byte) bool { return sqlIdentStart(r) || (r >= '0' && r <= '9') }

func (l *sqlLexer) skipSpace() {
	for l.pos < len(l.src) {
		c := l.src[l.pos]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			l.pos++
			continue
		}
		if c == '-' && strings.HasPrefix(l.src[l.pos:], "--") {
			for l.pos < len(l.src) && l.src[l.pos] != '\n' {
				l.pos++
			}
			continue
		}
		if strings.HasPrefix(l.src[l.pos:], "/*") {
			if i := strings.Index(l.src[l.pos+2:], "*/"); i >= 0 {
				l.pos += i + 4
				continue
			}
			l.pos = len(l.src)
		}
		break
	}
}

func (l *sqlLexer) next() (sqlTok, error) {
	l.skipSpace()
	start := l.pos
	if l.pos >= len(l.src) {
		return sqlTok{kind: sqlEOF, start: start, end: start}, nil
	}
	c := l.src[l.pos]
	switch {
	case sqlIdentStart(c):
		for l.pos < len(l.src) && sqlIdentPart(l.src[l.pos]) {
			l.pos++
		}
		return sqlTok{kind: sqlIdent, text: l.src[start:l.pos], start: start, end: l.pos}, nil
	case c >= '0' && c <= '9' || (c == '.' && l.pos+1 < len(l.src) && l.src[l.pos+1] >= '0' && l.src[l.pos+1] <= '9'):
		for l.pos < len(l.src) && (l.src[l.pos] >= '0' && l.src[l.pos] <= '9' || l.src[l.pos] == '.') {
			l.pos++
		}
		if l.pos < len(l.src) && (l.src[l.pos] == 'e' || l.src[l.pos] == 'E') {
			p := l.pos + 1
			if p < len(l.src) && (l.src[p] == '+' || l.src[p] == '-') {
				p++
			}
			if p < len(l.src) && l.src[p] >= '0' && l.src[p] <= '9' {
				for p < len(l.src) && l.src[p] >= '0' && l.src[p] <= '9' {
					p++
				}
				l.pos = p
			}
		}
		return sqlTok{kind: sqlNum, text: l.src[start:l.pos], start: start, end: l.pos}, nil
	case c == '\'' || c == '"':
		var b strings.Builder
		l.pos++
		for {
			if l.pos >= len(l.src) {
				return sqlTok{}, sqlSyntax("EOF")
			}
			ch := l.src[l.pos]
			if ch == '\\' && l.pos+1 < len(l.src) {
				n := l.src[l.pos+1]
				switch n {
				case 'n':
					b.WriteByte('\n')
				case 't':
					b.WriteByte('\t')
				default:
					b.WriteByte(n)
				}
				l.pos += 2
				continue
			}
			if ch == c {
				if l.pos+1 < len(l.src) && l.src[l.pos+1] == c {
					b.WriteByte(c)
					l.pos += 2
					continue
				}
				l.pos++
				break
			}
			b.WriteByte(ch)
			l.pos++
		}
		return sqlTok{kind: sqlStr, text: b.String(), start: start, end: l.pos}, nil
	case c == '`':
		i := strings.IndexByte(l.src[l.pos+1:], '`')
		if i < 0 {
			return sqlTok{}, sqlSyntax("EOF")
		}
		l.pos += i + 2
		return sqlTok{kind: sqlQuotedIdent, text: l.src[start+1 : l.pos-1], start: start, end: l.pos}, nil
	case c == '?':
		l.pos++
		return sqlTok{kind: sqlParam, text: "?", start: start, end: l.pos}, nil
	}
	for _, op := range []string{"<=>", "<>", "!=", "<=", ">=", "||", "&&", "=", "<", ">", "+", "-", "*", "/", "%", "(", ")", ",", ".", ";", "[", "]", "^", "!"} {
		if strings.HasPrefix(l.src[l.pos:], op) {
			l.pos += len(op)
			return sqlTok{kind: sqlOp, text: op, start: start, end: l.pos}, nil
		}
	}
	return sqlTok{}, &sqlError{status: 400, typ: "ParserException", details: fmt.Sprintf("illegal char: %c, pos : %d", c, l.pos)}
}

// ---------------- AST ----------------

type sqlExpr interface{ span() (int, int) }

type sqlPos struct{ s, e int }

func (p sqlPos) span() (int, int) { return p.s, p.e }

type (
	sqlLit struct {
		sqlPos
		v   any    // nil, int64, float64, string, bool
		typ string // INTEGER LONG DOUBLE STRING BOOLEAN UNDEFINED ...
	}
	sqlCol struct {
		sqlPos
		parts []string // qualified name parts
	}
	sqlStar struct{ sqlPos }
	sqlFunc struct {
		sqlPos
		name     string // as written
		args     []sqlExpr
		distinct bool
		star     bool // COUNT(*)
		named    map[string]sqlExpr
	}
	sqlBin struct {
		sqlPos
		op   string // + - * / % = != < <= > >= AND OR
		l, r sqlExpr
	}
	sqlNot struct {
		sqlPos
		x sqlExpr
	}
	sqlNeg struct {
		sqlPos
		x sqlExpr
	}
	sqlIsNull struct {
		sqlPos
		x   sqlExpr
		not bool
	}
	sqlIn struct {
		sqlPos
		x    sqlExpr
		list []sqlExpr
		not  bool
	}
	sqlBetween struct {
		sqlPos
		x, lo, hi sqlExpr
		not       bool
	}
	sqlLike struct {
		sqlPos
		x, pat sqlExpr
		not    bool
	}
	sqlCase struct {
		sqlPos
		operand sqlExpr // nil for a searched CASE
		whens   [][2]sqlExpr
		els     sqlExpr
	}
	sqlCastE struct {
		sqlPos
		x  sqlExpr
		to string // upper-case type name
	}
	sqlArray struct { // ['a', 'b'] in relevance functions
		sqlPos
		elems []sqlExpr
	}
)

type sqlSelItem struct {
	expr  sqlExpr
	alias string
	star  bool
}

type sqlOrder struct {
	expr       sqlExpr
	desc       bool
	nullsFirst *bool
}

type sqlSelect struct {
	distinct bool
	items    []sqlSelItem
	table    string // "" without FROM
	alias    string
	where    sqlExpr
	groupBy  []sqlExpr
	having   sqlExpr
	orderBy  []sqlOrder
	limit    int // -1: none
	offset   int
}

type sqlShow struct{ pattern string }

type sqlDescribe struct{ pattern, column string }

// ---------------- errors ----------------

// sqlError is the plugin's own error body (os_sql.go writes it):
// {"error":{"reason","details","type"},"status"}.
type sqlError struct {
	status  int
	reason  string // default by status
	details string
	typ     string
	jsonCT  bool // sent as application/json rather than text/plain
}

func (e *sqlError) Error() string { return e.typ + ": " + e.details }

func sqlSyntax(details string) *sqlError {
	if details == "EOF" {
		return &sqlError{status: 400, typ: "EOFParserException", details: "EOF"}
	}
	return &sqlError{status: 400, typ: "ParserException", details: details}
}

func sqlSemantic(format string, args ...any) *sqlError {
	return &sqlError{status: 400, typ: "SemanticCheckException", details: fmt.Sprintf(format, args...)}
}

// ---------------- parser ----------------

type sqlParser struct {
	lx     *sqlLexer
	tok    sqlTok
	params []any // positional parameters, already typed literals
	nparam int
}

func (p *sqlParser) advance() error {
	t, err := p.lx.next()
	if err != nil {
		return err
	}
	p.tok = t
	return nil
}

func (p *sqlParser) errHere() error {
	if p.tok.kind == sqlEOF {
		return sqlSyntax("EOF")
	}
	name := strings.ToUpper(p.tok.text)
	switch p.tok.kind {
	case sqlIdent:
		if !sqlReserved[name] {
			name = "IDENTIFIER"
		}
	case sqlStr:
		name = "LITERAL_CHARS"
	case sqlNum:
		name = "LITERAL_INT"
	}
	return sqlSyntax(fmt.Sprintf("ERROR. token : %s, pos : %d", name, p.tok.end))
}

func (p *sqlParser) isKw(kw string) bool {
	return p.tok.kind == sqlIdent && strings.EqualFold(p.tok.text, kw)
}

func (p *sqlParser) isOp(op string) bool { return p.tok.kind == sqlOp && p.tok.text == op }

func (p *sqlParser) expectKw(kw string) error {
	if !p.isKw(kw) {
		return p.errHere()
	}
	return p.advance()
}

func (p *sqlParser) expectOp(op string) error {
	if !p.isOp(op) {
		return p.errHere()
	}
	return p.advance()
}

var sqlReserved = map[string]bool{}

func init() {
	for _, k := range strings.Fields(`SELECT FROM WHERE GROUP BY HAVING ORDER LIMIT OFFSET AS AND OR NOT IN IS NULL
		LIKE BETWEEN ASC DESC DISTINCT ALL CASE WHEN THEN ELSE END CAST TRUE FALSE NULLS SHOW TABLES DESCRIBE
		COLUMNS JOIN ON UNION LEFT RIGHT INNER OUTER CROSS XOR REGEXP DIV MINUS EXCEPT INTERSECT`) {
		sqlReserved[k] = true
	}
}

// parseSQL parses one statement.
func parseSQL(src string, params []any) (any, error) {
	p := &sqlParser{lx: &sqlLexer{src: src}, params: params}
	if err := p.advance(); err != nil {
		return nil, err
	}
	var st any
	var err error
	switch p.tok.upper() {
	case "SELECT":
		st, err = p.parseSelect()
	case "SHOW":
		st, err = p.parseShow()
	case "DESCRIBE":
		st, err = p.parseDescribe()
	default:
		return nil, &sqlError{status: 400, typ: "SQLFeatureNotSupportedException",
			details: "Query must start with SELECT, DELETE, SHOW or DESCRIBE: " + src}
	}
	if err != nil {
		return nil, err
	}
	if p.isOp(";") {
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
	if p.tok.kind != sqlEOF {
		return nil, p.errHere()
	}
	return st, nil
}

func (p *sqlParser) likePattern() (string, error) {
	if err := p.expectKw("LIKE"); err != nil {
		return "", err
	}
	if p.tok.kind == sqlStr || p.tok.kind == sqlQuotedIdent {
		s := p.tok.text
		return s, p.advance()
	}
	// an unquoted pattern runs to the next blank
	p.lx.pos = p.tok.start
	s := p.lx.rawName()
	if s == "" {
		return "", p.errHere()
	}
	return s, p.advance()
}

func (p *sqlParser) parseShow() (any, error) {
	if err := p.advance(); err != nil {
		return nil, err
	}
	if !p.isKw("TABLES") {
		return nil, p.errHere()
	}
	if err := p.advance(); err != nil {
		return nil, err
	}
	if !p.isKw("LIKE") {
		return nil, &sqlError{status: 400, typ: "IllegalArgumentException", details: "Expected syntax example: 'SHOW TABLES LIKE <table pattern>'"}
	}
	pat, err := p.likePattern()
	if err != nil {
		return nil, err
	}
	return &sqlShow{pattern: pat}, nil
}

func (p *sqlParser) parseDescribe() (any, error) {
	if err := p.advance(); err != nil {
		return nil, err
	}
	if err := p.expectKw("TABLES"); err != nil {
		return nil, err
	}
	pat, err := p.likePattern()
	if err != nil {
		return nil, err
	}
	d := &sqlDescribe{pattern: pat}
	if p.isKw("COLUMNS") {
		if err := p.advance(); err != nil {
			return nil, err
		}
		if d.column, err = p.likePattern(); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// rawName reads an index name or pattern as written: it may hold '-', '.',
// '*' and ':' that the expression lexer would split on.
func (l *sqlLexer) rawName() string {
	l.skipSpace()
	start := l.pos
	for l.pos < len(l.src) {
		c := l.src[l.pos]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == ',' || c == ';' || c == '(' || c == ')' || c == '\'' || c == '"' {
			break
		}
		l.pos++
	}
	return l.src[start:l.pos]
}

func (p *sqlParser) parseSelect() (*sqlSelect, error) {
	s := &sqlSelect{limit: -1}
	if err := p.advance(); err != nil {
		return nil, err
	}
	if p.isKw("DISTINCT") {
		s.distinct = true
		if err := p.advance(); err != nil {
			return nil, err
		}
	} else if p.isKw("ALL") {
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
	for {
		if p.isOp("*") {
			s.items = append(s.items, sqlSelItem{star: true, expr: &sqlStar{sqlPos{p.tok.start, p.tok.end}}})
			if err := p.advance(); err != nil {
				return nil, err
			}
		} else {
			if p.isKw("FROM") {
				return nil, p.errHere()
			}
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			it := sqlSelItem{expr: e}
			if p.isKw("AS") {
				if err := p.advance(); err != nil {
					return nil, err
				}
				if p.tok.kind != sqlIdent && p.tok.kind != sqlQuotedIdent && p.tok.kind != sqlStr {
					return nil, p.errHere()
				}
				it.alias = p.tok.text
				if p.tok.kind == sqlStr {
					it.alias = p.lx.src[p.tok.start:p.tok.end]
				}
				if err := p.advance(); err != nil {
					return nil, err
				}
			} else if (p.tok.kind == sqlIdent && !sqlReserved[p.tok.upper()]) || p.tok.kind == sqlQuotedIdent {
				it.alias = p.tok.text
				if err := p.advance(); err != nil {
					return nil, err
				}
			}
			s.items = append(s.items, it)
		}
		if !p.isOp(",") {
			break
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
	if p.isKw("FROM") {
		p.lx.pos = p.tok.end
		p.lx.skipSpace()
		if p.lx.pos < len(p.lx.src) && p.lx.src[p.lx.pos] == '`' {
			if err := p.advance(); err != nil {
				return nil, err
			}
			s.table = p.tok.text
		} else {
			s.table = p.lx.rawName()
			if s.table == "" {
				if err := p.advance(); err != nil {
					return nil, err
				}
				return nil, p.errHere()
			}
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
		if p.isKw("AS") {
			if err := p.advance(); err != nil {
				return nil, err
			}
			if p.tok.kind != sqlIdent && p.tok.kind != sqlQuotedIdent {
				return nil, p.errHere()
			}
		}
		if (p.tok.kind == sqlIdent && !sqlReserved[p.tok.upper()]) || p.tok.kind == sqlQuotedIdent {
			s.alias = p.tok.text
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		if p.isOp(",") || p.isKw("JOIN") || p.isKw("LEFT") || p.isKw("INNER") || p.isKw("CROSS") {
			return nil, &sqlError{status: 400, typ: "SqlParseException", details: "Joins and multiple tables are not supported"}
		}
	}
	var err error
	if p.isKw("WHERE") {
		if err = p.advance(); err != nil {
			return nil, err
		}
		if s.where, err = p.parseExpr(); err != nil {
			return nil, err
		}
	}
	if p.isKw("GROUP") {
		if err = p.advance(); err != nil {
			return nil, err
		}
		if err = p.expectKw("BY"); err != nil {
			return nil, err
		}
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			s.groupBy = append(s.groupBy, e)
			if !p.isOp(",") {
				break
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
	}
	if p.isKw("HAVING") {
		if err = p.advance(); err != nil {
			return nil, err
		}
		if s.having, err = p.parseExpr(); err != nil {
			return nil, err
		}
	}
	if p.isKw("ORDER") {
		if err = p.advance(); err != nil {
			return nil, err
		}
		if err = p.expectKw("BY"); err != nil {
			return nil, err
		}
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			o := sqlOrder{expr: e}
			if p.isKw("ASC") || p.isKw("DESC") {
				o.desc = p.isKw("DESC")
				if err := p.advance(); err != nil {
					return nil, err
				}
			}
			if p.isKw("NULLS") {
				if err := p.advance(); err != nil {
					return nil, err
				}
				var first bool
				switch {
				case p.isKw("FIRST"):
					first = true
				case p.isKw("LAST"):
				default:
					return nil, p.errHere()
				}
				o.nullsFirst = &first
				if err := p.advance(); err != nil {
					return nil, err
				}
			}
			s.orderBy = append(s.orderBy, o)
			if !p.isOp(",") {
				break
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
	}
	if p.isKw("LIMIT") {
		if err = p.advance(); err != nil {
			return nil, err
		}
		n, err := p.intLit()
		if err != nil {
			return nil, err
		}
		s.limit = n
		if p.isOp(",") {
			if err := p.advance(); err != nil {
				return nil, err
			}
			m, err := p.intLit()
			if err != nil {
				return nil, err
			}
			s.offset, s.limit = n, m
		} else if p.isKw("OFFSET") {
			if err := p.advance(); err != nil {
				return nil, err
			}
			if s.offset, err = p.intLit(); err != nil {
				return nil, err
			}
		}
	}
	return s, nil
}

func (p *sqlParser) intLit() (int, error) {
	if p.tok.kind != sqlNum {
		return 0, p.errHere()
	}
	n, err := strconv.Atoi(p.tok.text)
	if err != nil {
		return 0, p.errHere()
	}
	return n, p.advance()
}

// parseExpr: OR < XOR < AND < NOT < predicate < additive < multiplicative < unary.
func (p *sqlParser) parseExpr() (sqlExpr, error) { return p.parseOr() }

func (p *sqlParser) parseOr() (sqlExpr, error) {
	l, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.isKw("OR") || p.isOp("||") {
		if err := p.advance(); err != nil {
			return nil, err
		}
		r, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		s, _ := l.span()
		_, e := r.span()
		l = &sqlBin{sqlPos{s, e}, "OR", l, r}
	}
	return l, nil
}

func (p *sqlParser) parseAnd() (sqlExpr, error) {
	l, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.isKw("AND") || p.isOp("&&") {
		if err := p.advance(); err != nil {
			return nil, err
		}
		r, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		s, _ := l.span()
		_, e := r.span()
		l = &sqlBin{sqlPos{s, e}, "AND", l, r}
	}
	return l, nil
}

func (p *sqlParser) parseNot() (sqlExpr, error) {
	if p.isKw("NOT") || p.isOp("!") {
		s := p.tok.start
		if err := p.advance(); err != nil {
			return nil, err
		}
		x, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		_, e := x.span()
		return &sqlNot{sqlPos{s, e}, x}, nil
	}
	return p.parsePredicate()
}

var sqlCmpOps = map[string]string{"=": "=", "!=": "!=", "<>": "!=", "<": "<", "<=": "<=", ">": ">", ">=": ">="}

func (p *sqlParser) parsePredicate() (sqlExpr, error) {
	x, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}
	for {
		s, _ := x.span()
		if p.tok.kind == sqlOp {
			if op, ok := sqlCmpOps[p.tok.text]; ok {
				if err := p.advance(); err != nil {
					return nil, err
				}
				r, err := p.parseAdditive()
				if err != nil {
					return nil, err
				}
				_, e := r.span()
				x = &sqlBin{sqlPos{s, e}, op, x, r}
				continue
			}
		}
		if p.isKw("IS") {
			if err := p.advance(); err != nil {
				return nil, err
			}
			not := false
			if p.isKw("NOT") {
				not = true
				if err := p.advance(); err != nil {
					return nil, err
				}
			}
			if !p.isKw("NULL") {
				return nil, p.errHere()
			}
			e := p.tok.end
			if err := p.advance(); err != nil {
				return nil, err
			}
			x = &sqlIsNull{sqlPos{s, e}, x, not}
			continue
		}
		not := false
		if p.isKw("NOT") {
			save, savePos := p.tok, p.lx.pos
			if err := p.advance(); err != nil {
				return nil, err
			}
			if !(p.isKw("IN") || p.isKw("BETWEEN") || p.isKw("LIKE")) {
				p.tok, p.lx.pos = save, savePos
				return x, nil
			}
			not = true
		}
		switch {
		case p.isKw("IN"):
			if err := p.advance(); err != nil {
				return nil, err
			}
			if err := p.expectOp("("); err != nil {
				return nil, err
			}
			var list []sqlExpr
			for {
				if p.isKw("SELECT") {
					return nil, &sqlError{status: 400, typ: "SqlParseException", details: "Subqueries are not supported"}
				}
				v, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				list = append(list, v)
				if !p.isOp(",") {
					break
				}
				if err := p.advance(); err != nil {
					return nil, err
				}
			}
			e := p.tok.end
			if err := p.expectOp(")"); err != nil {
				return nil, err
			}
			x = &sqlIn{sqlPos{s, e}, x, list, not}
		case p.isKw("BETWEEN"):
			if err := p.advance(); err != nil {
				return nil, err
			}
			lo, err := p.parseAdditive()
			if err != nil {
				return nil, err
			}
			if err := p.expectKw("AND"); err != nil {
				return nil, err
			}
			hi, err := p.parseAdditive()
			if err != nil {
				return nil, err
			}
			_, e := hi.span()
			x = &sqlBetween{sqlPos{s, e}, x, lo, hi, not}
		case p.isKw("LIKE"):
			if err := p.advance(); err != nil {
				return nil, err
			}
			pat, err := p.parseAdditive()
			if err != nil {
				return nil, err
			}
			_, e := pat.span()
			x = &sqlLike{sqlPos{s, e}, x, pat, not}
		default:
			return x, nil
		}
	}
}

func (p *sqlParser) parseAdditive() (sqlExpr, error) {
	l, err := p.parseMul()
	if err != nil {
		return nil, err
	}
	for p.isOp("+") || p.isOp("-") {
		op := p.tok.text
		if err := p.advance(); err != nil {
			return nil, err
		}
		r, err := p.parseMul()
		if err != nil {
			return nil, err
		}
		s, _ := l.span()
		_, e := r.span()
		l = &sqlBin{sqlPos{s, e}, op, l, r}
	}
	return l, nil
}

func (p *sqlParser) parseMul() (sqlExpr, error) {
	l, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.isOp("*") || p.isOp("/") || p.isOp("%") || p.isKw("DIV") || p.isKw("MOD") {
		op := p.tok.text
		if p.isKw("DIV") || p.isKw("MOD") {
			return nil, &sqlError{status: 400, typ: "ParserException", details: "Illegal SQL expression : " + p.lx.src}
		}
		if err := p.advance(); err != nil {
			return nil, err
		}
		r, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		s, _ := l.span()
		_, e := r.span()
		l = &sqlBin{sqlPos{s, e}, op, l, r}
	}
	return l, nil
}

func (p *sqlParser) parseUnary() (sqlExpr, error) {
	if p.isOp("-") || p.isOp("+") {
		s, neg := p.tok.start, p.tok.text == "-"
		if err := p.advance(); err != nil {
			return nil, err
		}
		x, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		_, e := x.span()
		if lit, ok := x.(*sqlLit); ok {
			switch v := lit.v.(type) {
			case int64:
				if neg {
					v = -v
				}
				return &sqlLit{sqlPos{s, e}, v, lit.typ}, nil
			case float64:
				if neg {
					v = -v
				}
				return &sqlLit{sqlPos{s, e}, v, lit.typ}, nil
			}
		}
		if !neg {
			return x, nil
		}
		return &sqlNeg{sqlPos{s, e}, x}, nil
	}
	return p.parsePrimary()
}

func sqlNumLit(text string, pos sqlPos) (*sqlLit, error) {
	if !strings.ContainsAny(text, ".eE") {
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			f, _ := strconv.ParseFloat(text, 64)
			return &sqlLit{pos, f, "DOUBLE"}, nil
		}
		if n > 2147483647 {
			return &sqlLit{pos, n, "LONG"}, nil
		}
		return &sqlLit{pos, n, "INTEGER"}, nil
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return nil, sqlSyntax("ERROR. token : LITERAL_FLOAT, pos : " + strconv.Itoa(pos.e))
	}
	return &sqlLit{pos, f, "DOUBLE"}, nil
}

func (p *sqlParser) parsePrimary() (sqlExpr, error) {
	t := p.tok
	pos := sqlPos{t.start, t.end}
	switch t.kind {
	case sqlNum:
		lit, err := sqlNumLit(t.text, pos)
		if err != nil {
			return nil, err
		}
		return lit, p.advance()
	case sqlStr:
		return &sqlLit{pos, t.text, "STRING"}, p.advance()
	case sqlParam:
		if p.nparam >= len(p.params) {
			return nil, &sqlError{status: 400, typ: "IllegalArgumentException", details: "Not enough parameters"}
		}
		v := p.params[p.nparam]
		p.nparam++
		lit, _ := v.(*sqlLit)
		if lit == nil {
			lit = &sqlLit{v: nil, typ: "UNDEFINED"}
		}
		cp := *lit
		cp.sqlPos = pos
		return &cp, p.advance()
	case sqlOp:
		switch t.text {
		case "(":
			if err := p.advance(); err != nil {
				return nil, err
			}
			x, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			e := p.tok.end
			if err := p.expectOp(")"); err != nil {
				return nil, err
			}
			// the parentheses belong to the expression's text
			return sqlReparen(x, t.start, e), nil
		case "[":
			if err := p.advance(); err != nil {
				return nil, err
			}
			arr := &sqlArray{}
			for !p.isOp("]") {
				x, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				if p.isOp("^") { // field boost: 'f' ^ 2
					if err := p.advance(); err != nil {
						return nil, err
					}
					if _, err := p.parseUnary(); err != nil {
						return nil, err
					}
				}
				arr.elems = append(arr.elems, x)
				if !p.isOp(",") {
					break
				}
				if err := p.advance(); err != nil {
					return nil, err
				}
			}
			arr.sqlPos = sqlPos{t.start, p.tok.end}
			return arr, p.expectOp("]")
		}
		return nil, p.errHere()
	case sqlQuotedIdent:
		return p.parseName()
	case sqlIdent:
		switch t.upper() {
		case "NULL":
			return &sqlLit{pos, nil, "UNDEFINED"}, p.advance()
		case "TRUE", "FALSE":
			return &sqlLit{pos, t.upper() == "TRUE", "BOOLEAN"}, p.advance()
		case "CASE":
			return p.parseCase()
		case "CAST":
			return p.parseCast()
		}
		if sqlReserved[t.upper()] && t.upper() != "LEFT" && t.upper() != "RIGHT" {
			return nil, p.errHere()
		}
		return p.parseName()
	}
	return nil, p.errHere()
}

// sqlReparen widens an expression's span over its parentheses.
func sqlReparen(x sqlExpr, s, e int) sqlExpr {
	switch v := x.(type) {
	case *sqlBin:
		c := *v
		c.sqlPos = sqlPos{s, e}
		return &c
	case *sqlNot:
		c := *v
		c.sqlPos = sqlPos{s, e}
		return &c
	}
	return x
}

func (p *sqlParser) parseName() (sqlExpr, error) {
	t := p.tok
	parts := []string{t.text}
	end := t.end
	if err := p.advance(); err != nil {
		return nil, err
	}
	if t.kind == sqlIdent && p.isOp("(") && p.tok.start == end {
		return p.parseCall(t)
	}
	if t.kind == sqlIdent && p.isOp("(") {
		return p.parseCall(t)
	}
	for p.isOp(".") && p.tok.start == end {
		if err := p.advance(); err != nil {
			return nil, err
		}
		if p.tok.kind != sqlIdent && p.tok.kind != sqlQuotedIdent {
			if p.isOp("*") {
				return nil, &sqlError{status: 400, typ: "SyntaxCheckException", details: "qualified * is not supported"}
			}
			return nil, p.errHere()
		}
		parts = append(parts, p.tok.text)
		end = p.tok.end
		if err := p.advance(); err != nil {
			return nil, err
		}
	}
	return &sqlCol{sqlPos{t.start, end}, parts}, nil
}

func (p *sqlParser) parseCall(name sqlTok) (sqlExpr, error) {
	f := &sqlFunc{name: name.text}
	if err := p.advance(); err != nil { // (
		return nil, err
	}
	if p.isOp("*") {
		f.star = true
		if err := p.advance(); err != nil {
			return nil, err
		}
	} else if !p.isOp(")") {
		if p.isKw("DISTINCT") {
			f.distinct = true
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
		for {
			// relevance options: name = value
			if p.tok.kind == sqlIdent && !sqlReserved[p.tok.upper()] {
				save, savePos := p.tok, p.lx.pos
				if err := p.advance(); err != nil {
					return nil, err
				}
				if p.isOp("=") && len(f.args) >= 2 {
					if err := p.advance(); err != nil {
						return nil, err
					}
					v, err := p.parseAdditive()
					if err != nil {
						return nil, err
					}
					if f.named == nil {
						f.named = map[string]sqlExpr{}
					}
					f.named[strings.ToLower(save.text)] = v
					if !p.isOp(",") {
						break
					}
					if err := p.advance(); err != nil {
						return nil, err
					}
					continue
				}
				p.tok, p.lx.pos = save, savePos
			}
			a, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			f.args = append(f.args, a)
			if !p.isOp(",") {
				break
			}
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
	}
	f.sqlPos = sqlPos{name.start, p.tok.end}
	return f, p.expectOp(")")
}

func (p *sqlParser) parseCase() (sqlExpr, error) {
	c := &sqlCase{}
	start := p.tok.start
	if err := p.advance(); err != nil {
		return nil, err
	}
	if !p.isKw("WHEN") {
		op, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		c.operand = op
	}
	for p.isKw("WHEN") {
		if err := p.advance(); err != nil {
			return nil, err
		}
		w, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectKw("THEN"); err != nil {
			return nil, err
		}
		th, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		c.whens = append(c.whens, [2]sqlExpr{w, th})
	}
	if len(c.whens) == 0 {
		return nil, p.errHere()
	}
	if p.isKw("ELSE") {
		if err := p.advance(); err != nil {
			return nil, err
		}
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		c.els = e
	}
	if !p.isKw("END") {
		return nil, p.errHere()
	}
	c.sqlPos = sqlPos{start, p.tok.end}
	return c, p.advance()
}

func (p *sqlParser) parseCast() (sqlExpr, error) {
	start := p.tok.start
	if err := p.advance(); err != nil {
		return nil, err
	}
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	x, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if err := p.expectKw("AS"); err != nil {
		return nil, err
	}
	if p.tok.kind != sqlIdent {
		return nil, p.errHere()
	}
	to := strings.ToUpper(p.tok.text)
	if err := p.advance(); err != nil {
		return nil, err
	}
	c := &sqlCastE{x: x, to: to}
	c.sqlPos = sqlPos{start, p.tok.end}
	return c, p.expectOp(")")
}

// sqlText is an expression's source text.
func sqlText(src string, e sqlExpr) string {
	s, en := e.span()
	if s < 0 || en > len(src) || s > en {
		return ""
	}
	return src[s:en]
}
