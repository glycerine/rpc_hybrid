package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"encoding/json"
	"fmt"
	"math"
	"net/netip"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"
)

// The exact Elasticsearch query evaluator (DETAILED_DESIGN §20.5): a pure
// function of (document _source, mapping, query), with BM25 scoring over
// statistics of the documents being scanned.

// esDoc is one document under evaluation.
type esDoc struct {
	index string
	rec   *DocRec
	src   map[string]any
	ord   int // position in id order within the shard scan
	// num: 1 + the doc's bleve document number in the search's view,
	// when the view indexes this version of it (0: unknown)
	num int32
	len   map[string]int
	toks  map[string][]string
	// matched: the named queries (_name) the doc matched
	matched []string
	// inner: the nested objects each inner_hits of a nested query
	// matched, by inner_hits name
	inner map[string]*esInner
}

// esEnv is what evaluation needs besides the doc.
type esEnv struct {
	fields  map[string]*esField
	runtime map[string]*esField
	rt      map[string]docScript // runtime fields with a script
	now     int64
	stats   *esStats
	gather  bool // DFS: evaluate every clause and touch every term's statistics
	// hl, while highlighting a hit, records what each matching leaf
	// matched (os_highlight.go); bool then evaluates every clause
	hl *hlRecorder
	// ix, in the shard phase, is the search's view of the replica's
	// bleve index, from which candidates and statistics come
	// (es_ixview.go)
	ix *esIxView
	// docIDs: each doc's Lucene doc id by ord, when nested objects take
	// ids of their own (luceneDocID)
	docIDs []int
	// os: score as OpenSearch 3.x does (OPENSEARCH_DASH_SPEC §0.2): Lucene's
	// BM25Similarity (no k1+1 factor) and constant-score keyword terms.
	os bool
}

// touch records the statistics of terms in a DFS gather pass, whether or
// not this document matches them (each shard must report every term the
// query names).
func (e *esEnv) touch(field string, text bool, terms ...string) {
	if !e.gather {
		return
	}
	e.avgLen(field, text)
	for _, t := range terms {
		e.docFreq(field, t, text)
	}
}

// esStats are corpus statistics for BM25 (per shard, or global with DFS).
type esStats struct {
	docs   []*esDoc
	n      int
	// lazy: when set (and docs nil), makes docs on first need (allDocs)
	lazy   func() []*esDoc
	df     map[string]int // field\x00term -> doc freq
	fs     map[string]fieldStat
	avgLen map[string]float64
	ext    *esGlobalStats // DFS: global statistics
}

type esGlobalStats struct {
	DocCount map[string]int     `json:"doc_count"` // field -> docs with the field
	DF       map[string]int     `json:"df"`
	AvgLen   map[string]float64 `json:"avg_len"`
}

// allDocs: the shard's documents, made now if they were left to be.
func (st *esStats) allDocs() []*esDoc {
	if st.docs == nil && st.lazy != nil {
		st.docs, st.lazy = st.lazy(), nil
	}
	return st.docs
}

func newESStats(docs []*esDoc) *esStats {
	return &esStats{docs: docs, n: len(docs), df: map[string]int{}, avgLen: map[string]float64{}}
}

// field returns the mapping of path (runtime fields first).
func (e *esEnv) field(path string) *esField {
	if f := e.runtime[path]; f != nil {
		return f
	}
	return e.fields[path]
}

// ---------------- values ----------------

// fieldValues returns the values of a dotted path in src, flattening
// arrays and following both nested objects and dotted keys.
func fieldValues(src map[string]any, path string) []any {
	var out []any
	var walk func(v any, rest string)
	walk = func(v any, rest string) {
		if rest == "" {
			switch x := v.(type) {
			case []any:
				for _, e := range x {
					walk(e, "")
				}
			case nil:
			default:
				out = append(out, x)
			}
			return
		}
		switch x := v.(type) {
		case map[string]any:
			if c, ok := x[rest]; ok {
				walk(c, "")
			}
			for i := 0; i < len(rest); i++ {
				if rest[i] == '.' {
					if c, ok := x[rest[:i]]; ok {
						walk(c, rest[i+1:])
					}
				}
			}
		case []any:
			for _, e := range x {
				walk(e, rest)
			}
		}
	}
	walk(src, path)
	return out
}

// docValues returns a doc's values for a mapped field as the field's type
// sees them: keyword strings (ignore_above, normalizer), float64 numbers,
// epoch-ms dates, bools; multi-fields read their parent's values.
func (e *esEnv) docValues(d *esDoc, path string) []any {
	switch path {
	case "_index":
		return []any{d.index}
	case "_id":
		return []any{d.rec.ID}
	}
	f := e.field(path)
	if fn := e.rt[path]; fn != nil {
		var out []any
		for _, v := range fn(e, d) {
			if v == nil {
				continue
			}
			if cv, ok := convertValue(f, v); ok {
				out = append(out, cv)
			}
		}
		return out
	}
	src := path
	if f != nil {
		if rp, ok := f.Raw["__runtime_source"].(string); ok {
			src = rp
		}
	}
	raw := fieldValues(d.src, src)
	if len(raw) == 0 && f != nil && strings.Contains(path, ".") {
		// a multi-field: values come from the parent
		parent := path[:strings.LastIndex(path, ".")]
		if pf := e.fields[parent]; pf != nil && pf.Raw["fields"] != nil {
			raw = fieldValues(d.src, parent)
		}
	}
	if f == nil {
		return raw
	}
	var out []any
	for _, v := range raw {
		if cv, ok := convertValue(f, v); ok {
			out = append(out, cv)
		}
	}
	return out
}

func convertValue(f *esField, v any) (any, bool) {
	switch f.Type {
	case "keyword", "constant_keyword", "wildcard", "version", "ip":
		s := scalarString(v)
		if _, isMap := v.(map[string]any); isMap {
			return nil, false
		}
		if f.IgnoreAbove > 0 && len([]rune(s)) > f.IgnoreAbove {
			return nil, false
		}
		if f.Normalizer != "" {
			s = strings.ToLower(s)
		}
		return s, true
	case "long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float", "unsigned_long":
		switch x := v.(type) {
		case json.Number:
			fv, err := x.Float64()
			return fv, err == nil
		case float64:
			return x, true
		case string:
			fv, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
			return fv, err == nil
		case bool:
			return nil, false
		}
		return nil, false
	case "date", "date_nanos":
		ms, ok := toEpochMillis(v, f.Format)
		return float64(ms), ok
	case "boolean":
		switch x := v.(type) {
		case bool:
			return x, true
		case string:
			return x == "true", x == "true" || x == "false"
		}
		return nil, false
	case "text", "match_only_text", "search_as_you_type":
		return scalarString(v), true
	}
	return v, true
}

// isText reports whether a field is analyzed.
func isText(f *esField) bool {
	return f != nil && (f.Type == "text" || f.Type == "match_only_text" || f.Type == "search_as_you_type")
}

func isNumeric(f *esField) bool {
	if f == nil {
		return false
	}
	switch f.Type {
	case "long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float", "unsigned_long", "date", "date_nanos":
		return true
	}
	return false
}

// analyze is the standard analyzer: Unicode (UAX #29) word tokens,
// lowercased. A word is a run of letters, digits and '_'; a MidLetter
// (':') joins two letters, a MidNum (',' ';') two digits, and a
// MidNumLet ('.') or apostrophe either, so "index.php", "host:web1",
// "1,000", "v1.2.3" and "don't" are one token each while "x.1" and
// "a,b" are two. Han and Hiragana characters are a token each. A token
// longer than maxTokenLength characters is split at every
// maxTokenLength, as Elasticsearch's max_token_length splits it.
func analyze(s string) []string {
	var out []string
	var bounds []int32
	buf, bounds := esTokens(s, nil, bounds[:0])
	for k := 0; k < len(bounds); k += 2 {
		out = append(out, string(buf[bounds[k]:bounds[k+1]]))
	}
	return out
}

// esTokens is analyze's tokenizer: it appends each token of s
// (lowercased, UTF-8) to buf, and its start and end in buf to bounds.
func esTokens[T string | []byte](s T, buf []byte, bounds []int32) ([]byte, []int32) {
	start, runes := len(buf), 0
	flush := func() {
		if runes > 0 {
			bounds = append(bounds, int32(start), int32(len(buf)))
			runes = 0
		}
		start = len(buf)
	}
	add := func(r rune) {
		buf = utf8.AppendRune(buf, r)
		runes++
	}
	var prev rune // the last rune of the current token
	letter := func(r rune) bool {
		if r < utf8.RuneSelf {
			return 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z'
		}
		return unicode.IsLetter(r) && !ideographic(r)
	}
	for i := 0; i < len(s); {
		if c := s[i]; c < utf8.RuneSelf {
			// ASCII: a letter, digit or _ extends the token; anything
			// else is punctuation, handled below
			lc := c
			if 'A' <= c && c <= 'Z' {
				lc = c + ('a' - 'A')
			}
			if 'a' <= lc && lc <= 'z' || '0' <= c && c <= '9' || c == '_' {
				i++
				if runes == maxTokenLength {
					flush()
				}
				prev = rune(lc)
				buf = append(buf, lc)
				runes++
				continue
			}
		}
		r, w := esDecodeRune(s, i)
		i += w
		switch {
		case r >= utf8.RuneSelf && ideographic(r):
			flush()
			add(r)
			flush()
		case r >= utf8.RuneSelf && (unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.Is(unicode.Mn, r) && runes > 0):
			if runes == maxTokenLength {
				flush()
			}
			prev = unicode.ToLower(r)
			add(prev)
		case runes > 0 && i < len(s):
			next, _ := esDecodeRune(s, i)
			join := false
			switch {
			case wbMidNumLet(r):
				join = letter(prev) && letter(next) || unicode.IsDigit(prev) && unicode.IsDigit(next)
			case wbMidLetter(r):
				join = letter(prev) && letter(next)
			case wbMidNum(r):
				join = unicode.IsDigit(prev) && unicode.IsDigit(next)
			}
			if join {
				if runes == maxTokenLength {
					flush()
				}
				prev = r
				add(r)
			} else {
				flush()
			}
		default:
			flush()
		}
	}
	flush()
	return buf, bounds
}

// esDecodeRune decodes the rune at s[i:] as a range over a string does
// (an invalid byte is utf8.RuneError, one byte wide).
func esDecodeRune[T string | []byte](s T, i int) (rune, int) {
	if c := s[i]; c < utf8.RuneSelf {
		return rune(c), 1
	}
	switch x := any(s).(type) {
	case string:
		return utf8.DecodeRuneInString(x[i:])
	case []byte:
		return utf8.DecodeRune(x[i:])
	}
	return utf8.RuneError, 1
}

// maxTokenLength is the standard tokenizer's max_token_length: the
// longest token, in characters, before it is split.
const maxTokenLength = 255

// ideographic: scripts the standard tokenizer emits one character at a time.
func ideographic(r rune) bool {
	return unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r)
}

// UAX #29 word-break classes of the characters that may join two halves
// of a word.
func wbMidNumLet(r rune) bool {
	switch r {
	case '.', '\'', '\u2018', '\u2019', '\u2024', '\uFE52', '\uFF07', '\uFF0E':
		return true
	}
	return false
}

func wbMidLetter(r rune) bool {
	switch r {
	case ':', '\u00B7', '\u0387', '\u055F', '\u05F4', '\u2027', '\uFE13', '\uFE55', '\uFF1A':
		return true
	}
	return false
}

func wbMidNum(r rune) bool {
	switch r {
	case ',', ';', '\u037E', '\u0589', '\u060C', '\u060D', '\u066C', '\u07F8', '\u2044', '\uFE10', '\uFE14', '\uFE50', '\uFE54', '\uFF0C', '\uFF1B':
		return true
	}
	return false
}

// docTokenizations counts the document fields tokens analyzes.
var docTokenizations atomic.Int64

// tokens returns (cached) the analyzed tokens of a text field of d.
func (e *esEnv) tokens(d *esDoc, path string) []string {
	if t, ok := d.toks[path]; ok {
		return t
	}
	docTokenizations.Add(1)
	if d.toks == nil {
		d.toks = map[string][]string{}
	}
	var t []string
	a := e.field(path).indexAnalyzer()
	for _, v := range e.docValues(d, path) {
		t = append(t, a.terms(scalarString(v))...)
		t = append(t, "\x00") // position gap between values
	}
	d.toks[path] = t
	return t
}

// noGaps is toks without the tokens that are no terms (esGap).
func noGaps(toks []string) []string {
	out := make([]string, 0, len(toks))
	for _, t := range toks {
		if !esGap(t) {
			out = append(out, t)
		}
	}
	return out
}

func realLen(toks []string) int {
	n := 0
	for _, t := range toks {
		if !esGap(t) {
			n++
		}
	}
	return n
}

// ---------------- BM25 ----------------

// BM25 as Lucene computes it for ES (verified against ES explain output):
// score = boost * idf * tf with
//   idf = ln(1 + (N - n + 0.5) / (n + 0.5)), N = docs that have the field,
//   tf  = freq / (freq + k1 * (1 - b + b * dl / avgdl)),
// boost 2.2 (k1 + 1). Text fields: dl = token count, avgdl = tokens per
// doc with the field. Keyword fields (no norms): dl = 1, avgdl = distinct
// values per doc with the field.

const bm25K1, bm25B = 1.2, 0.75

// fieldStat is the corpus statistics of one field.
type fieldStat struct {
	docCount int
	avg      float64
}

func (st *esStats) fieldStats(e *esEnv, field string, text bool) fieldStat {
	if st.fs == nil {
		st.fs = map[string]fieldStat{}
	}
	if f, ok := st.fs[field]; ok {
		return f
	}
	if e.ix != nil {
		if fx := e.ix.field(e, field, text); fx != nil {
			f := fieldStat{docCount: fx.docCount, avg: 1}
			if fx.docCount > 0 {
				f.avg = float64(fx.total) / float64(fx.docCount)
			}
			st.fs[field] = f
			return f
		}
	}
	total, n := 0, 0
	for _, d := range st.allDocs() {
		var l int
		if text {
			l = realLen(e.tokens(d, field))
		} else {
			seen := map[string]bool{}
			for _, v := range e.docValues(d, field) {
				seen[scalarString(v)] = true
			}
			l = len(seen)
		}
		if l > 0 {
			total += l
			n++
		}
	}
	f := fieldStat{docCount: n, avg: 1}
	if n > 0 {
		f.avg = float64(total) / float64(n)
	}
	st.fs[field] = f
	return f
}

// docFreq returns n (docs containing term) and N (docs with the field).
func (e *esEnv) docFreq(field, term string, text bool) (int, int) {
	st := e.stats
	if st == nil {
		return 1, 1
	}
	key := field + "\x00" + term
	if st.ext != nil {
		return st.ext.DF[key], st.ext.DocCount[field]
	}
	N := st.fieldStats(e, field, text).docCount
	if df, ok := st.df[key]; ok {
		return df, N
	}
	if fx := e.ix.field(e, field, text); fx != nil {
		if p, exact, ok := fx.postings(term); ok && exact {
			st.df[key] = len(p)
			return len(p), N
		}
	}
	df := 0
	for _, d := range st.allDocs() {
		if text {
			for _, t := range e.tokens(d, field) {
				if t == term {
					df++
					break
				}
			}
		} else {
			for _, v := range e.docValues(d, field) {
				if scalarString(v) == term {
					df++
					break
				}
			}
		}
	}
	st.df[key] = df
	return df, N
}

func (e *esEnv) avgLen(field string, text bool) float64 {
	st := e.stats
	if st == nil {
		return 1
	}
	if st.ext != nil {
		if a := st.ext.AvgLen[field]; a > 0 {
			return a
		}
	}
	return st.fieldStats(e, field, text).avg
}

func (e *esEnv) idf(field, term string, text bool) float64 {
	df, n := e.docFreq(field, term, text)
	return math.Log(1 + (float64(n)-float64(df)+0.5)/(float64(df)+0.5))
}

// tfNorm is boost(k1+1) * freq / (freq + k1 * (1 - b + b * dl / avgdl)).
// OpenSearch 3.x uses Lucene's BM25Similarity, which drops the (k1+1)
// boost (ES keeps LegacyBM25Similarity's).
func (e *esEnv) tfNorm(field string, freq float64, dl int, text bool) float64 {
	if !text {
		dl = 1
	}
	avg := e.avgLen(field, text)
	k := bm25K1 + 1
	if e.os {
		k = 1
	}
	return k * freq / (freq + bm25K1*(1-bm25B+bm25B*float64(dl)/avg))
}

// exactScore is the score of an exact (term) match of want on a non-text
// field: keyword terms score BM25 without norms in ES and a constant in
// OpenSearch (KeywordFieldMapper's use_similarity defaults to false);
// boolean terms score BM25 without norms in both; other types (points)
// are constant.
func (e *esEnv) exactScore(f *esField, field string, want any, boost float64) float64 {
	switch {
	case isKeyword(f) && !e.os, f != nil && f.Type == "boolean":
		return boost * e.bm25(field, scalarString(want), 1, 1, false)
	}
	return boost
}

// touchExact records, in a DFS gather pass, the statistics exactScore uses.
func (e *esEnv) touchExact(f *esField, field string, want any) {
	if isKeyword(f) && !e.os || f != nil && f.Type == "boolean" {
		e.touch(field, false, scalarString(want))
	}
}

// unmapped reports whether field is absent from the mapping: queries on
// it match nothing (OpenSearch and ES both rewrite them to match_none).
// Metadata fields (_id, _index, ...) are always there.
func (e *esEnv) unmapped(field string) bool {
	if strings.HasPrefix(field, "_") || e.field(field) != nil || e.rt[field] != nil {
		return false
	}
	return len(e.fields) > 0 || len(e.runtime) > 0
}

func (e *esEnv) bm25(field, term string, tf int, dl int, text bool) float64 {
	return e.idf(field, term, text) * e.tfNorm(field, float64(tf), dl, text)
}

// prefixTerms lists the corpus terms of a text field starting with p (at
// most 50, ES's max_expansions), for phrase-prefix idf.
func (e *esEnv) prefixTerms(field, p string) []string {
	if fx := e.ix.field(e, field, true); fx != nil {
		if out, ok := fx.prefixed(p); ok {
			return out
		}
	}
	set := map[string]bool{}
	if e.stats != nil {
		for _, d := range e.stats.allDocs() {
			for _, t := range e.tokens(d, field) {
				if !esGap(t) && strings.HasPrefix(t, p) {
					set[t] = true
				}
			}
		}
	}
	out := sortedStrings(set)
	if len(out) > 50 {
		out = out[:50]
	}
	return out
}

// ---------------- compiled queries ----------------

// esQuery is a compiled query: match reports whether d matches and its
// score.
type esQuery interface {
	match(e *esEnv, d *esDoc) (bool, float64)
}

type qFunc func(e *esEnv, d *esDoc) (bool, float64)

func (f qFunc) match(e *esEnv, d *esDoc) (bool, float64) { return f(e, d) }

var qAll = qFunc(func(*esEnv, *esDoc) (bool, float64) { return true, 1 })
var qNone = qFunc(func(*esEnv, *esDoc) (bool, float64) { return false, 0 })

func qErr(format string, args ...any) *esError {
	return esErr(400, "parsing_exception", format, args...)
}

func boostOf(m map[string]any) float64 {
	if b, ok := m["boost"]; ok {
		if f, err := strconv.ParseFloat(scalarString(b), 64); err == nil {
			return f
		}
	}
	return 1
}

// fieldSpec splits {"field": value-or-object} into (field, params) where
// a scalar value becomes {key: value}.
func fieldSpec(name string, v any, key string) (string, map[string]any, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return "", nil, qErr("[%s] query malformed, no start_object after query name", name)
	}
	var field string
	var params map[string]any
	for k, x := range m {
		switch k {
		case "boost", "_name", "case_insensitive", "rewrite":
			continue
		}
		if field != "" {
			return "", nil, qErr("[%s] query doesn't support multiple fields, found [%s] and [%s]", name, field, k)
		}
		field = k
		if pm, ok := x.(map[string]any); ok {
			params = pm
		} else {
			params = map[string]any{key: x}
		}
	}
	if field == "" {
		return "", nil, qErr("[%s] query requires a field", name)
	}
	if b, ok := m["boost"]; ok {
		params["boost"] = b
	}
	if ci, ok := m["case_insensitive"]; ok {
		params["case_insensitive"] = ci
	}
	return field, params, nil
}

// compileQuery compiles query DSL JSON (already decoded).
func compileQuery(q any) (esQuery, error) {
	if q == nil {
		return qAll, nil
	}
	m, ok := q.(map[string]any)
	if !ok {
		return nil, qErr("query malformed, must start with start_object")
	}
	if len(m) == 0 {
		return qAll, nil
	}
	if len(m) != 1 {
		keys := sortedKeys(m)
		return nil, qErr("[%s] malformed query, expected [END_OBJECT] but found [FIELD_NAME]", keys[0])
	}
	for name, body := range m {
		q, err := compileNamed(name, body)
		if err != nil {
			return nil, err
		}
		if n := queryName(body); n != "" {
			return namedQuery(n, q), nil
		}
		return q, nil
	}
	return qAll, nil
}

// queryName is a query's _name: in its body, or in its body's one field
// (term, match, knn, ... {"f": {..., "_name": n}}).
func queryName(body any) string {
	bm, _ := body.(map[string]any)
	if n, ok := bm["_name"].(string); ok {
		return n
	}
	if len(bm) == 1 {
		for _, v := range bm {
			if fm, ok := v.(map[string]any); ok {
				if n, ok := fm["_name"].(string); ok {
					return n
				}
			}
		}
	}
	return ""
}

// namedQuery is q, which records name on each doc it matches (the hit's
// matched_queries), keeping q's candidates.
func namedQuery(name string, q esQuery) esQuery {
	f := qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		ok, s := q.match(e, d)
		if ok && !slices.Contains(d.matched, name) {
			d.matched = append(d.matched, name)
		}
		return ok, s
	})
	if p, ok := q.(qPruned); ok {
		return qPruned{f, p.cands}
	}
	return f
}

func compileNamed(name string, body any) (esQuery, error) {
	bm, _ := body.(map[string]any)
	switch name {
	case "match_all":
		b := boostOf(bm)
		return qFunc(func(*esEnv, *esDoc) (bool, float64) { return true, b }), nil
	case "match_none":
		return qNone, nil
	case "bool":
		return compileBool(bm)
	case "term":
		f, p, err := fieldSpec(name, body, "value")
		if err != nil {
			return nil, err
		}
		ci := p["case_insensitive"] == true
		return termQuery(f, []any{p["value"]}, boostOf(p), ci, ci), nil
	case "terms":
		var field string
		var vals []any
		for k, v := range bm {
			if k == "boost" || k == "_name" {
				continue
			}
			field = k
			l, ok := v.([]any)
			if !ok {
				return nil, qErr("[terms] query does not support [%s]", k)
			}
			vals = l
		}
		return termQuery(field, vals, boostOf(bm), false, true), nil
	case "ids":
		set := map[string]bool{}
		for _, v := range asList(bm["values"]) {
			set[scalarString(v)] = true
		}
		return qFunc(func(_ *esEnv, d *esDoc) (bool, float64) { return set[d.rec.ID], 1 }), nil
	case "exists":
		field, _ := bm["field"].(string)
		if field == "" {
			return nil, qErr("[exists] must be provided with a [field]")
		}
		return existsQuery(field), nil
	case "range":
		f, p, err := fieldSpec(name, body, "")
		if err != nil {
			return nil, err
		}
		return rangeQuery(f, p)
	case "prefix", "wildcard", "regexp":
		f, p, err := fieldSpec(name, body, "value")
		if err != nil {
			return nil, err
		}
		v := scalarString(p["value"])
		if name == "wildcard" && p["wildcard"] != nil {
			v = scalarString(p["wildcard"])
		}
		return patternQuery(name, f, v, p["case_insensitive"] == true, boostOf(p))
	case "fuzzy":
		f, p, err := fieldSpec(name, body, "value")
		if err != nil {
			return nil, err
		}
		return fuzzyQuery(f, scalarString(p["value"]), boostOf(p)), nil
	case "match", "match_phrase", "match_phrase_prefix", "match_bool_prefix":
		f, p, err := fieldSpec(name, body, "query")
		if err != nil {
			return nil, err
		}
		return matchQuery(name, []string{f}, p)
	case "multi_match":
		return multiMatch(bm)
	case "query_string":
		return queryString(bm, false)
	case "simple_query_string":
		return queryString(bm, true)
	case "constant_score":
		inner, err := compileQuery(bm["filter"])
		if err != nil {
			return nil, err
		}
		b := boostOf(bm)
		return qPruned{qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
			ok, _ := inner.match(e, d)
			return ok, b
		}), func(e *esEnv) ([]int32, bool) { return candsOf(inner, e) }}, nil
	case "function_score", "script_score":
		if name == "script_score" {
			if q, ok, err := knnScriptScore(bm); ok { // the k-NN plugin's scripts (os_knn_query.go)
				return q, err
			}
		}
		inner, err := compileQuery(bm["query"])
		if err != nil {
			return nil, err
		}
		return inner, nil
	case "dis_max":
		var qs []esQuery
		for _, x := range asList(bm["queries"]) {
			c, err := compileQuery(x)
			if err != nil {
				return nil, err
			}
			qs = append(qs, c)
		}
		tie, _ := strconv.ParseFloat(scalarString(bm["tie_breaker"]), 64)
		return qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
			hit, best, sum := false, 0.0, 0.0
			for _, q := range qs {
				if ok, s := q.match(e, d); ok {
					hit = true
					best = math.Max(best, s)
					sum += s
				}
			}
			return hit, best + tie*(sum-best)
		}), nil
	case "boosting":
		pos, err := compileQuery(bm["positive"])
		if err != nil {
			return nil, err
		}
		neg, err := compileQuery(bm["negative"])
		if err != nil {
			return nil, err
		}
		nb, _ := strconv.ParseFloat(scalarString(bm["negative_boost"]), 64)
		return qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
			ok, s := pos.match(e, d)
			if !ok {
				return false, 0
			}
			if n, _ := neg.match(e, d); n {
				s *= nb
			}
			return true, s
		}), nil
	case "nested":
		return nestedQuery(bm)
	case "script":
		// script queries filter with a Painless predicate: the known ones
		// are in the script registry; others match everything (logged).
		return scriptQuery(bm)
	case "geo_bounding_box":
		// the matcher is the filter aggregation's (os_aggs_geo.go); a
		// constant score of the boost, as OpenSearch scores it. An unmapped
		// or non-geo field fails the index's shards before the search runs
		// (os_query_check.go); here it matches nothing (ignore_unmapped)
		in, err := geoBoundingBox(bm)
		if err != nil {
			return nil, err
		}
		boost := boostOf(bm)
		return qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
			if in(aggDoc{d: d, env: e}) {
				return true, boost
			}
			return false, 0
		}), nil
	case "knn": // the k-NN plugin (os_knn_query.go)
		return compileKNN(bm)
	case "semantic", "sparse_vector", "text_expansion", "geo_distance", "geo_shape", "geo_polygon", "shape":
		return nil, esErr(400, "illegal_argument_exception", "Brief does not support [%s] queries", name)
	case "more_like_this", "percolate", "pinned", "rule", "wrapper", "intervals", "span_term", "span_near", "span_or", "span_first", "has_child", "has_parent", "parent_id", "distance_feature", "rank_feature":
		return nil, esErr(400, "illegal_argument_exception", "Brief does not support [%s] queries", name)
	}
	return nil, qErr("unknown query [%s]", name).with("line", 1).with("col", 1)
}

func compileBool(m map[string]any) (esQuery, error) {
	var must, filter, should, mustNot []esQuery
	for k, v := range m {
		var dst *[]esQuery
		switch k {
		case "must":
			dst = &must
		case "filter":
			dst = &filter
		case "should":
			dst = &should
		case "must_not":
			dst = &mustNot
		case "minimum_should_match", "boost", "_name", "adjust_pure_negative":
			continue
		default:
			return nil, qErr("[bool] query does not support [%s]", k)
		}
		for _, x := range asList(v) {
			c, err := compileQuery(x)
			if err != nil {
				return nil, err
			}
			*dst = append(*dst, c)
		}
	}
	msm := 0
	if len(should) > 0 && len(must) == 0 && len(filter) == 0 {
		msm = 1
	}
	if v, ok := m["minimum_should_match"]; ok {
		msm = minShouldMatch(scalarString(v), len(should))
	}
	b := boostOf(m)
	return qPruned{qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		score := 0.0
		fail := false
		all := e.gather || e.hl != nil // evaluate every clause
		for _, q := range must {
			ok, s := q.match(e, d)
			if !ok {
				if !all {
					return false, 0
				}
				fail = true
			}
			score += s
		}
		for _, q := range filter {
			if ok, _ := q.match(e, d); !ok {
				if !all {
					return false, 0
				}
				fail = true
			}
		}
		e.hlMute(1) // a must_not clause's terms are never highlighted
		for _, q := range mustNot {
			if ok, _ := q.match(e, d); ok {
				if !all {
					e.hlMute(-1)
					return false, 0
				}
				fail = true
			}
		}
		e.hlMute(-1)
		n := 0
		for _, q := range should {
			if ok, s := q.match(e, d); ok {
				n++
				score += s
			}
		}
		if n < msm || fail {
			return false, 0
		}
		if len(must) == 0 && len(should) == 0 {
			score = 0
		}
		return true, score * b
	}), boolCands(must, filter, should, msm)}, nil
}

// minShouldMatch interprets "2", "-1", "75%", "-25%", "3<90%".
func minShouldMatch(s string, n int) int {
	s = strings.TrimSpace(s)
	if i := strings.Index(s, "<"); i >= 0 {
		lim, _ := strconv.Atoi(s[:i])
		if n <= lim {
			return n
		}
		return minShouldMatch(s[i+1:], n)
	}
	if strings.HasSuffix(s, "%") {
		p, _ := strconv.ParseFloat(strings.TrimSuffix(s, "%"), 64)
		if p < 0 {
			return n - int(float64(n)*-p/100)
		}
		return int(float64(n) * p / 100)
	}
	v, _ := strconv.Atoi(s)
	if v < 0 {
		return max(n+v, 0)
	}
	return v
}

// termQuery: exact on keyword-like fields, analysed tokens on text,
// numeric equality on numbers and dates.
// termQuery matches exact terms. constant: score boost alone (terms, and
// case-insensitive term, are constant-score queries in ES); otherwise text
// and keyword fields score BM25, other types are constant.
func termQuery(field string, vals []any, boost float64, ci, constant bool) esQuery {
	return qPruned{termQuery1(field, vals, boost, ci, constant), termCands(field, vals, ci)}
}

func termQuery1(field string, vals []any, boost float64, ci, constant bool) esQuery {
	var (
		wantF   *esField
		wantNow int64
		wants   []any
		wantOK  []bool
	)
	return qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		f := e.field(field)
		if field == "_id" {
			for _, v := range vals {
				if scalarString(v) == d.rec.ID {
					return true, boost
				}
			}
			return false, 0
		}
		if field == "_index" {
			for _, v := range vals {
				if esGlob(scalarString(v), d.index) {
					return true, boost
				}
			}
			return false, 0
		}
		if f == nil && e.unmapped(field) {
			return false, 0
		}
		if isText(f) || isKeyword(f) {
			for _, v := range vals {
				e.hlEq(field, scalarString(v), false)
			}
		}
		if isText(f) {
			if e.gather && !constant {
				for _, v := range vals {
					e.touch(field, true, scalarString(v))
				}
			}
			var toks []string
			tokenized := false
			for _, v := range vals {
				want := scalarString(v)
				tf, dl, ok := e.termStats(d, field, want)
				if !ok {
					if !tokenized {
						toks, tokenized = e.tokens(d, field), true
					}
					tf, dl = countTok(toks, want), realLen(toks)
				}
				if tf > 0 {
					if constant {
						return true, boost
					}
					return true, boost * e.bm25(field, want, tf, dl, true)
				}
			}
			return false, 0
		}
		dv := e.docValues(d, field)
		// the query values, converted once for this mapping and now (a
		// compiled query runs on one goroutine)
		if wantF != f || wantNow != e.now || wants == nil {
			wantF, wantNow = f, e.now
			wants, wantOK = make([]any, len(vals)), make([]bool, len(vals))
			for i, v := range vals {
				wants[i], wantOK[i] = queryValue(f, v, e.now)
			}
		}
		for i := range vals {
			want, ok := wants[i], wantOK[i]
			if !ok {
				continue
			}
			if !constant {
				e.touchExact(f, field, want)
			}
			for _, x := range dv {
				if fieldEq(f, x, want, ci) {
					if !constant {
						return true, e.exactScore(f, field, want, boost)
					}
					return true, boost
				}
			}
		}
		return false, 0
	})
}

// queryValue converts a query value to the field's comparison type.
func queryValue(f *esField, v any, now int64) (any, bool) {
	if f == nil {
		return v, true
	}
	switch f.Type {
	case "date", "date_nanos":
		if s, ok := v.(string); ok {
			ms, err := dateMath(s, now, f.Format, time.UTC, false)
			return float64(ms), err == nil
		}
		ms, ok := toEpochMillis(v, f.Format)
		return float64(ms), ok
	}
	return convertValue(f, v)
}

// fieldEq is eqValue as field f compares: ip values by address, and a
// CIDR query value ("10.0.0.0/8") matches the addresses it covers.
func fieldEq(f *esField, x, want any, ci bool) bool {
	if f != nil && f.Type == "ip" {
		a, err := netip.ParseAddr(scalarString(x))
		if err != nil {
			return eqValue(x, want, ci)
		}
		w := scalarString(want)
		if strings.Contains(w, "/") {
			p, err := netip.ParsePrefix(w)
			return err == nil && p.Contains(a.Unmap())
		}
		b, err := netip.ParseAddr(w)
		return err == nil && a.Unmap() == b.Unmap()
	}
	return eqValue(x, want, ci)
}

// cmpIP orders two ip values (-2 when either does not parse).
func cmpIP(a, b string) int {
	x, err1 := netip.ParseAddr(a)
	y, err2 := netip.ParseAddr(b)
	if err1 != nil || err2 != nil {
		return -2
	}
	x, y = x.Unmap(), y.Unmap()
	if x.Is4() != y.Is4() {
		// v4 sorts before v6 (as v4-mapped v6)
		if x.Is4() {
			return -1
		}
		return 1
	}
	return x.Compare(y)
}

func eqValue(a, b any, ci bool) bool {
	switch x := a.(type) {
	case float64:
		y, ok := b.(float64)
		return ok && x == y
	case string:
		y := scalarString(b)
		if ci {
			return strings.EqualFold(x, y)
		}
		return x == y
	case bool:
		y, ok := b.(bool)
		return ok && x == y
	}
	return scalarString(a) == scalarString(b)
}

func existsQuery(field string) esQuery {
	return qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		if strings.Contains(field, "*") {
			for p := range e.fields {
				if esGlob(field, p) && len(e.docValues(d, p)) > 0 {
					return true, 1
				}
			}
			return false, 0
		}
		f := e.field(field)
		if f == nil && e.unmapped(field) {
			return false, 0
		}
		if f != nil && (f.Type == "object" || f.Type == "nested") {
			// an object exists when one of its mapped leaves has a value
			prefix := field + "."
			for p, sf := range e.fields {
				if strings.HasPrefix(p, prefix) && sf.Type != "object" && sf.Type != "nested" && len(e.docValues(d, p)) > 0 {
					return true, 1
				}
			}
			return false, 1
		}
		if f != nil && !f.Index && f.Raw["doc_values"] == false {
			return false, 0
		}
		return len(e.docValues(d, field)) > 0, 1
	})
}

func rangeQuery(field string, p map[string]any) (esQuery, error) {
	format, _ := p["format"].(string)
	tz, _ := p["time_zone"].(string)
	loc, err := esLocation(tz)
	if err != nil {
		return nil, esErr(400, "illegal_argument_exception", "%v", err)
	}
	type bound struct {
		v      any
		incl   bool
		upper  bool
		active bool
	}
	var bs []bound
	for k, v := range p {
		if v == nil {
			continue
		}
		switch k {
		case "gt":
			bs = append(bs, bound{v, false, false, true})
		case "gte", "from":
			bs = append(bs, bound{v, true, false, true})
		case "lt":
			bs = append(bs, bound{v, false, true, true})
		case "lte", "to":
			bs = append(bs, bound{v, true, true, true})
		}
	}
	if incl, ok := p["include_lower"].(bool); ok {
		for i := range bs {
			if !bs[i].upper {
				bs[i].incl = incl
			}
		}
	}
	if incl, ok := p["include_upper"].(bool); ok {
		for i := range bs {
			if bs[i].upper {
				bs[i].incl = incl
			}
		}
	}
	b := boostOf(p)
	var parseErr error
	q := qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		f := e.field(field)
		if f == nil && e.unmapped(field) {
			return false, 0
		}
		vals := e.docValues(d, field)
		if len(vals) == 0 {
			return false, 0
		}
		isDate := f != nil && (f.Type == "date" || f.Type == "date_nanos")
		num := isNumeric(f)
		for _, x := range vals {
			ok := true
			for _, bd := range bs {
				var c int
				switch {
				case isDate:
					var ms int64
					if s, isStr := bd.v.(string); isStr {
						// gt and lte round up, gte and lt round down
						roundUp := bd.upper == bd.incl
						var err error
						ms, err = dateMath(s, e.now, orDefault(format, f.Format), loc, roundUp)
						if err != nil {
							parseErr = err
							return false, 0
						}
						if roundUp {
							ms = roundUpPartialDate(s, ms, orDefault(format, f.Format), loc)
						}
					} else {
						ms, _ = toEpochMillis(bd.v, format)
					}
					c = cmpF(x.(float64), float64(ms))
				case num:
					y, err := strconv.ParseFloat(scalarString(bd.v), 64)
					if err != nil {
						return false, 0
					}
					xf, _ := x.(float64)
					c = cmpF(xf, y)
				case f != nil && f.Type == "ip":
					if c = cmpIP(scalarString(x), scalarString(bd.v)); c == -2 {
						return false, 0
					}
				default:
					c = strings.Compare(scalarString(x), scalarString(bd.v))
				}
				switch {
				case !bd.upper && (c < 0 || c == 0 && !bd.incl):
					ok = false
				case bd.upper && (c > 0 || c == 0 && !bd.incl):
					ok = false
				}
			}
			if ok {
				return true, b
			}
		}
		return false, 0
	})
	_ = parseErr
	return q, nil
}

// roundUpPartialDate rounds a date bound that rounds up (gt, lte) to the
// end of the precision it was written in, as ES's date math parser does
// when it fills the missing fields with their maxima: lte "2020-03-05" is
// 2020-03-05T23:59:59.999. ms is the bound parsed rounding down.
func roundUpPartialDate(s string, ms int64, format string, loc *time.Location) int64 {
	if strings.HasPrefix(s, "now") || strings.Contains(s, "||") {
		return ms
	}
	var unit byte
	switch format {
	case "", "strict_date_optional_time", "date_optional_time", "strict_date_optional_time_nanos", "strict_date_optional_time||epoch_millis", "date_optional_time||epoch_millis":
		m := partialISODate.FindStringSubmatch(s)
		if m == nil {
			return ms
		}
		switch {
		case m[1] == "":
			unit = 'y'
		case m[2] == "":
			unit = 'M'
		case m[3] == "":
			unit = 'd'
		case m[4] == "":
			unit = 'h'
		case m[5] == "":
			unit = 'm'
		case m[6] == "":
			unit = 's'
		default:
			return ms
		}
	case "strict_date", "date", "basic_date", "strict_year_month_day", "year_month_day":
		unit = 'd'
	default:
		// a custom pattern: round up past its smallest field
		if i := strings.Index(format, "||"); i >= 0 {
			format = format[:i]
		}
		if namedDateFormat.MatchString(format) {
			return ms
		}
		for _, u := range []struct {
			letters string
			unit    byte
		}{{"S", 0}, {"s", 's'}, {"m", 'm'}, {"Hhk", 'h'}, {"d", 'd'}, {"M", 'M'}, {"yu", 'y'}} {
			if strings.ContainsAny(format, u.letters) {
				if u.unit == 0 || strings.Contains(format, "epoch") {
					return ms
				}
				unit = u.unit
				break
			}
		}
		if unit == 0 {
			return ms
		}
	}
	t := time.UnixMilli(ms).In(loc)
	return addUnit(roundDown(t, unit), unit, 1).UnixMilli() - 1
}

// namedDateFormat matches built-in format names (other than those above).
var namedDateFormat = regexp.MustCompile(`^[a-z_]+$`)

// partialISODate splits strict_date_optional_time into the parts present:
// year, -month, -day, Thour, :minute, :second (the fraction is left over).
var partialISODate = regexp.MustCompile(`^[+-]?\d{4,}(-\d{2})?(-\d{2})?(T\d{2})?(:\d{2})?(:\d{2})?([.,]\d+)?(Z|[+-]\d{2}(:?\d{2})?)?$`)

func cmpF(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// wildcardRegexp compiles an ES wildcard pattern (* and ?).
func wildcardRegexp(p string, ci bool) (*regexp.Regexp, error) {
	var sb strings.Builder
	if ci {
		sb.WriteString("(?i)")
	}
	sb.WriteString("^")
	esc := false
	for _, r := range p {
		switch {
		case esc:
			sb.WriteString(regexp.QuoteMeta(string(r)))
			esc = false
		case r == '\\':
			esc = true
		case r == '*':
			sb.WriteString("(?s:.*)")
		case r == '?':
			sb.WriteString("(?s:.)")
		default:
			sb.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	sb.WriteString("$")
	return regexp.Compile(sb.String())
}

func patternQuery(kind, field, pat string, ci bool, boost float64) (esQuery, error) {
	var re *regexp.Regexp
	var err error
	switch kind {
	case "prefix":
		re, err = regexp.Compile(map[bool]string{true: "(?i)", false: ""}[ci] + "^" + regexp.QuoteMeta(pat))
	case "wildcard":
		re, err = wildcardRegexp(pat, ci)
	case "regexp":
		re, err = regexp.Compile(map[bool]string{true: "(?i)", false: ""}[ci] + "^(?:" + pat + ")$")
	}
	if err != nil {
		return nil, esErr(400, "illegal_argument_exception", "invalid %s [%s]: %v", kind, pat, err)
	}
	return qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		f := e.field(field)
		if f == nil && e.unmapped(field) {
			return false, 0
		}
		var cands []string
		switch {
		case field == "_id":
			cands = []string{d.rec.ID}
		case field == "_index":
			cands = []string{d.index}
		case isText(f):
			cands = noGaps(e.tokens(d, field))
		default:
			for _, v := range e.docValues(d, field) {
				cands = append(cands, scalarString(v))
			}
		}
		e.hlPred(field, re.MatchString)
		for _, c := range cands {
			if re.MatchString(c) {
				return true, boost
			}
		}
		return false, 0
	}), nil
}

func fuzzyQuery(field, val string, boost float64) esQuery {
	return qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		f := e.field(field)
		if f == nil && e.unmapped(field) {
			return false, 0
		}
		var cands []string
		if isText(f) {
			cands = noGaps(e.tokens(d, field))
		} else {
			for _, v := range e.docValues(d, field) {
				cands = append(cands, scalarString(v))
			}
		}
		maxEd := 2
		if len(val) <= 2 {
			maxEd = 0
		} else if len(val) <= 5 {
			maxEd = 1
		}
		e.hlPred(field, func(t string) bool { return editDistance(t, strings.ToLower(val)) <= maxEd })
		for _, c := range cands {
			if editDistance(c, strings.ToLower(val)) <= maxEd {
				return true, boost
			}
		}
		return false, 0
	})
}

func editDistance(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	cur := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			c := 1
			if ra[i-1] == rb[j-1] {
				c = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+c)
		}
		prev, cur = cur, prev
	}
	return prev[len(rb)]
}

// matchQuery covers match, match_phrase, match_phrase_prefix and
// match_bool_prefix over one or more fields (best field wins).
func matchQuery(kind string, fields []string, p map[string]any) (esQuery, error) {
	text := scalarString(p["query"])
	if p["query"] == nil {
		return nil, qErr("[%s] requires query value", kind)
	}
	op := strings.ToLower(scalarString(p["operator"]))
	msm, hasMSM := p["minimum_should_match"]
	b := boostOf(p)
	slop, _ := strconv.Atoi(scalarString(p["slop"]))
	zeroAll := scalarString(p["zero_terms_query"]) == "all"
	lenient := p["lenient"] == true
	tie, _ := strconv.ParseFloat(scalarString(p["tie_breaker"]), 64)
	// the query's terms, by each field's search analyzer: the same for
	// every document (only read)
	var qcache sync.Map // *esAnalyzer -> [2][]string{terms, phrase terms}
	qterms := func(f *esField) ([]string, []string) {
		a := f.searchAnalyzer()
		if v, ok := qcache.Load(a); ok {
			t := v.([2][]string)
			return t[0], t[1]
		}
		t := [2][]string{a.queryTerms(text), a.phraseTerms(text)}
		qcache.Store(a, t)
		return t[0], t[1]
	}
	// perPath is the query on one field a pattern names, compiled once
	// (not for every document)
	var perPathQ sync.Map // path -> esQuery
	perPath := func(path string) esQuery {
		if q, ok := perPathQ.Load(path); ok {
			return q.(esQuery)
		}
		p2 := map[string]any{}
		for k, v := range p {
			p2[k] = v
		}
		q, _ := matchQuery(kind, []string{path}, p2)
		perPathQ.Store(path, q)
		return q
	}
	one := func(field string) qFunc {
		fboost := 1.0
		if i := strings.Index(field, "^"); i > 0 {
			fboost, _ = strconv.ParseFloat(field[i+1:], 64)
			field = field[:i]
		}
		return func(e *esEnv, d *esDoc) (bool, float64) {
			f := e.field(field)
			if strings.Contains(field, "*") {
				best, sum, hit := 0.0, 0.0, false
				for path, pf := range e.fields {
					if esGlob(field, path) && globbable(pf) {
						q := perPath(path)
						if ok, s := q.match(e, d); ok {
							hit = true
							best = math.Max(best, s)
							sum += s
						}
					}
				}
				return hit, (best + tie*(sum-best)) * fboost
			}
			if !isText(f) {
				// non-text fields: the whole query is one term
				if f == nil {
					return false, 0
				}
				want, ok := queryValue(f, text, e.now)
				if !ok {
					_ = lenient
					return false, 0
				}
				e.hlEq(field, scalarString(want), kind == "match_phrase_prefix" || kind == "match_bool_prefix")
				if kind == "match_phrase_prefix" || kind == "match_bool_prefix" {
					for _, x := range e.docValues(d, field) {
						if strings.HasPrefix(scalarString(x), text) {
							return true, b * fboost
						}
					}
					return false, 0
				}
				e.touchExact(f, field, want)
				for _, x := range e.docValues(d, field) {
					if fieldEq(f, x, want, false) {
						return true, e.exactScore(f, field, want, b*fboost)
					}
				}
				return false, 0
			}
			qt, qp := qterms(f)
			if len(qt) == 0 {
				return zeroAll, 0
			}
			if kind == "match_phrase" || kind == "match_phrase_prefix" {
				e.hlText(field, kind, qp, slop)
			} else {
				e.hlText(field, kind, qt, slop)
			}
			// the doc's tokens, made only if bleve cannot say (phrases,
			// prefixes, a doc the view does not hold as stored)
			var toks []string
			dl := -1
			tokens := func() []string {
				if dl < 0 {
					toks = e.tokens(d, field)
					dl = realLen(toks)
				}
				return toks
			}
			if e.gather {
				e.touch(field, true, qt...)
				if kind == "match_phrase_prefix" {
					e.touch(field, true, e.prefixTerms(field, qt[len(qt)-1])...)
				}
			}
			switch kind {
			case "match_phrase", "match_phrase_prefix":
				prefix := kind == "match_phrase_prefix"
				if !prefix && dl < 0 {
					// the phrase's words' positions, from the index
					if pt, pdl, ok := e.phraseToks(d, field, qp); ok {
						toks, dl = pt, pdl
					}
				}
				freq := phraseFreq(tokens(), qp, slop, prefix)
				if freq == 0 {
					return false, 0
				}
				if len(qt) == 1 && !prefix {
					return true, b * fboost * e.bm25(field, qt[0], countTok(toks, qt[0]), dl, true)
				}
				// a phrase scores the sum of its terms' idf (a prefix
				// position: of its expansions) times tf(phrase freq)
				idf := 0.0
				for i, t := range qt {
					if prefix && i == len(qt)-1 {
						for _, x := range e.prefixTerms(field, t) {
							idf += e.idf(field, x, true)
						}
						continue
					}
					idf += e.idf(field, t, true)
				}
				return true, b * fboost * idf * e.tfNorm(field, freq, dl, true)
			}
			n, s := 0, 0.0
			for i, t := range qt {
				prefix := kind == "match_bool_prefix" && i == len(qt)-1
				tf, tdl, ok := 0, 0, false
				if !prefix {
					tf, tdl, ok = e.termStats(d, field, t)
				}
				if !ok {
					tokens()
					tdl = dl
					tf = 0
					for _, x := range toks {
						if x == t || prefix && strings.HasPrefix(x, t) {
							tf++
						}
					}
				}
				if tf > 0 {
					n++
					s += e.bm25(field, t, tf, tdl, true)
				}
			}
			need := 1
			if op == "and" {
				need = len(qt)
			}
			if hasMSM {
				need = max(minShouldMatch(scalarString(msm), len(qt)), 1)
			}
			if n < need {
				return false, 0
			}
			return true, s * b * fboost
		}
	}
	if len(fields) == 1 {
		if c := matchCands(kind, fields[0], p); c != nil {
			return qPruned{one(fields[0]), c}, nil
		}
		return one(fields[0]), nil
	}
	qs := make([]qFunc, len(fields))
	for i, f := range fields {
		qs[i] = one(f)
	}
	multi := qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		hit, best, sum := false, 0.0, 0.0
		for _, q := range qs {
			if ok, s := q(e, d); ok {
				hit = true
				best = math.Max(best, s)
				sum += s
			}
		}
		return hit, best + tie*(sum-best)
	})
	// a doc matches if one of the fields does: the union of the fields'
	// candidates, when every field has some
	var cands []func(e *esEnv) ([]int32, bool)
	for _, f := range fields {
		c := matchCands(kind, f, p)
		if c == nil {
			return multi, nil
		}
		cands = append(cands, c)
	}
	return qPruned{multi, func(e *esEnv) ([]int32, bool) {
		var ls [][]int32
		for _, c := range cands {
			l, ok := c(e)
			if !ok {
				return nil, false
			}
			ls = append(ls, l)
		}
		return union32(ls...), true
	}}, nil
}

// globbable reports whether a field pattern ("*", "dashboard.*") in a
// multi-field query expands to f: the searchable leaf types, not fields
// inside nested objects (those live in separate Lucene documents). Values
// a type cannot parse match nothing (the expansion is lenient).
func globbable(f *esField) bool {
	if f == nil || f.Nested != "" || !f.Index {
		return false
	}
	switch f.Type {
	case "text", "match_only_text", "search_as_you_type", "keyword", "constant_keyword", "wildcard", "boolean", "ip", "date", "date_nanos",
		"long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float", "unsigned_long":
		return true
	}
	return false
}

func countTok(toks []string, t string) int {
	n := 0
	for _, x := range toks {
		if x == t {
			n++
		}
	}
	return n
}

func isKeyword(f *esField) bool {
	return f != nil && (f.Type == "keyword" || f.Type == "constant_keyword")
}

// phraseFreq is Lucene's phrase frequency of qt in toks: each match counts
// 1/(1+distance), distance being the extra positions used within slop (0
// for an exact match). Gaps between values end a phrase.
func phraseFreq(toks, qt []string, slop int, prefix bool) float64 {
	eq := func(x, t string, last bool) bool {
		if t == esStopGap { // a stop word's place: any token there
			return true
		}
		if prefix && last {
			return strings.HasPrefix(x, t)
		}
		return x == t
	}
	freq := 0.0
	for i := range toks {
		if !eq(toks[i], qt[0], len(qt) == 1) {
			continue
		}
		pos, used, ok := i, 0, true
		for j := 1; j < len(qt) && ok; j++ {
			found := false
			for k := pos + 1; k < len(toks) && k-pos-1+used <= slop; k++ {
				if toks[k] == "\x00" {
					break
				}
				if eq(toks[k], qt[j], j == len(qt)-1) {
					used += k - pos - 1
					pos, found = k, true
					break
				}
			}
			ok = found
		}
		if ok {
			freq += 1 / float64(1+used)
		}
	}
	return freq
}

func multiMatch(m map[string]any) (esQuery, error) {
	var fields []string
	for _, f := range asList(m["fields"]) {
		if s, ok := f.(string); ok {
			fields = append(fields, s)
		}
	}
	if len(fields) == 0 {
		fields = []string{"*"}
	}
	kind := "match"
	switch scalarString(m["type"]) {
	case "phrase":
		kind = "match_phrase"
	case "phrase_prefix":
		kind = "match_phrase_prefix"
	case "bool_prefix":
		kind = "match_bool_prefix"
	}
	p := map[string]any{}
	for k, v := range m {
		p[k] = v
	}
	if scalarString(m["type"]) == "most_fields" || scalarString(m["type"]) == "cross_fields" {
		p["tie_breaker"] = 1.0
	}
	return matchQuery(kind, fields, p)
}

func nestedQuery(m map[string]any) (esQuery, error) {
	path, _ := m["path"].(string)
	inner, err := compileQuery(m["query"])
	if err != nil {
		return nil, err
	}
	mode := "avg" // OpenSearch's default
	if sm, ok := m["score_mode"].(string); ok {
		mode = sm
	}
	switch mode {
	case "avg", "max", "min", "sum", "none":
	default:
		return nil, esErr(400, "illegal_argument_exception", "[nested] query does not support [score_mode] value [%s]", mode)
	}
	ih, err := innerHitsSpec(m["inner_hits"], path)
	if err != nil {
		return nil, err
	}
	return qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		// evaluate the inner query on each nested object alone, with field
		// paths still absolute; the parent's score combines its matching
		// children's by score_mode
		n, sum, best, least := 0, 0.0, 0.0, 0.0
		var kids []esInnerHit
		for off, obj := range fieldValues(d.src, path) {
			om, ok := obj.(map[string]any)
			if !ok {
				continue
			}
			sub := map[string]any{}
			setPath(sub, path, om)
			nd := &esDoc{index: d.index, rec: d.rec, src: sub, ord: d.ord}
			ok, sc := inner.match(e, nd)
			if !ok {
				continue
			}
			if ih != nil {
				kids = append(kids, esInnerHit{offset: off, score: sc, obj: om})
			}
			if n == 0 || sc > best {
				best = sc
			}
			if n == 0 || sc < least {
				least = sc
			}
			sum += sc
			n++
		}
		if n == 0 {
			return false, 0
		}
		if ih != nil {
			if d.inner == nil {
				d.inner = map[string]*esInner{}
			}
			d.inner[ih.name] = &esInner{spec: ih, hits: kids}
		}
		switch mode {
		case "max":
			return true, best
		case "min":
			return true, least
		case "sum":
			return true, sum
		case "none":
			return true, 0
		}
		return true, sum / float64(n)
	}), nil
}

func setPath(m map[string]any, path string, v any) {
	parts := strings.Split(path, ".")
	for _, p := range parts[:len(parts)-1] {
		sub, ok := m[p].(map[string]any)
		if !ok {
			sub = map[string]any{}
			m[p] = sub
		}
		m = sub
	}
	m[parts[len(parts)-1]] = v
}

// ---------------- query_string ----------------

// queryString parses the Lucene query syntax subset Kibana's KQL-free
// paths and users send: terms, "phrases", field:value, field:(a OR b),
// wildcards, ranges [a TO b], AND/OR/NOT/+/-, parentheses, _exists_.
func queryString(m map[string]any, simple bool) (esQuery, error) {
	text := scalarString(m["query"])
	var fields []string
	for _, f := range asList(m["fields"]) {
		if s, ok := f.(string); ok {
			fields = append(fields, s)
		}
	}
	if df, ok := m["default_field"].(string); ok && len(fields) == 0 {
		fields = []string{df}
	}
	if len(fields) == 0 {
		fields = []string{"*"}
	}
	defOp := strings.ToUpper(scalarString(m["default_operator"]))
	p := &qsParser{aliases: queryAliases(m), toks: qsLex(text), fields: fields, and: defOp == "AND", simple: simple, analyzeWildcard: m["analyze_wildcard"] == true}
	q, err := p.parseOr()
	if err != nil {
		if simple {
			return qNone, nil
		}
		return nil, esErr(400, "query_shard_exception", "Failed to parse query [%s]", text).with("caused_by", map[string]any{"type": "parse_exception", "reason": err.Error()})
	}
	if q == nil {
		return qNone, nil
	}
	return q, nil
}

type qsTok struct {
	kind string // word, phrase, op, lparen, rparen, colon, range
	text string
}

func qsLex(s string) []qsTok {
	var out []qsTok
	rs := []rune(s)
	for i := 0; i < len(rs); {
		r := rs[i]
		switch {
		case unicode.IsSpace(r):
			i++
		case r == '(':
			out = append(out, qsTok{"lparen", "("})
			i++
		case r == ')':
			out = append(out, qsTok{"rparen", ")"})
			i++
		case r == '"':
			j := i + 1
			for j < len(rs) && rs[j] != '"' {
				if rs[j] == '\\' {
					j++
				}
				j++
			}
			out = append(out, qsTok{"phrase", string(rs[i+1 : min(j, len(rs))])})
			i = j + 1
		case r == '[' || r == '{':
			j := i
			for j < len(rs) && rs[j] != ']' && rs[j] != '}' {
				j++
			}
			out = append(out, qsTok{"range", string(rs[i:min(j+1, len(rs))])})
			i = j + 1
		case (r == '+' || r == '-' || r == '!') && (i == 0 || unicode.IsSpace(rs[i-1]) || rs[i-1] == '('):
			out = append(out, qsTok{"op", string(r)})
			i++
		case r == '&' && i+1 < len(rs) && rs[i+1] == '&':
			out = append(out, qsTok{"op", "AND"})
			i += 2
		case r == '|' && i+1 < len(rs) && rs[i+1] == '|':
			out = append(out, qsTok{"op", "OR"})
			i += 2
		default:
			j := i
			var w []rune
			for j < len(rs) && !unicode.IsSpace(rs[j]) && rs[j] != '(' && rs[j] != ')' && rs[j] != '"' {
				if rs[j] == '\\' && j+1 < len(rs) {
					w = append(w, rs[j+1])
					j += 2
					continue
				}
				if rs[j] == ':' {
					break
				}
				w = append(w, rs[j])
				j++
			}
			word := string(w)
			if j < len(rs) && rs[j] == ':' {
				out = append(out, qsTok{"field", word})
				j++
			} else if word == "AND" || word == "OR" || word == "NOT" {
				out = append(out, qsTok{"op", word})
			} else if word != "" {
				out = append(out, qsTok{"word", word})
			}
			if j == i {
				j++
			}
			i = j
		}
	}
	return out
}

type qsParser struct {
	aliases         map[string]string // field aliases, field:value resolved by them
	toks            []qsTok
	pos             int
	fields          []string
	and             bool
	simple          bool
	analyzeWildcard bool
}

func (p *qsParser) peek() *qsTok {
	if p.pos < len(p.toks) {
		return &p.toks[p.pos]
	}
	return nil
}

func (p *qsParser) parseOr() (esQuery, error) {
	type clause struct {
		q        esQuery
		must     bool
		mustNot  bool
		explicit bool
	}
	var cls []clause
	nextAnd := false
	for {
		t := p.peek()
		if t == nil || t.kind == "rparen" {
			break
		}
		if t.kind == "op" && (t.text == "AND" || t.text == "OR") {
			if t.text == "AND" {
				nextAnd = true
				if len(cls) > 0 && !cls[len(cls)-1].mustNot {
					cls[len(cls)-1].must = true
				}
			}
			p.pos++
			continue
		}
		c := clause{}
		if t.kind == "op" {
			switch t.text {
			case "+":
				c.must = true
			case "-", "!", "NOT":
				c.mustNot = true
			}
			p.pos++
		}
		q, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		if q == nil {
			continue
		}
		c.q = q
		if p.simple && c.mustNot {
			// simple_query_string: "-x" is (match_all minus x), a clause
			// like any other, scoring 1 (so with OR it matches every doc
			// without x, as in ES)
			inner := q
			c.q = qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
				ok, _ := inner.match(e, d)
				return !ok, 1
			})
			c.mustNot = false
		}
		if nextAnd || p.and {
			if !c.mustNot {
				c.must = true
			}
		}
		nextAnd = false
		cls = append(cls, c)
	}
	if len(cls) == 0 {
		return nil, nil
	}
	if len(cls) == 1 && !cls[0].mustNot {
		return cls[0].q, nil
	}
	// bleve narrows it as a bool query: the must clauses intersect and,
	// with none, one of the should clauses must match
	var must, should []esQuery
	for _, c := range cls {
		switch {
		case c.mustNot:
		case c.must:
			must = append(must, c.q)
		default:
			should = append(should, c.q)
		}
	}
	msm := 0
	if len(must) == 0 {
		msm = 1
	}
	return qPruned{qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		score, shouldN, shouldMatched, hasMust := 0.0, 0, 0, false
		for _, c := range cls {
			ok, s := c.q.match(e, d)
			switch {
			case c.mustNot:
				if ok {
					return false, 0
				}
			case c.must:
				hasMust = true
				if !ok {
					return false, 0
				}
				score += s
			default:
				shouldN++
				if ok {
					shouldMatched++
					score += s
				}
			}
		}
		if !hasMust && shouldN > 0 && shouldMatched == 0 {
			return false, 0
		}
		return true, score
	}), boolCands(must, nil, should, msm)}, nil
}

func (p *qsParser) parseUnary() (esQuery, error) {
	t := p.peek()
	if t == nil {
		return nil, nil
	}
	fields := p.fields
	if t.kind == "field" {
		fields = []string{aliasName(t.text, p.aliases)}
		p.pos++
		t = p.peek()
		if t == nil {
			return nil, fmt.Errorf("missing value after field [%s]", fields[0])
		}
	}
	switch t.kind {
	case "lparen":
		p.pos++
		saved := p.fields
		p.fields = fields
		q, err := p.parseOr()
		p.fields = saved
		if err != nil {
			return nil, err
		}
		if t := p.peek(); t == nil || t.kind != "rparen" {
			return nil, fmt.Errorf("missing )")
		}
		p.pos++
		return q, nil
	case "phrase":
		p.pos++
		return matchQuery("match_phrase", fields, map[string]any{"query": t.text})
	case "range":
		p.pos++
		return qsRange(fields[0], t.text)
	case "word":
		p.pos++
		return p.word(fields, t.text)
	}
	p.pos++
	return nil, nil
}

func (p *qsParser) word(fields []string, w string) (esQuery, error) {
	if len(fields) == 1 && fields[0] == "_exists_" {
		return existsQuery(w), nil
	}
	if w == "*" {
		if len(fields) == 1 && fields[0] != "*" {
			return existsQuery(fields[0]), nil
		}
		return qAll, nil
	}
	if strings.HasPrefix(w, ">") || strings.HasPrefix(w, "<") {
		op := "gt"
		v := w[1:]
		if strings.HasPrefix(v, "=") {
			v = v[1:]
			op += "e"
		}
		if w[0] == '<' {
			op = strings.Replace(op, "gt", "lt", 1)
		}
		return rangeQuery(fields[0], map[string]any{op: v})
	}
	if p.simple {
		// simple_query_string: only a trailing * is an operator (prefix);
		// a term over several fields scores the sum of the fields
		// (most_fields; prefixes a dis_max with tie_breaker 1)
		if strings.HasSuffix(w, "*") {
			return qsWildcard(fields, strings.ReplaceAll(strings.TrimRight(w, "*"), "?", `\?`)+"*", true)
		}
		return matchQuery("match", fields, map[string]any{"query": w, "lenient": true, "tie_breaker": 1.0})
	}
	if strings.ContainsAny(w, "*?") {
		return qsWildcard(fields, w, false)
	}
	if strings.HasSuffix(w, "~") || strings.Contains(w, "~") {
		w = w[:strings.Index(w, "~")]
	}
	return matchQuery("match", fields, map[string]any{"query": w, "lenient": true})
}

// qsWildcard is a query_string wildcard term on fields (names, patterns,
// name^boost): text fields match their tokens with the pattern lowercased
// (the analyzer normalizes multi-term queries), keyword fields their
// values as written (lowercased only under a normalizer). Each matching
// field scores its boost; sum adds the fields (simple_query_string's
// dis_max with tie_breaker 1), otherwise the best one counts.
func qsWildcard(fields []string, w string, sum bool) (esQuery, error) {
	raw, err := wildcardRegexp(w, false)
	if err != nil {
		return nil, esErr(400, "illegal_argument_exception", "invalid wildcard [%s]: %v", w, err)
	}
	lower, _ := wildcardRegexp(strings.ToLower(w), false)
	rawPre, lowerPre := wildcardPrefix(w), wildcardPrefix(strings.ToLower(w))
	// dict: the documents of the view holding a term of path the
	// pattern matches, from the field's term dictionary (false: unknown)
	dict := func(e *esEnv, path string, f *esField) ([]int32, bool) {
		switch {
		case path == "_id" || path == "_index" || strings.HasPrefix(path, "_"):
			return nil, false
		case f == nil:
			return nil, true
		case isText(f):
			if fx := e.ix.field(e, path, true); fx != nil {
				return fx.matching(lowerPre, lower)
			}
		case f.Type == "keyword" && f.Normalizer == "":
			if fx := e.ix.field(e, path, false); fx != nil {
				return fx.matching(rawPre, raw)
			}
		case isKeyword(f) || f.Type == "wildcard":
		default:
			return nil, true // one matches no other type
		}
		return nil, false
	}
	one := func(e *esEnv, d *esDoc, path string, f *esField) bool {
		if d.num > 0 && (isText(f) || isKeyword(f)) {
			if l, ok := dict(e, path, f); ok {
				if isText(f) {
					e.hlPred(path, lower.MatchString)
				} else {
					e.hlPred(path, raw.MatchString)
				}
				return has32(l, d.num-1)
			}
		}
		switch {
		case path == "_id" || path == "_index":
			ok, _ := patternQuery("wildcard", path, w, false, 1)
			hit, _ := ok.match(e, d)
			return hit
		case f == nil:
		case isText(f):
			e.hlPred(path, lower.MatchString)
			for _, t := range noGaps(e.tokens(d, path)) {
				if lower.MatchString(t) {
					return true
				}
			}
		case isKeyword(f) || f.Type == "wildcard":
			re := raw
			if f.Normalizer != "" {
				re = lower
			}
			e.hlPred(path, re.MatchString)
			for _, v := range e.docValues(d, path) {
				if re.MatchString(scalarString(v)) {
					return true
				}
			}
		}
		return false
	}
	type fieldBoost struct {
		name  string
		boost float64
	}
	var fbs []fieldBoost
	for _, f := range fields {
		fb := fieldBoost{f, 1}
		if i := strings.Index(f, "^"); i > 0 {
			fb.name = f[:i]
			fb.boost, _ = strconv.ParseFloat(f[i+1:], 64)
		}
		fbs = append(fbs, fb)
	}
	return qPruned{qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		hit, best, total := false, 0.0, 0.0
		add := func(b float64) {
			hit = true
			best = math.Max(best, b)
			total += b
		}
		for _, fb := range fbs {
			if !strings.Contains(fb.name, "*") {
				if one(e, d, fb.name, e.field(fb.name)) {
					add(fb.boost)
				}
				continue
			}
			for path, f := range e.fields {
				if esGlob(fb.name, path) && globbable(f) && one(e, d, path, f) {
					add(fb.boost)
				}
			}
		}
		if sum {
			return hit, total
		}
		return hit, best
	}), func(e *esEnv) ([]int32, bool) {
		// a document matches if a field does: the union of the fields'
		var ls [][]int32
		add := func(path string, f *esField) bool {
			if e.rt[path] != nil || e.runtime[path] != nil {
				return false
			}
			l, ok := dict(e, path, f)
			ls = append(ls, l)
			return ok
		}
		for _, fb := range fbs {
			if !strings.Contains(fb.name, "*") {
				if !add(fb.name, e.field(fb.name)) {
					return nil, false
				}
				continue
			}
			for path, f := range e.fields {
				if esGlob(fb.name, path) && globbable(f) && !add(path, f) {
					return nil, false
				}
			}
		}
		return union32(ls...), true
	}}, nil
}

// wildcardPrefix is the literal start of a wildcard pattern: what every
// term it matches begins with.
func wildcardPrefix(w string) string {
	if i := strings.IndexAny(w, `*?\`); i >= 0 {
		return w[:i]
	}
	return w
}

func anyOf(qs []esQuery) esQuery {
	if len(qs) == 1 {
		return qs[0]
	}
	return qFunc(func(e *esEnv, d *esDoc) (bool, float64) {
		for _, q := range qs {
			if ok, s := q.match(e, d); ok {
				return true, s
			}
		}
		return false, 0
	})
}

func qsRange(field, r string) (esQuery, error) {
	inclLo, inclHi := r[0] == '[', r[len(r)-1] == ']'
	body := strings.TrimSpace(r[1 : len(r)-1])
	parts := strings.SplitN(body, " TO ", 2)
	if len(parts) != 2 {
		return nil, fmt.Errorf("bad range %s", r)
	}
	p := map[string]any{}
	lo, hi := strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
	if lo != "*" {
		p[map[bool]string{true: "gte", false: "gt"}[inclLo]] = lo
	}
	if hi != "*" {
		p[map[bool]string{true: "lte", false: "lt"}[inclHi]] = hi
	}
	return rangeQuery(field, p)
}

// ---------------- sorting ----------------

// esSortKey is one sort criterion.
type esSortKey struct {
	field        string // _score, _doc, _shard_doc, _script, or a field
	desc         bool
	missingFirst bool
	missingVal   any
	mode         string
	unmappedType string
	script       any
	scriptType   string
	nestedPath   string
	format       string
}

// parseSort normalizes the sort DSL.
func parseSort(v any) ([]esSortKey, error) {
	var out []esSortKey
	add := func(field string, spec any) error {
		k := esSortKey{field: field}
		if field == "_score" {
			k.desc = true
		}
		switch x := spec.(type) {
		case string:
			k.desc = x == "desc"
		case map[string]any:
			if o, ok := x["order"].(string); ok {
				k.desc = o == "desc"
			}
			if m, ok := x["missing"]; ok {
				switch m {
				case "_first":
					k.missingFirst = true
				case "_last":
				default:
					k.missingVal = m
				}
			}
			k.mode, _ = x["mode"].(string)
			k.unmappedType, _ = x["unmapped_type"].(string)
			k.format, _ = x["format"].(string)
			if n, ok := x["nested"].(map[string]any); ok {
				k.nestedPath, _ = n["path"].(string)
			}
			if field == "_script" {
				k.script = x["script"]
				k.scriptType, _ = x["type"].(string)
			}
		case nil:
		default:
			return qErr("malformed sort for [%s]", field)
		}
		out = append(out, k)
		return nil
	}
	for _, e := range asList(v) {
		switch x := e.(type) {
		case string:
			order := ""
			f := x
			if i := strings.Index(x, ":"); i > 0 {
				f, order = x[:i], x[i+1:]
			}
			var spec any
			if order != "" {
				spec = order
			}
			if err := add(f, spec); err != nil {
				return nil, err
			}
		case map[string]any:
			for _, f := range sortedKeys(x) {
				if err := add(f, x[f]); err != nil {
					return nil, err
				}
			}
		case nil:
		default:
			return nil, qErr("malformed sort")
		}
	}
	return out, nil
}

// sortValues computes a doc's sort values (JSON-able: float64, string,
// nil).
func (e *esEnv) sortValues(keys []esSortKey, d *esDoc, score float64, shardIx int) []any {
	out := make([]any, len(keys))
	for i, k := range keys {
		switch k.field {
		case "_score":
			out[i] = score
		case "_doc":
			out[i] = float64(e.luceneDocID(d))
		case "_shard_doc":
			out[i] = float64(int64(shardIx)<<32 | int64(d.ord))
		case "_id":
			out[i] = d.rec.ID
		case "_index":
			out[i] = d.index
		case "_seq_no":
			out[i] = float64(d.rec.Seq)
		case "_script":
			out[i] = e.scriptSortValue(k, d)
		default:
			vals := e.docValues(d, k.field)
			if len(vals) == 0 {
				out[i] = k.missingVal
				continue
			}
			out[i] = pickMode(vals, k)
		}
	}
	return out
}

func pickMode(vals []any, k esSortKey) any {
	if len(vals) == 1 {
		return normSortVal(vals[0])
	}
	if k.mode == "sum" || k.mode == "avg" || k.mode == "median" {
		s := 0.0
		var fs []float64
		for _, v := range vals {
			f, _ := v.(float64)
			s += f
			fs = append(fs, f)
		}
		switch k.mode {
		case "sum":
			return s
		case "avg":
			return s / float64(len(vals))
		default:
			sort.Float64s(fs)
			return fs[len(fs)/2]
		}
	}
	best := normSortVal(vals[0])
	useMax := k.desc
	if k.mode == "max" {
		useMax = true
	} else if k.mode == "min" {
		useMax = false
	}
	for _, v := range vals[1:] {
		nv := normSortVal(v)
		c := cmpSortVal(nv, best)
		if useMax && c > 0 || !useMax && c < 0 {
			best = nv
		}
	}
	return best
}

func normSortVal(v any) any {
	switch x := v.(type) {
	case float64, string, nil:
		return x
	case bool:
		if x {
			return 1.0
		}
		return 0.0
	case json.Number:
		f, _ := x.Float64()
		return f
	}
	return scalarString(v)
}

func cmpSortVal(a, b any) int {
	switch x := a.(type) {
	case float64:
		if y, ok := b.(float64); ok {
			return cmpF(x, y)
		}
		if y, ok := b.(json.Number); ok {
			f, _ := y.Float64()
			return cmpF(x, f)
		}
		return -1
	case string:
		if y, ok := b.(string); ok {
			return strings.Compare(x, y)
		}
		return 1
	}
	return 0
}

// lessHit orders two sort-value tuples under keys (missing values last,
// or first when asked).
func lessSort(keys []esSortKey, a, b []any) int {
	for i, k := range keys {
		if i >= len(a) || i >= len(b) {
			break
		}
		x, y := a[i], b[i]
		if x == nil || y == nil {
			if x == nil && y == nil {
				continue
			}
			first := k.missingFirst
			if x == nil {
				if first {
					return -1
				}
				return 1
			}
			if first {
				return 1
			}
			return -1
		}
		c := cmpSortVal(x, y)
		if k.desc {
			c = -c
		}
		if c != 0 {
			return c
		}
	}
	return 0
}

// ---------------- inner_hits ----------------

// esInnerSpec is a nested query's inner_hits.
type esInnerSpec struct {
	name     string
	path     string
	from     int
	size     int
	source   *sourceFilter
	noSource bool
}

type esInnerHit struct {
	offset int
	score  float64
	obj    map[string]any
}

// esInner is what one doc's nested query matched, for its inner_hits.
type esInner struct {
	spec *esInnerSpec
	hits []esInnerHit
}

func innerHitsSpec(v any, path string) (*esInnerSpec, error) {
	if v == nil {
		return nil, nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, qErr("[inner_hits] must be an object")
	}
	sp := &esInnerSpec{name: path, path: path, size: 3}
	for k, x := range m {
		switch k {
		case "name":
			sp.name = scalarString(x)
		case "from":
			n, _ := strconv.Atoi(scalarString(x))
			sp.from = n
		case "size":
			n, _ := strconv.Atoi(scalarString(x))
			sp.size = n
		case "_source":
			if b, ok := x.(bool); ok {
				sp.noSource = !b
				continue
			}
			sp.source = sourceFilterOf(nil, x)
		}
	}
	return sp, nil
}

// render is the inner_hits entry: the window of matched objects by
// score, then offset, with the count and best score of all of them.
func (in *esInner) render(index, id string) map[string]any {
	hs := append([]esInnerHit(nil), in.hits...)
	sort.SliceStable(hs, func(i, j int) bool {
		if hs[i].score != hs[j].score {
			return hs[i].score > hs[j].score
		}
		return hs[i].offset < hs[j].offset
	})
	var maxScore any
	for _, h := range hs {
		if maxScore == nil || h.score > maxScore.(float64) {
			maxScore = h.score
		}
	}
	sp := in.spec
	from := min(sp.from, len(hs))
	end := min(from+max(sp.size, 0), len(hs))
	out := []any{}
	for _, h := range hs[from:end] {
		o := map[string]any{"_index": index, "_id": id, "_score": h.score,
			"_nested": map[string]any{"field": sp.path, "offset": h.offset}}
		if !sp.noSource {
			var src any = h.obj
			if sp.source != nil {
				wrapped := map[string]any{}
				setPath(wrapped, sp.path, h.obj)
				b, _ := json.Marshal(wrapped)
				if f, ok := sp.source.applyMap(b); ok {
					src = map[string]any{}
					if l := fieldValues(f, sp.path); len(l) > 0 {
						src = l[0]
					}
				}
			}
			o["_source"] = src
		}
		out = append(out, o)
	}
	return map[string]any{"hits": map[string]any{"total": map[string]any{"value": len(hs), "relation": "eq"},
		"max_score": maxScore, "hits": out}}
}

// innerHitsJSON is the inner_hits object of a hit, or nil.
func innerHitsJSON(d *esDoc) []byte {
	if len(d.inner) == 0 {
		return nil
	}
	m := map[string]any{}
	for name, in := range d.inner {
		m[name] = in.render(d.index, d.rec.ID)
	}
	b, _ := json.Marshal(m)
	return b
}

// luceneDocID is d's _doc: its position in the shard, counting, as
// Lucene's block join does, each nested object as a document indexed
// just before its parent.
func (e *esEnv) luceneDocID(d *esDoc) int {
	paths := map[string]bool{}
	for _, f := range e.fields {
		if f.Nested != "" {
			paths[f.Nested] = true
		}
	}
	if len(paths) == 0 || e.stats == nil || d.ord >= len(e.stats.allDocs()) {
		return d.ord
	}
	if e.docIDs == nil {
		ids := make([]int, len(e.stats.docs))
		next := 0
		for i, x := range e.stats.docs {
			n := 0
			for p := range paths {
				for _, v := range fieldValues(x.src, p) {
					if _, ok := v.(map[string]any); ok {
						n++
					}
				}
			}
			next += n
			ids[i] = next
			next++
		}
		e.docIDs = ids
	}
	if e.stats.docs[d.ord].rec != d.rec {
		return d.ord // not the shard's corpus (a filtered list)
	}
	return e.docIDs[d.ord]
}
