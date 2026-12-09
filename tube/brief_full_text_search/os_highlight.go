package brief

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
)

// Search highlighting in the OpenSearch and Elasticsearch dialects
// (OPENSEARCH_DASH_SPEC §4.1): the "highlight" request object, answered
// as OpenSearch's default (unified) highlighter does. Each hit's query
// is evaluated again with a recorder (esEnv.hl) that notes what each
// leaf query looks for in which field: terms, prefixes, patterns and
// phrases, as Lucene's highlighter extracts them from the query (every
// clause of a bool but must_not). The field's text is then tokenized
// with offsets, the matching tokens become spans, and highlight.go cuts,
// scores and formats the passages.

// hlField is one entry of "fields": a name or pattern and its options.
type hlField struct {
	name string
	opts map[string]any
}

type hlSpec struct {
	global map[string]any
	fields []hlField
}

// hlMatcher is one thing a leaf query looks for in a field.
type hlMatcher struct {
	field  string
	term   string // a term (an exact value on keyword fields)
	prefix bool   // term is a prefix
	pred   func(string) bool
	phrase []string // a phrase of analyzed terms
	slop   int
	pfx    bool // the phrase's last term is a prefix
}

type hlRecorder struct {
	ms   []hlMatcher
	mute int // inside must_not
}

func (e *esEnv) hlMute(d int) {
	if e.hl != nil {
		e.hl.mute += d
	}
}

func (e *esEnv) hlAdd(m hlMatcher) {
	if e.hl != nil && e.hl.mute == 0 {
		e.hl.ms = append(e.hl.ms, m)
	}
}

func (e *esEnv) hlEq(field, term string, prefix bool) {
	if e.hl != nil {
		e.hlAdd(hlMatcher{field: field, term: term, prefix: prefix})
	}
}

func (e *esEnv) hlPred(field string, p func(string) bool) {
	if e.hl != nil {
		e.hlAdd(hlMatcher{field: field, pred: p})
	}
}

// hlText records a match-family query's analyzed terms.
func (e *esEnv) hlText(field, kind string, qt []string, slop int) {
	if e.hl == nil {
		return
	}
	switch {
	case (kind == "match_phrase" || kind == "match_phrase_prefix") && len(qt) > 1:
		e.hlAdd(hlMatcher{field: field, phrase: qt, slop: slop, pfx: kind == "match_phrase_prefix"})
	default:
		for i, t := range qt {
			last := i == len(qt)-1
			e.hlEq(field, t, last && (kind == "match_bool_prefix" || kind == "match_phrase_prefix"))
		}
	}
}

var hlKeys = map[string]bool{
	"pre_tags": true, "post_tags": true, "fragment_size": true, "number_of_fragments": true, "encoder": true,
	"order": true, "require_field_match": true, "no_match_size": true, "highlight_query": true, "type": true,
	"boundary_scanner": true, "boundary_chars": true, "boundary_max_scan": true, "fragmenter": true,
	"phrase_limit": true, "tags_schema": true, "max_analyzed_offset": true, "force_source": true,
	"boundary_scanner_locale": true, "fragment_offset": true, "matched_fields": true, "options": true,
}

// parseHighlight validates the highlight object as OpenSearch's
// HighlightBuilder parser does.
func parseHighlight(q *esReq, v any) (*hlSpec, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, esErr(400, "x_content_parse_exception", "%s [highlight] highlight doesn't support values of type: VALUE_STRING", hlPos(q, "highlight"))
	}
	s := &hlSpec{global: map[string]any{}}
	for k, x := range m {
		switch {
		case k == "fields":
			switch f := x.(type) {
			case map[string]any:
				names := make([]string, 0, len(f))
				for n := range f {
					names = append(names, n)
				}
				// JSON object order is lost: keep a stable order (the
				// response is an object, so order does not show)
				sort.Strings(names)
				for _, n := range names {
					o, _ := f[n].(map[string]any)
					s.fields = append(s.fields, hlField{n, o})
				}
			case []any:
				for _, it := range f {
					o, _ := it.(map[string]any)
					if len(o) != 1 {
						return nil, esErr(400, "x_content_parse_exception", "%s [highlight] failed to parse field [fields]", hlPos(q, "highlight", "fields"))
					}
					for n, fo := range o {
						om, _ := fo.(map[string]any)
						s.fields = append(s.fields, hlField{n, om})
					}
				}
			}
		case hlKeys[k]:
			s.global[k] = x
		default:
			return nil, esErr(400, "x_content_parse_exception", "%s [highlight] unknown field [%s]", hlPos(q, "highlight", k), k)
		}
	}
	for _, f := range s.fields {
		for k := range f.opts {
			if !hlKeys[k] {
				return nil, esErr(400, "x_content_parse_exception", "%s [highlight_field] unknown field [%s]", hlPos(q, "highlight", "fields", f.name, k), k)
			}
		}
	}
	return s, nil
}

// hlPos is the "[line:col]" Jackson gives for the key at path in the
// request body ("[1:1]" when it cannot be found).
func hlPos(q *esReq, path ...string) string {
	if q != nil {
		if l, c, ok := jsonKeyPos(q.body, path); ok {
			return fmt.Sprintf("[%d:%d]", l, c)
		}
	}
	return "[1:1]"
}

// jsonKeyPos finds the key at path (object keys from the root) in raw
// JSON and returns its 1-based line and column (the key's opening quote).
func jsonKeyPos(raw []byte, path []string) (int, int, bool) {
	d := json.NewDecoder(bytes.NewReader(raw))
	type frame struct {
		obj    bool
		wantKy bool
		key    string
	}
	var st []frame
	for {
		before := d.InputOffset()
		t, err := d.Token()
		if err == io.EOF || err != nil {
			return 0, 0, false
		}
		top := len(st) - 1
		if top >= 0 && st[top].obj && st[top].wantKy {
			if k, ok := t.(string); ok {
				st[top].key, st[top].wantKy = k, false
				if len(st) == len(path) {
					match := true
					for i := range st {
						if st[i].key != path[i] {
							match = false
							break
						}
					}
					if match {
						off := int(before)
						for off < len(raw) && raw[off] != '"' {
							off++
						}
						line, col := 1, 1
						for _, ch := range raw[:off] {
							if ch == '\n' {
								line, col = line+1, 1
							} else {
								col++
							}
						}
						return line, col, true
					}
				}
				continue
			}
		}
		switch t {
		case json.Delim('{'):
			st = append(st, frame{obj: true, wantKy: true})
			continue
		case json.Delim('['):
			st = append(st, frame{})
			continue
		case json.Delim('}'), json.Delim(']'):
			st = st[:len(st)-1]
		}
		// a value ended: the enclosing object wants its next key
		if top := len(st) - 1; top >= 0 && st[top].obj {
			st[top].wantKy = true
		}
	}
}

// hlOptsFor merges a field's options over the global ones.
func (s *hlSpec) opt(f hlField, k string) (any, bool) {
	if v, ok := f.opts[k]; ok {
		return v, true
	}
	v, ok := s.global[k]
	return v, ok
}

func hlInt(v any, def int) int {
	if v == nil {
		return def
	}
	n, err := strconv.Atoi(scalarString(v))
	if err != nil {
		if f, err := strconv.ParseFloat(scalarString(v), 64); err == nil {
			return int(f)
		}
		return def
	}
	return n
}

func hlFirst(v any, def string) string {
	if l, ok := v.([]any); ok && len(l) > 0 {
		return scalarString(l[0])
	}
	if s, ok := v.(string); ok {
		return s
	}
	return def
}

// highlightHit returns the highlight object of one hit, or nil.
func (s *hlSpec) highlightHit(env *esEnv, query any, d *esDoc) map[string]any {
	record := func(qv any) []hlMatcher {
		q, err := compileQuery(qv)
		if err != nil {
			return nil
		}
		saved := env.hl
		env.hl = &hlRecorder{}
		q.match(env, d)
		ms := env.hl.ms
		env.hl = saved
		return ms
	}
	var mainMs []hlMatcher
	mainDone := false
	out := map[string]any{}
	done := map[string]bool{}
	for _, f := range s.fields {
		var paths []string
		if strings.Contains(f.name, "*") {
			for p, ef := range env.fields {
				if esGlob(f.name, p) && (isText(ef) || isKeyword(ef)) && ef.Nested == "" {
					paths = append(paths, p)
				}
			}
			sort.Strings(paths)
		} else if ef := env.field(f.name); ef != nil && (isText(ef) || isKeyword(ef)) {
			paths = []string{f.name}
		}
		var ms []hlMatcher
		if hq, ok := s.opt(f, "highlight_query"); ok {
			ms = record(hq)
		} else {
			if !mainDone {
				mainMs, mainDone = record(query), true
			}
			ms = mainMs
		}
		requireField := true
		if v, ok := s.opt(f, "require_field_match"); ok {
			requireField = v != false
		}
		o := hlOpts{Pre: "<em>", Post: "</em>", FragmentSize: 100, Fragments: 5}
		if v, ok := s.opt(f, "tags_schema"); ok && v == "styled" {
			o.Pre = `<em class="hlt">`
		}
		if v, ok := s.opt(f, "pre_tags"); ok {
			o.Pre = hlFirst(v, o.Pre)
		}
		if v, ok := s.opt(f, "post_tags"); ok {
			o.Post = hlFirst(v, o.Post)
		}
		if v, ok := s.opt(f, "fragment_size"); ok {
			o.FragmentSize = hlInt(v, 100)
		}
		if v, ok := s.opt(f, "number_of_fragments"); ok {
			o.Fragments = hlInt(v, 5)
		}
		if v, ok := s.opt(f, "no_match_size"); ok {
			o.NoMatchSize = hlInt(v, 0)
		}
		if v, _ := s.opt(f, "order"); v == "score" {
			o.ScoreOrder = true
		}
		if v, _ := s.opt(f, "encoder"); v == "html" {
			o.HTML = true
		}
		if v, _ := s.opt(f, "boundary_scanner"); v == "word" {
			o.WordBoundary = true
		} else if v == "sentence" && o.FragmentSize <= 0 {
			o.PlainSentence = true
		}
		for _, p := range paths {
			if done[p] {
				continue
			}
			ef := env.field(p)
			o.Whole = isKeyword(ef)
			if frags := hlField1(env, d, p, ef, ms, requireField, o); len(frags) > 0 {
				done[p] = true
				l := make([]any, len(frags))
				for i, x := range frags {
					l[i] = x
				}
				out[p] = l
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// hlField1 highlights one field of one hit.
func hlField1(env *esEnv, d *esDoc, path string, ef *esField, ms []hlMatcher, requireField bool, o hlOpts) []string {
	vals := env.docValues(d, path)
	if len(vals) == 0 {
		return nil
	}
	var content []rune
	var spans []hlSpan
	var use []hlMatcher
	for _, m := range ms {
		if !requireField || m.field == path {
			use = append(use, m)
		}
	}
	for i, v := range vals {
		if i > 0 {
			content = append(content, hlSep)
		}
		base := len(content)
		rs := []rune(scalarString(v))
		content = append(content, rs...)
		if len(use) == 0 {
			continue
		}
		if !isText(ef) {
			val := string(rs)
			for _, m := range use {
				if m.phrase == nil && (m.pred != nil && m.pred(val) || m.pred == nil && (m.term == val || m.prefix && strings.HasPrefix(val, m.term))) {
					spans = append(spans, hlSpan{base, base + len(rs), val})
					break
				}
			}
			continue
		}
		toks := ef.indexAnalyzer().spans(rs)
		hit := make([]bool, len(toks))
		for _, m := range use {
			if m.phrase != nil {
				hlPhraseMark(toks, m, hit)
				continue
			}
			for k, t := range toks {
				if t.Term == esStopGap {
					continue
				}
				if m.pred != nil && m.pred(t.Term) || m.pred == nil && (t.Term == m.term || m.prefix && strings.HasPrefix(t.Term, m.term)) {
					hit[k] = true
				}
			}
		}
		for k, t := range toks {
			if hit[k] {
				spans = append(spans, hlSpan{base + t.Start, base + t.End, t.Term})
			}
		}
	}
	return hlFragments(content, spans, o)
}

// hlPhraseMark marks the tokens of every occurrence of the phrase (within
// slop, the last term a prefix for match_phrase_prefix).
func hlPhraseMark(toks []hlTok, m hlMatcher, hit []bool) {
	qt := m.phrase
	eq := func(x, t string, last bool) bool {
		if t == esStopGap { // a stop word's place: any token there
			return true
		}
		if m.pfx && last {
			return strings.HasPrefix(x, t)
		}
		return x == t
	}
	for i := range toks {
		if !eq(toks[i].Term, qt[0], len(qt) == 1) {
			continue
		}
		pos, used, ok := i, 0, true
		got := []int{i}
		for j := 1; j < len(qt) && ok; j++ {
			found := false
			for k := pos + 1; k < len(toks) && k-pos-1+used <= m.slop; k++ {
				if eq(toks[k].Term, qt[j], j == len(qt)-1) {
					used += k - pos - 1
					pos, found = k, true
					got = append(got, k)
					break
				}
			}
			ok = found
		}
		if ok {
			for _, k := range got {
				hit[k] = true
			}
		}
	}
}
