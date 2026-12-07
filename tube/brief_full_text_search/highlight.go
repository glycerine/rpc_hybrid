package brief

import (
	"encoding/json"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The passage engine of Lucene's UnifiedHighlighter as OpenSearch 3.x
// configures it, shared by the OpenSearch API (os_highlight.go) and the
// native API (httpapi.go). A field's values are joined with U+2029 (a
// paragraph separator, so a hard sentence break) into one content
// string; the caller supplies the matched spans; hlFragments cuts the
// passages (OpenSearch's BoundedBreakIteratorScanner over Java's
// sentence and word break iterators), scores them (Lucene's
// PassageScorer), keeps the best number_of_fragments and formats them
// (OpenSearch's CustomPassageFormatter). Offsets are rune indexes into
// the content (Java counts UTF-16 units; they differ only outside the
// BMP).

const hlSep = ' '

// hlSpan is one highlighted occurrence: content[Start:End] matched term.
type hlSpan struct {
	Start, End int
	Term       string
}

// hlOpts are a field's highlight options after defaults.
type hlOpts struct {
	Pre, Post     string
	FragmentSize  int  // fragment_size; bounded sentences up to this many chars
	Fragments     int  // number_of_fragments; 0 = one fragment per matching value
	ScoreOrder    bool // order: score
	HTML          bool // encoder: html
	NoMatchSize   int
	Whole         bool // non-tokenized field (keyword): each value is a passage
	WordBoundary  bool // boundary_scanner: word
	PlainSentence bool // boundary_scanner: sentence with fragment_size 0
}

type hlPassage struct {
	start, end int
	score      float32
	matches    []hlSpan
	freqs      []int // occurrences in the content of each match's term
}

// hlFragments returns the formatted fragments of content for the spans.
func hlFragments(content []rune, spans []hlSpan, o hlOpts) []string {
	sort.SliceStable(spans, func(i, j int) bool { return spans[i].Start < spans[j].Start })
	var ps []*hlPassage
	if len(spans) > 0 {
		ps = hlPassages(content, spans, o)
	}
	if len(ps) == 0 {
		ps = hlNoMatch(content, o)
	}
	if o.ScoreOrder {
		sort.SliceStable(ps, func(i, j int) bool { return ps[i].score > ps[j].score })
	}
	var out []string
	for _, p := range ps {
		s := hlFormat(content, p, o)
		if strings.TrimSpace(s) != "" {
			out = append(out, s)
		}
	}
	return out
}

// hlPassages is Lucene's FieldHighlighter.highlightOffsetsEnums.
func hlPassages(content []rune, spans []hlSpan, o hlOpts) []*hlPassage {
	n := len(content)
	freq := map[string]int{}
	for _, s := range spans {
		freq[s.Term]++
	}
	var bi hlBreaker
	maxPassages := o.Fragments
	switch {
	case o.Fragments == 0 || o.Whole:
		bi = &hlSepBreaker{c: content}
		if o.Fragments == 0 {
			maxPassages = math.MaxInt32 - 1
		}
	case o.WordBoundary:
		bi = hlRuleBreaker(hlWordBounds(content), n)
	case o.FragmentSize > 0 && !o.PlainSentence:
		bi = &hlBounded{main: hlRuleBreaker(hlSentenceBounds(content), n), inner: hlRuleBreaker(hlWordBounds(content), n),
			maxLen: o.FragmentSize, lastPreceding: -1}
	default:
		bi = hlRuleBreaker(hlSentenceBounds(content), n)
	}
	var queue []*hlPassage               // the best maxPassages, as Lucene's priority queue keeps them
	less := func(a, b *hlPassage) bool { // Lucene's queue order: lowest score, then earliest start, first
		if a.score != b.score {
			return a.score < b.score
		}
		return a.start < b.start
	}
	add := func(p *hlPassage) {
		if p == nil || p.start < 0 {
			return
		}
		p.score = hlScore(p, n)
		if len(queue) == maxPassages {
			low := queue[0]
			for _, q := range queue[1:] {
				if less(q, low) {
					low = q
				}
			}
			if p.score < low.score {
				return // can't compete
			}
		}
		queue = append(queue, p)
		if len(queue) > maxPassages { // the lowest leaves
			k := 0
			for i, q := range queue {
				if less(q, queue[k]) {
					k = i
				}
			}
			queue = append(queue[:k], queue[k+1:]...)
		}
	}
	cur := &hlPassage{start: -1, end: -1}
	lastEnd := 0
	for _, s := range spans {
		if s.Start < n && s.End > n {
			continue
		}
		if s.Start >= cur.end {
			if cur.start >= 0 {
				add(cur)
			}
			cur = &hlPassage{start: -1, end: -1}
			if s.Start >= n {
				break
			}
			cur.start = max(bi.preceding(s.Start+1), lastEnd)
			lastEnd = bi.following(s.Start)
			if lastEnd < 0 {
				lastEnd = n
			}
			cur.end = min(lastEnd, n)
		}
		cur.matches = append(cur.matches, s)
		cur.freqs = append(cur.freqs, freq[s.Term])
	}
	if cur.start >= 0 {
		add(cur)
	}
	sort.SliceStable(queue, func(i, j int) bool { return queue[i].start < queue[j].start })
	return queue
}

// hlScore is Lucene's PassageScorer (k1 1.2, b 0.75, pivot 87), in float32.
func hlScore(p *hlPassage, contentLength int) float32 {
	const k1, b, pivot = float32(1.2), float32(0.75), float32(87)
	inPassage := map[string]int{}
	var order []string
	inDoc := map[string]int{}
	for i, m := range p.matches {
		if _, ok := inPassage[m.Term]; !ok {
			order = append(order, m.Term)
			inDoc[m.Term] = p.freqs[i]
		}
		inPassage[m.Term]++
	}
	plen := p.end - p.start
	var score float32
	for _, t := range order {
		f := float32(inPassage[t])
		norm := k1 * ((1 - b) + b*(float32(plen)/pivot))
		tf := f / (f + norm)
		numDocs := 1 + float32(contentLength)/pivot
		w := (k1 + 1) * float32(math.Log(1+(float64(numDocs)+0.5)/(float64(inDoc[t])+0.5)))
		score += tf * w
	}
	return score * (1 + 1/float32(math.Log(float64(pivot)+float64(p.start))))
}

// hlNoMatch is OpenSearch's no_match_size passage: the first value cut
// at the word boundary after no_match_size chars.
func hlNoMatch(content []rune, o hlOpts) []*hlPassage {
	if o.NoMatchSize <= 0 {
		return nil
	}
	n := len(content)
	pos := 0
	for pos < n && content[pos] == hlSep {
		pos++
	}
	if pos >= n {
		return nil
	}
	end := n
	for i := pos; i < n; i++ {
		if content[i] == hlSep {
			end = i
			break
		}
	}
	if o.NoMatchSize+pos < end {
		end = hlRuleBreaker(hlWordBounds(content), n).following(o.NoMatchSize + pos)
		if end < 0 {
			end = n
		}
	}
	return []*hlPassage{{start: pos, end: end, score: float32(math.NaN())}}
}

// hlFormat is OpenSearch's CustomPassageFormatter.
func hlFormat(content []rune, p *hlPassage, o hlOpts) string {
	var sb strings.Builder
	app := func(from, to int) {
		if to <= from {
			return
		}
		s := string(content[from:to])
		if o.HTML {
			s = hlHTMLEncode(s)
		}
		sb.WriteString(s)
	}
	pos := p.start
	for i := 0; i < len(p.matches); i++ {
		start, end := p.matches[i].Start, p.matches[i].End
		// overlapping matches merge into one tag
		for i+1 < len(p.matches) && p.matches[i+1].Start < end {
			i++
			end = max(end, p.matches[i].End)
		}
		start = max(start, pos)
		end = min(end, p.end)
		if end <= start {
			continue
		}
		app(pos, start)
		sb.WriteString(o.Pre)
		app(start, end)
		sb.WriteString(o.Post)
		pos = end
	}
	app(pos, max(pos, p.end))
	s := sb.String()
	if strings.HasSuffix(s, string(hlSep)) {
		s = strings.TrimSuffix(s, string(hlSep))
	} else if strings.HasSuffix(s, "\x00") {
		s = strings.TrimSuffix(s, "\x00")
	}
	return javaTrim(s)
}

// javaTrim is String.trim: strips chars <= U+0020 at both ends.
func javaTrim(s string) string {
	return strings.TrimFunc(s, func(r rune) bool { return r <= ' ' })
}

// hlHTMLEncode is Lucene's SimpleHTMLEncoder.
func hlHTMLEncode(s string) string {
	var sb strings.Builder
	for _, r := range s {
		switch {
		case r == '"':
			sb.WriteString("&quot;")
		case r == '&':
			sb.WriteString("&amp;")
		case r == '<':
			sb.WriteString("&lt;")
		case r == '>':
			sb.WriteString("&gt;")
		case r == '\'':
			sb.WriteString("&#x27;")
		case r == '/':
			sb.WriteString("&#x2F;")
		case r < 128:
			sb.WriteRune(r)
		default:
			if r > 0xFFFF { // Java encodes each UTF-16 unit
				r1, r2 := utf16Pair(r)
				sb.WriteString("&#" + strconv.Itoa(int(r1)) + ";&#" + strconv.Itoa(int(r2)) + ";")
			} else {
				sb.WriteString("&#" + strconv.Itoa(int(r)) + ";")
			}
		}
	}
	return sb.String()
}

func utf16Pair(r rune) (rune, rune) {
	r -= 0x10000
	return 0xD800 + (r>>10)&0x3FF, 0xDC00 + r&0x3FF
}

// hlBreaker is the part of java.text.BreakIterator the highlighter uses:
// preceding(i) is the last boundary < i, following(i) the first > i; -1
// is DONE.
type hlBreaker interface {
	preceding(int) int
	following(int) int
}

type hlRules struct{ b []int } // sorted boundaries, 0 and len included

func hlRuleBreaker(b []int, n int) *hlRules {
	if len(b) == 0 || b[0] != 0 {
		b = append([]int{0}, b...)
	}
	if b[len(b)-1] != n {
		b = append(b, n)
	}
	return &hlRules{b}
}

func (r *hlRules) preceding(i int) int {
	k := sort.SearchInts(r.b, i) - 1
	if k < 0 {
		return -1
	}
	return r.b[k]
}

func (r *hlRules) following(i int) int {
	k := sort.SearchInts(r.b, i+1)
	if k >= len(r.b) {
		return -1
	}
	return r.b[k]
}

// hlSepBreaker is OpenSearch's CustomSeparatorBreakIterator on U+2029:
// each value is a passage.
type hlSepBreaker struct{ c []rune }

func (s *hlSepBreaker) preceding(i int) int {
	for j := i - 1; j > 0; j-- {
		if s.c[j-1] == hlSep {
			return j
		}
	}
	if i > 0 {
		return 0
	}
	return -1
}

func (s *hlSepBreaker) following(i int) int {
	for j := i; j < len(s.c); j++ {
		if s.c[j] == hlSep && j+1 > i {
			return j + 1
		}
	}
	if i < len(s.c) {
		return len(s.c)
	}
	return -1
}

// hlBounded is OpenSearch's BoundedBreakIteratorScanner: sentences,
// merged while they fit in maxLen; a sentence longer than maxLen is cut
// at word boundaries around the match.
type hlBounded struct {
	main, inner                                  hlBreaker
	maxLen                                       int
	windowStart, windowEnd, innerStart, innerEnd int
	lastPreceding                                int
}

func (s *hlBounded) preceding(offset int) int {
	if offset > s.windowStart && offset < s.windowEnd {
		s.innerStart = s.innerEnd
		s.innerEnd = s.windowEnd
	} else {
		s.windowStart = s.main.preceding(offset)
		s.innerStart = s.windowStart
		s.windowEnd = s.main.following(offset - 1)
		s.innerEnd = s.windowEnd
		for s.innerEnd-s.innerStart < s.maxLen {
			ne := s.main.following(s.innerEnd)
			if ne < 0 || ne-s.innerStart > s.maxLen {
				break
			}
			s.windowEnd, s.innerEnd = ne, ne
		}
	}
	if s.innerEnd-s.innerStart > s.maxLen {
		if offset-s.maxLen > s.innerStart {
			s.innerStart = max(s.innerStart, s.inner.preceding(offset-s.maxLen))
		}
		remaining := max(0, s.maxLen-(offset-s.innerStart))
		if offset+remaining < s.windowEnd {
			s.innerEnd = min(s.windowEnd, s.inner.following(offset+remaining))
		}
	}
	s.lastPreceding = offset - 1
	return s.innerStart
}

func (s *hlBounded) following(offset int) int {
	if offset == s.lastPreceding && s.innerEnd != -1 {
		return s.innerEnd
	}
	s.innerEnd = s.main.following(offset)
	return s.innerEnd
}

// hlSentenceBounds approximates the JDK's sentence break rules: a break
// after a line or paragraph separator; after '!' or '?' (and closing
// punctuation and spaces); after '.' followed by closing punctuation,
// at least one space and something other than a lowercase letter.
func hlSentenceBounds(c []rune) []int {
	n := len(c)
	b := []int{0}
	closing := func(r rune) bool { return strings.ContainsRune("\"')]}»’”", r) }
	space := func(r rune) bool { return r == ' ' || r == '\t' || r == ' ' || r == '\f' || r == '\v' }
	for i := 0; i < n; i++ {
		r := c[i]
		switch {
		case r == hlSep || r == ' ' || r == '\n' || r == '\u0085':
			b = append(b, i+1)
		case r == '\r':
			if i+1 < n && c[i+1] == '\n' {
				i++
			}
			b = append(b, i+1)
		case r == '!' || r == '?' || r == '.':
			j := i
			term := r != '.'
			for j+1 < n && strings.ContainsRune(".!?", c[j+1]) {
				j++
				if c[j] != '.' {
					term = true
				}
			}
			for j+1 < n && closing(c[j+1]) {
				j++
			}
			k := j
			for k+1 < n && space(c[k+1]) {
				k++
			}
			end := k + 1
			switch {
			case end >= n:
				// the text's end is a boundary anyway
			case c[end] == hlSep || c[end] == '\n' || c[end] == '\r' || c[end] == ' ':
				// the separator breaks after itself
			case term:
				b = append(b, end)
			case k > j && !unicode.IsLower(c[end]):
				b = append(b, end)
			}
			i = k
		}
	}
	if b[len(b)-1] != n {
		b = append(b, n)
	}
	return b
}

// hlWordBounds approximates the JDK's word break rules: words (letters,
// digits, joined by the standard tokenizer's mid characters) and runs of
// spaces are one segment each, any other character a segment of its own.
func hlWordBounds(c []rune) []int {
	n := len(c)
	b := []int{0}
	toks := analyzeSpans(c)
	k := 0
	space := func(r rune) bool { return unicode.IsSpace(r) && r != hlSep }
	for i := 0; i < n; {
		j := i + 1
		switch {
		case k < len(toks) && toks[k].Start == i:
			j = toks[k].End
			k++
		case space(c[i]):
			for j < n && space(c[j]) {
				j++
			}
		}
		b = append(b, j)
		i = j
	}
	return b
}

// hlTok is a token of analyzeSpans: the lowercased term and its rune span.
type hlTok struct {
	Term       string
	Start, End int
}

// analyzeSpans is analyze with offsets: the same tokens, each with its
// [Start, End) rune span in c.
func analyzeSpans(rs []rune) []hlTok {
	var out []hlTok
	var cur []rune
	start := 0
	flush := func(end int) {
		if len(cur) > 0 {
			out = append(out, hlTok{string(cur), start, end})
			cur = cur[:0]
		}
	}
	letter := func(r rune) bool { return unicode.IsLetter(r) && !ideographic(r) }
	for i, r := range rs {
		switch {
		case ideographic(r):
			flush(i)
			out = append(out, hlTok{string(r), i, i + 1})
		case unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.Is(unicode.Mn, r) && len(cur) > 0 || r == '_':
			if len(cur) == 0 {
				start = i
			}
			cur = append(cur, unicode.ToLower(r))
		case len(cur) > 0 && i+1 < len(rs):
			prev, next := cur[len(cur)-1], rs[i+1]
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
				cur = append(cur, r)
			} else {
				flush(i)
			}
		default:
			flush(i)
		}
	}
	flush(len(rs))
	return out
}

// nativeHighlight fills each hit's Fragments from its _source and the
// term locations bleve returned: <mark> tags, sentences up to 100 chars,
// at most 5 fragments, as the OpenSearch API cuts them. fields limits
// the highlighted fields (all matched fields when empty).
func nativeHighlight(res *SearchResponse, fields []string) {
	for i := range res.Hits {
		h := &res.Hits[i]
		if len(h.Locations) == 0 || len(h.Source) == 0 {
			continue
		}
		var src map[string]any
		if json.Unmarshal(h.Source, &src) != nil {
			continue
		}
		for field, terms := range h.Locations {
			if len(fields) > 0 && !slices.Contains(fields, field) {
				continue
			}
			var vals []string
			for _, v := range fieldValues(src, field) {
				if s, ok := v.(string); ok {
					vals = append(vals, s)
				} else {
					vals = append(vals, "")
				}
			}
			if len(vals) == 0 {
				continue
			}
			// content: the values joined by U+2029; byte offsets of each
			// value become rune offsets of the content
			var content []rune
			bases := make([]int, len(vals))
			for k, v := range vals {
				if k > 0 {
					content = append(content, hlSep)
				}
				bases[k] = len(content)
				content = append(content, []rune(v)...)
			}
			var spans []hlSpan
			for term, locs := range terms {
				for _, l := range locs {
					k := 0
					if len(l.ArrayPositions) > 0 {
						k = int(l.ArrayPositions[0])
					}
					if k >= len(vals) || int(l.End) > len(vals[k]) || l.Start >= l.End {
						continue
					}
					v := vals[k]
					s := bases[k] + utf8.RuneCountInString(v[:l.Start])
					e := bases[k] + utf8.RuneCountInString(v[:l.End])
					spans = append(spans, hlSpan{s, e, term})
				}
			}
			sort.Slice(spans, func(a, b int) bool {
				if spans[a].Start != spans[b].Start {
					return spans[a].Start < spans[b].Start
				}
				return spans[a].End < spans[b].End
			})
			frags := hlFragments(content, spans, hlOpts{Pre: "<mark>", Post: "</mark>", FragmentSize: 100, Fragments: 5})
			if len(frags) > 0 {
				if h.Fragments == nil {
					h.Fragments = map[string][]string{}
				}
				h.Fragments[field] = frags
			}
		}
	}
}
