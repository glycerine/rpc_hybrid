package brief

import (
	"math"
	"net/netip"
	"regexp"
	"sort"
	"strings"
	"unicode/utf16"
)

// Bucket aggregations OpenSearch-Dashboards sends that es_aggs.go's
// Kibana set lacked or approximated: significant_terms with OpenSearch's
// JLH scores, ip_range, the geo_bounding_box filter of the coordinate map,
// and the Lucene regexp syntax of terms include/exclude (value
// suggestions, OPENSEARCH_DASH_SPEC §4.4).

// significantTerms scores the terms of docs (the foreground) against
// every doc of the search's targets (the background), as OpenSearch's
// significant_terms does with its default JLH heuristic.
func (c *aggCtx) significantTerms(body, sub map[string]any, docs []aggDoc) (map[string]any, error) {
	field, _ := body["field"].(string)
	fn, _, err := c.valuesFn(body)
	if err != nil {
		return nil, err
	}
	f := fieldOf(docs, field)
	size := 10
	if v, ok := numVal(body["size"]); ok {
		size = int(v)
	}
	minCount := 3
	if v, ok := numVal(body["min_doc_count"]); ok {
		minCount = int(v)
	}
	heuristic, err := significanceHeuristicOf(body)
	if err != nil {
		return nil, err
	}
	inc, exc := termFilter(body["include"]), termFilter(body["exclude"])
	bg, err := c.background(body)
	if err != nil {
		return nil, err
	}
	bgCount := map[string]int{}
	for _, d := range bg {
		seen := map[string]bool{}
		for _, v := range fn(d) {
			k := scalarString(v)
			if !seen[k] {
				seen[k] = true
				bgCount[k]++
			}
		}
	}
	groups := map[string]*bucketAcc{}
	for _, d := range docs {
		seen := map[string]bool{}
		for _, v := range fn(d) {
			k := scalarString(v)
			if seen[k] || inc != nil && !inc(k) || exc != nil && exc(k) {
				continue
			}
			seen[k] = true
			g := groups[k]
			if g == nil {
				g = &bucketAcc{key: v}
				groups[k] = g
			}
			g.docs = append(g.docs, d)
		}
	}
	subsetSize, supersetSize := int64(len(docs)), int64(len(bg))
	var cands []sigBucket
	for _, k := range sortedKeys(groups) {
		g := groups[k]
		s, err := heuristic(int64(len(g.docs)), subsetSize, int64(bgCount[k]), supersetSize)
		if err != nil {
			return nil, err
		}
		cands = append(cands, sigBucket{k, g, s})
	}
	shardSize := 2 * int(float64(size)*1.5+10)
	if v, ok := numVal(body["shard_size"]); ok && v > 0 {
		shardSize = int(v)
	}
	bs := significantOrder(cands, size, shardSize, minCount)
	buckets := []any{}
	for _, b := range bs {
		bm := map[string]any{"doc_count": len(b.g.docs), "score": b.score, "bg_count": bgCount[b.k]}
		keyOut(f, b.g.key, bm)
		bm, err := c.withSub(bm, sub, b.g.docs)
		if err != nil {
			return nil, err
		}
		buckets = append(buckets, bm)
	}
	if buckets, err = c.parentPipelines(sub, buckets); err != nil {
		return nil, err
	}
	return map[string]any{"doc_count": len(docs), "bg_count": len(bg), "buckets": buckets}, nil
}

// background is every doc of the search's targets, or those matching
// background_filter.
func (c *aggCtx) background(body map[string]any) ([]aggDoc, error) {
	if c.allDocs == nil {
		if c.all == nil {
			c.allDocs = []aggDoc{}
		} else {
			all, err := c.all()
			if err != nil {
				return nil, err
			}
			c.allDocs = all
		}
	}
	bf, ok := body["background_filter"].(map[string]any)
	if !ok {
		return c.allDocs, nil
	}
	match, err := c.aggFilter(bf)
	if err != nil {
		return nil, err
	}
	var out []aggDoc
	for _, d := range c.allDocs {
		if match(d) {
			out = append(out, d)
		}
	}
	return out, nil
}

// aggFilter compiles a filter agg's query; geo_bounding_box, which the
// query DSL lacks, is evaluated here (the coordinate map's collar filter).
func (c *aggCtx) aggFilter(q map[string]any) (func(aggDoc) bool, error) {
	if gb, ok := q["geo_bounding_box"].(map[string]any); ok && len(q) == 1 {
		return geoBoundingBox(gb)
	}
	cq, err := compileQuery(any(q))
	if err != nil {
		return nil, err
	}
	return func(d aggDoc) bool {
		ok, _ := cq.match(d.env, d.d)
		return ok
	}, nil
}

// ---------------- ip_range ----------------

func parseIP(s string) (netip.Addr, bool) {
	a, err := netip.ParseAddr(strings.TrimSpace(s))
	if err != nil {
		return netip.Addr{}, false
	}
	return a, true
}

// ipSortKey orders ip keys the way OpenSearch does: by their 16-byte
// (IPv4-mapped) encoding.
func ipSortKey(s string) any {
	a, ok := parseIP(s)
	if !ok {
		return s
	}
	b := a.As16()
	return string(b[:])
}

func ipString(b [16]byte) string {
	a := netip.AddrFrom16(b)
	if a.Is4In6() {
		a = a.Unmap()
	}
	return a.String()
}

func (c *aggCtx) ipRange(body, sub map[string]any, docs []aggDoc) (map[string]any, error) {
	fn, _, err := c.valuesFn(body)
	if err != nil {
		return nil, err
	}
	type rng struct {
		key      string
		from, to *[16]byte
	}
	var rs []rng
	bad := func(v any) error {
		return esErr(400, "illegal_argument_exception", "'%s' is not an IP string literal.", scalarString(v))
	}
	for _, r := range asList(body["ranges"]) {
		rm, _ := r.(map[string]any)
		var x rng
		if m, ok := rm["mask"].(string); ok {
			p, err := netip.ParsePrefix(m)
			if err != nil {
				return nil, esErr(400, "illegal_argument_exception", "Expected [ip/prefix] but was [%s]", m)
			}
			p = p.Masked()
			lo := p.Addr()
			bits := p.Bits()
			if lo.Is4() {
				bits += 96
			}
			from := lo.As16()
			x.from = &from
			// to: the first address after the network (none past the top)
			if hostBits := 128 - bits; hostBits < 128 {
				to := from
				ix := 15 - hostBits/8
				sum := int(to[ix]) + 1<<(hostBits%8)
				to[ix] = byte(sum)
				carry := sum > 255
				for j := ix - 1; j >= 0 && carry; j-- {
					sum = int(to[j]) + 1
					to[j] = byte(sum)
					carry = sum > 255
				}
				if !carry {
					x.to = &to
				}
			}
			x.key = m
		} else {
			if v, ok := rm["from"]; ok && v != nil {
				a, ok := parseIP(scalarString(v))
				if !ok {
					return nil, bad(v)
				}
				b := a.As16()
				x.from = &b
			}
			if v, ok := rm["to"]; ok && v != nil {
				a, ok := parseIP(scalarString(v))
				if !ok {
					return nil, bad(v)
				}
				b := a.As16()
				x.to = &b
			}
			fs, ts := "*", "*"
			if x.from != nil {
				fs = ipString(*x.from)
			}
			if x.to != nil {
				ts = ipString(*x.to)
			}
			x.key = fs + "-" + ts
		}
		if k, ok := rm["key"].(string); ok {
			x.key = k
		}
		rs = append(rs, x)
	}
	cmp := func(a, b *[16]byte, nilLow bool) int {
		switch {
		case a == nil && b == nil:
			return 0
		case a == nil:
			if nilLow {
				return -1
			}
			return 1
		case b == nil:
			if nilLow {
				return 1
			}
			return -1
		}
		return strings.Compare(string(a[:]), string(b[:]))
	}
	sort.SliceStable(rs, func(i, j int) bool {
		if c := cmp(rs[i].from, rs[j].from, true); c != 0 {
			return c < 0
		}
		return cmp(rs[i].to, rs[j].to, false) < 0
	})
	var buckets []any
	for _, r := range rs {
		var in []aggDoc
		for _, d := range docs {
			for _, v := range fn(d) {
				a, ok := parseIP(scalarString(v))
				if !ok {
					continue
				}
				b := a.As16()
				if (r.from == nil || string(b[:]) >= string(r.from[:])) && (r.to == nil || string(b[:]) < string(r.to[:])) {
					in = append(in, d)
					break
				}
			}
		}
		b := map[string]any{"key": r.key, "doc_count": len(in)}
		if r.from != nil {
			b["from"] = ipString(*r.from)
		}
		if r.to != nil {
			b["to"] = ipString(*r.to)
		}
		b, err := c.withSub(b, sub, in)
		if err != nil {
			return nil, err
		}
		buckets = append(buckets, b)
	}
	return c.rangeOut(sub, buckets, body["keyed"] == true)
}

// ---------------- Lucene regular expressions ----------------

// luceneRegexp translates Lucene's RegExp syntax (terms include/exclude)
// to Go's: \x and "..." are literals, @ is any string, # the empty
// language, and . matches any character.
func luceneRegexp(s string) string {
	var b strings.Builder
	b.WriteString("(?s)")
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '\\':
			if i+1 < len(s) {
				i++
				b.WriteString(regexp.QuoteMeta(string(s[i])))
			}
		case '"':
			j := strings.IndexByte(s[i+1:], '"')
			if j < 0 {
				b.WriteString(`"`)
				continue
			}
			b.WriteString(regexp.QuoteMeta(s[i+1 : i+1+j]))
			i += j + 1
		case '@':
			b.WriteString(".*")
		case '#':
			b.WriteString(`[^\x00-\x{10FFFF}]`)
		case '[':
			// a character class: copy it, escaping as Go needs
			j := i + 1
			b.WriteByte('[')
			if j < len(s) && s[j] == '^' {
				b.WriteByte('^')
				j++
			}
			for ; j < len(s) && s[j] != ']'; j++ {
				switch {
				case s[j] == '\\' && j+1 < len(s):
					j++
					b.WriteString(regexp.QuoteMeta(string(s[j])))
				case s[j] == '[':
					b.WriteString(`\[`)
				default:
					b.WriteByte(s[j])
				}
			}
			b.WriteByte(']')
			i = j
		case '~', '&', '<', '>':
			b.WriteString(regexp.QuoteMeta(string(c)))
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// significanceHeuristic scores a term from its subset and superset
// frequencies (SignificanceHeuristic.getScore).
type significanceHeuristic func(subsetFreq, subsetSize, supersetFreq, supersetSize int64) (float64, error)

// significanceHeuristicOf is the heuristic a significant_terms body names
// (OpenSearch's JLHScore, PercentageScore, ChiSquare, GND,
// MutualInformation and ScriptHeuristic), JLH by default.
func significanceHeuristicOf(body map[string]any) (significanceHeuristic, error) {
	name, hb := "jlh", map[string]any{}
	for _, h := range []string{"jlh", "percentage", "chi_square", "gnd", "mutual_information", "script_heuristic"} {
		if v, ok := body[h]; ok {
			name = h
			hb, _ = v.(map[string]any)
		}
	}
	scoreErr := func(format string, args ...any) error {
		return shardFailure("query", esErr(400, "illegal_argument_exception", format, args...))
	}
	validity := func(subF, subS, supF, supS int64, fn string) error {
		switch {
		case subF < 0 || subS < 0 || supF < 0 || supS < 0:
			return scoreErr("Frequencies of subset and superset must be positive in %s.getScore()", fn)
		case subF > subS:
			return scoreErr("subsetFreq > subsetSize, in %s", fn)
		case supF > supS:
			return scoreErr("supersetFreq > supersetSize, in %s", fn)
		}
		return nil
	}
	flag := func(k string, def bool) bool {
		if b, ok := hb[k].(bool); ok {
			return b
		}
		return def
	}
	switch name {
	case "jlh":
		return func(subF, subS, supF, supS int64) (float64, error) {
			if err := validity(subF, subS, supF, supS, "JLHScore"); err != nil {
				return 0, err
			}
			if subS == 0 || supS == 0 {
				return 0, nil
			}
			if supF == 0 {
				supF = 1
			}
			sp, bp := float64(subF)/float64(subS), float64(supF)/float64(supS)
			if sp-bp <= 0 {
				return 0, nil
			}
			return (sp - bp) * (sp / bp), nil
		}, nil
	case "percentage":
		return func(subF, subS, supF, supS int64) (float64, error) {
			if err := validity(subF, subS, supF, supS, "PercentageScore"); err != nil {
				return 0, err
			}
			if supF == 0 {
				return 0, nil
			}
			return float64(subF) / float64(supF), nil
		}, nil
	case "script_heuristic":
		expr, params, err := compileAggScript(hb["script"])
		if err != nil {
			return nil, esErr(400, "script_exception", "compile error").with("caused_by", map[string]any{"type": "illegal_argument_exception", "reason": err.Error()})
		}
		return func(subF, subS, supF, supS int64) (float64, error) {
			vars := map[string]any{"_subset_freq": subF, "_subset_size": subS, "_superset_freq": supF, "_superset_size": supS}
			for k, v := range params {
				vars[k] = v
			}
			r, err := expr(&aggScriptEnv{params: vars})
			if err != nil {
				return 0, shardFailure("query", esErr(400, "script_exception", "runtime error").
					with("caused_by", map[string]any{"type": "illegal_argument_exception", "reason": err.Error()}))
			}
			f, ok := aggF(r)
			if !ok {
				return 0, shardFailure("query", esErr(400, "class_cast_exception", "Cannot cast %T to java.lang.Number", r))
			}
			return f, nil
		}, nil
	}
	// the NXY heuristics (NXYSignificanceHeuristic)
	superset := flag("background_is_superset", true)
	negatives := name != "gnd" && flag("include_negatives", false)
	fn := map[string]string{"chi_square": "ChiSquare", "gnd": "GND", "mutual_information": "MutualInformation"}[name]
	const msg = `, does your background filter not include all documents in the bucket? If so and it is intentional, set "background_is_superset": false`
	type nxy struct{ n00, n01, n10, n11, n0_, n1_, n_0, n_1, n float64 }
	nxys := func(subF, subS, supF, supS int64) (nxy, error) {
		if err := validity(subF, subS, supF, supS, fn); err != nil {
			return nxy{}, err
		}
		if superset {
			switch {
			case subF > supF:
				return nxy{}, scoreErr("subsetFreq > supersetFreq" + msg)
			case subS > supS:
				return nxy{}, scoreErr("subsetSize > supersetSize" + msg)
			case supF-subF > supS-subS:
				return nxy{}, scoreErr("supersetFreq - subsetFreq > supersetSize - subsetSize" + msg)
			}
			return nxy{
				n00: float64(supS - supF - (subS - subF)), n01: float64(subS - subF), n10: float64(supF - subF), n11: float64(subF),
				n0_: float64(supS - supF), n1_: float64(supF), n_0: float64(supS - subS), n_1: float64(subS), n: float64(supS),
			}, nil
		}
		return nxy{
			n00: float64(supS - supF), n01: float64(subS - subF), n10: float64(supF), n11: float64(subF),
			n0_: float64(supS - supF + subS - subF), n1_: float64(supF + subF), n_0: float64(supS), n_1: float64(subS), n: float64(supS + subS),
		}, nil
	}
	negative := func(f nxy) bool { return !negatives && f.n11/f.n_1 < f.n10/f.n_0 }
	switch name {
	case "chi_square":
		return func(subF, subS, supF, supS int64) (float64, error) {
			f, err := nxys(subF, subS, supF, supS)
			if err != nil {
				return 0, err
			}
			if negative(f) {
				return math.Inf(-1), nil
			}
			d := f.n11*f.n00 - f.n01*f.n10
			return f.n * math.Pow(d, 2.0) / (f.n_1 * f.n1_ * f.n0_ * f.n_0), nil
		}, nil
	case "gnd":
		return func(subF, subS, supF, supS int64) (float64, error) {
			f, err := nxys(subF, subS, supF, supS)
			if err != nil {
				return 0, err
			}
			fx, fy, fxy, n := f.n1_, f.n_1, f.n11, f.n
			if fxy == 0 {
				return 0, nil
			}
			if fx == fy && fx == fxy {
				return 1, nil
			}
			s := (math.Max(math.Log(fx), math.Log(fy)) - math.Log(fxy)) / (math.Log(n) - math.Min(math.Log(fx), math.Log(fy)))
			return math.Exp(-1.0 * s), nil
		}, nil
	}
	miTerm := func(nxy, nx_, n_y, n float64) float64 {
		num, den, factor := math.Abs(n*nxy), math.Abs(nx_*n_y), math.Abs(nxy/n)
		if num < 1e-7 && factor < 1e-7 {
			return 0
		}
		return factor * math.Log(num/den)
	}
	return func(subF, subS, supF, supS int64) (float64, error) {
		f, err := nxys(subF, subS, supF, supS)
		if err != nil {
			return 0, err
		}
		s := (miTerm(f.n00, f.n0_, f.n_0, f.n) + miTerm(f.n01, f.n0_, f.n_1, f.n) +
			miTerm(f.n10, f.n1_, f.n_0, f.n) + miTerm(f.n11, f.n1_, f.n_1, f.n)) / math.Log(2.0)
		if math.IsNaN(s) {
			s = math.Inf(-1)
		}
		if negative(f) {
			s = math.Inf(-1)
		}
		return s, nil
	}, nil
}

type sigBucket struct {
	k     string
	g     *bucketAcc
	score float64
}

// significantOrder picks and orders the significant terms as
// OpenSearch's single shard and reduce do, ties included: the shard keeps
// its shardSize best scores; the reduce walks those in Java HashMap order
// (by key) into a Lucene PriorityQueue of the size best that score above 0
// with min_doc_count, and pops it into a list best first.
func significantOrder(cands []sigBucket, size, shardSize, minCount int) []sigBucket {
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].score > cands[j].score })
	if len(cands) > shardSize {
		cands = cands[:shardSize]
	}
	n := len(cands)
	capacity := 16
	for n > capacity*3/4 {
		capacity *= 2
	}
	slot := func(k string) int {
		h := javaStringHash(k)
		return int((h ^ int32(uint32(h)>>16)) & int32(capacity-1))
	}
	order := append([]sigBucket{}, cands...)
	sort.SliceStable(order, func(i, j int) bool { return slot(order[i].k) < slot(order[j].k) })
	pq := &lucenePQ{max: min(size, n), less: func(a, b sigBucket) bool { return a.score < b.score }}
	for _, b := range order {
		if len(b.g.docs) >= minCount && b.score > 0 {
			pq.insertWithOverflow(b)
		}
	}
	out := make([]sigBucket, pq.size)
	for i := pq.size - 1; i >= 0; i-- {
		out[i] = pq.pop()
	}
	return out
}

// javaStringHash is Java's String.hashCode (over UTF-16 code units).
func javaStringHash(s string) int32 {
	var h int32
	for _, u := range utf16.Encode([]rune(s)) {
		h = 31*h + int32(u)
	}
	return h
}

// lucenePQ is Lucene's PriorityQueue (a 1-based binary min-heap).
type lucenePQ struct {
	heap []sigBucket
	size int
	max  int
	less func(a, b sigBucket) bool
}

func (q *lucenePQ) insertWithOverflow(e sigBucket) {
	if q.heap == nil {
		q.heap = make([]sigBucket, q.max+2)
	}
	if q.size < q.max {
		q.size++
		q.heap[q.size] = e
		q.upHeap(q.size)
		return
	}
	if q.size > 0 && q.less(q.heap[1], e) {
		q.heap[1] = e
		q.downHeap(1)
	}
}

func (q *lucenePQ) pop() sigBucket {
	r := q.heap[1]
	q.heap[1] = q.heap[q.size]
	q.heap[q.size] = sigBucket{}
	q.size--
	q.downHeap(1)
	return r
}

func (q *lucenePQ) upHeap(i int) {
	node := q.heap[i]
	j := i >> 1
	for j > 0 && q.less(node, q.heap[j]) {
		q.heap[i] = q.heap[j]
		i = j
		j >>= 1
	}
	q.heap[i] = node
}

func (q *lucenePQ) downHeap(i int) {
	node := q.heap[i]
	j := i << 1
	k := j + 1
	if k <= q.size && q.less(q.heap[k], q.heap[j]) {
		j = k
	}
	for j <= q.size && q.less(q.heap[j], node) {
		q.heap[i] = q.heap[j]
		i = j
		j = i << 1
		k = j + 1
		if k <= q.size && q.less(q.heap[k], q.heap[j]) {
			j = k
		}
	}
	q.heap[i] = node
}
