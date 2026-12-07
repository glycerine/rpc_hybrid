package brief

import (
	"net/netip"
	"regexp"
	"sort"
	"strings"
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
	heuristic := "jlh"
	for _, h := range []string{"jlh", "percentage", "chi_square", "gnd", "mutual_information", "script_heuristic"} {
		if _, ok := body[h]; ok {
			heuristic = h
		}
	}
	if heuristic != "jlh" && heuristic != "percentage" {
		return nil, esErr(400, "illegal_argument_exception", "Brief does not support the [%s] significance heuristic", heuristic)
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
	subsetSize, supersetSize := float64(len(docs)), float64(len(bg))
	score := func(subDF, superDF float64) float64 {
		if subsetSize == 0 || supersetSize == 0 || superDF == 0 {
			return 0
		}
		if heuristic == "percentage" {
			return subDF / superDF
		}
		sp, bp := subDF/subsetSize, superDF/supersetSize
		if sp-bp <= 0 {
			return 0
		}
		return (sp - bp) * (sp / bp)
	}
	type sb struct {
		k     string
		g     *bucketAcc
		score float64
	}
	var bs []sb
	for k, g := range groups {
		s := score(float64(len(g.docs)), float64(bgCount[k]))
		if s <= 0 || len(g.docs) < minCount {
			continue
		}
		bs = append(bs, sb{k, g, s})
	}
	sort.Slice(bs, func(i, j int) bool {
		if bs[i].score != bs[j].score {
			return bs[i].score > bs[j].score
		}
		if len(bs[i].g.docs) != len(bs[j].g.docs) {
			return len(bs[i].g.docs) > len(bs[j].g.docs)
		}
		return bs[i].k < bs[j].k
	})
	if len(bs) > size {
		bs = bs[:size]
	}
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
