package brief

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"testing"
	"time"
)

// A dashboard's search (size 0, filters, aggregations) is answered from
// bleve alone: each shard finds the matching documents from its postings
// (keyword terms, numeric ranges), aggregates them from doc values, and
// sends the coordinator partial results to merge, not the documents.
// No source is read or decoded, anywhere, and the aggregations are what
// the documents give.
func TestES_DashboardAggsReadNoSources(t *testing.T) {
	e := newOS(t, "a", "b", "c")
	e.must(200, "PUT", "/dash", `{"settings":{"number_of_shards":2},"mappings":{"properties":{
		"ts":{"type":"date"},"status":{"type":"keyword"},"price":{"type":"double"},
		"tags":{"type":"keyword"},"n":{"type":"long"},"body":{"type":"text"}}}}`)
	type doc struct {
		ts     int64
		status string
		price  float64
		tags   []string
		n      int
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	var docs []doc
	var b strings.Builder
	for i := 0; i < 300; i++ {
		d := doc{
			ts:     base + int64(i)*3*3600*1000,
			status: []string{"ok", "warn", "err"}[i%3],
			price:  float64(i%17) + 0.25,
			tags:   []string{fmt.Sprintf("t%d", i%5), fmt.Sprintf("t%d", i%7)},
			n:      i,
		}
		docs = append(docs, d)
		fmt.Fprintf(&b, "{\"index\":{\"_id\":\"d%03d\"}}\n{\"ts\":%q,\"status\":%q,\"price\":%v,\"tags\":[%q,%q],\"n\":%d,\"body\":\"word %d\"}\n",
			i, time.UnixMilli(d.ts).UTC().Format(time.RFC3339), d.status, d.price, d.tags[0], d.tags[1], d.n, i)
	}
	e.must(200, "POST", "/dash/_bulk?refresh=true", b.String())

	// what the aggregations should give: the matching docs, by hand
	var in []doc
	for _, d := range docs {
		if d.n >= 20 && (d.status == "ok" || d.status == "warn") {
			in = append(in, d)
		}
	}

	decodes, scans, onShards := sourceDecodes.Load(), fullScans.Load(), shardAggSearches.Load()
	m := e.must(200, "POST", "/dash/_search", `{"size":0,
		"query":{"bool":{"filter":[{"range":{"n":{"gte":20}}},{"terms":{"status":["ok","warn"]}}]}},
		"aggs":{
			"per_day":{"date_histogram":{"field":"ts","calendar_interval":"day"},"aggs":{"avg_price":{"avg":{"field":"price"}}}},
			"by_status":{"terms":{"field":"status"},"aggs":{"top_n":{"max":{"field":"n"}}}},
			"tags":{"terms":{"field":"tags","size":3}},
			"uniq":{"cardinality":{"field":"n"}},
			"st":{"stats":{"field":"price"}},
			"r":{"range":{"field":"n","ranges":[{"to":100},{"from":100,"to":200},{"from":200}]}},
			"f":{"filters":{"filters":{"cheap":{"range":{"price":{"lt":5}}},"t1":{"term":{"tags":"t1"}}}}},
			"p":{"percentiles":{"field":"price","percents":[50]}}}}`)
	if d := sourceDecodes.Load() - decodes; d != 0 {
		t.Errorf("the dashboard search decoded %d sources, want none", d)
	}
	if d := fullScans.Load() - scans; d != 0 {
		t.Errorf("the dashboard search read every document %d times, want never", d)
	}
	if shardAggSearches.Load() == onShards {
		t.Errorf("the shards did not collect the aggregations")
	}
	if n := num(m["hits"].(map[string]any)["total"].(map[string]any)["value"]); n != len(in) {
		t.Fatalf("total %d, want %d", n, len(in))
	}
	aggs := m["aggregations"].(map[string]any)
	buckets := func(name string) []any { return aggs[name].(map[string]any)["buckets"].([]any) }

	// per_day: a bucket a day from the first match's to the last's
	type day struct {
		n   int
		sum float64
	}
	days := map[int64]*day{}
	for _, d := range in {
		k := d.ts - d.ts%(24*3600*1000)
		if days[k] == nil {
			days[k] = &day{}
		}
		days[k].n++
		days[k].sum += d.price
	}
	pd := buckets("per_day")
	if len(pd) != len(days) {
		t.Fatalf("per_day: %d buckets, want %d", len(pd), len(days))
	}
	for _, x := range pd {
		bm := x.(map[string]any)
		k := int64(bm["key"].(float64))
		w := days[k]
		if w == nil || num(bm["doc_count"]) != w.n {
			t.Fatalf("per_day bucket %v, want %+v", bm, w)
		}
		if avg := bm["avg_price"].(map[string]any)["value"].(float64); math.Abs(avg-w.sum/float64(w.n)) > 1e-9 {
			t.Fatalf("per_day %d avg %v, want %v", k, avg, w.sum/float64(w.n))
		}
	}

	// by_status: ok and warn, count desc, key asc; max n of each
	counts, maxN := map[string]int{}, map[string]int{}
	for _, d := range in {
		counts[d.status]++
		maxN[d.status] = max(maxN[d.status], d.n)
	}
	bs := buckets("by_status")
	if len(bs) != 2 {
		t.Fatalf("by_status: %v", bs)
	}
	for _, x := range bs {
		bm := x.(map[string]any)
		k := bm["key"].(string)
		if num(bm["doc_count"]) != counts[k] || num(bm["top_n"].(map[string]any)["value"]) != maxN[k] {
			t.Fatalf("by_status bucket %v, want count %d max %d", bm, counts[k], maxN[k])
		}
	}

	// tags: the top 3 by docs (a doc counted once a tag), the rest other
	tc := map[string]int{}
	for _, d := range in {
		for i, tg := range d.tags {
			if i == 1 && tg == d.tags[0] {
				continue
			}
			tc[tg]++
		}
	}
	var keys []string
	for k := range tc {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if tc[keys[i]] != tc[keys[j]] {
			return tc[keys[i]] > tc[keys[j]]
		}
		return keys[i] < keys[j]
	})
	other := 0
	for _, k := range keys[3:] {
		other += tc[k]
	}
	tb := buckets("tags")
	for i, x := range tb {
		bm := x.(map[string]any)
		if bm["key"] != keys[i] || num(bm["doc_count"]) != tc[keys[i]] {
			t.Fatalf("tags bucket %d: %v, want %s %d", i, bm, keys[i], tc[keys[i]])
		}
	}
	if o := num(aggs["tags"].(map[string]any)["sum_other_doc_count"]); len(tb) != 3 || o != other {
		t.Fatalf("tags: %d buckets, other %d; want 3, %d", len(tb), o, other)
	}

	if u := num(aggs["uniq"].(map[string]any)["value"]); u != len(in) {
		t.Fatalf("uniq %d, want %d", u, len(in))
	}

	st := aggs["st"].(map[string]any)
	sum, mn, mx := 0.0, math.Inf(1), math.Inf(-1)
	for _, d := range in {
		sum += d.price
		mn, mx = math.Min(mn, d.price), math.Max(mx, d.price)
	}
	if num(st["count"]) != len(in) || st["sum"].(float64) != sum || st["min"].(float64) != mn || st["max"].(float64) != mx {
		t.Fatalf("stats %v, want count %d sum %v min %v max %v", st, len(in), sum, mn, mx)
	}

	rc := [3]int{}
	for _, d := range in {
		switch {
		case d.n < 100:
			rc[0]++
		case d.n < 200:
			rc[1]++
		default:
			rc[2]++
		}
	}
	for i, x := range buckets("r") {
		if c := num(x.(map[string]any)["doc_count"]); c != rc[i] {
			t.Fatalf("range bucket %d: %v, want %d", i, x, rc[i])
		}
	}

	cheap, t1 := 0, 0
	for _, d := range in {
		if d.price < 5 {
			cheap++
		}
		if d.tags[0] == "t1" || d.tags[1] == "t1" {
			t1++
		}
	}
	fb := aggs["f"].(map[string]any)["buckets"].(map[string]any)
	if num(fb["cheap"].(map[string]any)["doc_count"]) != cheap || num(fb["t1"].(map[string]any)["doc_count"]) != t1 {
		t.Fatalf("filters %v, want cheap %d t1 %d", fb, cheap, t1)
	}

	p50 := aggs["p"].(map[string]any)["values"].(map[string]any)["50.0"].(float64)
	if p50 < mn || p50 > mx {
		t.Fatalf("p50 %v outside [%v, %v]", p50, mn, mx)
	}
}
