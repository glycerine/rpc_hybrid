package brief

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

const exactMapping = `{"properties":{"title":{"type":"text"},"tag":{"type":"keyword"},"n":{"type":"long"},
	"price":{"type":"double"},"ts":{"type":"date"},"flag":{"type":"boolean"}}}`

func exactDoc(r *rand.Rand, i int) WriteReq {
	src := map[string]any{"title": []string{"red fox", "blue sky", "red sky"}[r.Intn(3)], "n": i % 97}
	if r.Intn(5) > 0 {
		var tags []string
		for k := 0; k < 1+r.Intn(3); k++ {
			tags = append(tags, []string{"a", "b", "c", "d", "e"}[r.Intn(5)])
		}
		src["tag"] = tags
	}
	if r.Intn(6) > 0 {
		src["price"] = float64(r.Intn(80)) * 0.25 // sums exactly, in any order
	}
	if r.Intn(7) > 0 {
		ts := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(r.Intn(10*24)) * time.Hour)
		src["ts"] = ts.Format(time.RFC3339)
	}
	if r.Intn(2) == 0 {
		src["flag"] = r.Intn(2) == 0
	}
	b, _ := json.Marshal(src)
	return WriteReq{Op: OpIndex, ID: fmt.Sprintf("d%03d", r.Intn(150)), Source: b}
}

// What bleve answers alone (a size-0 search: exactScan's exact set, and
// aggregations from doc values) is what evaluating the documents gives:
// the count, and every aggregation's response, for each query bleve
// answers exactly, as random writes, updates and deletes go on. A query
// it cannot answer exactly is left to the documents.
func TestES_ExactScanEqualsDocuments(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := esTestShard(t, exactMapping)
	defer s.Close()
	ctx := context.Background()
	r := rand.New(rand.NewSource(11))
	exact := []string{
		``, `{"match_all":{}}`, `{"match_none":{}}`,
		`{"term":{"tag":"a"}}`, `{"term":{"tag":{"value":"b","boost":2}}}`, `{"terms":{"tag":["c","e","zz"]}}`,
		`{"term":{"nope":"a"}}`,
		`{"range":{"n":{"gte":10,"lt":40}}}`, `{"range":{"n":{"gt":10,"lte":40}}}`, `{"range":{"price":{"gt":5.5}}}`,
		`{"range":{"ts":{"gte":"2026-03-03","lte":"2026-03-06"}}}`, `{"range":{"ts":{"lt":"2026-03-04T12:00:00Z"}}}`,
		`{"bool":{"filter":[{"range":{"n":{"gte":20}}},{"terms":{"tag":["a","b"]}}]}}`,
		`{"bool":{"must_not":[{"term":{"tag":"a"}}]}}`,
		`{"bool":{"should":[{"term":{"tag":"a"}},{"range":{"n":{"lt":5}}}]}}`,
		`{"bool":{"must":[{"range":{"price":{"lt":10}}}],"should":[{"term":{"tag":"d"}}]}}`,
		`{"bool":{"must":[{"range":{"price":{"lt":10}}}],"should":[{"term":{"tag":"d"}}],"minimum_should_match":1}}`,
		`{"constant_score":{"filter":{"term":{"tag":"c"}}}}`,
	}
	notExact := []string{`{"match":{"title":"red"}}`, `{"term":{"flag":true}}`, `{"exists":{"field":"price"}}`,
		`{"bool":{"should":[{"term":{"tag":"a"}},{"term":{"tag":"b"}}],"minimum_should_match":2}}`}
	aggs := `{
		"tags":{"terms":{"field":"tag","order":{"_key":"asc"}},"aggs":{"p":{"avg":{"field":"price"}},"pc":{"percentiles":{"field":"n"}}}},
		"rare":{"terms":{"field":"tag","size":2,"min_doc_count":2}},
		"h":{"histogram":{"field":"price","interval":2.5,"min_doc_count":0},"aggs":{"c":{"cardinality":{"field":"tag"}}}},
		"days":{"date_histogram":{"field":"ts","fixed_interval":"1d","extended_bounds":{"min":"2026-02-27","max":"2026-03-12"}},"aggs":{"s":{"stats":{"field":"price"}}}},
		"r":{"range":{"field":"n","ranges":[{"to":20},{"from":20,"to":60},{"from":60}]},"aggs":{"vc":{"value_count":{"field":"tag"}}}},
		"dr":{"date_range":{"field":"ts","ranges":[{"to":"2026-03-05"},{"from":"2026-03-05"}]}},
		"f":{"filters":{"filters":{"cheap":{"range":{"price":{"lt":5}}},"ab":{"terms":{"tag":["a","b"]}}},"other_bucket":true}},
		"miss":{"missing":{"field":"price"},"aggs":{"mx":{"max":{"field":"n"}}}},
		"flagged":{"filter":{"range":{"n":{"lt":50}}},"aggs":{"es":{"extended_stats":{"field":"price"}},"mad":{"median_absolute_deviation":{"field":"price"}}}},
		"flags":{"terms":{"field":"flag"}},
		"sum_with_missing":{"sum":{"field":"price","missing":1}},
		"uniq":{"cardinality":{"field":"n"}},
		"pr":{"percentile_ranks":{"field":"price","values":[5,10]}},
		"total":{"sum_bucket":{"buckets_path":"tags>p"}}}`
	var spec map[string]any
	if err := decodeJSONNumber([]byte(aggs), &spec); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC).UnixMilli()
	for round := 0; round < 5; round++ {
		var reqs []WriteReq
		for i := 0; i < 80; i++ {
			w := exactDoc(r, round*1000+i)
			if r.Intn(6) == 0 {
				w = WriteReq{Op: OpDelete, ID: w.ID}
			}
			reqs = append(reqs, w)
		}
		if _, _, err := s.ApplyPrimary(sess, 1, reqs); err != nil {
			t.Fatal(err)
		}
		run := func(qs string) (total int64, docAggs, dvAggs map[string]any, answered bool) {
			t.Helper()
			var qb []byte
			if qs != "" {
				qb = []byte(qs)
			}
			// the documents: evaluated, then aggregated
			v, release, err := ixViewOf(ctx, s, []byte(exactMapping))
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			c, err := compileFor([]byte(exactMapping), qb, nil, nil, now)
			if err != nil {
				t.Fatalf("%s: %v", qs, err)
			}
			hits := c.evalView(sess, "c", v, 0)
			rows := make(docRows, len(hits))
			for i, h := range hits {
				rows[i] = aggDoc{d: h.d, env: c.env}
			}
			render := func(parts map[string]*aggPart) map[string]any {
				for _, p := range parts {
					clearPartFields(p)
				}
				ac := &aggCtx{now: now, fieldDef: c.env.field}
				out, err := ac.render(spec, parts, nil)
				if err != nil {
					t.Fatalf("%s: render: %v", qs, err)
				}
				b, _ := json.Marshal(out)
				var m map[string]any
				json.Unmarshal(b, &m)
				return m
			}
			parts, err := (&aggCtx{now: now}).collect(spec, rows, nil)
			if err != nil {
				t.Fatalf("%s: collect: %v", qs, err)
			}
			docAggs = render(parts)

			// bleve alone
			c2, err := compileFor([]byte(exactMapping), qb, nil, nil, now)
			if err != nil {
				t.Fatal(err)
			}
			ab, _ := json.Marshal(spec)
			resp, ok := exactScan(sess, c2, &ESScanRPC{Shard: ShardKey{"c", 0}, Query: qb, Size: 0, Now: now, Aggs: ab}, v)
			if !ok {
				return int64(len(hits)), docAggs, nil, false
			}
			if resp.Total != int64(len(hits)) {
				t.Fatalf("round %d %s: bleve counts %d, the documents %d", round, qs, resp.Total, len(hits))
			}
			var dvParts map[string]*aggPart
			if err := decodeJSONNumber(resp.Aggs, &dvParts); err != nil {
				t.Fatal(err)
			}
			return resp.Total, docAggs, render(dvParts), true
		}
		for _, qs := range exact {
			_, want, got, ok := run(qs)
			if !ok {
				t.Fatalf("round %d %s: bleve did not answer", round, qs)
			}
			if !reflect.DeepEqual(got, want) {
				gb, _ := json.Marshal(got)
				wb, _ := json.Marshal(want)
				t.Fatalf("round %d %s:\nbleve     %s\ndocuments %s", round, qs, gb, wb)
			}
		}
		for _, qs := range notExact {
			if _, _, _, ok := run(qs); ok {
				t.Fatalf("round %d %s: bleve answered, but cannot exactly", round, qs)
			}
		}
	}
}

// clearPartFields forgets the fields parts were collected with, so both
// render with the mapping's.
func clearPartFields(p *aggPart) {
	p.f = nil
	for _, b := range p.B {
		for _, s := range b.S {
			clearPartFields(s)
		}
	}
}
