package brief

import (
	"context"
	"math/rand"
	"testing"
	"time"
)

// A dashboard's size-0 search with aggregations over a shard of 20000
// documents: from bleve alone (an exact set, doc values), and from the
// documents (evaluated, decoded, aggregated), as before.
func BenchmarkES_DashboardAggs(b *testing.B) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	s := esTestShard(b, exactMapping)
	defer s.Close()
	r := rand.New(rand.NewSource(3))
	var reqs []WriteReq
	for i := 0; i < 20000; i++ {
		w := exactDoc(r, i)
		w.ID = "d" + itoa(i)
		reqs = append(reqs, w)
		if len(reqs) == 1000 {
			if _, _, err := s.ApplyPrimary(sess, 1, reqs); err != nil {
				b.Fatal(err)
			}
			reqs = nil
		}
	}
	ctx := context.Background()
	now := time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC).UnixMilli()
	qb := []byte(`{"bool":{"filter":[{"range":{"ts":{"gte":"2026-03-02"}}},{"terms":{"tag":["a","b","c"]}}]}}`)
	ab := []byte(`{"days":{"date_histogram":{"field":"ts","fixed_interval":"1d"},"aggs":{"p":{"avg":{"field":"price"}}}},
		"tags":{"terms":{"field":"tag"}},"st":{"stats":{"field":"price"}},"u":{"cardinality":{"field":"n"}}}`)
	var spec map[string]any
	if err := decodeJSONNumber(ab, &spec); err != nil {
		b.Fatal(err)
	}
	theSourceCache.dropShard(s)
	for _, bleveAlone := range []bool{true, false} {
		name := "documents"
		if bleveAlone {
			name = "bleve"
		}
		b.Run(name, func(b *testing.B) {
			sess := NewSession() // this goroutine's
			defer sess.Close()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				v, release, err := ixViewOf(ctx, s, []byte(exactMapping))
				if err != nil {
					b.Fatal(err)
				}
				c, err := compileFor([]byte(exactMapping), qb, nil, nil, now)
				if err != nil {
					b.Fatal(err)
				}
				if bleveAlone {
					if _, ok := exactScan(sess, c, &ESScanRPC{Shard: ShardKey{"c", 0}, Query: qb, Now: now, Aggs: ab}, v); !ok {
						b.Fatal("bleve did not answer")
					}
				} else {
					hits := c.evalView(sess, "c", v, 0)
					rows := make(docRows, len(hits))
					for k, h := range hits {
						rows[k] = aggDoc{d: h.d, env: c.env}
					}
					if _, err := (&aggCtx{now: now}).collect(spec, rows, nil); err != nil {
						b.Fatal(err)
					}
				}
				release()
				theSourceCache.dropShard(s) // a cold cache: each search decodes, as one over many shards would
			}
		})
	}
}
