package brief

import (
	"context"
	"strconv"
)

// search.max_buckets, as OpenSearch has it: a search whose aggregations
// make more buckets than the setting (default 65535) fails with 503
// too_many_buckets_exception. The coordinator counts the rendered
// buckets of every multi-bucket aggregation, sub-aggregations' too; and
// a histogram's fill of empty buckets (min_doc_count 0, extended_bounds)
// stops at the limit, so a request cannot make Brief build millions of
// buckets first. OpenSearch also counts on each shard as it collects (a
// terms aggregation with sub-aggregations collects shard_size buckets
// there), so it fails some requests whose response would fit, which
// Brief answers: Brief fails every response over the limit.

const (
	esDefaultMaxBuckets = 65535
	// aggSafetyBuckets bounds a histogram's fill where the setting is not
	// known (a shard computing its own aggregations)
	aggSafetyBuckets = 1 << 20
)

// searchMaxBuckets is the cluster's search.max_buckets (transient over
// persistent), else the default.
func (a *esAPI) searchMaxBuckets(ctx context.Context) int {
	r, err := a.loadClusterSettings(ctx)
	if err != nil {
		return esDefaultMaxBuckets
	}
	for _, m := range []map[string]string{r.Transient, r.Persistent} {
		if v, ok := m["search.max_buckets"]; ok {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				return n
			}
		}
	}
	return esDefaultMaxBuckets
}

func (c *aggCtx) bucketLimit() int {
	if c.maxBuckets > 0 {
		return c.maxBuckets
	}
	return aggSafetyBuckets
}

// tooManyBuckets is OpenSearch's error; it reports the count at the
// bucket that went past the limit.
func tooManyBuckets(max int) *esError {
	cause := esErr(503, "too_many_buckets_exception", "Trying to create too many buckets. Must be less than or equal to: [%d] but was [%d]. This limit can be set by changing the [search.max_buckets] cluster level setting.", max, max+1).
		with("max_buckets", max)
	e := esErr(503, "search_phase_execution_exception", "").with("phase", "fetch").with("grouped", true).with("failed_shards", []any{})
	e.Cause = cause
	e.RootCause = []any{}
	return e
}

// countBuckets counts the buckets in rendered aggregations: each
// "buckets" list or keyed object, at any depth (a single-bucket
// aggregation, such as filter, has none). top_hits' documents are not
// searched.
func countBuckets(v any) int {
	n := 0
	switch x := v.(type) {
	case map[string]any:
		switch b := x["buckets"].(type) {
		case []any:
			n += len(b)
		case map[string]any:
			n += len(b)
		}
		for k, e := range x {
			if k != "hits" {
				n += countBuckets(e)
			}
		}
	case []any:
		for _, e := range x {
			n += countBuckets(e)
		}
	}
	return n
}
