package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"context"
	"encoding/json"
	"sync/atomic"
)

// shardAggSearches counts the searches whose aggregations the shards
// collected.
var shardAggSearches atomic.Int64

// Aggregations on the shards (DETAILED_DESIGN §20.5): when every
// aggregation of a search collects as parts (partAggs), each shard
// collects them over its matches, in the order the coordinator would
// have had them, and sends the parts; the coordinator merges them, shard
// by shard, and renders. A shard that cannot (an aggregation's error)
// says so, and the coordinator aggregates the documents instead, which
// reports the error as it always has.

// shardAggsOK: the search's aggregations can be collected on the shards.
// Each target index must have mappings: one without has its mappings
// inferred from the documents, at the coordinator from the hits and on
// a shard from its own, which may differ.
func shardAggsOK(r *esSearchReq, mapped func(index string) bool, targets []shardTarget) bool {
	if len(r.aggs) == 0 || r.minScore != nil || (r.os && r.terminateAfter > 0) {
		return false
	}
	for _, t := range targets {
		if !mapped(t.index) {
			return false
		}
	}
	return partSpec(r.aggs)
}

// partSpec: every aggregation of spec, and of their sub-aggregations,
// collects as parts (or is a pipeline aggregation, run on the merged
// result).
func partSpec(spec map[string]any) bool {
	for name := range spec {
		m, err := aggSpecEntry(spec, name)
		if err != nil {
			return false
		}
		if isPipelineAgg(m) {
			continue
		}
		typ, _, sub, _, err := aggParse(name, m)
		if err != nil || !partAggs[typ] || !partSpec(sub) {
			return false
		}
	}
	return true
}

// shardAggParts collects the aggregations q asks for over the shard's
// matches (in shard order), as JSON; false if it cannot.
func shardAggParts(c *esCompiled, q *ESScanRPC, hits []scoredDoc) ([]byte, bool) {
	var spec map[string]any
	if decodeJSONNumber(q.Aggs, &spec) != nil {
		return nil, false
	}
	rows := make(docRows, len(hits))
	for i, h := range hits {
		rows[i] = aggDoc{d: h.d, env: c.env}
	}
	ac := &aggCtx{now: q.Now}
	parts, err := ac.collect(spec, rows, nil)
	if err != nil {
		return nil, false
	}
	b, err := json.Marshal(parts)
	if err != nil {
		return nil, false
	}
	return b, true
}

// mergeShardAggs merges the shards' parts, in shard order; false if a
// shard could not collect them.
func mergeShardAggs(results []shardResult) (map[string]*aggPart, bool) {
	merged := map[string]*aggPart{}
	for _, sr := range results {
		if sr.resp.NoAggs {
			return nil, false
		}
		var parts map[string]*aggPart
		if len(sr.resp.Aggs) > 0 {
			if decodeJSONNumber(sr.resp.Aggs, &parts) != nil {
				return nil, false
			}
		}
		mergeParts(merged, parts)
	}
	shardAggSearches.Add(1)
	return merged, true
}

// docAggs aggregates the matching documents at the coordinator: hits,
// when the shards sent every match, or else every match fetched again
// (a shard could not collect the aggregations).
func (a *esAPI) docAggs(ctx context.Context, st *esState, targets []shardTarget, r *esSearchReq, hits []esHitOut,
	toDoc func(*esHitOut) *esDoc, compiledFor func(string) *esCompiled) (map[string]any, error) {
	gr := *r
	gr.shardAggs = false
	fetch := func(q *esSearchReq) ([]esHitOut, error) {
		res, err := a.fanOut(ctx, st, targets, q, -1)
		if err != nil {
			return nil, err
		}
		var out []esHitOut
		for _, sr := range res {
			for p, h := range sr.resp.Hits {
				out = append(out, esHitOut{index: sr.t.index, hit: h, shard: sr.ix, pos: p})
			}
		}
		return out, nil
	}
	if r.shardAggs {
		var err error
		if hits, err = fetch(&gr); err != nil {
			return nil, err
		}
	}
	docsOf := func(hs []esHitOut) []aggDoc {
		docs := make([]aggDoc, len(hs))
		for i := range hs {
			docs[i] = aggDoc{d: toDoc(&hs[i]), env: compiledFor(hs[i].index).env}
		}
		return docs
	}
	all := func() ([]aggDoc, error) {
		// the global aggregation: every doc of the targets, query ignored
		q := gr
		q.query, q.sort, q.searchAfter = nil, nil, nil
		hs, err := fetch(&q)
		if err != nil {
			return nil, err
		}
		return docsOf(hs), nil
	}
	return runAggs(r.aggs, docsOf(hits), r.now, all, r.maxBuckets)
}
