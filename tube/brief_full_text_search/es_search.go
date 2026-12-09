package brief

// File naming: es_*.go files hold the REST core that the OpenSearch and
// Elasticsearch dialects share (named for the API both inherited, not
// for Elasticsearch alone); os_*.go files hold what only OpenSearch has.
// See the header of es_http.go.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The coordinator phase of the ES search executor (DETAILED_DESIGN §20.5):
// fan out to shards, merge, sort, page, aggregate, shape the response.

// esSearchReq is a parsed search request.
type esSearchReq struct {
	searchType        string // query_then_fetch (default) or dfs_query_then_fetch
	dfsGather         bool   // the DFS statistics round
	shardAggs         bool   // the shards collect the aggregations (es_shard_aggs.go)
	dfsStats          []byte // corpus-wide statistics for the scoring round
	query, postFilter any
	from, size        int
	sort              any
	sortKeys          []esSortKey
	source            *sourceFilter
	trackTotal        any // true, false, or a number
	aggs              map[string]any
	searchAfter       []any
	pitID             string
	pitKeepAlive      time.Duration
	runtime           map[string]any
	fields            []any
	docvalueFields    []any
	scriptFields      []scriptField
	maxBuckets        int // search.max_buckets, read when the search aggregates
	// scrollAll: a scroll's first search, which takes every hit (past
	// the result window) for the scroll's snapshot
	scrollAll        bool
	searched         []string // the indices the search ran on, for its failures
	seqNoPrimaryTerm bool
	version          bool
	trackScores      bool
	minScore         *float64
	totalAsInt       bool
	terminateAfter   int
	collapse         string
	highlight        any
	hl               *hlSpec
	now              int64
	os               bool   // the OpenSearch dialect (OPENSEARCH_DASH_SPEC §0.2)
	phaseTook        bool   // OpenSearch's ?phase_took=true
	sp               *spReq // the search pipeline (os_search_pipeline.go)
}

const esMaxResultWindow = 10000

func parseSearchReq(q *esReq, body map[string]any) (*esSearchReq, error) {
	return parseSearchBody(q, body, q != nil && q.os)
}

// parseSearchBody parses a search body, and q's parameters when q is not
// nil; os selects the OpenSearch dialect's body keys.
func parseSearchBody(q *esReq, body map[string]any, os bool) (*esSearchReq, error) {
	r := &esSearchReq{size: 10, trackTotal: json.Number("10000"), now: time.Now().UnixMilli(), os: os}
	if body == nil {
		body = map[string]any{}
	}
	for k, v := range body {
		switch k {
		case "query":
			r.query = v
		case "post_filter":
			r.postFilter = v
		case "from":
			r.from, _ = strconv.Atoi(scalarString(v))
		case "size":
			r.size, _ = strconv.Atoi(scalarString(v))
		case "sort":
			r.sort = v
		case "_source":
			r.source = sourceFilterOf(nil, v)
		case "track_total_hits":
			r.trackTotal = v
		case "aggs", "aggregations":
			r.aggs, _ = v.(map[string]any)
		case "search_after":
			r.searchAfter, _ = v.([]any)
		case "pit":
			m, _ := v.(map[string]any)
			r.pitID, _ = m["id"].(string)
			if ka, ok := m["keep_alive"].(string); ok {
				r.pitKeepAlive, _ = parseESDuration(ka)
			}
		case "runtime_mappings":
			if os {
				// OpenSearch has derived fields instead (§4.7)
				return nil, esErr(400, "parsing_exception", "Unknown key for a START_OBJECT in [%s].", k).with("line", 1).with("col", 1)
			}
			r.runtime, _ = v.(map[string]any)
		case "derived":
			if !os {
				return nil, esErr(400, "parsing_exception", "Unknown key for a START_OBJECT in [%s].", k).with("line", 1).with("col", 1)
			}
			// OpenSearch's derived fields: {"<name>":{"type","script"}},
			// the shape of a runtime field (OPENSEARCH_DASH_SPEC §4.7)
			m, _ := v.(map[string]any)
			if len(m) > 0 && r.runtime == nil {
				r.runtime = map[string]any{}
			}
			for name, f := range m {
				r.runtime[name] = f
			}
		case "fields":
			r.fields, _ = v.([]any)
		case "docvalue_fields":
			r.docvalueFields, _ = v.([]any)
		case "seq_no_primary_term":
			r.seqNoPrimaryTerm = v == true
		case "version":
			r.version = v == true
		case "track_scores":
			r.trackScores = v == true
		case "min_score":
			f, _ := strconv.ParseFloat(scalarString(v), 64)
			r.minScore = &f
		case "terminate_after":
			r.terminateAfter, _ = strconv.Atoi(scalarString(v))
		case "collapse":
			if m, ok := v.(map[string]any); ok {
				r.collapse, _ = m["field"].(string)
			}
		case "highlight":
			r.highlight = v
			hl, err := parseHighlight(q, v)
			if err != nil {
				return nil, err
			}
			r.hl = hl
		case "script_fields":
			sf, err := parseScriptFields(v)
			if err != nil {
				return nil, err
			}
			r.scriptFields = sf
		case "stored_fields", "timeout", "explain", "profile", "suggest", "indices_boost", "rescore", "stats",
			"_name", "ext", "knn", "rank", "retriever", "slice":
		default:
			return nil, esErr(400, "parsing_exception", "Unknown key for a START_OBJECT in [%s].", k).with("line", 1).with("col", 1)
		}
	}
	if q != nil {
		if v := q.param("from"); v != "" {
			r.from, _ = strconv.Atoi(v)
		}
		if v := q.param("size"); v != "" {
			r.size, _ = strconv.Atoi(v)
		}
		if v := q.param("sort"); v != "" {
			var l []any
			for _, s := range strings.Split(v, ",") {
				l = append(l, s)
			}
			r.sort = l
		}
		if v := q.param("q"); v != "" {
			qs := map[string]any{"query": v}
			if df := q.param("df"); df != "" {
				qs["default_field"] = df
			}
			if op := q.param("default_operator"); op != "" {
				qs["default_operator"] = op
			}
			r.query = map[string]any{"query_string": qs}
		}
		if v, ok := q.params["track_total_hits"]; ok {
			s := strings.Join(v, "")
			switch s {
			case "", "true":
				r.trackTotal = true
			case "false":
				r.trackTotal = false
			default:
				r.trackTotal = json.Number(s)
			}
		}
		if v := q.param("terminate_after"); v != "" {
			r.terminateAfter, _ = strconv.Atoi(v)
		}
		if q.boolParam("rest_total_hits_as_int", false) {
			r.totalAsInt = true
			r.trackTotal = true
		}
		switch st := q.param("search_type"); st {
		case "", "query_then_fetch", "dfs_query_then_fetch":
			r.searchType = st
		default:
			return nil, esErr(400, "illegal_argument_exception", "No search type for [%s]", st)
		}
		if q.boolParam("seq_no_primary_term", false) {
			r.seqNoPrimaryTerm = true
		}
		if q.boolParam("version", false) {
			r.version = true
		}
		if q.boolParam("track_scores", false) {
			r.trackScores = true
		}
		if _, ok := q.params["_source"]; ok || q.param("_source_includes") != "" || q.param("_source_excludes") != "" {
			r.source = sourceFilterOf(q, nil)
		}
	}
	// with script_fields, a hit has no _source unless the request asks
	if len(r.scriptFields) > 0 && body["_source"] == nil && r.source == nil {
		r.source = &sourceFilter{off: true}
	}
	if r.size < 0 {
		return nil, esErr(400, "illegal_argument_exception", "[size] parameter cannot be negative, found [%d]", r.size)
	}
	if r.from < 0 {
		return nil, esErr(400, "illegal_argument_exception", "[from] parameter cannot be negative, found [%d]", r.from)
	}
	if r.from+r.size > esMaxResultWindow {
		return nil, esErr(400, "illegal_argument_exception", "Result window is too large, from + size must be less than or equal to: [%d] but was [%d]. See the scroll api for a more efficient way to request large data sets. This limit can be set by changing the [index.max_result_window] index level setting.", esMaxResultWindow, r.from+r.size)
	}
	var err error
	if r.sortKeys, err = parseSort(r.sort); err != nil {
		return nil, err
	}
	for _, k := range r.sortKeys {
		if k.field == "_shard_doc" && os && r.pitID == "" {
			return nil, esErr(400, "action_request_validation_exception", "Validation Failed: 1: _shard_doc is only supported with point-in-time (PIT). Add a PIT or remove _shard_doc.;")
		}
		if k.field == "_id" && !os { // OpenSearch sorts on _id (OSD's find does)
			e := esErr(400, "illegal_argument_exception", "Fielddata access on the _id field is disallowed, you can re-enable it by updating the dynamic cluster setting: indices.id_field_data.enabled")
			return nil, e
		}
	}
	if len(r.searchAfter) > 0 && len(r.sortKeys) == 0 {
		return nil, esErr(400, "illegal_argument_exception", "Sort must contain at least one field.")
	}
	if len(r.searchAfter) > 0 && len(r.searchAfter) != len(r.sortKeys) {
		return nil, esErr(400, "illegal_argument_exception", "search_after has %d value(s) but sort has %d.", len(r.searchAfter), len(r.sortKeys))
	}
	// validate the query and aggs up front: shards would fail one by one
	if _, err := compileQuery(r.query); err != nil {
		return nil, err
	}
	if r.postFilter != nil {
		if _, err := compileQuery(r.postFilter); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// ---------------- point-in-time ids ----------------

type pitShard struct {
	Index string `json:"x"`
	Shard int    `json:"n"`
	Node  string `json:"d"`
	ID    string `json:"p"`
}

type pitToken struct {
	Indices []string   `json:"i"`
	Shards  []pitShard `json:"s"`
}

func encodePit(t *pitToken) string {
	b, _ := json.Marshal(t)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodePit(id string) (*pitToken, error) {
	b, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(id, "="))
	if err != nil {
		b, err = base64.StdEncoding.DecodeString(id)
	}
	var t pitToken
	if err != nil || json.Unmarshal(b, &t) != nil {
		return nil, esErr(400, "illegal_argument_exception", "invalid id: [%s]", id)
	}
	return &t, nil
}

func pitMissing() *esError {
	return esErr(404, "search_context_missing_exception", "No search context found for id [pit]")
}

// ---------------- the fan-out ----------------

type shardTarget struct {
	index string
	shard int
	node  string // PIT: the node holding the snapshot
	pit   string
}

type shardResult struct {
	t    shardTarget
	ix   int
	resp ESScanResp
	err  error
}

// esHitOut is a merged hit.
type esHitOut struct {
	index string
	hit   ESHit
	sv    []any
	shard int
	pos   int
}

// fanOut runs the shard phase on every target.
func (a *esAPI) fanOut(ctx context.Context, st *esState, targets []shardTarget, r *esSearchReq, size int) ([]shardResult, error) {
	qb, _ := json.Marshal(r.query)
	var sb []byte
	if r.sort != nil {
		sb, _ = json.Marshal(r.sort)
	}
	var rb []byte
	if r.runtime != nil {
		rb, _ = json.Marshal(r.runtime)
	}
	var after []byte
	if len(r.searchAfter) > 0 {
		after, _ = json.Marshal(r.searchAfter)
	}
	out := make([]shardResult, len(targets))
	var wg sync.WaitGroup
	for i, t := range targets {
		def := st.defs[t.index]
		if def == nil {
			out[i] = shardResult{t: t, ix: i, err: indexNotFound(t.index)}
			continue
		}
		mb, _ := json.Marshal(def.Mappings)
		rpc := &ESScanRPC{Shard: ShardKey{t.index, t.shard}, Query: qb, Mapping: mb, Sort: sb, Size: size, After: after,
			PIT: t.pit, Runtime: rb, Now: r.now, ShardIx: i, Stats: r.dfsStats, DFS: r.dfsGather, OS: r.os,
			Restrict: a.secRestrict(ctx, t.index)}
		if r.shardAggs {
			rpc.Aggs, _ = json.Marshal(r.aggs)
		}
		wg.Add(1)
		go func(i int, t shardTarget) {
			defer wg.Done()
			res := shardResult{t: t, ix: i}
			if t.node != "" {
				res.err = a.n.call(ctx, t.node, "esscan", rpc, &res.resp)
			} else {
				res.err = a.n.readCall(ctx, rpc.Shard, readPrimary, "esscan", rpc, &res.resp)
			}
			out[i] = res
		}(i, t)
	}
	wg.Wait()
	for _, r := range out {
		if r.err != nil {
			if strings.Contains(r.err.Error(), "search_context_missing") {
				return nil, pitMissing()
			}
			if strings.Contains(r.err.Error(), "script_exception") || strings.Contains(r.err.Error(), "unsupported painless") {
				return nil, unsupportedScript("runtime or sort script")
			}
			return nil, toESError(r.err)
		}
	}
	return out, nil
}

// targetsFor lists the shards a search reads.
func (a *esAPI) targetsFor(ctx context.Context, st *esState, expr string, o resolveOpts, r *esSearchReq) ([]shardTarget, []string, error) {
	if r != nil && r.pitID != "" {
		t, err := decodePit(r.pitID)
		if err != nil {
			return nil, nil, err
		}
		var ts []shardTarget
		for _, s := range t.Shards {
			if st.defs[s.Index] == nil {
				return nil, nil, pitMissing()
			}
			ts = append(ts, shardTarget{index: s.Index, shard: s.Shard, node: s.Node, pit: s.ID})
		}
		return ts, t.Indices, nil
	}
	names, err := st.resolve(expr, o)
	if err != nil {
		return nil, nil, err
	}
	var ts []shardTarget
	for _, n := range names {
		for s := 0; s < st.indices[n].Shards; s++ {
			ts = append(ts, shardTarget{index: n, shard: s})
		}
	}
	return ts, names, nil
}

// runSearch executes a search over expr and returns the ES response body.
func (a *esAPI) runSearch(ctx context.Context, expr string, o resolveOpts, r *esSearchReq) (map[string]any, error) {
	res, err := a.runSearch1(ctx, expr, o, r)
	if e, ok := err.(*esError); ok && r.os && e.Type == "script_exception" && !e.Coord && len(r.searched) > 0 {
		return nil, a.scriptShardFailures(ctx, e, r.searched)
	}
	return res, err
}

func (a *esAPI) runSearch1(ctx context.Context, expr string, o resolveOpts, r *esSearchReq) (map[string]any, error) {
	start := time.Now()
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	if r.pitID != "" && expr != "" {
		if r.os {
			return nil, esErr(400, "action_request_validation_exception", "Validation Failed: 1: [indices] cannot be used with point in time;")
		}
		return nil, esErr(400, "action_request_validation_exception", "Validation Failed: 1: [indices] cannot be used with point in time. Do not specify any index with point in time.;")
	}
	if r.pitID != "" {
		a.pits.touch(r.pitID)
	}
	targets, names, err := a.targetsFor(ctx, st, expr, o, r)
	r.searched = r.searched[:0]
	for _, t := range targets {
		if !slices.Contains(r.searched, t.index) {
			r.searched = append(r.searched, t.index)
		}
	}
	if err != nil {
		return nil, err
	}
	if err := a.spBegin(ctx, st, names, r); err != nil {
		return nil, err
	}
	{
		var ms []map[string]any
		seen := map[string]bool{}
		for _, t := range targets {
			if !seen[t.index] {
				seen[t.index] = true
				if d := st.defs[t.index]; d != nil {
					ms = append(ms, d.Mappings)
				}
			}
		}
		r.resolveFieldAliases(searchFieldAliases(ms))
	}
	if len(targets) == 0 {
		// ES compiles scripts and runs aggregations per shard: with no
		// shard there is neither, only this (capture: Kibana's Fleet probes)
		hitsObj := map[string]any{"max_score": 0, "hits": []any{}}
		if r.totalAsInt {
			hitsObj["total"] = 0
		} else if tt, ok := r.trackTotal.(bool); !ok || tt {
			hitsObj["total"] = map[string]any{"value": 0, "relation": "eq"}
		}
		resp := map[string]any{"took": time.Since(start).Milliseconds(), "timed_out": false,
			"_shards": map[string]any{"total": 0, "successful": 0, "skipped": 0, "failed": 0}, "hits": hitsObj}
		if r.pitID != "" {
			resp["pit_id"] = r.pitID
		}
		return a.spEnd(r, resp)
	}
	if err := checkScripts(r); err != nil {
		return nil, err
	}
	nTargets := len(targets)
	targets, shardFailures, shardsFailed := a.shardCheckFailures(st, targets, r)
	if len(targets) == 0 && shardsFailed > 0 {
		return nil, allShardsFailedErr(shardFailures)
	}
	if r.searchType == "dfs_query_then_fetch" {
		if r.dfsStats, err = a.dfsRound(ctx, st, targets, r); err != nil {
			return nil, err
		}
	}
	// OpenSearch's terminate_after stops each shard after N docs: the
	// shards return every match, in shard doc order, cut here
	osTerminate := r.os && r.terminateAfter > 0
	r.shardAggs = shardAggsOK(r, func(index string) bool {
		if st.defs[index] == nil {
			return false
		}
		mb, _ := json.Marshal(st.defs[index].Mappings)
		return !noMappings(mb)
	}, targets)
	needAll := len(r.aggs) > 0 && !r.shardAggs || r.postFilter != nil || r.collapse != "" || r.minScore != nil || osTerminate
	size := r.from + r.size
	if needAll || r.scrollAll {
		size = -1
	}
	results, err := a.fanOut(ctx, st, targets, r, size)
	if err != nil {
		return nil, err
	}
	terminatedEarly := false
	if osTerminate {
		for i := range results {
			if hs := results[i].resp.Hits; len(hs) > r.terminateAfter {
				results[i].resp.Hits = hs[:r.terminateAfter]
				terminatedEarly = true
			}
			results[i].resp.Total = int64(len(results[i].resp.Hits))
		}
	}
	var total int64
	var hits []esHitOut
	var shardMax *float64 // the best score of every match (max_score)
	for _, sr := range results {
		total += sr.resp.Total
		if m := sr.resp.MaxScore; m != nil && (shardMax == nil || *m > *shardMax) {
			shardMax = m
		}
		for p, h := range sr.resp.Hits {
			ho := esHitOut{index: sr.t.index, hit: h, shard: sr.ix, pos: p}
			if len(h.Sort) > 0 {
				json.Unmarshal(h.Sort, &ho.sv)
			}
			hits = append(hits, ho)
		}
	}
	var envs map[string]*esCompiled
	compiledFor := func(index string) *esCompiled {
		if envs == nil {
			envs = map[string]*esCompiled{}
		}
		if c := envs[index]; c != nil {
			return c
		}
		mb, _ := json.Marshal(st.defs[index].Mappings)
		if noMappings(mb) {
			var recs []DocRec
			for i := range hits {
				if hits[i].index == index {
					recs = append(recs, hits[i].hit.Doc)
				}
			}
			mb = inferMappings(recs)
		}
		var rb []byte
		if r.runtime != nil {
			rb, _ = json.Marshal(r.runtime)
		}
		c, err := compileFor(mb, nil, nil, rb, r.now)
		if err != nil {
			c, _ = compileFor(mb, nil, nil, nil, r.now)
		}
		envs[index] = c
		return c
	}
	toDoc := func(h *esHitOut) *esDoc {
		var src map[string]any
		if decodeJSONNumber(h.hit.Doc.Source, &src) != nil {
			src = map[string]any{}
		}
		return &esDoc{index: h.index, rec: &h.hit.Doc, src: src, ord: h.pos}
	}
	if r.minScore != nil {
		kept := hits[:0]
		for _, h := range hits {
			if h.hit.Score >= *r.minScore {
				kept = append(kept, h)
			}
		}
		hits = kept
		total = int64(len(hits))
	}
	var aggs map[string]any
	if len(r.aggs) > 0 {
		r.maxBuckets = a.searchMaxBuckets(ctx)
		var parts map[string]*aggPart
		merged := false
		if r.shardAggs {
			parts, merged = mergeShardAggs(results)
		}
		if merged {
			// the shards' parts, merged; the fields as the targets map them
			ac := &aggCtx{now: r.now, maxBuckets: r.maxBuckets, fieldDef: func(field string) *esField {
				for _, t := range targets {
					if f := compiledFor(t.index).env.field(field); f != nil {
						return f
					}
				}
				return nil
			}}
			if aggs, err = ac.render(r.aggs, parts, nil); err != nil {
				return nil, err
			}
		} else if aggs, err = a.docAggs(ctx, st, targets, r, hits, toDoc, compiledFor); err != nil {
			return nil, err
		}
	}
	if r.postFilter != nil {
		pf, _ := compileQuery(r.postFilter)
		kept := hits[:0]
		for i := range hits {
			if ok, _ := pf.match(compiledFor(hits[i].index).env, toDoc(&hits[i])); ok {
				kept = append(kept, hits[i])
			}
		}
		hits = kept
		total = int64(len(hits))
	}
	sort.SliceStable(hits, func(i, j int) bool {
		if len(r.sortKeys) > 0 {
			if c := lessSort(r.sortKeys, hits[i].sv, hits[j].sv); c != 0 {
				return c < 0
			}
		} else if hits[i].hit.Score != hits[j].hit.Score {
			return hits[i].hit.Score > hits[j].hit.Score
		}
		if hits[i].shard != hits[j].shard {
			return hits[i].shard < hits[j].shard
		}
		return hits[i].pos < hits[j].pos
	})
	if len(r.searchAfter) > 0 && needAll {
		kept := hits[:0]
		for _, h := range hits {
			if lessSort(r.sortKeys, h.sv, normalizeAfter(r.searchAfter)) > 0 {
				kept = append(kept, h)
			}
		}
		hits = kept
	}
	if r.collapse != "" {
		seen := map[string]bool{}
		kept := hits[:0]
		for i := range hits {
			vals := compiledFor(hits[i].index).env.docValues(toDoc(&hits[i]), r.collapse)
			key := "\x00null"
			if len(vals) > 0 {
				key = scalarString(vals[0])
			}
			if !seen[key] {
				seen[key] = true
				kept = append(kept, hits[i])
			}
		}
		hits = kept
	}
	if r.terminateAfter > 0 && !r.os && total > int64(r.terminateAfter) {
		total = int64(r.terminateAfter)
	}
	page := hits
	if r.from < len(page) {
		page = page[r.from:]
	} else {
		page = nil
	}
	if len(page) > r.size {
		page = page[:r.size]
	}
	scored := len(r.sortKeys) == 0 || r.trackScores
	for _, k := range r.sortKeys {
		if k.field == "_score" {
			scored = true
		}
	}
	// max_score is the best score of every hit, whatever the page: the
	// shards' maxima, or, when the shards sent every match (post_filter,
	// min_score, collapse, ...: needAll), the best of those kept
	var maxScore any
	if scored && r.size > 0 { // size 0 collects no top docs: null
		if needAll {
			for _, h := range hits {
				if maxScore == nil || h.hit.Score > maxScore.(float64) {
					maxScore = h.hit.Score
				}
			}
		} else if shardMax != nil && len(hits) > 0 {
			maxScore = *shardMax
		}
	}
	outHits := make([]any, 0, len(page))
	for i := range page {
		h := &page[i]
		ho := map[string]any{"_index": h.index, "_id": h.hit.Doc.ID}
		if scored {
			ho["_score"] = h.hit.Score
		} else {
			ho["_score"] = nil
		}
		if src := r.source.apply(h.hit.Doc.Source); src != nil {
			ho["_source"] = src
		}
		if len(h.hit.Matched) > 0 {
			ho["matched_queries"] = h.hit.Matched
		}
		if len(h.hit.Inner) > 0 {
			var inner any
			if decodeJSONNumber(h.hit.Inner, &inner) == nil {
				ho["inner_hits"] = inner
			}
		}
		if len(r.sortKeys) > 0 {
			ho["sort"] = sortOut(r.sortKeys, h.sv, compiledFor(h.index).env)
		}
		if r.seqNoPrimaryTerm {
			ho["_seq_no"], ho["_primary_term"] = esSeq(h.hit.Doc.Seq), h.hit.Doc.Term
		}
		if r.version {
			ho["_version"] = h.hit.Doc.Version
		}
		if len(r.fields) > 0 || len(r.docvalueFields) > 0 || len(r.scriptFields) > 0 {
			env, d := compiledFor(h.index).env, toDoc(h)
			f := hitFields(env, d, r.fields, r.docvalueFields)
			for _, sf := range r.scriptFields {
				if f == nil {
					f = map[string]any{}
				}
				vals := sf.fn(env, d)
				if len(vals) == 0 {
					vals = []any{nil}
				}
				f[sf.name] = sortOutVals(vals)
			}
			if len(f) > 0 {
				ho["fields"] = f
			}
		}
		if r.hl != nil {
			if hm := r.hl.highlightHit(compiledFor(h.index).env, r.query, toDoc(h)); hm != nil {
				ho["highlight"] = hm
			}
		}
		outHits = append(outHits, ho)
	}
	hitsObj := map[string]any{"max_score": maxScore, "hits": outHits}
	switch tt := r.trackTotal.(type) {
	case bool:
		if tt {
			hitsObj["total"] = map[string]any{"value": total, "relation": "eq"}
		}
	default:
		lim, _ := strconv.ParseInt(scalarString(tt), 10, 64)
		if total > lim {
			hitsObj["total"] = map[string]any{"value": lim, "relation": "gte"}
		} else {
			hitsObj["total"] = map[string]any{"value": total, "relation": "eq"}
		}
	}
	if r.totalAsInt {
		if t, ok := hitsObj["total"].(map[string]any); ok {
			hitsObj["total"] = t["value"]
		}
	}
	shardsObj := map[string]any{"total": nTargets, "successful": nTargets - shardsFailed, "skipped": 0, "failed": shardsFailed}
	if shardsFailed > 0 {
		shardsObj["failures"] = shardFailures
	}
	resp := map[string]any{"took": time.Since(start).Milliseconds(), "timed_out": false,
		"_shards": shardsObj, "hits": hitsObj}
	if r.terminateAfter > 0 {
		if r.os {
			resp["terminated_early"] = terminatedEarly
		} else {
			resp["terminated_early"] = total >= int64(r.terminateAfter)
		}
	}
	if r.phaseTook {
		resp["phase_took"] = osPhaseTook{Query: resp["took"].(int64)}
	}
	if aggs != nil {
		if n := countBuckets(aggs); n > r.maxBuckets {
			return nil, tooManyBuckets(r.maxBuckets)
		}
		resp["aggregations"] = aggs
	}
	if r.pitID != "" {
		resp["pit_id"] = r.pitID
	}
	return a.spEnd(r, resp)
}

// dfsRound is the first round of dfs_query_then_fetch: every target
// shard reports the statistics of the query's terms, summed here into the
// corpus-wide statistics the scoring round uses.
func (a *esAPI) dfsRound(ctx context.Context, st *esState, targets []shardTarget, r *esSearchReq) ([]byte, error) {
	gr := *r
	gr.dfsGather, gr.dfsStats = true, nil
	res, err := a.fanOut(ctx, st, targets, &gr, -1)
	if err != nil {
		return nil, err
	}
	g := esGlobalStats{DocCount: map[string]int{}, DF: map[string]int{}, AvgLen: map[string]float64{}}
	for _, sr := range res {
		var s esGlobalStats
		if err := json.Unmarshal(sr.resp.Stats, &s); err != nil {
			return nil, fmt.Errorf("brief: dfs statistics from %s/%d: %w", sr.t.index, sr.t.shard, err)
		}
		for f, n := range s.DocCount {
			g.DocCount[f] += n
		}
		for f, sum := range s.AvgLen {
			g.AvgLen[f] += sum
		}
		for k, n := range s.DF {
			g.DF[k] += n
		}
	}
	for f, sum := range g.AvgLen {
		if n := g.DocCount[f]; n > 0 {
			g.AvgLen[f] = sum / float64(n)
		} else {
			g.AvgLen[f] = 1
		}
	}
	return json.Marshal(g)
}

// checkScripts refuses, before any shard runs, the scripts of r that
// Brief does not know (each shard would fail the same way).
func checkScripts(r *esSearchReq) error {
	for _, k := range r.sortKeys {
		if k.field == "_script" {
			if _, err := compileDocScript(k.script); err != nil {
				return err
			}
		}
	}
	if r.runtime != nil {
		if _, _, err := runtimeFields(r.runtime); err != nil {
			return err
		}
	}
	return nil
}

// sortOut renders sort values as ES does: whole numbers as longs, and a
// missing numeric or date value as the Long.MIN/MAX that sorts it where
// missing says (clients send these back in search_after).
func sortOut(keys []esSortKey, sv []any, env *esEnv) []any {
	out := make([]any, len(sv))
	for i, v := range sv {
		var k esSortKey
		if i < len(keys) {
			k = keys[i]
		}
		switch x := v.(type) {
		case float64:
			if k.field != "_score" && x == float64(int64(x)) && !isFloatSort(k, env) {
				out[i] = int64(x)
			} else {
				out[i] = x
			}
		case nil:
			out[i] = missingSortValue(k, env)
		default:
			out[i] = x
		}
	}
	return out
}

func sortFieldType(k esSortKey, env *esEnv) string {
	if env != nil {
		if f := env.field(k.field); f != nil {
			return f.Type
		}
	}
	return k.unmappedType
}

func isFloatSort(k esSortKey, env *esEnv) bool {
	switch sortFieldType(k, env) {
	case "double", "float", "half_float", "scaled_float":
		return true
	}
	return false
}

// missingSortValue is ES's rendering of a missing sort value.
func missingSortValue(k esSortKey, env *esEnv) any {
	f := &esField{Type: sortFieldType(k, env)}
	if k.field == "_script" && k.scriptType == "number" {
		f.Type = "double"
	}
	if !isNumeric(f) && f.Type != "boolean" {
		return nil
	}
	high := !k.missingFirst != k.desc // sorts last ascending, or first descending
	if isFloatSort(k, env) || f.Type == "double" {
		if high {
			return math.MaxFloat64 // JSON has no infinity
		}
		return -math.MaxFloat64
	}
	if high {
		return int64(math.MaxInt64)
	}
	return int64(math.MinInt64)
}

// normalizeAfter maps the missing-value sentinels in search_after back to
// "missing".
func normalizeAfter(after []any) []any {
	out := make([]any, len(after))
	for i, v := range after {
		f, ok := v.(float64)
		if ok && (f >= 9.2233720368547e18 || f <= -9.2233720368547e18 || math.Abs(f) == math.MaxFloat64) {
			out[i] = nil
			continue
		}
		if s, ok := v.(string); ok && (s == "Infinity" || s == "-Infinity") {
			out[i] = nil
			continue
		}
		out[i] = v
	}
	return out
}

// hitFields is a hit's "fields" section: docvalue_fields as doc values
// (float fields widened from float32), then fields from _source over them,
// as OpenSearch and ES render them when a request names a field in both.
func hitFields(env *esEnv, d *esDoc, fields, docvalueFields []any) map[string]any {
	out := map[string]any{}
	if len(docvalueFields) > 0 {
		out = fieldsOut(env, d, docvalueFields)
		float32Fields(env, out)
	}
	if len(fields) > 0 {
		for k, v := range fieldsOut(env, d, fields) {
			out[k] = v
		}
	}
	return out
}

// fieldsOut is the "fields" (and docvalue_fields) section of a hit.
func fieldsOut(env *esEnv, d *esDoc, specs []any) map[string]any {
	out := map[string]any{}
	for _, s := range specs {
		var pat, format string
		switch x := s.(type) {
		case string:
			pat = x
		case map[string]any:
			pat, _ = x["field"].(string)
			format, _ = x["format"].(string)
		}
		if pat == "" {
			continue
		}
		var paths []string
		if strings.Contains(pat, "*") {
			for p, f := range env.fields {
				if esGlob(pat, p) && f.Type != "object" && f.Type != "nested" && f.Type != "alias" {
					paths = append(paths, p)
				}
			}
			for p := range env.runtime {
				if esGlob(pat, p) {
					paths = append(paths, p)
				}
			}
			sort.Strings(paths)
		} else {
			paths = []string{pat}
		}
		for _, p := range paths {
			f := env.field(p)
			if f == nil {
				continue
			}
			vals := env.docValues(d, p)
			if len(vals) == 0 {
				continue
			}
			var rendered []any
			for _, v := range vals {
				switch f.Type {
				case "date", "date_nanos":
					ms, _ := v.(float64)
					rendered = append(rendered, formatDateAs(int64(ms), orDefault(format, f.Format), time.UTC))
				case "long", "integer", "short", "byte", "unsigned_long":
					fv, _ := v.(float64)
					rendered = append(rendered, int64(fv))
				default:
					rendered = append(rendered, v)
				}
			}
			out[p] = rendered
		}
	}
	return out
}

// ---------------- handlers ----------------

func (a *esAPI) search(q *esReq) error {
	if _, ok := q.params["phase_took"]; ok && !q.os {
		return esErr(400, "illegal_argument_exception", "request [%s] contains unrecognized parameter: [phase_took]", q.r.URL.Path)
	}
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	if q.os {
		if err := osRejectRuntime(q.body, body); err != nil {
			return err
		}
	}
	sp, err := a.spResolve(q.ctx, q, body)
	if err != nil {
		return err
	}
	r, err := parseSearchReq(q, body)
	if err != nil {
		return err
	}
	r.sp = sp
	r.phaseTook = q.os && q.param("phase_took") == "true"
	if sc := q.param("scroll"); sc != "" {
		return a.startScroll(q, r, sc)
	}
	res, err := a.runSearch(q.ctx, q.vars["index"], q.resolveOpts(false, true), r)
	if err != nil {
		return err
	}
	if wantsBriefSearch(q.r) {
		return briefSearchOut(q, res)
	}
	return q.ok(osSearchOut(q, res))
}

// wantsBriefSearch: the client is one of brief's own and asks for a
// BriefSearchResp.
func wantsBriefSearch(r *http.Request) bool {
	return strings.Contains(r.Header.Get("Accept"), BriefSearchContentType)
}

// briefSearchOut answers a search as a BriefSearchResp: each hit's
// title, url and snippet (the web demo's, around the q= query's terms),
// not its source.
func briefSearchOut(q *esReq, res map[string]any) error {
	out := BriefSearchResp{TotalRelation: "eq"}
	switch t := res["took"].(type) {
	case int64:
		out.TookMS = t
	case int:
		out.TookMS = int64(t)
	case float64:
		out.TookMS = int64(t)
	}
	hits, _ := res["hits"].(map[string]any)
	switch t := hits["total"].(type) {
	case map[string]any:
		out.Total = toInt64(t["value"])
		if rel, ok := t["relation"].(string); ok {
			out.TotalRelation = rel
		}
	case nil:
	default:
		out.Total = toInt64(t)
	}
	terms := queryTerms(q.param("q"))
	list, _ := hits["hits"].([]any)
	for _, h := range list {
		m, _ := h.(map[string]any)
		if m == nil {
			continue
		}
		bh := BriefSearchHit{}
		bh.Index, _ = m["_index"].(string)
		bh.ID, _ = m["_id"].(string)
		bh.Score, _ = m["_score"].(float64)
		var src map[string]any
		switch x := m["_source"].(type) {
		case json.RawMessage:
			src, _ = decodeSource(x)
		case map[string]any:
			src = x
		}
		dr := toResult(bh.Index, bh.ID, src, terms)
		bh.Title, bh.URL, bh.Snippet = dr.Title, dr.URL, dr.Snippet
		out.Hits = append(out.Hits, bh)
	}
	b, err := out.MarshalMsg(nil)
	if err != nil {
		return err
	}
	q.w.Header().Set("Content-Type", BriefSearchContentType)
	q.w.WriteHeader(200)
	if q.r.Method != http.MethodHead {
		q.w.Write(b)
	}
	return nil
}

// toInt64 is a JSON-ish number as an int64.
func toInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	case uint64:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	}
	return 0
}

func (a *esAPI) count(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	for k := range body {
		if k != "query" {
			return esErr(400, "parsing_exception", "request does not support [%s]", k)
		}
	}
	r, err := parseSearchReq(q, map[string]any{"query": body["query"], "size": 0, "track_total_hits": true})
	if err != nil {
		return err
	}
	r.size, r.from = 0, 0
	res, err := a.runSearch(q.ctx, q.vars["index"], q.resolveOpts(false, true), r)
	if err != nil {
		return err
	}
	total := res["hits"].(map[string]any)["total"].(map[string]any)["value"]
	return q.ok(map[string]any{"count": total, "_shards": res["_shards"]})
}

// esScanHit is a matching document from scanAll.
type esScanHit struct {
	index string
	Doc   DocRec
}

// scanAll returns every doc of names matching sreq["query"].
func (a *esAPI) scanAll(ctx context.Context, st *esState, names []string, sreq map[string]any) ([]esScanHit, error) {
	r, err := parseSearchReq(nil, sreq)
	if err != nil {
		return nil, err
	}
	var ts []shardTarget
	for _, n := range names {
		for s := 0; s < st.indices[n].Shards; s++ {
			ts = append(ts, shardTarget{index: n, shard: s})
		}
	}
	results, err := a.fanOut(ctx, st, ts, r, -1)
	if err != nil {
		return nil, err
	}
	var out []esScanHit
	for _, sr := range results {
		for _, h := range sr.resp.Hits {
			out = append(out, esScanHit{index: sr.t.index, Doc: h.Doc})
		}
	}
	return out, nil
}

func (a *esAPI) countDocs(ctx context.Context, st *esState, index string) (int, error) {
	r := &esSearchReq{size: 0, trackTotal: true, now: time.Now().UnixMilli()}
	var ts []shardTarget
	for s := 0; s < st.indices[index].Shards; s++ {
		ts = append(ts, shardTarget{index: index, shard: s})
	}
	results, err := a.fanOut(ctx, st, ts, r, 0)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, sr := range results {
		n += int(sr.resp.Total)
	}
	return n, nil
}

func (a *esAPI) msearch(q *esReq) error {
	start := time.Now()
	sc := bufio.NewScanner(bytes.NewReader(q.body))
	sc.Buffer(make([]byte, 1<<20), int(a.cfg.MaxBody)+1)
	var lines [][]byte
	for sc.Scan() {
		if b := bytes.TrimSpace(sc.Bytes()); len(b) > 0 {
			lines = append(lines, append([]byte(nil), b...))
		}
	}
	if len(lines)%2 != 0 {
		return esErr(400, "illegal_argument_exception", "The msearch request must be terminated by a newline [\\n]")
	}
	type item struct {
		header map[string]any
		body   map[string]any
	}
	var items []item
	for i := 0; i < len(lines); i += 2 {
		var h, b map[string]any
		if err := decodeJSONNumber(lines[i], &h); err != nil {
			return parseErr(err)
		}
		if err := decodeJSONNumber(lines[i+1], &b); err != nil {
			return parseErr(err)
		}
		if q.os {
			if err := osRejectRuntime(lines[i+1], b); err != nil {
				return err
			}
		}
		items = append(items, item{h, b})
	}
	out := make([]any, len(items))
	var wg sync.WaitGroup
	for i, it := range items {
		wg.Add(1)
		go func() {
			defer wg.Done()
			expr := q.vars["index"]
			switch x := it.header["index"].(type) {
			case string:
				expr = x
			case []any:
				var parts []string
				for _, p := range x {
					parts = append(parts, scalarString(p))
				}
				expr = strings.Join(parts, ",")
			}
			o := q.resolveOpts(false, true)
			if v, ok := it.header["ignore_unavailable"].(bool); ok {
				o.ignoreUnavailable = v
			}
			if v, ok := it.header["allow_no_indices"].(bool); ok {
				o.allowNoIndices = v
			}
			if ew, ok := it.header["expand_wildcards"].(string); ok {
				o.open, o.hidden = false, false
				for _, w := range strings.Split(ew, ",") {
					switch w {
					case "open", "closed":
						o.open = true
					case "hidden":
						o.hidden = true
					case "all":
						o.open, o.hidden = true, true
					}
				}
			}
			sp, err := a.spResolve(q.ctx, nil, it.body)
			var r *esSearchReq
			if err == nil {
				r, err = parseSearchBody(nil, it.body, q.os)
			}
			if err == nil {
				r.sp = sp
			}
			if err == nil && q.boolParam("rest_total_hits_as_int", false) {
				r.totalAsInt, r.trackTotal = true, true
			}
			var res map[string]any
			if err == nil {
				expr, err = a.secItem(q, "indices:data/read/search", expr)
			}
			if err == nil {
				res, err = a.runSearch(q.ctx, expr, o, r)
			}
			if err != nil {
				e := toESError(err)
				out[i] = map[string]any{"error": e.body()["error"], "status": e.Status}
				return
			}
			res["status"] = 200
			out[i] = osSearchOut(q, res)
		}()
	}
	wg.Wait()
	return q.ok(osOrdered{m: map[string]any{"took": time.Since(start).Milliseconds(), "responses": out}, order: []string{"took", "responses"}})
}

// ---------------- PIT ----------------

func (a *esAPI) openPIT(q *esReq) error {
	ka := q.param("keep_alive")
	if ka == "" {
		return esErr(400, "action_request_validation_exception", "Validation Failed: 1: [keep_alive] is not specified;")
	}
	ttl, err := parseESDuration(ka)
	if err != nil {
		return esErr(400, "illegal_argument_exception", "failed to parse [keep_alive] with value [%s]", ka)
	}
	e, n, err := a.openPitToken(q, ttl)
	if err != nil {
		return err
	}
	return q.ok(map[string]any{"id": e.id, "_shards": map[string]any{"total": n, "successful": n, "skipped": 0, "failed": 0}})
}

func (a *esAPI) closePIT(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	id, _ := body["id"].(string)
	tok, err := decodePit(id)
	if err != nil {
		return err
	}
	freed, _ := a.closePitToken(q.ctx, tok)
	a.pits.remove(id)
	if freed == 0 && len(tok.Shards) > 0 {
		return q.json(404, map[string]any{"succeeded": true, "num_freed": 0})
	}
	return q.ok(map[string]any{"succeeded": true, "num_freed": freed})
}

// ---------------- scroll ----------------

// esScroll holds a scroll's remaining hits (computed at start: a scroll
// is a snapshot of its first search).
type esScroll struct {
	resp    map[string]any // the full result, hits included
	hits    []any
	pos     int
	size    int
	ttl     time.Duration
	expiry  time.Time
	asInt   bool
	total   any
	shards  any
	started time.Time
	max     any // the query's max_score: every page carries it, as in OpenSearch and ES
}

type esScrollTable struct {
	mu sync.Mutex
	m  map[string]*esScroll
}

func newESScrollTable() *esScrollTable { return &esScrollTable{m: map[string]*esScroll{}} }

func (a *esAPI) startScroll(q *esReq, r *esSearchReq, keep string) error {
	ttl, err := parseESDuration(keep)
	if err != nil {
		return esErr(400, "illegal_argument_exception", "failed to parse [scroll] with value [%s]", keep)
	}
	size := r.size
	// every hit: a scroll pages through all of them, however many
	r.from, r.size, r.scrollAll = 0, math.MaxInt32, true
	if r.trackTotal != false {
		r.trackTotal = true
	}
	res, err := a.runSearch(q.ctx, q.vars["index"], q.resolveOpts(false, true), r)
	if err != nil {
		return err
	}
	hobj := res["hits"].(map[string]any)
	all, _ := hobj["hits"].([]any)
	s := &esScroll{hits: all, size: size, ttl: ttl, expiry: time.Now().Add(ttl), max: hobj["max_score"]}
	id := base64.RawURLEncoding.EncodeToString([]byte("brief-scroll:" + randomHex(12)))
	a.scroll.mu.Lock()
	a.scroll.m[id] = s
	a.scroll.mu.Unlock()
	page := all[:min(size, len(all))]
	s.pos = len(page)
	hobj["hits"] = page
	res["_scroll_id"] = id
	return q.ok(osSearchOut(q, res))
}

func (a *esAPI) scrollNext(q *esReq) error {
	body, _ := q.bodyMap()
	id := q.vars["id"]
	if s, ok := body["scroll_id"].(string); ok {
		id = s
	}
	if id == "" {
		id = q.param("scroll_id")
	}
	a.scroll.mu.Lock()
	s := a.scroll.m[id]
	now := time.Now()
	for k, x := range a.scroll.m {
		if now.After(x.expiry) {
			delete(a.scroll.m, k)
		}
	}
	if s != nil && now.After(s.expiry) {
		s = nil
	}
	if s != nil {
		if ka, ok := body["scroll"].(string); ok {
			if d, err := parseESDuration(ka); err == nil {
				s.ttl = d
			}
		}
		s.expiry = now.Add(s.ttl)
	}
	a.scroll.mu.Unlock()
	if s == nil {
		return esErr(404, "search_context_missing_exception", "No search context found for id [%s]", id)
	}
	a.scroll.mu.Lock()
	end := min(s.pos+s.size, len(s.hits))
	page := s.hits[s.pos:end]
	s.pos = end
	a.scroll.mu.Unlock()
	var total any = map[string]any{"value": len(s.hits), "relation": "eq"}
	if q.boolParam("rest_total_hits_as_int", false) {
		total = len(s.hits)
	}
	return q.ok(osSearchOut(q, map[string]any{"_scroll_id": id, "took": 0, "timed_out": false,
		"_shards": map[string]any{"total": 1, "successful": 1, "skipped": 0, "failed": 0},
		"hits":    map[string]any{"total": total, "max_score": s.max, "hits": page}}))
}

func (a *esAPI) clearScroll(q *esReq) error {
	body, _ := q.bodyMap()
	var ids []string
	if id := q.vars["id"]; id != "" {
		ids = strings.Split(id, ",")
	}
	for _, x := range asList(body["scroll_id"]) {
		if s, ok := x.(string); ok {
			ids = append(ids, s)
		}
	}
	freed := 0
	a.scroll.mu.Lock()
	for _, id := range ids {
		if id == "_all" {
			freed += len(a.scroll.m)
			a.scroll.m = map[string]*esScroll{}
			continue
		}
		if a.scroll.m[id] != nil {
			delete(a.scroll.m, id)
			freed++
		}
	}
	a.scroll.mu.Unlock()
	if freed == 0 && len(ids) > 0 {
		return q.json(404, map[string]any{"succeeded": true, "num_freed": 0})
	}
	return q.ok(map[string]any{"succeeded": true, "num_freed": freed})
}

// ---------------- field_caps, terms_enum ----------------

// esMetaCaps is ES 9.5's field_caps entry for each metadata field:
// type, searchable, aggregatable.
var esMetaCaps = map[string]struct {
	typ                    string
	searchable, aggregable bool
}{
	"_data_stream_timestamp": {"_data_stream_timestamp", false, false},
	"_doc_count":             {"integer", false, false},
	"_feature":               {"_feature", false, false},
	"_field_names":           {"_field_names", true, false},
	"_id":                    {"_id", true, false},
	"_ignored":               {"_ignored", true, true},
	"_ignored_source":        {"_ignored_source", false, false},
	"_index":                 {"_index", true, true},
	"_index_mode":            {"_index_mode", true, true},
	"_inference_fields":      {"_inference_fields", false, false},
	"_nested_path":           {"_nested_path", true, false},
	"_routing":               {"_routing", true, false},
	"_seq_no":                {"_seq_no", true, true},
	"_source":                {"_source", false, false},
	"_tier":                  {"keyword", true, true},
	"_version":               {"_version", false, true},
}

func aggregatable(t string) bool {
	switch t {
	case "text", "match_only_text", "object", "nested", "binary", "search_as_you_type", "semantic_text":
		return false
	}
	return true
}

func searchable(t string) bool { return t != "object" && t != "nested" }

func (a *esAPI) fieldCaps(q *esReq) error {
	if err := osFieldCapsParams(q); err != nil {
		return err
	}
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	var pats []string
	if f := q.param("fields"); f != "" {
		pats = strings.Split(f, ",")
	}
	for _, f := range asList(body["fields"]) {
		if s, ok := f.(string); ok {
			pats = append(pats, s)
		}
	}
	if len(pats) == 0 {
		return esErr(400, "action_request_validation_exception", "Validation Failed: 1: no fields specified;")
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, true))
	if err != nil {
		return err
	}
	var rtFields map[string]*esField
	if rm, ok := body["runtime_mappings"].(map[string]any); ok {
		rtFields, _, _ = runtimeFields(rm)
	}
	type capKey struct{ field, typ string }
	caps := map[capKey][]string{} // -> indices
	fieldTypes := map[string]map[string]bool{}
	meta := map[string]bool{}
	add := func(field, typ, index string, isMeta bool) {
		k := capKey{field, typ}
		caps[k] = append(caps[k], index)
		if fieldTypes[field] == nil {
			fieldTypes[field] = map[string]bool{}
		}
		fieldTypes[field][typ] = true
		if isMeta {
			meta[field] = true
		}
	}
	for _, n := range names {
		table := esFieldTable(st.defs[n].Mappings)
		parents := map[string]bool{}
		for p, f := range table {
			if matchAny(pats, p) && f.Type != "alias" {
				add(p, f.Type, n, false)
				// ES also lists the object fields that contain a match
				for i := strings.LastIndex(p, "."); i > 0; i = strings.LastIndex(p[:i], ".") {
					if pf := table[p[:i]]; pf != nil && (pf.Type == "object" || pf.Type == "nested") && !matchAny(pats, p[:i]) {
						parents[p[:i]] = true
					}
				}
			}
		}
		for p := range parents {
			add(p, table[p].Type, n, false)
		}
		for p, f := range rtFields {
			if matchAny(pats, p) {
				add(p, f.Type, n, false)
			}
		}
		for p, c := range esMetaCaps {
			if matchAny(pats, p) {
				add(p, c.typ, n, true)
			}
		}
	}
	fields := map[string]any{}
	for f, types := range fieldTypes {
		fm := map[string]any{}
		for t := range types {
			idx := caps[capKey{f, t}]
			c := map[string]any{"type": t, "metadata_field": meta[f], "searchable": searchable(t),
				"aggregatable": aggregatable(t), "inference": false}
			if mc, ok := esMetaCaps[f]; ok {
				c["searchable"], c["aggregatable"] = mc.searchable, mc.aggregable
			}
			if len(types) > 1 {
				sort.Strings(idx)
				c["indices"] = idx
			}
			fm[t] = c
		}
		fields[f] = fm
	}
	if q.os {
		osFieldCaps(fields)
	}
	if names == nil {
		names = []string{}
	}
	return q.ok(map[string]any{"indices": names, "fields": fields})
}

func (a *esAPI) termsEnum(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	field, _ := body["field"].(string)
	if field == "" {
		return esErr(400, "action_request_validation_exception", "Validation Failed: 1: field cannot be null;")
	}
	prefix := scalarString(body["string"])
	ci := body["case_insensitive"] == true
	size := 10
	if v, ok := body["size"]; ok {
		size, _ = strconv.Atoi(scalarString(v))
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], resolveOpts{open: true, ignoreUnavailable: true, allowNoIndices: true})
	if err != nil {
		return err
	}
	sreq := map[string]any{}
	if f, ok := body["index_filter"]; ok {
		sreq["query"] = f
	}
	hits, err := a.scanAll(q.ctx, st, names, sreq)
	if err != nil {
		return err
	}
	set := map[string]bool{}
	envs := map[string]*esEnv{}
	for _, h := range hits {
		env := envs[h.index]
		if env == nil {
			env = &esEnv{fields: esFieldTable(st.defs[h.index].Mappings)}
			envs[h.index] = env
		}
		f := env.field(field)
		if f == nil || f.Type != "keyword" && f.Type != "constant_keyword" && f.Type != "version" && f.Type != "ip" && f.Type != "boolean" {
			continue
		}
		var src map[string]any
		decodeJSONNumber(h.Doc.Source, &src)
		d := &esDoc{index: h.index, rec: &h.Doc, src: src}
		for _, v := range env.docValues(d, field) {
			s := scalarString(v)
			if ci && strings.HasPrefix(strings.ToLower(s), strings.ToLower(prefix)) || strings.HasPrefix(s, prefix) {
				set[s] = true
			}
		}
	}
	terms := sortedStrings(set)
	if len(terms) > size {
		terms = terms[:size]
	}
	if terms == nil {
		terms = []string{}
	}
	n := 0
	for _, x := range names {
		n += st.indices[x].Shards
	}
	return q.ok(map[string]any{"_shards": map[string]any{"total": n, "successful": n, "failed": 0}, "terms": terms, "complete": true})
}

// ---------------- async search ----------------

type esAsync struct {
	id      string
	start   time.Time
	done    chan struct{}
	res     map[string]any
	err     error
	expiry  time.Time
	keep    time.Duration
	endTime time.Time
}

func (a *esAPI) asyncSubmit(q *esReq) error {
	if q.os {
		return osAsyncSearch(q)
	}
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	r, err := parseSearchReq(q, body)
	if err != nil {
		return err
	}
	wait, err := q.durParam("wait_for_completion_timeout", time.Second)
	if err != nil {
		return err
	}
	keep, err := q.durParam("keep_alive", 5*24*time.Hour)
	if err != nil {
		return err
	}
	x := &esAsync{id: base64.RawURLEncoding.EncodeToString([]byte("brief-async:" + randomHex(12))), start: time.Now(),
		done: make(chan struct{}), keep: keep, expiry: time.Now().Add(keep)}
	expr, o := q.vars["index"], q.resolveOpts(false, true)
	go func() {
		ctx, cancel := a.n.lifeCtx(5 * time.Minute)
		defer cancel()
		x.res, x.err = a.runSearch(ctx, expr, o, r)
		x.endTime = time.Now()
		close(x.done)
	}()
	select {
	case <-x.done:
	case <-time.After(wait):
	case <-q.ctx.Done():
	}
	a.asyncMu.Lock()
	for id, y := range a.async {
		if time.Now().After(y.expiry) {
			delete(a.async, id)
		}
	}
	keepOnCompletion := q.boolParam("keep_on_completion", false)
	finished := isClosed(x.done)
	if !finished || keepOnCompletion {
		a.async[x.id] = x
	}
	a.asyncMu.Unlock()
	if finished && x.err != nil {
		return x.err
	}
	setAsyncHeaders(q.w.Header(), x, !finished || keepOnCompletion)
	return q.ok(a.asyncBody(x, !finished || keepOnCompletion))
}

// setAsyncHeaders sets the headers Kibana reads an async search's state
// from (capture): is-running as a structured-field boolean, and the id
// when the search is kept.
func setAsyncHeaders(h http.Header, x *esAsync, withID bool) {
	running := "?0"
	if !isClosed(x.done) {
		running = "?1"
	}
	h.Set("X-Elasticsearch-Async-Is-Running", running)
	if withID {
		h.Set("X-Elasticsearch-Async-Id", x.id)
	}
}

func isClosed(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func (a *esAPI) asyncBody(x *esAsync, withID bool) map[string]any {
	running := !isClosed(x.done)
	b := map[string]any{"is_partial": running, "is_running": running, "start_time_in_millis": x.start.UnixMilli(),
		"expiration_time_in_millis": x.expiry.UnixMilli()}
	if withID {
		b["id"] = x.id
	}
	if running {
		b["response"] = map[string]any{"took": time.Since(x.start).Milliseconds(), "timed_out": false, "num_reduce_phases": 0,
			"_shards": map[string]any{"total": 0, "successful": 0, "skipped": 0, "failed": 0},
			"hits":    map[string]any{"total": map[string]any{"value": 0, "relation": "gte"}, "max_score": nil, "hits": []any{}}}
		return b
	}
	b["completion_time_in_millis"] = x.endTime.UnixMilli()
	if x.err != nil {
		e := toESError(x.err)
		b["error"] = e.object()
		b["is_partial"] = true
		return b
	}
	b["response"] = x.res
	return b
}

func (a *esAPI) asyncLookup(id string) (*esAsync, error) {
	a.asyncMu.Lock()
	defer a.asyncMu.Unlock()
	x := a.async[id]
	if x == nil || time.Now().After(x.expiry) {
		delete(a.async, id)
		return nil, esErr(404, "resource_not_found_exception", "%s", id)
	}
	return x, nil
}

func (a *esAPI) asyncGet(q *esReq) error {
	if q.os {
		return osAsyncSearch(q)
	}
	x, err := a.asyncLookup(q.vars["id"])
	if err != nil {
		return err
	}
	if wait, err := q.durParam("wait_for_completion_timeout", 0); err == nil && wait > 0 {
		select {
		case <-x.done:
		case <-time.After(wait):
		case <-q.ctx.Done():
		}
	}
	if ka, err := q.durParam("keep_alive", 0); err == nil && ka > 0 {
		a.asyncMu.Lock()
		x.keep, x.expiry = ka, time.Now().Add(ka)
		a.asyncMu.Unlock()
	}
	setAsyncHeaders(q.w.Header(), x, true)
	return q.ok(a.asyncBody(x, true))
}

func (a *esAPI) asyncStatus(q *esReq) error {
	if q.os {
		return osAsyncSearch(q)
	}
	x, err := a.asyncLookup(q.vars["id"])
	if err != nil {
		return err
	}
	running := !isClosed(x.done)
	b := map[string]any{"id": x.id, "is_running": running, "is_partial": running, "start_time_in_millis": x.start.UnixMilli(),
		"expiration_time_in_millis": x.expiry.UnixMilli()}
	if !running {
		b["completion_status"] = 200
		if x.err != nil {
			b["completion_status"] = toESError(x.err).Status
		}
		if x.res != nil {
			b["_shards"] = x.res["_shards"]
		}
	}
	return q.ok(b)
}

func (a *esAPI) asyncDelete(q *esReq) error {
	if q.os {
		return osAsyncSearch(q)
	}
	a.asyncMu.Lock()
	_, ok := a.async[q.vars["id"]]
	delete(a.async, q.vars["id"])
	a.asyncMu.Unlock()
	if !ok {
		return esErr(404, "resource_not_found_exception", "%s", q.vars["id"])
	}
	return q.ack()
}

// scriptField is a script_fields entry: each hit's fields.<name> holds
// the script's values.
type scriptField struct {
	name string
	fn   docScript
}

// parseScriptFields compiles a search's script_fields; a script that does
// not compile fails the search.
func parseScriptFields(v any) ([]scriptField, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, esErr(400, "parsing_exception", "[script_fields] must be an object")
	}
	var out []scriptField
	for _, name := range sortedKeys(m) {
		body, ok := m[name].(map[string]any)
		if !ok || body["script"] == nil {
			return nil, esErr(400, "parsing_exception", "Expected [script] for script field [%s]", name)
		}
		fn, err := compileDocScript(body["script"])
		if err != nil {
			return nil, err
		}
		out = append(out, scriptField{name: name, fn: fn})
	}
	return out, nil
}

// sortOutVals renders script values as OpenSearch does: whole numbers as
// longs.
func sortOutVals(vals []any) []any {
	out := make([]any, len(vals))
	for i, v := range vals {
		if f, ok := v.(float64); ok && f == math.Trunc(f) && math.Abs(f) < 1<<53 {
			v = int64(f)
		}
		out[i] = v
	}
	return out
}
