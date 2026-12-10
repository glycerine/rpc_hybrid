package brief

import (
	"context"
	"strconv"
	"strings"
	"time"
)

// _reindex copies the documents of source indices matching a query into
// a destination index, optionally through an update script (the
// Painless update context: ctx._source, ctx.op "noop" or "delete"), as
// OpenSearch does. With wait_for_completion=false it runs as a task
// that GET /_tasks/{id} reports; OSD's saved objects migration uses that
// form. Reindex from a remote cluster, slices and throttling are not
// served (requests_per_second is accepted and ignored). Like
// update_by_query, it gathers the matching documents first, then writes
// them in one batch.

func (a *esAPI) reindexHandler(q *esReq) error {
	if err := noIdemKey(q); err != nil {
		return err
	}
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	src, _ := body["source"].(map[string]any)
	dst, _ := body["dest"].(map[string]any)
	if src != nil && src["remote"] != nil {
		return esErr(400, "illegal_argument_exception", "brief: reindex from a remote cluster is not supported")
	}
	destIndex, _ := dst["index"].(string)
	var problems []string
	if src == nil || src["index"] == nil {
		problems = append(problems, "use _all if you really want to copy from all existing indexes")
	}
	if destIndex == "" {
		problems = append(problems, "index must be specified")
	}
	if len(problems) > 0 {
		var sb strings.Builder
		sb.WriteString("Validation Failed: ")
		for i, p := range problems {
			sb.WriteString(strconv.Itoa(i+1) + ": " + p + ";")
		}
		return esErr(400, "action_request_validation_exception", "%s", sb.String())
	}
	var expr string
	switch x := src["index"].(type) {
	case string:
		expr = x
	case []any:
		var parts []string
		for _, v := range x {
			parts = append(parts, scalarString(v))
		}
		expr = strings.Join(parts, ",")
	}
	conflicts := q.param("conflicts")
	if c, ok := body["conflicts"].(string); ok {
		conflicts = c
	}
	maxDocs, err := q.intParam("max_docs", 0)
	if err != nil {
		return err
	}
	for _, k := range []string{"max_docs", "size"} { // size: the old name
		if v, ok := body[k]; ok {
			maxDocs, _ = strconv.Atoi(scalarString(v))
		}
	}
	opType, _ := dst["op_type"].(string)
	o := q.resolveOpts(false, true)
	// resolve now, so a missing source index fails the request itself
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	if _, err := st.resolve(expr, o); err != nil {
		return err
	}
	run := func(ctx context.Context) (map[string]any, error) {
		return a.reindex(ctx, expr, o, src, destIndex, opType, body["script"], conflicts, maxDocs)
	}
	if !q.boolParam("wait_for_completion", true) {
		id := a.tasks.startDesc("indices:data/write/reindex", "reindex from ["+expr+"] to ["+destIndex+"]", run)
		return q.ok(map[string]any{"task": id})
	}
	res, err := run(q.ctx)
	if err != nil {
		return err
	}
	return q.ok(res)
}

func (a *esAPI) reindex(ctx context.Context, expr string, o resolveOpts, src map[string]any, destIndex, opType string, script any, conflicts string, maxDocs int) (map[string]any, error) {
	start := time.Now()
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	names, err := st.resolve(expr, o)
	if err != nil {
		return nil, err
	}
	sreq := map[string]any{"query": src["query"]}
	if sreq["query"] == nil {
		sreq["query"] = map[string]any{"match_all": map[string]any{}}
	}
	hits, err := a.scanAll(ctx, st, names, sreq)
	if err != nil {
		return nil, err
	}
	if maxDocs > 0 && len(hits) > maxDocs {
		hits = hits[:maxDocs]
	}
	var filter *sourceFilter
	if sf, ok := src["_source"]; ok {
		filter = sourceFilterOf(nil, sf)
	}
	op := OpIndex
	if opType == "create" {
		op = OpCreate
	}
	var items []*esWriteItem
	noops := 0
	for i := range hits {
		h := &hits[i]
		var doc map[string]any
		if filter != nil {
			doc, _ = filter.applyMap(h.Doc.Source)
		} else if err := decodeJSONNumber(h.Doc.Source, &doc); err != nil {
			continue
		}
		if doc == nil {
			doc = map[string]any{}
		}
		it := &esWriteItem{op: op, target: destIndex, id: h.Doc.ID, source: doc}
		if script != nil {
			out, sop, e := runUpdateScript(script, doc, &h.Doc, false)
			if e != nil {
				return nil, e
			}
			switch sop {
			case "none", "noop":
				noops++
				continue
			case "delete":
				it.op, it.source = OpDelete, nil
			default:
				it.source = out
			}
		}
		items = append(items, it)
	}
	if err := a.writeItems(ctx, items); err != nil {
		return nil, err
	}
	created, updated, deleted, conflictsN := 0, 0, 0, 0
	failures := []any{}
	for _, it := range items {
		switch {
		case it.err == nil && it.op == OpDelete:
			deleted++
		case it.err == nil && it.res.Result == ResultCreated:
			created++
		case it.err == nil:
			updated++
		case it.err.Status == 409:
			conflictsN++
			if conflicts != "proceed" {
				failures = append(failures, map[string]any{"index": it.index, "id": it.id, "cause": it.err.object(), "status": 409})
			}
		default:
			failures = append(failures, map[string]any{"index": it.index, "id": it.id, "cause": it.err.object(), "status": it.err.Status})
		}
	}
	return map[string]any{"took": time.Since(start).Milliseconds(), "timed_out": false, "total": len(hits),
		"updated": updated, "created": created, "deleted": deleted, "batches": 1, "version_conflicts": conflictsN,
		"noops": noops, "retries": map[string]any{"bulk": 0, "search": 0}, "throttled_millis": 0,
		"requests_per_second": -1.0, "throttled_until_millis": 0, "failures": failures}, nil
}
