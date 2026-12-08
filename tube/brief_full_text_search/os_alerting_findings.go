package brief

import (
	"context"
	"encoding/json"
	"strings"
)

// Findings (the alerting plugin's document-level results): a saved
// doc-level monitor's run writes one finding per new document any of its
// queries matched, triggered or not, into the finding history index
// behind .opensearch-alerting-finding-history-write; an alert on a
// document names its finding in finding_ids. GET
// /_plugins/_alerting/findings/_search answers them with their documents.

const alertFindingAlias = ".opensearch-alerting-finding-history-write"

func alertFindingMapping() map[string]any {
	var m map[string]any
	json.Unmarshal([]byte(`{"dynamic":"strict","_meta":{"schema_version":4},"properties":{
"correlated_doc_ids":{"type":"text","fields":{"keyword":{"type":"keyword"}},"analyzer":"whitespace"},
"execution_id":{"type":"keyword"},"id":{"type":"keyword"},"index":{"type":"keyword"},
"monitor_id":{"type":"keyword"},"monitor_name":{"type":"keyword"},
"queries":{"type":"nested","properties":{"fields":{"type":"text"},"id":{"type":"keyword"},"name":{"type":"keyword"},
 "query":{"type":"text"},"query_field_names":{"type":"keyword"},"tags":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}},
"related_doc_ids":{"type":"text","fields":{"keyword":{"type":"keyword"}}},
"schema_version":{"type":"integer"},"timestamp":{"type":"long"}}}`), &m)
	return m
}

// alertFindingIdx is the finding history index of the alerting clock's
// day, behind the write alias.
func (a *esAPI) alertFindingIdx() *plgIndex {
	if st, err := a.state(context.Background()); err == nil && st.aliases[alertFindingAlias] != nil {
		for name := range st.indices {
			if strings.HasPrefix(name, ".opensearch-alerting-finding-history-") {
				return &plgIndex{name: name}
			}
		}
	}
	day := a.alertNow().UTC().Format("2006.01.02")
	return &plgIndex{
		name:     ".opensearch-alerting-finding-history-" + day + "-1",
		settings: map[string]string{"index.auto_expand_replicas": "0-1"},
		mappings: alertFindingMapping(),
		aliases:  map[string]any{alertFindingAlias: map[string]any{}},
	}
}

// writeFindings writes a finding for each document of order (refs
// "id|index") with the queries that matched it, and returns their ids.
func (r *alertRunner) writeFindings(order []string, matchedBy map[string][]docQuery) (map[string]string, error) {
	ids := map[string]string{}
	if len(order) == 0 {
		return ids, nil
	}
	now := r.now.UnixMilli()
	ix := r.a.alertFindingIdx()
	for _, ref := range order {
		docID, index := ref, ""
		if i := strings.LastIndexByte(ref, '|'); i >= 0 {
			docID, index = ref[:i], ref[i+1:]
		}
		var qs []any
		for _, q := range matchedBy[ref] {
			tags := []any{}
			for _, t := range q.tags {
				tags = append(tags, t)
			}
			qs = append(qs, jmapOf("id", q.id, "name", q.name, "fields", []any{}, "query", q.query, "tags", tags, "query_field_names", []any{}))
		}
		fid := alertUUID()
		f := jmapOf("id", fid, "related_doc_ids", []any{docID}, "correlated_doc_ids", []any{docID},
			"monitor_id", r.id, "monitor_name", r.m["name"], "index", index, "queries", qs,
			"timestamp", now, "execution_id", r.execID)
		if _, err := r.a.plgWrite(r.ctx, ix, OpIndex, fid, f, nil, nil); err != nil {
			return nil, err
		}
		ids[ref] = fid
	}
	return ids, nil
}

// GET /_plugins/_alerting/findings/_search
func (a *esAPI) alertFindings(q *esReq) error {
	size, err := q.intParam("size", 20)
	if err != nil {
		return err
	}
	from, err := q.intParam("startIndex", 0)
	if err != nil {
		return err
	}
	sortField := q.param("sortString")
	if sortField == "" {
		sortField = "id"
	}
	order := strings.ToLower(q.param("sortOrder"))
	switch order {
	case "":
		order = "asc"
	case "asc", "desc":
	default:
		return esErr(400, "illegal_argument_exception", "No enum constant org.opensearch.search.sort.SortOrder.%s", strings.ToUpper(q.param("sortOrder")))
	}
	var filter []any
	if id := q.param("findingId"); id != "" {
		filter = append(filter, map[string]any{"term": map[string]any{"id": id}})
	}
	if s := q.param("searchString"); s != "" {
		qs := func(fields ...string) map[string]any {
			l := make([]any, len(fields))
			for i, f := range fields {
				l[i] = f
			}
			return map[string]any{"query_string": map[string]any{"query": s, "fields": l, "default_operator": "AND"}}
		}
		filter = append(filter, map[string]any{"bool": map[string]any{"minimum_should_match": 1, "should": []any{
			qs("id", "index", "monitor_id", "monitor_name", "related_doc_ids", "correlated_doc_ids"),
			map[string]any{"nested": map[string]any{"path": "queries", "query": qs("queries.name", "queries.tags")}},
		}}})
	}
	body := map[string]any{"from": from, "size": size, "track_total_hits": true,
		"query": map[string]any{"bool": map[string]any{"filter": filter}},
		"sort":  []any{map[string]any{sortField: map[string]any{"order": order, "missing": "_last"}}}}
	st, res, err := a.plgSearch(q.ctx, alertFindingAlias, body)
	if err != nil {
		return err
	}
	if st >= 300 {
		return q.json(st, res)
	}
	total, _ := obsGet(res, "hits.total.value").(json.Number)
	n, _ := total.Int64()
	out := []any{}
	for _, h := range plgHits(res) {
		f, _ := h["_source"].(map[string]any)
		index, _ := f["index"].(string)
		var docs []any
		for _, d := range osSecArr(f["related_doc_ids"]) {
			id, _ := d.(string)
			e := jmapOf("index", index, "id", id, "found", false)
			if rec, err := a.n.Get(q.ctx, index, id); err == nil && rec != nil {
				e = jmapOf("index", index, "id", id, "found", true, "document", string(compactJSON(rec.Source)))
			}
			docs = append(docs, e)
		}
		if docs == nil {
			docs = []any{}
		}
		out = append(out, jmapOf("finding", alertFindingOrdered(f), "document_list", docs))
	}
	return q.ok(jmapOf("total_findings", n, "findings", out))
}

// alertFindingOrdered is a finding's source in OpenSearch's field order.
func alertFindingOrdered(f map[string]any) *jmap {
	o := newJmap()
	for _, k := range []string{"id", "related_doc_ids", "correlated_doc_ids", "monitor_id", "monitor_name", "index", "queries", "timestamp", "execution_id"} {
		if v, ok := f[k]; ok {
			if k == "queries" {
				var qs []any
				for _, x := range osSecArr(v) {
					qm, _ := x.(map[string]any)
					qo := newJmap()
					for _, qk := range []string{"id", "name", "fields", "query", "tags", "query_field_names"} {
						if qv, ok := qm[qk]; ok {
							qo.set(qk, qv)
						}
					}
					qs = append(qs, qo)
				}
				v = qs
			}
			o.set(k, v)
		}
	}
	return o
}
