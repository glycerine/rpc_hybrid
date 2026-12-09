package brief

import (
	"encoding/json"
	"fmt"
	"testing"
)

// A field alias (type alias, path target) stands for its target wherever
// a search names a field: queries, aggregations, sort, docvalue_fields
// and scripts. OSD's logs sample maps @timestamp as an alias of
// timestamp, and its VisBuilder, Vega and Timeline panels query it.
func TestOS_FieldAlias(t *testing.T) {
	e := newES(t)
	e.must(200, "PUT", "/logs", `{"mappings":{"properties":{
		"timestamp":{"type":"date"}, "@timestamp":{"type":"alias","path":"timestamp"},
		"bytes":{"type":"long"}, "b":{"type":"alias","path":"bytes"},
		"ext":{"type":"keyword"}, "x":{"type":"alias","path":"ext"}}}}`)
	e.must(200, "POST", "/_bulk?refresh=true", `{"index":{"_index":"logs","_id":"1"}}
{"timestamp":"2026-12-01T01:00:00Z","bytes":10,"ext":"gz"}
{"index":{"_index":"logs","_id":"2"}}
{"timestamp":"2026-12-02T01:00:00Z","bytes":30,"ext":"css"}
{"index":{"_index":"logs","_id":"3"}}
{"timestamp":"2026-12-02T05:00:00Z","bytes":50,"ext":"gz"}
`)
	count := func(q string) any {
		b := e.must(200, "POST", "/logs/_search", `{"size":0,"query":`+q+`}`)
		return b["hits"].(map[string]any)["total"].(map[string]any)["value"]
	}
	for q, want := range map[string]string{
		`{"range":{"@timestamp":{"gte":"2026-12-02T00:00:00Z"}}}`:                                "2",
		`{"bool":{"filter":[{"range":{"@timestamp":{"gte":"2026-12-01","lte":"2026-12-03"}}}]}}`: "3",
		`{"term":{"x":"gz"}}`:               "2",
		`{"terms":{"x":["css"]}}`:           "1",
		`{"exists":{"field":"b"}}`:          "3",
		`{"range":{"b":{"gt":20}}}`:         "2",
		`{"match":{"x":"css"}}`:             "1",
		`{"query_string":{"query":"x:gz"}}`: "2",
	} {
		if got := fmt.Sprint(count(q)); got != want {
			t.Errorf("%s: %s hits, want %s", q, got, want)
		}
	}
	b := e.must(200, "POST", "/logs/_search", `{"size":0,"aggs":{
		"h":{"date_histogram":{"field":"@timestamp","calendar_interval":"1d","min_doc_count":1},"aggs":{"a":{"avg":{"field":"b"}}}},
		"t":{"terms":{"field":"x"}},
		"s":{"terms":{"script":"doc['b'].value * 2"}}}}`)
	aggs, _ := json.Marshal(b["aggregations"])
	var got struct {
		H struct {
			Buckets []struct {
				DocCount int `json:"doc_count"`
				A        struct{ Value float64 }
			}
		}
		T struct{ Buckets []struct{ Key string } }
		S struct{ Buckets []struct{ Key any } }
	}
	json.Unmarshal(aggs, &got)
	if len(got.H.Buckets) != 2 || got.H.Buckets[0].A.Value != 10 || got.H.Buckets[1].A.Value != 40 || len(got.T.Buckets) != 2 || len(got.S.Buckets) != 3 {
		t.Errorf("aggregations over aliases: %s", aggs)
	}
	b = e.must(200, "POST", "/logs/_search", `{"sort":[{"b":"desc"}],"docvalue_fields":["@timestamp"]}`)
	hits := b["hits"].(map[string]any)["hits"].([]any)
	h0, _ := json.Marshal(hits[0])
	var first struct {
		ID     string `json:"_id"`
		Fields map[string][]any
	}
	json.Unmarshal(h0, &first)
	if first.ID != "3" || len(first.Fields["@timestamp"]) != 1 {
		t.Errorf("sort and docvalue_fields over aliases: %s", h0)
	}
}
