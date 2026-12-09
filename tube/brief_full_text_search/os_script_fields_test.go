package brief

import (
	"encoding/json"
	"testing"
)

// script_fields: each hit's fields carry every script's values. OSD's
// Discover sends an index pattern's scripted fields this way (the logs
// sample's hour_of_day: doc['timestamp'].value.getHour()).
func TestOS_ScriptFields(t *testing.T) {
	e := newES(t)
	e.os = true
	e.must(200, "PUT", "/sf", `{"mappings":{"properties":{"timestamp":{"type":"date"},"bytes":{"type":"long"},"@timestamp":{"type":"alias","path":"timestamp"}}}}`)
	e.must(200, "POST", "/_bulk?refresh=true", `{"index":{"_index":"sf","_id":"1"}}
{"timestamp":"2026-12-01T13:20:00Z","bytes":10}
`)
	b := e.must(200, "POST", "/sf/_search", `{"stored_fields":["*"],"_source":{"excludes":[]},
		"docvalue_fields":[{"field":"timestamp","format":"date_time"}],
		"script_fields":{
			"hour_of_day":{"script":{"source":"doc['timestamp'].value.getHour()","lang":"painless"}},
			"double":{"script":{"source":"doc['bytes'].value * params.k","params":{"k":2}}},
			"alias_hour":{"script":"doc['@timestamp'].value.getHour()"}}}`)
	hits := b["hits"].(map[string]any)["hits"].([]any)
	raw, _ := json.Marshal(hits[0].(map[string]any)["fields"])
	var f map[string][]any
	json.Unmarshal(raw, &f)
	if len(f["hour_of_day"]) != 1 || f["hour_of_day"][0] != 13.0 || len(f["double"]) != 1 || f["double"][0] != 20.0 ||
		len(f["alias_hour"]) != 1 || f["alias_hour"][0] != 13.0 || len(f["timestamp"]) != 1 {
		t.Errorf("fields: %s", raw)
	}
	if _, ok := hits[0].(map[string]any)["_source"]; !ok {
		t.Errorf("no _source beside script_fields")
	}
	// a script that does not compile is the search's 400
	e.mustErr(400, "script_exception", "POST", "/sf/_search", `{"script_fields":{"x":{"script":"doc['bytes'].value +"}}}`)
}
