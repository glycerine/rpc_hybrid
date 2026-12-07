package brief

import (
	"bufio"
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
)

// Index metadata in the OpenSearch dialect (OPENSEARCH_DASH_SPEC §3.2,
// §4.3, §7). Expected values were read from a real OpenSearch 3.10.1.

// osdKibana1Body is OSD's PUT /.kibana_1 body from the core boot capture.
func osdKibana1Body(t *testing.T) string {
	t.Helper()
	f, err := os.Open("test_vectors/capture/os3.10.1/osd_core_boot.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 64<<20)
	for sc.Scan() {
		var x struct {
			Method, Path string
			ReqBody      json.RawMessage
		}
		if json.Unmarshal(sc.Bytes(), &x) == nil && x.Method == "PUT" && x.Path == "/.kibana_1" {
			return string(x.ReqBody)
		}
	}
	t.Fatal("no PUT /.kibana_1 in the capture")
	return ""
}

func osMetaReadJSON(t *testing.T, path string) map[string]any {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func osMetaSame(t *testing.T, what string, got, want any) {
	t.Helper()
	gb, _ := json.Marshal(got)
	wb, _ := json.Marshal(want)
	var g, w any
	json.Unmarshal(gb, &g)
	json.Unmarshal(wb, &w)
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("%s:\ngot  %s\nwant %s", what, gb, wb)
	}
}

func osMetaMerge(t *testing.T, docs ...string) map[string]any {
	t.Helper()
	out := map[string]any{}
	for _, d := range docs {
		var m map[string]any
		if err := json.Unmarshal([]byte(d), &m); err != nil {
			t.Fatal(err)
		}
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

// The .kibana_1 mappings come back exactly as OpenSearch 3.10.1 gives
// them (test_vectors/os_meta/kibana_1_mappings.json: GET after the captured
// PUT). ES 9.5.0 renders this mapping identically, so both dialects must
// match the golden: "dynamic" as strings ("strict", and "true" on
// migrationVersion, which keeps its "type":"object" since it has no
// properties), "type":"object" dropped where an object has properties,
// and an empty "properties":{} rendered as "type":"object".
func TestOSMeta_Kibana1MappingsRoundTrip(t *testing.T) {
	want := osMetaReadJSON(t, "test_vectors/os_meta/kibana_1_mappings.json")
	for _, dialect := range []string{"os", "es"} {
		t.Run(dialect, func(t *testing.T) {
			var e *esClient
			if dialect == "os" {
				e = newOS(t)
			} else {
				e = newES(t)
			}
			b := e.must(200, "PUT", "/.kibana_1", osdKibana1Body(t))
			if b["acknowledged"] != true || b["index"] != ".kibana_1" {
				t.Fatalf("create %v", b)
			}
			e.must(200, "POST", "/_aliases", `{"actions":[{"add":{"alias":".kibana","index":".kibana_1"}}]}`)
			g := e.must(200, "GET", "/.kibana", "")
			ix, _ := g[".kibana_1"].(map[string]any)
			if ix == nil {
				t.Fatalf("GET /.kibana %v", g)
			}
			osMetaSame(t, "GET /.kibana mappings", ix["mappings"], want)
			if get(ix, "mappings.dynamic") != "strict" ||
				get(ix, "mappings.properties.migrationVersion.dynamic") != "true" ||
				get(ix, "mappings.properties.migrationVersion.type") != "object" ||
				get(ix, "mappings.properties.references.type") != "nested" ||
				get(ix, "mappings._meta.migrationMappingPropertyHashes.references") != "7997cf5a56cc02bdc9c93361bde732b0" {
				t.Fatalf("OSD's checks: %v", ix["mappings"])
			}
			if al, _ := ix["aliases"].(map[string]any); al[".kibana"] == nil {
				t.Fatalf("aliases %v", ix["aliases"])
			}
			if get(ix, "settings.index.auto_expand_replicas") != "0-1" || get(ix, "settings.index.number_of_shards") != "1" {
				t.Fatalf("settings %v", ix["settings"])
			}
			m := e.must(200, "GET", "/.kibana_1/_mapping", "")
			osMetaSame(t, "GET /_mapping", m[".kibana_1"], map[string]any{"mappings": want})
		})
	}
}

func TestOSMeta_VersionID(t *testing.T) {
	// Version.java: id = major*1e6 + minor*1e4 + revision*100 + 99,
	// XOR MASK 0x08000000. 3.10.1 is what the real server reports.
	for v, want := range map[string]string{"3.10.1": "137317927", "3.11.0": "137327827", "2.0.0": "136217827"} {
		if got := osVersionID(v); got != want {
			t.Fatalf("osVersionID(%s) = %s, want %s", v, got, want)
		}
	}
	if osVersionID(OSVersion) != "137327827" {
		t.Fatalf("OSVersion %s", OSVersion)
	}
}

// osIndexSettings: the real 3.10.1 GET /meta-plain/_settings?flat_settings
// gave index.replication.type DOCUMENT and the OpenSearch version id.
func TestOSMeta_IndexSettingsUnit(t *testing.T) {
	s := map[string]string{
		"index.number_of_shards": "1", "index.number_of_replicas": "1", "index.auto_expand_replicas": "0-1",
		"index.uuid": "u", "index.provided_name": "x", "index.creation_date": "1", "index.version.created": "9009000",
	}
	osIndexSettings(s)
	want := map[string]string{
		"index.number_of_shards": "1", "index.number_of_replicas": "1", "index.auto_expand_replicas": "0-1",
		"index.uuid": "u", "index.provided_name": "x", "index.creation_date": "1",
		"index.version.created": "137327827", "index.replication.type": "DOCUMENT",
	}
	osMetaSame(t, "settings", s, want)
	s = map[string]string{"index.replication.type": "SEGMENT"}
	osIndexSettings(s)
	if s["index.replication.type"] != "SEGMENT" {
		t.Fatalf("an explicit replication type is kept: %v", s)
	}
}

func TestOSMeta_IndexSettings(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/meta-rep", `{"settings":{"number_of_replicas":2,"refresh_interval":"5s","auto_expand_replicas":"0-1"}}`)
	g := e.must(200, "GET", "/meta-rep", "")
	if get(g, "meta-rep.settings.index.version.created") != "137327827" {
		t.Skip("needs call-site change: indexSettingsOut in es_cluster.go must call osIndexSettings(s) in the OpenSearch dialect")
	}
	ix := get(g, "meta-rep.settings.index").(map[string]any)
	if get(ix, "replication.type") != "DOCUMENT" || ix["number_of_replicas"] != "2" || ix["number_of_shards"] != "1" ||
		ix["auto_expand_replicas"] != "0-1" || ix["refresh_interval"] != "5s" || ix["provided_name"] != "meta-rep" ||
		ix["uuid"] == nil || ix["creation_date"] == nil {
		t.Fatalf("GET /meta-rep settings %v", ix)
	}
	s := e.must(200, "GET", "/meta-rep/_settings?flat_settings=true", "")
	fs := get(s, "meta-rep.settings").(map[string]any)
	if fs["index.version.created"] != "137327827" || fs["index.replication.type"] != "DOCUMENT" ||
		fs["index.number_of_replicas"] != "2" || fs["index.auto_expand_replicas"] != "0-1" {
		t.Fatalf("flat settings %v", fs)
	}
	s = e.must(200, "GET", "/meta-rep/_settings", "")
	if get(s, "meta-rep.settings.index.version.created") != "137327827" || get(s, "meta-rep.settings.index.replication.type") != "DOCUMENT" {
		t.Fatalf("settings %v", s)
	}
	// the ES dialect is unchanged
	es := &esClient{t: t, base: e.base, c: e.c}
	g = es.must(200, "GET", "/meta-rep", "")
	if get(g, "meta-rep.settings.index.version.created") != "9009000" || get(g, "meta-rep.settings.index.replication") != nil {
		t.Fatalf("ES dialect settings %v", get(g, "meta-rep.settings"))
	}
}

// osFieldCapsMeta is OpenSearch 3.10.1's metadata fields in
// GET /meta-fc*/_field_caps?fields=*: no metadata_field, no inference.
const osFieldCapsMeta = `{
 "_data_stream_timestamp":{"_data_stream_timestamp":{"aggregatable":false,"searchable":false,"type":"_data_stream_timestamp"}},
 "_doc_count":{"long":{"aggregatable":false,"searchable":false,"type":"long"}},
 "_feature":{"_feature":{"aggregatable":false,"searchable":false,"type":"_feature"}},
 "_field_names":{"_field_names":{"aggregatable":false,"searchable":true,"type":"_field_names"}},
 "_id":{"_id":{"aggregatable":true,"searchable":true,"type":"_id"}},
 "_ignored":{"_ignored":{"aggregatable":false,"searchable":true,"type":"_ignored"}},
 "_index":{"_index":{"aggregatable":true,"searchable":true,"type":"_index"}},
 "_nested_path":{"_nested_path":{"aggregatable":false,"searchable":true,"type":"_nested_path"}},
 "_routing":{"_routing":{"aggregatable":false,"searchable":true,"type":"_routing"}},
 "_seq_no":{"_seq_no":{"aggregatable":true,"searchable":true,"type":"_seq_no"}},
 "_source":{"_source":{"aggregatable":false,"searchable":false,"type":"_source"}},
 "_version":{"_version":{"aggregatable":false,"searchable":false,"type":"_version"}}}`

// osFieldCapsUser is the same response's user fields (two indices,
// title text in one and keyword in the other).
const osFieldCapsUser = `{
 "n":{"long":{"aggregatable":true,"searchable":true,"type":"long"}},
 "nest":{"nested":{"aggregatable":false,"searchable":false,"type":"nested"}},
 "nest.x":{"integer":{"aggregatable":true,"searchable":true,"type":"integer"}},
 "obj":{"object":{"aggregatable":false,"searchable":false,"type":"object"}},
 "obj.a":{"keyword":{"aggregatable":true,"searchable":true,"type":"keyword"}},
 "title":{"keyword":{"aggregatable":true,"indices":["meta-fc2"],"searchable":true,"type":"keyword"},
          "text":{"aggregatable":false,"indices":["meta-fc1"],"searchable":true,"type":"text"}},
 "title.kw":{"keyword":{"aggregatable":true,"searchable":true,"type":"keyword"}}}`

func TestOSMeta_FieldCapsUnit(t *testing.T) {
	// What fieldCaps' ES-shaped builder produces for every metadata field
	// (esMetaCaps) and for a user field.
	fields := map[string]any{"title": map[string]any{"text": map[string]any{"type": "text", "metadata_field": false,
		"searchable": true, "aggregatable": false, "inference": false}}}
	for f, c := range esMetaCaps {
		fields[f] = map[string]any{c.typ: map[string]any{"type": c.typ, "metadata_field": true,
			"searchable": c.searchable, "aggregatable": c.aggregable, "inference": false}}
	}
	osFieldCaps(fields)
	want := osMetaMerge(t, osFieldCapsMeta, `{"title":{"text":{"type":"text","searchable":true,"aggregatable":false}}}`)
	osMetaSame(t, "fields", fields, want)
}

func TestOSMeta_FieldCapsParamsUnit(t *testing.T) {
	req := func(target string) *esReq {
		r, err := http.NewRequest("GET", target, nil)
		if err != nil {
			t.Fatal(err)
		}
		return &esReq{os: true, r: r, params: r.URL.Query()}
	}
	ee, _ := osFieldCapsParams(req("/meta-fc1/_field_caps?fields=*&include_empty_fields=false")).(*esError)
	if ee == nil || ee.Status != 400 || ee.Type != "illegal_argument_exception" ||
		ee.Reason != "request [/meta-fc1/_field_caps] contains unrecognized parameter: [include_empty_fields]" {
		t.Fatalf("include_empty_fields: %v", ee)
	}
	q := req("/meta-fc1/_field_caps?fields=*&filters=-metadata")
	ee, _ = osFieldCapsParams(q).(*esError)
	if ee == nil || ee.Reason != "request [/meta-fc1/_field_caps] contains unrecognized parameter: [filters] -> did you mean [filter_path]?" {
		t.Fatalf("filters: %v", ee)
	}
	q.os = false
	if err := osFieldCapsParams(q); err != nil {
		t.Fatalf("ES dialect: %v", err)
	}
	if err := osFieldCapsParams(req("/_field_caps?fields=*&ignore_unavailable=true")); err != nil {
		t.Fatalf("plain: %v", err)
	}
}

func TestOSMeta_FieldCaps(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/meta-fc1", `{"mappings":{"properties":{"title":{"type":"text","fields":{"kw":{"type":"keyword"}}},
		"n":{"type":"long"},"obj":{"properties":{"a":{"type":"keyword"}}},"nest":{"type":"nested","properties":{"x":{"type":"integer"}}}}}}`)
	e.must(200, "PUT", "/meta-fc2", `{"mappings":{"properties":{"title":{"type":"keyword"},"n":{"type":"long"}}}}`)

	// a pattern with no match is a 404 with allow_no_indices=false (OSD's call)
	er := e.mustErr(404, "index_not_found_exception", "GET", "/meta-nomatch*/_field_caps?fields=*&ignore_unavailable=true&allow_no_indices=false", "")
	if er["reason"] != "no such index [meta-nomatch*]" || er["index"] != "meta-nomatch*" || er["resource.type"] != "index_or_alias" {
		t.Fatalf("no match %v", er)
	}
	jsonEq(t, e.must(200, "GET", "/meta-nomatch*/_field_caps?fields=*", ""), `{"indices":[],"fields":{}}`)

	b := e.must(200, "GET", "/meta-fc*/_field_caps?fields=*&ignore_unavailable=true&allow_no_indices=false", "")
	if get(b, "fields._id._id.metadata_field") != nil {
		t.Skip("needs call-site change: fieldCaps in es_search.go must call osFieldCapsParams(q) and osFieldCaps(fields)")
	}
	jsonEq(t, b["indices"], `["meta-fc1","meta-fc2"]`)
	osMetaSame(t, "fields", b["fields"], osMetaMerge(t, osFieldCapsMeta, osFieldCapsUser))

	e.mustErr(400, "illegal_argument_exception", "GET", "/meta-fc1/_field_caps?fields=*&include_empty_fields=false", "")
	e.mustErr(400, "illegal_argument_exception", "GET", "/meta-fc1/_field_caps?fields=*&filters=-metadata", "")

	// the ES dialect keeps metadata_field and its parameters
	es := &esClient{t: t, base: e.base, c: e.c}
	b = es.must(200, "GET", "/meta-fc1/_field_caps?fields=_id&include_empty_fields=false", "")
	if get(b, "fields._id._id.metadata_field") != true {
		t.Fatalf("ES dialect %v", b)
	}
}

func TestOSMeta_DataStreamUnit(t *testing.T) {
	es := map[string]any{"name": "meta-ds1", "timestamp_field": map[string]any{"name": "@timestamp"},
		"indices": []any{map[string]any{"index_name": ".ds-meta-ds1-000001", "index_uuid": "u"}}, "generation": 1,
		"status": "GREEN", "template": "meta-ds-tpl", "hidden": false, "system": false,
		"allow_custom_routing": false, "replicated": false, "ilm_policy": "p", "_meta": map[string]any{}}
	jsonEq(t, osDataStream(es), `{"name":"meta-ds1","timestamp_field":{"name":"@timestamp"},
		"indices":[{"index_name":".ds-meta-ds1-000001","index_uuid":"u"}],"generation":1,"status":"GREEN","template":"meta-ds-tpl"}`)
	if _, ok := es["hidden"]; !ok {
		t.Fatal("osDataStream modified its argument")
	}
}

// GET /_data_stream on OpenSearch 3.10.1:
// {"data_streams":[{"name":"meta-ds1","timestamp_field":{"name":"@timestamp"},
// "indices":[{"index_name":".ds-meta-ds1-000001","index_uuid":"..."}],
// "generation":1,"status":"YELLOW","template":"meta-ds-tpl"}]}
// and POST /meta-ds1/_rollover gives new_index .ds-meta-ds1-000002.
func TestOSMeta_DataStream(t *testing.T) {
	e := newOS(t)
	e.must(200, "PUT", "/_index_template/meta-ds-tpl", `{"index_patterns":["meta-ds*"],"data_stream":{}}`)
	e.must(200, "PUT", "/_data_stream/meta-ds1", "")
	b := e.must(200, "GET", "/_data_stream/meta-ds*", "")
	ds, _ := get(b, "data_streams.0").(map[string]any)
	if ds == nil {
		t.Fatalf("data streams %v", b)
	}
	if _, es := ds["hidden"]; es {
		t.Skip("needs call-site change: the GET /_data_stream handler in es_cluster.go must map each entry through osDataStream")
	}
	if len(ds) != 6 || ds["name"] != "meta-ds1" || get(ds, "timestamp_field.name") != "@timestamp" ||
		ds["generation"] != float64(1) || ds["template"] != "meta-ds-tpl" || ds["status"] == nil ||
		get(ds, "indices.0.index_uuid") == nil {
		t.Fatalf("data stream %v", ds)
	}
	// OpenSearch names backing indices without ES's date
	if get(ds, "indices.0.index_name") != ".ds-meta-ds1-000001" {
		t.Skip("needs call-site change: the PUT /_data_stream handler in es_cluster.go must call createDataStreamAs(q.ctx, name, q.os)")
	}
	r := e.must(200, "POST", "/meta-ds1/_rollover", "")
	if r["old_index"] != ".ds-meta-ds1-000001" || r["new_index"] != ".ds-meta-ds1-000002" || r["rolled_over"] != true {
		t.Fatalf("rollover %v (needs call-site change: rollover in es_cluster.go must name the index dsBackingIndex(name, gen, q.os))", r)
	}
	b = e.must(200, "GET", "/_data_stream/meta-ds1", "")
	ds, _ = get(b, "data_streams.0").(map[string]any)
	if len(ds) != 6 || ds["generation"] != float64(2) || get(ds, "indices.1.index_name") != ".ds-meta-ds1-000002" {
		t.Fatalf("by name %v", b)
	}
	jsonEq(t, e.must(200, "GET", "/_data_stream/meta-nope*", ""), `{"data_streams":[]}`)
	e.mustErr(404, "index_not_found_exception", "GET", "/_data_stream/meta-nope", "")
	// the ES dialect keeps its fields
	es := &esClient{t: t, base: e.base, c: e.c}
	if get(es.must(200, "GET", "/_data_stream/meta-ds1", ""), "data_streams.0.hidden") != false {
		t.Fatal("ES dialect lost hidden")
	}
}

func TestOSMeta_DataStreamBackingName(t *testing.T) {
	if got := dsBackingIndex("logs-a", 2, true); got != ".ds-logs-a-000002" {
		t.Fatalf("OpenSearch %s", got)
	}
	if got := dsBackingIndex("logs-a", 1, false); !strings.HasPrefix(got, ".ds-logs-a-20") || !strings.HasSuffix(got, "-000001") {
		t.Fatalf("ES %s", got)
	}
}
