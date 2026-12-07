#!/usr/bin/env python3
"""Writes test_vectors/os_query/setup.json and cases.json (the OSD-shaped
query corpus of os_query_test.go):

  python3 test_vectors/os_query/gen.py test_vectors/os_query

then re-record golden.json against a real OpenSearch with
OS_QUERY_RECORD=http://127.0.0.1:9278 go test -run TestOS_QueryDifferential .
"""
import json, os, sys
out = sys.argv[1]
K, D = "query-kibana", "query-data"
kmap = {"dynamic": "strict", "properties": {
  "type": {"type": "keyword"}, "namespace": {"type": "keyword"}, "namespaces": {"type": "keyword"},
  "workspaces": {"type": "keyword"}, "originId": {"type": "keyword"}, "updated_at": {"type": "date"},
  "migrationVersion": {"dynamic": "true", "type": "object"},
  "references": {"type": "nested", "properties": {"name": {"type": "keyword"}, "type": {"type": "keyword"}, "id": {"type": "keyword"}}},
  "index-pattern": {"dynamic": "false", "properties": {"title": {"type": "text"}, "timeFieldName": {"type": "keyword"}}},
  "dashboard": {"properties": {"title": {"type": "text"}, "description": {"type": "text"}, "hits": {"type": "integer"}, "timeRestore": {"type": "boolean"}}},
  "visualization": {"properties": {"title": {"type": "text"}, "description": {"type": "text"}, "visState": {"type": "text", "index": False}}},
  "config": {"dynamic": "false", "properties": {"buildNum": {"type": "keyword"}}},
  "application_usage_daily": {"dynamic": "false", "properties": {"timestamp": {"type": "date"}, "appId": {"type": "keyword"}}},
  "application_usage_transactional": {"dynamic": "false", "properties": {}},
  "slo-rule-ref": {"dynamic": "false", "properties": {"name": {"type": "keyword"}}},
}}
kdocs = [
 ("index-pattern:logs", {"type": "index-pattern", "index-pattern": {"title": "logs-*", "timeFieldName": "@timestamp"}, "updated_at": "2020-03-01T00:00:00.000Z", "migrationVersion": {"index-pattern": "7.6.0"}, "references": []}),
 ("index-pattern:metrics", {"type": "index-pattern", "index-pattern": {"title": "metrics-*", "timeFieldName": "ts"}, "updated_at": "2020-04-01T00:00:00.000Z", "references": []}),
 ("dashboard:d1", {"type": "dashboard", "dashboard": {"title": "Logs overview", "description": "web logs at a glance", "hits": 0, "timeRestore": False}, "updated_at": "2020-05-01T00:00:00.000Z", "references": [{"name": "panel_0", "type": "visualization", "id": "v1"}, {"name": "panel_1", "type": "visualization", "id": "v2"}]}),
 ("dashboard:d2", {"type": "dashboard", "dashboard": {"title": "Metrics board", "description": "cpu and memory", "hits": 3, "timeRestore": True}, "updated_at": "2020-06-01T00:00:00.000Z", "references": [{"name": "panel_0", "type": "visualization", "id": "v2"}]}),
 ("s1:dashboard:d3", {"type": "dashboard", "namespace": "s1", "dashboard": {"title": "Logs in space one", "description": "space logs"}, "updated_at": "2020-07-01T00:00:00.000Z", "references": []}),
 ("visualization:v1", {"type": "visualization", "visualization": {"title": "Logs histogram", "description": "bytes over time", "visState": "{\"type\":\"histogram\"}"}, "updated_at": "2020-02-01T00:00:00.000Z", "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": "logs"}]}),
 ("visualization:v2", {"type": "visualization", "visualization": {"title": "Logs pie", "description": "extensions"}, "updated_at": "2020-02-15T00:00:00.000Z", "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": "metrics"}]}),
 ("config:3.11.0", {"type": "config", "config": {"buildNum": "9007199254740991", "defaultIndex": "logs"}, "updated_at": "2020-01-01T00:00:00.000Z", "references": []}),
 ("application_usage_daily:a1", {"type": "application_usage_daily", "application_usage_daily": {"timestamp": "2020-01-02T00:00:00.000Z", "appId": "discover"}, "updated_at": "2020-01-02T00:00:00.000Z"}),
 ("application_usage_daily:a2", {"type": "application_usage_daily", "application_usage_daily": {"timestamp": "2099-01-02T00:00:00.000Z", "appId": "dashboards"}, "updated_at": "2099-01-02T00:00:00.000Z"}),
 ("application_usage_transactional:t1", {"type": "application_usage_transactional", "application_usage_transactional": {"timestamp": "2020-01-03T00:00:00.000Z", "appId": "discover", "minutesOnScreen": 1}, "updated_at": "2020-01-03T00:00:00.000Z"}),
 ("slo-rule-ref:r1", {"type": "slo-rule-ref", "slo-rule-ref": {"name": "r1", "refcount": 0}, "updated_at": "2020-01-04T00:00:00.000Z"}),
 ("slo-rule-ref:r2", {"type": "slo-rule-ref", "slo-rule-ref": {"name": "r2", "refcount": 2}, "updated_at": "2020-01-05T00:00:00.000Z"}),
 ("tag:t1", {"type": "tag", "namespaces": ["default", "s1"], "updated_at": "2020-01-06T00:00:00.000Z", "workspaces": ["w1"]}),
]
dmap = {"properties": {
  "message": {"type": "text"}, "host": {"type": "keyword"}, "extension": {"type": "keyword"},
  "machine": {"properties": {"os": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}}},
  "bytes": {"type": "long"}, "price": {"type": "double"}, "@timestamp": {"type": "date"}, "ip": {"type": "ip"},
  "ok": {"type": "boolean"}, "user": {"properties": {"name": {"type": "keyword"}}},
  "tags_n": {"type": "nested", "properties": {"name": {"type": "keyword"}, "score": {"type": "integer"}}},
}}
hosts = ["web1", "web2", "db1"]
exts = ["php", "css", "html", "gz"]
oses = ["Windows 10", "win xp", "Ubuntu Linux", "osx", "Windows Server 2019"]
msgs = ["the quick brown fox", "a lazy dog sleeps", "quick fox jumps over the lazy dog", "error connecting to db1",
        "GET /index.php 200", "the fox and the hound", "Quick quick QUICK", "web1 served a request", "nothing to see here",
        "fox", "foxes are quick", "dog days of summer"]
ddocs = []
for i, m in enumerate(msgs):
    d = {"message": m, "host": hosts[i % 3], "extension": exts[i % 4], "machine": {"os": oses[i % 5]},
         "bytes": [0, 100, 1024, 2048, 512, 99999, 1024, 7, 1500, 300, 42, 1000][i],
         "price": round(1.5 * i, 2), "@timestamp": "2020-%02d-%02dT%02d:30:00.000Z" % (i + 1, 1 + i * 2, (i * 5) % 24),
         "ip": "10.0.%d.%d" % (i % 2, i) if i != 9 else "192.168.1.9", "ok": i % 3 == 0,
         "user": {"name": ["ann", "bob", "cy"][i % 3]},
         "tags_n": [{"name": "t%d" % (i % 4), "score": i}, {"name": "t%d" % ((i + 1) % 4), "score": 10 - i}]}
    if i == 7:
        del d["bytes"]; del d["ip"]
    if i == 8:
        d["missing_x"] = "x"  # dynamic mapping makes it keyword+text
    ddocs.append(("d%02d" % i, d))
def ndjson(idx, docs):
    s = ""
    for i, d in docs:
        s += json.dumps({"index": {"_index": idx, "_id": i}}) + "\n" + json.dumps(d) + "\n"
    return s
setup = [
 {"method": "PUT", "path": "/" + K, "body": {"settings": {"number_of_shards": 1, "number_of_replicas": 0}, "mappings": kmap}},
 {"method": "PUT", "path": "/" + D, "body": {"settings": {"number_of_shards": 1, "number_of_replicas": 0}, "mappings": dmap}},
 {"method": "POST", "path": "/_bulk?refresh=true", "ndjson": ndjson(K, kdocs)},
 {"method": "POST", "path": "/_bulk?refresh=true", "ndjson": ndjson(D, ddocs)},
]
json.dump(setup, open(os.path.join(out, "setup.json"), "w"), indent=1)

cases = []
def find(name, query, sort=None, size=1000):
    body = {"seq_no_primary_term": True, "query": query}
    if sort: body["sort"] = sort
    cases.append({"name": name, "method": "POST", "path": "/%s/_search?size=%d&from=0&rest_total_hits_as_int=true" % (K, size), "body": body})
def srch(name, query, **kw):
    body = {"size": 50, "query": query, "track_total_hits": True}
    body.update(kw)
    cases.append({"name": name, "method": "POST", "path": "/%s/_search?ignore_unavailable=true&track_total_hits=true&timeout=30000ms&preference=1733500000000" % D, "body": body})

def single(t, ns=("default",)):
    should = []
    el = [x for x in ns if x != "default"]
    if el: should.append({"terms": {"namespace": el}})
    if "default" in ns: should.append({"bool": {"must_not": [{"exists": {"field": "namespace"}}]}})
    return {"bool": {"must": [{"term": {"type": t}}], "should": should, "minimum_should_match": 1, "must_not": [{"exists": {"field": "namespaces"}}]}}
def multi(t, ns=("default",)):
    return {"bool": {"must": [{"term": {"type": t}}, {"terms": {"namespaces": list(ns) + ["*"]}}], "must_not": [{"exists": {"field": "namespace"}}]}}
def agnostic(t):
    return {"bool": {"must": [{"term": {"type": t}}], "must_not": [{"exists": {"field": "namespace"}}, {"exists": {"field": "namespaces"}}]}}
def types(*cl, must=None):
    b = {"should": list(cl), "minimum_should_match": 1}
    if must: b["must"] = must
    return {"bool": b}

# the four captured boot finds, verbatim
find("boot_app_usage_transactional", {"bool": {"filter": [{"bool": {"minimum_should_match": 1, "should": [agnostic("application_usage_transactional")]}}]}})
find("boot_app_usage_daily_range_unmapped", {"bool": {"filter": [{"bool": {"minimum_should_match": 1, "should": [{"range": {"application_usage_daily.timestamp": {"lt": "now-90d"}}}]}}, {"bool": {"minimum_should_match": 1, "should": [agnostic("application_usage_daily")]}}]}})
find("boot_app_usage_transactional_range_unmapped", {"bool": {"filter": [{"bool": {"minimum_should_match": 1, "should": [{"range": {"application_usage_transactional.timestamp": {"lt": "now-90d"}}}]}}, {"bool": {"minimum_should_match": 1, "should": [agnostic("application_usage_transactional")]}}]}})
find("boot_slo_rule_ref_match_unmapped", {"bool": {"filter": [{"bool": {"minimum_should_match": 1, "should": [{"match": {"slo-rule-ref.refcount": 0}}]}}, {"bool": {"minimum_should_match": 1, "should": [single("slo-rule-ref")]}}]}})
find("unmapped_term", {"term": {"slo-rule-ref.refcount": 0}})
find("unmapped_terms", {"terms": {"slo-rule-ref.refcount": [0, 2]}})
find("unmapped_exists", {"exists": {"field": "slo-rule-ref.refcount"}})
find("unmapped_match_phrase", {"match_phrase": {"application_usage_transactional.appId": "discover"}})
find("unmapped_prefix", {"prefix": {"application_usage_transactional.appId": "dis"}})
find("unmapped_wildcard", {"wildcard": {"application_usage_transactional.appId": {"value": "dis*"}}})
find("unmapped_range_number", {"range": {"slo-rule-ref.refcount": {"gte": 0}}})
find("unmapped_object_exists", {"exists": {"field": "application_usage_transactional"}})
find("unmapped_config_default_index", {"term": {"config.defaultIndex": "logs"}})
find("unmapped_qs_field", {"query_string": {"query": "slo-rule-ref.refcount:0"}})
find("unmapped_sort", {"match_all": {}}, sort=[{"nope.field": {"order": "asc", "unmapped_type": "keyword"}}, {"updated_at": {"order": "asc"}}])
# finds by type and namespace
find("find_index_patterns", {"bool": {"filter": [types(single("index-pattern"))]}}, sort=[{"index-pattern.timeFieldName": {"order": "asc", "unmapped_type": "keyword"}}])
find("find_dashboards_default", {"bool": {"filter": [types(single("dashboard"))]}})
find("find_dashboards_s1", {"bool": {"filter": [types(single("dashboard", ("s1",)))]}})
find("find_dashboards_both", {"bool": {"filter": [types(single("dashboard", ("default", "s1")))]}})
find("find_multi_ns", {"bool": {"filter": [types(multi("tag"))]}})
find("find_multi_ns_s1", {"bool": {"filter": [types(multi("tag", ("s1",)))]}})
find("find_multi_ns_none", {"bool": {"filter": [types(multi("tag", ("s9",)))]}})
find("find_many_types_sorted", {"bool": {"filter": [types(single("dashboard"), single("visualization"), single("index-pattern"), single("config"))]}}, sort=[{"updated_at": {"order": "desc", "unmapped_type": "date"}}])
find("find_by_id_sort", {"bool": {"filter": [types(single("visualization"))]}}, sort=[{"_id": {"order": "desc"}}])
find("find_has_reference", {"bool": {"filter": [types(single("dashboard"), single("visualization"), must=[{"nested": {"path": "references", "query": {"bool": {"must": [{"term": {"references.id": "v2"}}, {"term": {"references.type": "visualization"}}]}}}}])]}})
find("find_has_reference_mismatch", {"bool": {"filter": [types(single("dashboard"), must=[{"nested": {"path": "references", "query": {"bool": {"must": [{"term": {"references.id": "v1"}}, {"term": {"references.type": "index-pattern"}}]}}}}])]}})
find("find_workspaces", {"bool": {"filter": [types(multi("tag")), {"bool": {"should": [{"bool": {"must": [{"term": {"workspaces": "w1"}}]}}], "minimum_should_match": 1}}]}})
find("find_workspaces_empty", {"bool": {"filter": [types(multi("tag")), {"match_none": {}}]}})
find("find_acl_unmapped", {"bool": {"filter": [types(single("dashboard")), {"bool": {"should": [{"bool": {"filter": [{"bool": {"should": [{"terms": {"permissions.read.users": ["u1"]}}, {"term": {"permissions.read.users": "*"}}]}}]}}]}}]}})
# search
dash_vis = types(single("dashboard"), single("visualization"))
find("search_sqs_star", {"bool": {"filter": [dash_vis], "must": [{"simple_query_string": {"query": "logs", "lenient": True, "fields": ["*"]}}]}})
find("search_sqs_star_two_words_or", {"bool": {"filter": [dash_vis], "must": [{"simple_query_string": {"query": "logs overview", "lenient": True, "fields": ["*"]}}]}})
find("search_sqs_star_two_words_and", {"bool": {"filter": [dash_vis], "must": [{"simple_query_string": {"query": "logs overview", "lenient": True, "fields": ["*"], "default_operator": "AND"}}]}})
find("search_sqs_fields_boost", {"bool": {"filter": [dash_vis], "must": [{"simple_query_string": {"query": "logs", "fields": ["dashboard.title^10", "visualization.title^10", "dashboard.description", "visualization.description"]}}]}})
find("search_prefix_mpp", {"bool": {"filter": [dash_vis], "should": [
    {"simple_query_string": {"query": "lo*", "lenient": True, "fields": ["*"]}},
    {"match_phrase_prefix": {"dashboard.title": {"query": "lo", "boost": 1}}},
    {"match_phrase_prefix": {"visualization.title": {"query": "lo", "boost": 1}}}], "minimum_should_match": 1}})
find("search_prefix_mpp_phrase", {"bool": {"filter": [dash_vis], "should": [
    {"simple_query_string": {"query": "logs ov*", "fields": ["dashboard.title^10", "visualization.title^10"]}},
    {"match_phrase_prefix": {"dashboard.title": {"query": "logs ov", "boost": 10}}},
    {"match_phrase_prefix": {"visualization.title": {"query": "logs ov", "boost": 10}}}], "minimum_should_match": 1}})
find("search_sqs_number_lenient", {"simple_query_string": {"query": "3", "lenient": True, "fields": ["*"]}})
find("search_sqs_bool_lenient", {"simple_query_string": {"query": "true", "lenient": True, "fields": ["*"]}})
find("kql_filter_title", {"bool": {"filter": [{"bool": {"should": [{"match": {"dashboard.title": "logs"}}], "minimum_should_match": 1}}, dash_vis]}})
find("kql_filter_unmapped_and", {"bool": {"filter": [{"bool": {"filter": [{"bool": {"should": [{"match": {"dashboard.hits": 0}}], "minimum_should_match": 1}}, {"bool": {"should": [{"match": {"dashboard.nope": "x"}}], "minimum_should_match": 1}}]}}, dash_vis]}})
find("kql_filter_unmapped_or", {"bool": {"filter": [{"bool": {"should": [{"bool": {"should": [{"match": {"dashboard.hits": 0}}], "minimum_should_match": 1}}, {"bool": {"should": [{"match": {"dashboard.nope": "x"}}], "minimum_should_match": 1}}], "minimum_should_match": 1}}, dash_vis]}})
find("msm_inside_filter", {"bool": {"filter": [{"bool": {"should": [{"term": {"type": "dashboard"}}, {"term": {"type": "visualization"}}, {"exists": {"field": "namespace"}}], "minimum_should_match": 2}}]}})

# ---- data index: DQL output
def sh(*qs): return {"bool": {"should": list(qs), "minimum_should_match": 1}}
srch("dql_keyword", sh({"match": {"host": "web1"}}))
srch("dql_text", sh({"match": {"message": "quick"}}))
srch("dql_text_phrase", sh({"match_phrase": {"message": "quick fox"}}))
srch("dql_number", sh({"match": {"bytes": 1024}}))
srch("dql_number_string", sh({"match": {"bytes": "1024"}}))
srch("dql_bool", sh({"match": {"ok": True}}))
srch("dql_ip", sh({"match": {"ip": "10.0.1.3"}}))
srch("dql_ip_cidr", sh({"match": {"ip": "10.0.1.0/24"}}))
srch("dql_date_exact", sh({"range": {"@timestamp": {"gte": "2020-03-05", "lte": "2020-03-05", "time_zone": "America/Chicago"}}}))
srch("dql_date_range_tz", sh({"range": {"@timestamp": {"lt": "2020-05-01", "time_zone": "America/Chicago"}}}))
srch("dql_date_range_format", sh({"range": {"@timestamp": {"gte": "01/03/2020", "format": "dd/MM/yyyy", "time_zone": "+01:00"}}}))
srch("dql_date_math", sh({"range": {"@timestamp": {"gte": "2020-06-01||-1M/M", "lt": "now"}}}))
srch("dql_number_range", sh({"range": {"bytes": {"gte": 100, "lt": 2000}}}))
srch("dql_wildcard_keyword", sh({"query_string": {"fields": ["host"], "query": "web*"}}))
srch("dql_wildcard_text", sh({"query_string": {"fields": ["machine.os"], "query": "win*"}}))
srch("dql_wildcard_text_upper", sh({"query_string": {"fields": ["machine.os"], "query": "Win*"}}))
srch("dql_wildcard_keyword_sub", sh({"query_string": {"fields": ["machine.os.keyword"], "query": "Win*"}}))
srch("dql_exists", sh({"exists": {"field": "bytes"}}))
srch("dql_not", {"bool": {"must_not": sh({"match": {"host": "web1"}})}})
srch("dql_or", {"bool": {"should": [sh({"match": {"extension": "php"}}), sh({"match": {"extension": "css"}})], "minimum_should_match": 1}})
srch("dql_and", {"bool": {"filter": [sh({"match": {"host": "web1"}}), sh({"range": {"bytes": {"gt": 50}}})]}})
srch("dql_nested", {"nested": {"path": "tags_n", "query": {"bool": {"filter": [sh({"match": {"tags_n.name": "t1"}}), sh({"range": {"tags_n.score": {"gt": 5}}})]}}, "score_mode": "none"}})
srch("dql_no_field", {"multi_match": {"type": "best_fields", "query": "fox", "lenient": True}})
srch("dql_no_field_number", {"multi_match": {"type": "best_fields", "query": "1024", "lenient": True}})
srch("dql_no_field_phrase", {"multi_match": {"type": "phrase", "query": "quick fox", "lenient": True}})
srch("dql_no_field_wildcard", {"query_string": {"query": "fo*"}})
srch("dql_unmapped_match", sh({"match": {"nope": "x"}}))
srch("dql_unmapped_match_number", sh({"match": {"nope": 0}}))
srch("dql_unmapped_range", sh({"range": {"nope": {"gt": 5}}}))
srch("dql_unmapped_range_date_math", sh({"range": {"nope": {"lt": "now-90d"}}}))
srch("dql_unmapped_phrase", sh({"match_phrase": {"nope": "a b"}}))
srch("dql_unmapped_wildcard", sh({"query_string": {"fields": ["nope"], "query": "x*"}}))
srch("dql_dynamic_field", sh({"match": {"missing_x": "x"}}))
# ---- filters (build_opensearch_query shape, with empty arrays)
def boq(must=(), filt=(), should=(), must_not=()):
    return {"bool": {"must": list(must), "filter": list(filt), "should": list(should), "must_not": list(must_not)}}
tr = {"range": {"@timestamp": {"gte": "2020-02-01T00:00:00.000Z", "lte": "2020-08-31T23:59:59.999Z", "format": "strict_date_optional_time"}}}
srch("filter_time_only", boq(must=[{"match_all": {}}], filt=[tr]))
srch("filter_phrase_keyword", boq(filt=[{"match_phrase": {"host": "web2"}}, tr]))
srch("filter_phrase_text", boq(filt=[{"match_phrase": {"message": "lazy dog"}}]))
srch("filter_phrase_number", boq(filt=[{"match_phrase": {"bytes": 1024}}]))
srch("filter_phrase_date", boq(filt=[{"match_phrase": {"@timestamp": "2020-03-05T10:30:00.000Z"}}]))
srch("filter_phrase_ip", boq(filt=[{"match_phrase": {"ip": "10.0.0.4"}}]))
srch("filter_phrase_bool", boq(filt=[{"match_phrase": {"ok": False}}]))
srch("filter_phrases", boq(filt=[{"bool": {"should": [{"match_phrase": {"extension": "php"}}, {"match_phrase": {"extension": "gz"}}], "minimum_should_match": 1}}]))
srch("filter_range", boq(filt=[{"range": {"bytes": {"gte": 100, "lt": 1500}}}]))
srch("filter_range_price", boq(filt=[{"range": {"price": {"gt": 3, "lte": 9}}}]))
srch("filter_range_ip", boq(filt=[{"range": {"ip": {"gte": "10.0.0.2", "lte": "10.0.0.8"}}}]))
srch("filter_exists", boq(filt=[{"exists": {"field": "ip"}}]))
srch("filter_negated_exists", boq(must_not=[{"exists": {"field": "bytes"}}]))
srch("filter_query_string", boq(filt=[{"query_string": {"query": "host:web1 AND bytes:>100"}}]))
srch("filter_match_all", boq(filt=[{"match_all": {}}]))
srch("filter_negated_phrase", boq(filt=[tr], must_not=[{"match_phrase": {"host": "web1"}}]))
# ---- lucene query bar: query_string + analyze_wildcard + time_zone
def qs(q, **kw):
    b = {"query": q, "analyze_wildcard": True, "time_zone": "America/Chicago"}
    b.update(kw)
    return {"query_string": b}
srch("lucene_term", boq(must=[qs("fox")], filt=[tr]))
srch("lucene_two_terms", boq(must=[qs("quick dog")]))
srch("lucene_field", boq(must=[qs("host:web1")]))
srch("lucene_and_range", boq(must=[qs("host:web1 AND bytes:[100 TO 2000]")]))
srch("lucene_date_range_tz", boq(must=[qs("@timestamp:[2020-03-01 TO 2020-06-30]")]))
srch("lucene_wildcard_text", boq(must=[qs("machine.os:Win*")]))
srch("lucene_wildcard_q", boq(must=[qs("message:qu?ck")]))
srch("lucene_not", boq(must=[qs("NOT extension:php")]))
srch("lucene_gt", boq(must=[qs("bytes:>1000")]))
srch("lucene_exists", boq(must=[qs("_exists_:ip")]))
srch("lucene_phrase", boq(must=[qs("\"lazy dog\"")]))
srch("lucene_bool_field", boq(must=[qs("ok:true")]))
srch("lucene_ip", boq(must=[qs("ip:\"10.0.0.4\"")]))
srch("lucene_star", boq(must=[qs("*")]))
srch("lucene_unmapped", boq(must=[qs("nope:x")]))
srch("lucene_number_bare", boq(must=[qs("1024")]))
# ---- simple_query_string on the data index
srch("sqs_star", {"simple_query_string": {"query": "fox", "lenient": True, "fields": ["*"]}})
srch("sqs_star_prefix", {"simple_query_string": {"query": "fo*", "lenient": True, "fields": ["*"]}})
srch("sqs_star_and", {"simple_query_string": {"query": "quick dog", "lenient": True, "fields": ["*"], "default_operator": "AND"}})
srch("sqs_star_number", {"simple_query_string": {"query": "1024", "lenient": True, "fields": ["*"]}})
srch("sqs_star_keyword", {"simple_query_string": {"query": "web1", "lenient": True, "fields": ["*"]}})
srch("mpp_boost", {"match_phrase_prefix": {"message": {"query": "quick f", "boost": 3}}})
srch("mpp_keyword", {"match_phrase_prefix": {"host": {"query": "we", "boost": 2}}})
json.dump(cases, open(os.path.join(out, "cases.json"), "w"), indent=1)
print(len(cases), "cases")
