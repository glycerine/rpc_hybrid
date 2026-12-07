#!/usr/bin/env python3
# Records test_vectors/os_snapshot_global/script.json from a real
# OpenSearch 3.10.1 whose path.repo includes /tmp/snaprepo.
import json, subprocess, sys, urllib.request

O = "http://127.0.0.1:9280"
OUT = sys.argv[1]

def call(m, p, body=None):
    data = None if body is None else (body if isinstance(body, str) else json.dumps(body)).encode()
    req = urllib.request.Request(O + p, data=data, method=m, headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")

# reset
subprocess.run(["docker", "exec", "osgold-snap", "rm", "-rf", "/tmp/snaprepo/r1"], check=True)
subprocess.run(["docker", "exec", "osgold-snap", "mkdir", "-p", "/tmp/snaprepo/r1"], check=True)
call("DELETE", "/_snapshot/r1")
call("DELETE", "/*gs-idx")
for n in call("GET", "/_template")[1]: call("DELETE", "/_template/" + n)
for t in call("GET", "/_index_template")[1]["index_templates"]: call("DELETE", "/_index_template/" + t["name"])
for t in call("GET", "/_component_template")[1]["component_templates"]: call("DELETE", "/_component_template/" + t["name"])
for n in call("GET", "/_ingest/pipeline")[1]: call("DELETE", "/_ingest/pipeline/" + n)
for n in ["s1", "s2"]: call("DELETE", "/_scripts/" + n)
cs = call("GET", "/_cluster/settings?flat_settings=true")[1]
call("PUT", "/_cluster/settings", {"persistent": {k: None for k in cs["persistent"]}, "transient": {k: None for k in cs["transient"]}})
st, b = call("PUT", "/_snapshot/r1", {"type": "fs", "settings": {"location": "/tmp/snaprepo/r1"}})
assert st == 200, b

def reads(tag):
    return [
        ("GET", "/_template", None, "keys"),
        ("GET", "/_component_template", None, "names:component_templates"),
        ("GET", "/_index_template", None, "full"),
        ("GET", "/_ingest/pipeline", None, "full"),
        ("GET", "/_cluster/settings", None, "full"),
    ]

steps = [
    ("PUT", "/gs-idx", {"settings": {"number_of_shards": 1, "number_of_replicas": 0}}, "status"),
    ("PUT", "/_template/t1", {"index_patterns": ["t1-*"], "order": 1, "settings": {"number_of_shards": 1}}, "full"),
    ("PUT", "/_component_template/ct1", {"template": {"settings": {"number_of_replicas": 0}}}, "full"),
    ("PUT", "/_index_template/it1", {"index_patterns": ["it1-*"], "composed_of": ["ct1"], "priority": 5}, "full"),
    ("PUT", "/_ingest/pipeline/p1", {"description": "p1", "processors": [{"set": {"field": "a", "value": "1"}}]}, "full"),
    ("PUT", "/_cluster/settings", {"persistent": {"search.max_buckets": 20001, "cluster.routing.allocation.enable": "all"},
                                    "transient": {"search.default_search_timeout": "10s"}}, "full"),
    # a snapshot captures global state by default; false leaves it out
    ("PUT", "/_snapshot/r1/g1?wait_for_completion=true", {"indices": "gs-idx"}, "snap"),
    ("PUT", "/_snapshot/r1/g2?wait_for_completion=true", {"indices": "gs-idx", "include_global_state": False}, "snap"),
    ("PUT", "/_snapshot/r1/g3?wait_for_completion=true", {"indices": "gs-idx", "include_global_state": "false"}, "snap"),
    ("PUT", "/_snapshot/r1/g4?wait_for_completion=true", {"indices": "gs-idx", "include_global_state": "bogus"}, "full"),
    ("PUT", "/_snapshot/r1/g4?wait_for_completion=true", {"indices": "gs-idx", "include_global_state": 1}, "full"),
    ("GET", "/_snapshot/r1/g1", None, "snap"),
    ("GET", "/_snapshot/r1/g2", None, "snap"),
    ("GET", "/_snapshot/r1/_all?verbose=false", None, "snap"),
    ("GET", "/_snapshot/r1/g1/_status", None, "paths:snapshots.0.snapshot,snapshots.0.repository,snapshots.0.state,snapshots.0.include_global_state,snapshots.0.shards_stats"),
    ("GET", "/_snapshot/r1/g2/_status", None, "paths:snapshots.0.snapshot,snapshots.0.state,snapshots.0.include_global_state"),
    # change everything
    ("DELETE", "/_template/t1", None, "full"),
    ("PUT", "/_template/t2", {"index_patterns": ["t2-*"]}, "full"),
    ("PUT", "/_component_template/ct2", {"template": {"settings": {"number_of_replicas": 0}}}, "full"),
    ("PUT", "/_index_template/it1", {"index_patterns": ["it1-*"], "priority": 9}, "full"),
    ("PUT", "/_index_template/it2", {"index_patterns": ["it2-*"], "priority": 1}, "full"),
    ("DELETE", "/_ingest/pipeline/p1", None, "full"),
    ("PUT", "/_ingest/pipeline/p2", {"description": "p2", "processors": []}, "full"),
    ("PUT", "/_cluster/settings", {"persistent": {"search.max_buckets": 30000, "action.auto_create_index": "false",
                                                  "cluster.routing.allocation.enable": None}}, "full"),
    # restore's default leaves global state alone
    ("POST", "/_snapshot/r1/g1/_restore?wait_for_completion=true",
     {"indices": "gs-idx", "rename_pattern": "(.+)", "rename_replacement": "f-$1"}, "full"),
] + reads("after-false") + [
    ("POST", "/_snapshot/r1/g1/_restore?wait_for_completion=true",
     {"indices": "gs-idx", "include_global_state": "bogus"}, "full"),
    # true: legacy templates put by name, customs and persistent settings replaced
    ("POST", "/_snapshot/r1/g1/_restore?wait_for_completion=true",
     {"indices": "gs-idx", "rename_pattern": "(.+)", "rename_replacement": "t-$1", "include_global_state": True}, "full"),
] + reads("after-true") + [
    ("PUT", "/_template/t3", {"index_patterns": ["t3-*"]}, "full"),
    ("PUT", "/_ingest/pipeline/p3", {"description": "p3", "processors": []}, "full"),
    ("PUT", "/_cluster/settings", {"persistent": {"search.max_buckets": 30003}}, "full"),
    # a snapshot without global state restored with true: persistent settings emptied, the rest kept
    ("POST", "/_snapshot/r1/g2/_restore?wait_for_completion=true",
     {"indices": "gs-idx", "rename_pattern": "(.+)", "rename_replacement": "u-$1", "include_global_state": True}, "full"),
] + reads("after-g2") + [
    # every pipeline and composable template deleted, then snapshotted: restore empties them
    ("DELETE", "/_ingest/pipeline/p1", None, "full"),
    ("DELETE", "/_ingest/pipeline/p3", None, "full"),
    ("DELETE", "/_index_template/it1", None, "full"),
    ("PUT", "/_snapshot/r1/g5?wait_for_completion=true", {"indices": "gs-idx"}, "snap"),
    ("PUT", "/_ingest/pipeline/p9", {"description": "p9", "processors": []}, "full"),
    ("PUT", "/_index_template/it9", {"index_patterns": ["it9-*"]}, "full"),
    # global state alone: no index selected
    ("POST", "/_snapshot/r1/g5/_restore?wait_for_completion=true", {"indices": "-*", "include_global_state": True}, "full"),
] + reads("after-g5") + [
    ("POST", "/_snapshot/r1/g5/_restore?wait_for_completion=true", {"indices": "nomatch*", "include_global_state": "true"}, "full"),
]

out = []
for m, p, body, check in steps:
    st, b = call(m, p, body)
    s = {"method": m, "path": p, "body": body, "check": check, "status": st, "response": b}
    if p == "/_ingest/pipeline" and st == 404:
        s["check"] = "body"
        s["note"] = "no pipelines at all: the real server answers 404 {}, Brief 200 {} (outside the snapshot code)"
    if p == "/_cluster/settings" and m == "PUT":
        s["check"] = "status"
        s["note"] = "the real server echoes only this request's settings, Brief the whole state (outside the snapshot code)"
    out.append(s)
    print(st, m, p, json.dumps(b)[:200])

# leave the server clean
for n in ["g1", "g2", "g3", "g5"]: call("DELETE", "/_snapshot/r1/" + n)
call("DELETE", "/_snapshot/r1")
call("DELETE", "/*gs-idx")
with open(OUT, "w") as f:
    json.dump({"source": "OpenSearch 3.10.1 (opensearchproject/opensearch:latest, security off), recorded by record.py in this directory",
               "steps": out}, f, indent=1)
    f.write("\n")
