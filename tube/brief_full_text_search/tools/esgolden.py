#!/usr/bin/env python3
"""Record real Elasticsearch answers for the differential search test.

  tools/esgolden.py http://127.0.0.1:9200

Runs test_vectors/search/setup.json, then every case of
test_vectors/search/cases.json, and writes test_vectors/search/golden.json:
{name: {"status": N, "body": response}} with volatile fields (took,
_shards, pit ids) removed. es_search_test.go requires Brief to match.
"""
import json, os, sys, urllib.request, urllib.error

here = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "test_vectors", "search")
es = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://127.0.0.1:9200"

def call(method, path, body=None, ndjson=None):
    data, ct = None, "application/json"
    if ndjson is not None:
        data, ct = ndjson.encode(), "application/x-ndjson"
    elif body is not None:
        data = json.dumps(body).encode()
    req = urllib.request.Request(es + path, data=data, method=method, headers={"Content-Type": ct})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.load(e)

def scrub(v):
    if isinstance(v, dict):
        return {k: scrub(x) for k, x in v.items() if k not in ("took", "_shards", "pit_id", "_scroll_id", "index_uuid")}
    if isinstance(v, list):
        return [scrub(x) for x in v]
    return v

for idx in ("s1", "s4", "weblogs"):
    call("DELETE", "/" + idx)
for s in json.load(open(os.path.join(here, "setup.json"))):
    st, b = call(s["method"], s["path"], s.get("body"), s.get("ndjson"))
    if st >= 300 or (isinstance(b, dict) and b.get("errors")):
        sys.exit("setup %s %s: %s %s" % (s["method"], s["path"], st, json.dumps(b)[:400]))
out = {}
for c in json.load(open(os.path.join(here, "cases.json"))):
    st, b = call(c["method"], c["path"], c.get("body"), c.get("ndjson"))
    out[c["name"]] = {"status": st, "body": scrub(b)}
json.dump(out, open(os.path.join(here, "golden.json"), "w"), indent=1, sort_keys=True)
print("recorded %d cases" % len(out))
