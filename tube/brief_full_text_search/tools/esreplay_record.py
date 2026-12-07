#!/usr/bin/env python3
"""Record a replay fixture from real Elasticsearch.

  tools/esreplay_record.py <steps.json> <out.json> [es-url]

steps.json is a list of {method, path, query, reqBody}; a reqBody of
{"ndjson": [...]} is sent as NDJSON. Every index the steps create is
deleted first. The fixture adds ES's status and respBody to each step;
TestES_KibanaReplay requires the same from Brief.
"""
import json, sys, urllib.request, urllib.error

steps = json.load(open(sys.argv[1]))
es = sys.argv[3] if len(sys.argv) > 3 else "http://127.0.0.1:9277"
HDR = {"Accept": "application/vnd.elasticsearch+json; compatible-with=9",
       "X-Elastic-Product-Origin": "kibana"}

def call(method, path, query, body):
    url = es + path + ("?" + query if query else "")
    data, ct = None, "application/vnd.elasticsearch+json; compatible-with=9"
    if isinstance(body, dict) and list(body) == ["ndjson"]:
        data = "".join(json.dumps(x) + "\n" for x in body["ndjson"]).encode()
        ct = "application/vnd.elasticsearch+x-ndjson; compatible-with=9"
    elif body is not None:
        data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers=dict(HDR, **{"Content-Type": ct}))
    try:
        with urllib.request.urlopen(req) as r:
            raw, status = r.read(), r.status
    except urllib.error.HTTPError as e:
        raw, status = e.read(), e.code
    return status, (json.loads(raw) if raw[:1] == b"{" else None)

for s in steps:
    if s["method"] == "PUT" and s["path"].count("/") == 1:
        call("DELETE", s["path"], "", None)
out = []
for s in steps:
    st, body = call(s["method"], s["path"], s.get("query", ""), s.get("reqBody"))
    out.append(dict(s, query=s.get("query", ""), status=st, respBody=body))
    print(st, s["method"], s["path"], file=sys.stderr)
json.dump(out, open(sys.argv[2], "w"), indent=1, sort_keys=True)
