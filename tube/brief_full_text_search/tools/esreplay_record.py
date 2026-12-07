#!/usr/bin/env python3
"""Record a replay fixture from real Elasticsearch or real OpenSearch.

  tools/esreplay_record.py [--target URL] [--os|--es] <steps.json> <out.json> [URL]

steps.json is a list of {method, path, query, reqBody[, check]}; a reqBody
of {"ndjson": [...]} is sent as NDJSON. A fixture is itself a valid
steps file, so `tools/esreplay_record.py f.json f.json` re-records it.
Every index the steps create (a PUT of /<name>) is deleted first and
again afterwards. The fixture adds the server's status and respBody to
each step; TestES_KibanaReplay requires the same from Brief.

The dialect follows the output name: os_*.json is recorded with
OpenSearch-Dashboards' headers against real OpenSearch (default
http://127.0.0.1:9278), anything else with Kibana's headers against
real Elasticsearch (default http://127.0.0.1:9277). --os/--es override.

The literal $SCROLL_ID in a path, query or body is replaced by the
_scroll_id of the latest response that carried one, as the test does.

OpenSearch: real OSD's index is .kibana; record goldens against
gold-kibana and other gold-* names only (the reference servers are
shared).
"""
import argparse, json, os, sys, urllib.parse, urllib.request, urllib.error

ap = argparse.ArgumentParser()
ap.add_argument("steps")
ap.add_argument("out")
ap.add_argument("url", nargs="?")
ap.add_argument("--target")
g = ap.add_mutually_exclusive_group()
g.add_argument("--os", action="store_true", help="OpenSearch-Dashboards headers")
g.add_argument("--es", action="store_true", help="Kibana headers")
a = ap.parse_args()

steps = json.load(open(a.steps))
is_os = a.os or (not a.es and os.path.basename(a.out).startswith("os_"))
target = a.target or a.url or ("http://127.0.0.1:9278" if is_os else "http://127.0.0.1:9277")

if is_os:
    # OSD 3.x, opensearch-js 2.13: src/core/server/opensearch/default_headers.ts
    HDR = {"x-opensearch-product-origin": "opensearch-dashboards"}
    JSON_CT, NDJSON_CT = "application/json", "application/x-ndjson"
else:
    HDR = {"Accept": "application/vnd.elasticsearch+json; compatible-with=9",
           "X-Elastic-Product-Origin": "kibana"}
    JSON_CT = "application/vnd.elasticsearch+json; compatible-with=9"
    NDJSON_CT = "application/vnd.elasticsearch+x-ndjson; compatible-with=9"

vars_ = {}

def subst(v, path=False):
    if isinstance(v, str):
        for k, x in vars_.items():
            v = v.replace("$" + k, urllib.parse.quote(x, safe="") if path else x)
        return v
    if isinstance(v, list):
        return [subst(x) for x in v]
    if isinstance(v, dict):
        return {k: subst(x) for k, x in v.items()}
    return v

def call(method, path, query, body):
    url = target + subst(path, True) + ("?" + subst(query, True) if query else "")
    data, ct = None, JSON_CT
    body = subst(body)
    if isinstance(body, dict) and list(body) == ["ndjson"]:
        data = "".join(json.dumps(x) + "\n" for x in body["ndjson"]).encode()
        ct = NDJSON_CT
    elif body is not None:
        data = json.dumps(body).encode()
    h = dict(HDR)
    if data is not None or not is_os:
        h["Content-Type"] = ct
    req = urllib.request.Request(url, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req) as r:
            raw, status = r.read(), r.status
    except urllib.error.HTTPError as e:
        raw, status = e.read(), e.code
    out = json.loads(raw) if raw[:1] in (b"{", b"[") else None
    if isinstance(out, dict) and isinstance(out.get("_scroll_id"), str):
        vars_["SCROLL_ID"] = out["_scroll_id"]
    return status, out

created = [s["path"] for s in steps if s["method"] == "PUT" and s["path"].count("/") == 1]
if is_os:
    bad = [p for p in created if not p.startswith("/gold-")]
    if bad and target.endswith(":9278"):
        sys.exit("refusing to create %s on the shared OpenSearch: use gold-* names" % bad)
for p in created:
    call("DELETE", p, "", None)
out = []
for s in steps:
    st, body = call(s["method"], s["path"], s.get("query", ""), s.get("reqBody"))
    rec = {k: v for k, v in s.items() if k not in ("status", "respBody")}
    out.append(dict(rec, query=s.get("query", ""), status=st, respBody=body))
    print(st, s["method"], s["path"], file=sys.stderr)
for p in created:
    call("DELETE", p, "", None)
json.dump(out, open(a.out, "w"), indent=1, sort_keys=True)
