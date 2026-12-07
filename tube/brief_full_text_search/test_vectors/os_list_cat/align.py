import json, os, sys, urllib.request, urllib.parse
# For each _cat table, find the right-aligned columns: with v and a single
# column, a right-aligned column pads on the left.
O = "http://127.0.0.1:9278"
D = sys.argv[1]
tables = {
    "indices": "/_cat/indices/list-*",
    "shards": "/_cat/shards/list-*",
    "segments": "/_cat/segments/list-a",
    "allocation": "/_cat/allocation",
    "thread_pool": "/_cat/thread_pool",
    "tasks": "/_cat/tasks",
    "nodeattrs": "/_cat/nodeattrs",
    "fielddata": "/_cat/fielddata",
    "count": "/_cat/count",
    "segment_replication": "/_cat/segment_replication",
    "pending_tasks": "/_cat/pending_tasks",
    "repositories": "/_cat/repositories",
}
out = {}
for t, path in tables.items():
    cols = [l.split(" | ")[0].strip() for l in open(os.path.join(D, "help_%s.txt" % t)).read().rstrip("\n").split("\n")]
    right, unknown = [], []
    for c in cols:
        u = O + path + "?v&h=" + urllib.parse.quote(c)
        lines = urllib.request.urlopen(u).read().decode().rstrip("\n").split("\n")
        if any(l.startswith(" ") for l in lines):
            right.append(c)
        elif len(set(len(l) for l in lines)) <= 1 and all(l.strip() for l in lines):
            unknown.append(c)
    out[t] = {"right": right, "unknown": unknown}
json.dump(out, open(os.path.join(D, "right_aligned.json"), "w"), indent=1)
for t, v in out.items():
    print(t, "right:", v["right"], "unknown:", v["unknown"])
