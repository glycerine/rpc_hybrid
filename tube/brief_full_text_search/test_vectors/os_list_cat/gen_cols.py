import json, sys
import os
G = os.path.dirname(os.path.abspath(__file__)) + "/"
tables = [
 ("osIndicesCols","indices","all_indices_b.json"),
 ("osShardsCols","shards","all_shards_b.json"),
 ("osSegmentsCols","segments",None),
 ("osAllocationCols","allocation",None),
 ("osSegRepCols","segment_replication",None),
 ("osCountCols","count",None),
 ("osThreadPoolCols","thread_pool",None),
 ("osFielddataCols","fielddata",None),
 ("osPendingTasksCols","pending_tasks",None),
 ("osRepositoriesCols","repositories",None),
 ("osTasksCols","tasks",None),
 ("osNodeattrsCols","nodeattrs",None),
]
out = ["// Code generated from OpenSearch 3.10.1's _cat help (?help) and default",
       "// headers (?v); see os_cat_more.go. Regenerate rather than edit.","",
       "package brief",""]
def q(s): return json.dumps(s)
right = json.load(open(G+"right_aligned.json"))
import re
def norm(v):
    # an idle counter's rendering: bytes 0b, times 0s, counts 0
    if v is None: return None
    if re.fullmatch(r"-?\d+", v): return "0" if v != "-1" else "-1"
    if re.fullmatch(r"[\d.]+(b|kb|mb|gb|tb|pb)", v): return "0b"
    if re.fullmatch(r"[\d.]+(d|h|m|s|ms|micros|nanos)", v): return "0s"
    return v
for var, name, zf in tables:
    defs = open(G+"def_%s.txt"%name).read().split()
    zero = json.load(open(G+zf))[0] if zf else None
    out.append("var %s = []osCatCol{" % var)
    zeros = []
    for line in open(G+"help_%s.txt"%name).read().rstrip("\n").split("\n"):
        parts = line.split(" | ")
        assert len(parts)==3, line
        n = parts[0].rstrip(); al = parts[1].strip(); d = parts[2].rstrip()
        als = "nil" if al=="" else "[]string{" + ", ".join(q(x) for x in al.split(",")) + "}"
        hid = "" if n in defs else ", hidden: true"
        if n in right[name]["right"]:
            hid += ", right: true"
        out.append("\t{name: %s, aliases: %s, desc: %s%s}," % (q(n), als, q(d), hid))
        if zero is not None:
            v = zero.get(n, "MISSING")
            assert v != "MISSING", (name, n)
            zeros.append(norm(v))
    out.append("}")
    out.append("")
    if zero is not None:
        out.append("// %sZero is each column's value for an empty, idle copy." % var)
        out.append("var %sZero = []any{" % var)
        for z in zeros:
            out.append("\tnil," if z is None else "\t%s," % q(z))
        out.append("}")
        out.append("")
print("\n".join(out))
