#!/usr/bin/env python3
"""Endpoint inventory of an esproxy capture (OPENSEARCH_DASH_SPEC 8.2):
(method, path template, query params) -> count, status codes."""
import json, re, sys, collections
def tmpl(p):
    parts = p.strip('/').split('/') if p != '/' else ['']
    out = []
    for i, x in enumerate(parts):
        if x.startswith('_') or x == '':
            out.append(x)
        elif i == 0:
            out.append('{index}')
        else:
            out.append('{x}')
    return '/' + '/'.join(out)
inv = collections.defaultdict(lambda: [0, set(), set()])
for f in sys.argv[1:]:
    for l in open(f):
        e = json.loads(l)
        k = (e['method'], tmpl(e['path']))
        inv[k][0] += 1
        inv[k][1].add(e['status'])
        for q in (e.get('query') or '').split('&'):
            if q:
                inv[k][2].add(q.split('=')[0])
for (m, p), (n, st, qs) in sorted(inv.items(), key=lambda x: (x[0][1], x[0][0])):
    print(f"{n:5d} {m:6s} {p:45s} {sorted(st)} {','.join(sorted(qs))}")
