#!/usr/bin/env python3
"""Record the alerting and notifications goldens from a real OpenSearch
3.10.1 (with the alerting and notifications plugins, security off).

    python3 record.py [http://127.0.0.1:9278] [scenario ...]

Each scenario is a list of steps replayed by os_alerting_test.go /
os_notify_test.go (TestOS_AlertingGoldens, TestOS_NotifGoldens):

  {"method","path","body","status","resp"[,"save"][,"pick"][,"ignore"]}
      an HTTP exchange. "save" names values of the response (dotted
      paths) that later steps use as $NAME; "pick" keeps only the
      elements of a list whose key starts with "alert-" or names a saved
      value (the server is shared); "ignore" lists dotted paths not
      compared.
  {"hooks": [...]}
      the requests the webhook listener received since the previous
      hooks step: method, path, content_type, body, x_a (the X-A header).

$HOOK is the base URL of a webhook listener on 127.0.0.1 (one run by this
script here, one run by the test there). Every object this script makes is
named alert-*, and it deletes them at the end.
"""
import http.server, json, sys, threading, urllib.request, urllib.error, os, re, time

BASE = 'http://127.0.0.1:9278'
HERE = os.path.dirname(os.path.abspath(__file__))

hook_log = []
class Hook(http.server.BaseHTTPRequestHandler):
    def do_ANY(self):
        n = int(self.headers.get('content-length') or 0)
        b = self.rfile.read(n).decode()
        hook_log.append({"method": self.command, "path": self.path,
                         "content_type": self.headers.get('content-type'), "body": b,
                         "x_a": self.headers.get('x-a')})
        code = 500 if 'fail' in self.path else 200
        self.send_response(code)
        self.send_header('content-type', 'text/plain')
        self.end_headers()
        self.wfile.write(b'ok-reply' if code == 200 else b'bad')
    do_POST = do_PUT = do_GET = do_PATCH = do_ANY
    def log_message(self, *a): pass

def call(method, path, body):
    data = None
    if body is not None:
        data = (body if isinstance(body, str) else json.dumps(body)).encode()
    req = urllib.request.Request(BASE + path, data=data, method=method)
    if data is not None:
        req.add_header('Content-Type', 'application/json')
    try:
        r = urllib.request.urlopen(req, timeout=60)
        code, raw = r.status, r.read()
    except urllib.error.HTTPError as e:
        code, raw = e.code, e.read()
    try:
        return code, json.loads(raw) if raw else None
    except Exception:
        return code, raw.decode()

def getp(v, path):
    for p in path.split('.'):
        if isinstance(v, list):
            v = v[int(p)]
        elif isinstance(v, dict):
            v = v.get(p)
        else:
            return None
    return v

def subst(x, vars):
    if isinstance(x, str):
        for k in sorted(vars, key=len, reverse=True):
            x = x.replace('$' + k, str(vars[k]))
        return x
    if isinstance(x, list):
        return [subst(y, vars) for y in x]
    if isinstance(x, dict):
        return {subst(k, vars): subst(v, vars) for k, v in x.items()}
    return x

def run(name, steps, hook):
    vars = {'HOOK': hook}
    out = []
    for s in steps:
        if 'hooks' in s:
            time.sleep(0.3)
            got = list(hook_log)
            hook_log.clear()
            out.append({'hooks': got})
            continue
        if 'sleep' in s:
            time.sleep(s['sleep'])
            continue
        path = subst(s['path'], vars)
        body = subst(s.get('body'), vars)
        code, resp = call(s['method'], path, body)
        st = {'method': s['method'], 'path': s['path'], 'body': s.get('body'), 'status': code, 'resp': resp}
        for k in ('save', 'pick', 'ignore', 'note'):
            if k in s:
                st[k] = s[k]
        for k, p in s.get('save', {}).items():
            vars[k] = getp(resp, p)
            st.setdefault('saved', {})[k] = vars[k]
        out.append(st)
        if s.get('expect') and code != s['expect']:
            print('  %s %s: status %d, expected %d: %s' % (s['method'], path, code, s['expect'], json.dumps(resp)[:400]))
    return out

def S(method, path, body=None, **kw):
    d = {'method': method, 'path': path, 'body': body}
    d.update(kw)
    return d

H = {'hooks': True}
NC = '/_plugins/_notifications/configs'
MON = '/_plugins/_alerting/monitors'

def wh(id, name, path='/hook', **extra):
    w = {'url': '$HOOK' + path}
    w.update(extra)
    return {'config_id': id, 'config': {'name': name, 'description': 'desc ' + name, 'config_type': 'webhook', 'is_enabled': True, 'webhook': w}}

LOGS = [
    {"ts": "2026-12-07T00:00:00Z", "level": "error", "msg": "disk full", "bytes": 100, "host": "h1"},
    {"ts": "2026-12-07T00:01:00Z", "level": "info", "msg": "ok", "bytes": 50, "host": "h2"},
    {"ts": "2026-12-07T00:02:00Z", "level": "error", "msg": "cpu hot", "bytes": 70, "host": "h1"},
    {"ts": "2026-12-07T00:03:00Z", "level": "warn", "msg": "say \"hi\" <b>&amp;", "bytes": 7.5, "host": "h3"},
]
LOGS_MAPPING = {"mappings": {"properties": {"ts": {"type": "date"}, "level": {"type": "keyword"}, "msg": {"type": "text"}, "bytes": {"type": "double"}, "host": {"type": "keyword"}}}}

def logs_setup():
    steps = [S('DELETE', '/alert-logs'), S('PUT', '/alert-logs', LOGS_MAPPING, ignore=['']) ]
    for i, d in enumerate(LOGS):
        steps.append(S('PUT', '/alert-logs/_doc/%d?refresh=true' % (i + 1), d, ignore=['']))
    steps[0]['ignore'] = ['']
    return steps

# ---------------- notifications ----------------

notify_configs = [
    S('GET', '/_plugins/_notifications/features'),
    S('GET', NC + '/alert-n-wh'),
    S('POST', NC, wh('alert-n-wh', 'alert n wh', header_params={'X-A': 'b'}, method='POST')),
    S('POST', NC, wh('alert-n-wh', 'alert n wh')),
    S('POST', NC, {'config': {'name': 'alert n auto', 'config_type': 'webhook', 'webhook': {'url': '$HOOK/auto'}}}, save={'AUTO': 'config_id'}),
    S('GET', NC + '/alert-n-wh'),
    S('GET', NC + '/$AUTO'),
    S('POST', NC, {'config': {'name': 'x', 'webhook': {'url': 'http://a/'}}}),
    S('POST', NC, {'config': {'config_type': 'webhook', 'webhook': {'url': 'http://a/'}}}),
    S('POST', NC, {'config': {'name': 'x', 'config_type': 'webhook'}}),
    S('POST', NC, {'config': {'name': 'x', 'config_type': 'bogus'}}),
    S('POST', NC, {'config': {'name': 'x', 'config_type': 'webhook', 'webhook': {'url': 'ftp://a/'}}}),
    S('POST', NC, {'config': {'name': 'x', 'config_type': 'slack', 'slack': {'url': 'http://127.0.0.1/x'}}}),
    S('POST', NC, {'config': {'name': 'x', 'config_type': 'chime', 'chime': {'url': 'http://127.0.0.1/x'}}}),
    S('POST', NC, {'config': {'name': 'x', 'config_type': 'microsoft_teams', 'microsoft_teams': {'url': 'http://127.0.0.1/x'}}}),
    S('POST', NC, {'config_id': 'alert-n-slack', 'config': {'name': 'alert n slack', 'config_type': 'slack', 'slack': {'url': 'https://hooks.slack.com/services/T0/B0/xyz'}}}),
    S('POST', NC, {'config_id': 'alert-n-chime', 'config': {'name': 'alert n chime', 'config_type': 'chime', 'chime': {'url': 'https://hooks.chime.aws/incomingwebhooks/abc?token=def'}}}),
    S('POST', NC, {'config_id': 'alert-n-teams', 'config': {'name': 'alert n teams', 'config_type': 'microsoft_teams', 'microsoft_teams': {'url': 'https://example.webhook.office.com/webhookb2/abc'}}}),
    S('POST', NC, {'config_id': 'alert-n-sns', 'config': {'name': 'alert n sns', 'config_type': 'sns', 'sns': {'topic_arn': 'arn:aws:sns:us-east-1:123456789012:t', 'role_arn': 'arn:aws:iam::123456789012:role/r'}}}),
    S('POST', NC, {'config_id': 'alert-n-smtp', 'config': {'name': 'alert n smtp', 'config_type': 'smtp_account', 'smtp_account': {'host': '127.0.0.1', 'port': 1, 'method': 'none', 'from_address': 'a@b.com'}}}),
    S('POST', NC, {'config_id': 'alert-n-email', 'config': {'name': 'alert n email', 'config_type': 'email', 'email': {'email_account_id': 'alert-n-smtp', 'recipient_list': [{'recipient': 'x@y.com'}], 'email_group_id_list': []}}}),
    S('POST', NC, {'config_id': 'alert-n-grp', 'config': {'name': 'alert n grp', 'config_type': 'email_group', 'email_group': {'recipient_list': [{'recipient': 'z@y.com'}]}}}),
    S('POST', NC, {'config_id': 'alert-n-ses', 'config': {'name': 'alert n ses', 'config_type': 'ses_account', 'ses_account': {'region': 'us-east-1', 'role_arn': 'arn:aws:iam::123456789012:role/r', 'from_address': 'a@b.com'}}}),
    S('GET', NC + '?config_id_list=alert-n-slack,alert-n-chime,alert-n-teams,alert-n-sns,alert-n-smtp,alert-n-email,alert-n-grp,alert-n-ses'),
    S('PUT', NC + '/alert-n-wh', {'config': {'name': 'alert n wh v2', 'config_type': 'webhook', 'webhook': {'url': '$HOOK/hook2'}}}),
    S('GET', NC + '/alert-n-wh'),
    S('PUT', NC + '/alert-n-wh', {'config': {'name': 'x', 'config_type': 'slack', 'slack': {'url': 'https://hooks.slack.com/services/x'}}}),
    S('PUT', NC + '/alert-n-nope', {'config': {'name': 'x', 'config_type': 'webhook', 'webhook': {'url': 'http://a/'}}}),
    S('GET', NC + '?config_id_list=alert-n-wh,$AUTO,alert-n-slack&sort_field=name&sort_order=desc'),
    S('GET', NC + '?config_id_list=alert-n-wh,$AUTO,alert-n-slack&sort_field=name&sort_order=asc&from_index=1&max_items=1'),
    S('GET', NC + '?config_id_list=alert-n-wh,$AUTO,alert-n-slack&config_type=webhook'),
    S('GET', NC + '?config_id_list=alert-n-wh,alert-n-zz'),
    S('GET', NC + '?bogus=1'),
    S('GET', '/_plugins/_notifications/channels', pick={'channel_list': 'config_id'}, ignore=['total_hits']),
    S('POST', '/_plugins/_notifications/feature/test/alert-n-wh'),
    H,
    S('GET', '/_plugins/_notifications/feature/test/$AUTO'),
    H,
    S('POST', NC, wh('alert-n-fail', 'alert n fail', path='/fail')),
    S('POST', '/_plugins/_notifications/feature/test/alert-n-fail'),
    H,
    S('POST', '/_plugins/_notifications/feature/test/alert-n-nope'),
    S('POST', '/_plugins/_notifications/feature/test/alert-n-sns'),
    S('POST', '/_plugins/_notifications/feature/test/alert-n-smtp'),
    S('PUT', NC + '/alert-n-fail', {'config': {'name': 'alert n fail', 'config_type': 'webhook', 'is_enabled': False, 'webhook': {'url': '$HOOK/fail'}}}),
    S('POST', '/_plugins/_notifications/feature/test/alert-n-fail'),
    S('DELETE', NC + '/alert-n-nope'),
    S('DELETE', NC + '?config_id_list=alert-n-slack,alert-n-zz'),
    S('DELETE', NC + '/$AUTO'),
    S('DELETE', NC + '?config_id_list=alert-n-wh,alert-n-slack,alert-n-chime,alert-n-teams,alert-n-sns,alert-n-smtp,alert-n-email,alert-n-grp,alert-n-ses,alert-n-fail'),
    S('GET', NC + '/alert-n-wh'),
]

# ---------------- alerting: monitor CRUD ----------------

def qmon(name, query, triggers=None, enabled=True, sched=None):
    return {"type": "monitor", "monitor_type": "query_level_monitor", "name": name, "enabled": enabled,
            "schedule": sched or {"period": {"interval": 1, "unit": "DAYS"}},
            "inputs": [{"search": {"indices": ["alert-logs"], "query": query}}],
            "triggers": triggers or []}

def qtrig(name, src, actions=None, sev="1"):
    return {"query_level_trigger": {"name": name, "severity": sev, "condition": {"script": {"source": src, "lang": "painless"}}, "actions": actions or []}}

def act(name, dest, msg, subj=None, **kw):
    a = {"name": name, "destination_id": dest, "message_template": {"source": msg}}
    if subj is not None:
        a["subject_template"] = {"source": subj}
    a.update(kw)
    return a

M1 = qmon("alert-m1", {"size": 0, "query": {"term": {"level": "error"}}},
          [qtrig("t1", "ctx.results[0].hits.total.value > 0",
                 [act("a1", "alert-wh", "Monitor {{ctx.monitor.name}} found {{ctx.results.0.hits.total.value}} errors", "subj {{ctx.trigger.name}}", throttle_enabled=False)])])

monitor_crud = logs_setup() + [
    S('POST', NC, wh('alert-wh', 'alert wh'), ignore=['']),
    S('GET', MON + '/alert-nope'),
    S('DELETE', MON + '/alert-nope'),
    S('POST', MON, {"type": "monitor", "name": "alert-bad"}),
    S('POST', MON, {"type": "monitor", "monitor_type": "query_level_monitor", "schedule": {"period": {"interval": 1, "unit": "MINUTES"}}, "inputs": []}),
    S('POST', MON, {"type": "monitor", "monitor_type": "query_level_monitor", "name": "alert-bad", "schedule": {"period": {"interval": 0, "unit": "MINUTES"}}, "inputs": []}),
    S('POST', MON, {"type": "monitor", "monitor_type": "query_level_monitor", "name": "alert-bad", "schedule": {"cron": {"expression": "bad", "timezone": "UTC"}}, "inputs": []}),
    S('POST', MON + '?refresh=true', M1, save={'M1': '_id', 'T1': 'monitor.triggers.0.query_level_trigger.id', 'A1': 'monitor.triggers.0.query_level_trigger.actions.0.id'}),
    S('GET', MON + '/$M1'),
    S('POST', MON + '?refresh=true', qmon("alert-m2", {"size": 3, "query": {"bool": {"filter": [{"range": {"ts": {"gte": "2026-01-01", "lt": "2027-01-01"}}}, {"match": {"msg": "disk"}}], "must_not": [{"exists": {"field": "zzz"}}], "should": [{"terms": {"host": ["h1", "h2"]}}, {"match_all": {}}]}},
                                                     "sort": [{"ts": "desc"}], "aggs": {"mx": {"max": {"field": "bytes"}}, "av": {"avg": {"field": "bytes"}}}},
                                         enabled=False, sched={"cron": {"expression": "*/5 * * * *", "timezone": "UTC"}}),
      save={'M2': '_id'}),
    S('GET', MON + '/$M2'),
    S('PUT', MON + '/$M2?refresh=true', qmon("alert-m2b", {"size": 0, "query": {"match_all": {}}}, enabled=True, sched={"period": {"interval": 2, "unit": "HOURS"}})),
    S('GET', MON + '/$M2'),
    S('PUT', MON + '/$M2?if_seq_no=0&if_primary_term=1', qmon("alert-m2c", {"size": 0, "query": {"match_all": {}}})),
    S('PUT', MON + '/alert-nope', qmon("alert-x", {"size": 0, "query": {"match_all": {}}})),
    S('POST', MON + '/_search', {"query": {"terms": {"_id": ["$M1", "$M2"]}}, "sort": [{"monitor.name.keyword": "asc"}]}, ignore=['took']),
    S('GET', MON + '/_search', {"size": 1, "query": {"bool": {"must": [{"match": {"monitor.name": "alert-m2b"}}, {"terms": {"_id": ["$M1", "$M2"]}}]}}}, ignore=['took', 'hits.max_score', 'hits.hits.0._score']),
    S('DELETE', MON + '/$M2?refresh=true'),
    S('GET', MON + '/$M2'),
    S('DELETE', MON + '/$M1?refresh=true'),
    S('DELETE', NC + '/alert-wh', ignore=['']),
    S('DELETE', '/alert-logs', ignore=['']),
]

# ---------------- alerting: query-level runs ----------------

query_run = logs_setup() + [
    S('POST', NC, wh('alert-wh', 'alert wh'), ignore=['']),
    S('POST', NC, wh('alert-whfail', 'alert whfail', path='/fail'), ignore=['']),
    # a dry run of an inline monitor: nothing is sent
    S('POST', MON + '/_execute?dryrun=true', qmon("alert-dry\"q", {"size": 3, "query": {"term": {"host": "h3"}}, "aggs": {"mx": {"max": {"field": "bytes"}}}},
        [qtrig("t1", "ctx.results[0].aggregations.mx.value * 2 > 10",
               [act("a1", "alert-wh", "A={{ctx.results.0.hits.hits.0._source.msg}}|B={{{ctx.results.0.hits.hits.0._source.msg}}}|C={{ctx.results.0.hits.total}}|D={{ctx.results.0.aggregations.mx.value}}|E={{ctx.trigger.severity}}|F={{ctx.monitor.name}}|G={{#ctx.results.0.hits.hits}}{{_id}},{{/ctx.results.0.hits.hits}}|H={{^ctx.alert}}noalert{{/ctx.alert}}|I={{ctx.results.0.hits.hits.0._source.bytes}}|M={{ctx.error}}|N={{ctx.results.0.hits.hits.0._source}}|O={{ctx.monitor.enabled}}|Q={{ctx.results.0.hits.total.value}}|R={{ctx.alert.id}}|L={{ctx.monitor.schedule}}")]),
         qtrig("t2", "return ctx.results[0].hits.hits.size() > 5", sev="3")]),
      ignore=['input_results.results.0.took']),
    H,
    S('POST', MON + '/_execute?dryrun=true', qmon("alert-dry2", {"size": 0, "query": {"match_all": {}}}, [qtrig("t1", "ctx.results[0].hits.total.value > ")])),
    S('POST', MON + '/_execute?dryrun=true', qmon("alert-dry3", {"size": 0, "query": {"match_all": {}}}, [qtrig("t1", "ctx.results[0].nope.value > 0")])),
    S('POST', MON + '/_execute', qmon("alert-dry4", {"size": 0, "query": {"match_all": {}}}, [qtrig("t1", "true", [act("a1", "alert-wh", "inline {{ctx.monitor.name}}")])]),
      ignore=['input_results.results.0.took', 'trigger_results']),
    H,
    S('POST', MON + '?refresh=true', M1 | {"name": "alert-q1"}, save={'M1': '_id', 'T1': 'monitor.triggers.0.query_level_trigger.id', 'A1': 'monitor.triggers.0.query_level_trigger.actions.0.id'}),
    S('GET', MON + '/alerts?monitorId=$M1'),
    S('POST', MON + '/$M1/_execute?dryrun=true', ignore=['input_results.results.0.took']),
    H,
    S('GET', MON + '/alerts?monitorId=$M1'),
    # the first real run: a new ACTIVE alert, the action sent
    S('POST', MON + '/$M1/_execute', ignore=['input_results.results.0.took']),
    H,
    S('GET', MON + '/alerts?monitorId=$M1', save={'AL1': 'alerts.0.id'}),
    S('POST', '/.opendistro-alerting-alerts/_search?expand_wildcards=all', {"query": {"term": {"monitor_id": "$M1"}}}, ignore=['took', 'hits.max_score', 'hits.hits.0._score']),
    # still triggered: the alert is updated, the action sent again
    S('POST', MON + '/$M1/_execute', ignore=['input_results.results.0.took']),
    H,
    S('GET', MON + '/alerts?monitorId=$M1'),
    S('POST', MON + '/$M1/_acknowledge/alerts', {"alerts": ["$AL1", "alert-zz"]}),
    S('POST', MON + '/$M1/_acknowledge/alerts', {"alerts": ["$AL1"]}),
    S('POST', MON + '/$M1/_acknowledge/alerts', {}),
    S('GET', MON + '/alerts?monitorId=$M1&alertState=ACKNOWLEDGED'),
    # acknowledged: no actions
    S('POST', MON + '/$M1/_execute', ignore=['input_results.results.0.took']),
    H,
    # the errors go away: the alert completes and moves to history
    S('POST', '/alert-logs/_update/1?refresh=true', {"doc": {"level": "fixed"}}, ignore=['']),
    S('POST', '/alert-logs/_update/3?refresh=true', {"doc": {"level": "fixed"}}, ignore=['']),
    S('POST', MON + '/$M1/_execute', ignore=['input_results.results.0.took']),
    H,
    S('GET', MON + '/alerts?monitorId=$M1'),
    S('GET', MON + '/alerts?monitorId=$M1&alertState=ACTIVE'),
    S('POST', '/.opendistro-alerting-alerts/_search?expand_wildcards=all', {"query": {"term": {"monitor_id": "$M1"}}}, ignore=['took']),
    S('POST', '/.opendistro-alerting-alert-history-write/_search?expand_wildcards=all', {"query": {"term": {"monitor_id": "$M1"}}}, ignore=['took', 'hits.max_score', 'hits.hits.0._score']),
    # triggered again: a new alert
    S('POST', '/alert-logs/_update/1?refresh=true', {"doc": {"level": "error"}}, ignore=['']),
    S('POST', MON + '/$M1/_execute', ignore=['input_results.results.0.took']),
    H,
    S('GET', MON + '/alerts?monitorId=$M1&sortString=start_time&sortOrder=desc'),
    S('GET', MON + '/alerts?monitorId=$M1&sortString=start_time&sortOrder=desc&size=1&startIndex=1'),
    S('GET', MON + '/alerts?monitorId=$M1&severityLevel=2'),
    S('GET', MON + '/alerts?monitorId=$M1&searchString=alert-q1'),
    S('GET', MON + '/alerts?bogus=1'),
    # throttling
    S('POST', MON + '?refresh=true', qmon("alert-q2", {"size": 0, "query": {"match_all": {}}},
        [qtrig("t1", "ctx.results[0].hits.total.value > 1",
               [act("a1", "alert-wh", "throttled {{ctx.monitor.name}} {{ctx.alert.state}}", throttle_enabled=True, throttle={"value": 10, "unit": "MINUTES"}),
                act("a2", "alert-whfail", "fails")])]),
      save={'M2': '_id', 'T2': 'monitor.triggers.0.query_level_trigger.id', 'A2': 'monitor.triggers.0.query_level_trigger.actions.0.id', 'A3': 'monitor.triggers.0.query_level_trigger.actions.1.id'}),
    S('GET', MON + '/$M2'),
    S('POST', MON + '/$M2/_execute', ignore=['input_results.results.0.took']),
    H,
    S('POST', MON + '/$M2/_execute', ignore=['input_results.results.0.took']),
    H,
    S('GET', MON + '/alerts?monitorId=$M2'),
    # a trigger that fails to run: an ERROR alert
    S('PUT', MON + '/$M2?refresh=true', qmon("alert-q2", {"size": 0, "query": {"match_all": {}}},
        [qtrig("t1", "ctx.results[0].nope.value > 1", [act("a1", "alert-wh", "err {{ctx.error}}")])])),
    S('POST', MON + '/$M2/_execute', ignore=['input_results.results.0.took']),
    H,
    S('GET', MON + '/alerts?monitorId=$M2&sortString=start_time&sortOrder=asc'),
    # deleting a monitor moves its alerts to history as DELETED
    S('DELETE', MON + '/$M1?refresh=true'),
    S('GET', MON + '/alerts?monitorId=$M1&sortString=start_time&sortOrder=asc'),
    S('DELETE', MON + '/$M2?refresh=true'),
    S('GET', MON + '/alerts?monitorId=$M2&alertState=DELETED'),
    S('DELETE', NC + '/alert-wh', ignore=['']),
    S('DELETE', NC + '/alert-whfail', ignore=['']),
    S('DELETE', '/alert-logs', ignore=['']),
]

# ---------------- alerting: bucket-level runs ----------------

BM = {"type": "monitor", "monitor_type": "bucket_level_monitor", "name": "alert-b1", "enabled": True,
      "schedule": {"period": {"interval": 1, "unit": "DAYS"}},
      "inputs": [{"search": {"indices": ["alert-logs"], "query": {"size": 0, "query": {"match_all": {}},
          "aggregations": {"comp": {"composite": {"sources": [{"host": {"terms": {"field": "host"}}}]}, "aggs": {"sb": {"sum": {"field": "bytes"}}}}}}}}],
      "triggers": [{"bucket_level_trigger": {"name": "bt", "severity": "2",
          "condition": {"buckets_path": {"_count": "_count", "s": "sb"}, "parent_bucket_path": "comp", "script": {"source": "params._count > 1 || params.s < 10", "lang": "painless"}},
          "actions": [{"name": "ba", "destination_id": "alert-wh", "message_template": {"source": "{{ctx.monitor.name}} new={{#ctx.newAlerts}}[{{bucket_keys}}]{{/ctx.newAlerts}} dedup={{#ctx.dedupedAlerts}}[{{bucket_keys}}]{{/ctx.dedupedAlerts}} done={{#ctx.completedAlerts}}[{{bucket_keys}}]{{/ctx.completedAlerts}}"},
                       "action_execution_policy": {"action_execution_scope": {"per_execution": {}}}}]}}]}

bucket_run = logs_setup() + [
    S('POST', NC, wh('alert-wh', 'alert wh'), ignore=['']),
    S('POST', MON + '/_execute?dryrun=true', BM, ignore=['input_results.results.0.took', 'input_results.results.0.terminated_early']),
    S('POST', MON + '?refresh=true', BM, save={'B1': '_id', 'BT': 'monitor.triggers.0.bucket_level_trigger.id', 'BA': 'monitor.triggers.0.bucket_level_trigger.actions.0.id'}),
    S('GET', MON + '/$B1'),
    S('POST', MON + '/$B1/_execute', ignore=['input_results.results.0.took', 'input_results.results.0.terminated_early']),
    H,
    S('GET', MON + '/alerts?monitorId=$B1&sortString=start_time&sortOrder=asc', ignore=['alerts']),
    S('POST', '/.opendistro-alerting-alerts/_search?expand_wildcards=all', {"query": {"term": {"monitor_id": "$B1"}}, "sort": [{"agg_alert_content.bucket_keys": "asc"}]}, ignore=['took', 'hits.hits.0.sort', 'hits.hits.1.sort']),
    S('POST', '/alert-logs/_doc/5?refresh=true', {"ts": "2026-12-07T00:04:00Z", "level": "info", "msg": "x", "bytes": 1, "host": "h2"}, ignore=['']),
    S('POST', '/alert-logs/_update/4?refresh=true', {"doc": {"bytes": 70}}, ignore=['']),
    S('POST', MON + '/$B1/_execute', ignore=['input_results.results.0.took', 'input_results.results.0.terminated_early']),
    H,
    S('DELETE', MON + '/$B1?refresh=true'),
    S('DELETE', NC + '/alert-wh', ignore=['']),
    S('DELETE', '/alert-logs', ignore=['']),
]

# ---------------- alerting: doc-level runs ----------------

DM = {"type": "monitor", "monitor_type": "doc_level_monitor", "name": "alert-d1", "enabled": True,
      "schedule": {"period": {"interval": 1, "unit": "DAYS"}},
      "inputs": [{"doc_level_input": {"description": "", "indices": ["alert-logs"],
          "queries": [{"id": "q1", "name": "q1", "query": "level:\"error\"", "tags": ["sev1"]}, {"id": "q2", "name": "q2", "query": "host:\"h3\"", "tags": []}]}}],
      "triggers": [{"document_level_trigger": {"name": "dt", "severity": "1",
          "condition": {"script": {"source": "query[name=q1] || query[tag=sev1]", "lang": "painless"}},
          "actions": [{"name": "da", "destination_id": "alert-wh", "message_template": {"source": "{{ctx.monitor.name}} docs={{#ctx.alerts}}{{related_doc_ids}};{{/ctx.alerts}}"}}]}}]}

doc_run = logs_setup() + [
    S('POST', NC, wh('alert-wh', 'alert wh'), ignore=['']),
    S('POST', MON + '/_execute?dryrun=true', DM, ignore=['trigger_results']),
    S('POST', MON + '?refresh=true', DM, save={'D1': '_id', 'DT': 'monitor.triggers.0.document_level_trigger.id'}),
    S('GET', MON + '/$D1'),
    S('POST', MON + '/$D1/_execute', ignore=['trigger_results.$DT.action_results']),
    H,
    S('POST', '/alert-logs/_doc/6?refresh=true', {"ts": "2026-12-07T00:05:00Z", "level": "error", "msg": "new", "bytes": 1, "host": "h2"}, ignore=['']),
    S('POST', MON + '/$D1/_execute', ignore=['trigger_results.$DT.action_results']),
    H,
    S('GET', MON + '/alerts?monitorId=$D1', ignore=['alerts.0.id', 'alerts.0.finding_ids', 'alerts.0.execution_id']),
    S('DELETE', MON + '/$D1?refresh=true'),
    S('DELETE', NC + '/alert-wh', ignore=['']),
    S('DELETE', '/alert-logs', ignore=['']),
]

# ---------------- alerting: workflows (composite monitors) ----------------

WF = '/_plugins/_alerting/workflows'

def wflow(name, delegates, triggers=None, enabled=False):
    return {"name": name, "workflow_type": "composite", "enabled": enabled,
            "schedule": {"period": {"interval": 1, "unit": "DAYS"}},
            "inputs": [{"composite_input": {"sequence": {"delegates": [{"order": i + 1, "monitor_id": m} for i, m in enumerate(delegates)]}}}],
            "triggers": triggers or []}

def ctrig(id, name, src, actions=None, sev="1"):
    return {"chained_alert_trigger": {"id": id, "name": name, "severity": sev, "condition": {"script": {"source": src, "lang": "painless"}}, "actions": actions or []}}

TOOK = ['monitor_run_results.0.input_results.results.0.took', 'monitor_run_results.1.input_results.results.0.took']

workflow_run = logs_setup() + [
    S('POST', NC, wh('alert-wh', 'alert wh'), ignore=['']),
    S('POST', MON + '?refresh=true', qmon("alert-wq1", {"size": 0, "query": {"term": {"level": "error"}}},
        [qtrig("t1", "ctx.results[0].hits.total.value > 0")], enabled=False), save={'Q1': '_id', 'T1': 'monitor.triggers.0.query_level_trigger.id'}),
    S('POST', MON + '?refresh=true', qmon("alert-wq2", {"size": 0, "query": {"term": {"level": "fatal"}}},
        [qtrig("t2", "ctx.results[0].hits.total.value > 0")], enabled=False), save={'Q2': '_id', 'T2': 'monitor.triggers.0.query_level_trigger.id'}),
    # invalid workflows
    S('POST', WF, wflow("alert-wbad", [])),
    S('POST', WF, wflow("alert-wbad", ["alert-nope"])),
    S('POST', WF, wflow("alert-wbad", ["$Q1", "$Q1"])),
    S('POST', WF, {"name": "alert-wbad", "workflow_type": "composite", "schedule": {"period": {"interval": 1, "unit": "DAYS"}},
                   "inputs": [{"composite_input": {"sequence": {"delegates": [{"order": 2, "monitor_id": "$Q1"}, {"order": 2, "monitor_id": "$Q2"}]}}}]}),
    # accepted: a trigger may name a monitor outside the delegates
    S('POST', WF, wflow("alert-wodd", ["$Q1"], [ctrig("c1", "c1", "monitor[id=$Q2]")]), save={'WODD': '_id'}),
    S('DELETE', WF + '/$WODD'),
    S('GET', WF + '/alert-nope'),
    S('DELETE', WF + '/alert-nope'),
    S('POST', WF + '/alert-nope/_execute'),
    # a workflow of two query monitors with chained triggers
    S('POST', WF + '?refresh=true', wflow("alert-wf", ["$Q1", "$Q2"],
        [ctrig("c1", "both-ish", "monitor[id=$Q1] && !monitor[id=$Q2]", [act("a1", "alert-wh", "wf {{ctx.workflow.name}} {{ctx.trigger.name}}")]),
         ctrig("c2", "second", "monitor[id=$Q2]", sev="2"),
         ctrig("c3", "either", "monitor[id=$Q1] || monitor[id=$Q2]", sev="3")]),
      save={'W': '_id', 'A1': 'workflow.triggers.0.chained_alert_trigger.actions.0.id'}),
    S('GET', WF + '/$W'),
    S('GET', MON + '/$Q1'),
    S('POST', WF + '/$W/_execute?dryrun=true', ignore=TOOK),
    H,
    S('GET', WF + '/alerts?workflowIds=$W&getAssociatedAlerts=true'),
    S('POST', WF + '/$W/_execute', ignore=TOOK),
    H,
    S('GET', WF + '/alerts?workflowIds=$W&getAssociatedAlerts=true', ignore=['associatedAlerts.0.id', 'alerts.0.associated_alert_ids', 'alerts.1.associated_alert_ids']),
    S('GET', WF + '/alerts?workflowIds=$W'),
    S('GET', MON + '/alerts?monitorId=$Q1'),
    S('GET', MON + '/alerts?workflowIds=$W'),
    # update: drop the second delegate and its trigger
    S('PUT', WF + '/$W?refresh=true', wflow("alert-wf2", ["$Q1"], [ctrig("c1", "first", "monitor[id=$Q1]")])),
    S('GET', WF + '/$W'),
    S('DELETE', MON + '/$Q1'),
    S('DELETE', WF + '/$W'),
    S('GET', WF + '/$W'),
    S('DELETE', MON + '/$Q1?refresh=true'),
    S('DELETE', MON + '/$Q2?refresh=true'),
    S('DELETE', NC + '/alert-wh', ignore=['']),
    S('DELETE', '/alert-logs', ignore=['']),
]

SCENARIOS = {
    'os_notifications/configs': notify_configs,
    'os_alerting/monitor_crud': monitor_crud,
    'os_alerting/query_run': query_run,
    'os_alerting/bucket_run': bucket_run,
    'os_alerting/workflow_run': workflow_run,
    # doc_run hangs OpenSearch 3.10.1's doc-level runner on a shared
    # server; os_alerting_test.go pins the doc-level shapes by hand.
}

def main():
    global BASE
    args = sys.argv[1:]
    if args and args[0].startswith('http'):
        BASE = args.pop(0)
    srv = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Hook)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    hook = 'http://127.0.0.1:%d' % srv.server_address[1]
    for name, steps in SCENARIOS.items():
        if args and name.split('/')[1] not in args:
            continue
        print(name)
        hook_log.clear()
        out = run(name, steps, hook)
        path = os.path.join(HERE, '..', name + '.json')
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'w') as f:
            json.dump({'steps': out}, f, indent=1)
            f.write('\n')

if __name__ == '__main__':
    main()
