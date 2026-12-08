package brief

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

// Running monitors: the _execute API (dry runs and real runs) and the
// scheduler that runs enabled monitors on their period or cron schedule,
// as the plugin's MonitorRunnerService does on its job-scheduler ticks.
// A run reads the inputs (a search, or for document-level monitors the
// queries over documents new since the last run), evaluates each
// trigger's Painless condition (the subset Brief runs, DETAILED_DESIGN
// §20.7), keeps one alert per trigger (per bucket for bucket-level
// monitors, per document for document-level ones) in the alert indices,
// and runs the trigger's actions: mustache templates rendered over the
// run's ctx and sent through notification channels (os_notify.go), with
// throttling. The scheduler runs on the controller node; tests stop it
// with alertManual and drive it with alertTick and alertAdvance.

// alertTickInterval is how often the scheduler looks for due monitors.
var alertTickInterval = time.Second

var alertUnits = map[string]time.Duration{
	"MILLIS": time.Millisecond, "SECONDS": time.Second, "MINUTES": time.Minute, "HOURS": time.Hour,
	"HALF_DAYS": 12 * time.Hour, "DAYS": 24 * time.Hour, "WEEKS": 7 * 24 * time.Hour,
}

type alertRT struct {
	pass   sync.Mutex // one scheduler pass (and one run per monitor) at a time
	mu     sync.Mutex
	offset time.Duration
	manual bool
	next   map[string]time.Time // monitor id -> next due time
}

var alertRTs sync.Map // *esAPI -> *alertRT

func alertRuntime(a *esAPI) *alertRT {
	v, _ := alertRTs.LoadOrStore(a, &alertRT{next: map[string]time.Time{}})
	return v.(*alertRT)
}

func (a *esAPI) alertNow() time.Time {
	rt := alertRuntime(a)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return time.Now().Add(rt.offset)
}

// alertAdvance moves a's alerting clock forward (tests).
func alertAdvance(a *esAPI, d time.Duration) {
	rt := alertRuntime(a)
	rt.mu.Lock()
	rt.offset += d
	rt.mu.Unlock()
}

// alertManual stops a's background scheduler (tests).
func alertManual(a *esAPI) {
	rt := alertRuntime(a)
	rt.mu.Lock()
	rt.manual = true
	rt.mu.Unlock()
}

// alertTick runs one scheduler pass now (tests).
func alertTick(a *esAPI) error { return a.alertPass(context.Background()) }

func (a *esAPI) alertScheduleChanged(id string) {
	rt := alertRuntime(a)
	rt.mu.Lock()
	delete(rt.next, id)
	rt.mu.Unlock()
}

func alertStartRunner(a *esAPI) {
	go func() {
		t := time.NewTicker(alertTickInterval)
		defer t.Stop()
		for {
			select {
			case <-a.n.done:
				return
			case <-t.C:
			}
			rt := alertRuntime(a)
			rt.mu.Lock()
			manual := rt.manual
			rt.mu.Unlock()
			if manual || a.n.curView().catalog[alertConfigIndex] == nil || !a.n.IsController() {
				continue
			}
			ctx, cancel := a.n.lifeCtx(5 * time.Minute)
			a.alertPass(ctx)
			cancel()
		}
	}()
}

// alertNextAfter is the schedule's first fire time after t; base anchors
// a period (the monitor's enabled_time).
func alertNextAfter(sched map[string]any, base, t time.Time) (time.Time, bool) {
	if p, ok := sched["period"].(map[string]any); ok {
		n, _ := jsonInt(p["interval"])
		unit := alertUnits[strings.ToUpper(fmt.Sprint(p["unit"]))]
		if n <= 0 || unit == 0 {
			return time.Time{}, false
		}
		iv := time.Duration(n) * unit
		if base.After(t) {
			return base.Add(iv), true
		}
		k := t.Sub(base)/iv + 1
		return base.Add(k * iv), true
	}
	if c, ok := sched["cron"].(map[string]any); ok {
		cr, err := ismParseCron(fmt.Sprint(c["expression"]))
		if err != nil {
			return time.Time{}, false
		}
		loc, err := time.LoadLocation(strOr(c["timezone"], "UTC"))
		if err != nil {
			loc = time.UTC
		}
		return cr.next(t.In(loc))
	}
	return time.Time{}, false
}

// alertPeriod is the run's period: [previous fire time, now].
func alertPeriod(sched map[string]any, now time.Time) time.Time {
	if p, ok := sched["period"].(map[string]any); ok {
		n, _ := jsonInt(p["interval"])
		unit := alertUnits[strings.ToUpper(fmt.Sprint(p["unit"]))]
		return now.Add(-time.Duration(n) * unit)
	}
	if n1, ok := alertNextAfter(sched, now, now); ok {
		if n2, ok := alertNextAfter(sched, now, n1); ok {
			return now.Add(-n2.Sub(n1))
		}
	}
	return now
}

// alertPass runs every enabled monitor that is due.
func (a *esAPI) alertPass(ctx context.Context) error {
	rt := alertRuntime(a)
	rt.pass.Lock()
	defer rt.pass.Unlock()
	mons, err := a.alertMonitors(ctx)
	if err != nil {
		return err
	}
	wfs, err := a.wfAll(ctx)
	if err != nil {
		return err
	}
	for _, w := range wfs {
		w.wf = true
		mons = append(mons, w)
	}
	now := a.alertNow()
	var errs []error
	for _, mon := range mons {
		if !boolOr(mon.m["enabled"], false) {
			continue
		}
		sched, _ := mon.m["schedule"].(map[string]any)
		et, _ := jsonInt(mon.m["enabled_time"])
		base := time.UnixMilli(et)
		rt.mu.Lock()
		next, ok := rt.next[mon.id]
		rt.mu.Unlock()
		if !ok {
			n, ok2 := alertNextAfter(sched, base, now.Add(-time.Millisecond))
			if _, cron := sched["cron"]; !cron {
				n, ok2 = alertNextAfter(sched, base, base)
				for ok2 && n.Before(now.Add(-time.Duration(alertIntervalOf(sched)))) {
					n = n.Add(alertIntervalOf(sched))
				}
			}
			if !ok2 {
				continue
			}
			next = n
		}
		if now.Before(next) {
			rt.mu.Lock()
			rt.next[mon.id] = next
			rt.mu.Unlock()
			continue
		}
		run := a.alertRunMonitor
		if mon.wf {
			run = func(ctx context.Context, id string, _ int64, m map[string]any, dry bool) (*jmap, error) {
				return a.wfRun(ctx, id, m, dry)
			}
		}
		if _, err := run(ctx, mon.id, mon.ver, mon.m, false); err != nil {
			errs = append(errs, err)
		}
		n, ok2 := alertNextAfter(sched, base, now)
		rt.mu.Lock()
		if ok2 {
			rt.next[mon.id] = n
		} else {
			delete(rt.next, mon.id)
		}
		rt.mu.Unlock()
	}
	return errors.Join(errs...)
}

func alertIntervalOf(sched map[string]any) time.Duration {
	if p, ok := sched["period"].(map[string]any); ok {
		n, _ := jsonInt(p["interval"])
		return time.Duration(n) * alertUnits[strings.ToUpper(fmt.Sprint(p["unit"]))]
	}
	return time.Minute
}

// ---------------- the _execute routes ----------------

func (a *esAPI) alertExecuteSaved(q *esReq) error {
	id := q.vars["monitorID"]
	mon, err := a.alertLoad(q.ctx, id)
	if err != nil {
		return err
	}
	if mon == nil {
		return alertNotFoundErr("Can't find monitor with id:" + id)
	}
	dry := q.boolParam("dryrun", false)
	rt := alertRuntime(a)
	rt.pass.Lock()
	defer rt.pass.Unlock()
	res, err := a.alertRunMonitor(q.ctx, id, mon.ver, mon.m, dry)
	if err != nil {
		return err
	}
	return q.ok(res)
}

func (a *esAPI) alertExecuteInline(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	m, e := alertParseMonitor(body, a.plgNow(), nil)
	if e != nil {
		return e
	}
	res, err := a.alertRunMonitor(q.ctx, "", 1, m, q.boolParam("dryrun", false))
	if err != nil {
		return err
	}
	return q.ok(res)
}

// ---------------- one run ----------------

type alertRunner struct {
	a       *esAPI
	ctx     context.Context
	id      string // "" for an inline monitor (nothing is stored)
	ver     int64
	m       map[string]any
	dry     bool
	now     time.Time
	start   time.Time
	execID  string
	persist bool
	// wf: the workflow the monitor runs as a delegate of (alerts are AUDIT)
	wf *alertWf
}

func alertInstant(t time.Time) string {
	t = t.UTC()
	s := t.Format("2006-01-02T15:04:05")
	if ms := t.Nanosecond() / 1e6; ms != 0 {
		s += fmt.Sprintf(".%03d", ms)
	}
	return s + "Z"
}

// alertRunMonitor runs a monitor once and returns the _execute response.
func (a *esAPI) alertRunMonitor(ctx context.Context, id string, ver int64, m map[string]any, dry bool) (*jmap, error) {
	return a.alertRunMonitorIn(ctx, id, ver, m, dry, nil)
}

// alertRunMonitorIn runs a monitor, as a delegate of wf when not nil.
func (a *esAPI) alertRunMonitorIn(ctx context.Context, id string, ver int64, m map[string]any, dry bool, wf *alertWf) (*jmap, error) {
	now := a.alertNow()
	sched, _ := m["schedule"].(map[string]any)
	r := &alertRunner{a: a, ctx: ctx, id: id, ver: ver, m: m, dry: dry, now: now, start: alertPeriod(sched, now), wf: wf}
	r.persist = !dry && id != ""
	r.execID = fmt.Sprintf("%s_%s_%s", id, now.UTC().Format("2006-01-02T15:04:05.000000000"), alertUUID())
	if wf != nil {
		r.execID = wf.execID
	}
	switch m["monitor_type"] {
	case "bucket_level_monitor":
		return r.runBucket()
	case "doc_level_monitor":
		return r.runDoc()
	}
	return r.runQuery()
}

func (r *alertRunner) resp(input *jmap, triggers *jmap) *jmap {
	return jmapOf("monitor_name", r.m["name"], "period_start", r.start.UnixMilli(), "period_end", r.now.UnixMilli(), "error", nil,
		"input_results", input, "trigger_results", triggers)
}

// searchInputs runs the monitor's search inputs: the results in the
// plugin's HashMap order, and an error text.
func (r *alertRunner) searchInputs() ([]any, any) {
	var results []any
	ins, _ := r.m["inputs"].([]any)
	for _, in := range ins {
		s, ok := obsGet(in, "search").(map[string]any)
		if !ok {
			continue
		}
		q, _ := s["query"].(map[string]any)
		src := jsonCompact(alertCanonSource(q))
		rendered, err := renderMustache(src, map[string]any{"period_start": r.start.UnixMilli(), "period_end": r.now.UnixMilli()})
		if err != nil {
			return []any{}, err.Error()
		}
		var body map[string]any
		if err := decodeJSONNumber([]byte(rendered), &body); err != nil {
			return []any{}, err.Error()
		}
		var idx []string
		l, _ := s["indices"].([]any)
		for _, x := range l {
			idx = append(idx, url.PathEscape(fmt.Sprint(x)))
		}
		code, res, err := r.a.obsCall(r.ctx, "POST", "/"+strings.Join(idx, ",")+"/_search", body)
		if err != nil {
			return []any{}, err.Error()
		}
		if code != 200 {
			reason, _ := obsGet(res, "error.reason").(string)
			typ, _ := obsGet(res, "error.type").(string)
			return []any{}, fmt.Sprintf("OpenSearchStatusException[%s: %s]", typ, reason)
		}
		delete(res, "_scroll_id")
		delete(res, "num_reduce_phases")
		if ag, ok := res["aggregations"]; ok {
			alertDoubles(ag)
		}
		results = append(results, javaHashed(res))
	}
	if results == nil {
		results = []any{}
	}
	return results, nil
}

func inputResults(results []any, errText any) *jmap {
	return jmapOf("results", results, "ppl_query_results", []any{}, "ppl_num_results", nil, "error", errText)
}

// monitorCtx is ctx.monitor: the monitor as the plugin's asTemplateArg
// shows it (the search query as its JSON text).
func (r *alertRunner) monitorCtx() *jmap {
	j := jmapOf("_id", r.id, "_version", r.ver, "name", r.m["name"], "enabled", r.m["enabled"], "monitor_type", r.m["monitor_type"],
		"enabled_time", r.m["enabled_time"], "last_update_time", r.m["last_update_time"])
	sched := newJmap()
	if s, ok := r.m["schedule"].(map[string]any); ok {
		if p, ok := s["period"].(map[string]any); ok {
			u := strings.ToUpper(fmt.Sprint(p["unit"]))
			sched.set("period", jmapOf("interval", p["interval"], "unit", anyOr(alertChronoNames[u], u)))
		} else if c, ok := s["cron"].(map[string]any); ok {
			sched.set("cron", jmapOf("expression", c["expression"], "timezone", c["timezone"]))
		}
	}
	j.set("schedule", sched)
	var ins []any
	l, _ := r.m["inputs"].([]any)
	for _, in := range l {
		if s, ok := obsGet(in, "search").(map[string]any); ok {
			q, _ := s["query"].(map[string]any)
			ins = append(ins, jmapOf("search", jmapOf("indices", s["indices"], "query", jsonCompact(alertCanonSource(q)))))
		} else {
			ins = append(ins, javaHashed(in))
		}
	}
	if ins == nil {
		ins = []any{}
	}
	j.set("inputs", ins)
	return j
}

func triggerCtx(t alertTrig) *jmap {
	var acts []any
	l, _ := t.m["actions"].([]any)
	for _, x := range l {
		am, _ := x.(map[string]any)
		acts = append(acts, jmapOf("id", am["id"], "name", am["name"], "destination_id", am["destination_id"], "throttle_enabled", am["throttle_enabled"]))
	}
	if acts == nil {
		acts = []any{}
	}
	c, _ := t.m["condition"].(map[string]any)
	sc, _ := c["script"].(map[string]any)
	cond := jmapOf("script", jmapOf("source", sc["source"], "lang", sc["lang"]))
	if t.typ == "bucket_level_trigger" {
		cond = jmapOf("buckets_path", c["buckets_path"], "parent_bucket_path", c["parent_bucket_path"], "script", jmapOf("source", sc["source"], "lang", sc["lang"]))
	}
	return jmapOf("id", t.id, "name", t.m["name"], "severity", t.m["severity"], "actions", acts, "condition", cond)
}

// alertCtxOf is an alert as the plugin's asTemplateArg shows it.
func alertCtxOf(src map[string]any, id string, ver int64) *jmap {
	tm := func(k string) any {
		if n, ok := jsonInt(src[k]); ok && src[k] != nil {
			return alertInstant(time.UnixMilli(n))
		}
		return nil
	}
	j := jmapOf("id", id, "version", ver, "state", src["state"], "error_message", src["error_message"],
		"acknowledged_time", tm("acknowledged_time"), "last_notification_time", tm("last_notification_time"),
		"start_time", tm("start_time"), "end_time", tm("end_time"), "severity", src["severity"])
	if ac, ok := src["agg_alert_content"].(map[string]any); ok {
		keys, _ := ac["bucket_keys"].([]any)
		var ks []string
		for _, k := range keys {
			ks = append(ks, fmt.Sprint(k))
		}
		j.set("bucket_keys", strings.Join(ks, ",")).set("parent_bucket_path", ac["parent_bucket_path"]).set("agg_alert_content", javaHashed(ac))
	}
	if rd, ok := src["related_doc_ids"].([]any); ok && len(rd) > 0 {
		var ks []string
		for _, k := range rd {
			ks = append(ks, fmt.Sprint(k))
		}
		j.set("related_doc_ids", strings.Join(ks, ","))
	}
	return j
}

// ---------------- trigger conditions ----------------

var alertCtxRe = regexp.MustCompile(`(^|[^\w.$'"])ctx\b`)

// alertEval evaluates a Painless condition over ctx and params: true,
// false, or an error (a script that does not compile, a runtime error, a
// non-boolean result).
func alertEval(src string, ctx map[string]any, params map[string]any) (bool, error) {
	p := map[string]any{}
	for k, v := range params {
		p[k] = v
	}
	if ctx != nil {
		p["ctx"] = ctx
	}
	rw := alertCtxRe.ReplaceAllString(src, "${1}params.ctx")
	var v any
	e, _, cerr := compileAggScript(rw)
	if cerr == nil {
		x, err := e(&aggScriptEnv{params: p})
		switch {
		case err == nil:
			v = x
		case errors.Is(err, errAggScriptNull):
			return false, fmt.Errorf("null_pointer_exception: %v", err)
		default:
			cerr = err
		}
	}
	if cerr != nil {
		pv, err := alertEvalPainless(rw, p)
		if err != nil {
			return false, err
		}
		v = pv
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("class_cast_exception: cannot cast %T to boolean", v)
	}
	return b, nil
}

func alertEvalPainless(src string, params map[string]any) (out any, err error) {
	body, cerr := compilePainlessCached(src)
	if cerr != nil || !strings.Contains(src, "return") {
		if b2, err2 := compilePainlessCached("return " + src); err2 == nil {
			body, cerr = b2, nil
		}
	}
	if cerr != nil {
		return nil, fmt.Errorf("compile error: %v", cerr)
	}
	env := &plEnv{params: params, vars: map[string]any{}}
	defer func() {
		if rec := recover(); rec != nil {
			if ret, ok := rec.(plReturn); ok {
				out = ret.v
				return
			}
			err = fmt.Errorf("%v", rec)
		}
	}()
	runStmts(body, env)
	return nil, nil
}

// alertScriptError is the plugin's text of a failed condition (Brief has
// no script stack positions).
func alertScriptError(src string, err error) string {
	msg := err.Error()
	typ := "illegal_argument_exception"
	if i := strings.Index(msg, ": "); i > 0 && strings.HasSuffix(msg[:i], "_exception") {
		typ, msg = msg[:i], msg[i+2:]
	} else if strings.Contains(msg, "null") {
		typ = "null_pointer_exception"
	}
	j := jmapOf("type", "script_exception", "reason", "runtime error", "script_stack", []any{src, "^---- HERE"},
		"script", src, "lang", "painless", "caused_by", jmapOf("type", typ, "reason", msg))
	var b bytes.Buffer
	raw, _ := json.Marshal(j)
	json.Indent(&b, raw, "", "  ")
	return strings.ReplaceAll(b.String(), `": `, `" : `)
}

func alertCtxErrorText(err error) string {
	msg := err.Error()
	typ := "IllegalArgumentException"
	if i := strings.Index(msg, ": "); i > 0 && strings.HasSuffix(msg[:i], "_exception") {
		if strings.HasPrefix(msg, "null") {
			typ = "NullPointerException"
		}
		msg = msg[i+2:]
	}
	return fmt.Sprintf("ScriptException[runtime error]; nested: %s[%s];", typ, msg)
}

// ---------------- actions ----------------

// actionOut is one action's run.
type actionOut struct {
	id, name  string
	output    *jmap
	throttled bool
	execTime  any
	err       any
}

func (o *actionOut) render() *jmap {
	return jmapOf("id", o.id, "name", o.name, "output", o.output, "throttled", o.throttled, "executionTime", o.execTime, "error", o.err)
}

// runAction renders an action over tctx and sends it (unless a dry run).
func (r *alertRunner) runAction(am map[string]any, tctx *jmap) *actionOut {
	o := &actionOut{id: fmt.Sprint(am["id"]), name: fmt.Sprint(am["name"]), output: newJmap()}
	tmpl := func(k string) (string, error) {
		t, ok := am[k].(map[string]any)
		if !ok {
			return "", nil
		}
		src, _ := t["source"].(string)
		return renderMustache(src, jmapOf("ctx", tctx))
	}
	subj, err := tmpl("subject_template")
	if err == nil {
		var msg string
		msg, err = tmpl("message_template")
		if err == nil {
			o.output = jmapOf("subject", subj, "message", msg)
		}
	}
	o.execTime = r.a.plgNow()
	if err != nil {
		o.output = newJmap()
		o.err = err.Error()
		return o
	}
	if r.dry {
		return o
	}
	title := subj
	if title == "" {
		title = "Alerting-Notification Action"
	}
	dest := fmt.Sprint(am["destination_id"])
	msg, _ := o.output.get("message")
	st := r.a.notifyDeliver(r.ctx, dest, notifyMessage{title: title, text: fmt.Sprint(msg)})
	if st.code < 200 || st.code > 299 {
		o.output = newJmap()
		o.err = notifyFailure(st).Reason
		return o
	}
	o.output.set("messageId", jsonCompact(notifyResponse(title, dest, st)))
	return o
}

// throttledBy reports whether the action is throttled by the alert's
// last execution of it.
func (r *alertRunner) throttledBy(am map[string]any, alert map[string]any) bool {
	if alert == nil || !boolOr(am["throttle_enabled"], false) {
		return false
	}
	th, ok := am["throttle"].(map[string]any)
	if !ok {
		return false
	}
	v, _ := jsonInt(th["value"])
	unit := alertUnits[strings.ToUpper(strOr(th["unit"], "MINUTES"))]
	l, _ := alert["action_execution_results"].([]any)
	for _, x := range l {
		xm, _ := x.(map[string]any)
		if xm["action_id"] != am["id"] {
			continue
		}
		last, ok := jsonInt(xm["last_execution_time"])
		if ok && r.now.Before(time.UnixMilli(last).Add(time.Duration(v)*unit)) {
			return true
		}
	}
	return false
}

// mergeActionResults folds a run's action outcomes into an alert's
// action_execution_results.
func mergeActionResults(prev any, outs []*actionOut) []any {
	l, _ := prev.([]any)
	res := make([]any, 0, len(l)+len(outs))
	idx := map[string]map[string]any{}
	for _, x := range l {
		xm := cloneMap(x.(map[string]any))
		res = append(res, xm)
		idx[fmt.Sprint(xm["action_id"])] = xm
	}
	for _, o := range outs {
		xm := idx[o.id]
		if xm == nil {
			xm = map[string]any{"action_id": o.id, "last_execution_time": nil, "throttled_count": 0}
			res = append(res, xm)
			idx[o.id] = xm
		}
		if o.throttled {
			n, _ := jsonInt(xm["throttled_count"])
			xm["throttled_count"] = n + 1
		} else {
			xm["last_execution_time"] = o.execTime
		}
	}
	return res
}

func actionsOf(t alertTrig) []map[string]any {
	var out []map[string]any
	l, _ := t.m["actions"].([]any)
	for _, x := range l {
		if am, ok := x.(map[string]any); ok {
			out = append(out, am)
		}
	}
	return out
}

// newAlertSrc is a new alert's stored source.
func (r *alertRunner) newAlertSrc(t alertTrig, state string) map[string]any {
	wfID := ""
	if r.wf != nil {
		state, wfID = "AUDIT", r.wf.id
	}
	return map[string]any{
		"id": "", "version": -1, "monitor_id": r.id, "workflow_id": wfID, "workflow_name": "", "associated_alert_ids": []any{},
		"schema_version": alertAlertSchema, "monitor_version": r.ver, "monitor_name": r.m["name"], "execution_id": r.execID,
		"monitor_user": toPlain(alertEmptyUser()), "trigger_id": t.id, "trigger_name": t.m["name"], "finding_ids": []any{},
		"related_doc_ids": []any{}, "state": state, "error_message": nil, "alert_history": []any{}, "severity": t.m["severity"],
		"action_execution_results": []any{}, "start_time": r.now.UnixMilli(), "last_notification_time": r.now.UnixMilli(),
		"end_time": nil, "acknowledged_time": nil,
	}
}

// saveAlert writes an alert: a new one (d nil) gets a fresh id.
func (r *alertRunner) saveAlert(d *alertDoc, src map[string]any) (*alertDoc, error) {
	if r.wf != nil {
		if d == nil {
			return r.saveAudit(src)
		}
		h := cloneMap(src)
		h["id"], h["version"], h["state"] = d.id, -1, "AUDIT"
		it, err := r.a.plgWrite(r.ctx, &plgIndex{name: d.index}, OpIndex, d.id, alertOrdered(h, true), nil, nil)
		if err != nil {
			return nil, err
		}
		return &alertDoc{index: d.index, id: d.id, ver: it.res.Version, seq: it.res.Seq, term: it.res.Term, src: h}, nil
	}
	if d == nil {
		id := alertNewID()
		it, err := r.a.plgWrite(r.ctx, alertAlertsIdx, OpCreate, id, alertOrdered(src, true), nil, nil)
		if err != nil {
			return nil, err
		}
		return &alertDoc{index: alertAlertsIndex, id: id, ver: it.res.Version, seq: it.res.Seq, term: it.res.Term, src: src}, nil
	}
	seq, term := d.seq, d.term
	it, err := r.a.plgWrite(r.ctx, alertAlertsIdx, OpIndex, d.id, alertOrdered(src, true), &seq, &term)
	if err != nil {
		return nil, err
	}
	return &alertDoc{index: alertAlertsIndex, id: d.id, ver: it.res.Version, seq: it.res.Seq, term: it.res.Term, src: src}, nil
}

// withError sets an alert's state for the run's errors.
func withError(src map[string]any, errMsg string, now int64, triggered bool) {
	if errMsg != "" {
		src["state"] = "ERROR"
		src["error_message"] = errMsg
		hist, _ := src["alert_history"].([]any)
		src["alert_history"] = append([]any{map[string]any{"timestamp": now, "message": errMsg}}, hist...)
		return
	}
	src["state"] = "ACTIVE"
	src["error_message"] = nil
}

// ---------------- query-level monitors ----------------

func (r *alertRunner) runQuery() (*jmap, error) {
	results, inErr := r.searchInputs()
	var current []*alertDoc
	if r.id != "" && r.wf == nil {
		var err error
		if current, err = r.a.alertActive(r.ctx, r.id); err != nil {
			return nil, err
		}
	}
	plainResults := toPlain(results)
	trs := newJmap()
	for _, t := range alertTriggers(r.m) {
		var cur *alertDoc
		for _, d := range current {
			if d.trigger() == t.id {
				cur = d
			}
		}
		sc, _ := obsGet(t.m, "condition.script.source").(string)
		ctxPlain := map[string]any{"results": plainResults, "periodStart": alertInstant(r.start), "periodEnd": alertInstant(r.now),
			"monitor": toPlain(r.monitorCtx()), "trigger": toPlain(triggerCtx(t))}
		triggered, err := false, error(nil)
		if inErr == nil {
			triggered, err = alertEval(sc, ctxPlain, nil)
		}
		var trigErr any
		var errMsg string
		var ctxErr any
		if inErr != nil {
			triggered, errMsg, ctxErr = true, "Failed running monitor:\n"+fmt.Sprint(inErr), inErr
		}
		if err != nil {
			triggered = true
			trigErr = alertScriptError(sc, err)
			errMsg = "Failed evaluating trigger:\n" + sc + "\n^---- HERE"
			ctxErr = alertCtxErrorText(err)
		}
		actRes := newJmap()
		var outs []*actionOut
		if triggered && (cur == nil || cur.state() != "ACKNOWLEDGED") {
			var alertArg any
			var curSrc map[string]any
			if cur != nil {
				curSrc = cur.src
				alertArg = alertCtxOf(cur.src, cur.id, cur.ver)
			}
			tctx := jmapOf("monitor", r.monitorCtx(), "results", results, "periodStart", alertInstant(r.start), "periodEnd", alertInstant(r.now),
				"error", ctxErr, "trigger", triggerCtx(t), "alert", alertArg, "ppl_query_results", []any{})
			for _, am := range actionsOf(t) {
				var o *actionOut
				if r.throttledBy(am, curSrc) {
					o = &actionOut{id: fmt.Sprint(am["id"]), name: fmt.Sprint(am["name"]), output: newJmap(), throttled: true}
				} else {
					o = r.runAction(am, tctx)
				}
				outs = append(outs, o)
				actRes.set(o.id, o.render())
				if o.err != nil && errMsg == "" {
					errMsg = "Failed running action:\nOpenSearchStatusException[" + fmt.Sprint(o.err) + "]"
				}
			}
		}
		trs.set(t.id, jmapOf("name", t.m["name"], "triggered", triggered, "action_results", actRes, "ppl_query_results", []any{}, "error", trigErr))
		if !r.persist {
			continue
		}
		now := r.now.UnixMilli()
		switch {
		case !triggered:
			if cur != nil {
				src := cloneMap(cur.src)
				src["state"] = "COMPLETED"
				src["end_time"] = now
				if err := r.a.alertMoveToHistory(r.ctx, cur, src); err != nil {
					return nil, err
				}
			}
		case cur != nil && cur.state() == "ACKNOWLEDGED":
		case cur == nil:
			src := r.newAlertSrc(t, "ACTIVE")
			withError(src, errMsg, now, true)
			src["action_execution_results"] = mergeActionResults(nil, outs)
			if _, err := r.saveAlert(nil, src); err != nil {
				return nil, err
			}
		default:
			src := cloneMap(cur.src)
			withError(src, errMsg, now, true)
			src["last_notification_time"] = now
			src["action_execution_results"] = mergeActionResults(cur.src["action_execution_results"], outs)
			if _, err := r.saveAlert(cur, src); err != nil {
				return nil, err
			}
		}
	}
	return r.resp(inputResults(results, inErr), trs), nil
}

// ---------------- bucket-level monitors ----------------

// bucketsOf finds the parent aggregation's buckets in a result.
func bucketsOf(res any, path string) []any {
	v := res
	for _, p := range append([]string{"aggregations"}, strings.Split(path, ">")...) {
		j, ok := v.(*jmap)
		if !ok {
			return nil
		}
		v, _ = j.get(p)
	}
	j, ok := v.(*jmap)
	if !ok {
		return nil
	}
	b, _ := j.get("buckets")
	l, _ := b.([]any)
	return l
}

// bucketKeys are a bucket's key values (a composite key's in source order).
func bucketKeys(b *jmap, order []string) []any {
	k, _ := b.get("key")
	if km, ok := k.(*jmap); ok {
		var out []any
		for _, name := range order {
			if v, ok := km.get(name); ok {
				out = append(out, javaString(v, false))
			}
		}
		for _, name := range km.keys {
			found := false
			for _, o := range order {
				found = found || o == name
			}
			if !found {
				out = append(out, javaString(km.m[name], false))
			}
		}
		return out
	}
	return []any{javaString(k, false)}
}

func compositeOrder(m map[string]any, path string) []string {
	ins, _ := m["inputs"].([]any)
	for _, in := range ins {
		q, _ := obsGet(in, "search.query").(map[string]any)
		cur := q
		for _, p := range strings.Split(path, ">") {
			aggs, _ := cur["aggregations"].(map[string]any)
			if aggs == nil {
				aggs, _ = cur["aggs"].(map[string]any)
			}
			cur, _ = aggs[p].(map[string]any)
		}
		comp, _ := cur["composite"].(map[string]any)
		srcs, _ := comp["sources"].([]any)
		var out []string
		for _, s := range srcs {
			if sm, ok := s.(map[string]any); ok {
				for k := range sm {
					out = append(out, k)
				}
			}
		}
		return out
	}
	return nil
}

// bucketParam resolves a buckets_path entry in a bucket.
func bucketParam(b *jmap, path string) any {
	switch path {
	case "_count":
		v, _ := b.get("doc_count")
		return v
	case "_key":
		v, _ := b.get("key")
		return toPlain(v)
	}
	parts := strings.FieldsFunc(path, func(r rune) bool { return r == '>' || r == '.' })
	var v any = b
	for _, p := range parts {
		j, ok := v.(*jmap)
		if !ok {
			return nil
		}
		v, _ = j.get(p)
	}
	if j, ok := v.(*jmap); ok {
		if x, ok := j.get("value"); ok {
			return x
		}
	}
	return toPlain(v)
}

func (r *alertRunner) runBucket() (*jmap, error) {
	results, inErr := r.searchInputs()
	var current []*alertDoc
	if r.id != "" && r.wf == nil {
		var err error
		if current, err = r.a.alertActive(r.ctx, r.id); err != nil {
			return nil, err
		}
	}
	trs := newJmap()
	type sel struct {
		t       alertTrig
		keys    []string // bucket key strings, in bucket order
		content map[string]*jmap
		err     any
	}
	var sels []*sel
	for _, t := range alertTriggers(r.m) {
		s := &sel{t: t, content: map[string]*jmap{}}
		sels = append(sels, s)
		if len(results) == 0 {
			continue
		}
		res := results[0]
		parent := fmt.Sprint(obsGet(t.m, "condition.parent_bucket_path"))
		bp, _ := obsGet(t.m, "condition.buckets_path").(map[string]any)
		src, _ := obsGet(t.m, "condition.script.source").(string)
		order := compositeOrder(r.m, parent)
		var picked []any
		for i, b := range bucketsOf(res, parent) {
			bj, ok := b.(*jmap)
			if !ok {
				continue
			}
			params := map[string]any{}
			skip := false
			for name, path := range bp {
				v := bucketParam(bj, fmt.Sprint(path))
				if v == nil {
					skip = true
				}
				params[name] = v
			}
			if skip {
				continue
			}
			ok, err := alertEval(src, nil, params)
			if err != nil {
				s.err = alertScriptError(src, err)
				break
			}
			if !ok {
				continue
			}
			picked = append(picked, i)
			keys := bucketKeys(bj, order)
			var ks []string
			for _, k := range keys {
				ks = append(ks, fmt.Sprint(k))
			}
			key := strings.Join(ks, "#")
			s.keys = append(s.keys, key)
			s.content[key] = jmapOf("parent_bucket_path", parent, "bucket_keys", keys, "bucket", bj)
		}
		if picked == nil {
			picked = []any{}
		}
		if aggs, ok := res.(*jmap).get("aggregations"); ok {
			if aj, ok := aggs.(*jmap); ok {
				aj.set(t.id, jmapOf("parent_bucket_path", parent, "bucket_indices", picked))
			}
		}
	}
	now := r.now.UnixMilli()
	for _, s := range sels {
		t := s.t
		existing := map[string]*alertDoc{}
		for _, d := range current {
			if d.trigger() != t.id {
				continue
			}
			ks, _ := obsGet(d.src, "agg_alert_content.bucket_keys").([]any)
			var parts []string
			for _, k := range ks {
				parts = append(parts, fmt.Sprint(k))
			}
			existing[strings.Join(parts, "#")] = d
		}
		type entry struct {
			key  string
			kind string // NEW, DEDUPED, COMPLETED
			doc  *alertDoc
			src  map[string]any
		}
		var entries []*entry
		for _, k := range s.keys {
			e := &entry{key: k}
			if d := existing[k]; d != nil {
				e.kind, e.doc, e.src = "DEDUPED", d, cloneMap(d.src)
				e.src["agg_alert_content"] = toPlain(s.content[k])
			} else {
				e.kind = "NEW"
				e.src = r.newAlertSrc(t, "ACTIVE")
				e.src["agg_alert_content"] = toPlain(s.content[k])
			}
			entries = append(entries, e)
		}
		var doneKeys []string
		for k := range existing {
			if _, ok := s.content[k]; !ok {
				doneKeys = append(doneKeys, k)
			}
		}
		sort.Strings(doneKeys)
		for _, k := range doneKeys {
			d := existing[k]
			src := cloneMap(d.src)
			src["state"] = "COMPLETED"
			src["end_time"] = now
			entries = append(entries, &entry{key: k, kind: "COMPLETED", doc: d, src: src})
		}
		// persist before the actions, as the plugin does
		if r.persist {
			for _, e := range entries {
				switch e.kind {
				case "NEW":
					d, err := r.saveAlert(nil, e.src)
					if err != nil {
						return nil, err
					}
					e.doc = d
				case "DEDUPED":
					if e.doc.state() != "ACKNOWLEDGED" {
						d, err := r.saveAlert(e.doc, e.src)
						if err != nil {
							return nil, err
						}
						e.doc = d
					}
				case "COMPLETED":
					if err := r.a.alertMoveToHistory(r.ctx, e.doc, e.src); err != nil {
						return nil, err
					}
				}
			}
		}
		ctxAlerts := func(kind string, only *entry) []any {
			out := []any{}
			for _, e := range entries {
				if e.kind != kind || (only != nil && e != only) {
					continue
				}
				id, ver := "", int64(-1)
				if e.doc != nil {
					id, ver = e.doc.id, e.doc.ver
				}
				out = append(out, alertCtxOf(e.src, id, ver))
			}
			return out
		}
		baseCtx := func(only *entry) *jmap {
			return jmapOf("monitor", r.monitorCtx(), "results", results, "periodStart", alertInstant(r.start), "periodEnd", alertInstant(r.now),
				"error", nil, "trigger", triggerCtx(t), "dedupedAlerts", ctxAlerts("DEDUPED", only), "newAlerts", ctxAlerts("NEW", only),
				"completedAlerts", ctxAlerts("COMPLETED", only))
		}
		actRes := newJmap()
		outsByKey := map[string][]*actionOut{}
		for _, am := range actionsOf(t) {
			scope, _ := obsGet(am, "action_execution_policy.action_execution_scope").(map[string]any)
			if _, perExec := scope["per_execution"]; perExec {
				if len(entries) == 0 {
					continue
				}
				o := r.runAction(am, baseCtx(nil))
				for _, e := range entries {
					outsByKey[e.key] = append(outsByKey[e.key], o)
				}
				continue
			}
			kinds := map[string]bool{"DEDUPED": true, "NEW": true}
			if pa, ok := obsGet(scope, "per_alert.actionable_alerts").([]any); ok {
				kinds = map[string]bool{}
				for _, k := range pa {
					kinds[fmt.Sprint(k)] = true
				}
			}
			for _, e := range entries {
				if !kinds[e.kind] || (e.doc != nil && e.doc.state() == "ACKNOWLEDGED") {
					continue
				}
				var o *actionOut
				if e.kind != "NEW" && r.throttledBy(am, e.src) {
					o = &actionOut{id: fmt.Sprint(am["id"]), name: fmt.Sprint(am["name"]), output: newJmap(), throttled: true}
				} else {
					o = r.runAction(am, baseCtx(e))
				}
				outsByKey[e.key] = append(outsByKey[e.key], o)
			}
		}
		for _, e := range entries {
			outs := outsByKey[e.key]
			if len(outs) == 0 {
				continue
			}
			kj := newJmap()
			for _, o := range outs {
				kj.set(o.id, o.render())
			}
			actRes.set(e.key, kj)
			if r.persist && e.kind != "COMPLETED" && e.doc != nil && e.doc.state() != "ACKNOWLEDGED" {
				src := cloneMap(e.src)
				src["action_execution_results"] = mergeActionResults(src["action_execution_results"], outs)
				errMsg := ""
				for _, o := range outs {
					if o.err != nil && errMsg == "" {
						errMsg = "Failed running action:\nOpenSearchStatusException[" + fmt.Sprint(o.err) + "]"
					}
				}
				withError(src, errMsg, now, true)
				src["last_notification_time"] = now
				if _, err := r.saveAlert(e.doc, src); err != nil {
					return nil, err
				}
			}
		}
		buckets := newJmap()
		for _, k := range s.keys {
			buckets.set(k, jmapOf("agg_alert_content", s.content[k]))
		}
		trs.set(t.id, jmapOf("name", t.m["name"], "agg_result_buckets", buckets, "action_results", actRes, "error", s.err))
	}
	return r.resp(inputResults(results, inErr), trs), nil
}

// ---------------- document-level monitors ----------------

// docQuery is one of a doc_level_input's queries.
type docQuery struct {
	id, name, query string
	tags            []string
}

func docQueries(m map[string]any) (indices []string, qs []docQuery) {
	ins, _ := m["inputs"].([]any)
	for _, in := range ins {
		d, ok := obsGet(in, "doc_level_input").(map[string]any)
		if !ok {
			continue
		}
		l, _ := d["indices"].([]any)
		for _, x := range l {
			indices = append(indices, fmt.Sprint(x))
		}
		ql, _ := d["queries"].([]any)
		for _, x := range ql {
			qm, _ := x.(map[string]any)
			q := docQuery{id: fmt.Sprint(qm["id"]), name: fmt.Sprint(qm["name"]), query: fmt.Sprint(qm["query"])}
			tl, _ := qm["tags"].([]any)
			for _, t := range tl {
				q.tags = append(q.tags, fmt.Sprint(t))
			}
			qs = append(qs, q)
		}
	}
	return
}

// docSeen is the metadata's record of documents already evaluated:
// "id|index" -> "seq:term" (a changed document is evaluated again).
func (a *esAPI) docSeen(ctx context.Context, monitorID string) (map[string]any, bool, error) {
	d, src, err := a.plgGet(ctx, alertConfigIndex, monitorID+"-metadata")
	if err != nil || d == nil {
		return map[string]any{}, false, err
	}
	seen, _ := obsGet(src, "metadata.last_run_context.seen").(map[string]any)
	if seen == nil {
		seen = map[string]any{}
	}
	return seen, true, nil
}

// docScan returns the "id|index" -> "seq:term" of indices' documents
// matching query (all of them for nil).
func (a *esAPI) docScan(ctx context.Context, indices []string, query any) (map[string]string, []string, error) {
	if query == nil {
		query = map[string]any{"match_all": map[string]any{}}
	}
	var idx []string
	for _, i := range indices {
		idx = append(idx, url.PathEscape(i))
	}
	code, res, err := a.obsCall(ctx, "POST", "/"+strings.Join(idx, ",")+"/_search?ignore_unavailable=true",
		map[string]any{"size": 10000, "_source": false, "seq_no_primary_term": true, "query": query, "sort": []any{"_doc"}})
	if err != nil {
		return nil, nil, err
	}
	if code != 200 {
		return nil, nil, obsCallErr(code, res)
	}
	out := map[string]string{}
	var order []string
	for _, h := range plgHits(res) {
		ref := fmt.Sprint(h["_id"]) + "|" + fmt.Sprint(h["_index"])
		out[ref] = fmt.Sprint(h["_seq_no"]) + ":" + fmt.Sprint(h["_primary_term"])
		order = append(order, ref)
	}
	return out, order, nil
}

// docInitMetadata records the documents present when a doc-level monitor
// is created: its runs look only at documents indexed or changed later.
func (a *esAPI) docInitMetadata(ctx context.Context, id string, m map[string]any) error {
	if m["monitor_type"] != "doc_level_monitor" {
		return nil
	}
	indices, _ := docQueries(m)
	all, _, err := a.docScan(ctx, indices, nil)
	if err != nil {
		return err
	}
	return a.docPutSeen(ctx, id, all)
}

func (a *esAPI) docPutSeen(ctx context.Context, id string, seen map[string]string) error {
	s := map[string]any{}
	for k, v := range seen {
		s[k] = v
	}
	_, err := a.plgWrite(ctx, alertConfigIdx, OpIndex, id+"-metadata", map[string]any{"metadata": map[string]any{
		"monitor_id": id, "last_action_execution_times": []any{}, "last_run_context": map[string]any{"seen": s}}}, nil, nil)
	return err
}

// docCond evaluates a document-level trigger condition: query[name=x],
// query[tag=x], query[id=x], true, false, with ! && || and parentheses.
func docCond(src string, matched []docQuery) (bool, error) {
	toks := regexp.MustCompile(`query\[[^\]]*\]|&&|\|\||!|\(|\)|true|false|\S+`).FindAllString(src, -1)
	pos := 0
	var or, and, unary func() (bool, error)
	unary = func() (bool, error) {
		if pos >= len(toks) {
			return false, fmt.Errorf("unexpected end of condition")
		}
		t := toks[pos]
		pos++
		switch {
		case t == "!":
			v, err := unary()
			return !v, err
		case t == "(":
			v, err := or()
			if pos >= len(toks) || toks[pos] != ")" {
				return false, fmt.Errorf("missing )")
			}
			pos++
			return v, err
		case t == "true":
			return true, nil
		case t == "false":
			return false, nil
		case strings.HasPrefix(t, "query["):
			kv := strings.SplitN(strings.TrimSuffix(strings.TrimPrefix(t, "query["), "]"), "=", 2)
			if len(kv) != 2 {
				return false, fmt.Errorf("bad term %s", t)
			}
			for _, q := range matched {
				switch kv[0] {
				case "name":
					if q.name == kv[1] {
						return true, nil
					}
				case "id":
					if q.id == kv[1] {
						return true, nil
					}
				case "tag":
					for _, tg := range q.tags {
						if tg == kv[1] {
							return true, nil
						}
					}
				}
			}
			return false, nil
		}
		return false, fmt.Errorf("unexpected [%s]", t)
	}
	and = func() (bool, error) {
		v, err := unary()
		for err == nil && pos < len(toks) && toks[pos] == "&&" {
			pos++
			w, e := unary()
			v, err = v && w, e
		}
		return v, err
	}
	or = func() (bool, error) {
		v, err := and()
		for err == nil && pos < len(toks) && toks[pos] == "||" {
			pos++
			w, e := and()
			v, err = v || w, e
		}
		return v, err
	}
	v, err := or()
	if err == nil && pos != len(toks) {
		err = fmt.Errorf("unexpected [%s]", toks[pos])
	}
	return v, err
}

func (r *alertRunner) runDoc() (*jmap, error) {
	indices, qs := docQueries(r.m)
	var seen map[string]any
	var all map[string]string
	if r.id != "" {
		var err error
		var have bool
		if seen, have, err = r.a.docSeen(r.ctx, r.id); err != nil {
			return nil, err
		}
		if !have {
			seen = map[string]any{}
		}
		if all, _, err = r.a.docScan(r.ctx, indices, nil); err != nil {
			return nil, err
		}
	}
	isNew := func(ref, st string) bool {
		// a chained delegate of a workflow sees only the documents the
		// delegates it chains to matched in this execution
		if r.wf != nil && r.wf.only != nil && !r.wf.only[ref] {
			return false
		}
		if seen == nil {
			return true
		}
		return fmt.Sprint(seen[ref]) != st
	}
	perQuery := jmapOf()
	matchedBy := map[string][]docQuery{}
	var docOrder []string
	var inErr any
	for _, q := range qs {
		hits, order, err := r.a.docScan(r.ctx, indices, map[string]any{"query_string": map[string]any{"query": q.query}})
		if err != nil {
			inErr = err.Error()
			break
		}
		var refs []any
		for _, ref := range order {
			if !isNew(ref, hits[ref]) {
				continue
			}
			refs = append(refs, ref)
			if matchedBy[ref] == nil {
				docOrder = append(docOrder, ref)
			}
			matchedBy[ref] = append(matchedBy[ref], q)
		}
		if refs == nil {
			refs = []any{}
		}
		perQuery.set(q.id, refs)
	}
	results := []any{perQuery}
	if r.wf != nil {
		r.wf.matched[r.id] = docOrder
	}
	trs := newJmap()
	now := r.now.UnixMilli()
	findingOf := map[string]string{}
	if r.persist && inErr == nil {
		var err error
		if findingOf, err = r.writeFindings(docOrder, matchedBy); err != nil {
			return nil, err
		}
	}
	for _, t := range alertTriggers(r.m) {
		src, _ := obsGet(t.m, "condition.script.source").(string)
		var triggered []any
		var trigErr any
		for _, ref := range docOrder {
			ok, err := docCond(src, matchedBy[ref])
			if err != nil {
				trigErr = alertScriptError(src, err)
				break
			}
			if ok {
				triggered = append(triggered, ref)
			}
		}
		if triggered == nil {
			triggered = []any{}
		}
		actRes := newJmap()
		for _, ref := range triggered {
			asrc := r.newAlertSrc(t, "ACTIVE")
			asrc["related_doc_ids"] = []any{ref}
			fid := findingOf[ref.(string)]
			if fid == "" {
				fid = alertUUID()
			}
			asrc["finding_ids"] = []any{fid}
			var doc *alertDoc
			alertID := alertUUID()
			if r.persist {
				d, err := r.saveAlert(nil, asrc)
				if err != nil {
					return nil, err
				}
				doc, alertID = d, d.id
			}
			ver := int64(-1)
			if doc != nil {
				ver = doc.ver
			}
			tctx := jmapOf("monitor", r.monitorCtx(), "trigger", triggerCtx(t), "results", results, "periodStart", alertInstant(r.start),
				"periodEnd", alertInstant(r.now), "alerts", []any{alertCtxOf(asrc, alertID, ver)}, "error", nil)
			var outs []*actionOut
			kj := newJmap()
			for _, am := range actionsOf(t) {
				o := r.runAction(am, tctx)
				outs = append(outs, o)
				kj.set(o.id, o.render())
			}
			if len(outs) > 0 {
				actRes.set(alertID, kj)
			}
			if r.persist && len(outs) > 0 {
				s2 := cloneMap(asrc)
				s2["action_execution_results"] = mergeActionResults(nil, outs)
				errMsg := ""
				for _, o := range outs {
					if o.err != nil && errMsg == "" {
						errMsg = "Failed running action:\nOpenSearchStatusException[" + fmt.Sprint(o.err) + "]"
					}
				}
				withError(s2, errMsg, now, true)
				if _, err := r.saveAlert(doc, s2); err != nil {
					return nil, err
				}
			}
		}
		trs.set(t.id, jmapOf("name", t.m["name"], "triggeredDocs", triggered, "action_results", actRes, "error", trigErr))
	}
	if r.persist && inErr == nil {
		if err := r.a.docPutSeen(r.ctx, r.id, all); err != nil {
			return nil, err
		}
	}
	return r.resp(inputResults(results, inErr), trs), nil
}

// alertDoubles makes metric aggregation values doubles, as OpenSearch's
// are (a max of 100 is 100.0 in a mustache message).
func alertDoubles(v any) {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			if n, ok := e.(json.Number); ok && k == "value" {
				if f, err := n.Float64(); err == nil {
					x[k] = f
				}
				continue
			}
			alertDoubles(e)
		}
	case []any:
		for _, e := range x {
			alertDoubles(e)
		}
	}
}
