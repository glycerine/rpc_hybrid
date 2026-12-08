package brief

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Alerting workflows (composite monitors): documents of the config index
// wrapped as {"workflow":{...}}, whose composite_input lists delegate
// monitors in order. A run (_execute, or the scheduler) runs each
// delegate as part of the workflow: its alerts are AUDIT alerts carrying
// the workflow's id and execution id (in the history index, so they do
// not touch the delegate's own alerts), and its trigger actions do not
// run. Then each chained_alert_trigger's condition, an expression over
// monitor[id=...] (true when that delegate left an audit alert in this
// execution) with &&, ||, ! and parentheses, decides the workflow's own
// alert for the trigger (monitor_id "", associated_alert_ids the run's
// audit alerts), kept in the active alerts index like a query-level
// monitor's, and runs the trigger's actions. A dry run evaluates every
// chained trigger false, as OpenSearch does. Shapes, messages and
// statuses are pinned against OpenSearch 3.10.1
// (test_vectors/os_alerting/workflow_run.json). Not supported: chained
// doc-level findings (a later doc-level delegate sees only the documents
// earlier ones matched), monitor[id=..., trigger=...] terms.

func registerOSAlertingWorkflows(a *esAPI, base string) {
	w := base + "/workflows"
	a.route("POST", w, "refresh", osObsOnly(a.wfCreate))
	a.route("GET", w+"/alerts", "sortString sortOrder missing size startIndex searchString severityLevel alertState workflowIds monitorIds alertIndex associatedAlertsIndex getAssociatedAlerts",
		osObsOnly(a.wfAlerts))
	a.route("GET", w+"/{workflowID}", "", osObsOnly(a.wfGet))
	a.route("PUT", w+"/{workflowID}", "refresh if_seq_no if_primary_term", osObsOnly(a.wfUpdate))
	a.route("DELETE", w+"/{workflowID}", "refresh deleteDelegateMonitors", osObsOnly(a.wfDelete))
	a.route("POST", w+"/{workflowID}/_execute", "dryrun", osObsOnly(a.wfExecute))
}

func alertValidation(msg string) *esError {
	return esErr(400, "action_request_validation_exception", "Validation Failed: 1: %s;", msg)
}

// wfDelegate is one delegate of a workflow.
type wfDelegate struct {
	order   int64
	id      string
	chained []string // chained_monitor_findings: run over only the docs these delegates matched
	cmf     map[string]any
}

func wfDelegates(m map[string]any) []wfDelegate {
	var out []wfDelegate
	ins, _ := m["inputs"].([]any)
	for _, in := range ins {
		l, _ := obsGet(in, "composite_input.sequence.delegates").([]any)
		for _, x := range l {
			dm, _ := x.(map[string]any)
			o, _ := jsonInt(dm["order"])
			id, _ := dm["monitor_id"].(string)
			d := wfDelegate{order: o, id: id}
			if c, ok := dm["chained_monitor_findings"].(map[string]any); ok {
				d.cmf = c
				if s, _ := c["monitor_id"].(string); s != "" {
					d.chained = append(d.chained, s)
				}
				l, _ := c["monitor_ids"].([]any)
				for _, x := range l {
					if s, ok := x.(string); ok && s != "" {
						d.chained = append(d.chained, s)
					}
				}
			}
			out = append(out, d)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].order < out[j].order })
	return out
}

// wfParse validates a workflow body into its stored form.
func (a *esAPI) wfParse(ctx context.Context, body map[string]any, prev map[string]any) (map[string]any, error) {
	if w, ok := body["workflow"].(map[string]any); ok && body["name"] == nil {
		body = w
	}
	name, _ := body["name"].(string)
	sched, hasSched := body["schedule"].(map[string]any)
	if !hasSched {
		return nil, alertBad("Workflow schedule is null")
	}
	if name == "" {
		return nil, alertBad("Workflow name is null")
	}
	schedule, e := alertParseSchedule(sched)
	if e != nil {
		return nil, e
	}
	var dels []any
	seenID, seenOrder := map[string]bool{}, map[int64]bool{}
	dupID, dupOrder := false, false
	ins, _ := body["inputs"].([]any)
	for _, in := range ins {
		l, _ := obsGet(in, "composite_input.sequence.delegates").([]any)
		for _, x := range l {
			dm, _ := x.(map[string]any)
			o, _ := jsonInt(dm["order"])
			id, _ := dm["monitor_id"].(string)
			dupID = dupID || seenID[id]
			dupOrder = dupOrder || seenOrder[o]
			seenID[id], seenOrder[o] = true, true
			d := map[string]any{"order": o, "monitor_id": id}
			if c, ok := dm["chained_monitor_findings"].(map[string]any); ok {
				ids, _ := c["monitor_ids"].([]any)
				if ids == nil {
					ids = []any{}
				}
				d["chained_monitor_findings"] = map[string]any{"monitor_id": c["monitor_id"], "monitor_ids": ids}
			}
			dels = append(dels, d)
		}
	}
	switch {
	case len(dels) == 0:
		return nil, alertValidation("Delegates list can not be empty.")
	case dupID:
		return nil, alertValidation("Duplicate delegates not allowed")
	case dupOrder:
		return nil, alertValidation("Sequence ordering of delegate monitor shouldn't contain duplicate order values")
	}
	// a delegate's chained findings come from delegates that run before it
	ordered := wfDelegates(map[string]any{"inputs": []any{map[string]any{"composite_input": map[string]any{"sequence": map[string]any{"delegates": dels}}}}})
	for i, d := range ordered {
		for _, c := range d.chained {
			earlier := false
			for _, e := range ordered[:i] {
				earlier = earlier || e.id == c
			}
			if !earlier {
				return nil, alertValidation(fmt.Sprintf("Chained Findings Monitor %s should be executed before monitor %s", c, d.id))
			}
		}
	}
	var missing []string
	for _, d := range dels {
		id := d.(map[string]any)["monitor_id"].(string)
		mon, err := a.alertLoad(ctx, id)
		if err != nil {
			return nil, err
		}
		if mon == nil {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		return nil, alertErr(403, "User doesn't have read permissions for one or more configured monitors "+strings.Join(missing, ", "),
			"org.opensearch.OpenSearchStatusException: ")
	}
	var trs []any
	tl, _ := body["triggers"].([]any)
	for _, t := range tl {
		tm, _ := t.(map[string]any)
		b, ok := tm["chained_alert_trigger"].(map[string]any)
		if !ok {
			return nil, alertBad("Workflow triggers must be chained_alert_trigger")
		}
		pt, e := alertParseTrigger("chained_alert_trigger", b, "composite")
		if e != nil {
			return nil, e
		}
		src, _ := obsGet(pt, "condition.script.source").(string)
		if _, err := wfParseCond(src); err != nil {
			return nil, alertBad(err.Error())
		}
		trs = append(trs, map[string]any{"chained_alert_trigger": pt})
	}
	if trs == nil {
		trs = []any{}
	}
	enabled := boolOr(body["enabled"], true)
	now := a.plgNow()
	var enabledTime any
	if enabled {
		enabledTime = now
		if prev != nil && boolOr(prev["enabled"], false) && prev["enabled_time"] != nil {
			enabledTime = prev["enabled_time"]
		}
	}
	sv := 0
	if prev != nil {
		sv = alertSchemaCurrent
	}
	return map[string]any{"type": "workflow", "schema_version": sv, "name": name, "workflow_type": strOr(body["workflow_type"], "composite"),
		"enabled": enabled, "enabled_time": enabledTime, "schedule": schedule,
		"inputs":   []any{map[string]any{"composite_input": map[string]any{"sequence": map[string]any{"delegates": dels}}}},
		"triggers": trs, "last_update_time": now, "owner": strOr(body["owner"], "alerting"),
		"audit_delegate_monitor_alerts": boolOr(body["audit_delegate_monitor_alerts"], true)}, nil
}

func wfRender(m map[string]any) *jmap {
	j := jmapOf("type", "workflow", "schema_version", m["schema_version"], "name", m["name"], "workflow_type", m["workflow_type"],
		"enabled", m["enabled"], "enabled_time", m["enabled_time"])
	if s, ok := m["schedule"].(map[string]any); ok {
		j.set("schedule", alertRenderSchedule(s))
	}
	var dels []any
	for _, d := range wfDelegates(m) {
		j := jmapOf("order", d.order, "monitor_id", d.id)
		if d.cmf != nil {
			j.set("chained_monitor_findings", jmapOf("monitor_id", d.cmf["monitor_id"], "monitor_ids", anyOr(d.cmf["monitor_ids"], []any{})))
		}
		dels = append(dels, j)
	}
	if dels == nil {
		dels = []any{}
	}
	var trs []any
	l, _ := m["triggers"].([]any)
	for _, t := range l {
		trs = append(trs, alertRenderTrigger(t))
	}
	if trs == nil {
		trs = []any{}
	}
	return j.set("inputs", []any{jmapOf("composite_input", jmapOf("sequence", jmapOf("delegates", dels)))}).
		set("triggers", trs).set("last_update_time", m["last_update_time"]).set("owner", m["owner"]).
		set("audit_delegate_monitor_alerts", m["audit_delegate_monitor_alerts"])
}

// wfLoad reads a stored workflow (nil if missing).
func (a *esAPI) wfLoad(ctx context.Context, id string) (*alertMon, error) {
	d, src, err := a.plgGet(ctx, alertConfigIndex, id)
	if err != nil || d == nil {
		return nil, err
	}
	m, ok := src["workflow"].(map[string]any)
	if !ok {
		return nil, nil
	}
	return &alertMon{id: id, seq: d.Seq, term: d.Term, ver: d.Version, m: m}, nil
}

// wfAll returns every stored workflow.
func (a *esAPI) wfAll(ctx context.Context) ([]*alertMon, error) {
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	if st.indices[alertConfigIndex] == nil {
		return nil, nil
	}
	hits, err := a.scanAll(ctx, st, []string{alertConfigIndex}, map[string]any{"query": map[string]any{"exists": map[string]any{"field": "workflow.type"}}})
	if err != nil {
		return nil, err
	}
	var out []*alertMon
	for _, h := range hits {
		var src map[string]any
		if decodeJSONNumber(h.Doc.Source, &src) != nil {
			continue
		}
		if m, ok := src["workflow"].(map[string]any); ok {
			out = append(out, &alertMon{id: h.Doc.ID, seq: h.Doc.Seq, term: h.Doc.Term, ver: h.Doc.Version, m: m})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	return out, nil
}

// wfUsing lists the workflows that have monitor id as a delegate, the
// most recently updated first.
func (a *esAPI) wfUsing(ctx context.Context, id string) ([]*alertMon, error) {
	all, err := a.wfAll(ctx)
	if err != nil {
		return nil, err
	}
	var out []*alertMon
	for _, w := range all {
		for _, d := range wfDelegates(w.m) {
			if d.id == id {
				out = append(out, w)
				break
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, _ := jsonInt(out[i].m["last_update_time"])
		b, _ := jsonInt(out[j].m["last_update_time"])
		return a > b
	})
	return out, nil
}

func wfResp(id string, it *esWriteItem, m map[string]any) *jmap {
	return jmapOf("_id", id, "_version", it.res.Version, "_seq_no", esSeq(it.res.Seq), "_primary_term", it.res.Term, "workflow", wfRender(m))
}

func (a *esAPI) wfCreate(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	m, err := a.wfParse(q.ctx, body, nil)
	if err != nil {
		return err
	}
	id := alertNewID()
	it, err := a.plgWrite(q.ctx, alertConfigIdx, OpCreate, id, map[string]any{"workflow": m}, nil, nil)
	if err != nil {
		return err
	}
	a.alertScheduleChanged(id)
	return q.json(201, wfResp(id, it, m))
}

func (a *esAPI) wfGet(q *esReq) error {
	id := q.vars["workflowID"]
	w, err := a.wfLoad(q.ctx, id)
	if err != nil {
		return err
	}
	if w == nil {
		return alertNotFoundErr("Workflow not found.")
	}
	return q.ok(jmapOf("_id", id, "_version", w.ver, "_seq_no", esSeq(w.seq), "_primary_term", w.term, "workflow", wfRender(w.m)))
}

func (a *esAPI) wfUpdate(q *esReq) error {
	id := q.vars["workflowID"]
	ifSeq, ifTerm, err := seqTermParams(q)
	if err != nil {
		return err
	}
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	cur, err := a.wfLoad(q.ctx, id)
	if err != nil {
		return err
	}
	if cur == nil {
		return alertNotFoundErr("Workflow with " + id + " is not found")
	}
	m, err := a.wfParse(q.ctx, body, cur.m)
	if err != nil {
		return err
	}
	if ifSeq == nil {
		s, t := cur.seq, cur.term
		ifSeq, ifTerm = &s, &t
	}
	it, err := a.plgWrite(q.ctx, alertConfigIdx, OpIndex, id, map[string]any{"workflow": m}, ifSeq, ifTerm)
	if err != nil {
		return err
	}
	keep := map[string]bool{}
	for _, t := range alertTriggers(m) {
		keep[t.id] = true
	}
	if err := a.wfRetire(q.ctx, id, func(trig string) bool { return !keep[trig] }); err != nil {
		return err
	}
	a.alertScheduleChanged(id)
	return q.ok(wfResp(id, it, m))
}

func (a *esAPI) wfDelete(q *esReq) error {
	id := q.vars["workflowID"]
	cur, err := a.wfLoad(q.ctx, id)
	if err != nil {
		return err
	}
	if cur == nil {
		return alertNotFoundErr("Workflow not found.")
	}
	it, err := a.plgDelete(q.ctx, alertConfigIndex, id)
	if err != nil {
		return err
	}
	if err := a.wfRetire(q.ctx, id, func(string) bool { return true }); err != nil {
		return err
	}
	a.alertScheduleChanged(id)
	return q.ok(jmapOf("_id", id, "_version", it.res.Version, "NON_DELETED_MONITORS", nil))
}

// wfActive returns the workflow's own (chained) alerts in the active index.
func (a *esAPI) wfActive(ctx context.Context, wfID string) ([]*alertDoc, error) {
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	if st.indices[alertAlertsIndex] == nil {
		return nil, nil
	}
	hits, err := a.scanAll(ctx, st, []string{alertAlertsIndex}, map[string]any{"query": map[string]any{"term": map[string]any{"workflow_id": wfID}}})
	if err != nil {
		return nil, err
	}
	var out []*alertDoc
	for _, h := range hits {
		var src map[string]any
		if decodeJSONNumber(h.Doc.Source, &src) != nil || src["workflow_id"] != wfID || src["monitor_id"] != "" {
			continue
		}
		out = append(out, &alertDoc{index: alertAlertsIndex, id: h.Doc.ID, ver: h.Doc.Version, seq: h.Doc.Seq, term: h.Doc.Term, src: src})
	}
	return out, nil
}

func (a *esAPI) wfRetire(ctx context.Context, wfID string, which func(trigger string) bool) error {
	docs, err := a.wfActive(ctx, wfID)
	if err != nil {
		return err
	}
	for _, d := range docs {
		if !which(d.trigger()) {
			continue
		}
		src := cloneMap(d.src)
		src["state"] = "DELETED"
		if err := a.alertMoveToHistory(ctx, d, src); err != nil {
			return err
		}
	}
	return nil
}

// ---------------- runs ----------------

// alertWf is the workflow a delegate monitor runs within.
type alertWf struct {
	id     string
	name   string
	execID string
	audit  map[string][]string // delegate monitor id -> its audit alert ids
	order  []string            // audit alert ids in the order written
	// matched: the docs ("id|index") each doc-level delegate matched;
	// only, while a chained delegate runs, the docs it may consider
	matched map[string][]string
	only    map[string]bool
}

func (a *esAPI) wfExecute(q *esReq) error {
	id := q.vars["workflowID"]
	w, err := a.wfLoad(q.ctx, id)
	if err != nil {
		return err
	}
	if w == nil {
		return alertNotFoundErr("Can't find workflow with id: " + id)
	}
	rt := alertRuntime(a)
	rt.pass.Lock()
	defer rt.pass.Unlock()
	res, err := a.wfRun(q.ctx, id, w.m, q.boolParam("dryrun", false))
	if err != nil {
		return err
	}
	return q.ok(res)
}

func alertInstantNanos(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000000000Z")
}

// wfRun runs a workflow once and returns the _execute response.
func (a *esAPI) wfRun(ctx context.Context, id string, m map[string]any, dry bool) (*jmap, error) {
	start := a.alertNow()
	execID := fmt.Sprintf("%s_%s_%s", id, start.UTC().Format("2006-01-02T15:04:05.000000000"), alertUUID())
	if dry {
		execID = fmt.Sprintf("_%s_%s", start.UTC().Format("2006-01-02T15:04:05.000000000"), alertUUID())
	}
	wf := &alertWf{id: id, name: fmt.Sprint(m["name"]), execID: execID, audit: map[string][]string{}, matched: map[string][]string{}}
	var runs []any
	for _, d := range wfDelegates(m) {
		mon, err := a.alertLoad(ctx, d.id)
		if err != nil {
			return nil, err
		}
		if mon == nil {
			continue
		}
		// a delegate's own actions do not run within a workflow
		mm := cloneMap(mon.m)
		var trs []any
		l, _ := mm["triggers"].([]any)
		for _, t := range l {
			tm := cloneMap(t.(map[string]any))
			for k, v := range tm {
				if b, ok := v.(map[string]any); ok {
					b = cloneMap(b)
					b["actions"] = []any{}
					tm[k] = b
				}
			}
			trs = append(trs, tm)
		}
		mm["triggers"] = trs
		wf.only = nil
		if len(d.chained) > 0 {
			wf.only = map[string]bool{}
			for _, c := range d.chained {
				for _, ref := range wf.matched[c] {
					wf.only[ref] = true
				}
			}
		}
		res, err := a.alertRunMonitorIn(ctx, d.id, mon.ver, mm, dry, wf)
		if err != nil {
			return nil, err
		}
		runs = append(runs, res)
	}
	if runs == nil {
		runs = []any{}
	}
	r := &alertRunner{a: a, ctx: ctx, id: id, m: m, dry: dry, now: a.alertNow(), execID: execID, persist: !dry && id != ""}
	r.start = r.now
	var current []*alertDoc
	if r.persist {
		var err error
		if current, err = a.wfActive(ctx, id); err != nil {
			return nil, err
		}
	}
	trs := newJmap()
	for _, t := range alertTriggers(m) {
		var cur *alertDoc
		for _, d := range current {
			if d.trigger() == t.id {
				cur = d
			}
		}
		sc, _ := obsGet(t.m, "condition.script.source").(string)
		triggered := false
		var trigErr any
		if !dry {
			cond, err := wfParseCond(sc)
			if err != nil {
				trigErr = err.Error()
			} else {
				triggered = cond.eval(func(mid string) bool { return len(wf.audit[mid]) > 0 })
			}
		}
		actRes := newJmap()
		var outs []*actionOut
		if triggered && (cur == nil || cur.state() != "ACKNOWLEDGED") {
			tctx := jmapOf("periodStart", alertInstant(r.now), "periodEnd", alertInstant(r.now), "error", nil)
			for _, am := range actionsOf(t) {
				o := r.runAction(am, tctx)
				outs = append(outs, o)
				actRes.set(o.id, o.render())
			}
		}
		trs.set(t.id, jmapOf("name", t.m["name"], "triggered", triggered, "action_results", actRes, "error", trigErr))
		if !r.persist {
			continue
		}
		now := r.now.UnixMilli()
		errMsg := ""
		for _, o := range outs {
			if o.err != nil && errMsg == "" {
				errMsg = "Failed running action:\nOpenSearchStatusException[" + fmt.Sprint(o.err) + "]"
			}
		}
		assoc := make([]any, len(wf.order))
		for i, x := range wf.order {
			assoc[i] = x
		}
		switch {
		case !triggered:
			if cur != nil {
				src := cloneMap(cur.src)
				src["state"] = "COMPLETED"
				src["end_time"] = now
				if err := a.alertMoveToHistory(ctx, cur, src); err != nil {
					return nil, err
				}
			}
		case cur != nil && cur.state() == "ACKNOWLEDGED":
		case cur == nil:
			src := map[string]any{
				"id": "", "version": -1, "monitor_id": "", "workflow_id": id, "workflow_name": m["name"], "associated_alert_ids": assoc,
				"schema_version": alertAlertSchema, "monitor_version": -1, "monitor_name": "", "execution_id": execID,
				"monitor_user": toPlain(alertEmptyUser()), "trigger_id": t.id, "trigger_name": t.m["name"], "finding_ids": []any{},
				"related_doc_ids": []any{}, "state": "ACTIVE", "error_message": nil, "alert_history": []any{}, "severity": t.m["severity"],
				"action_execution_results": []any{}, "start_time": now, "last_notification_time": now,
				"end_time": nil, "acknowledged_time": nil,
			}
			withError(src, errMsg, now, true)
			if _, err := r.saveAlert(nil, src); err != nil {
				return nil, err
			}
		default:
			src := cloneMap(cur.src)
			withError(src, errMsg, now, true)
			src["last_notification_time"] = now
			src["execution_id"] = execID
			src["associated_alert_ids"] = assoc
			if _, err := r.saveAlert(cur, src); err != nil {
				return nil, err
			}
		}
	}
	return jmapOf("execution_id", execID, "workflow_name", m["name"], "workflow_id", id, "trigger_results", trs,
		"monitor_run_results", runs, "execution_start_time", alertInstantNanos(start),
		"execution_end_time", alertInstantNanos(a.alertNow()), "error", nil), nil
}

// saveAudit writes a delegate's alert within a workflow: an AUDIT alert in
// the history index.
func (r *alertRunner) saveAudit(src map[string]any) (*alertDoc, error) {
	id := alertNewID()
	h := cloneMap(src)
	h["id"] = id
	h["version"] = -1
	h["state"] = "AUDIT"
	it, err := r.a.plgWrite(r.ctx, r.a.alertHistoryIdx(), OpCreate, id, alertOrdered(h, true), nil, nil)
	if err != nil {
		return nil, err
	}
	mid, _ := src["monitor_id"].(string)
	r.wf.audit[mid] = append(r.wf.audit[mid], id)
	r.wf.order = append(r.wf.order, id)
	return &alertDoc{index: it.target, id: id, ver: it.res.Version, seq: it.res.Seq, term: it.res.Term, src: h}, nil
}

// ---------------- chained trigger conditions ----------------

// wfCond is a parsed chained_alert_trigger condition.
type wfCond struct {
	op   string // "id", "!", "&&", "||"
	id   string
	l, r *wfCond
}

func (c *wfCond) eval(has func(string) bool) bool {
	switch c.op {
	case "id":
		return has(c.id)
	case "!":
		return !c.l.eval(has)
	case "&&":
		return c.l.eval(has) && c.r.eval(has)
	}
	return c.l.eval(has) || c.r.eval(has)
}

type wfCondParser struct {
	s   string
	pos int
}

func wfParseCond(src string) (*wfCond, error) {
	p := &wfCondParser{s: src}
	c, err := p.or()
	if err != nil {
		return nil, err
	}
	p.skip()
	if p.pos != len(p.s) {
		return nil, fmt.Errorf("Invalid chained alert trigger condition: unexpected %q at %d", p.s[p.pos:], p.pos)
	}
	return c, nil
}

func (p *wfCondParser) skip() {
	for p.pos < len(p.s) && unicode.IsSpace(rune(p.s[p.pos])) {
		p.pos++
	}
}

func (p *wfCondParser) eat(tok string) bool {
	p.skip()
	if strings.HasPrefix(p.s[p.pos:], tok) {
		p.pos += len(tok)
		return true
	}
	return false
}

func (p *wfCondParser) or() (*wfCond, error) {
	l, err := p.and()
	if err != nil {
		return nil, err
	}
	for p.eat("||") {
		r, err := p.and()
		if err != nil {
			return nil, err
		}
		l = &wfCond{op: "||", l: l, r: r}
	}
	return l, nil
}

func (p *wfCondParser) and() (*wfCond, error) {
	l, err := p.unary()
	if err != nil {
		return nil, err
	}
	for p.eat("&&") {
		r, err := p.unary()
		if err != nil {
			return nil, err
		}
		l = &wfCond{op: "&&", l: l, r: r}
	}
	return l, nil
}

func (p *wfCondParser) unary() (*wfCond, error) {
	if p.eat("!") {
		c, err := p.unary()
		if err != nil {
			return nil, err
		}
		return &wfCond{op: "!", l: c}, nil
	}
	if p.eat("(") {
		c, err := p.or()
		if err != nil {
			return nil, err
		}
		if !p.eat(")") {
			return nil, fmt.Errorf("Invalid chained alert trigger condition: missing ) at %d", p.pos)
		}
		return c, nil
	}
	if p.eat("monitor[") {
		p.skip()
		end := strings.IndexByte(p.s[p.pos:], ']')
		if end < 0 {
			return nil, fmt.Errorf("Invalid chained alert trigger condition: missing ] at %d", p.pos)
		}
		inner := strings.TrimSpace(p.s[p.pos : p.pos+end])
		p.pos += end + 1
		k, v, ok := strings.Cut(inner, "=")
		if !ok || strings.TrimSpace(k) != "id" {
			return nil, fmt.Errorf("Invalid chained alert trigger condition: monitor[%s]", inner)
		}
		return &wfCond{op: "id", id: strings.TrimSpace(v)}, nil
	}
	p.skip()
	return nil, fmt.Errorf("Invalid chained alert trigger condition: unexpected %q at %d", p.s[p.pos:], p.pos)
}

// ---------------- workflows/alerts ----------------

func (a *esAPI) wfAlerts(q *esReq) error {
	sortField := strOr(q.param("sortString"), "monitor_name.keyword")
	order := strings.ToLower(strOr(q.param("sortOrder"), "asc"))
	size, _ := strconv.Atoi(strOr(q.param("size"), "20"))
	from, _ := strconv.Atoi(strOr(q.param("startIndex"), "0"))
	filters := []any{map[string]any{"term": map[string]any{"monitor_id": ""}}}
	var wids []any
	for _, s := range strings.Split(q.param("workflowIds"), ",") {
		if s != "" {
			wids = append(wids, s)
		}
	}
	if len(wids) > 0 {
		filters = append(filters, map[string]any{"terms": map[string]any{"workflow_id": wids}})
	} else {
		filters = append(filters, map[string]any{"exists": map[string]any{"field": "workflow_id"}})
	}
	if s := q.param("severityLevel"); s != "" && s != "ALL" {
		filters = append(filters, map[string]any{"term": map[string]any{"severity": s}})
	}
	var mustNot []any
	if s := q.param("alertState"); s != "" && s != "ALL" {
		filters = append(filters, map[string]any{"term": map[string]any{"state": s}})
	} else {
		mustNot = append(mustNot, map[string]any{"term": map[string]any{"state": "AUDIT"}})
	}
	var must []any
	if s := q.param("searchString"); strings.TrimSpace(s) != "" {
		must = append(must, map[string]any{"query_string": map[string]any{"query": s,
			"fields": []any{"monitor_name", "trigger_name"}, "default_operator": "AND"}})
	}
	empty := jmapOf("alerts", []any{}, "associatedAlerts", []any{}, "totalAlerts", 0)
	if !a.alertIndicesExist(q.ctx) {
		return q.ok(empty)
	}
	body := map[string]any{"from": from, "size": size, "version": true, "seq_no_primary_term": true,
		"sort":  []any{map[string]any{sortField: map[string]any{"order": order, "missing": strOr(q.param("missing"), "_last"), "unmapped_type": "keyword"}}},
		"query": map[string]any{"bool": map[string]any{"filter": filters, "must": must, "must_not": mustNot}}}
	code, m, err := a.plgSearch(q.ctx, strOr(q.param("alertIndex"), alertAllAlerts), body)
	if err != nil {
		return err
	}
	if code != 200 {
		return obsCallErr(code, m)
	}
	var alerts []any
	var assocIDs []any
	for _, h := range plgHits(m) {
		src := cloneMap(h["_source"].(map[string]any))
		src["id"] = h["_id"]
		src["version"] = h["_version"]
		alerts = append(alerts, alertOrdered(src, false))
		if l, ok := src["associated_alert_ids"].([]any); ok {
			assocIDs = append(assocIDs, l...)
		}
	}
	if alerts == nil {
		alerts = []any{}
	}
	assoc := []any{}
	if q.boolParam("getAssociatedAlerts", false) && len(assocIDs) > 0 {
		body := map[string]any{"size": 10000, "query": map[string]any{"ids": map[string]any{"values": assocIDs}}}
		code, am, err := a.plgSearch(q.ctx, strOr(q.param("associatedAlertsIndex"), alertAllAlerts), body)
		if err != nil {
			return err
		}
		if code == 200 {
			for _, h := range plgHits(am) {
				src := cloneMap(h["_source"].(map[string]any))
				src["id"] = h["_id"]
				assoc = append(assoc, alertOrdered(src, false))
			}
		}
	}
	total, _ := jsonInt(obsGet(m, "hits.total.value"))
	return q.ok(jmapOf("alerts", alerts, "associatedAlerts", assoc, "totalAlerts", total))
}

func (a *esAPI) alertIndicesExist(ctx context.Context) bool {
	st, err := a.state(ctx)
	if err != nil {
		return false
	}
	for n := range st.indices {
		if strings.HasPrefix(n, ".opendistro-alerting-alert") {
			return true
		}
	}
	return false
}
