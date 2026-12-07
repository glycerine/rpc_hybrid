package brief

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The ISM runner: each pass moves every managed index one step through
// its policy, as one run of the plugin's ManagedIndexRunner does
// (initialize; start an action; evaluate transitions; move state), and
// writes the managed_index_metadata document explain shows. It runs every
// ismJobInterval per esAPI; tests drive it with ismTick and move its clock
// with ismAdvance.

// ismJobInterval is how often the runner passes (the plugin's job_interval
// is 5 minutes).
var ismJobInterval = time.Minute

// ismRT is the per-esAPI runner state.
type ismRT struct {
	pass   sync.Mutex // one pass at a time
	mu     sync.Mutex
	offset time.Duration // the test clock's advance
	manual bool          // tests: only ismTick runs passes
}

var ismRTs sync.Map // *esAPI -> *ismRT

func ismRuntime(a *esAPI) *ismRT {
	v, _ := ismRTs.LoadOrStore(a, &ismRT{})
	return v.(*ismRT)
}

func (a *esAPI) ismNow() time.Time {
	rt := ismRuntime(a)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return time.Now().Add(rt.offset)
}

// ismAdvance moves a's ISM clock forward by d (tests).
func ismAdvance(a *esAPI, d time.Duration) {
	rt := ismRuntime(a)
	rt.mu.Lock()
	rt.offset += d
	rt.mu.Unlock()
}

// ismManual stops a's background runner from passing (tests).
func ismManual(a *esAPI) {
	rt := ismRuntime(a)
	rt.mu.Lock()
	rt.manual = true
	rt.mu.Unlock()
}

// ismTick runs one runner pass now (tests).
func ismTick(a *esAPI) error { return a.ismPass(context.Background()) }

// ismStartRunner starts a's background runner. A pass costs nothing until
// the config index exists.
func ismStartRunner(a *esAPI) {
	go func() {
		t := time.NewTicker(ismJobInterval)
		defer t.Stop()
		for {
			select {
			case <-a.n.done:
				return
			case <-t.C:
			}
			rt := ismRuntime(a)
			rt.mu.Lock()
			manual := rt.manual
			rt.mu.Unlock()
			if manual || a.n.curView().catalog[ismConfigIndex] == nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), ismJobInterval)
			a.ismPass(ctx)
			cancel()
		}
	}()
}

// ismPass runs one pass: auto-manage new indices that match an
// ism_template, then step each managed index once.
func (a *esAPI) ismPass(ctx context.Context) error {
	rt := ismRuntime(a)
	rt.pass.Lock()
	defer rt.pass.Unlock()
	if err := a.ismAutoManage(ctx); err != nil {
		return err
	}
	docs, err := a.ismDocs(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, d := range docs {
		var m map[string]any
		if decodeJSONNumber(d.Source, &m) != nil {
			continue
		}
		mi, ok := m["managed_index"].(map[string]any)
		if !ok {
			continue
		}
		if err := a.ismStep(ctx, &ismDoc{seq: d.Seq, term: d.Term, doc: mi}); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ismAutoManage manages each index created after an ism_template that
// matches it (the highest priority wins), as the plugin's coordinator does
// on index creation.
func (a *esAPI) ismAutoManage(ctx context.Context) error {
	if a.n.curView().catalog[ismConfigIndex] == nil {
		return nil
	}
	pols, err := a.ismPolicies(ctx)
	if err != nil {
		return err
	}
	type tmpl struct {
		p       *ismPolicyRec
		pats    []string
		prio    int64
		updated int64
	}
	var ts []tmpl
	for _, p := range pols {
		for _, t := range ismList(p.policy["ism_template"]) {
			tm, _ := t.(map[string]any)
			x := tmpl{p: p}
			for _, s := range ismList(tm["index_patterns"]) {
				x.pats = append(x.pats, scalarString(s))
			}
			x.prio, _ = strconv.ParseInt(scalarString(tm["priority"]), 10, 64)
			x.updated, _ = strconv.ParseInt(scalarString(tm["last_updated_time"]), 10, 64)
			ts = append(ts, x)
		}
	}
	if len(ts) == 0 {
		return nil
	}
	st, err := a.state(ctx)
	if err != nil {
		return err
	}
	for _, name := range sortedKeysS(st.indices) {
		m := st.indices[name]
		if name == ismConfigIndex || st.defs[name].hidden() {
			continue
		}
		var best *tmpl
		for i := range ts {
			t := &ts[i]
			if m.Created.UnixMilli() < t.updated || !matchAny(t.pats, name) {
				continue
			}
			if best == nil || t.prio > best.prio {
				best = t
			}
		}
		if best == nil {
			continue
		}
		cur, err := a.ismLoadManaged(ctx, m.UUID)
		if err != nil {
			return err
		}
		if cur != nil {
			continue
		}
		if err := a.ismManage(ctx, m, best.p); err != nil {
			var ee *esError
			if !errors.As(err, &ee) || ee.Status != 409 {
				return err
			}
		}
	}
	return nil
}

// ismStep advances one managed index by one step.
func (a *esAPI) ismStep(ctx context.Context, mi *ismDoc) error {
	uuid := scalarString(mi.doc["index_uuid"])
	name := scalarString(mi.doc["index"])
	meta := a.n.curView().catalog[name]
	if meta == nil || meta.UUID != uuid || meta.State == IndexDeleting {
		return a.ismUnmanage(ctx, uuid) // the index is gone
	}
	if mi.doc["enabled"] != true {
		return nil
	}
	md, err := a.ismLoadMeta(ctx, uuid)
	if err != nil {
		return err
	}
	now := a.ismNow().UnixMilli()
	policy, _ := mi.doc["policy"].(map[string]any)

	// a pending change_policy applies when the current action is done
	if cp, ok := mi.doc["change_policy"].(map[string]any); ok && cp != nil && ismSafeToChange(md) {
		np, err := a.ismLoadPolicy(ctx, scalarString(cp["policy_id"]))
		if err != nil {
			return err
		}
		nmi := cloneMap(mi.doc)
		nmi["change_policy"] = nil
		nmi["last_updated_time"] = now
		if np != nil {
			nmi["policy"], nmi["policy_id"] = np.policy, np.id
			nmi["policy_seq_no"], nmi["policy_primary_term"] = esSeq(np.seq), np.term
		}
		s, t := mi.seq, mi.term
		if _, err := a.ismWrite(ctx, OpIndex, uuid, map[string]any{"managed_index": nmi}, &s, &t); err != nil {
			return err
		}
		if np != nil && md != nil {
			// as the plugin's initChangePolicy: a named state is moved to
			// next; with none the index stays in its state, and if it was
			// at its transitions those are evaluated anew (of the new
			// policy); the step is dropped
			nd := cloneMap(md.doc)
			nd["policy_id"], nd["policy_seq_no"], nd["policy_primary_term"] = np.id, esSeq(np.seq), np.term
			delete(nd, "step")
			delete(nd, "transition_to")
			if to := scalarString(cp["state"]); cp["state"] != nil && to != "" {
				nd["transition_to"] = to
				delete(nd, "state")
				delete(nd, "action")
			} else if ismAtTransition(md.doc, policy) {
				nd["action"] = map[string]any{"name": "transition", "start_time": now, "index": -1, "failed": false,
					"consumed_retries": 0, "last_retry_time": 0}
			}
			nd["info"] = map[string]any{"message": fmt.Sprintf("Attempting to change policy to %s", np.id)}
			return a.ismPutMeta(ctx, uuid, md, nd)
		}
		return nil
	}

	if md == nil { // initialize
		nd := map[string]any{
			"index": name, "index_uuid": uuid,
			"policy_id": mi.doc["policy_id"], "policy_seq_no": mi.doc["policy_seq_no"], "policy_primary_term": mi.doc["policy_primary_term"],
			"index_creation_date": meta.Created.UnixMilli(),
			"state":               map[string]any{"name": policy["default_state"], "start_time": now},
			"retry_info":          map[string]any{"failed": false, "consumed_retries": 0},
			"info":                map[string]any{"message": fmt.Sprintf("Successfully initialized policy: %s", mi.doc["policy_id"])},
		}
		return a.ismPutMeta(ctx, uuid, nil, nd)
	}
	d := md.doc
	if d["policy_completed"] == true || ismIsFailed(d) {
		// as the plugin: the pass after a policy completes or fails
		// disables the job (explain's enabled: false) and leaves the
		// metadata as it is; the retry API enables it again
		nmi := cloneMap(mi.doc)
		nmi["enabled"] = false
		nmi["last_updated_time"] = now
		s, t := mi.seq, mi.term
		_, err := a.ismWrite(ctx, OpIndex, uuid, map[string]any{"managed_index": nmi}, &s, &t)
		var ee *esError
		if errors.As(err, &ee) && ee.Status == 409 {
			return nil
		}
		return err
	}
	nd := cloneMap(d)

	// move to the state a transition chose
	if to, ok := d["transition_to"].(string); ok && to != "" {
		delete(nd, "transition_to")
		nd["state"] = map[string]any{"name": to, "start_time": now}
		delete(nd, "action")
		delete(nd, "step")
		d = nd
	}
	state := ismFindState(policy, ismStateName(d))
	if state == nil {
		nd["retry_info"] = map[string]any{"failed": true, "consumed_retries": 0}
		// the plugin prints its StateMetaData (Kotlin's data class toString)
		nd["info"] = map[string]any{"message": fmt.Sprintf("Failed to find state=StateMetaData(name=%s, startTime=%s) in policy=%s",
			ismStateName(d), scalarString(ismMapOf(d["state"])["start_time"]), mi.doc["policy_id"])}
		return a.ismPutMeta(ctx, uuid, md, nd)
	}
	actions := ismList(state["actions"])

	// the action to execute: the current one if it has not completed,
	// else the next; past the last, the transition
	idx := 0
	if act, ok := d["action"].(map[string]any); ok {
		if act["name"] == "transition" {
			return a.ismTransition(ctx, md, d, nd, state, meta, now)
		}
		i, _ := strconv.Atoi(scalarString(act["index"]))
		idx = i
		if ismStepCompleted(d) {
			idx = i + 1
		}
	}
	if idx >= len(actions) {
		return a.ismTransition(ctx, md, d, nd, state, meta, now)
	}
	am, _ := actions[idx].(map[string]any)
	typ := ismActionType(am)
	cfg, _ := am[typ].(map[string]any)
	startTime, consumed, lastRetry := now, int64(0), int64(0)
	if act, ok := d["action"].(map[string]any); ok && scalarString(act["index"]) == strconv.Itoa(idx) && act["name"] == typ {
		if st, err := strconv.ParseInt(scalarString(act["start_time"]), 10, 64); err == nil && st > 0 {
			startTime = st // null after the retry API: the action starts anew
		}
		consumed, _ = strconv.ParseInt(scalarString(act["consumed_retries"]), 10, 64)
		lastRetry, _ = strconv.ParseInt(scalarString(act["last_retry_time"]), 10, 64)
		if st := ismMapOf(d["step"]); st["step_status"] == "failed" && now < lastRetry+ismBackoff(ismMapOf(am["retry"]), consumed) {
			return nil // backing off before the retry
		}
	}
	act := map[string]any{"name": typ, "start_time": startTime, "index": idx, "failed": false,
		"consumed_retries": consumed, "last_retry_time": lastRetry}
	nd["action"] = act
	if typ == "rollover" {
		if _, ok := nd["rolled_over"]; !ok {
			nd["rolled_over"] = false
		}
	}
	res := a.ismRunAction(ctx, typ, cfg, meta, d, now)
	if res.deleted {
		return a.ismUnmanage(ctx, uuid)
	}
	nd["step"] = map[string]any{"name": res.step, "start_time": ismStepStart(d, res.step, now), "step_status": res.status}
	for k, v := range res.meta {
		nd[k] = v
	}
	info := map[string]any{"message": res.message}
	for k, v := range res.info {
		info[k] = v
	}
	nd["info"] = info
	if res.status == "failed" {
		count, _ := strconv.ParseInt(scalarString(ismMapOf(am["retry"])["count"]), 10, 64)
		if res.terminal || consumed >= count {
			act["failed"] = true // the policy stops here until the retry API
		} else {
			act["consumed_retries"] = consumed + 1
			act["last_retry_time"] = now
		}
	}
	return a.ismPutMeta(ctx, uuid, md, nd)
}

// ismBackoff is the wait before retry number consumed+1 of a failed step.
func ismBackoff(retry map[string]any, consumed int64) int64 {
	d, err := parseESDuration(scalarString(retry["delay"]))
	if err != nil || consumed <= 0 {
		return 0
	}
	ms := d.Milliseconds()
	switch retry["backoff"] {
	case "constant":
		return ms
	case "linear":
		return ms * consumed
	}
	return ms << min(consumed-1, 20)
}

func (a *esAPI) ismPutMeta(ctx context.Context, uuid string, cur *ismDoc, nd map[string]any) error {
	op := OpCreate
	var s *uint64
	var t *int64
	if cur != nil {
		op = OpIndex
		s, t = &cur.seq, &cur.term
	}
	_, err := a.ismWrite(ctx, op, ismMetaID(uuid), map[string]any{"managed_index_metadata": nd}, s, t)
	var ee *esError
	if errors.As(err, &ee) && ee.Status == 409 {
		return nil // another runner (or an API call) moved it first
	}
	return err
}

func ismFindState(policy map[string]any, name string) map[string]any {
	for _, s := range ismList(policy["states"]) {
		if sm, ok := s.(map[string]any); ok && scalarString(sm["name"]) == name {
			return sm
		}
	}
	return nil
}

// ismStepStart is a step's start_time, as the plugin's getStepStartTime:
// a step that runs again after it failed or found its condition unmet
// keeps its start; a new step, or one after a completed step, starts now.
func ismStepStart(d map[string]any, step string, now int64) any {
	prev := ismMapOf(d["step"])
	if prev == nil || prev["name"] != step || prev["step_status"] == "completed" || prev["start_time"] == nil {
		return now
	}
	return prev["start_time"]
}

// ismAtTransition: the next thing the index does in its policy is to
// evaluate its state's transitions.
func ismAtTransition(d, policy map[string]any) bool {
	act := ismMapOf(d["action"])
	if act["name"] == "transition" {
		return true
	}
	n := len(ismList(ismMapOf(ismFindState(policy, ismStateName(d)))["actions"]))
	if act == nil {
		return n == 0
	}
	i, _ := strconv.Atoi(scalarString(act["index"]))
	return ismStepCompleted(d) && i+1 >= n
}

func ismStepCompleted(d map[string]any) bool {
	st, ok := d["step"].(map[string]any)
	return ok && st["step_status"] == "completed"
}

// ismSafeToChange: a change_policy applies at initialization, between
// actions, or while a transition is evaluated.
func ismSafeToChange(md *ismDoc) bool {
	if md == nil {
		return true
	}
	act, ok := md.doc["action"].(map[string]any)
	return !ok || act["name"] == "transition" || ismStepCompleted(md.doc) || ismIsFailed(md.doc)
}

// ismTransition evaluates the state's transitions (the plugin's
// transition action): the first one whose condition holds wins; a state
// with none completes the policy.
func (a *esAPI) ismTransition(ctx context.Context, md *ismDoc, d, nd, state map[string]any, meta *IndexMeta, now int64) error {
	uuid := meta.UUID
	trs := ismList(state["transitions"])
	startTime := now
	if act, ok := d["action"].(map[string]any); ok && act["name"] == "transition" {
		startTime, _ = strconv.ParseInt(scalarString(act["start_time"]), 10, 64)
	}
	if len(trs) == 0 {
		// as the plugin: a completed policy keeps no state, action, step or info
		for _, k := range []string{"state", "action", "step", "retry_info", "info", "transition_to"} {
			delete(nd, k)
		}
		nd["policy_completed"] = true
		return a.ismPutMeta(ctx, uuid, md, nd)
	}
	// as the plugin: the transition action's index is always -1
	nd["action"] = map[string]any{"name": "transition", "start_time": startTime, "index": -1, "failed": false,
		"consumed_retries": 0, "last_retry_time": 0}
	stateStart, _ := strconv.ParseInt(scalarString(ismMapOf(d["state"])["start_time"]), 10, 64)
	for _, t := range trs {
		tm, _ := t.(map[string]any)
		ok, err := a.ismCondition(ctx, ismMapOf(tm["conditions"]), meta, d, stateStart, now)
		if err != nil {
			return err
		}
		if ok {
			to := scalarString(tm["state_name"])
			// as the plugin: until the move, only transition_to and info
			for _, k := range []string{"state", "action", "step"} {
				delete(nd, k)
			}
			nd["transition_to"] = to
			nd["info"] = map[string]any{"message": fmt.Sprintf("Transitioning to %s [index=%s]", to, meta.Name)}
			return a.ismPutMeta(ctx, uuid, md, nd)
		}
	}
	nd["step"] = map[string]any{"name": "attempt_transition_step", "start_time": ismStepStart(d, "attempt_transition_step", now), "step_status": "condition_not_met"}
	nd["info"] = map[string]any{"message": fmt.Sprintf("Evaluating transition conditions [index=%s]", meta.Name)}
	return a.ismPutMeta(ctx, uuid, md, nd)
}

func ismMapOf(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

// ismCondition evaluates one transition's conditions (nil: always true).
func (a *esAPI) ismCondition(ctx context.Context, c map[string]any, meta *IndexMeta, md map[string]any, stateStart, now int64) (bool, error) {
	if len(c) == 0 {
		return true, nil
	}
	for k, v := range c {
		switch k {
		case "min_index_age":
			d, _ := parseESDuration(scalarString(v))
			return now-meta.Created.UnixMilli() >= d.Milliseconds(), nil
		case "min_rollover_age":
			if md["rolled_over"] != true {
				return false, nil
			}
			d, _ := parseESDuration(scalarString(v))
			at, _ := strconv.ParseInt(scalarString(md["rolled_over_time"]), 10, 64)
			return now-at >= d.Milliseconds(), nil
		case "min_doc_count":
			want, _ := strconv.ParseInt(scalarString(v), 10, 64)
			n, err := a.ismDocCount(ctx, meta.Name)
			if err != nil {
				return false, err
			}
			return int64(n) >= want, nil
		case "min_size":
			// Brief reports no store size (es_cluster.go: size_in_bytes 0)
			return ismParseBytes(scalarString(v)) <= 0, nil
		case "cron":
			inner := ismMapOf(ismMapOf(v)["cron"])
			cr, err := ismParseCron(scalarString(inner["expression"]))
			if err != nil {
				return false, nil
			}
			loc, err := time.LoadLocation(scalarString(inner["timezone"]))
			if err != nil {
				loc = time.UTC
			}
			next, ok := cr.next(time.UnixMilli(stateStart).In(loc))
			return ok && next.UnixMilli() <= now, nil
		}
	}
	return false, nil
}

func (a *esAPI) ismDocCount(ctx context.Context, index string) (int, error) {
	st, err := a.state(ctx)
	if err != nil {
		return 0, err
	}
	if st.indices[index] == nil {
		return 0, nil
	}
	return a.countDocs(ctx, st, index)
}

// ismActionResult is what one action step did.
type ismActionResult struct {
	step     string
	status   string // completed, condition_not_met, failed
	message  string
	info     map[string]any
	meta     map[string]any // more metadata fields (rolled_over, ...)
	deleted  bool
	terminal bool // no retry can help (an action Brief does not run)
}

func ismFail(step, msg string) ismActionResult {
	return ismActionResult{step: step, status: "failed", message: msg}
}

// ismRunAction runs one action's step on index meta.
func (a *esAPI) ismRunAction(ctx context.Context, typ string, cfg map[string]any, meta *IndexMeta, md map[string]any, now int64) ismActionResult {
	name := meta.Name
	switch typ {
	case "read_only", "read_write":
		on := typ == "read_only"
		step := "set_" + typ
		if err := a.setSettings(ctx, name, map[string]string{"index.blocks.write": strconv.FormatBool(on)}); err != nil {
			return ismFail(step, fmt.Sprintf("Failed to set index to %s [index=%s]", strings.ReplaceAll(typ, "_", "-"), name))
		}
		return ismActionResult{step: step, status: "completed", message: fmt.Sprintf("Successfully set index to %s [index=%s]", strings.ReplaceAll(typ, "_", "-"), name)}
	case "delete":
		if err := a.deleteIndexES(ctx, name); err != nil {
			return ismFail("attempt_delete", fmt.Sprintf("Failed to delete index [index=%s]", name))
		}
		return ismActionResult{step: "attempt_delete", status: "completed", message: fmt.Sprintf("Deleted index [index=%s]", name), deleted: true}
	case "replica_count":
		// Brief places copies by copyset; the setting is recorded
		n := scalarString(cfg["number_of_replicas"])
		if err := a.setSettings(ctx, name, map[string]string{"index.number_of_replicas": n}); err != nil {
			return ismFail("attempt_set_replica_count", fmt.Sprintf("Failed to set number_of_replicas to %s [index=%s]", n, name))
		}
		return ismActionResult{step: "attempt_set_replica_count", status: "completed", message: fmt.Sprintf("Successfully set number_of_replicas to %s [index=%s]", n, name)}
	case "index_priority":
		n := scalarString(cfg["priority"])
		if err := a.setSettings(ctx, name, map[string]string{"index.priority": n}); err != nil {
			return ismFail("attempt_set_index_priority", fmt.Sprintf("Failed to set index priority to %s [index=%s]", n, name))
		}
		return ismActionResult{step: "attempt_set_index_priority", status: "completed", message: fmt.Sprintf("Successfully set index priority to %s [index=%s]", n, name)}
	case "alias":
		var acts []any
		for _, x := range ismList(cfg["actions"]) {
			for kind, body := range ismMapOf(x) {
				b := cloneMap(ismMapOf(body))
				b["index"] = name
				acts = append(acts, map[string]any{kind: b})
			}
		}
		if err := a.applyAliasActions(ctx, acts); err != nil {
			return ismFail("attempt_alias", fmt.Sprintf("Failed to update alias [index=%s]: %v", name, err))
		}
		return ismActionResult{step: "attempt_alias", status: "completed", message: fmt.Sprintf("Successfully updated alias [index=%s]", name)}
	case "rollover":
		return a.ismRollover(ctx, cfg, meta, md, now)
	}
	r := ismFail("attempt_"+typ, fmt.Sprintf("brief: the [%s] action is not supported by Brief [index=%s]", typ, name))
	r.terminal = true
	return r
}

// ismRollover is the rollover action: of the data stream whose write
// index this is, or of the index's rollover_alias.
func (a *esAPI) ismRollover(ctx context.Context, cfg map[string]any, meta *IndexMeta, md map[string]any, now int64) ismActionResult {
	const step = "attempt_rollover"
	name := meta.Name
	if md["rolled_over"] == true {
		return ismActionResult{step: step, status: "completed", message: fmt.Sprintf("Index has already been rolled over [index=%s]", name)}
	}
	st, err := a.state(ctx)
	if err != nil {
		return ismFail(step, err.Error())
	}
	def := st.defs[name]
	ds := ""
	if def != nil && def.DataStream != "" {
		ds = def.DataStream
		if d := st.streams[ds]; d == nil || d.Indices[len(d.Indices)-1] != name {
			return ismFail(step, fmt.Sprintf("Index is not the write index of data stream %s [index=%s]", ds, name))
		}
	}
	alias := ""
	if ds == "" {
		if def != nil {
			alias = def.Settings["index.plugins.index_state_management.rollover_alias"]
			if alias == "" {
				alias = def.Settings["index.opendistro.index_state_management.rollover_alias"]
			}
		}
		if alias == "" {
			return ismFail(step, fmt.Sprintf("Missing rollover_alias index setting [index=%s]", name))
		}
		props := st.aliases[alias][name]
		if props == nil {
			return ismFail(step, fmt.Sprintf("Missing alias or not the write index when rollover [index=%s]", name))
		}
		if len(st.aliases[alias]) > 1 && props["is_write_index"] != true {
			return ismFail(step, fmt.Sprintf("Missing alias or not the write index when rollover [index=%s]", name))
		}
	}
	// conditions: any one met rolls over; none given rolls over now
	conds := map[string]any{}
	met := true
	if len(cfg) > 0 {
		given := false
		met = false
		if v, ok := cfg["min_index_age"]; ok {
			given = true
			d, _ := parseESDuration(scalarString(v))
			age := now - meta.Created.UnixMilli()
			ok := age >= d.Milliseconds()
			met = met || ok
			conds["min_index_age"] = ismObj{{"condition", scalarString(v)}, {"current", fmt.Sprintf("%dms", age)}}
		}
		if v, ok := cfg["min_doc_count"]; ok {
			given = true
			want, _ := strconv.ParseInt(scalarString(v), 10, 64)
			n, _ := a.ismDocCount(ctx, name)
			met = met || int64(n) >= want
			conds["min_doc_count"] = ismObj{{"condition", json.Number(scalarString(v))}, {"current", n}}
		}
		for _, k := range []string{"min_size", "min_primary_shard_size"} {
			if v, ok := cfg[k]; ok {
				given = true
				met = met || ismParseBytes(scalarString(v)) <= 0
				conds[k] = ismObj{{"condition", scalarString(v)}, {"current", "0b"}}
			}
		}
		if !given {
			met = true
		}
	}
	if !met {
		return ismActionResult{step: step, status: "condition_not_met", message: fmt.Sprintf("Pending rollover of index [index=%s]", name),
			info: map[string]any{"conditions": conds}}
	}
	var newIndex string
	if ds != "" {
		rec := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/"+ds+"/_rollover", nil)
		q := &esReq{a: a, w: rec, r: r, ctx: ctx, method: http.MethodPost, params: r.URL.Query(), vars: map[string]string{"index": ds}, start: time.Now(), os: true}
		if err := a.rollover(q); err != nil {
			return ismFail(step, fmt.Sprintf("Failed to rollover index [index=%s]: %v", name, err))
		}
		var out map[string]any
		json.Unmarshal(rec.Body.Bytes(), &out)
		newIndex = scalarString(out["new_index"])
	} else {
		newIndex = ismNextName(name)
		if newIndex == "" {
			return ismFail(step, fmt.Sprintf("Index name does not match rollover pattern ^.*-\\d+$ [index=%s]", name))
		}
		nd := &esIndexDef{Mappings: map[string]any{}, Settings: map[string]string{}}
		if tpl, _, err := a.matchTemplate(ctx, newIndex); err == nil && tpl != nil {
			if m, ok := tpl["mappings"].(map[string]any); ok {
				nd.Mappings = m
			}
			if s, ok := tpl["settings"].(map[string]any); ok {
				nd.Settings = flattenSettings(s)
			}
		}
		if err := a.createIndex(ctx, newIndex, nd, nil); err != nil {
			return ismFail(step, fmt.Sprintf("Failed to rollover index [index=%s]: %v", name, err))
		}
		props := st.aliases[alias][name]
		var acts []any
		if props["is_write_index"] == true {
			old := cloneMap(props)
			old["is_write_index"] = false
			old["index"], old["alias"] = name, alias
			acts = append(acts, map[string]any{"add": old},
				map[string]any{"add": map[string]any{"index": newIndex, "alias": alias, "is_write_index": true}})
		} else {
			acts = append(acts, map[string]any{"remove": map[string]any{"index": name, "alias": alias}},
				map[string]any{"add": map[string]any{"index": newIndex, "alias": alias}})
		}
		if err := a.applyAliasActions(ctx, acts); err != nil {
			return ismFail(step, fmt.Sprintf("Failed to rollover index [index=%s]: %v", name, err))
		}
	}
	res := ismActionResult{step: step, status: "completed", message: fmt.Sprintf("Successfully rolled over index [index=%s]", name),
		meta: map[string]any{"rolled_over": true, "rolled_over_index_name": newIndex, "rolled_over_time": now}}
	if len(conds) > 0 {
		res.info = map[string]any{"conditions": conds}
	}
	return res
}

var ismRolloverRe = regexp.MustCompile(`^(.*-)(\d+)$`)

// ismNextName is the rollover successor of name: its numeric suffix plus
// one, zero padded to six digits as ES does.
func ismNextName(name string) string {
	m := ismRolloverRe.FindStringSubmatch(name)
	if m == nil {
		return ""
	}
	n, err := strconv.Atoi(m[2])
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%s%06d", m[1], n+1)
}

// ---------------- explain ----------------

func (a *esAPI) ismExplain(q *esReq) error {
	if err := a.ismAutoManage(q.ctx); err != nil {
		return err
	}
	showPolicy := q.boolParam("show_policy", false)
	validate := q.boolParam("validate_action", false)
	docs, err := a.ismDocs(q.ctx)
	if err != nil {
		return err
	}
	managed := map[string]map[string]any{} // index name -> managed_index
	metas := map[string]map[string]any{}   // uuid -> metadata
	for _, d := range docs {
		var m map[string]any
		if decodeJSONNumber(d.Source, &m) != nil {
			continue
		}
		if mi, ok := m["managed_index"].(map[string]any); ok {
			managed[scalarString(mi["index"])] = mi
		}
		if md, ok := m["managed_index_metadata"].(map[string]any); ok {
			metas[scalarString(md["index_uuid"])] = md
		}
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	entry := func(name string) ismObj {
		mi := managed[name]
		if mi == nil || st.indices[name] == nil || st.indices[name].UUID != scalarString(mi["index_uuid"]) {
			return ismObj{{"index.plugins.index_state_management.policy_id", nil},
				{"index.opendistro.index_state_management.policy_id", nil}, {"enabled", nil}}
		}
		pid := mi["policy_id"]
		o := ismObj{{"index.plugins.index_state_management.policy_id", pid},
			{"index.opendistro.index_state_management.policy_id", pid}}
		md := metas[scalarString(mi["index_uuid"])]
		if md == nil {
			o = append(o, ismKV{"index", name}, ismKV{"index_uuid", mi["index_uuid"]}, ismKV{"policy_id", pid})
		} else {
			o = append(o, ismExplainMeta(md)...)
		}
		o = append(o, ismKV{"enabled", mi["enabled"]})
		if showPolicy {
			if p, ok := mi["policy"].(map[string]any); ok {
				o = append(o, ismKV{"policy", ismRenderPolicy(p)})
			}
		}
		if validate {
			o = append(o, ismKV{"validate", ismObj{{"validation_message", "Starting Validation"}, {"validation_status", "passed"}}})
		}
		return o
	}
	out := ismObj{}
	total := 0
	if target := q.vars["target"]; target != "" {
		names, err := st.resolve(target, resolveOpts{open: true, hidden: true, allowNoIndices: true, ignoreUnavailable: true})
		if err != nil {
			return err
		}
		if len(names) == 0 {
			return esErr(400, "action_request_validation_exception", "Validation Failed: 1: no documents to get;")
		}
		for _, n := range names {
			e := entry(n)
			if e[0].v != nil {
				total++
			}
			out = append(out, ismKV{n, e})
		}
	} else {
		from, size, err := ismPage(q)
		if err != nil {
			return err
		}
		var names []string
		for n, mi := range managed {
			if st.indices[n] == nil || st.indices[n].UUID != scalarString(mi["index_uuid"]) {
				continue
			}
			if ismQueryMatch(q, n) {
				names = append(names, n)
			}
		}
		desc := strings.EqualFold(q.param("sortOrder"), "desc")
		key := func(n string) string { return n }
		if q.param("sortField") == "managed_index.policy_id" {
			key = func(n string) string { return scalarString(managed[n]["policy_id"]) + "\x00" + n }
		}
		sort.Slice(names, func(i, j int) bool { return (key(names[i]) < key(names[j])) != desc })
		total = len(names)
		for _, n := range ismSlice(names, from, size) {
			out = append(out, ismKV{n, entry(n)})
		}
	}
	out = append(out, ismKV{"total_managed_indices", total})
	return q.ok(out)
}

// ismExplainMeta is a metadata document in explain's field order.
func ismExplainMeta(md map[string]any) ismObj {
	m := cloneMap(md)
	delete(m, "rolled_over_time") // Brief's own bookkeeping
	if s, ok := m["state"].(map[string]any); ok {
		m["state"] = ismOrder(s, "name", "start_time")
	}
	if a, ok := m["action"].(map[string]any); ok {
		m["action"] = ismOrder(a, "name", "start_time", "index", "failed", "consumed_retries", "last_retry_time")
	}
	if s, ok := m["step"].(map[string]any); ok {
		m["step"] = ismOrder(s, "name", "start_time", "step_status")
	}
	if r, ok := m["retry_info"].(map[string]any); ok {
		m["retry_info"] = ismOrder(r, "failed", "consumed_retries")
	}
	if i, ok := m["info"].(map[string]any); ok {
		m["info"] = ismOrder(i, "message")
	}
	return ismOrder(m, "index", "index_uuid", "policy_id", "policy_seq_no", "policy_primary_term", "rolled_over",
		"rolled_over_index_name", "index_creation_date", "transition_to", "state", "action", "step", "retry_info", "info", "policy_completed")
}

// ---------------- cron ----------------

// ismCron is a 5-field cron expression: minute hour day-of-month month
// day-of-week.
type ismCron struct{ f [5]map[int]bool }

func ismParseCron(expr string) (*ismCron, error) {
	parts := strings.Fields(expr)
	if len(parts) != 5 {
		return nil, fmt.Errorf("Cron expression contains %d parts but we expect one of [5]", len(parts))
	}
	lim := [5][2]int{{0, 59}, {0, 23}, {1, 31}, {1, 12}, {0, 7}}
	c := &ismCron{}
	for i, p := range parts {
		set := map[int]bool{}
		for _, item := range strings.Split(p, ",") {
			step := 1
			if j := strings.Index(item, "/"); j >= 0 {
				s, err := strconv.Atoi(item[j+1:])
				if err != nil || s <= 0 {
					return nil, fmt.Errorf("Invalid cron expression [%s]", expr)
				}
				step, item = s, item[:j]
			}
			lo, hi := lim[i][0], lim[i][1]
			if item != "*" && item != "?" {
				if j := strings.Index(item, "-"); j >= 0 {
					a, e1 := strconv.Atoi(item[:j])
					b, e2 := strconv.Atoi(item[j+1:])
					if e1 != nil || e2 != nil {
						return nil, fmt.Errorf("Invalid cron expression [%s]", expr)
					}
					lo, hi = a, b
				} else {
					a, err := strconv.Atoi(item)
					if err != nil {
						return nil, fmt.Errorf("Invalid cron expression [%s]", expr)
					}
					lo = a
					if !strings.Contains(p, "/") {
						hi = a
					}
				}
			}
			if lo < lim[i][0] || hi > lim[i][1] || lo > hi {
				return nil, fmt.Errorf("Invalid cron expression [%s]", expr)
			}
			for v := lo; v <= hi; v += step {
				if i == 4 && v == 7 {
					v = 0
					set[v] = true
					break
				}
				set[v] = true
			}
		}
		c.f[i] = set
	}
	return c, nil
}

// next is the first fire time strictly after t, within a year.
func (c *ismCron) next(t time.Time) (time.Time, bool) {
	t = t.Truncate(time.Minute).Add(time.Minute)
	for i := 0; i < 366*24*60; i++ {
		if c.f[3][int(t.Month())] && c.f[2][t.Day()] && c.f[4][int(t.Weekday())] && c.f[1][t.Hour()] && c.f[0][t.Minute()] {
			return t, true
		}
		t = t.Add(time.Minute)
	}
	return time.Time{}, false
}
