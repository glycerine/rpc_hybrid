package brief

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// OpenSearch's asynchronous-search plugin (opensearch-asynchronous-search,
// OPENSEARCH_DASH_SPEC §6), pinned against OpenSearch 3.10.1:
//
//	POST   [/{index}]/_plugins/_asynchronous_search   submit
//	GET    /_plugins/_asynchronous_search/{id}         get (keep_alive extends)
//	DELETE /_plugins/_asynchronous_search/{id}         delete (cancels a running one)
//	GET    /_plugins/_asynchronous_search/stats        per-node counters
//
// and the same under the legacy /_opendistro prefix. It runs Brief's own
// search (runSearch) in the background, as the ES dialect's _async_search
// does; only the API differs.
//
// States as 3.10.1 reports them: RUNNING while the search runs; CLOSED for
// a search that finished and is not kept (or failed: failures are never
// stored, even with keep_on_completion); PERSISTING for a kept search
// seen at its completion; STORE_RESIDENT for a kept result read back from
// the response index.
//
// Storage: a kept result is a document of the hidden index
// .opendistro-asynchronous-search-response (the plugin's index and field
// names: start_time_millis, expiration_time_millis, response, error,
// user), so every coordinator serves it. Brief also writes a document for
// a search still running when submit returns, marked by "brief_running"
// with its coordinator: another coordinator answers GET (RUNNING, with
// the shard count) and DELETE from it, and keep_alive extends it there.
// The coordinator replaces it with the result (compare-and-set, so a
// DELETE or keep_alive from elsewhere is not lost) or deletes it. A
// running search whose coordinator is gone is reported as not found.
//
// Expiry, as 3.10.1: a running search past its expiration is gone (and
// cancelled); a stored result stays readable until the periodic cleanup
// (every osAsyncReapEvery) deletes the expired documents.

const (
	osAsyncIndex       = ".opendistro-asynchronous-search-response"
	osAsyncDefaultWait = time.Second
	osAsyncDefaultKeep = 24 * time.Hour
	osAsyncMinKeep     = time.Minute
	osAsyncMaxKeep     = 5 * 24 * time.Hour
	osAsyncMaxWait     = time.Minute
)

// osAsyncReapEvery is how often a coordinator deletes expired stored
// results (the plugin's persisted-response cleanup interval).
var osAsyncReapEvery = 30 * time.Minute

var osAsyncHook atomic.Pointer[func(context.Context)]

// osAsyncSetHook installs a function every async search calls before it
// runs (tests: to hold searches in RUNNING); nil removes it.
func osAsyncSetHook(f func(context.Context)) {
	if f == nil {
		osAsyncHook.Store(nil)
		return
	}
	osAsyncHook.Store(&f)
}

// the submit parameters the plugin consumes (RestSubmitAsynchronousSearchAction
// and RestSearchAction.parseSearchRequest)
var osAsyncSubmitParams = []string{"index", "wait_for_completion_timeout", "keep_on_completion", "keep_alive",
	"batched_reduce_size", "max_concurrent_shard_requests", "pre_filter_shard_size", "ccs_minimize_roundtrips",
	"allow_partial_search_results", "request_cache", "search_type", "typed_keys", "rest_total_hits_as_int",
	"q", "from", "size", "sort", "_source", "_source_includes", "_source_excludes", "stored_fields",
	"docvalue_fields", "explain", "version", "seq_no_primary_term", "track_scores", "track_total_hits",
	"terminate_after", "stats", "timeout", "routing", "preference", "scroll", "suggest_field", "ignore_throttled",
	"search_pipeline", "verbose_pipeline", "phase_took", "cancel_after_time_interval", "include_named_queries_score",
	"ignore_unavailable", "allow_no_indices", "expand_wildcards"}

// parameters Brief's search knows that the plugin does not consume: the
// route lets them through so the handler can refuse them with OpenSearch's
// "did you mean" hint
const osAsyncSubmitRefused = "suggest_text suggest_mode suggest_size analyzer lenient df default_operator analyze_wildcard return_intermediate_results force_synthetic_source cluster_manager_timeout"

func init() {
	osRegisterPlugin(osPlugin{Component: "opensearch-asynchronous-search", Description: "Provides support for asynchronous search"})
	esRouteHooks = append(esRouteHooks, func(a *esAPI) {
		s := newOSAsyncSvc(a)
		osAsyncSvcs.Store(a, s)
		submit := strings.Join(osAsyncSubmitParams, " ") + " " + osAsyncSubmitRefused
		for _, base := range []string{"/_plugins/_asynchronous_search", "/_opendistro/_asynchronous_search"} {
			a.route("POST", base, submit, s.submit)
			a.route("POST", "/{index}"+base, submit, s.submit)
			a.route("GET", base+"/stats", "nodeId nodes", s.stats)
			a.route("POST,PUT,DELETE,PATCH", base+"/stats", "", osMethodNotAllowed("GET"))
			a.route("GET", base+"/{id}", "keep_alive wait_for_completion_timeout", s.get)
			a.route("DELETE", base+"/{id}", "", s.delete)
			a.route("POST,PUT,PATCH", base+"/{id}", "", osMethodNotAllowed("DELETE", "GET"))
		}
	})
}

var osAsyncSvcs sync.Map // *esAPI -> *osAsyncSvc

func osAsyncSvcOf(a *esAPI) *osAsyncSvc {
	v, _ := osAsyncSvcs.Load(a)
	s, _ := v.(*osAsyncSvc)
	return s
}

// osAsyncSvc is one coordinator's asynchronous-search service.
type osAsyncSvc struct {
	a *esAPI

	mu       sync.Mutex
	running  map[string]*osAsyncCtx // searches running on this coordinator
	lastReap time.Time

	taskSeq atomic.Int64
	ctxSeq  atomic.Int64

	// the plugin's counters
	submitted, initialized, runningCur, persisted, failed, completed, rejected, persistFailed, cancelled atomic.Int64
}

func newOSAsyncSvc(a *esAPI) *osAsyncSvc {
	return &osAsyncSvc{a: a, running: map[string]*osAsyncCtx{}, lastReap: time.Now()}
}

// osAsyncCtx is a search started on this coordinator.
type osAsyncCtx struct {
	id     string
	start  time.Time
	keep   bool // keep_on_completion
	cancel context.CancelFunc
	done   chan struct{} // closed when complete has finished (result stored or dropped)

	mu          sync.Mutex
	expiry      time.Time
	shards      int  // the shard count of the partial response; -1 until known
	placeholder bool // a brief_running document is in the index
	deleted     bool // deleted or expired: nothing is to be stored
	res         []byte
	err         error
	stored      bool
}

// ---------------- ids ----------------

// osAsyncNewID is the plugin's id: URL-safe base64 (padded) of the node
// id, the task id, the context id and the context's number, each written
// as a stream string (vint length, then the bytes).
func (s *osAsyncSvc) newID() string {
	var rb [15]byte
	_, _ = rand.Read(rb[:])
	var b []byte
	for _, p := range []string{esNodeID(s.a.n.ID()), strconv.FormatInt(s.taskSeq.Add(1), 10),
		base64.RawURLEncoding.EncodeToString(rb[:]), strconv.FormatInt(s.ctxSeq.Add(1), 10)} {
		n := uint64(len(p))
		for n >= 0x80 {
			b = append(b, byte(n)|0x80)
			n >>= 7
		}
		b = append(b, byte(n))
		b = append(b, p...)
	}
	return base64.URLEncoding.EncodeToString(b)
}

// ---------------- parameters ----------------

// osTimeValue parses a time value as OpenSearch's TimeValue does, with its
// messages.
func osTimeValue(name, s string) (time.Duration, error) {
	unitMissing := esErr(400, "illegal_argument_exception", "failed to parse setting [%s] with value [%s] as a time value: unit is missing or unrecognized", name, s)
	v := strings.ToLower(strings.TrimSpace(s))
	switch v {
	case "-1":
		return -time.Millisecond, nil
	case "0":
		return 0, nil
	}
	units := []struct {
		suf string
		d   time.Duration
	}{{"nanos", time.Nanosecond}, {"micros", time.Microsecond}, {"ms", time.Millisecond}, {"s", time.Second},
		{"m", time.Minute}, {"h", time.Hour}, {"d", 24 * time.Hour}}
	for _, u := range units {
		if !strings.HasSuffix(v, u.suf) {
			continue
		}
		num := strings.TrimSpace(strings.TrimSuffix(v, u.suf))
		n, err := strconv.ParseInt(num, 10, 64)
		if err != nil {
			if _, ferr := strconv.ParseFloat(num, 64); ferr == nil {
				return 0, esErr(400, "illegal_argument_exception", "failed to parse [%s], fractional time values are not supported", s)
			}
			e := esErr(400, "illegal_argument_exception", "failed to parse [%s]", s)
			e.Cause = esErr(400, "number_format_exception", "For input string: \"%s\"", num)
			return 0, e
		}
		return time.Duration(n) * u.d, nil
	}
	return 0, unitMissing
}

// osTimeString renders a duration as TimeValue.toString does.
func osTimeString(d time.Duration) string {
	if d < 0 {
		return strconv.FormatInt(int64(d/time.Millisecond), 10)
	}
	if d == 0 {
		return "0s"
	}
	units := []struct {
		d   time.Duration
		suf string
	}{{24 * time.Hour, "d"}, {time.Hour, "h"}, {time.Minute, "m"}, {time.Second, "s"}, {time.Millisecond, "ms"},
		{time.Microsecond, "micros"}, {1, "nanos"}}
	for _, u := range units {
		if d >= u.d {
			v := float64(d) / float64(u.d)
			s := strconv.FormatFloat(math.Round(v*10)/10, 'f', 1, 64)
			return strings.TrimSuffix(s, ".0") + u.suf
		}
	}
	return "0s"
}

// osParamCheck refuses the parameters a handler does not consume, with
// RestController's "did you mean" hint (Lucene's Levenshtein similarity
// above 0.5).
func osParamCheck(q *esReq, consumed ...string) error {
	ok := map[string]bool{"pretty": true, "human": true, "error_trace": true, "filter_path": true}
	for _, c := range consumed {
		ok[c] = true
	}
	for _, name := range sortedKeysS(q.params) {
		if ok[name] {
			continue
		}
		type cand struct {
			d float64
			s string
		}
		var cs []cand
		for _, c := range consumed {
			if d := osLevenshteinSim(name, c); d > 0.5 {
				cs = append(cs, cand{d, c})
			}
		}
		sort.Slice(cs, func(i, j int) bool {
			if cs[i].d != cs[j].d {
				return cs[i].d > cs[j].d
			}
			return cs[i].s < cs[j].s
		})
		hint := ""
		switch len(cs) {
		case 0:
		case 1:
			hint = " -> did you mean [" + cs[0].s + "]?"
		default:
			var names []string
			for _, c := range cs {
				names = append(names, c.s)
			}
			hint = " -> did you mean any of [" + strings.Join(names, ", ") + "]?"
		}
		return esErr(400, "illegal_argument_exception", "request [%s] contains unrecognized parameter: [%s]%s", q.r.URL.Path, name, hint)
	}
	return nil
}

func osLevenshteinSim(a, b string) float64 {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	cur := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			c := 1
			if ra[i-1] == rb[j-1] {
				c = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+c)
		}
		prev, cur = cur, prev
	}
	m := max(len(ra), len(rb))
	if m == 0 {
		return 1
	}
	return 1 - float64(prev[len(rb)])/float64(m)
}

// osBoolParam is RestRequest.paramAsBoolean: empty is the default.
func osBoolParam(q *esReq, name string, def bool) (bool, error) {
	v := q.param(name)
	switch v {
	case "":
		return def, nil
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	return false, esErr(400, "illegal_argument_exception", "Failed to parse value [%s] as only [true] or [false] are allowed.", v)
}

func osAsyncKeepTooLarge(d time.Duration) error {
	return esErr(400, "illegal_argument_exception", "Keep alive for asynchronous search (%d) is too large. It must be less than (%s).This limit can be set by changing the [plugins.asynchronous_search.max_keep_alive] cluster level setting.",
		d.Milliseconds(), osTimeString(osAsyncMaxKeep))
}

func osAsyncNotFound(id string) error {
	return esErr(404, "resource_not_found_exception", "Either the resource [%s] does not exist or you do not have access", id)
}

// osMethodNotAllowed answers a method a path does not take, listing the
// allowed ones in OpenSearch's order for that path (osUnrouted's fixed
// order differs from the plugins' routes).
func osMethodNotAllowed(allowed ...string) func(q *esReq) error {
	return func(q *esReq) error {
		return &esError{Status: 405, Type: "method_not_allowed", Plain: true, Allow: strings.Join(allowed, ","),
			Reason: fmt.Sprintf("Incorrect HTTP method for uri [%s] and method [%s], allowed: [%s]",
				q.r.URL.RequestURI(), q.r.Method, strings.Join(allowed, ", "))}
	}
}

// ---------------- submit ----------------

func (s *osAsyncSvc) submit(q *esReq) error {
	if err := osParamCheck(q, osAsyncSubmitParams...); err != nil {
		return err
	}
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	if err := osRejectRuntime(q.body, body); err != nil {
		return err
	}
	r, err := parseSearchReq(q, body)
	// a script that does not compile fails the search (in the body), as
	// OpenSearch compiles scripts on the shards
	var preErr error
	var ee *esError
	if errors.As(err, &ee) && ee.Type == "script_exception" {
		preErr, err, r = err, nil, &esSearchReq{}
	}
	if err != nil {
		return err
	}
	r.phaseTook = q.param("phase_took") == "true"
	// the plugin parses the query on the REST layer: a malformed one is
	// the request's error, not the search's
	for _, x := range []any{r.query, r.postFilter} {
		if x == nil {
			continue
		}
		if _, err := compileQuery(x); err != nil {
			var ee *esError
			if errors.As(err, &ee) && (ee.Type == "parsing_exception" || ee.Type == "x_content_parse_exception") {
				return err
			}
		}
	}
	wait, keep := osAsyncDefaultWait, osAsyncDefaultKeep
	if _, ok := q.params["wait_for_completion_timeout"]; ok {
		if wait, err = osTimeValue("wait_for_completion_timeout", q.param("wait_for_completion_timeout")); err != nil {
			return err
		}
	}
	if _, ok := q.params["keep_alive"]; ok {
		if keep, err = osTimeValue("keep_alive", q.param("keep_alive")); err != nil {
			return err
		}
	}
	keepOn, err := osBoolParam(q, "keep_on_completion", false)
	if err != nil {
		return err
	}
	var bad []string
	if _, ok := q.params["scroll"]; ok {
		bad = append(bad, "scrolls are not supported")
	}
	if keep < osAsyncMinKeep {
		bad = append(bad, "[keep_alive] must be greater than 1 minute, got: "+osTimeString(keep))
	}
	if wait < 0 {
		bad = append(bad, "[wait_for_completion_timeout] must be greater than 0 milliseconds, got: "+osTimeString(wait))
	}
	if len(bad) > 0 {
		var sb strings.Builder
		sb.WriteString("Validation Failed: ")
		for i, m := range bad {
			fmt.Fprintf(&sb, "%d: %s;", i+1, m)
		}
		return esErr(400, "action_request_validation_exception", "%s", sb.String())
	}
	if keep > osAsyncMaxKeep {
		return osAsyncKeepTooLarge(keep)
	}
	if wait > osAsyncMaxWait {
		return esErr(400, "illegal_argument_exception", "Wait for completion timeout for asynchronous search (%d) is too large. It must be less than (%s).This limit can be set by changing the [plugins.asynchronous_search.max_wait_for_completion_timeout] cluster level setting.",
			wait.Milliseconds(), osTimeString(osAsyncMaxWait))
	}
	s.maybeReap()

	expr := q.vars["index"]
	if expr == "" {
		expr = q.param("index")
	}
	o := q.resolveOpts(false, true)
	now := time.Now()
	sctx, cancel := context.WithTimeout(context.Background(), osAsyncMaxKeep)
	c := &osAsyncCtx{id: s.newID(), start: now, keep: keepOn, cancel: cancel, done: make(chan struct{}),
		expiry: now.Add(keep), shards: -1}
	s.submitted.Add(1)
	s.initialized.Add(1)
	s.runningCur.Add(1)
	s.mu.Lock()
	s.running[c.id] = c
	s.mu.Unlock()
	if preErr != nil {
		cancel()
		s.complete(c, nil, preErr)
	} else {
		go s.run(c, sctx, expr, o, r)
	}

	if wait > 0 {
		t := time.NewTimer(wait)
		select {
		case <-c.done:
		case <-t.C:
		case <-q.ctx.Done():
		}
		t.Stop()
	}
	c.mu.Lock()
	if !isClosed(c.done) && !c.deleted {
		if c.shards < 0 {
			c.shards = s.shardCount(q.ctx, expr, o, r)
		}
		// so other coordinators find it while it runs
		if err := s.writeRunning(q.ctx, c); err == nil {
			c.placeholder = true
		}
	}
	c.mu.Unlock()
	return q.ok(s.renderLocal(c, wait > 0))
}

func (s *osAsyncSvc) shardCount(ctx context.Context, expr string, o resolveOpts, r *esSearchReq) int {
	st, err := s.a.state(ctx)
	if err != nil {
		return 0
	}
	ts, _, err := s.a.targetsFor(ctx, st, expr, o, r)
	if err != nil {
		return 0
	}
	return len(ts)
}

func (s *osAsyncSvc) run(c *osAsyncCtx, ctx context.Context, expr string, o resolveOpts, r *esSearchReq) {
	defer c.cancel()
	if h := osAsyncHook.Load(); h != nil {
		(*h)(ctx)
	}
	var res map[string]any
	err := ctx.Err()
	if err == nil {
		res, err = s.a.runSearch(ctx, expr, o, r)
	}
	var raw []byte
	if err == nil {
		raw, err = json.Marshal(osOrdered{m: res, order: osSearchKeyOrder})
	}
	s.complete(c, raw, err)
}

// complete records a search's outcome: a kept success is stored, the
// running document (if any) is replaced or removed, and the search leaves
// the coordinator's table.
func (s *osAsyncSvc) complete(c *osAsyncCtx, raw []byte, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.res, c.err = raw, err
	s.runningCur.Add(-1)
	switch {
	case c.deleted: // counted as cancelled, neither failed nor completed (3.10.1)
	case err != nil:
		s.failed.Add(1)
	default:
		s.completed.Add(1)
	}
	switch {
	case c.deleted:
	case err == nil && c.keep:
		if s.persist(ctx, c) == nil {
			c.stored = true
			s.persisted.Add(1)
		} else if !c.deleted {
			s.persistFailed.Add(1)
		}
	case c.placeholder:
		_ = s.deleteDoc(ctx, c.id, nil)
	}
	s.mu.Lock()
	delete(s.running, c.id)
	s.mu.Unlock()
	close(c.done)
}

// ---------------- get ----------------

func (s *osAsyncSvc) get(q *esReq) error {
	if err := osParamCheck(q, "keep_alive", "wait_for_completion_timeout"); err != nil {
		return err
	}
	var ka, wait time.Duration
	var err error
	if _, ok := q.params["keep_alive"]; ok {
		if ka, err = osTimeValue("keep_alive", q.param("keep_alive")); err != nil {
			return err
		}
		if ka > osAsyncMaxKeep {
			return osAsyncKeepTooLarge(ka)
		}
	}
	if _, ok := q.params["wait_for_completion_timeout"]; ok {
		if wait, err = osTimeValue("wait_for_completion_timeout", q.param("wait_for_completion_timeout")); err != nil {
			return err
		}
	}
	s.maybeReap()
	id := q.vars["id"]
	if c := s.local(id); c != nil {
		c.mu.Lock()
		if !isClosed(c.done) && time.Now().After(c.expiry) {
			c.mu.Unlock()
			s.drop(q.ctx, c)
			return osAsyncNotFound(id)
		}
		if _, ok := q.params["keep_alive"]; ok {
			c.expiry = time.Now().Add(ka)
			if c.placeholder {
				_, _ = s.setExpiry(q.ctx, id, c.expiry)
			}
		}
		c.mu.Unlock()
		if wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-c.done:
			case <-t.C:
			case <-q.ctx.Done():
			}
			t.Stop()
		}
		c.mu.Lock()
		gone := c.deleted
		c.mu.Unlock()
		if gone {
			return osAsyncNotFound(id)
		}
		return q.ok(s.renderLocal(c, true))
	}
	return s.getStored(q, id, ka, wait)
}

// getStored answers from the response index: a stored result, or a
// search running on another coordinator.
func (s *osAsyncSvc) getStored(q *esReq, id string, ka, wait time.Duration) error {
	d, m, err := s.getDoc(q.ctx, id)
	if err != nil {
		return err
	}
	if m == nil {
		return osAsyncNotFound(id)
	}
	if run, ok := m["brief_running"].(map[string]any); ok {
		if !s.ownerAlive(q.ctx, run) || time.Now().UnixMilli() > osAsyncMillis(m["expiration_time_millis"]) {
			_ = s.deleteDoc(q.ctx, id, d)
			return osAsyncNotFound(id)
		}
		if _, ok := q.params["keep_alive"]; ok {
			if m, err = s.setExpiry(q.ctx, id, time.Now().Add(ka)); err != nil {
				return err
			}
			if m == nil {
				return osAsyncNotFound(id)
			}
		}
		if wait > 0 { // its coordinator stores or removes it
			deadline := time.Now().Add(wait)
			for time.Now().Before(deadline) && q.ctx.Err() == nil {
				time.Sleep(25 * time.Millisecond)
				_, m2, err := s.getDoc(q.ctx, id)
				if err != nil {
					return err
				}
				if m2 == nil {
					return osAsyncNotFound(id)
				}
				m = m2
				if _, still := m["brief_running"]; !still {
					break
				}
			}
		}
		if run, ok := m["brief_running"].(map[string]any); ok {
			start := osAsyncMillis(m["start_time_millis"])
			shards := int(osAsyncMillis(run["shards"]))
			return q.ok(osObj{{"id", id}, {"state", "RUNNING"}, {"start_time_in_millis", start},
				{"expiration_time_in_millis", osAsyncMillis(m["expiration_time_millis"])},
				{"response", osAsyncPartial(time.Now().UnixMilli()-start, shards)}})
		}
	} else if _, ok := q.params["keep_alive"]; ok {
		if m, err = s.setExpiry(q.ctx, id, time.Now().Add(ka)); err != nil {
			return err
		}
		if m == nil {
			return osAsyncNotFound(id)
		}
	}
	return q.ok(osAsyncStoredOut(id, m))
}

func osAsyncStoredOut(id string, m map[string]any) osObj {
	out := osObj{{"id", id}, {"state", "STORE_RESIDENT"}, {"start_time_in_millis", osAsyncMillis(m["start_time_millis"])},
		{"expiration_time_in_millis", osAsyncMillis(m["expiration_time_millis"])}}
	if s, ok := m["response"].(string); ok {
		if raw, err := base64.RawURLEncoding.DecodeString(s); err == nil {
			out = append(out, osKV{"response", json.RawMessage(raw)})
		}
	}
	return out
}

func osAsyncMillis(v any) int64 {
	switch x := v.(type) {
	case json.Number:
		n, _ := x.Int64()
		return n
	case float64:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	}
	return 0
}

// ownerAlive: the coordinator that runs the search is another live node.
func (s *osAsyncSvc) ownerAlive(ctx context.Context, run map[string]any) bool {
	owner, _ := run["node"].(string)
	if owner == esNodeID(s.a.n.ID()) {
		return false // ours, and not in our table: lost in a restart
	}
	for _, ni := range s.a.liveNodes(ctx) {
		if esNodeID(ni.ID) == owner {
			return true
		}
	}
	return false
}

// renderLocal is the response for a search of this coordinator; partial
// says whether a running search shows its partial response (not when
// submit did not wait at all).
func (s *osAsyncSvc) renderLocal(c *osAsyncCtx, partial bool) osObj {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := osObj{{"id", c.id}, {"state", ""}, {"start_time_in_millis", c.start.UnixMilli()},
		{"expiration_time_in_millis", c.expiry.UnixMilli()}}
	switch {
	case !isClosed(c.done):
		out[1].V = "RUNNING"
		if partial {
			out = append(out, osKV{"response", osAsyncPartial(time.Since(c.start).Milliseconds(), max(c.shards, 0))})
		}
	case c.err != nil:
		out[1].V = "CLOSED"
		out = append(out, osKV{"error", osError(toESError(c.err)).object()})
	default:
		out[1].V = "CLOSED"
		if c.keep && c.stored {
			out[1].V = "PERSISTING"
		}
		out = append(out, osKV{"response", json.RawMessage(c.res)})
	}
	return out
}

// osAsyncPartial is the response of a search still running: its shards
// known, none done, no total yet.
func osAsyncPartial(took int64, shards int) osObj {
	return osObj{{"took", took}, {"timed_out", false}, {"num_reduce_phases", 0},
		{"_shards", osObj{{"total", shards}, {"successful", 0}, {"skipped", 0}, {"failed", 0}}},
		{"hits", osObj{{"max_score", nil}, {"hits", []any{}}}}}
}

func (s *osAsyncSvc) local(id string) *osAsyncCtx {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running[id]
}

// drop cancels a running search of this coordinator (deleted or
// expired); it reports whether the search was still running.
func (s *osAsyncSvc) drop(ctx context.Context, c *osAsyncCtx) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.deleted || isClosed(c.done) {
		return false
	}
	c.deleted = true
	c.cancel()
	if c.placeholder {
		_ = s.deleteDoc(ctx, c.id, nil)
		c.placeholder = false
	}
	s.mu.Lock()
	delete(s.running, c.id)
	s.mu.Unlock()
	return true
}

// ---------------- delete ----------------

func (s *osAsyncSvc) delete(q *esReq) error {
	if err := osParamCheck(q); err != nil {
		return err
	}
	s.maybeReap()
	id := q.vars["id"]
	if c := s.local(id); c != nil {
		c.mu.Lock()
		expired := time.Now().After(c.expiry)
		c.mu.Unlock()
		if s.drop(q.ctx, c) {
			if expired {
				return osAsyncNotFound(id)
			}
			s.cancelled.Add(1)
			return q.ack()
		}
	}
	d, m, err := s.getDoc(q.ctx, id)
	if err != nil {
		return err
	}
	if m == nil {
		return osAsyncNotFound(id)
	}
	if err := s.deleteDoc(q.ctx, id, d); err != nil {
		var ee *esError
		if errors.As(err, &ee) && (ee.Status == 404 || ee.Status == 409) {
			return osAsyncNotFound(id)
		}
		return err
	}
	return q.ack()
}

// ---------------- stats ----------------

func (s *osAsyncSvc) stats(q *esReq) error {
	if err := osParamCheck(q, "nodeId", "timeout"); err != nil {
		return err
	}
	s.maybeReap()
	live := s.a.liveNodes(q.ctx)
	sel := live
	if f := q.param("nodeId"); f != "" {
		sel = nil
		for _, ni := range live {
			for _, p := range strings.Split(f, ",") {
				p = strings.TrimSpace(p)
				if p == "_all" || p == "*" || (p == "_local" && ni.ID == s.a.n.ID()) || p == esNodeID(ni.ID) || p == string(ni.ID) ||
					(strings.Contains(p, "*") && (esGlob(p, string(ni.ID)) || esGlob(p, esNodeID(ni.ID)))) {
					sel = append(sel, ni)
					break
				}
			}
		}
	}
	nodes := osObj{}
	for _, ni := range sel {
		var c [9]int64
		if ni.ID == s.a.n.ID() {
			c = [9]int64{s.submitted.Load(), s.initialized.Load(), s.runningCur.Load(), s.persisted.Load(), s.failed.Load(),
				s.completed.Load(), s.rejected.Load(), s.persistFailed.Load(), s.cancelled.Load()}
		}
		nodes = append(nodes, osKV{esNodeID(ni.ID), osObj{{"asynchronous_search_stats", osObj{
			{"submitted", c[0]}, {"initialized", c[1]}, {"running_current", c[2]}, {"persisted", c[3]},
			{"search_failed", c[4]}, {"search_completed", c[5]}, {"rejected", c[6]}, {"persist_failed", c[7]},
			{"cancelled", c[8]}}}}})
	}
	return q.ok(osObj{{"_nodes", osObj{{"total", len(sel)}, {"successful", len(sel)}, {"failed", 0}}},
		{"cluster_name", s.a.cfg.ClusterName}, {"nodes", nodes}})
}

// ---------------- the response index ----------------

func (s *osAsyncSvc) ensureIndex(ctx context.Context) error {
	if s.a.n.curView().catalog[osAsyncIndex] != nil {
		return nil
	}
	bin := map[string]any{"type": "binary"}
	date := map[string]any{"type": "date", "format": "epoch_millis"}
	def := &esIndexDef{
		Settings: map[string]string{"index.hidden": "true", "index.number_of_shards": "4", "index.number_of_replicas": "1"},
		Mappings: map[string]any{"dynamic": "false", "properties": map[string]any{
			"error": bin, "expiration_time_millis": date, "response": bin, "start_time_millis": date}},
	}
	err := s.a.createIndex(ctx, osAsyncIndex, def, nil)
	var ee *esError
	if errors.As(err, &ee) && ee.Type == "resource_already_exists_exception" {
		return nil
	}
	return err
}

// getDoc reads a document of the response index: nil when it (or the
// index) is missing.
func (s *osAsyncSvc) getDoc(ctx context.Context, id string) (*DocRec, map[string]any, error) {
	if s.a.n.curView().catalog[osAsyncIndex] == nil {
		return nil, nil, nil
	}
	d, err := s.a.n.Get(ctx, osAsyncIndex, id)
	if errors.Is(err, ErrNotFound) {
		return nil, nil, nil
	}
	if err != nil || d == nil {
		return nil, nil, err
	}
	var m map[string]any
	if err := decodeJSONNumber(d.Source, &m); err != nil {
		return nil, nil, err
	}
	return d, m, nil
}

// putDoc writes a document; with cur, only over that version of it.
func (s *osAsyncSvc) putDoc(ctx context.Context, id string, src map[string]any, cur *DocRec) error {
	if err := s.ensureIndex(ctx); err != nil {
		return err
	}
	src, _ = normalizeJSON(src).(map[string]any)
	it := &esWriteItem{op: OpIndex, target: osAsyncIndex, id: id, source: src}
	if cur != nil {
		it.ifSeq, it.ifTerm = &cur.Seq, &cur.Term
	}
	if err := s.a.writeItems(ctx, []*esWriteItem{it}); err != nil {
		return err
	}
	if it.err != nil {
		return it.err
	}
	return nil
}

func (s *osAsyncSvc) deleteDoc(ctx context.Context, id string, cur *DocRec) error {
	if s.a.n.curView().catalog[osAsyncIndex] == nil {
		return esErr(404, "not_found", "%s", id)
	}
	it := &esWriteItem{op: OpDelete, target: osAsyncIndex, id: id}
	if cur != nil {
		it.ifSeq, it.ifTerm = &cur.Seq, &cur.Term
	}
	if err := s.a.writeItems(ctx, []*esWriteItem{it}); err != nil {
		return err
	}
	if it.err != nil {
		return it.err
	}
	if it.res.Result == "not_found" {
		return esErr(404, "not_found", "%s", id)
	}
	return nil
}

func osAsyncDoc(c *osAsyncCtx, expiry int64) map[string]any {
	return map[string]any{"start_time_millis": c.start.UnixMilli(), "expiration_time_millis": expiry,
		"response": nil, "error": nil, "user": nil}
}

// writeRunning writes the document of a search still running (c.mu held).
func (s *osAsyncSvc) writeRunning(ctx context.Context, c *osAsyncCtx) error {
	doc := osAsyncDoc(c, c.expiry.UnixMilli())
	doc["brief_running"] = map[string]any{"node": esNodeID(s.a.n.ID()), "shards": c.shards}
	return s.putDoc(ctx, c.id, doc, nil)
}

// persist stores a kept result (c.mu held). Over a running document it
// keeps that document's expiration, which a keep_alive on another
// coordinator may have moved, and stores nothing if it was deleted.
func (s *osAsyncSvc) persist(ctx context.Context, c *osAsyncCtx) error {
	for try := 0; ; try++ {
		expiry := c.expiry.UnixMilli()
		var cur *DocRec
		if c.placeholder {
			d, m, err := s.getDoc(ctx, c.id)
			if err != nil {
				return err
			}
			if m == nil {
				c.deleted = true
				return errors.New("deleted")
			}
			cur = d
			expiry = max(expiry, osAsyncMillis(m["expiration_time_millis"]))
		}
		doc := osAsyncDoc(c, expiry)
		doc["response"] = base64.RawURLEncoding.EncodeToString(c.res)
		err := s.putDoc(ctx, c.id, doc, cur)
		var ee *esError
		if errors.As(err, &ee) && ee.Status == 409 && try < 5 {
			continue
		}
		if err == nil {
			c.expiry = time.UnixMilli(expiry)
		}
		return err
	}
}

// setExpiry moves a stored or running document's expiration, returning
// the new document (nil if it is gone).
func (s *osAsyncSvc) setExpiry(ctx context.Context, id string, t time.Time) (map[string]any, error) {
	for try := 0; ; try++ {
		d, m, err := s.getDoc(ctx, id)
		if err != nil || m == nil {
			return nil, err
		}
		m["expiration_time_millis"] = t.UnixMilli()
		err = s.putDoc(ctx, id, m, d)
		var ee *esError
		if errors.As(err, &ee) && ee.Status == 409 && try < 5 {
			continue
		}
		if err != nil {
			return nil, err
		}
		return m, nil
	}
}

// maybeReap starts the periodic cleanup when it is due.
func (s *osAsyncSvc) maybeReap() {
	s.mu.Lock()
	due := time.Since(s.lastReap) >= osAsyncReapEvery
	if due {
		s.lastReap = time.Now()
	}
	s.mu.Unlock()
	if due {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			_ = s.reap(ctx)
		}()
	}
}

// reap deletes the expired documents of the response index, and cancels
// this coordinator's expired running searches.
func (s *osAsyncSvc) reap(ctx context.Context) error {
	now := time.Now()
	s.mu.Lock() // s.mu is taken after c.mu elsewhere: not both here
	var all []*osAsyncCtx
	for _, c := range s.running {
		all = append(all, c)
	}
	s.mu.Unlock()
	for _, c := range all {
		c.mu.Lock()
		expired := now.After(c.expiry)
		c.mu.Unlock()
		if expired {
			s.drop(ctx, c)
		}
	}
	st, err := s.a.state(ctx)
	if err != nil {
		return err
	}
	if st.indices[osAsyncIndex] == nil {
		return nil
	}
	hits, err := s.a.scanAll(ctx, st, []string{osAsyncIndex}, map[string]any{"query": map[string]any{
		"range": map[string]any{"expiration_time_millis": map[string]any{"lt": now.UnixMilli()}}}})
	if err != nil {
		return err
	}
	for _, h := range hits {
		d := h.Doc
		if err := s.deleteDoc(ctx, d.ID, &d); err != nil {
			var ee *esError
			if errors.As(err, &ee) && (ee.Status == 404 || ee.Status == 409) {
				continue
			}
			return err
		}
	}
	return nil
}

