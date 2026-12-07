package brief

import (
	"net"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The _cat tables OpenSearch 3.10.1 has beyond those OSD calls
// (OPENSEARCH_DASH_SPEC §7): count, segments, pit_segments,
// segment_replication, allocation, thread_pool, fielddata,
// pending_tasks, repositories, tasks and nodeattrs. Columns, aliases,
// help and defaults are OpenSearch's (os_cat_more_cols.go, generated
// from test_vectors/os_list_cat/). Values are Brief's where it has the
// state; where it has no equivalent the value is what an idle
// OpenSearch shows, or the table is empty:
//
//   - segments: Brief keeps no Lucene segments. A started shard copy
//     holding documents is shown as one segment "_0", generation 0,
//     committed, searchable, compound, size 0b; an empty copy has none,
//     as in OpenSearch. pit_segments shows the same for a live PIT's
//     shards (as of now, not of the PIT's opening).
//   - segment_replication: Brief replicates documents, like an
//     OpenSearch index with index.replication.type DOCUMENT: always
//     empty.
//   - allocation: shard copies per node are real; disk.indices is 0b and
//     the disk.* figures are null (Brief does not measure them).
//   - thread_pool: Brief runs goroutines, not pools. OpenSearch's core
//     pools are listed per node with their types and default sizes for
//     this machine's CPUs, all counters 0.
//   - fielddata: Brief has no fielddata cache: always empty.
//   - pending_tasks: metadata changes by CAS, with no queue: always empty.
//   - tasks: the request's own list task and its node-level child, as
//     OpenSearch shows them, plus Brief's running background tasks.
//   - nodeattrs: each node's failure domain, as attribute "domain".

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) {
		const cat = "format h s v help local cluster_manager_timeout"
		a.route("GET", "/_cat/count", cat+" q", a.catCount)
		a.route("GET", "/_cat/count/{index}", cat+" q", a.catCount)
		a.route("GET", "/_cat/segments", cat+" bytes", a.catSegments)
		a.route("GET", "/_cat/segments/{index}", cat+" bytes", a.catSegments)
		a.route("GET", "/_cat/pit_segments", cat+" bytes", a.catPitSegments)
		a.route("GET", "/_cat/pit_segments/_all", cat+" bytes", a.catPitSegments)
		const segrep = cat + " bytes time detailed shards active_only " + resolveParams
		a.route("GET", "/_cat/segment_replication", segrep, a.catSegRep)
		a.route("GET", "/_cat/segment_replication/{index}", segrep, a.catSegRep)
		a.route("GET", "/_cat/allocation", cat+" bytes", a.catAllocation)
		a.route("GET", "/_cat/allocation/{nodes}", cat+" bytes", a.catAllocation)
		a.route("GET", "/_cat/thread_pool", cat+" size", a.catThreadPool)
		a.route("GET", "/_cat/thread_pool/{pools}", cat+" size", a.catThreadPool)
		a.route("GET", "/_cat/fielddata", cat+" bytes fields", a.catFielddata)
		a.route("GET", "/_cat/fielddata/{fields}", cat+" bytes fields", a.catFielddata)
		a.route("GET", "/_cat/pending_tasks", cat+" time", a.catPendingTasks)
		a.route("GET", "/_cat/repositories", cat, a.catRepositories)
		a.route("GET", "/_cat/tasks", cat+" time actions detailed nodes parent_task_id", a.catTasks)
		a.route("GET", "/_cat/nodeattrs", cat, a.catNodeattrs)
	})
}

// osCatRun renders t, or its help.
func (q *esReq) osCatRun(t *osCatTable, fill func() error) error {
	if _, ok := q.params["help"]; ok {
		return q.osCatHelp(t)
	}
	if err := fill(); err != nil {
		return err
	}
	return q.osCat(t)
}

func osEpochCells(now time.Time) (string, string) {
	return strconv.FormatInt(now.Unix(), 10), now.UTC().Format("15:04:05")
}

func (a *esAPI) catCount(q *esReq) error {
	t := &osCatTable{cols: osCountCols}
	return q.osCatRun(t, func() error {
		body, err := q.bodyMap()
		if err != nil {
			return err
		}
		for k := range body {
			if k != "query" {
				return esErr(400, "parsing_exception", "request does not support [%s]", k)
			}
		}
		r, err := parseSearchReq(q, map[string]any{"query": body["query"], "size": 0, "track_total_hits": true})
		if err != nil {
			return err
		}
		r.size, r.from = 0, 0
		res, err := a.runSearch(q.ctx, q.vars["index"], q.resolveOpts(false, true), r)
		if err != nil {
			return err
		}
		total := res["hits"].(map[string]any)["total"].(map[string]any)["value"]
		ep, ts := osEpochCells(time.Now())
		t.rows = append(t.rows, []any{ep, ts, total})
		return nil
	})
}

// osSegmentRow is a copy's one segment (see the file comment).
func (q *esReq) osSegmentRow(sv *osShardView, index string, shard int, c osCopy) []any {
	pr := "r"
	if c.primary {
		pr = "p"
	}
	ip, id, _ := sv.nodeCells(c.node)
	return []any{index, shard, pr, ip, id, "_0", 0, int(c.docs()), 0, q.osCatBytes(0), 0, "true", "true", osLuceneVersion, "true"}
}

// osLuceneVersion is the Lucene version Brief's OpenSearch identity names.
const osLuceneVersion = "10.6.0"

func (a *esAPI) catSegments(q *esReq) error {
	t := &osCatTable{cols: osSegmentsCols}
	return q.osCatRun(t, func() error {
		st, err := a.state(q.ctx)
		if err != nil {
			return err
		}
		all, err := a.osIndexOrder(q, st, false)
		if err != nil {
			return err
		}
		sort.Slice(all, func(i, j int) bool { return all[i].name < all[j].name })
		sv := a.osShardView(q.ctx)
		for _, x := range all {
			for s := 0; s < x.m.Shards; s++ {
				for _, c := range sv.copies(x.name, x.m, s) {
					if c.docs() > 0 {
						t.rows = append(t.rows, q.osSegmentRow(sv, x.name, s, c))
					}
				}
			}
		}
		return nil
	})
}

// catPitSegments: the segments of the body's PITs (pit_id, a string or
// an array), or of every live PIT for /_all [os: RestPitSegmentsAction].
func (a *esAPI) catPitSegments(q *esReq) error {
	t := &osCatTable{cols: osSegmentsCols}
	return q.osCatRun(t, func() error {
		live := map[string]bool{}
		var ids []string
		for _, e := range a.pits.live() {
			live[e.id] = true
			ids = append(ids, e.id)
		}
		if !strings.HasSuffix(q.r.URL.Path, "/_all") {
			var err error
			if ids, err = osPitIDsOf(q.body); err != nil {
				return err
			}
			if len(ids) == 0 {
				return esErr(400, "action_request_validation_exception", "Validation Failed: 1: no pit ids specified;")
			}
		}
		var toks []*pitToken
		for _, id := range ids {
			tok, err := decodePit(id)
			if err != nil {
				return err
			}
			if live[id] {
				toks = append(toks, tok)
			}
		}
		if len(toks) == 0 {
			return nil
		}
		st, err := a.state(q.ctx)
		if err != nil {
			return err
		}
		sv := a.osShardView(q.ctx)
		for _, tok := range toks {
			for _, s := range tok.Shards {
				m := st.indices[s.Index]
				if m == nil {
					continue
				}
				for _, c := range sv.copies(s.Index, m, s.Shard) {
					if c.node == s.Node && c.docs() > 0 {
						row := q.osSegmentRow(sv, s.Index, s.Shard, c)
						row[2] = "p" // the PIT's shard snapshot is the primary's
						t.rows = append(t.rows, row)
					}
				}
			}
		}
		return nil
	})
}

// osSegRepDetailed are the columns detailed=true adds [cap].
var osSegRepDetailed = []string{"stage", "time", "files_fetched", "files_percent", "bytes_fetched", "bytes_percent",
	"start_time", "stop_time", "files", "files_total", "bytes", "bytes_total", "replicating_stage_time_taken",
	"get_checkpoint_info_stage_time_taken", "file_diff_stage_time_taken", "get_files_stage_time_taken",
	"finalize_replication_stage_time_taken"}

func (a *esAPI) catSegRep(q *esReq) error {
	t := &osCatTable{cols: osSegRepCols}
	if _, ok := q.params["help"]; !ok && q.boolParam("detailed", false) {
		t.cols = append([]osCatCol(nil), osSegRepCols...)
		for _, c := range osSegRepDetailed {
			t.cols = append(t.cols, osCatCol{name: c})
		}
	}
	return q.osCatRun(t, func() error {
		st, err := a.state(q.ctx)
		if err != nil {
			return err
		}
		_, err = st.resolve(q.vars["index"], q.resolveOpts(false, true))
		return err
	})
}

// osNodeCells are a live node's host ip and transport port.
func osNodeCells(ni NodeInfo) (ip, port string) {
	ip, _ = osHostAddr(ni.HTTP)
	if _, p, err := net.SplitHostPort(ni.Addr); err == nil {
		port = p
	}
	return
}

// osNodeMatch reports whether node matches a comma-separated list of
// names, ids or globs (_all, _local and empty match every/this node).
func (a *esAPI) osNodeMatch(list string, ni NodeInfo) bool {
	if list == "" {
		return true
	}
	for _, p := range strings.Split(list, ",") {
		switch {
		case p == "_all", p == "*":
			return true
		case p == "_local":
			if ni.ID == a.n.ID() {
				return true
			}
		case esGlob(p, ni.ID), p == esNodeID(ni.ID):
			return true
		}
	}
	return false
}

func (a *esAPI) catAllocation(q *esReq) error {
	t := &osCatTable{cols: osAllocationCols}
	return q.osCatRun(t, func() error {
		sv := a.osShardView(q.ctx)
		v := sv.v
		count := map[string]int{}
		unassigned := 0
		for name, m := range v.catalog {
			if m.State == IndexDeleting {
				continue
			}
			for s := 0; s < m.Shards; s++ {
				for _, c := range sv.copies(name, m, s) {
					if c.node == "" {
						unassigned++
					} else {
						count[c.node]++
					}
				}
			}
		}
		nodes := a.liveNodes(q.ctx)
		sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
		for _, ni := range nodes {
			if !a.osNodeMatch(q.vars["nodes"], ni) {
				continue
			}
			ip, _ := osNodeCells(ni)
			t.rows = append(t.rows, []any{count[ni.ID], q.osCatBytes(0), nil, nil, nil, nil, ip, ip, ni.ID})
		}
		if unassigned > 0 {
			t.rows = append(t.rows, []any{unassigned, nil, nil, nil, nil, nil, nil, nil, "UNASSIGNED"})
		}
		return nil
	})
}

// osPool is an OpenSearch core thread pool and its default sizing for
// p processors [os: ThreadPool.java].
type osPool struct {
	name, typ string
	queue     int
	core, max int    // scaling
	size      int    // fixed, resizable
	keepAlive string // scaling
}

func osPools(p int) []osPool {
	half := (p + 1) / 2
	return []osPool{
		{name: "analyze", typ: "fixed", queue: 16, size: 1},
		{name: "fetch_shard_started", typ: "scaling", queue: -1, core: 1, max: 2 * p, keepAlive: "5m"},
		{name: "fetch_shard_store", typ: "scaling", queue: -1, core: 1, max: 2 * p, keepAlive: "5m"},
		{name: "flush", typ: "scaling", queue: -1, core: 1, max: min(5, half), keepAlive: "5m"},
		{name: "force_merge", typ: "fixed", queue: -1, size: max(1, p/8)},
		{name: "generic", typ: "scaling", queue: -1, core: 4, max: max(128, 4*p), keepAlive: "30s"},
		{name: "get", typ: "fixed", queue: 1000, size: p},
		{name: "index_searcher", typ: "resizable", queue: 1000, size: 2 * p},
		{name: "listener", typ: "fixed", queue: -1, size: min(10, half)},
		{name: "management", typ: "scaling", queue: -1, core: 1, max: 5, keepAlive: "5m"},
		{name: "refresh", typ: "scaling", queue: -1, core: 1, max: min(10, half), keepAlive: "5m"},
		{name: "search", typ: "resizable", queue: 1000, size: p*3/2 + 1},
		{name: "search_throttled", typ: "resizable", queue: 100, size: 1},
		{name: "snapshot", typ: "scaling", queue: -1, core: 1, max: min(5, half), keepAlive: "5m"},
		{name: "snapshot_deletion", typ: "scaling", queue: -1, core: 1, max: 4 * p, keepAlive: "5m"},
		{name: "system_read", typ: "fixed", queue: 2000, size: min(5, half)},
		{name: "system_write", typ: "fixed", queue: 1000, size: min(5, half)},
		{name: "translog_recovery", typ: "fixed", queue: -1, size: p},
		{name: "translog_sync", typ: "fixed", queue: 10000, size: 4 * p},
		{name: "warmer", typ: "scaling", queue: -1, core: 1, max: min(5, half), keepAlive: "5m"},
		{name: "write", typ: "fixed", queue: 10000, size: p},
	}
}

func (a *esAPI) catThreadPool(q *esReq) error {
	t := &osCatTable{cols: osThreadPoolCols}
	return q.osCatRun(t, func() error {
		pats := []string{"*"}
		if p := q.vars["pools"]; p != "" {
			pats = strings.Split(p, ",")
		}
		nodes := a.liveNodes(q.ctx)
		sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
		for _, ni := range nodes {
			ip, port := osNodeCells(ni)
			for _, p := range osPools(runtime.NumCPU()) {
				hit := false
				for _, pat := range pats {
					hit = hit || esGlob(pat, p.name)
				}
				if !hit {
					continue
				}
				var core, mx, size, ka any
				wait := "-1"
				switch p.typ {
				case "scaling":
					core, mx, ka = p.core, p.max, p.keepAlive
				case "resizable":
					size, wait = p.size, q.osCatTime(0)
				default:
					size = p.size
				}
				t.rows = append(t.rows, []any{ni.ID, esNodeID(ni.ID), esNodeID(ni.ID + "/ephemeral"), "1", ip, ip, port,
					p.name, p.typ, 0, 0, 0, p.queue, 0, 0, 0, wait, core, mx, size, ka, nil})
			}
		}
		return nil
	})
}

func (a *esAPI) catFielddata(q *esReq) error {
	return q.osCatRun(&osCatTable{cols: osFielddataCols}, func() error { return nil })
}

func (a *esAPI) catPendingTasks(q *esReq) error {
	return q.osCatRun(&osCatTable{cols: osPendingTasksCols}, func() error { return nil })
}

func (a *esAPI) catRepositories(q *esReq) error {
	t := &osCatTable{cols: osRepositoriesCols}
	return q.osCatRun(t, func() error {
		all, err := a.esList(q.ctx, snapRepoPrefix)
		if err != nil {
			return err
		}
		for _, name := range sortedKeysS(all) {
			var r snapRepo
			if decodeJSONNumber(all[name], &r) == nil {
				t.rows = append(t.rows, []any{name, r.Type})
			}
		}
		return nil
	})
}

// osTaskRow is one task of _cat/tasks.
type osTaskRow struct {
	id     int64
	action string
	parent string
	typ    string
	start  time.Time
}

func (a *esAPI) catTasks(q *esReq) error {
	t := &osCatTable{cols: osTasksCols}
	detailed := q.boolParam("detailed", false)
	if _, ok := q.params["help"]; !ok && detailed {
		t.cols = append(append([]osCatCol(nil), osTasksCols...), osCatCol{name: "description", aliases: []string{"desc"}})
	}
	return q.osCatRun(t, func() error {
		parent := q.param("parent_task_id")
		if parent != "" && !strings.Contains(parent, ":") {
			return esErr(400, "illegal_argument_exception", "malformed task id %s", parent)
		}
		me := esNodeID(a.n.ID())
		now := time.Now()
		var rows []osTaskRow
		a.tasks.mu.Lock()
		for id, tk := range a.tasks.m {
			select {
			case <-tk.done:
				continue
			default:
			}
			_, num, _ := strings.Cut(id, ":")
			n, _ := strconv.ParseInt(num, 10, 64)
			rows = append(rows, osTaskRow{n, tk.action, "-", "transport", tk.start})
		}
		// the request itself: the list task and its node-level child
		a.tasks.next++
		self := a.tasks.next
		a.tasks.next++
		a.tasks.mu.Unlock()
		rows = append(rows, osTaskRow{self, "cluster:monitor/tasks/lists", "-", "transport", q.start},
			osTaskRow{self + 1, "cluster:monitor/tasks/lists[n]", me + ":" + strconv.FormatInt(self, 10), "direct", q.start})
		sort.Slice(rows, func(i, j int) bool { return rows[i].id < rows[j].id })

		ni := a.n.cfg.Info
		if !a.osNodeMatch(q.param("nodes"), ni) {
			return nil
		}
		ip, port := osNodeCells(ni)
		opaque := q.r.Header.Get("X-Opaque-Id")
		if opaque == "" {
			opaque = "-"
		}
		for _, r := range rows {
			if acts := q.param("actions"); acts != "" {
				hit := false
				for _, p := range strings.Split(acts, ",") {
					hit = hit || esGlob(p, r.action)
				}
				if !hit {
					continue
				}
			}
			if parent != "" && r.parent != parent {
				continue
			}
			run := now.Sub(r.start)
			ep := strconv.FormatInt(r.start.UnixMilli(), 10)
			row := []any{strconv.FormatInt(r.id, 10), r.action, me + ":" + strconv.FormatInt(r.id, 10), r.parent, r.typ,
				ep, r.start.UTC().Format("15:04:05"), strconv.FormatInt(run.Nanoseconds(), 10), q.osCatTime(run),
				me[:4], ip, port, ni.ID, OSVersion, opaque}
			if detailed {
				row = append(row, "")
			}
			t.rows = append(t.rows, row)
		}
		return nil
	})
}

func (a *esAPI) catNodeattrs(q *esReq) error {
	t := &osCatTable{cols: osNodeattrsCols}
	return q.osCatRun(t, func() error {
		nodes := a.liveNodes(q.ctx)
		sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
		for _, ni := range nodes {
			ip, port := osNodeCells(ni)
			t.rows = append(t.rows, []any{ni.ID, esNodeID(ni.ID)[:4], "1", ip, ip, port, "domain", ni.Domain})
		}
		return nil
	})
}
