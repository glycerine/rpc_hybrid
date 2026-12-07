package brief

// The snapshot REST API in OpenSearch's shapes (DETAILED_DESIGN §21.1).

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

func init() { esRouteHooks = append(esRouteHooks, snapshotRoutes) }

func snapshotRoutes(a *esAPI) {
	a.route("PUT,POST", "/_snapshot/{repo}", "verify", a.putRepo)
	a.route("GET", "/_snapshot", "local", a.getRepos)
	a.route("GET", "/_snapshot/{repo}", "local", a.getRepos)
	a.route("DELETE", "/_snapshot/{repo}", "", a.deleteRepo)
	a.route("POST", "/_snapshot/{repo}/_verify", "", a.verifyRepo)
	a.route("PUT,POST", "/_snapshot/{repo}/{snap}", "wait_for_completion", a.createSnapshot)
	a.route("GET", "/_snapshot/{repo}/{snap}", "ignore_unavailable verbose", a.getSnapshots)
	a.route("DELETE", "/_snapshot/{repo}/{snap}", "", a.deleteSnapshot)
	a.route("GET", "/_snapshot/_status", "", a.snapshotStatus)
	a.route("GET", "/_snapshot/{repo}/_status", "", a.snapshotStatus)
	a.route("GET", "/_snapshot/{repo}/{snap}/_status", "ignore_unavailable", a.snapshotStatus)
	a.route("POST", "/_snapshot/{repo}/{snap}/_restore", "wait_for_completion", a.restoreSnapshot)
	a.route("GET", "/_cat/snapshots", "format h s v ignore_unavailable repository", a.catSnapshots)
	a.route("GET", "/_cat/snapshots/{repo}", "format h s v ignore_unavailable", a.catSnapshots)
}

// ---------------- repositories ----------------

func (a *esAPI) putRepo(q *esReq) error {
	name := q.vars["repo"]
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	typ, _ := body["type"].(string)
	if typ == "" {
		return esErr(400, "action_request_validation_exception", "Validation Failed: 1: type is missing;")
	}
	if typ != "fs" {
		return esErr(500, "repository_exception", "[%s] repository type [%s] does not exist", name, typ)
	}
	settings := map[string]string{}
	if s, ok := body["settings"].(map[string]any); ok {
		for k, v := range s {
			settings[k] = scalarString(v)
		}
	}
	// "failed to create repository" with the real reason as the cause and root cause
	wrapped := func(reason string) error {
		cause := map[string]any{"type": "repository_exception", "reason": reason}
		return q.json(500, map[string]any{"error": map[string]any{
			"root_cause": []any{cause}, "type": "repository_exception",
			"reason": "[" + name + "] failed to create repository", "caused_by": cause}, "status": 500})
	}
	loc := settings["location"]
	if loc == "" {
		return wrapped("[" + name + "] missing location")
	}
	if !filepath.IsAbs(loc) {
		return wrapped("[" + name + "] location [" + loc + "] doesn't match any of the locations specified by path.repo because this setting is empty")
	}
	if q.boolParam("verify", true) {
		if err := verifyLocation(name, loc); err != nil {
			return err
		}
	}
	b, _ := json.Marshal(&snapRepo{Type: typ, Settings: settings})
	if err := a.esUpdate(q.ctx, snapRepoPrefix+name, func([]byte) ([]byte, error) { return b, nil }); err != nil {
		return err
	}
	return q.ack()
}

func (a *esAPI) getRepos(q *esReq) error {
	all, err := a.esList(q.ctx, snapRepoPrefix)
	if err != nil {
		return err
	}
	expr := q.vars["repo"]
	if expr == "" || expr == "_all" {
		expr = "*"
	}
	out := map[string]any{}
	for _, pat := range strings.Split(expr, ",") {
		hit := false
		for name, b := range all {
			if esGlob(pat, name) {
				var r snapRepo
				if json.Unmarshal(b, &r) == nil {
					out[name] = map[string]any{"type": r.Type, "settings": r.Settings}
					hit = true
				}
			}
		}
		if !hit && !strings.Contains(pat, "*") {
			return repoMissing(pat)
		}
	}
	return q.ok(out)
}

func (a *esAPI) deleteRepo(q *esReq) error {
	name := q.vars["repo"]
	if _, err := a.loadRepo(q.ctx, name); err != nil {
		return err
	}
	if r, err := a.loadRunning(q.ctx); err == nil && r != nil && r.Repo == name && a.snapOwnerAlive(r) {
		return esErr(400, "illegal_state_exception", "trying to modify or unregister repository [%s] that is currently used", name)
	}
	if err := a.esUpdate(q.ctx, snapRepoPrefix+name, func([]byte) ([]byte, error) { return nil, nil }); err != nil {
		return err
	}
	return q.ack()
}

func (a *esAPI) verifyRepo(q *esReq) error {
	name := q.vars["repo"]
	repo, err := a.loadRepo(q.ctx, name)
	if err != nil {
		return err
	}
	if err := verifyLocation(name, repo.location()); err != nil {
		return err
	}
	nodes := map[string]any{}
	for _, ni := range a.liveNodes(q.ctx) {
		nodes[esNodeID(ni.ID)] = map[string]any{"name": ni.ID}
	}
	return q.ok(map[string]any{"nodes": nodes})
}

// ---------------- snapshots ----------------

func (a *esAPI) createSnapshot(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	r := &snapCreateReq{repo: q.vars["repo"], name: q.vars["snap"], includeGlobalState: true}
	for k, v := range body {
		switch k {
		case "indices":
			r.indices = listOrString(v)
		case "ignore_unavailable":
			if r.ignoreUnavailable, err = snapBool(k, v); err != nil {
				return err
			}
		case "include_global_state":
			if r.includeGlobalState, err = snapBool(k, v); err != nil {
				return err
			}
		case "partial":
			if r.partial, err = snapBool(k, v); err != nil {
				return err
			}
		case "metadata", "feature_states", "expand_wildcards":
		default:
			return esErr(400, "illegal_argument_exception", "Unknown key for a VALUE_STRING in [%s].", k)
		}
	}
	si, repo, err := a.startSnapshot(q.ctx, r)
	if err != nil {
		return err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.runSnapshot(context.Background(), r.repo, repo, si)
	}()
	if !q.boolParam("wait_for_completion", false) {
		return q.ok(map[string]any{"accepted": true})
	}
	<-done
	return q.ok(map[string]any{"snapshot": snapInfoJSON(si, true)})
}

func esTime(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z")
}

// snapBool reads a boolean field of a snapshot or restore body as
// OpenSearch's parser does: true, false or their strings.
func snapBool(k string, v any) (bool, error) {
	switch v {
	case true, "true":
		return true, nil
	case false, "false":
		return false, nil
	}
	e := esErr(400, "illegal_argument_exception", "Could not convert [%s] to boolean", k)
	e.Cause = esErr(400, "illegal_argument_exception", "Failed to parse value [%s] as only [true] or [false] are allowed.", scalarString(v))
	return false, e
}

// snapInfoJSON is SnapshotInfo.toXContent; verbose=false is its short
// form (name, uuid, indices, data streams, state).
func snapInfoJSON(si *snapInfo, verbose bool) map[string]any {
	indices := si.Indices
	if indices == nil {
		indices = []string{}
	}
	if !verbose {
		return map[string]any{"snapshot": si.Name, "uuid": si.UUID, "indices": indices, "data_streams": []any{}, "state": si.State}
	}
	o := map[string]any{"snapshot": si.Name, "uuid": si.UUID, "version_id": 137317927, "version": "3.10.1",
		"remote_store_index_shallow_copy": false, "indices": indices, "data_streams": []any{},
		"include_global_state": si.IncludeGlobalState, "state": si.State}
	if si.Reason != "" {
		o["reason"] = si.Reason
	}
	o["start_time"], o["start_time_in_millis"] = esTime(si.Start), si.Start
	if si.End != 0 || verbose {
		o["end_time"], o["end_time_in_millis"] = esTime(si.End), si.End
		o["duration_in_millis"] = max(0, si.End-si.Start)
	}
	f := []any{}
	for _, x := range si.Failures {
		m := map[string]any{"index": x.Index, "index_uuid": x.IndexUUID, "shard_id": x.ShardID, "reason": x.Reason, "status": x.Status}
		if x.NodeID != "" {
			m["node_id"] = esNodeID(x.NodeID)
		}
		f = append(f, m)
	}
	o["failures"] = f
	o["shards"] = map[string]any{"total": si.Total, "failed": si.Failed, "successful": si.Successful}
	return o
}

// listSnapshots resolves snapshot names or patterns in a repository, the
// running one included.
func (a *esAPI) listSnapshots(ctx context.Context, repoName, expr string, ignoreUnavailable bool) ([]*snapInfo, error) {
	repo, err := a.loadRepo(ctx, repoName)
	if err != nil {
		return nil, err
	}
	all, err := repoSnapshots(repo.location())
	if err != nil {
		return nil, err
	}
	if r, err := a.loadRunning(ctx); err == nil && r != nil && r.Op == "snapshot" && r.Repo == repoName && a.snapOwnerAlive(r) {
		all = append(all, runningInfo(r))
	}
	if expr == "" || expr == "_all" || expr == "*" {
		return all, nil
	}
	var out []*snapInfo
	seen := map[string]bool{}
	for _, pat := range strings.Split(expr, ",") {
		hit := false
		for _, si := range all {
			if pat == "_current" && si.State != "IN_PROGRESS" {
				continue
			}
			if pat == "_current" || esGlob(pat, si.Name) {
				hit = true
				if !seen[si.UUID] {
					seen[si.UUID] = true
					out = append(out, si)
				}
			}
		}
		if !hit && !strings.Contains(pat, "*") && pat != "_current" && !ignoreUnavailable {
			return nil, snapMissing(repoName, pat)
		}
	}
	return out, nil
}

func (a *esAPI) getSnapshots(q *esReq) error {
	list, err := a.listSnapshots(q.ctx, q.vars["repo"], q.vars["snap"], q.boolParam("ignore_unavailable", false))
	if err != nil {
		return err
	}
	verbose := q.boolParam("verbose", true)
	out := []any{}
	for _, si := range list {
		out = append(out, snapInfoJSON(si, verbose))
	}
	return q.ok(map[string]any{"snapshots": out})
}

func (a *esAPI) deleteSnapshot(q *esReq) error {
	if err := a.deleteSnapshots(q.ctx, q.vars["repo"], strings.Split(q.vars["snap"], ",")); err != nil {
		return err
	}
	return q.ack()
}

// snapshotStatus is SnapshotsStatusResponse: the running snapshot (no
// name given) or the named ones.
func (a *esAPI) snapshotStatus(q *esReq) error {
	repoName, expr := q.vars["repo"], q.vars["snap"]
	var list []*snapInfo
	var running *snapRunning
	if r, err := a.loadRunning(q.ctx); err == nil && r != nil && r.Op == "snapshot" && a.snapOwnerAlive(r) {
		running = r
	}
	if expr == "" {
		if repoName != "" {
			if _, err := a.loadRepo(q.ctx, repoName); err != nil {
				return err
			}
		}
		if running != nil && (repoName == "" || running.Repo == repoName) {
			list = append(list, runningInfo(running))
		}
	} else {
		var err error
		if list, err = a.listSnapshots(q.ctx, repoName, expr, q.boolParam("ignore_unavailable", false)); err != nil {
			return err
		}
	}
	var full map[string]*snapInfo
	if repoName != "" {
		if repo, err := a.loadRepo(q.ctx, repoName); err == nil {
			full = map[string]*snapInfo{}
			if all, err := repoSnapshots(repo.location()); err == nil {
				for _, si := range all {
					full[si.UUID] = si
				}
			}
		}
	}
	out := []any{}
	for _, si := range list {
		repo := repoName
		if repo == "" && running != nil {
			repo = running.Repo
		}
		out = append(out, snapStatusJSON(repo, si, full[si.UUID], running))
	}
	return q.ok(map[string]any{"snapshots": out})
}

func fileStats(files, bytes int64) map[string]any {
	return map[string]any{"file_count": files, "size_in_bytes": bytes}
}

func snapStatusJSON(repo string, si, full *snapInfo, running *snapRunning) map[string]any {
	stats := func(nf, nb, tf, tb, start, end int64) map[string]any {
		return map[string]any{"incremental": fileStats(nf, nb), "total": fileStats(tf, tb),
			"start_time_in_millis": start, "time_in_millis": max(0, end-start)}
	}
	indices := map[string]any{}
	var NF, NB, TF, TB int64
	done, failed, started := 0, 0, 0
	if full != nil {
		for name, ix := range full.Index {
			shards := map[string]any{}
			var nf, nb, tf, tb int64
			idone, ifailed := 0, 0
			for _, sh := range ix.Shard {
				stage := "DONE"
				if sh.State != "SUCCESS" {
					stage = "FAILURE"
					ifailed++
				} else {
					idone++
				}
				tf1, tb1 := int64(len(sh.Blobs)), sh.Bytes
				s := map[string]any{"stage": stage, "stats": stats(sh.NewFiles, sh.NewBytes, tf1, tb1, full.Start, full.End)}
				if sh.Node != "" {
					s["node"] = esNodeID(sh.Node)
				}
				if sh.Failure != "" {
					s["reason"] = sh.Failure
				}
				shards[strconv.Itoa(sh.Shard)] = s
				nf, nb, tf, tb = nf+sh.NewFiles, nb+sh.NewBytes, tf+tf1, tb+tb1
			}
			indices[name] = map[string]any{
				"shards_stats": map[string]any{"initializing": 0, "started": 0, "finalizing": 0, "done": idone, "failed": ifailed, "total": len(ix.Shard)},
				"stats":        stats(nf, nb, tf, tb, full.Start, full.End), "shards": shards}
			NF, NB, TF, TB = NF+nf, NB+nb, TF+tf, TB+tb
			done, failed = done+idone, failed+ifailed
		}
	} else if running != nil && running.UUID == si.UUID {
		for _, st := range running.Shards {
			switch st {
			case "SUCCESS":
				done++
			case "FAILED":
				failed++
			default:
				started++
			}
		}
	}
	end := si.End
	if end == 0 {
		end = time.Now().UnixMilli()
	}
	state := si.State
	if state == "IN_PROGRESS" {
		state = "STARTED"
	}
	return map[string]any{"snapshot": si.Name, "repository": repo, "uuid": si.UUID, "state": state,
		"include_global_state": si.IncludeGlobalState,
		"shards_stats": map[string]any{"initializing": 0, "started": started, "finalizing": 0, "done": done, "failed": failed,
			"total": done + failed + started},
		"stats": stats(NF, NB, TF, TB, si.Start, end), "indices": indices}
}

func (a *esAPI) restoreSnapshot(q *esReq) error {
	body, err := q.bodyMap()
	if err != nil {
		return err
	}
	r := &snapRestoreReq{repo: q.vars["repo"], name: q.vars["snap"], includeAliases: true, openStatus: 500}
	if !q.os {
		r.openStatus = 400
	}
	for k, v := range body {
		switch k {
		case "indices":
			r.indices = listOrString(v)
		case "ignore_unavailable":
			if r.ignoreUnavailable, err = snapBool(k, v); err != nil {
				return err
			}
		case "partial":
			if r.partial, err = snapBool(k, v); err != nil {
				return err
			}
		case "include_global_state":
			if r.includeGlobalState, err = snapBool(k, v); err != nil {
				return err
			}
		case "rename_pattern":
			r.renamePattern = scalarString(v)
		case "rename_replacement":
			r.renameReplacement = scalarString(v)
		case "include_aliases":
			if r.includeAliases, err = snapBool(k, v); err != nil {
				return err
			}
		case "index_settings":
			if m, ok := v.(map[string]any); ok {
				r.indexSettings = flattenSettings(m)
			}
		case "ignore_index_settings":
			for _, s := range strings.Split(listOrString(v), ",") {
				if s = strings.TrimSpace(s); s != "" {
					r.ignoreIndexSettings = append(r.ignoreIndexSettings, s)
				}
			}
		case "expand_wildcards", "feature_states", "storage_type", "source_remote_store_repository":
		default:
			return esErr(400, "illegal_argument_exception", "Unknown parameter %s", k)
		}
	}
	repo, si, plan, err := a.planRestore(q.ctx, r)
	if err != nil {
		return err
	}
	// OpenSearch puts the global state in the cluster state update that
	// starts the restore, so it is in place when restore answers
	if r.includeGlobalState {
		if err := a.restoreGlobalState(q.ctx, si); err != nil {
			return err
		}
	}
	if !q.boolParam("wait_for_completion", false) {
		go a.runRestore(context.Background(), r, repo, si, plan)
		return q.ok(map[string]any{"accepted": true})
	}
	info, err := a.runRestore(q.ctx, r, repo, si, plan)
	if err != nil {
		return err
	}
	return q.ok(map[string]any{"snapshot": info})
}

func (a *esAPI) catSnapshots(q *esReq) error {
	repoName := q.vars["repo"]
	if repoName == "" {
		repoName = q.param("repository")
	}
	if repoName == "" {
		return esErr(400, "action_request_validation_exception", "Validation Failed: 1: repository is missing;")
	}
	list, err := a.listSnapshots(q.ctx, repoName, "_all", q.boolParam("ignore_unavailable", false))
	if err != nil {
		return err
	}
	sort.SliceStable(list, func(i, j int) bool { return list[i].Start < list[j].Start })
	var rows []map[string]any
	for _, si := range list {
		end := si.End
		rows = append(rows, map[string]any{"id": si.Name, "status": si.State,
			"start_epoch": si.Start / 1000, "start_time": time.UnixMilli(si.Start).UTC().Format("15:04:05"),
			"end_epoch": end / 1000, "end_time": time.UnixMilli(end).UTC().Format("15:04:05"),
			"duration": (time.Duration(max(0, end-si.Start)) * time.Millisecond).String(), "indices": len(si.Indices),
			"successful_shards": si.Successful, "failed_shards": si.Failed, "total_shards": si.Total})
	}
	return q.cat(rows, []string{"id", "status", "start_epoch", "start_time", "end_epoch", "end_time", "duration",
		"indices", "successful_shards", "failed_shards", "total_shards"})
}
