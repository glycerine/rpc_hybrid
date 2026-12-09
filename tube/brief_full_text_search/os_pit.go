package brief

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"time"
)

// OpenSearch's point-in-time API (OPENSEARCH_DASH_SPEC §4.6), over the
// same PIT machinery as Elasticsearch's _pit (es_search.go): only the
// routes and shapes differ.

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) {
		a.route("POST", "/{index}/_search/point_in_time", "keep_alive allow_partial_pit_creation preference routing "+resolveParams, a.osCreatePit)
		a.route("GET", "/_search/point_in_time/_all", "", a.osListPits)
		a.route("DELETE", "/_search/point_in_time", "", a.osDeletePits)
		a.route("DELETE", "/_search/point_in_time/_all", "", a.osDeletePits)
	})
}

// esPitEntry is a live PIT opened through this coordinator.
type esPitEntry struct {
	id      string
	created time.Time
	keep    time.Duration // the keep-alive given at creation
	expiry  time.Time
}

// esPitTable is the coordinator's registry of the PITs it opened (ES
// _pit and OpenSearch point_in_time alike), for the list-all and
// delete-all routes. The snapshots themselves live on the shard nodes.
type esPitTable struct {
	mu sync.Mutex
	m  map[string]*esPitEntry
}

func newESPitTable() *esPitTable { return &esPitTable{m: map[string]*esPitEntry{}} }

func (t *esPitTable) add(id string, created time.Time, keep time.Duration) *esPitEntry {
	e := &esPitEntry{id: id, created: created, keep: keep, expiry: created.Add(keep)}
	t.mu.Lock()
	t.m[id] = e
	t.mu.Unlock()
	return e
}

// touch extends a PIT's life on use, as the shards do (es_scan.go pitDocs).
func (t *esPitTable) touch(id string) {
	t.mu.Lock()
	if e := t.m[id]; e != nil {
		e.expiry = time.Now().Add(e.keep)
	}
	t.mu.Unlock()
}

func (t *esPitTable) remove(id string) {
	t.mu.Lock()
	delete(t.m, id)
	t.mu.Unlock()
}

// live lists the unexpired PITs, oldest first, dropping expired ones.
func (t *esPitTable) live() []esPitEntry {
	now := time.Now()
	t.mu.Lock()
	var out []esPitEntry
	for id, e := range t.m {
		if now.After(e.expiry) {
			delete(t.m, id)
			continue
		}
		out = append(out, *e)
	}
	t.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if !out[i].created.Equal(out[j].created) {
			return out[i].created.Before(out[j].created)
		}
		return out[i].id < out[j].id
	})
	return out
}

type osPitCreated struct {
	PitID        string         `json:"pit_id"`
	Shards       map[string]any `json:"_shards"`
	CreationTime int64          `json:"creation_time"`
}

func (a *esAPI) osCreatePit(q *esReq) error {
	ka := q.param("keep_alive")
	if ka == "" {
		return esErr(400, "action_request_validation_exception", "Validation Failed: 1: keep alive not specified;")
	}
	ttl, err := parseESDuration(ka)
	if err != nil {
		return esErr(400, "illegal_argument_exception", "failed to parse setting [keep_alive] with value [%s] as a time value: unit is missing or unrecognized", ka)
	}
	e, n, err := a.openPitToken(q, ttl)
	if err != nil {
		return err
	}
	return q.ok(osPitCreated{PitID: e.id, CreationTime: e.created.UnixMilli(),
		Shards: map[string]any{"total": n, "successful": n, "skipped": 0, "failed": 0}})
}

type osPitInfo struct {
	PitID        string `json:"pit_id"`
	CreationTime int64  `json:"creation_time"`
	KeepAlive    int64  `json:"keep_alive"`
}

func (a *esAPI) osListPits(q *esReq) error {
	out := []osPitInfo{}
	for _, e := range a.pits.live() {
		out = append(out, osPitInfo{PitID: e.id, CreationTime: e.created.UnixMilli(), KeepAlive: e.keep.Milliseconds()})
	}
	return q.ok(map[string]any{"pits": out})
}

type osPitDeleted struct {
	Successful bool   `json:"successful"`
	PitID      string `json:"pit_id"`
}

// osDeletePits closes the PITs of the body's pit_id (a string or an
// array), or every PIT for /_all. OpenSearch answers 200 with one entry
// per id, successful even for an id that is already gone.
func (a *esAPI) osDeletePits(q *esReq) error {
	var ids []string
	if strings.HasSuffix(q.r.URL.Path, "/_all") {
		for _, e := range a.pits.live() {
			ids = append(ids, e.id)
		}
	} else {
		var err error
		if ids, err = osPitIDsOf(q.body); err != nil {
			return err
		}
		if len(ids) == 0 {
			return esErr(400, "action_request_validation_exception", "Validation Failed: 1: no pit ids specified;")
		}
	}
	toks := make([]*pitToken, len(ids))
	for i, id := range ids {
		t, err := decodePit(id)
		if err != nil {
			return err
		}
		toks[i] = t
	}
	out := []osPitDeleted{}
	for i, id := range ids {
		_, err := a.closePitToken(q.ctx, toks[i])
		a.pits.remove(id)
		out = append(out, osPitDeleted{Successful: err == nil, PitID: id})
	}
	return q.ok(map[string]any{"pits": out})
}

// osPitIDsOf parses DeletePitRequest's body: {"pit_id": "<id>" | ["<id>",...]}.
func osPitIDsOf(body []byte) ([]string, error) {
	if len(body) == 0 {
		return nil, nil
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, esErr(400, "illegal_argument_exception", "Failed to parse request body")
	}
	var ids []string
	for k, raw := range m {
		var v any
		json.Unmarshal(raw, &v)
		if k != "pit_id" {
			return nil, esErr(400, "illegal_argument_exception", "Unknown parameter [%s] in request body or parameter is of the wrong type[%s] ", k, osTokenName(v))
		}
		switch x := v.(type) {
		case []any:
			for _, e := range x {
				switch e.(type) {
				case map[string]any, []any:
					return nil, esErr(400, "illegal_argument_exception", "pit_id array element should only contain pit_id")
				}
				ids = append(ids, scalarString(e))
			}
		case map[string]any:
			return nil, esErr(400, "illegal_argument_exception", "pit_id element should only contain pit_id")
		default:
			ids = append(ids, scalarString(x))
		}
	}
	return ids, nil
}

// osTokenName is Jackson's name for the token that starts v.
func osTokenName(v any) string {
	switch x := v.(type) {
	case map[string]any:
		return "START_OBJECT"
	case []any:
		return "START_ARRAY"
	case string:
		return "VALUE_STRING"
	case bool:
		if x {
			return "VALUE_TRUE"
		}
		return "VALUE_FALSE"
	case nil:
		return "VALUE_NULL"
	case float64, json.Number:
		return "VALUE_NUMBER"
	}
	return "VALUE_STRING"
}

// openPitToken opens a PIT on every shard of the request's index
// expression and registers it.
func (a *esAPI) openPitToken(q *esReq, ttl time.Duration) (*esPitEntry, int, error) {
	tok, err := a.openPitShards(q.ctx, q.vars["index"], q.resolveOpts(false, true), ttl)
	if err != nil {
		return nil, 0, err
	}
	return a.pits.add(encodePit(tok), time.Now(), ttl), len(tok.Shards), nil
}

// openPitShards opens a PIT on every shard of an index expression,
// unregistered (a scroll's own PIT is not listed among the PITs).
func (a *esAPI) openPitShards(ctx context.Context, expr string, o resolveOpts, ttl time.Duration) (*pitToken, error) {
	st, err := a.state(ctx)
	if err != nil {
		return nil, err
	}
	targets, names, err := a.targetsFor(ctx, st, expr, o, nil)
	if err != nil {
		return nil, err
	}
	tok := &pitToken{Indices: names}
	for _, t := range targets {
		k := ShardKey{t.index, t.shard}
		var resp ESPitResp
		var node string
		err := a.n.withRetry(ctx, func(v *view) error {
			p, err := primaryOf(v, k)
			if err != nil {
				return err
			}
			node = p
			return a.n.call(ctx, p, "espit", &ESPitRPC{Shard: k, Open: true, TTLms: ttl.Milliseconds()}, &resp)
		})
		if err != nil {
			a.closePitToken(ctx, tok)
			return nil, err
		}
		tok.Shards = append(tok.Shards, pitShard{Index: t.index, Shard: t.shard, Node: node, ID: resp.ID})
	}
	return tok, nil
}

// closePitToken closes a PIT's shard snapshots, returning how many were
// still open; err reports a shard node that could not be reached.
func (a *esAPI) closePitToken(ctx context.Context, tok *pitToken) (int, error) {
	freed := 0
	var firstErr error
	for _, s := range tok.Shards {
		var resp ESPitResp
		err := a.n.call(ctx, s.Node, "espit", &ESPitRPC{Shard: ShardKey{s.Index, s.Shard}, ID: s.ID}, &resp)
		if err != nil {
			// a replica gone with its index took its snapshot along
			if !strings.Contains(err.Error(), "no replica of") && firstErr == nil {
				firstErr = err
			}
			continue
		}
		if resp.Found {
			freed++
		}
	}
	return freed, firstErr
}
