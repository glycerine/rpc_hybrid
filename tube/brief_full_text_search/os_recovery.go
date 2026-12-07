package brief

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// _cat/recovery (OpenSearch 3.10.1): each shard copy's latest recovery.
// Replicas keep it (Replica.rec, ReplicaStatus.Recovery). An index
// restored from a snapshot or filled by _split names that source in its
// definition: its primaries' store recoveries are reported as snapshot
// or local_shards recoveries, as OpenSearch reports them.

func init() {
	esRouteHooks = append(esRouteHooks, func(a *esAPI) {
		const params = "format h s v help local bytes time active_only detailed " + resolveParams
		a.route("GET", "/_cat/recovery", params, a.catRecovery)
		a.route("GET", "/_cat/recovery/{index}", params, a.catRecovery)
	})
}

var osRecoveryTable = []osCatCol{
	{name: "index", aliases: []string{"i", "idx"}, desc: "index name"},
	{name: "shard", aliases: []string{"s", "sh"}, desc: "shard name"},
	{name: "start_time", aliases: []string{"start"}, desc: "recovery start time", hidden: true},
	{name: "start_time_millis", aliases: []string{"start_millis"}, desc: "recovery start time in epoch milliseconds", hidden: true},
	{name: "stop_time", aliases: []string{"stop"}, desc: "recovery stop time", hidden: true},
	{name: "stop_time_millis", aliases: []string{"stop_millis"}, desc: "recovery stop time in epoch milliseconds", hidden: true},
	{name: "time", aliases: []string{"t", "ti"}, desc: "recovery time"},
	{name: "type", aliases: []string{"ty"}, desc: "recovery type"},
	{name: "stage", aliases: []string{"st"}, desc: "recovery stage"},
	{name: "source_host", aliases: []string{"shost"}, desc: "source host"},
	{name: "source_node", aliases: []string{"snode"}, desc: "source node name"},
	{name: "target_host", aliases: []string{"thost"}, desc: "target host"},
	{name: "target_node", aliases: []string{"tnode"}, desc: "target node name"},
	{name: "repository", aliases: []string{"rep"}, desc: "repository"},
	{name: "snapshot", aliases: []string{"snap"}, desc: "snapshot"},
	{name: "files", aliases: []string{"f"}, desc: "number of files to recover"},
	{name: "files_recovered", aliases: []string{"fr"}, desc: "files recovered"},
	{name: "files_percent", aliases: []string{"fp"}, desc: "percent of files recovered"},
	{name: "files_total", aliases: []string{"tf"}, desc: "total number of files"},
	{name: "bytes", aliases: []string{"b"}, desc: "number of bytes to recover"},
	{name: "bytes_recovered", aliases: []string{"br"}, desc: "bytes recovered"},
	{name: "bytes_percent", aliases: []string{"bp"}, desc: "percent of bytes recovered"},
	{name: "bytes_total", aliases: []string{"tb"}, desc: "total number of bytes"},
	{name: "translog_ops", aliases: []string{"to"}, desc: "number of translog ops to recover"},
	{name: "translog_ops_recovered", aliases: []string{"tor"}, desc: "translog ops recovered"},
	{name: "translog_ops_percent", aliases: []string{"top"}, desc: "percent of translog ops recovered"},
}

func (a *esAPI) catRecovery(q *esReq) error {
	t := &osCatTable{cols: osRecoveryTable}
	if _, ok := q.params["help"]; ok {
		return q.osCatHelp(t)
	}
	st, err := a.state(q.ctx)
	if err != nil {
		return err
	}
	names, err := st.resolve(q.vars["index"], q.resolveOpts(false, true))
	if err != nil {
		return err
	}
	v := a.n.curView()
	byShard := map[string][]ReplicaStatus{}
	for _, rs := range a.n.ShardStatus(q.ctx) {
		byShard[rs.Shard] = append(byShard[rs.Shard], rs)
	}
	host := func(id NodeID) string {
		ni, ok := v.nodes[id]
		if !ok {
			return "n/a"
		}
		ip, _ := osHostAddr(ni.HTTP)
		return ip
	}
	activeOnly := q.boolParam("active_only", false)
	now := time.Now().UnixMilli()
	for _, name := range names {
		m := st.indices[name]
		if m == nil {
			continue
		}
		var def *esIndexDef
		if len(m.ES) > 0 {
			def = esDef(m)
		}
		for s := 0; s < m.Shards; s++ {
			for _, rs := range byShard[ShardKey{name, s}.String()] {
				rec := rs.Recovery
				if rec == nil {
					continue
				}
				if activeOnly && rec.Stage == "done" {
					continue
				}
				typ, repo, snap := rec.Type, "n/a", "n/a"
				if typ == "empty_store" && rs.Role == "primary" && def != nil {
					if r, sn, ok := strings.Cut(strings.TrimPrefix(def.RecoveredFrom, "snapshot/"), "/"); ok && strings.HasPrefix(def.RecoveredFrom, "snapshot/") {
						typ, repo, snap = "snapshot", r, sn
					} else if def.Settings["index.resize.source.name"] != "" {
						typ = "local_shards"
					}
				}
				shost, snode := "n/a", "n/a"
				if rec.Source != "" {
					shost, snode = host(rec.Source), rec.Source
				}
				stop := rec.Stop
				var stopTime, stopMillis any
				if stop == 0 {
					stop = now
				} else {
					stopTime, stopMillis = osTimeOfDay(stop), strconv.FormatInt(stop, 10)
				}
				t.rows = append(t.rows, []any{
					name, s, osTimeOfDay(rec.Start), strconv.FormatInt(rec.Start, 10), stopTime, stopMillis,
					q.osCatTime(time.Duration(stop-rec.Start) * time.Millisecond),
					typ, rec.Stage, shost, snode, host(rs.Node), rs.Node, repo, snap,
					rec.Files, rec.FilesDone, osPercent(rec.FilesDone, rec.Files, false), rec.Files,
					q.osCatBytes(rec.Bytes), q.osCatBytes(rec.BytesDone), osPercent(rec.BytesDone, rec.Bytes, false), q.osCatBytes(rec.Bytes),
					rec.Ops, rec.OpsDone, osPercent(rec.OpsDone, rec.Ops, true),
				})
			}
		}
	}
	return q.osCat(t)
}

func osTimeOfDay(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z")
}

// osPercent is OpenSearch's recovery percentage: "%1.1f%%"; with nothing
// to recover, 0.0% (files, bytes) or 100.0% (translog ops).
func osPercent(done, total int64, emptyIsFull bool) string {
	if total == 0 {
		if emptyIsFull {
			return "100.0%"
		}
		return "0.0%"
	}
	return fmt.Sprintf("%.1f%%", float64(done)*100/float64(total))
}

// osCatBytes renders a byte count as OpenSearch's ByteSizeValue does, or
// in the unit the bytes= parameter names.
func (q *esReq) osCatBytes(n int64) string {
	units := []struct {
		suf string
		v   float64
	}{{"pb", 1 << 50}, {"tb", 1 << 40}, {"gb", 1 << 30}, {"mb", 1 << 20}, {"kb", 1 << 10}, {"b", 1}}
	if u := q.param("bytes"); u != "" {
		for _, x := range units {
			if x.suf == u {
				return strconv.FormatInt(int64(float64(n)/x.v), 10)
			}
		}
		if u == "k" || u == "m" || u == "g" || u == "t" || u == "p" {
			return q.osCatBytesUnit(n, u+"b", units)
		}
	}
	for _, x := range units {
		if float64(n) >= x.v {
			return format1Decimals(float64(n)/x.v, x.suf)
		}
	}
	return "0b"
}

func (q *esReq) osCatBytesUnit(n int64, suf string, units []struct {
	suf string
	v   float64
}) string {
	for _, x := range units {
		if x.suf == suf {
			return strconv.FormatInt(int64(float64(n)/x.v), 10)
		}
	}
	return strconv.FormatInt(n, 10)
}

// osCatTime renders a duration as OpenSearch's TimeValue does, or in the
// unit the time= parameter names.
func (q *esReq) osCatTime(d time.Duration) string {
	units := []struct {
		suf string
		v   time.Duration
	}{{"d", 24 * time.Hour}, {"h", time.Hour}, {"m", time.Minute}, {"s", time.Second}, {"ms", time.Millisecond}, {"micros", time.Microsecond}, {"nanos", 1}}
	if u := q.param("time"); u != "" {
		for _, x := range units {
			if x.suf == u {
				return strconv.FormatInt(int64(d/x.v), 10)
			}
		}
	}
	if d == 0 {
		return "0s"
	}
	for _, x := range units {
		if d >= x.v {
			return format1Decimals(float64(d)/float64(x.v), x.suf)
		}
	}
	return strconv.FormatInt(int64(d), 10)
}

// format1Decimals is OpenSearch's Strings.format1Decimals: the value with
// its first decimal digit, truncated, dropped when it is 0.
func format1Decimals(v float64, suffix string) string {
	whole := math.Floor(v)
	frac := int(math.Floor((v - whole) * 10))
	if frac == 0 {
		return strconv.FormatInt(int64(whole), 10) + suffix
	}
	return strconv.FormatInt(int64(whole), 10) + "." + strconv.Itoa(frac) + suffix
}
