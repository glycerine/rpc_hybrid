package brief

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"
)

// osRecoveryCols is OpenSearch 3.10.1's default _cat/recovery header.
const osRecoveryCols = "index shard time type stage source_host source_node target_host target_node repository snapshot files files_recovered files_percent files_total bytes bytes_recovered bytes_percent bytes_total translog_ops translog_ops_recovered translog_ops_percent"

// recRows returns the _cat/recovery JSON rows of index, keyed by target_node.
func recRows(t *testing.T, e *esClient, index string) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	for _, r := range osCatJSON(t, e, "/_cat/recovery/"+index+"?format=json") {
		m := r.(map[string]any)
		out[m["target_node"].(string)] = m
	}
	return out
}

// TestOS_CatRecovery: _cat/recovery lists each shard copy's latest
// recovery as OpenSearch 3.10.1 does (columns, help, formats, bytes= and
// time= units, active_only, 404). A new index's primary recovered from
// an empty store and its replicas from the primary (peer); a replica that
// was cut off and caught up again shows the ops it replayed; a restored
// index's primary recovered from the snapshot.
func TestOS_CatRecovery(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	e := newSnapES(t, c, "", true)
	e.must(200, "PUT", "/rec1", `{"settings":{"index.number_of_shards":1}}`)
	e.must(201, "PUT", "/rec1/_doc/1?refresh=true", `{"a":1}`)
	var prim string
	var rows map[string]map[string]any
	eventuallyFor(t, 10*time.Second, "three copies, recovered", func() bool {
		rows = recRows(t, e, "rec1")
		for _, r := range rows {
			if r["stage"] != "done" {
				return false
			}
		}
		return len(rows) == 3
	})
	for node, r := range rows {
		if r["index"] != "rec1" || r["shard"] != "0" || r["stage"] != "done" || r["target_node"] != node ||
			r["repository"] != "n/a" || r["snapshot"] != "n/a" || r["files_percent"] != "0.0%" ||
			r["bytes"] != "0b" || r["translog_ops_percent"] != "100.0%" || !strings.HasSuffix(r["time"].(string), "s") {
			t.Fatalf("row %s: %v", node, r)
		}
		if r["type"] == "empty_store" {
			if prim != "" || r["source_node"] != "n/a" || r["source_host"] != "n/a" {
				t.Fatalf("empty_store rows: %v", rows)
			}
			prim = node
		}
	}
	if prim == "" {
		t.Fatalf("no empty_store primary: %v", rows)
	}
	for node, r := range rows {
		if node != prim && (r["type"] != "peer" || r["source_node"] != prim) {
			t.Fatalf("replica %s: %v (primary %s)", node, r, prim)
		}
	}

	txt := osCatText(t, e, "/_cat/recovery/rec1?v")
	if hdr := strings.Join(strings.Fields(strings.SplitN(txt, "\n", 2)[0]), " "); hdr != osRecoveryCols {
		t.Fatalf("header %q", hdr)
	}
	txt = osCatText(t, e, "/_cat/recovery/rec1?h=i,s,ty,st,fp,tb,to&v&bytes=b&time=ms")
	if lines := strings.Split(strings.TrimSpace(txt), "\n"); len(lines) != 4 || strings.Join(strings.Fields(lines[0]), " ") != "i s ty st fp tb to" {
		t.Fatalf("h with aliases: %q", txt)
	}
	b := osCatJSON(t, e, "/_cat/recovery/rec1?format=json&bytes=b&time=ms&h=bytes,time,start_time_millis,stop_time_millis")
	for _, r := range b {
		m := r.(map[string]any)
		ms, err1 := strconv.Atoi(m["time"].(string))
		start, err2 := strconv.ParseInt(m["start_time_millis"].(string), 10, 64)
		stop, err3 := strconv.ParseInt(m["stop_time_millis"].(string), 10, 64)
		if m["bytes"] != "0" || err1 != nil || err2 != nil || err3 != nil || stop-start != int64(ms) {
			t.Fatalf("raw units: %v", m)
		}
	}
	help := osCatText(t, e, "/_cat/recovery?help")
	if !strings.HasPrefix(help, "index                  | i,idx        | index name                               \n") ||
		!strings.Contains(help, "translog_ops_percent   | top          | percent of translog ops recovered        \n") {
		t.Fatalf("help %q", help)
	}
	if a := osCatJSON(t, e, "/_cat/recovery?active_only=true&format=json"); len(a) != 0 {
		t.Fatalf("active_only: %v", a)
	}
	e.mustErr(404, "index_not_found_exception", "GET", "/_cat/recovery/nosuch?v", "")

	// a replica cut off and caught up again: a peer recovery of the ops
	var cut string
	for node := range rows {
		if node != prim {
			cut = node
			break
		}
	}
	c.net.Isolate(cut)
	for i := 0; i < 30; i++ {
		e.must(201, "PUT", fmt.Sprintf("/rec1/_doc/x%d", i), `{"a":2}`)
	}
	c.net.Heal()
	eventuallyFor(t, 20*time.Second, "the cut replica's catch-up recovery", func() bool {
		r := recRows(t, e, "rec1")[cut]
		n, _ := strconv.Atoi(fmt.Sprint(r["translog_ops"]))
		return r != nil && r["type"] == "peer" && r["source_node"] == prim && r["stage"] == "done" && n >= 30 &&
			r["translog_ops_recovered"] == r["translog_ops"]
	})

	// a restored index's primary recovered from the snapshot
	snapPutRepo(e, "rec-repo")
	e.must(200, "PUT", "/_snapshot/rec-repo/s1?wait_for_completion=true", `{"indices":"rec1"}`)
	e.must(200, "POST", "/_snapshot/rec-repo/s1/_restore?wait_for_completion=true",
		`{"indices":"rec1","rename_pattern":"rec1","rename_replacement":"rec1-restored"}`)
	eventuallyFor(t, 10*time.Second, "the restored primary's snapshot recovery", func() bool {
		for _, r := range recRows(t, e, "rec1-restored") {
			if r["type"] == "snapshot" && r["repository"] == "rec-repo" && r["snapshot"] == "s1" && r["stage"] == "done" {
				return true
			}
		}
		return false
	})
}
