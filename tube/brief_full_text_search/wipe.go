package brief

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/glycerine/rpc_hybrid/tube"
)

// brief wipe (Wipe here, the disk in cmd/brief): what earlier brief
// servers left behind, cleared without restarting Tube. Their records in
// the control plane (nodes, catalog, shard maps, copysets, ...) would
// otherwise have a new server wait on nodes that never return; their data
// directories, recorded in the nodes table, hold every document and bleve
// index, which only a wipe (or the operator by hand) deletes.

// WipeOptions configures Wipe.
type WipeOptions struct {
	// Host is this host's name: recorded data directories on it are to be
	// removed here; the others are reported.
	Host string
	// Force wipes even while a recorded node still answers.
	Force bool
	// DryRun checks and reports, dropping nothing (Tables: what would be).
	DryRun bool
}

// WipeReport says what Wipe did and what is left to the caller.
type WipeReport struct {
	Tables    []string // control-plane tables dropped
	LocalDirs []string // data directories recorded on this host
	Elsewhere []string // "host:dir" of data directories on other hosts
}

// TableDropper is a control plane that can drop every table it holds.
type TableDropper interface {
	DropTables(ctx context.Context) ([]string, error)
}

// Wipe drops every table of the control plane and reports the data
// directories the nodes recorded. It refuses, dropping nothing, while a
// recorded node still answers at its address, unless o.Force: a running
// node would carry on with records that are gone.
func Wipe(ctx context.Context, cp ControlPlane, o WipeOptions) (*WipeReport, error) {
	td, ok := cp.(TableDropper)
	if !ok {
		return nil, errors.New("brief: this control plane cannot drop its tables")
	}
	recs, err := loadTable[NodeRec](ctx, cp, TableNodes)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	ids := make([]string, 0, len(recs))
	for id := range recs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if !o.Force {
		var up []string
		for _, id := range ids {
			if addr := nodeAddr(recs[id].Info); addr != "" && answers(ctx, addr) {
				up = append(up, fmt.Sprintf("%s at %s", id, addr))
			}
		}
		if len(up) > 0 {
			return nil, fmt.Errorf("brief: wipe: still running: %s; stop every brief serve first (or force)", strings.Join(up, ", "))
		}
	}
	r := &WipeReport{}
	seen := map[string]bool{}
	for _, id := range ids {
		rec := recs[id]
		if rec.DataDir == "" {
			continue
		}
		if rec.Host == o.Host {
			if !seen[rec.DataDir] {
				seen[rec.DataDir] = true
				r.LocalDirs = append(r.LocalDirs, rec.DataDir)
			}
		} else {
			r.Elsewhere = append(r.Elsewhere, rec.Host+":"+rec.DataDir)
		}
	}
	if o.DryRun {
		r.Tables = []string{"every table of the cluster"}
		return r, nil
	}
	if r.Tables, err = td.DropTables(ctx); err != nil {
		return r, err
	}
	return r, nil
}

// nodeAddr is where a node answers: its HTTP API, else its data plane.
func nodeAddr(info NodeInfo) string {
	if info.HTTP != "" {
		if u, err := url.Parse(info.HTTP); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return info.Addr
}

// answers: something accepts connections at addr (host:port).
func answers(ctx context.Context, addr string) bool {
	d := net.Dialer{Timeout: time.Second}
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	c.Close()
	return true
}

// DropTables drops every table.
func (m *MemControlPlane) DropTables(ctx context.Context) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fault(); err != nil {
		return nil, err
	}
	var names []string
	for t := range m.tables {
		names = append(names, t)
	}
	sort.Strings(names)
	old := m.tables
	m.tables = map[string]map[string]Versioned{}
	if err := m.persistLocked(); err != nil {
		m.tables = old
		return nil, fmt.Errorf("%w: persist: %v", ErrUnavailable, err)
	}
	m.writes++
	return names, nil
}

// controlPlaneTables are every table of a cluster's control plane.
var controlPlaneTables = []string{TableNodes, TableCatalog, TableShardMap, TableCopysets, TableCtl, TableDrain, TableSplit, TableES}

// DropTables drops this cluster's Tube tables: all of its records. Those
// are its prefix and each of controlPlaneTables, and also prefix +
// "brief-" + each, the names older Brief versions used (brief-brief-catalog).
// Another cluster's tables are left alone, even under a prefix that starts
// with this one (brief-prod- under brief-), and so is the membership
// tablespace, whose leases lapse by themselves.
func (t *TubeControlPlane) DropTables(ctx context.Context) ([]string, error) {
	tkt, err := t.cli.ListDir(ctx, "", 0, nil)
	err = classify(ctx, tktErr(tkt, err))
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ours := map[string]bool{}
	for _, tb := range controlPlaneTables {
		ours[t.prefix+tb] = true
		ours[t.prefix+"brief-"+tb] = true
	}
	var names []string
	if tkt.KeyValRangeScan != nil {
		for _, lf := range tkt.KeyValRangeScan.Leafz {
			if ours[lf.Key] {
				names = append(names, lf.Key)
			}
		}
	}
	sort.Strings(names)
	var dropped []string
	for _, name := range names {
		tkt, err := t.cli.DeleteDir(ctx, tube.Key(name), true, 0, nil)
		if err := classify(ctx, tktErr(tkt, err)); err != nil && !errors.Is(err, ErrNotFound) {
			return dropped, fmt.Errorf("drop table %s: %w", name, err)
		}
		dropped = append(dropped, strings.TrimPrefix(name, t.prefix))
	}
	return dropped, nil
}

var _ TableDropper = (*MemControlPlane)(nil)
var _ TableDropper = (*TubeControlPlane)(nil)
