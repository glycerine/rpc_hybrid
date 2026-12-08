package brief

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// brief wipe clears out what earlier brief servers left in the control
// plane (Tube): every table is dropped, and the data directories the
// nodes recorded are reported, this host's to be removed. It refuses
// while a recorded node still answers, unless forced: a running node
// would carry on with records that are gone.
func TestWipeDropsTablesAndFindsData(t *testing.T) {
	ctx := context.Background()
	cp := NewMemControlPlane()
	closed := func() string { // an address nothing listens on
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		a := ln.Addr().String()
		ln.Close()
		return "http://" + a
	}
	put := func(table, key string, m Msg) {
		t.Helper()
		b, err := encode(m)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cp.CAS(ctx, table, key, 0, b); err != nil {
			t.Fatal(err)
		}
	}
	put(TableNodes, "old1", &NodeRec{Info: NodeInfo{ID: "old1", HTTP: closed()}, Host: "here", DataDir: "/data/old1"})
	put(TableNodes, "old2", &NodeRec{Info: NodeInfo{ID: "old2", HTTP: closed()}, Host: "there", DataDir: "/data/old2"})
	put(TableNodes, "mem", &NodeRec{Info: NodeInfo{ID: "mem", HTTP: closed()}, Host: "here"})
	put(TableCatalog, "docs", &IndexMeta{Name: "docs", Shards: 1})

	// a node that still answers stops the wipe
	live := httptest.NewServer(http.NotFoundHandler())
	defer live.Close()
	put(TableNodes, "up", &NodeRec{Info: NodeInfo{ID: "up", HTTP: live.URL}, Host: "here", DataDir: "/data/up"})
	if _, err := Wipe(ctx, cp, WipeOptions{Host: "here"}); err == nil || !strings.Contains(err.Error(), "up") {
		t.Fatalf("wipe with node up running: %v; want a refusal naming it", err)
	}
	if vs, _ := cp.List(ctx, TableCatalog); len(vs) != 1 {
		t.Fatalf("a refused wipe dropped the catalog")
	}

	r, err := Wipe(ctx, cp, WipeOptions{Host: "here", Force: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, tb := range []string{TableNodes, TableCatalog} {
		if !slices.Contains(r.Tables, tb) {
			t.Fatalf("tables dropped %v, want %s among them", r.Tables, tb)
		}
		if vs, _ := cp.List(ctx, tb); len(vs) != 0 {
			t.Fatalf("%s still has %d records", tb, len(vs))
		}
	}
	slices.Sort(r.LocalDirs)
	if !slices.Equal(r.LocalDirs, []string{"/data/old1", "/data/up"}) || !slices.Equal(r.Elsewhere, []string{"there:/data/old2"}) {
		t.Fatalf("local %v elsewhere %v", r.LocalDirs, r.Elsewhere)
	}
}
