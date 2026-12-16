package tube

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// Nested directories through a replicated cluster: deep writes, reads,
// CAS and scans; mkdir, ls, move and delete; a lease below a directory
// blocks deleting or moving it; bad paths are refused at admission; and
// every replica ends with the same tree.
func TestKVDirectoriesReplicated(t *testing.T) {
	bubbleOrNot(t, func(t *testing.T) {
		c, _, leadi, _ := SetupTestCluster(t, 3, 0, 8731)
		defer c.Close()
		leader := c.Nodes[leadi]
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		const city = "universe/solarsystem/earth/europe/france/paris"
		const person = city + "/block-12/address-7/dupont/jean"
		if _, err := leader.Write(ctx, person, "age", Val("42"), 0, nil, "", 0, false); err != nil {
			t.Fatal(err)
		}
		rd, err := leader.Read(ctx, "/"+person, "age", 0, nil)
		if err != nil || string(rd.Val) != "42" {
			t.Fatalf("deep read: %v %q", err, rd.Val)
		}
		tkt, err := leader.CAS(ctx, person, "age", Val("42"), Val("43"), 0, nil, "", 0, false, 0, 0)
		if err != nil || !tkt.CASwapped {
			t.Fatalf("deep CAS: %v", err)
		}
		// keys at the root, and keys beside directories of the same name
		if _, err := leader.Write(ctx, "", "universe", Val("a key at the root"), 0, nil, "", 0, false); err != nil {
			t.Fatal(err)
		}
		for _, k := range []string{"a1", "a2", "b1"} {
			if _, err := leader.Write(ctx, city, Key(k), Val(k), 0, nil, "", 0, false); err != nil {
				t.Fatal(err)
			}
		}
		scan, err := leader.ReadPrefixRange(ctx, city, "a", false, 0, nil)
		if err != nil || scan.KeyValRangeScan.Size() != 2 {
			t.Fatalf("prefix scan in a deep directory: %v", err)
		}

		names := func(tkt *Ticket, err error) []string {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
			var out []string
			if tkt.KeyValRangeScan != nil {
				for k := range tkt.KeyValRangeScan.Ascend() {
					out = append(out, string(k))
				}
			}
			return out
		}
		if got := names(leader.ListDir(ctx, "", 0, nil)); strings.Join(got, ",") != "universe" {
			t.Fatalf("root's directories: %v", got)
		}
		if got := names(leader.ShowKeys(ctx, "/", 0, nil)); strings.Join(got, ",") != "universe" {
			t.Fatalf("root's keys: %v", got)
		}
		if got := names(leader.ListDir(ctx, city, 0, nil)); strings.Join(got, ",") != "block-12" {
			t.Fatalf("city's directories: %v", got)
		}

		// empty directories exist; a missing one is not found
		if _, err := leader.MakeDir(ctx, "universe/andromeda/empty", 0, nil); err != nil {
			t.Fatal(err)
		}
		if got := names(leader.ShowKeys(ctx, "universe/andromeda/empty", 0, nil)); len(got) != 0 {
			t.Fatalf("empty directory lists %v", got)
		}
		if _, err := leader.ShowKeys(ctx, "universe/nowhere", 0, nil); err == nil || err.Error() != ErrKeyNotFound.Error() {
			t.Fatalf("missing directory: %v", err)
		}

		// a bad path never reaches the log
		if _, err := leader.Write(ctx, "a//b", "k", Val("v"), 0, nil, "", 0, false); err == nil || !strings.Contains(err.Error(), ErrBadPath.Error()) {
			t.Fatalf("bad path accepted: %v", err)
		}

		// move a subtree; its keys keep their versions
		if _, err := leader.MoveDir(ctx, "universe/solarsystem/earth/europe", "universe/solarsystem/earth/eu", 0, nil); err != nil {
			t.Fatal(err)
		}
		moved := strings.Replace(person, "/europe/", "/eu/", 1)
		rd, err = leader.Read(ctx, Key(moved), "age", 0, nil)
		if err != nil || string(rd.Val) != "43" || rd.VersionRead != 2 {
			t.Fatalf("read after move: %v %q version %v", err, rd.Val, rd.VersionRead)
		}
		if _, err := leader.Read(ctx, person, "age", 0, nil); err == nil {
			t.Fatal("old path still readable after move")
		}

		// a live lease below a directory blocks deleting and moving it
		if _, err := leader.Write(ctx, "universe/andromeda/empty", "lock", Val("held"), 0, nil, "", time.Minute, false); err != nil {
			t.Fatal(err)
		}
		if _, err := leader.DeleteDir(ctx, "universe/andromeda", true, 0, nil); err == nil || !strings.Contains(err.Error(), "lease") {
			t.Fatalf("recursive delete over a live lease: %v", err)
		}
		if _, err := leader.MoveDir(ctx, "universe/andromeda", "universe/m31", 0, nil); err == nil || !strings.Contains(err.Error(), "lease") {
			t.Fatalf("move over a live lease: %v", err)
		}

		// delete: refused with children unless recursive
		if _, err := leader.DeleteDir(ctx, "universe/solarsystem", false, 0, nil); err == nil || !strings.Contains(err.Error(), ErrDirHasChildren.Error()) {
			t.Fatalf("non-recursive delete of a directory with children: %v", err)
		}
		if _, err := leader.DeleteDir(ctx, "universe/solarsystem", true, 0, nil); err != nil {
			t.Fatal(err)
		}
		if got := names(leader.ListDir(ctx, "universe", 0, nil)); strings.Join(got, ",") != "andromeda" {
			t.Fatalf("after recursive delete: %v", got)
		}

		// every replica applies the same tree
		want := sameTreeOnEveryReplica(t, ctx, c, leader)
		if !strings.Contains(want, "dir /universe/andromeda/empty\n") || strings.Contains(want, "solarsystem") {
			t.Fatalf("replicated tree is not the expected one:\n%v", want)
		}
	})
}

// sameTreeOnEveryReplica waits for every node to apply what leader has,
// checks they all hold the same tree, and returns it as text.
func sameTreeOnEveryReplica(t *testing.T, ctx context.Context, c *TubeCluster, leader *TubeNode) (want string) {
	t.Helper()
	lastIndex := leader.Inspect().State.LastApplied
	for i, n := range c.Nodes {
		var look *Inspection
		for {
			look = n.Inspect()
			if look.State.LastApplied >= lastIndex || ctx.Err() != nil {
				break
			}
			look.State.KVstore.Close()
			time.Sleep(20 * time.Millisecond)
		}
		got := look.State.KVstore.String()
		for dir := range look.State.KVstore.All() {
			got += "dir " + string(dir) + "\n"
		}
		look.State.KVstore.Close()
		if i == 0 {
			want = got
		} else if got != want {
			t.Fatalf("replica %v's tree differs:\n%v\nwant:\n%v", n.name, got, want)
		}
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatal("timed out waiting for the replicas")
	}
	return want
}

// A Dir handle reaches the same tree as path text, through a session.
func TestKVDirHandle(t *testing.T) {
	bubbleOrNot(t, func(t *testing.T) {
		c, _, leadi, _ := SetupTestCluster(t, 3, 0, 8732)
		defer c.Close()
		cfg := *c.Cfg
		cfg.MyName, cfg.PeerServiceName = "dir_handle_client", TUBE_CLIENT
		cli := NewTubeNode(cfg.MyName, &cfg)
		panicOn(cli.InitAndStart())
		defer cli.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		leader := c.Nodes[leadi]
		sess, _, err := cli.CreateNewSession(ctx, leader.name, leader.URL)
		panicOn(err)
		defer sess.Close()

		sys := sess.Dir(Path{"universe", "solarsystem"})
		if _, err := sys.Write(ctx, "sun", Val("G2V"), 0, "", 0, false); err != nil {
			t.Fatal(err)
		}
		earth := sys.Child("earth")
		if _, err := earth.MakeDir(ctx, 0); err != nil {
			t.Fatal(err)
		}
		rd, err := sess.Read(ctx, "universe/solarsystem", "sun", 0)
		if err != nil || string(rd.Val) != "G2V" {
			t.Fatalf("read by path text: %v %q", err, rd.Val)
		}
		ls, err := sys.List(ctx, 0)
		if err != nil || ls.KeyValRangeScan.Size() != 1 {
			t.Fatalf("list: %v", err)
		}
		if _, err := sys.MoveTo(ctx, Path{"universe", "sol"}, 0); err != nil {
			t.Fatal(err)
		}
		if got := sys.Path().String(); got != "/universe/sol" {
			t.Fatalf("handle after move names %q", got)
		}
		if rd, err := sys.Read(ctx, "sun", 0); err != nil || string(rd.Val) != "G2V" {
			t.Fatalf("read through the moved handle: %v", err)
		}
		if _, err := sess.Dir(Path{"universe"}).DeleteDir(ctx, true, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := sys.ShowKeys(ctx, 0); err == nil {
			t.Fatal("deleted directory still lists")
		}
		// a link made through the handle
		// (AllowSymlinkBacklink is false: links only point down)
		if _, err := sess.Dir(Path{"fav", "galaxy"}).MakeDir(ctx, 0); err != nil {
			t.Fatal(err)
		}
		fav := sess.Dir(Path{"fav"})
		if _, err := fav.Symlink(ctx, Path{"fav", "galaxy"}, "u", 0); err != nil {
			t.Fatal(err)
		}
		if _, err := fav.Symlink(ctx, Path{"elsewhere"}, "up", 0); err == nil || !strings.Contains(err.Error(), ErrSymlinkBacklink.Error()) {
			t.Fatalf("a link out of its directory: %v; want %v", err, ErrSymlinkBacklink)
		}
		if _, err := fav.Child("u").List(ctx, 0); err != nil {
			t.Fatalf("list through a link made by the handle: %v", err)
		}
		if rl, err := fav.Readlink(ctx, "u", 0); err != nil || string(rl.Val) != "/fav/galaxy" {
			t.Fatalf("Readlink through the handle: %v", err)
		}
		if rs, err := fav.Child("u").Resolve(ctx, 0); err != nil || string(rs.Val) != "/fav/galaxy" || rs.Vtype != VtypeDir {
			t.Fatalf("Resolve through the handle: %v", err)
		}
		if _, err := fav.Readlink(ctx, "nothing", 0); err == nil || !strings.Contains(err.Error(), ErrKeyNotFound.Error()) {
			t.Fatalf("Readlink of nothing through the handle: %v", err)
		}
		if _, err := sess.DirAt("a//b"); !errors.Is(err, ErrBadPath) {
			t.Fatalf("DirAt of a bad path: %v", err)
		}
	})
}
