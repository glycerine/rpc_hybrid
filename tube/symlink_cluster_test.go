package tube

import (
	"context"
	"strings"
	"testing"
	"time"
)

// Symbolic links through a replicated cluster: reads, writes (from a
// follower too) and CAS through links; links in ListDir; refusals of a
// taken name, a bad target and a link loop; a lease on a target does not
// stop deleting a link to it; DeleteDir refuses a link; and every
// replica ends with the same tree.
func TestKVSymlinksReplicated(t *testing.T) {
	allowBacklinksForTest(t)
	bubbleOrNot(t, func(t *testing.T) {
		c, _, leadi, _ := SetupTestCluster(t, 3, 0, 8733)
		defer c.Close()
		leader := c.Nodes[leadi]
		follower := c.Nodes[(leadi+1)%len(c.Nodes)]
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		must := func(_ *Ticket, err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		refused := func(why string) func(*Ticket, error) {
			return func(_ *Ticket, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), why) {
					t.Fatalf("got %v; want an error containing %q", err, why)
				}
			}
		}
		read := func(path, key Key) string {
			t.Helper()
			tkt, err := leader.Read(ctx, path, key, 0, nil)
			if err != nil {
				t.Fatalf("read %v %v: %v", path, key, err)
			}
			return string(tkt.Val)
		}

		const sys = "universe/solarsystem"
		must(leader.Write(ctx, sys, "sun", Val("G2V"), 0, nil, "", 0, false))
		must(leader.Symlink(ctx, "/"+sys, "fav/sys", 0, nil))
		must(leader.Symlink(ctx, "/"+sys+"/sun", "fav/star", 0, nil))
		if v := read("fav/sys", "sun"); v != "G2V" {
			t.Fatalf("read through a directory link: %q", v)
		}
		if v := read("fav", "star"); v != "G2V" {
			t.Fatalf("read through a key link: %q", v)
		}

		// a write through a link, sent to a follower, lands on the target
		must(follower.Write(ctx, "fav", "star", Val("G2V v2"), 0, nil, "", 0, false))
		if v := read(sys, "sun"); v != "G2V v2" {
			t.Fatalf("after a write through a link: %q", v)
		}
		tkt, err := leader.CAS(ctx, "fav", "star", Val("G2V v2"), Val("G2V v3"), 0, nil, "", 0, false, 0, 0)
		if err != nil || !tkt.CASwapped {
			t.Fatalf("CAS through a link: %v", err)
		}
		if v := read(sys, "sun"); v != "G2V v3" {
			t.Fatalf("after a CAS through a link: %q", v)
		}

		ls, err := leader.ListDir(ctx, "fav", 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for name, lf := range ls.KeyValRangeScan.Ascend() {
			got = append(got, string(name)+" "+lf.Vtype+" "+string(lf.Value))
		}
		if strings.Join(got, ",") != "star tube/symlink /universe/solarsystem/sun,sys tube/symlink /universe/solarsystem" {
			t.Fatalf("ls fav: %q", got)
		}

		refused(ErrNameInUse.Error())(leader.Symlink(ctx, "/x", sys+"/sun", 0, nil))
		refused(ErrBadPath.Error())(leader.Symlink(ctx, "a//b", "fav/bad", 0, nil))
		must(leader.Symlink(ctx, "/loop/b", "loop/a", 0, nil))
		must(leader.Symlink(ctx, "/loop/a", "loop/b", 0, nil))
		refused(ErrLinkLoop.Error())(leader.Read(ctx, "loop/a", "k", 0, nil))
		refused(ErrLinkLoop.Error())(leader.Write(ctx, "loop/a", "k", Val("v"), 0, nil, "", 0, false))

		// a live lease on the target blocks deleting the target, but
		// not deleting a link to it
		must(leader.Write(ctx, sys, "pluto", Val("planet?"), 0, nil, "", time.Minute, false))
		must(leader.Symlink(ctx, "/"+sys+"/pluto", "fav/p", 0, nil))
		refused("lease")(leader.DeleteKey(ctx, sys, "pluto", 0, nil))
		must(leader.DeleteKey(ctx, "fav", "p", 0, nil))
		refused(ErrKeyNotFound.Error())(leader.Read(ctx, "fav", "p", 0, nil))
		if v := read(sys, "pluto"); v != "planet?" {
			t.Fatalf("deleting the link touched its target: %q", v)
		}

		refused(ErrBadPath.Error())(leader.DeleteDir(ctx, "fav/sys", true, 0, nil))

		// Resolve and Readlink, from the leader and from a follower
		for _, node := range []*TubeNode{leader, follower} {
			tkt, err := node.Resolve(ctx, "fav/sys", 0, nil)
			if err != nil || string(tkt.Val) != "/"+sys || tkt.Vtype != VtypeDir {
				t.Fatalf("%v: Resolve fav/sys: %v", node.name, err)
			}
			tkt, err = node.Resolve(ctx, "fav/star", 0, nil)
			if err != nil || string(tkt.Val) != "/"+sys+"/sun" || tkt.Vtype != VtypeKey {
				t.Fatalf("%v: Resolve fav/star: %v", node.name, err)
			}
			tkt, err = node.Readlink(ctx, "fav", "sys", 0, nil)
			if err != nil || string(tkt.Val) != "/"+sys || tkt.Vtype != VtypeSymlink {
				t.Fatalf("%v: Readlink fav sys: %v", node.name, err)
			}
		}
		refused(ErrLinkLoop.Error())(leader.Resolve(ctx, "loop/a", 0, nil))
		refused(ErrKeyNotFound.Error())(leader.Resolve(ctx, "nowhere", 0, nil))
		refused(ErrNotSymlink.Error())(leader.Readlink(ctx, sys, "sun", 0, nil))
		refused(ErrBadPath.Error())(leader.Resolve(ctx, "a//b", 0, nil))

		want := sameTreeOnEveryReplica(t, ctx, c, leader)
		if !strings.Contains(want, "link:'sys' -> '/universe/solarsystem'") || strings.Contains(want, "link:'p'") {
			t.Fatalf("replicated tree is not the expected one:\n%v", want)
		}
	})
}
