package main

import (
	"strings"
	"testing"

	"github.com/glycerine/rpc_hybrid/tube"
)

func TestResolvePath(t *testing.T) {
	cwd := tube.Path{"universe", "solarsystem"}
	for _, tc := range []struct{ in, want string }{
		{"", "/universe/solarsystem"},
		{".", "/universe/solarsystem"},
		{"earth", "/universe/solarsystem/earth"},
		{"earth/", "/universe/solarsystem/earth"},
		{"earth/europe", "/universe/solarsystem/earth/europe"},
		{"..", "/universe"},
		{"../..", "/"},
		{"../../..", "/"},
		{"../andromeda", "/universe/andromeda"},
		{"/", "/"},
		{"/other/place", "/other/place"},
		{`a\/b`, `/universe/solarsystem/a\/b`},
	} {
		got, err := resolvePath(cwd, tc.in)
		if err != nil {
			t.Fatalf("resolvePath(%q): %v", tc.in, err)
		}
		if got.String() != tc.want {
			t.Fatalf("resolvePath(%q) = %q; want %q", tc.in, got.String(), tc.want)
		}
	}
	if _, err := resolvePath(cwd, "a//b"); err == nil {
		t.Fatal("empty segment accepted")
	}
	// resolving never changes cwd's backing array
	a, _ := resolvePath(cwd[:1], "x")
	b, _ := resolvePath(cwd[:1], "y")
	if a.String() != "/universe/x" || b.String() != "/universe/y" || cwd.String() != "/universe/solarsystem" {
		t.Fatalf("aliasing: %v %v %v", a, b, cwd)
	}
}

func TestParseLn(t *testing.T) {
	cwd := tube.Path{"home", "me"}
	cases := []struct {
		args         string
		target, link string
		linkGiven    bool
		bad          bool
	}{
		{args: "-s /universe/sun star", target: "/universe/sun", link: "/home/me/star", linkGiven: true},
		{args: "/universe/sun star", target: "/universe/sun", link: "/home/me/star", linkGiven: true},
		{args: "-s ../shared/notes", target: "/home/shared/notes", link: "/home/me/notes"},
		{args: "notes", target: "/home/me/notes", link: "/home/me/notes"},
		{args: "-s /a /b/c/d", target: "/a", link: "/b/c/d", linkGiven: true},
		{args: "/a ..", target: "/a", link: "/home", linkGiven: true},
		{args: "", bad: true},
		{args: "-s", bad: true},
		{args: "a b c", bad: true},
		{args: "/", bad: true},
		{args: "/a /", bad: true},
		{args: "a//b c", bad: true},
	}
	for _, c := range cases {
		target, link, given, err := parseLn(cwd, strings.Fields(c.args))
		if c.bad {
			if err == nil {
				t.Fatalf("ln %v: no error; got %v %v", c.args, target, link)
			}
			continue
		}
		if err != nil || target.String() != c.target || link.String() != c.link || given != c.linkGiven {
			t.Fatalf("ln %v = %v %v %v %v; want %v %v %v", c.args, target, link, given, err, c.target, c.link, c.linkGiven)
		}
	}
	// ln target dir: the link goes inside dir, under the target's name
	if p, err := inDir(tube.Path{"universe", "sun"}, tube.Path{"fav"}); err != nil || p.String() != "/fav/sun" {
		t.Fatalf("inDir = %v %v", p, err)
	}
	if _, err := inDir(nil, tube.Path{"fav"}); err == nil {
		t.Fatal("inDir of a link to / made up a name")
	}
}
