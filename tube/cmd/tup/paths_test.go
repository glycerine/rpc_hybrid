package main

import (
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
