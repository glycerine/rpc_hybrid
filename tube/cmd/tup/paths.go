package main

// tup's current directory and relative paths. The tube API takes only
// absolute paths; tup resolves what the user types against its
// current directory first.

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/glycerine/rpc_hybrid/tube"
)

// resolvePath resolves path text against cwd. Text starting with "/" is
// absolute; "" and "." are cwd; a ".." segment goes up one level and a
// "." segment stays. A trailing slash is allowed.
func resolvePath(cwd tube.Path, text string) (tube.Path, error) {
	base := cwd
	if strings.HasPrefix(text, "/") {
		base = nil
	}
	if strings.HasSuffix(text, "/") && !strings.HasSuffix(text, `\/`) {
		text = strings.TrimRight(text, "/")
	}
	rel, err := tube.ParsePath(text)
	if err != nil {
		return nil, err
	}
	out := append(tube.Path(nil), base...)
	for _, seg := range rel {
		switch seg {
		case ".":
		case "..":
			out = out.Parent()
		default:
			out = append(out, seg)
		}
	}
	return out, nil
}

// parseLn parses the arguments of "ln [-s] target [link]", resolving
// both against cwd. The -s is optional: every link tup makes is
// symbolic. With no link, the link goes in cwd under the target's last
// name, as with Unix ln -s; linkGiven tells the caller to check whether
// link is a directory, in which case the link goes inside it (inDir).
func parseLn(cwd tube.Path, args []string) (target, link tube.Path, linkGiven bool, err error) {
	if len(args) > 0 && args[0] == "-s" {
		args = args[1:]
	}
	if len(args) < 1 || len(args) > 2 {
		return nil, nil, false, fmt.Errorf("usage: ln [-s] existing_target [new_link_path]")
	}
	if target, err = resolvePath(cwd, args[0]); err != nil {
		return nil, nil, false, err
	}
	if len(args) == 1 {
		if target.IsRoot() {
			return nil, nil, false, fmt.Errorf("ln: give a name for a link to /")
		}
		return target, cwd.Child(target[len(target)-1]), false, nil
	}
	if link, err = resolvePath(cwd, args[1]); err != nil {
		return nil, nil, false, err
	}
	if link.IsRoot() {
		return nil, nil, false, fmt.Errorf("ln: / cannot be a link")
	}
	return target, link, true, nil
}

// inDir is where "ln target dir" puts the link when dir is a directory:
// inside it, under the target's last name.
func inDir(target, dir tube.Path) (tube.Path, error) {
	if target.IsRoot() {
		return nil, fmt.Errorf("ln: '%v' is a directory; give the link a name", dir)
	}
	return dir.Child(target[len(target)-1]), nil
}

// lnCmd makes a symbolic link: ln [-s] target [link].
func lnCmd(ctx context.Context, out io.Writer, sess *tube.Session, cwd tube.Path, args []string) error {
	target, link, linkGiven, err := parseLn(cwd, args)
	if err != nil {
		return err
	}
	if linkGiven {
		if _, err := sess.ListDir(ctx, link.Text(), 0); err == nil {
			if link, err = inDir(target, link); err != nil {
				return err
			}
		}
	}
	if _, err := sess.Symlink(ctx, target.Text(), link.Text(), 0); err != nil {
		return err
	}
	fmt.Fprintf(out, "made link: '%v' -> '%v'\n", link, target)
	return nil
}

// lsDir prints the child directories of dir, with a trailing slash, its
// symbolic links, as name -> target, and then its keys.
func lsDir(ctx context.Context, out io.Writer, sess *tube.Session, dir tube.Path) error {
	dirs, err := sess.ListDir(ctx, dir.Text(), 0)
	if err != nil {
		return err
	}
	keys, err := sess.ShowKeys(ctx, dir.Text(), 0)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%v:\n", dir)
	i, nlinks := 0, 0
	if dirs.KeyValRangeScan != nil {
		for name, leaf := range dirs.KeyValRangeScan.Ascend() {
			shown := tube.Path{name}.String()[1:]
			if leaf.Vtype == tube.VtypeSymlink {
				fmt.Fprintf(out, "[%02d] %v -> %v\n", i, shown, string(leaf.Value))
				nlinks++
			} else {
				fmt.Fprintf(out, "[%02d] %v/\n", i, shown)
			}
			i++
		}
	}
	nkeys := 0
	if keys.KeyValRangeScan != nil {
		for key := range keys.KeyValRangeScan.Ascend() {
			fmt.Fprintf(out, "[%02d] %v\n", i, string(key))
			i++
			nkeys++
		}
	}
	fmt.Fprintf(out, "(%v directories, %v links, %v keys)\n", i-nkeys-nlinks, nlinks, nkeys)
	return nil
}
