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

// lsDir prints the child directories of dir, with a trailing slash, and
// then its keys.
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
	i := 0
	if dirs.KeyValRangeScan != nil {
		for name := range dirs.KeyValRangeScan.Ascend() {
			fmt.Fprintf(out, "[%02d] %v/\n", i, tube.Path{name}.String()[1:])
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
	fmt.Fprintf(out, "(%v directories, %v keys)\n", i-nkeys, nkeys)
	return nil
}
