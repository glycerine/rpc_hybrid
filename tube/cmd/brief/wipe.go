package main

import (
	"context"
	"fmt"
	"io"
)

// wipeCmd is not written yet.
func wipeCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fmt.Fprintln(stderr, "brief wipe: not written yet")
	return 2
}
