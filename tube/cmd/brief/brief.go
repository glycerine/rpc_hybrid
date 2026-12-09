// Command brief runs and administers Brief, the distributed full-text
// search engine in tube/brief_full_text_search.
//
//	brief serve    run a node (Tube-backed), or one in memory (-memonly)
//	brief admin    administer a cluster over its HTTP API
//	brief webdemo  serve a search-engine style demo page
//	brief osd      run OpenSearch-Dashboards on a Brief node
//	brief wipe     delete a cluster's records in Tube and this host's data
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

const usage = `brief: distributed full-text search (bleve + yogadb + tube)

usage:
  brief [-v] <command> ...       -v: verbose (brief index lists each file it sends)
  brief serve   [flags]          run a node (data kept on disk); -memonly runs one in memory
  brief admin   [-url U] <cmd>   administer a cluster (brief admin for commands)
  brief index   [flags] <index> <path>...   index files and directories of text, kept by path
  brief copyin  [flags] <index> <path>...   the same, copying each file's text into brief
  brief copyto  [flags] <index> <path>...   the same as copyin
  brief deindex [flags] <index> <path>...   remove what brief index made for them
  brief webdemo [flags]          serve a web search page for the node at localhost:9200 (-memonly: an in-memory demo node)
  brief osd     [flags]          run OpenSearch-Dashboards (docker, or -home a local install) on the node at localhost:9200 (-memonly: an in-memory node)
  brief wipe    [flags]          delete every brief record in Tube and this host's brief data (stop brief serve first)
  brief help

Run "brief <command> -h" for the flags of a command.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// run dispatches a command and returns the process exit code.
func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	// global flags, before the command
	verbose := false
	for len(args) > 0 && (args[0] == "-v" || args[0] == "--v" || args[0] == "-verbose" || args[0] == "--verbose") {
		verbose = true
		args = args[1:]
	}
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "serve":
		return serve(ctx, args[1:], stderr, nil)
	case "admin":
		return adminCmd(ctx, args[1:], stdin, stdout, stderr)
	case "index":
		return indexCmd(ctx, args[1:], stdout, stderr, verbose, true)
	case "copyin", "copyto":
		return indexCmd(ctx, args[1:], stdout, stderr, verbose, false)
	case "deindex":
		return deindexCmd(ctx, args[1:], stdout, stderr)
	case "webdemo":
		return webdemo(ctx, args[1:], stderr, nil)
	case "osd":
		return osdCmd(ctx, args[1:], stdout, stderr, nil)
	case "wipe":
		return wipeCmd(ctx, args[1:], stdin, stdout, stderr)
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	}
	fmt.Fprintf(stderr, "brief: unknown command %q\n\n%s", args[0], usage)
	return 2
}
