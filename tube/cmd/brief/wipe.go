package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/glycerine/rpc_hybrid/tube"
	brief "github.com/glycerine/rpc_hybrid/tube/brief_full_text_search"
)

// wipeCmd runs "brief wipe": it deletes every record earlier brief
// servers left in Tube (without restarting Tube) and this host's brief
// data, the documents and bleve indexes that otherwise persist.
func wipeCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("brief wipe", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configName := fs.String("config", "brief", "config name: <name>.default.config in ~/.config/tube, as brief serve's -config")
	prefix := fs.String("prefix", "brief-", "Tube table prefix of the cluster to wipe")
	data := fs.String("data", "", "a Brief data directory to delete too, besides brief serve's default one (its config's DataDir) and those recorded for this host")
	diskOnly := fs.Bool("disk-only", false, "leave Tube alone: delete only this host's data (e.g. on further hosts, once the records are gone)")
	force := fs.Bool("force", false, "wipe even though a recorded node still answers at its address")
	yes := fs.Bool("y", false, "do not ask for confirmation")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	host, _ := os.Hostname()
	o := brief.WipeOptions{Host: host, Force: *force, DryRun: true}

	// what there is to delete
	var report *brief.WipeReport
	var dirs []string
	if !*diskOnly {
		r, err := wipeTube(ctx, *configName, *prefix, o)
		if err != nil {
			fmt.Fprintln(stderr, "brief wipe:", err)
			return 1
		}
		report = r
		dirs = append(dirs, r.LocalDirs...)
	}
	// the Brief data directory brief serve uses by default here: its
	// config's DataDir, else ~/.local/share/brief-full-text-search
	var cfg *tube.TubeConfig
	if c, err := loadTubeConfig(*configName); err == nil {
		cfg = c
	} else {
		fmt.Fprintf(stderr, "brief wipe: no config %s.default.config (%v); looking for Brief data in the default directory\n", *configName, err)
	}
	if d, err := briefDataDirPath("", cfg); err == nil {
		dirs = append(dirs, d)
	}
	if *data != "" {
		dirs = append(dirs, *data)
	}
	dirs = briefDataDirs(dirs, stderr)

	if !*yes {
		fmt.Fprintln(stdout, "brief wipe will delete, and nothing can bring back:")
		if report != nil {
			fmt.Fprintf(stdout, "  every brief record in Tube (tables of prefix %q)\n", *prefix)
		}
		for _, d := range dirs {
			fmt.Fprintf(stdout, "  %s (documents and bleve indexes)\n", d)
		}
		fmt.Fprint(stdout, "type wipe to go on: ")
		line, _ := bufio.NewReader(stdin).ReadString('\n')
		if strings.TrimSpace(line) != "wipe" {
			fmt.Fprintln(stderr, "brief wipe: not confirmed; nothing deleted")
			return 1
		}
	}

	// the disk first: a directory a running server holds stops the wipe
	// before Tube loses the records that server still needs
	for _, d := range dirs {
		if err := removeDataDir(d); err != nil {
			fmt.Fprintln(stderr, "brief wipe:", err)
			return 1
		}
		fmt.Fprintf(stdout, "brief wipe: deleted %s\n", d)
	}
	if !*diskOnly {
		o.DryRun = false
		r, err := wipeTube(ctx, *configName, *prefix, o)
		if err != nil {
			fmt.Fprintln(stderr, "brief wipe:", err)
			return 1
		}
		fmt.Fprintf(stdout, "brief wipe: dropped Tube tables %s\n", strings.Join(r.Tables, ", "))
		for _, e := range r.Elsewhere {
			fmt.Fprintf(stdout, "brief wipe: data on another host is left: %s (run brief wipe -disk-only there)\n", e)
		}
	}
	return 0
}

// briefDataDirs keeps the directories, each once, that exist and hold
// brief data (a file brief serve leaves in every data directory); the
// others it names and skips, so that a mistaken -data deletes nothing.
// A symlink and the directory it points to are one directory, kept as
// the symlink, so that removeDataDir empties it rather than removing it.
func briefDataDirs(dirs []string, stderr io.Writer) []string {
	seen := map[string]int{} // resolved path: index in out
	var out []string
	for _, d := range dirs {
		if abs, err := filepath.Abs(d); err == nil {
			d = abs
		}
		real := d
		if r, err := filepath.EvalSymlinks(d); err == nil {
			real = r
		}
		if i, ok := seen[real]; ok {
			if fi, err := os.Lstat(d); i >= 0 && err == nil && fi.Mode()&os.ModeSymlink != 0 {
				out[i] = d // the symlink
			}
			continue
		}
		seen[real] = -1
		if _, err := os.Stat(d); err != nil {
			continue
		}
		marked := false
		for _, m := range []string{"brief.lock", nodeNameFile, "control-plane.gp"} {
			if _, err := os.Stat(filepath.Join(d, m)); err == nil {
				marked = true
			}
		}
		if !marked {
			fmt.Fprintf(stderr, "brief wipe: %s holds no brief data; left alone\n", d)
			continue
		}
		seen[real] = len(out)
		out = append(out, d)
	}
	return out
}

// removeDataDir deletes a data directory no brief serve is using.
//
// A dir that is a symlink to a directory (say on a bigger disk) is kept,
// and so is the directory it points to: the Brief data in it is deleted,
// and the next brief serve uses them again.
func removeDataDir(dir string) error {
	unlock, err := lockDataDir(dir)
	if err != nil {
		return err
	}
	defer unlock()
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink == 0 {
		return os.RemoveAll(dir)
	}
	ents, err := os.ReadDir(dir) // follows the symlink
	if err != nil {
		return err
	}
	for _, e := range ents {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

// wipeTube runs brief.Wipe on the cluster's Tube tables, under a Tube
// client of its own (no member of the brief tablespace).
func wipeTube(ctx context.Context, configName, prefix string, o brief.WipeOptions) (*brief.WipeReport, error) {
	cfg, err := loadTubeConfig(configName)
	if err != nil {
		return nil, fmt.Errorf("loading config %s.default.config: %w", configName, err)
	}
	node := tube.NewTubeNode(cfg.MyName, cfg)
	if err := node.InitAndStart(); err != nil {
		return nil, err
	}
	defer node.Close()
	ctx5, cancel := context.WithTimeout(ctx, 5*time.Second)
	_, _, _, reallyLeader, _, err := node.HelperFindLeader(ctx5, cfg, "", false, tube.KEEP_CKT_ONLY_IF_LEADER)
	cancel()
	if err != nil {
		return nil, err
	}
	if !reallyLeader {
		return nil, errors.New("no Tube leader found")
	}
	wctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return brief.Wipe(wctx, brief.NewTubeControlPlane(node, prefix), o)
}
