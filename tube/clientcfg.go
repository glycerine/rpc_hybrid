package tube

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// DeriveClientConfigFromTup makes <configName>.default.config in Tube's
// configuration directory from tup.default.config when the former is
// missing and the latter is there: the same cluster (ClusterID,
// Node2Addr, timings, keys), with ConfigName configName, a MyName of its
// own and the client role. Never tup's DataDir: that is where the Tube
// replicas keep their data, while a client's DataDir is its own (brief
// serve keeps its Brief data there), so the derived config has none and
// the client's default applies. It returns the config's path and whether it
// made it. An existing config is never touched; with no tup config it
// makes nothing (and the client's own template applies).
func DeriveClientConfigFromTup(configName string) (path string, created bool, err error) {
	dir := GetConfigDir()
	path = filepath.Join(dir, configName+".default.config")
	if _, err := os.Stat(path); err == nil || !errors.Is(err, os.ErrNotExist) {
		return path, false, nil
	}
	tupPath := filepath.Join(dir, DefaultTupConfig)
	by, err := os.ReadFile(tupPath)
	if errors.Is(err, os.ErrNotExist) {
		return path, false, nil
	}
	if err != nil {
		return path, false, err
	}
	cfg, err := NewTubeConfigFromSexpString(string(by), nil)
	if err != nil {
		return path, false, fmt.Errorf("reading %s: %w", tupPath, err)
	}
	cfg.ConfigName = configName
	cfg.MyName = configName + "_" + CryRand15B()
	cfg.PeerServiceName = TUBE_CLIENT
	cfg.DataDir = "" // never tup's: the replicas' data is not the client's
	fd, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return path, false, nil
		}
		return path, false, err
	}
	_, err = fmt.Fprintf(fd, "// made from %s for %s; edit freely\n%s\n", tupPath, configName, cfg.SexpString(nil))
	if cerr := fd.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(path)
		return path, false, err
	}
	return path, true, nil
}
