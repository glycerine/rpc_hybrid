package tube

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A client whose <name>.default.config is missing gets one made from
// tup.default.config, the client config of the same cluster: same
// cluster and addresses, ConfigName <name>, its own MyName, client role.
// An existing config is never touched, and with no tup config nothing is
// made.
func TestDeriveClientConfigFromTup(t *testing.T) {
	onlyUnbubbled(t, func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		t.Setenv("XDG_CONFIG_HOME", "")
		dir := GetConfigDir()

		path, created, err := DeriveClientConfigFromTup("brief")
		if err != nil || created {
			t.Fatalf("no tup config: created=%v err=%v", created, err)
		}
		if _, err := os.Stat(path); err == nil {
			t.Fatal("made a config with no tup config to make it from")
		}

		if err := os.WriteFile(filepath.Join(dir, DefaultTupConfig), []byte(tupTestConfig), 0o600); err != nil {
			t.Fatal(err)
		}
		path, created, err = DeriveClientConfigFromTup("brief")
		if err != nil || !created || path != filepath.Join(dir, "brief.default.config") {
			t.Fatalf("path=%q created=%v err=%v", path, created, err)
		}
		cfg, err := LoadFromDiskTubeConfig("brief", true, false, false)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.ConfigName != "brief" || cfg.ClusterID != "abc" || cfg.PeerServiceName != TUBE_CLIENT ||
			!strings.HasPrefix(cfg.MyName, "brief_") || cfg.Node2Addr["node_1"] != "100.89.245.101:7001" {
			t.Fatalf("derived config: name %q cluster %q service %q me %q node_1 %q",
				cfg.ConfigName, cfg.ClusterID, cfg.PeerServiceName, cfg.MyName, cfg.Node2Addr["node_1"])
		}

		before, _ := os.ReadFile(path)
		if _, created, err := DeriveClientConfigFromTup("brief"); err != nil || created {
			t.Fatalf("existing config: created=%v err=%v", created, err)
		}
		if after, _ := os.ReadFile(path); string(after) != string(before) {
			t.Fatal("an existing config was rewritten")
		}
	})
}

// tupTestConfig is demoTestConfig with the TLS key pairs a usable client
// config names, as a real tup.default.config does.
var tupTestConfig = strings.Replace(demoTestConfig, "Node2Addr: remoteNode2Addr",
	"Node2Addr: remoteNode2Addr\n RpcCfg: (rpc_Config ClientKeyPairName: \"tube\" ServerKeyPairName: \"tube\")", 1)
