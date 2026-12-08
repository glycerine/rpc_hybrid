package tube

import "testing"

const demoTestConfig = `
(def rog "100.89.245.101")
(def ovh "100.119.17.99")
(def remoteNode2Addr {
          "tup":":7010"
          "node_0":(concat ovh ":7000")
          "node_7":(concat rog ":7007")
          "node_1":(concat rog ":7001")
})
(tubeConfig
         ConfigName: "tup-default",
          ClusterID: "abc",
  InitialLeaderName: "node_0"
             MyName: "tup",
    PeerServiceName: "tube-client",
          Node2Addr: remoteNode2Addr
)`

// tube -demo binds the address that tup.default.config gives this host,
// so that tubels and tup, which read that config, find the demo node.
func TestDemoNodeFromConfig(t *testing.T) {
	cfg, err := NewTubeConfigFromSexpString(demoTestConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		desc   string
		ips    []string
		leader string
		name   string
		addr   string
		ok     bool
	}{
		{"one of our addresses, two entries: the lowest name", []string{"127.0.0.1", "100.89.245.101"}, "node_0", "node_1", "100.89.245.101:7001", true},
		{"the initial leader wins a tie", []string{"100.89.245.101"}, "node_7", "node_7", "100.89.245.101:7007", true},
		{"a single entry", []string{"100.119.17.99"}, "node_0", "node_0", "100.119.17.99:7000", true},
		{"not listed: bare ports do not count", []string{"10.0.0.5", "127.0.0.1"}, "node_0", "", "", false},
	} {
		cfg.InitialLeaderName = tc.leader
		ips := map[string]bool{}
		for _, ip := range tc.ips {
			ips[ip] = true
		}
		name, addr, ok := DemoNodeFromConfig(cfg, ips)
		if name != tc.name || addr != tc.addr || ok != tc.ok {
			t.Errorf("%s: got (%q, %q, %v), want (%q, %q, %v)", tc.desc, name, addr, ok, tc.name, tc.addr, tc.ok)
		}
	}
	if cfg.ClusterID != "abc" {
		t.Errorf("ClusterID %q", cfg.ClusterID)
	}
}
