package tube

import (
	"net"
	"sort"
	"strings"
)

// DemoNodeFromConfig finds the node that cfg (normally the client's
// tup.default.config) places on this host: an entry of cfg.Node2Addr
// whose host is one of myIPs (an IP literal, or a host name resolving to
// one). Entries without a host, such as ":7010", name no host and never
// match. If several match, cfg.InitialLeaderName wins if it is among
// them, otherwise the lowest name. tube -demo binds the address found,
// so that tubels and tup, which read the same config, reach it.
func DemoNodeFromConfig(cfg *TubeConfig, myIPs map[string]bool) (name, addr string, ok bool) {
	var names []string
	for n, a := range cfg.Node2Addr {
		if hostIsOurs(a, myIPs) {
			names = append(names, n)
		}
	}
	if len(names) == 0 {
		return "", "", false
	}
	sort.Strings(names)
	name = names[0]
	for _, n := range names {
		if n == cfg.InitialLeaderName {
			name = n
		}
	}
	return name, cfg.Node2Addr[name], true
}

// hostIsOurs reports whether addr ("host:port", maybe with a scheme
// such as tcp://) names one of myIPs.
func hostIsOurs(addr string, myIPs map[string]bool) bool {
	if i := strings.Index(addr, "://"); i >= 0 {
		addr = addr[i+3:]
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	if ip := net.ParseIP(host); ip != nil {
		return !ip.IsUnspecified() && myIPs[ip.String()]
	}
	ips, err := net.LookupHost(host)
	if err != nil {
		return false
	}
	for _, s := range ips {
		if ip := net.ParseIP(s); ip != nil && myIPs[ip.String()] {
			return true
		}
	}
	return false
}

// LocalIPs returns this host's interface addresses, as IP strings.
func LocalIPs() map[string]bool {
	out := map[string]bool{}
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return out
	}
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok {
			out[n.IP.String()] = true
		}
	}
	return out
}
