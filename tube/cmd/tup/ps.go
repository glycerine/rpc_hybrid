package main

// ps: tubels inside tup. It asks every node of the cluster for its
// inspection through the API (HelperFindLeader), as tubels does, and
// prints the same report, without starting a new process.

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/glycerine/rpc_hybrid/tube"
)

const psUsage = "usage: ps [-ckt | -ckt2] [-c nodeName]"

// psCmd runs "ps" from the repl. args are the words after "ps":
//
//	-ckt       show circuits
//	-ckt2      show circuits with 2 or more dups only
//	-c name    name of node to contact (defaults to leader)
func psCmd(ctx context.Context, out io.Writer, node *tube.TubeNode, cfg *tube.TubeConfig, args []string) {
	var showCkt, showCkt2 bool
	var contactName string
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-ckt":
			showCkt = true
		case "-ckt2":
			showCkt2 = true
		case "-c":
			if i+1 >= len(args) {
				fmt.Fprintln(out, psUsage)
				return
			}
			i++
			contactName = args[i]
		default:
			fmt.Fprintln(out, psUsage)
			return
		}
	}

	// Reuse the session's circuit to the leader. A circuit is reused
	// only when the URL carries the peer's PeerID, and the addresses in
	// cfg.Node2Addr do not, so each ps used to dial the leader again and
	// leave one more circuit open. The node knows the leader's full URL:
	// put it into a copy of Node2Addr.
	//
	// So the leader's circuit here is the session's: keep it
	// (KEEP_CKT_ONLY_IF_LEADER). tubels' SHUT_CKT would close it, and
	// the next session call would fail with "no leader known".
	cfg2 := *cfg
	cfg2.Node2Addr = make(map[string]string, len(cfg.Node2Addr))
	for k, v := range cfg.Node2Addr {
		cfg2.Node2Addr[k] = v
	}
	if self := node.Inspect(); self.CurrentLeaderName != "" && self.CurrentLeaderURL != "" {
		cfg2.Node2Addr[self.CurrentLeaderName] = self.CurrentLeaderURL
	}
	ctx5, canc := context.WithTimeout(ctx, 5*time.Second)
	_, leaderName, insp, reallyLeader, contacted, err := node.HelperFindLeader(ctx5, &cfg2, contactName, false, tube.KEEP_CKT_ONLY_IF_LEADER)
	canc()
	if err != nil {
		fmt.Fprintf(out, "ps: %v\n", err)
		return
	}

	fmt.Fprintf(out, "contacted:\n")
	for _, ins := range sortByName(contacted) {
		printServer(out, ins, showCkt, showCkt2)
	}
	if !reallyLeader {
		// as tubels: only report membership from the leader
		fmt.Fprintf(out, "\n(no leader found: membership not shown)\n")
		return
	}

	fmt.Fprintf(out, "\nexisting membership: (%v leader)\n", leaderName)
	if insp != nil && insp.MC != nil && insp.MC.PeerNames != nil {
		for name, det := range insp.MC.PeerNames.All() {
			fmt.Fprintf(out, "  %v:   %v\n", name, det.URL)
		}
	} else {
		fmt.Fprintf(out, "   -- newestMembership is nil.\n")
	}
	if insp != nil &&
		insp.ShadowReplicas != nil &&
		insp.ShadowReplicas.PeerNames != nil &&
		insp.ShadowReplicas.PeerNames.Len() > 0 {

		fmt.Fprintf(out, "\nshadow replicas:\n")
		for name, det := range insp.ShadowReplicas.PeerNames.All() {
			url, ok := insp.CktAllByName[name]
			if !ok {
				url = det.Addr
			}
			fmt.Fprintf(out, "  %v:   %v\n", name, tube.URLTrimCktID(url))
		}
	}
}

// The rest is as in cmd/tubels/tubels.go.

type sortByResponderName []*tube.Inspection

func (lo sortByResponderName) Len() int { return len(lo) }
func (lo sortByResponderName) Less(i, j int) bool {
	return lo[i].ResponderName < lo[j].ResponderName
}
func (lo sortByResponderName) Swap(i, j int) {
	lo[i], lo[j] = lo[j], lo[i]
}

func sortByName(s []*tube.Inspection) (r []*tube.Inspection) {
	sort.Sort(sortByResponderName(s))
	return s
}

func haveCircuitsTo(insp *tube.Inspection, show, show2 bool) (cktTo string) {
	if insp == nil || (!show && !show2) {
		return
	}
	haveCkt := make(map[string]int)
	cktPerName := make(map[string]string)
	for cid, nm := range insp.CktAuditByCID {
		k := haveCkt[nm]
		haveCkt[nm] = k + 1
		ckts := cktPerName[nm]
		ckts += "            " + cid + "\n"
		cktPerName[nm] = ckts
	}
	var haveCktSlice []string
	for nm, k := range haveCkt {
		if show2 && k < 2 {
			continue
		}
		ckts := cktPerName[nm]
		haveCktSlice = append(haveCktSlice, fmt.Sprintf("%v(%v)  circuitID:\n%v", nm, k, ckts))
	}
	sort.Strings(haveCktSlice)
	cktTo = fmt.Sprintf("\n   --- cktAuditByCircuitID(uniq %v / total %v):\n", len(haveCktSlice), len(insp.CktAuditByCID))
	for i, nm := range haveCktSlice {
		cktTo += fmt.Sprintf("       [%02d] %v\n", i, nm)
	}
	return
}

func printServer(out io.Writer, insp *tube.Inspection, show, show2 bool) {
	fmt.Fprintf(out, `%v %v  (lead: '%v')
   LastLog:{Term: '%v'; Index: '%v'; LeaderName: '%v'; TicketOp: %v}
   LogIndexBaseC: %v      Hostname: %v    PID: %v
   MC: %v   ShadowReplicas: %v   URL: %v%v
`, insp.ResponderName, insp.Role, insp.CurrentLeaderName,
		insp.LastLogTerm,
		insp.LastLogIndex,
		insp.LastLogLeaderName,
		insp.LastLogTicketOp,
		insp.LogIndexBaseC,

		insp.Hostname,
		insp.PID,

		insp.MC,
		insp.ShadowReplicas,
		insp.ResponderPeerURL,
		haveCircuitsTo(insp, show, show2),
	)
	if names := insp.LaunchedServerNames(); len(names) > 0 {
		fmt.Fprintf(out, "   servers launched: %s\n", strings.Join(names, ", "))
	}
}
