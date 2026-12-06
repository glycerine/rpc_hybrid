package brief

import (
	"math"
	"sort"
)

// NodeInfo is what placement and the data plane need to know about a node.
type NodeInfo struct {
	ID     NodeID `json:"id"`
	Addr   string `json:"addr"`   // data-plane (rpc_hybrid) address
	HTTP   string `json:"http"`   // HTTP API address, if any
	Domain string `json:"domain"` // failure domain (rack, zone, ...)
}

// domainOf gives unlabeled nodes a private domain so that clusters without
// failure-domain labels still form copysets.
func domainOf(n NodeInfo) string {
	if n.Domain == "" {
		return "node:" + n.ID
	}
	return n.Domain
}

func domainOfID(id NodeID, domains map[NodeID]string) string {
	if d := domains[id]; d != "" {
		return d
	}
	return "node:" + id
}

// BuildCopysets forms disjoint copysets of size R from spares, each member
// in a distinct failure domain, while leaving at least minSpares spares.
// Greedy: repeatedly take one spare (lowest ID) from each of the R domains
// with the most spares (ties by domain name). This maximizes the number of
// copysets. The result is independent of the order of spares.
func BuildCopysets(spares []NodeInfo, R, minSpares int, nextID func() string) (made []*CopysetRec, left []NodeInfo) {
	if R < 1 {
		R = 1
	}
	byDom := map[string][]NodeInfo{}
	for _, n := range spares {
		d := domainOf(n)
		byDom[d] = append(byDom[d], n)
	}
	for d := range byDom {
		l := byDom[d]
		sort.Slice(l, func(i, j int) bool { return l[i].ID < l[j].ID })
	}
	remaining := len(spares)
	for remaining-R >= minSpares {
		var doms []string
		for d, l := range byDom {
			if len(l) > 0 {
				doms = append(doms, d)
			}
		}
		if len(doms) < R {
			break
		}
		sort.Slice(doms, func(i, j int) bool {
			a, b := len(byDom[doms[i]]), len(byDom[doms[j]])
			if a != b {
				return a > b
			}
			return doms[i] < doms[j]
		})
		var members []NodeID
		for _, d := range doms[:R] {
			members = append(members, byDom[d][0].ID)
			byDom[d] = byDom[d][1:]
		}
		sort.Strings(members)
		made = append(made, &CopysetRec{ID: nextID(), Members: members, State: CopysetHealthy, Shards: map[string]*ShardCfg{}})
		remaining -= R
	}
	var doms []string
	for d := range byDom {
		doms = append(doms, d)
	}
	sort.Strings(doms)
	for _, d := range doms {
		left = append(left, byDom[d]...)
	}
	sort.Slice(left, func(i, j int) bool { return left[i].ID < left[j].ID })
	return
}

// PickReplacement chooses a spare to replace failed in cs. The spare's
// domain must differ from every surviving member's domain. Preference: the
// failed member's own domain, then the domain with the most spares, then
// the lowest domain name; within a domain the lowest ID.
func PickReplacement(cs *CopysetRec, failed NodeID, spares []NodeInfo, domains map[NodeID]string) (NodeInfo, bool) {
	taken := map[string]bool{}
	for _, m := range cs.Members {
		if m != failed {
			taken[domainOfID(m, domains)] = true
		}
	}
	byDom := map[string][]NodeInfo{}
	for _, s := range spares {
		d := domainOf(s)
		if !taken[d] {
			byDom[d] = append(byDom[d], s)
		}
	}
	if len(byDom) == 0 {
		return NodeInfo{}, false
	}
	var doms []string
	for d := range byDom {
		doms = append(doms, d)
	}
	want := domainOfID(failed, domains)
	sort.Slice(doms, func(i, j int) bool {
		if (doms[i] == want) != (doms[j] == want) {
			return doms[i] == want
		}
		a, b := len(byDom[doms[i]]), len(byDom[doms[j]])
		if a != b {
			return a > b
		}
		return doms[i] < doms[j]
	})
	l := byDom[doms[0]]
	sort.Slice(l, func(i, j int) bool { return l[i].ID < l[j].ID })
	return l[0], true
}

// PickCopysetForShard returns the Healthy or Degraded copyset holding the
// fewest shards (ties by ID), or nil.
func PickCopysetForShard(css []*CopysetRec) *CopysetRec {
	var best *CopysetRec
	for _, cs := range css {
		if cs.State != CopysetHealthy && cs.State != CopysetDegraded && cs.State != CopysetRecovering {
			continue
		}
		if best == nil || len(cs.Shards) < len(best.Shards) ||
			len(cs.Shards) == len(best.Shards) && cs.ID < best.ID {
			best = cs
		}
	}
	return best
}

// LossProbability is the probability that, when f of N nodes fail at
// random, at least one of `sets` distinct replica sets of size R lies
// entirely among the failed nodes (treating sets as independent):
// 1-(1-p)^sets with p = C(f,R)/C(N,R).
func LossProbability(N, R, f, sets int) float64 {
	if f < R || N < R {
		return 0
	}
	lp := lchoose(f, R) - lchoose(N, R)
	p := math.Exp(lp)
	return -math.Expm1(float64(sets) * math.Log1p(-p))
}

func lchoose(n, k int) float64 {
	a, _ := math.Lgamma(float64(n + 1))
	b, _ := math.Lgamma(float64(k + 1))
	c, _ := math.Lgamma(float64(n - k + 1))
	return a - b - c
}
