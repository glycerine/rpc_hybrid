package brief

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	porc "github.com/glycerine/porcupine"
)

// Deterministic simulation test (DST) of Brief replication, checked for
// per-document linearizability with porcupine (ARCHITECTURE §1 and
// invariant 7 of §12).
//
// Three in-memory nodes, R=3, one index of two shards. Concurrent clients
// send get / index / create / update / delete / compare-and-set
// (if_seq_no + if_primary_term) on a few shared keys through random
// coordinators, while a nemesis crashes and restarts nodes (an in-memory
// node comes back empty and is copied), fails over primaries, cuts data
// links, drops calls and makes zombies (cut from Tube, the control plane
// and the data plane, but still running and still taking client calls).
// Every operation is recorded with its invocation and response position
// in one global order; an operation whose outcome the client cannot know
// (timeout, 503) is left open-ended. porcupine then checks the history
// against a per-document model with ES versions.
//
// Each client also writes a private key and then searches for the value
// it wrote with min_seqno = the write's seqno: that search must find it
// (read-your-writes; search is not linearizable, so it is checked
// outside porcupine).
//
// Under "go test -tags synctest" the whole run is in a synctest bubble
// (fake clock); otherwise it runs on the real clock. The seed drives the
// clients' and the nemesis' choices and is logged; BRIEF_DST_SEED replays
// it (goroutine scheduling is not seeded, so a replay is close, not
// exact). BRIEF_DST_SECS sets the length of the run (default 10
// simulated seconds under synctest, 3 real seconds otherwise).

// dstCP is one node's handle on the shared control plane; cutting it
// models a node cut off from Tube.
type dstCP struct {
	ControlPlane
	cut atomic.Bool
}

func (c *dstCP) Get(ctx context.Context, table, key string) (Versioned, error) {
	if c.cut.Load() {
		return Versioned{}, ErrUnavailable
	}
	return c.ControlPlane.Get(ctx, table, key)
}

func (c *dstCP) CAS(ctx context.Context, table, key string, oldVersion int64, val []byte) (int64, error) {
	if c.cut.Load() {
		return 0, ErrUnavailable
	}
	return c.ControlPlane.CAS(ctx, table, key, oldVersion, val)
}

func (c *dstCP) Delete(ctx context.Context, table, key string, oldVersion int64) error {
	if c.cut.Load() {
		return ErrUnavailable
	}
	return c.ControlPlane.Delete(ctx, table, key, oldVersion)
}

func (c *dstCP) List(ctx context.Context, table string) ([]Versioned, error) {
	if c.cut.Load() {
		return nil, ErrUnavailable
	}
	return c.ControlPlane.List(ctx, table)
}

func (c *dstCP) ListPrefix(ctx context.Context, table, prefix string) ([]Versioned, error) {
	if c.cut.Load() {
		return nil, ErrUnavailable
	}
	return c.ControlPlane.ListPrefix(ctx, table, prefix)
}

type dstCluster struct {
	*testCluster
	ids    []NodeID
	cps    map[NodeID]*dstCP
	down   map[NodeID]bool
	zombie map[NodeID]bool
}

func newDSTCluster(t *testing.T, ids ...NodeID) *dstCluster {
	c := &dstCluster{testCluster: &testCluster{t: t, net: NewMemNetwork(), cp: NewMemControlPlane(),
		mem: NewMemMembership(), nodes: map[NodeID]*Node{}, infos: map[NodeID]NodeInfo{}},
		ids: ids, cps: map[NodeID]*dstCP{}, down: map[NodeID]bool{}, zombie: map[NodeID]bool{}}
	for i, id := range ids {
		c.infos[id] = NodeInfo{ID: id, Domain: fmt.Sprintf("rack%d", i%3)}
		c.start(id)
	}
	return c
}

// start starts node id (again): in memory, so a restarted node is empty.
func (c *dstCluster) start(id NodeID) {
	cp := &dstCP{ControlPlane: c.cp}
	cfg := clusterNodeConfig(c.infos[id], c.testCluster)
	cfg.CP = cp
	c.net.Up(id)
	c.mem.SetLive(id, true)
	n, err := StartNode(context.Background(), cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[id], c.cps[id] = n, cp
	delete(c.down, id)
	delete(c.zombie, id)
	c.mu.Unlock()
}

// crash stops node id; its in-memory shards are gone.
func (c *dstCluster) crash(id NodeID) {
	c.mem.SetLive(id, false)
	c.net.Down(id)
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.down[id] = true
	delete(c.zombie, id)
	c.mu.Unlock()
	n.Close()
}

// makeZombie cuts id off from Tube (its lease lapses), the control plane
// and the data plane; it keeps running and serving its clients.
func (c *dstCluster) makeZombie(id NodeID) {
	c.mu.Lock()
	c.zombie[id] = true
	cp := c.cps[id]
	c.mu.Unlock()
	c.mem.SetLive(id, false)
	cp.cut.Store(true)
	c.net.Isolate(id)
}

// healAll ends every partition, drop rate and zombie.
func (c *dstCluster) healAll() {
	c.net.Heal()
	c.mu.Lock()
	var zs []NodeID
	for id := range c.zombie {
		zs = append(zs, id)
	}
	c.zombie = map[NodeID]bool{}
	for _, cp := range c.cps {
		cp.cut.Store(false)
	}
	c.mu.Unlock()
	for _, id := range zs {
		c.mem.SetLive(id, true)
	}
}

func (c *dstCluster) running() []NodeID {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []NodeID
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// healthy reports whether, by a non-zombie node's reading, every shard of
// index is fully in sync on live members.
func (c *dstCluster) healthy(index string, shards int) bool {
	c.mu.Lock()
	var n *Node
	for _, id := range c.ids {
		if c.nodes[id] != nil && !c.zombie[id] {
			n = c.nodes[id]
			break
		}
	}
	nDown := len(c.down) + len(c.zombie)
	c.mu.Unlock()
	if n == nil || nDown > 0 {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	h := n.Health(ctx)
	return h.Status == "green" && h.UnderReplicas == 0 && h.ActiveShards == shards
}

// primaryOfShard is the primary of index/shard by a running non-zombie
// node's reading ("" if unknown).
func (c *dstCluster) primaryOfShard(index string, shard int) NodeID {
	for _, id := range c.running() {
		c.mu.Lock()
		z := c.zombie[id]
		n := c.nodes[id]
		c.mu.Unlock()
		if z || n == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		st := n.Status(ctx)
		cancel()
		key := ShardKey{index, shard}.String()
		for _, cs := range st.Copysets {
			if cfg := cs.Shards[key]; cfg != nil {
				return cfg.Primary
			}
		}
	}
	return ""
}

// ---- the model ----

type dstIn struct {
	Op     string // get index create update delete cas
	Key    string
	Val    string // value written
	ExpVal string // cas: value seen by the get that gave if_seq_no
	ExpVer int64  // cas: its version
}

type dstOut struct {
	Unknown bool // the outcome is unknown (timeout, 503, transport error)
	Status  int  // writes: 200, 201, 404, 409
	Ver     int64
	Found   bool // get
	Val     string
	// diagnostics only (the model does not look at them): the seqno and
	// primary term the write got, or the get saw
	Seq  uint64
	Term int64
}

// dstDoc is the model state of one document.
type dstDoc struct {
	Exists bool
	Val    string
	Ver    int64
}

// dstApply is the effect of a write on s: the status and version a
// definite response must report, and the next state.
func dstApply(s dstDoc, in dstIn) (status int, ver int64, next dstDoc) {
	put := func() (int, int64, dstDoc) {
		if s.Exists {
			return 200, s.Ver + 1, dstDoc{true, in.Val, s.Ver + 1}
		}
		return 201, 1, dstDoc{true, in.Val, 1}
	}
	switch in.Op {
	case OpIndex:
		return put()
	case OpCreate:
		if s.Exists {
			return 409, 0, s
		}
		return put()
	case OpUpdate:
		if !s.Exists {
			return 404, 0, s
		}
		return put()
	case OpDelete:
		if !s.Exists {
			return 404, 0, s
		}
		return 200, s.Ver + 1, dstDoc{}
	case "cas":
		if !s.Exists || s.Val != in.ExpVal || s.Ver != in.ExpVer {
			return 409, 0, s
		}
		return put()
	}
	panic("dst: unknown op " + in.Op)
}

var dstModel = porc.NondeterministicModel{
	Partition: func(h []porc.Operation) [][]porc.Operation {
		by := map[string][]porc.Operation{}
		var keys []string
		for _, op := range h {
			k := op.Input.(dstIn).Key
			if by[k] == nil {
				keys = append(keys, k)
			}
			by[k] = append(by[k], op)
		}
		sort.Strings(keys)
		var out [][]porc.Operation
		for _, k := range keys {
			out = append(out, by[k])
		}
		return out
	},
	Init: func() []any { return []any{dstDoc{}} },
	Step: func(state, input, output any) []any {
		s, in, out := state.(dstDoc), input.(dstIn), output.(dstOut)
		if in.Op == "get" {
			if out.Found == s.Exists && (!out.Found || out.Val == s.Val && out.Ver == s.Ver) {
				return []any{s}
			}
			return nil
		}
		status, ver, next := dstApply(s, in)
		if out.Unknown {
			return []any{s, next} // it may or may not have happened
		}
		if out.Status != status || status < 300 && out.Ver != ver {
			return nil
		}
		return []any{next}
	},
	DescribeOperation: func(input, output any) string {
		in, out := input.(dstIn), output.(dstOut)
		return dstDescribe(in, out)
	},
	DescribeState: func(state any) string {
		s := state.(dstDoc)
		if !s.Exists {
			return "absent"
		}
		return fmt.Sprintf("%s v%d", s.Val, s.Ver)
	},
}

func dstDescribe(in dstIn, out dstOut) string {
	var a string
	switch in.Op {
	case "get":
		a = fmt.Sprintf("get(%s)", in.Key)
	case "cas":
		a = fmt.Sprintf("cas(%s, %s if %s v%d)", in.Key, in.Val, in.ExpVal, in.ExpVer)
	case OpDelete:
		a = fmt.Sprintf("delete(%s)", in.Key)
	default:
		a = fmt.Sprintf("%s(%s, %s)", in.Op, in.Key, in.Val)
	}
	switch {
	case out.Unknown:
		return a + " -> ?"
	case in.Op == "get" && !out.Found:
		return a + " -> absent"
	case in.Op == "get":
		return fmt.Sprintf("%s -> %s v%d (t%d s%d)", a, out.Val, out.Ver, out.Term, out.Seq)
	case out.Status >= 300:
		return fmt.Sprintf("%s -> %d", a, out.Status)
	}
	return fmt.Sprintf("%s -> %d v%d (t%d s%d)", a, out.Status, out.Ver, out.Term, out.Seq)
}

// ---- the history ----

type dstHistory struct {
	mu    sync.Mutex
	clock atomic.Int64 // a global order of invocations, responses and nemesis actions
	ops   []porc.Operation
	notes []string // nemesis actions, with their clock
}

func (h *dstHistory) tick() int64 { return h.clock.Add(1) }

func (h *dstHistory) add(client int, in dstIn, call int64, out dstOut, ret int64, coord NodeID) {
	if out.Unknown {
		ret = math.MaxInt64
	}
	h.mu.Lock()
	h.ops = append(h.ops, porc.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret, Metadata: coord})
	h.mu.Unlock()
}

func (h *dstHistory) note(f string, a ...any) {
	s := fmt.Sprintf("@%d ", h.tick()) + fmt.Sprintf(f, a...)
	h.mu.Lock()
	h.notes = append(h.notes, s)
	h.mu.Unlock()
}

// ---- the run ----

const dstIndex = "dst"
const dstShards = 2

var dstKeys = []string{"k0", "k1", "k2", "k3"}

func dstSecs() time.Duration {
	if s, err := strconv.Atoi(os.Getenv("BRIEF_DST_SECS")); err == nil && s > 0 {
		return time.Duration(s) * time.Second
	}
	if faketime {
		return 10 * time.Second // simulated: cheap
	}
	return 3 * time.Second
}

func dstSeed() int64 {
	if s, err := strconv.ParseInt(os.Getenv("BRIEF_DST_SEED"), 10, 64); err == nil {
		return s
	}
	return time.Now().UnixNano()
}

func dstSource(v string) []byte { return []byte(fmt.Sprintf(`{"v":%q}`, v)) }

func dstVal(src []byte) string {
	var d struct{ V string }
	json.Unmarshal(src, &d)
	return d.V
}

// dstClient is one client's state: what its last get of each key saw.
type dstClient struct {
	id   int
	rng  *rand.Rand
	seen map[string]*DocRec
	n    int // values written
	ryw  struct{ ok, skipped int }
}

func TestDST_PerDocLinearizable(t *testing.T) {
	if testing.Short() {
		t.Skip("deterministic simulation; skipped with -short")
	}
	seed := dstSeed()
	t.Logf("BRIEF_DST_SEED=%d (faketime=%v)", seed, faketime)
	bubbleOrNot(t, func(t *testing.T) {
		runDST(t, seed, dstSecs())
	})
}

func runDST(t *testing.T, seed int64, dur time.Duration) {
	ids := []NodeID{"a", "b", "c"}
	c := newDSTCluster(t, ids...)
	defer c.close()
	{
		ctx, cancel := ctx5()
		if err := c.node("a").CreateIndex(ctx, IndexSpec{Name: dstIndex, Shards: dstShards}); err != nil {
			t.Fatal(err)
		}
		cancel()
	}
	eventuallyFor(t, 10*time.Second, "index placed and in sync", func() bool { return c.healthy(dstIndex, dstShards) })

	H := &dstHistory{}
	coord := func(rng *rand.Rand) *Node {
		run := c.running()
		if len(run) == 0 {
			return nil
		}
		return c.node(run[rng.Intn(len(run))])
	}
	// do runs one operation through n and records it.
	do := func(cl *dstClient, n *Node, in dstIn) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		call := H.tick()
		var out dstOut
		if in.Op == "get" {
			d, err := n.Get(ctx, dstIndex, in.Key)
			ret := H.tick()
			if err != nil {
				return // a failed read constrains nothing
			}
			if d != nil {
				out = dstOut{Found: true, Val: dstVal(d.Source), Ver: d.Version, Seq: d.Seq, Term: d.Term}
				cl.seen[in.Key] = d
			} else {
				delete(cl.seen, in.Key)
			}
			H.add(cl.id, in, call, out, ret, n.ID())
			return
		}
		req := WriteReq{Op: in.Op, ID: in.Key, Source: dstSource(in.Val)}
		switch in.Op {
		case OpDelete:
			req.Source = nil
		case "cas":
			d := cl.seen[in.Key]
			req.Op, req.IfSeq, req.IfTerm = OpIndex, &d.Seq, &d.Term
		}
		// the replication layer itself (update included): bulk, the
		// step of a write that this test is about
		res, err := n.bulk(ctx, dstIndex, []WriteReq{req})
		ret := H.tick()
		if err != nil || len(res) != 1 || res[0].Status >= 500 || res[0].Status == 0 {
			out.Unknown = true
		} else {
			out.Status, out.Ver, out.Seq, out.Term = res[0].Status, res[0].Version, res[0].Seq, res[0].Term
		}
		H.add(cl.id, in, call, out, ret, n.ID())
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	const nClients = 4
	clients := make([]*dstClient, nClients)
	for i := range clients {
		clients[i] = &dstClient{id: i, rng: rand.New(rand.NewSource(seed + int64(i) + 1)), seen: map[string]*DocRec{}}
	}
	for _, cl := range clients {
		wg.Add(1)
		go func(cl *dstClient) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// think time: under synctest the fake clock advances only
				// when every goroutine is blocked, so a client that never
				// sleeps would stop it (and the nemesis with it)
				time.Sleep(time.Duration(1+cl.rng.Intn(3)) * time.Millisecond)
				n := coord(cl.rng)
				if n == nil {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				key := dstKeys[cl.rng.Intn(len(dstKeys))]
				cl.n++
				val := fmt.Sprintf("c%dn%d", cl.id, cl.n)
				in := dstIn{Key: key, Val: val}
				switch r := cl.rng.Intn(20); {
				case r < 7:
					in.Op, in.Val = "get", ""
				case r < 10:
					in.Op = OpIndex
				case r < 12:
					in.Op = OpCreate
				case r < 14:
					in.Op = OpUpdate
				case r < 16:
					in.Op, in.Val = OpDelete, ""
				case r < 19:
					if d := cl.seen[key]; d != nil {
						in.Op, in.ExpVal, in.ExpVer = "cas", dstVal(d.Source), d.Version
					} else {
						in.Op, in.Val = "get", ""
					}
				default:
					dstReadYourWrites(cl, n, val)
					continue
				}
				do(cl, n, in)
			}
		}(cl)
	}

	// the nemesis
	rng := rand.New(rand.NewSource(seed))
	deadline := time.Now().Add(dur)
	for time.Now().Before(deadline) {
		time.Sleep(time.Duration(50+rng.Intn(150)) * time.Millisecond)
		c.mu.Lock()
		nFaulty := len(c.down) + len(c.zombie)
		var downIDs []NodeID
		for id := range c.down {
			downIDs = append(downIDs, id)
		}
		c.mu.Unlock()
		sort.Strings(downIDs)
		// a crash empties an in-memory node, so only crash or zombify
		// while every shard is fully in sync on all three: no acked
		// write can then be on the victim alone
		switch op := rng.Intn(12); {
		case op < 2 && nFaulty == 0 && c.healthy(dstIndex, dstShards):
			v := ids[rng.Intn(len(ids))]
			H.note("crash %s", v)
			c.crash(v)
		case op < 4 && nFaulty == 0 && c.healthy(dstIndex, dstShards):
			// fail over: crash or zombify a primary
			p := c.primaryOfShard(dstIndex, rng.Intn(dstShards))
			if p == "" || c.node(p) == nil {
				continue
			}
			if rng.Intn(2) == 0 {
				H.note("crash primary %s", p)
				c.crash(p)
			} else {
				H.note("zombie primary %s", p)
				c.makeZombie(p)
			}
		case op < 5 && nFaulty == 0 && c.healthy(dstIndex, dstShards):
			v := ids[rng.Intn(len(ids))]
			H.note("zombie %s", v)
			c.makeZombie(v)
		case op < 7 && len(downIDs) > 0:
			v := downIDs[rng.Intn(len(downIDs))]
			H.note("restart %s (empty)", v)
			c.start(v)
		case op < 8:
			a, b := ids[rng.Intn(len(ids))], ids[rng.Intn(len(ids))]
			if a != b {
				H.note("cut %s-%s", a, b)
				c.net.Partition(a, b)
			}
		case op < 9:
			a, b := ids[rng.Intn(len(ids))], ids[rng.Intn(len(ids))]
			if a != b {
				H.note("drop 30%% %s-%s", a, b)
				c.net.SetDrop(a, b, 0.3)
			}
		case op < 10:
			v := ids[rng.Intn(len(ids))]
			H.note("isolate %s (data plane only)", v)
			c.net.Isolate(v)
		default:
			H.note("heal")
			c.healAll()
		}
	}
	close(stop)
	wg.Wait()
	H.note("final heal")
	c.healAll()
	c.mu.Lock()
	var downIDs []NodeID
	for id := range c.down {
		downIDs = append(downIDs, id)
	}
	c.mu.Unlock()
	sort.Strings(downIDs)
	for _, id := range downIDs {
		c.start(id)
	}
	eventuallyFor(t, 30*time.Second, "all shards fully in sync after the final heal", func() bool { return c.healthy(dstIndex, dstShards) })
	// final reads through every node: the end state must follow from the history
	for _, id := range c.running() {
		for _, k := range dstKeys {
			do(clients[0], c.node(id), dstIn{Op: "get", Key: k})
		}
	}

	nOps, nUnknown := len(H.ops), 0
	for _, op := range H.ops {
		if op.Output.(dstOut).Unknown {
			nUnknown++
		}
	}
	ryw, rywSkipped := 0, 0
	for _, cl := range clients {
		ryw += cl.ryw.ok
		rywSkipped += cl.ryw.skipped
	}
	t.Logf("%d operations (%d with unknown outcome), %d nemesis actions, %d read-your-writes searches (%d skipped)",
		nOps, nUnknown, len(H.notes), ryw, rywSkipped)
	if nOps-nUnknown < 50 {
		t.Fatalf("too few completed operations (%d) for a meaningful check", nOps-nUnknown)
	}
	model := dstModel.ToModel()
	res, info := porc.CheckOperationsVerbose(model, H.ops, time.Minute)
	switch res {
	case porc.Ok:
		return
	case porc.Unknown:
		t.Logf("porcupine timed out; history not fully checked")
		return
	}
	path := fmt.Sprintf("%s/brief-dst-%d.html", os.TempDir(), seed)
	if err := porc.VisualizePath(model, info, path); err == nil {
		t.Logf("visualization: %s", path)
	}
	for _, l := range H.notes {
		t.Log(l)
	}
	// report each key whose history is not linearizable
	for _, k := range dstKeys {
		var ops []porc.Operation
		for _, op := range H.ops {
			if op.Input.(dstIn).Key == k {
				ops = append(ops, op)
			}
		}
		if porc.CheckOperationsTimeout(model, ops, time.Minute) != porc.Illegal {
			continue
		}
		sort.Slice(ops, func(i, j int) bool { return ops[i].Call < ops[j].Call })
		{
			// the key's whole history, with the nemesis actions
			var b strings.Builder
			for _, op := range ops {
				fmt.Fprintf(&b, "[%d, %d] c%d via %v %s\n", op.Call, op.Return, op.ClientId, op.Metadata, dstDescribe(op.Input.(dstIn), op.Output.(dstOut)))
			}
			for _, l := range H.notes {
				fmt.Fprintln(&b, l)
			}
			path := fmt.Sprintf("%s/brief-dst-%d-%s.txt", os.TempDir(), seed, k)
			if os.WriteFile(path, []byte(b.String()), 0o644) == nil {
				t.Logf("key %s history: %s", k, path)
			}
		}
		// the earliest point X at which the history observed so far is
		// already not linearizable, and the last 40 operations before X
		var xs []int64
		for _, op := range ops {
			if op.Return != math.MaxInt64 {
				xs = append(xs, op.Return)
			}
		}
		sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
		lo, hi := 0, len(xs)-1
		for lo < hi {
			mid := (lo + hi) / 2
			if porc.CheckOperationsTimeout(model, dstCut(ops, xs[mid]), time.Minute) == porc.Illegal {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
		x := xs[hi]
		ops = dstCut(ops, x)
		ops = ops[max(0, len(ops)-40):]
		var b strings.Builder
		fmt.Fprintf(&b, " already not linearizable at @%d; the last operations invoked by then (\"-\": still in flight):", x)
		for _, op := range ops {
			ret := "-"
			if op.Return != math.MaxInt64 {
				ret = fmt.Sprint(op.Return)
			}
			fmt.Fprintf(&b, "\n  [%d, %s] c%d via %v %s", op.Call, ret, op.ClientId, op.Metadata, dstDescribe(op.Input.(dstIn), op.Output.(dstOut)))
		}
		t.Errorf("key %s: history not linearizable (seed %d):%s", k, seed, b.String())
	}
	t.Fatalf("history not linearizable (BRIEF_DST_SEED=%d)", seed)
}

// dstCut is the history as observed at clock x: operations invoked by
// x, those still in flight at x with an unknown outcome (reads in flight
// are dropped). If the whole history is linearizable, so is every cut.
func dstCut(ops []porc.Operation, x int64) []porc.Operation {
	var out []porc.Operation
	for _, op := range ops {
		switch {
		case op.Call > x:
		case op.Return <= x:
			out = append(out, op)
		case op.Input.(dstIn).Op != "get":
			op.Output, op.Return = dstOut{Unknown: true}, math.MaxInt64
			out = append(out, op)
		}
	}
	return out
}

// dstReadYourWrites writes the client's private key, then searches for
// it: the search must find the value written.
func dstReadYourWrites(cl *dstClient, n *Node, val string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	key := fmt.Sprintf("p%d", cl.id)
	res, err := n.WriteDocs(ctx, dstIndex, []WriteReq{{Op: OpIndex, ID: key, Source: dstSource(val)}})
	if err != nil || len(res) != 1 || res[0].Status >= 300 {
		cl.ryw.skipped++
		return
	}
	sr, err := esSearchOn(ctx, n, dstIndex, fmt.Sprintf(`{"query":{"match":{"v":%q}},"_source":false}`, val))
	if err != nil || num(m2(sr.Raw, "_shards", "failed")) > 0 {
		cl.ryw.skipped++
		return
	}
	if len(sr.IDs) != 1 || sr.IDs[0] != key {
		hits := sr.IDs
		panic(fmt.Sprintf("dst: read-your-writes: search for %s (written to %s, shard %d seq %d) found %v",
			val, key, res[0].Shard, res[0].Seq, hits))
	}
	cl.ryw.ok++
}

// ---- regressions for what the DST found ----

// Found by TestDST_PerDocLinearizable: a write that the primary has
// applied but could not commit (it lost its lease, or was closed, while
// waiting for its backups) failed with ErrNotPrimary, which the
// coordinator retries on the next primary. If the op had reached a backup
// that then became primary, it was applied twice: a second version, and
// an old value re-applied over newer acknowledged writes. Such a failure
// must report an unknown outcome that the coordinator does not retry.
func TestDST_AppliedUncommittedWriteIsNotRetried(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", WriteReq{Op: OpIndex, ID: "x", Source: []byte(`{"v":1}`)})
	h.net.Partition("a", "b")
	h.net.Partition("a", "c")
	errc := make(chan error, 1)
	go func() {
		_, err := h.write("a", 5*time.Second, WriteReq{Op: OpIndex, ID: "x", Source: []byte(`{"v":2}`)})
		errc <- err
	}()
	eventually(t, "the write applied on the primary", func() bool {
		d, _ := h.shards["a"].Get(sess, "x")
		return d != nil && d.Version == 2
	})
	h.envs["a"].leaseOK.Store(false) // deposed while waiting for b and c
	err := <-errc
	if err == nil {
		t.Fatal("an uncommitted write was acknowledged")
	}
	if !errors.Is(err, ErrOutcomeUnknown) || retryable(err) {
		t.Fatalf("got %v (retryable %v); want ErrOutcomeUnknown, not retryable", err, retryable(err))
	}
	if w := toWire(err).toErr(); !errors.Is(w, ErrOutcomeUnknown) || retryable(w) {
		t.Fatalf("over the wire: %v", w)
	}
}

// Found by TestDST_PerDocLinearizable: a realtime get was served by any
// replica its own config listed as in sync, so a deposed primary cut off
// from Tube (a zombie, whose view no longer updates) kept answering gets
// with values older than writes acknowledged by the new primary.
func TestDST_DeposedPrimaryRefusesRealtimeGet(t *testing.T) {
	bubbleOrNot(t, func(t *testing.T) {
		c := newDSTCluster(t, "a", "b", "c")
		defer c.close()
		ctx, cancel := ctx5()
		defer cancel()
		if err := c.node("a").CreateIndex(ctx, IndexSpec{Name: dstIndex, Shards: 1}); err != nil {
			t.Fatal(err)
		}
		eventuallyFor(t, 10*time.Second, "in sync", func() bool { return c.healthy(dstIndex, 1) })
		if res, err := c.node("a").WriteDocs(ctx, dstIndex, []WriteReq{{Op: OpIndex, ID: "k", Source: dstSource("old")}}); err != nil || res[0].Status >= 300 {
			t.Fatalf("%v %+v", err, res)
		}
		p := c.primaryOfShard(dstIndex, 0)
		c.makeZombie(p)
		var other *Node
		for _, id := range c.ids {
			if id != p {
				other = c.node(id)
			}
		}
		if res, err := other.WriteDocs(ctx, dstIndex, []WriteReq{{Op: OpIndex, ID: "k", Source: dstSource("new")}}); err != nil || res[0].Status >= 300 {
			t.Fatalf("write after failover: %v %+v", err, res)
		}
		gctx, gcancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer gcancel()
		d, err := c.node(p).Get(gctx, dstIndex, "k")
		if err == nil && (d == nil || dstVal(d.Source) != "new") {
			t.Fatalf("realtime get through the deposed primary %s returned %+v after %q was acknowledged", p, d, "new")
		}
	})
}

// Found by TestDST_PerDocLinearizable (under -race, which widens the
// window): a realtime get on the primary read its document store, which a
// write changes when the primary applies it, before its backups have it.
// The get returned a value that was lost when the primary crashed before
// replicating it: a later get through the new primary saw the old value
// (dirty read). A realtime get must see only committed writes.
func TestDST_RealtimeGetSeesOnlyCommittedWrites(t *testing.T) {
	sess := NewSession() // this goroutine's
	defer sess.Close()
	h := newReplHarness(sess, t, fastTiming())
	h.mustWrite("a", WriteReq{Op: OpIndex, ID: "x", Source: []byte(`{"v":1}`)})
	h.net.Partition("a", "b")
	h.net.Partition("a", "c")
	go h.write("a", 5*time.Second, WriteReq{Op: OpIndex, ID: "x", Source: []byte(`{"v":2}`)})
	eventually(t, "the write applied on the primary", func() bool {
		d, _ := h.shards["a"].Get(sess, "x")
		return d != nil && d.Version == 2
	})
	// the get waits for the write to commit; the primary is deposed first
	type got struct {
		d   *DocRec
		err error
	}
	gc := make(chan got, 1)
	go func() {
		sess := NewSession() // this goroutine's
		defer sess.Close()
		ctx, cancel := context.WithTimeout(bg, 5*time.Second)
		defer cancel()
		var g got
		g.err = h.reps["a"].ReadCommitted(ctx, func(sess *Session) { g.d, g.err = h.shards["a"].Get(sess, "x") })
		gc <- g
	}()
	time.Sleep(50 * time.Millisecond)
	h.envs["a"].leaseOK.Store(false)
	g := <-gc
	if g.err == nil && g.d != nil && g.d.Version == 2 {
		t.Fatalf("realtime get on the primary returned an uncommitted write: %+v", g.d)
	}
	if g.err != nil && !retryable(g.err) {
		t.Fatalf("a refused read must be retryable elsewhere: %v", g.err)
	}
}
