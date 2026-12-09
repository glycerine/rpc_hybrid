package brief

import (
	"path/filepath"
	"reflect"
	"testing"
)

// The rules of requests.go, on one shard: tla/BriefRequestIds.tla has a
// switch for each, and a trace of what goes wrong without it.

const (
	clientA = "client-aaaaaaaaaaaaaaaaa"
	clientB = "client-bbbbbbbbbbbbbbbbb"
)

// named applies reqs on s as one request of client: serials first and
// up, with the client's floor and the request's token.
func named(t *testing.T, s *Shard, term int64, client string, first, floor, since uint64, reqs ...WriteReq) (*writeBatch, []OpRec) {
	t.Helper()
	for i := range reqs {
		reqs[i].Serial = first + uint64(i)
	}
	b := &writeBatch{client: client, floor: floor, since: since, uuid: s.Meta().UUID, reqs: reqs}
	ops, err := s.ApplyBatches(term, []*writeBatch{b})
	if err != nil {
		t.Fatal(err)
	}
	return b, ops
}

func create(id string, kv ...string) WriteReq {
	return WriteReq{Op: OpCreate, ID: id, Source: src(kv...)}
}

func hasName(t *testing.T, s *Shard, client string, serial uint64) bool {
	t.Helper()
	n, err := getName(s.db, client, serial)
	if err != nil {
		t.Fatal(err)
	}
	return n != nil
}

// A write whose name the shard has kept is not applied a second time,
// and its answer is the one it got.
func TestNames_SecondTryIsAnsweredNotApplied(t *testing.T) {
	s := memShard(t)
	b1, ops := named(t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"), WriteReq{Op: OpIndex, ID: "b", Source: src("v", "1")})
	if len(ops) != 2 || b1.res[0].Status != 201 || b1.res[1].Status != 201 {
		t.Fatalf("first try: %d ops, %+v", len(ops), b1.res)
	}
	if ops[0].Client != clientA || ops[0].Serial != 1 || ops[1].Serial != 2 {
		t.Fatalf("the ops do not carry their names: %+v %+v", ops[0], ops[1])
	}
	// another client's write to b in between
	mustApply(t, s, 1, WriteReq{Op: OpIndex, ID: "b", Source: src("v", "2")})
	b2, ops := named(t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"), WriteReq{Op: OpIndex, ID: "b", Source: src("v", "1")})
	if len(ops) != 0 || s.Meta().LCP != 3 {
		t.Fatalf("the second try was applied: %d ops, LCP %d", len(ops), s.Meta().LCP)
	}
	if !reflect.DeepEqual(b1.res, b2.res) {
		t.Fatalf("the second try's answer %+v is not the first's %+v", b2.res, b1.res)
	}
	if d, _ := s.Get("b"); d == nil || d.Version != 2 || string(d.Source) != string(src("v", "2")) {
		t.Fatalf("the other client's write did not stay: %+v", d)
	}
	// a delete answers "deleted" the second time too
	b3, _ := named(t, s, 1, clientA, 3, 3, 0, del("a"))
	b4, ops := named(t, s, 1, clientA, 3, 3, 0, del("a"))
	if b3.res[0].Result != ResultDeleted || len(ops) != 0 || !reflect.DeepEqual(b3.res, b4.res) {
		t.Fatalf("delete: first %+v, second %+v (%d ops)", b3.res, b4.res, len(ops))
	}
}

// A backup keeps the names of the ops it takes: as the next primary it
// answers a second try from them.
func TestNames_BackupKeepsTheNamesOfTheOpsItTakes(t *testing.T) {
	p, bk := memShard(t), memShard(t)
	b1, ops := named(t, p, 1, clientA, 7, 7, 0, create("a", "v", "1"))
	if err := bk.ApplyReplica(1, ops, 0); err != nil {
		t.Fatal(err)
	}
	b2, ops := named(t, bk, 2, clientA, 7, 7, 0, create("a", "v", "1"))
	if len(ops) != 0 || !reflect.DeepEqual(b1.res, b2.res) {
		t.Fatalf("the next primary applied the write again, or answers otherwise: %d ops, %+v, want %+v", len(ops), b2.res, b1.res)
	}
}

// A backup's stored floor may be above its primary's: it came with an
// op the backup rolled back, and a floor is not rolled back. The
// primary then lets a stray try through that the backup would have
// refused. The backup takes the op and keeps its name, and the next
// floor drops that name with the others under it.
func TestNames_FloorDropsANameUnderTheStoredFloor(t *testing.T) {
	bk := memShard(t)
	// term 1: an op with floor 10, which the next primary does not have
	_, ops := named(t, bk, 1, clientA, 10, 10, 0, create("a", "v", "1"))
	if len(ops) != 1 {
		t.Fatal("premise")
	}
	if err := bk.Resync(2, 1, nil, 0); err != nil {
		t.Fatal(err)
	}
	// term 2: the primary, whose floor for the client is 0, took a stray
	// try of serial 7, and then a write with floor 12
	stray := OpRec{Seq: 1, Term: 2, Kind: KindIndex, DocID: "s", Version: 1, Source: src("v", "1"), Client: clientA, Serial: 7, Floor: 7}
	if err := bk.ApplyReplica(2, []OpRec{stray}, 0); err != nil {
		t.Fatal(err)
	}
	if !hasName(t, bk, clientA, 7) {
		t.Fatal("the backup did not keep the name of an op it took")
	}
	next := OpRec{Seq: 2, Term: 2, Kind: KindIndex, DocID: "n", Version: 1, Source: src("v", "1"), Client: clientA, Serial: 12, Floor: 12}
	if err := bk.ApplyReplica(2, []OpRec{next}, 0); err != nil {
		t.Fatal(err)
	}
	if hasName(t, bk, clientA, 7) || !hasName(t, bk, clientA, 12) {
		t.Fatalf("after floor 12: name of serial 7 kept %v (want dropped), of serial 12 kept %v (want kept)", hasName(t, bk, clientA, 7), hasName(t, bk, clientA, 12))
	}
}

// An op that is rolled back takes its name with it: the write was not
// acknowledged, and it is new to the next primary's log.
func TestNames_NameGoesWithItsRolledBackOp(t *testing.T) {
	s := memShard(t)
	named(t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	if err := s.Resync(2, 1, nil, 0); err != nil { // the term-2 primary has no op
		t.Fatal(err)
	}
	if d, _ := s.Get("a"); d != nil || hasName(t, s, clientA, 1) {
		t.Fatalf("after the rollback: doc %v, name kept %v", d, hasName(t, s, clientA, 1))
	}
	b, ops := named(t, s, 3, clientA, 1, 1, 0, create("a", "v", "1"))
	if len(ops) != 1 || b.res[0].Status != 201 {
		t.Fatalf("the write was rolled back, and sent again it is not applied: %d ops, %+v", len(ops), b.res)
	}
}

// The floor: the client is done with the serials under it. Their names
// go, and a stray try of one of them is refused, with all that came in
// its request.
func TestNames_FloorDropsNamesAndRefusesAStrayTry(t *testing.T) {
	s := memShard(t)
	named(t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	named(t, s, 1, clientA, 2, 2, 0, create("b", "v", "1")) // done with serial 1
	if hasName(t, s, clientA, 1) || !hasName(t, s, clientA, 2) {
		t.Fatalf("names kept: serial 1 %v (want dropped), serial 2 %v (want kept)", hasName(t, s, clientA, 1), hasName(t, s, clientA, 2))
	}
	mustApply(t, s, 1, del("a")) // so that a second apply of serial 1 would show
	b, ops := named(t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	if !b.stale || len(ops) != 0 {
		t.Fatalf("a stray try of a serial under the floor: stale %v, %d ops; want refused", b.stale, len(ops))
	}
	// refused whole: a write with it that is new is not applied either
	b = &writeBatch{client: clientA, floor: 2, uuid: s.Meta().UUID, reqs: []WriteReq{create("a", "v", "1"), create("c", "v", "1")}}
	b.reqs[0].Serial, b.reqs[1].Serial = 1, 3
	ops, err := s.ApplyBatches(1, []*writeBatch{b})
	if err != nil || !b.stale || len(ops) != 0 {
		t.Fatalf("a request with a stray write: stale %v, %d ops, %v; want all of it refused", b.stale, len(ops), err)
	}
	if d, _ := s.Get("c"); d != nil {
		t.Fatal("a write of a refused request was applied")
	}
	// serial 2 is still answered
	b, ops = named(t, s, 1, clientA, 2, 2, 0, create("b", "v", "1"))
	if b.stale || len(ops) != 0 || b.res[0].Status != 201 {
		t.Fatalf("second try of serial 2: stale %v, %d ops, %+v", b.stale, len(ops), b.res)
	}
}

// A client that stopped is forgotten once its last op is KeepWriterOps
// behind the GCP. A try of one of its writes is then refused by its
// token, which is from before the shard forgot; a write with a token
// from after is taken.
func TestNames_ForgottenClientIsRefusedByItsToken(t *testing.T) {
	s, err := OpenShard(ShardConfig{Key: ShardKey{"idx", 0}, UUID: "u1", KeepWriterOps: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	named(t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	for i := 0; i < 9; i++ {
		mustApply(t, s, 1, WriteReq{Op: OpIndex, ID: "x", Source: src("v", "1")})
	}
	s.SetGCP(10)
	if err := s.Truncate(10); err != nil {
		t.Fatal(err)
	}
	if low := s.Meta().ReqLow; low != 8 || hasName(t, s, clientA, 1) {
		t.Fatalf("ReqLow %d (want 8), name of the forgotten client kept: %v", low, hasName(t, s, clientA, 1))
	}
	mustApply(t, s, 1, del("a")) // so that a second apply would show
	b, ops := named(t, s, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	if !b.stale || len(ops) != 0 {
		t.Fatalf("a try of a forgotten client's write, with its old token: stale %v, %d ops; want refused", b.stale, len(ops))
	}
	// one position under ReqLow-1 is too old, ReqLow-1 is not
	if b, _ := named(t, s, 1, clientB, 1, 1, 6, create("b", "v", "1")); !b.stale {
		t.Fatal("a token under ReqLow-1 was taken")
	}
	if b, ops := named(t, s, 1, clientB, 2, 2, 7, create("b", "v", "1")); b.stale || len(ops) != 1 {
		t.Fatalf("a token at ReqLow-1 was refused: stale %v, %d ops", b.stale, len(ops))
	}
	// a token of another incarnation of the shard says nothing here
	b = &writeBatch{client: clientB, floor: 3, since: 100, uuid: "u0", reqs: []WriteReq{create("c", "v", "1")}}
	b.reqs[0].Serial = 3
	if ops, err := s.ApplyBatches(1, []*writeBatch{b}); err != nil || !b.stale || len(ops) != 0 {
		t.Fatalf("a token of another incarnation: stale %v, %d ops, %v", b.stale, len(ops), err)
	}
}

// A copy by pages brings the documents, and the ops above the giver's
// GCP with their names. The taker has no name of an op below, and
// refuses a write whose token is from before the copy's start.
func TestNames_CopyByPagesForgetsBelowItsStart(t *testing.T) {
	g, tk := memShard(t), memShard(t)
	named(t, g, 1, clientA, 1, 1, 0, create("a", "v", "1"))
	g.SetGCP(1)
	named(t, g, 1, clientB, 1, 1, 0, create("b", "v", "1")) // above the GCP
	if err := tk.ResetForCopy(); err != nil {
		t.Fatal(err)
	}
	docs, _, err := g.DocPage("", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tk.InstallDocs(docs); err != nil {
		t.Fatal(err)
	}
	above, err := g.OpsFrom(2, 10, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := tk.FinishCopy(2, 1, 1, above); err != nil {
		t.Fatal(err)
	}
	if low := tk.Meta().ReqLow; low != 2 {
		t.Fatalf("ReqLow %d after a copy that began at GCP 1; want 2", low)
	}
	mustApply(t, tk, 2, del("a")) // so that a second apply would show
	if b, ops := named(t, tk, 2, clientA, 1, 1, 0, create("a", "v", "1")); !b.stale || len(ops) != 0 {
		t.Fatalf("the taker has no name of the write below the copy's start, and took it for new: stale %v, %d ops", b.stale, len(ops))
	}
	// the op above the GCP came with its name
	if b, ops := named(t, tk, 2, clientB, 1, 1, 0, create("b", "v", "1")); b.stale || len(ops) != 0 || b.res[0].Status != 201 {
		t.Fatalf("second try of the write above the GCP: stale %v, %d ops, %+v", b.stale, len(ops), b.res)
	}
	// a write with a token from the copy's start on is taken
	if b, ops := named(t, tk, 2, clientA, 2, 2, 1, create("c", "v", "1")); b.stale || len(ops) != 1 {
		t.Fatalf("a write with a token at the copy's start: stale %v, %d ops", b.stale, len(ops))
	}
}

// A copy by files brings the store, and the names in it.
func TestNames_CopyByFilesBringsTheNames(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	g := diskShard(t, filepath.Join(root, "giver"), "u1")
	defer g.Close()
	b1, _ := named(t, g, 3, clientA, 1, 1, 0, create("a", "v", "1"))
	view := filepath.Join(root, "view")
	img, err := g.SnapshotDocs(view)
	if err != nil {
		t.Fatal(err)
	}
	tk := diskShard(t, filepath.Join(root, "taker"), "u1")
	defer tk.Close()
	staging, err := tk.StageDocStore()
	if err != nil {
		t.Fatal(err)
	}
	copyTree(t, view, staging)
	if err := img.End(); err != nil {
		t.Fatal(err)
	}
	if _, err := tk.InstallDocStore(staging, 3, img.LCP, img.LCP); err != nil {
		t.Fatal(err)
	}
	b2, ops := named(t, tk, 4, clientA, 1, 1, 0, create("a", "v", "1"))
	if b2.stale || len(ops) != 0 || !reflect.DeepEqual(b1.res, b2.res) {
		t.Fatalf("after a copy by files: stale %v, %d ops, %+v; want the first answer %+v", b2.stale, len(ops), b2.res, b1.res)
	}
}

// A client id goes into store keys: one that could not is refused.
func TestNames_BadClientID(t *testing.T) {
	s := memShard(t)
	for _, c := range []string{"short", "has/a/slash/in/it/somewhere", "has space in it somewhere"} {
		b := &writeBatch{client: c, uuid: "u1", reqs: []WriteReq{create("a", "v", "1")}}
		b.reqs[0].Serial = 1
		ops, err := s.ApplyBatches(1, []*writeBatch{b})
		if err != nil || len(ops) != 0 || b.res[0].Status != 400 {
			t.Fatalf("client id %q: %d ops, %+v, %v", c, len(ops), b.res, err)
		}
	}
}

// The coordinator's side: serials are never given twice, the floor is
// the first serial of the oldest request still being sent to the
// shard, and the token is the highest committed seq it was told.
func TestNames_CoordinatorSerialsFloorAndToken(t *testing.T) {
	w := newWriteNames()
	if !validClient(w.id) || w.id == newWriteNames().id {
		t.Fatalf("client id %q", w.id)
	}
	k, other := ShardKey{"i", 0}, ShardKey{"i", 1}
	a, uuid, since := w.begin(k, "u1", 3)
	if a != 1 || uuid != "u1" || since != 0 {
		t.Fatalf("first request: serial %d, token %s/%d", a, uuid, since)
	}
	o, _, _ := w.begin(other, "u1", 2)
	b, _, _ := w.begin(k, "u1", 1)
	if o != 4 || b != 6 {
		t.Fatalf("serials %d, %d; want 4, 6", o, b)
	}
	if f := w.floor(k); f != a {
		t.Fatalf("floor %d with the request at %d still being sent", f, a)
	}
	w.end(k, a)
	if f := w.floor(k); f != b {
		t.Fatalf("floor %d; want %d, the oldest request still being sent to the shard", f, b)
	}
	w.end(k, b)
	if f := w.floor(k); f != 7 {
		t.Fatalf("floor %d with nothing being sent; want the next serial, 7", f)
	}
	w.learn(k, "u1", 40)
	w.learn(k, "u1", 30)
	if _, uuid, since := w.begin(k, "u1", 1); uuid != "u1" || since != 40 {
		t.Fatalf("token %s/%d; want u1/40", uuid, since)
	}
	// the index was made anew: the old token says nothing about it
	if _, uuid, since := w.begin(k, "u2", 1); uuid != "u2" || since != 0 {
		t.Fatalf("token %s/%d for a new incarnation; want u2/0", uuid, since)
	}
	// a primary of a newer incarnation than this node's placement names
	// gave a token: it stands while the placement is behind, and when
	// the placement catches up
	w.learn(k, "u3", 9)
	if _, uuid, since := w.begin(k, "u2", 1); uuid != "u3" || since != 9 {
		t.Fatalf("token %s/%d with the placement behind; want the primary's, u3/9", uuid, since)
	}
	if _, uuid, since := w.begin(k, "u3", 1); uuid != "u3" || since != 9 {
		t.Fatalf("token %s/%d once the placement caught up; want u3/9", uuid, since)
	}
}
