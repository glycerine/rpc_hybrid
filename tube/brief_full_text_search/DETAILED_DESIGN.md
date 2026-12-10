# Brief: detailed sub-system design

Companion to [ARCHITECTURE.md](ARCHITECTURE.md). ARCHITECTURE.md says *what*
and *why*; this file says *how*, sub-system by sub-system, records the
decisions taken while implementing, and specifies the unit tests that pin
the behavior down.

Progress markers: `TODO` not started · `WIP` in progress · `DONE`
implemented and its behavioral tests pass · `FIXED` a defect found (by
TLC, a test, or review) and corrected · `DEFERRED` consciously left for
later.

Development method (BDD), per sub-system:

1. **Specify**: write behavioral unit tests first (`Test<Subsystem>_<Behavior>`),
   in Given/When/Then style comments, against the API in this document.
2. **Implement** until they pass.
3. **Test drive**: extend coverage with edge cases, failure injection and
   randomized (seeded, deterministic) tests until the sub-system is covered
   comprehensively. Record the added cases here.

Test suite budget: the whole `go test ./tube/brief_full_text_search/...`
must stay fast (target < 20 s, `-race` < 60 s). Unit tests use the
in-memory control plane, the in-memory transport, yogadb `NoDisk`, and
in-memory scorch (`path == ""`). Only a handful of tests touch disk or
real rpc_hybrid sockets.

---

## 0. Status board

| # | Sub-system | File(s) | Behavioral tests | Test drive | Status |
|---|---|---|---|---|---|
| M | TLA+ model of shard replication | `tla/BriefReplication.tla` | TLC: safety invariants (§1.3) | TLC configs `StaleController`, lease fencing | DONE (§1.3) |
| M2 | TLA+ model of the index lifecycle (planner + CAS appliers) | `tla/BriefPlacement.tla` | TLC: `ReadyIsServable`, `SingleHome`, `MapIsLive`; liveness `CreateCompletes`, `DeleteCompletes` (§1.4) | racing and stale controllers that stop between CASes; **found 3 bugs** in the appliers, FIXED (§16) | DONE (§1.4) |
| 1 | Routing and copyset placement (pure) | `routing.go`, `copyset.go` | `routing_test.go`, `copyset_test.go` | `TestBuildCopysets_RandomClustersProperty`, loss-probability table | DONE |
| 2 | Control-plane records and store | `records.go`, `ctlplane.go`, `memctl.go` | `ctlplane_test.go`, `records_test.go` | fault injection; one conformance suite, including concurrency drives (6 racing creates -> 1 winner; 32 racing increments -> none lost), run against Mem, File and a real 3-node Tube cluster (`tubectl_test.go`) | DONE |
| 3 | Shard storage: yogadb doc store + oplog + bleve indexer | `shard.go` | `shard_test.go` | `shard_drive_test.go` (random ops vs. a model, random divergence then resync, large docs, strange ids, use-after-close) | DONE |
| 4 | Transport | `transport.go`, `rpctransport.go` | `transport_test.go`, `rpctransport_test.go` | partitions, drops, cancel; a full cluster over TCP | DONE |
| 5 | Replication: primary pumps, backup apply, resync, copy, shrink/join | `replication.go` | `replication_test.go` | chaos drive (12); a mutation check of the ack rule | DONE |
| 6 | Node: replica lifecycle, placement cache, RPC handlers | `node.go` | `cluster_test.go` | chaos drive (12): restarts on the same data dir | DONE |
| 7 | Controller: lease, planner (pure), reconcile loop | `controller.go`, `planner.go` | `planner_test.go`, `controller_test.go`, `placement_race_test.go` | `planner_drive_test.go` (random histories: safety per action, invariants, convergence; **found 2 bugs**, §16); `placement_race_test.go` replays the 3 TLC counterexamples of §1.4 | DONE |
| 8 | Coordinator: routing, bulk, get, scatter-gather search, fetch | `coordinator.go` | `cluster_test.go` | `TestCluster_SearchMatchesSingleIndexOracle`; chaos drive's search-equals-primaries check | DONE |
| 9 | HTTP API + web demo page | `httpapi.go`, `webdemo.go`, `webdemo.html` | `httpapi_test.go`, `webdemo_test.go` | `httpapi_drive_test.go` (30 malformed or edge requests -> 4xx and never 5xx; optimistic concurrency; random ops vs. a model) | DONE |
| 10 | Tube bindings: control plane over Tube KV, membership from RMember | `tubectl.go`, `tubemember.go` | `tubectl_test.go` | the conformance suite on a real Tube cluster via a follower; lease-grant ordering | DONE |
| 11 | `tube/cmd/brief`: `serve`, `admin`, `webdemo` | `tube/cmd/brief/`, `local.go`, `sample.go` | `cmd/brief/main_test.go`, `local_test.go` | every command against live local clusters; an on-disk restart; a live run on a real Tube cluster with kill -9 failover and rejoin (§17) | DONE |
| 12 | Cluster chaos test drive (cross-cutting: 5, 6, 8, 13) | `chaos_test.go` | — | `TestChaos_NoAckedWriteLost`: 12/12 soak runs under `-race`; validated by a mutant (§13.8) | DONE |
| 13 | File-level shard copy via storesync/jsync (§15) | `filecopy.go` | `filecopy_test.go` | concurrent ingest, an injected push failure, a second-outage delta; a livelock found and FIXED (§15.3) | DONE |
| 14 | Shard moves: rebalance onto new copysets, drain a node, `no_spare: shrink` (ARCHITECTURE §9.4-9.5) | `planner.go`, `controller.go`, `replication.go` | `move_test.go` and the planner tests (§19) | TLC `Move`, `MoveOverlap` complete with no error (§1) | DONE |
| 15 | Shard split 2^k -> 2^(k+1) (`_split`, ARCHITECTURE §9.6, §22) | `split.go`, `split_wire.go` | `split_test.go` | 2→4 and 1→8 exact, with routing; the seeding node killed mid-copy; an abandoned request resumed; TLC `BriefSplit_TRUE` complete with no error, `BriefSplit_FALSE` (no GCP = LCP guard) violates `ChildNoPhantom` (§22.7) | DONE |
| 16 | Snapshots and restore (`_snapshot`, ARCHITECTURE §10, §21) | `snapshot.go`, `snapshot_http.go`, `snapshot_wire.go` | `snapshot_test.go` | TLC `BriefSnapshot` complete with no error; its five bug configs each violate their invariant (§21.8) | DONE |
| 17 | Search: point-in-time + `search_after`, global-BM25 pre-search (DFS) | `es_scan.go`, `es_search.go`, `shard.go` (op-log pins) | `es_search2_test.go` (`TestES_PointInTime`) | PIT isolation under adds, deletes and updates; `_shard_doc` paging exactly once; close → 404; `TestES_DFS`: 4-shard DFS scores equal 1-shard scores | DONE |
| 18 | Elasticsearch dialect, built for Kibana 9.5.0; **no longer a goal**, superseded by row 19 | `es_*.go` (shared with row 19) | `es_*_test.go`, `test_vectors/search/`, Kibana replays | kept green as regression for the ES dialect and the shared code (§20.8, §20.10) | RETIRED (was DONE for T0-T4) |
| 19 | OpenSearch wire compatibility for OpenSearch-Dashboards (`OPENSEARCH_DASH_SPEC.md`, §20) | `es_*.go`, `os_*.go` | `os_*_test.go`, `test_vectors/replay/os_*.json` | real OSD (core and full image) reaches green on `brief serve`; boot compared with the real-OpenSearch capture; spec §9 all T0-T3 rows served; known differences in §20.10 | DONE |
| — | API sketch leftovers: `_cat/recovery`, `min_seqno`, `durability` setting, aggregations beyond facets, highlighting | `os_recovery.go`, `httpapi.go`, `shard.go` (`syncLoop`), `highlight.go`, `os_highlight.go` | `os_recovery_test.go`, `minseqno_test.go`, `durability_test.go`, `os_highlight_test.go` | `_cat/recovery` and translog settings as OpenSearch 3.10.1; read-your-writes by shard seqno; async durability syncs later; 27 highlight cases equal OpenSearch's unified highlighter; native `<mark>` fragments | DONE (aggregations under 18) |
| — | Deterministic simulation (`synctest` + simnet) and porcupine linearizability (ARCHITECTURE §1) | `replication.go` (`ReadCommitted`, `ServesPrimaryReads`, `ErrOutcomeUnknown`), `node.go` (`get`) | `dst_test.go` | 3 nodes, 4 clients, get/index/create/update/delete/CAS under crash/restart, primary failover, zombies, link cuts and drops; porcupine per-document model with versions; min_seqno read-your-writes; `BRIEF_DST_SEED`/`BRIEF_DST_SECS`; passes with and without `-tags synctest` and with `-race` | DONE |
| — | Idempotency-Key: a client's request sent again is applied once (§7.3d) | `idempotency.go`, `coordinator.go` (`bulkNamed`, `writeShardKeyed`, `keyToken`), `requests.go` (`WriteRPC.Base`, `OpProbe`), `es_doc.go` (`writeItemsOf`, `runItems`) | `idem_test.go`, `requests_test.go` | through the HTTP API of three nodes; each of ten rules taken out of the code fails a test, one of them only together with the shard's own check; TLC `tla/BriefRequestIds.tla` (`_Keyed*`): no write applied twice with the record's rules on, one with any off; Lean `proof/Brief/Keyed.lean`: a keyed request's steps are steps of the request id model | DONE |
| — | Request ids: a write a coordinator sends again is applied once (§7.3c) | `requests.go`, `shard.go` (`writeOp`, `rollbackAbove`), `replication.go` (`processBatch`), `coordinator.go` (`writeShard`) | `retry_test.go`, `requests_test.go` | TLC `tla/BriefRequestIds.tla`: no request applied twice with every rule on, a duplicate with any one off; Lean `proof/Brief/Requests.lean`: the same for any number of replicas, clients and requests; each rule taken out of the code fails a test | DONE |

Sub-system 12 had no row until now: the numbering jumped from 11 to 13.
It is the cluster-level chaos drive, which tests sub-systems 5, 6, 8 and
13 together. It was listed as pending work and is now DONE.

---

## 1. TLA+ model (`tla/BriefReplication.tla`)

### 1.1 Scope

One shard in one copyset of three nodes. Modeled: the Tube copyset record
(`rec`: term, primary, in-sync set) changed only by atomic CAS; each node's
possibly stale cached view; lease fencing (`alive`); durable per-node
operation logs (the doc store is a function of the log); a message set
that may delay, reorder, duplicate or drop; client writes; acks;
commit-on-all-in-sync; global checkpoint (GCP) piggybacking; primary-driven
in-sync shrink and join; controller failover and dead-backup removal;
crash and restart; and backup resynchronization on a new term.

Invariants checked: `TypeOK`, `NoAckedLoss` (every acked write is on every
replica of the recorded in-sync set), `CommittedPrefixAgrees` (acked writes
sit at the same seqno everywhere), `NoDuplicates`, `GcpIsCommitted`
(everything at or below any node's known GCP was acked, so it is a safe
rollback floor), `PrimaryComplete`.

### 1.2 Findings

- **FIXED (design)**: *naive resync loses acknowledged writes.* With
  `AtomicResync = FALSE` (a backup that sees a new term truncates its log
  to the known-committed point and waits for the primary to resend), TLC
  finds a 12-step trace violating `NoAckedLoss`: write 1 is acked by all
  three; the primary shrinks an in-sync set (term 2); the remaining backup
  receives the term-2 frame, truncates to `min(sf, its own gcp=0, len)`
  and so drops acked write 1; had the primary then died, the backup would
  be promoted without it. Fix adopted: **resync is one atomic step**:
  in a single yogadb transaction the backup rolls back its ops above
  `k = min(primary GCP, own GCP, own lcp)` *and* installs the primary's ops
  from `k+1` up to at least `min(own lcp, primary lcp)`. A backup never
  passes through a state in which it lacks an acked write.
- The rollback point `k` must include the backup's own GCP and lcp as
  well as the primary's GCP: a backup that was out of sync (e.g. a former
  primary holding unacked writes) can diverge *below* the new primary's
  GCP, but never below its own GCP (`GcpIsCommitted`).
- Terms are **per shard** (not per copyset, as ARCHITECTURE.md first said):
  the model is per shard, and a per-copyset term would force every shard of
  a copyset through resync whenever any one shard's configuration changed.
  The Tube record stays one record per copyset (one CAS), holding a
  term per shard.
- Results of the atomic design: see §1.3.

### 1.3 Runs

| Config | Result |
|---|---|
| `BriefReplication_FALSE.cfg` (3 nodes, 2 ops, terms ≤ 4, ≤ 6 msgs) | `NoAckedLoss` violated, depth 12, 15 s |
| `BriefReplication_TRUE.cfg` at terms ≤ 4, ≤ 6 msgs | timed out (no verdict) |
| `BriefReplication_TRUE.cfg` (3 nodes, 2 ops, terms ≤ 3, ≤ 5 msgs, lease fencing) | **No error.** 64,742,844 distinct states, complete, 7 min 58 s. FIXED: the atomic resync removes the acked-loss trace. |
| `BriefReplication_StaleController.cfg` (atomic resync, lease fencing OFF: a stale controller may fail over while the old primary still runs) | **No error.** 93,125,120 distinct states, depth 25, complete, 11 min 25 s. Safety does not depend on leases. |
| `BriefReplication_PageFloorBug.cfg` (truncation + file/page copy added after implementation; page copy sets the taker's floor at the copied LCP, as the code first did) | `FloorIsCommitted` violated at depth 7: a page-copied replica treats uncommitted ops as below its floor, keeps them across a failover and diverges. FIXED in `FinishCopy` (floor = GCP+1, ops above the GCP shipped in CopyEnd); Go regression `TestShard_PageCopyKeepsUncommittedOpsRollbackable`. |
| `BriefReplication_FileCopy3.cfg` (fixed copy protocol, file + page copy, truncation, ≤ 3 msgs) | **No error.** 224,169,966 distinct states, depth 25, complete, 32 min 48 s. |
| `BriefReplication_FileCopy.cfg` (same, ≤ 4 msgs) | No violation through depth 17 (513,075,798 distinct states, queue still growing at 303 M); stopped at the time limit, no complete verdict. |
| `BriefReplication_FileCopy4x1.cfg` (same, ≤ 4 msgs, 1 op) | **No error.** 90,655,504 distinct states, depth 25, complete, 11 min 29 s: the complete verdict at 4 messages, with one write. |
| `BriefReplication_Move.cfg` (shard move: new copyset joins, old members leave, §19) | **No error.** 316,736,252 distinct states, depth 27, complete. |
| `BriefReplication_MoveOverlap.cfg` (a move whose old and new copysets overlap) | **No error.** 398,398,296 distinct states, depth 27, complete, 37 min 01 s. |
| `BriefReplication_Block.cfg` (write block: `Block`, `BlockConfirm`, invariant `NoAckAfterBlock`, §20.6) | **No error.** 136,027,602 distinct states, depth 26, complete. |

Run any config with `tla/run_tlc.sh <cfg>`.

How to run (from `tla/`):

```
java -XX:+UseParallelGC -cp ../../modelcheck/tla2tools.jar tlc2.TLC \
     -workers 8 -deadlock -config BriefReplication_TRUE.cfg BriefReplication.tla
```

### 1.4 Index lifecycle model (`tla/BriefPlacement.tla`)

Process note: unlike §1.1-1.3, this model was written after the planner
and appliers were implemented (the goal's model-first order was missed
for this sub-system). It was checked against the code as built first,
and the code was changed only afterwards, test-first.

Scope: one index name, one shard, copysets `CS`, index incarnations
`UUIDs` (names are reused, UUIDs never). Records: catalog (state, UUID),
shard map (UUID, copyset), and the shard config on each copyset (absent
or the UUID it was made for). Each record is written by its own CAS; an
assign is map -> config(s) -> catalog ready, a delete is configs -> map
-> catalog. Controllers plan from a snapshot, may apply late (a stale
controller), and may stop between any two CASes. Lease fencing is not
modelled: the appliers' re-validation alone must be enough.

Properties: `ReadyIsServable` (a ready index has its own map and a
config where the map points), `SingleHome` (at most one copyset serves
the shard), `MapIsLive` (a ready index's map is its own); liveness
`CreateCompletes`, `DeleteCompletes` under weak fairness once
controllers stop failing.

| Config | Result |
|---|---|
| `BriefPlacement_FALSE.cfg` (the appliers as first written) | Three violations, all reproduced in Go first (`placement_race_test.go`, failing before the fix): (1) `ReadyIsServable`, depth 8: two controllers plan different copysets; one writes the map and stops, the other writes its own config and marks the index ready. (2) A delete planned for incarnation u1 and applied after the name was re-created as u2 deletes u2's configs and map. (3) `MapIsLive`, depth 13: a stale assign for u1 overwrites u2's map. |
| `BriefPlacement_TRUE.cfg` (fixed; 2 controllers, 2 copysets, 2 UUIDs) | **No error.** 5,941 distinct states, depth 26, complete. |
| `BriefPlacement_TRUE3.cfg` (fixed; 3 / 3 / 3) | **No error.** 16,409,623 distinct states, depth 57, complete, 56 s. |
| `BriefPlacement_Live.cfg` (fixed, liveness, 2 / 2 / 2) | **No error** once prunes are ordered before assigns in a plan (as `Plan` emits them). Without that order TLC found a livelock: controllers re-planning a doomed assign forever. |

The fix (§9): `ShardCfg.UUID`; assign writes the map only into an empty
slot and writes configs on the copysets of the stored map; delete
removes only its own incarnation's configs, map and catalog entry; the
planner prunes dead incarnations' maps and configs and misplaced
configs (`ActPruneMap`, `ActPrune`); reconcile and routing serve only a
config of the live incarnation on the copyset its map names.

---

## 2. Identifiers, encoding, routing (`routing.go`)

- `NodeID` = the Tube member name (`cfg.MyName`), stable across restarts.
  (The Tube PeerID changes per incarnation; we do not use it for placement.)
- `IndexName`: `[a-z0-9][a-z0-9_-]{0,63}`.
- `ShardKey{Index string; Shard int}`; printed `index/shard`.
- `ShardOf(routingKey string, shards int) int`: `shards` is a power of two
  `2^k`; result is the top `k` bits of the first 8 bytes of
  `blake3(routingKey)`. Splitting `s` gives children `2s`, `2s+1`
  (next bit), so no doc moves between unrelated shards.
- All control-plane records (`records.go`), data-plane messages and the
  records kept in yogadb (`wire.go`) are serialized with **greenpack**
  (`//go:generate greenpack`; `*_gen.go` are generated, never edited).
  Field ids (`zid`) are append-only so records stay readable across
  versions. Serialized fields use `string`, not the `NodeID` alias,
  which greenpack cannot resolve. Document bodies (`Source`) are the
  client's JSON bytes carried as `[]byte`; the HTTP API is JSON.

## 3. Copyset placement (`copyset.go`) — pure functions

```go
type NodeInfo struct { ID, Addr, HTTP, Domain string }

// BuildCopysets forms as many new copysets of size R as possible from
// spares, each spanning R distinct domains, leaving at least minSpares
// spares. Deterministic: same input, same output.
func BuildCopysets(spares []NodeInfo, R, minSpares int, nextID func() string) (made []CopysetRec, left []NodeInfo)

// PickReplacement chooses a spare for a failed member of cs: its domain
// must differ from the surviving members' domains; prefer the failed
// member's domain, then the domain with the most spares; tie → lowest ID.
func PickReplacement(cs *CopysetRec, failed NodeID, spares []NodeInfo, domains map[NodeID]string) (NodeInfo, bool)

// PickCopysetForShard returns the copyset with the least load
// (shard count), ties by ID; only Healthy or Degraded copysets qualify.
func PickCopysetForShard(css []*CopysetRec) *CopysetRec

// LossProbability: P(at least one replica set entirely inside f random
// failed nodes of N), with `sets` distinct replica sets of size R.
func LossProbability(N, R, f, sets int) float64
```

Greedy construction: repeatedly take the R domains with the most remaining
spares (ties by domain name), pop the lowest-ID spare of each, form a
copyset; stop when fewer than R domains have spares or the remaining
spare count would fall below `minSpares`. Nodes with empty `Domain` are each
their own domain (`"node:"+ID`), so a cluster without domain labels still
works.

## 4. Control plane (`records.go`, `ctlplane.go`, `memctl.go`, `tubectl.go`)

### 4.1 Interface

```go
type Versioned struct { Key string; Val []byte; Version int64 }
type ControlPlane interface {
    Get(ctx, table, key string) (Versioned, error)          // ErrNotFound
    // CAS writes val iff the record's current version == oldVersion
    // (0 = must not exist). Returns the new version. ErrCASConflict.
    CAS(ctx, table, key string, oldVersion int64, val []byte) (int64, error)
    Delete(ctx, table, key string, oldVersion int64) error
    List(ctx, table string) ([]Versioned, error)
}
```

`MemControlPlane` (tests, `brief serve -memonly`): a mutex-protected map,
with fault hooks: `FailNext(n)` makes the next n calls fail with
`ErrUnavailable`; a call counter per method (used by the Tube-quietness
tests).

`TubeControlPlane`: Tube session `Read`/`CAS(oldVersionCAS)`/`DeleteKey`/
`ReadPrefixRange` on tablespace tables. (§10)

### 4.2 Tables and records (`records.go`)

| Table | Key | Record |
|---|---|---|
| `brief-nodes` | node id | `NodeRec{ID, Addr, HTTP, Domain, Started}` written by each node at start (and when it changes) |
| `brief-catalog` | index name | `IndexMeta{Name, UUID, Shards, Replicas(R), Mapping json.RawMessage, State(creating/ready/deleting), Created}` ≤ 64 KiB |
| `brief-shardmap` | index name | `ShardMap{Index, UUID, Copyset []string}` (shard → copyset id) |
| `brief-copysets` | copyset id | `CopysetRec{ID, Members []NodeID, State, Shards map[string]*ShardCfg, Replacing *Replacement}` |
| `brief-ctl` | `leader` | `LeaseRec{Holder, Until, Epoch}` |
| `brief-ctl` | `version` | `{V int64}` bumped by every placement CAS (cheap staleness probe) |

```go
type ShardCfg struct {
    Term    int64
    Primary NodeID
    InSync  []NodeID // ⊆ Members; Primary ∈ InSync
}
```

Invariants enforced by `CopysetRec.Validate()` (and unit tested): members
distinct; R distinct domains (given the node table); for every shard
`Primary ∈ InSync ⊆ Members`, `Term ≥ 1`.

Record mutation helpers (pure, unit tested): `WithShardAdded`,
`WithPrimaryFailover(shard, newPrimary)`, `WithInSyncRemoved`,
`WithInSyncAdded`, `WithMemberReplaced(old, new)` — each bumps the shard
term exactly when primary or in-sync changes.

`UpdateRecord(ctx, cp, table, key, func(old *T) (*T, error))`: the CAS loop
(read, mutate, CAS, retry on conflict ≤ N times, or give up when the
mutator returns `ErrNoChange`/an error). Every caller of the control plane
writes through it.

## 5. Shard storage (`shard.go`, `oplog.go`, `indexer.go`)

One `*Shard` per replica: a yogadb `FlexDB` and a bleve index.

### 5.1 yogadb layout

| Key | Value |
|---|---|
| `d/<docid>` | `DocRec{Term, Seq, Version}`, Source nil: it is at `v/<Seq>` (absent = no doc) |
| `o/<seq:%016x>` | `OpRec{Seq, Term, DocID, Kind(index/delete), Version, Size, Prev *DocRec}`, Source nil (at `v/<seq>`), Prev's Source nil (at `v/<Prev.Seq>`) |
| `v/<seq:%016x>` | the raw source of the doc version op `seq` wrote: stored **once** |
| `m/meta` | `ShardMeta{Index, UUID, Shard, LCP, GCP, KnownTerm, SyncedTerm, OplogLow, ReqLow}` |
| `q/<client>/<base:%016x>/<seq:%016x>` | the names of the writes of the request that begins at serial `base` which this replica applied in one transaction, the first as op `seq`: for each, its serial and its op's seq, term, version, kind and whether it made the document, packed (§7.3c) |
| `c/<client>` | `WriterRec{Floor, Last, Chunks}`: what the replica keeps of a coordinator that names its writes: its floor, the seq of its last op here, and the list of its `q/` records (§7.3c) |

**Store formats** (`ShardMeta.Format`). Format 1 (inline) is the layout
before store-once: each doc and op record carries its source, and there
is no `v/`. Format 2 is the layout above. Both are read; a store whose
recorded format is newer than the binary's is refused at open, and a
store is marked format 2 when a binary writing format 2 opens it. Binaries
from before formats were recorded misread format 2, so:

- a file copy is made only to a taker that reports it reads the store's
  format (`ReplicateResp.MaxFormat` at `KindFileBegin`; an older taker
  reports nothing); any other taker gets a page copy, whose docs carry
  their sources;
- replication frames carry sources whatever the format;
- `brief serve -store-format 1` (`NodeConfig.StoreFormat`) writes format
  1, so a rolling upgrade can be rolled back: upgrade every node with
  it, then restart them without it once none will be downgraded.


`Prev` is the before-image used for rollback (TLA §1.2). A version's source
is needed while it is a current doc, while the op that wrote it is in the
op log, and while the op that replaced it is (as that op's `Prev`); the
replacing op is the later one, so truncating it deletes `v/<Prev.Seq>`, and
rolling an op back deletes `v/<its seq>`. `OpsFrom` and `DocPage` fill the
sources back in for the wire (replication frames omit before-images'
sources: the backup recomputes them). Records written before this layout
carry Source inline; they read as is, and a rewrite moves the source out
of line. Before it, a version was stored up to three times (its doc, its
op, and the next op's `Prev`): `TestStore_EachSourceStoredOnce`. Every mutation of
`d/`, `o/` and `m/meta` for one batch happens in **one** `db.Update`
transaction, so a crash leaves them consistent.

### 5.2 API

```go
func OpenShard(cfg ShardConfig) (*Shard, error)  // Dir=="" → NoDisk + in-memory scorch
func (s *Shard) Meta() ShardMeta
// Primary path: assign seqnos from LCP+1, compute results (versions,
// if_seq_no checks, partial update merge), apply, persist. Returns per-op results.
func (s *Shard) ApplyPrimary(term int64, reqs []WriteReq) ([]OpRec, []WriteResult, error)
// Backup path, same term: append ops (skipping those ≤ LCP).
func (s *Shard) ApplyReplica(term int64, ops []OpRec, gcp uint64) error
// Backup path, new term: atomically roll back above `from-1` and apply ops.
func (s *Shard) Resync(term int64, from uint64, ops []OpRec, gcp uint64) error
func (s *Shard) ResyncPoint(primaryGCP uint64) uint64 // k = min(primaryGCP, GCP, LCP)
func (s *Shard) OpsFrom(from uint64, maxOps int, maxBytes int) ([]OpRec, error)
func (s *Shard) Get(id string) (*DocRec, error)
func (s *Shard) Search(ctx, req *bleve.SearchRequest) (*bleve.SearchResult, error)
func (s *Shard) WaitIndexed(ctx, seq uint64) error
func (s *Shard) SetGCP(g uint64); func (s *Shard) Truncate(keepAbove uint64)
// Full copy (donor side): pages of d/* after a key; (taker side): reset + install.
func (s *Shard) DocPage(after string, maxBytes int) ([]DocRec+ids, more bool, err)
func (s *Shard) ResetForCopy() error; func (s *Shard) InstallDocs(...); func (s *Shard) FinishCopy(lcp, gcp uint64, term int64) error
```

### 5.3 Indexer

A goroutine per shard, woken by a channel after each apply. It reads ops
`(indexedSeq, LCP]` from `o/*` (in pages), collapses them per doc id,
reads the doc's **current** `d/` state (indexing current state makes the
indexer idempotent and correct after rollback), and issues one bleve batch
with `SetInternal("brief-seq", lastSeq)`. Rollback and full copy call
`Reindex(docIDs)` / `RebuildIndex()` synchronously before returning, and
reset `indexedSeq`. On open, `indexedSeq = GetInternal("brief-seq")`.

Op-log truncation keeps `o/*` above `min(GCP, indexedSeq, retentionFloor)`
minus `KeepOps` (default 10 000) so that briefly-lagging backups catch up
from the log, not by full copy.

## 6. Transport (`transport.go`)

```go
type Handler func(ctx context.Context, from NodeID, method string, req []byte) ([]byte, error)
type Transport interface {
    Call(ctx, to NodeInfo, method string, req, resp any) error
    Serve(h Handler)
    Close() error
}
```

`MemNetwork` (tests): routes calls between in-process nodes by NodeID with
fault injection: `Partition(a, b)`, `Isolate(a)`, `Heal()`,
`Drop(probability, seed)`, `Delay`. Errors are typed (`ErrUnreachable`).
Remote errors carry a code so `ErrStaleTerm{Known}`, `ErrNotPrimary`,
`ErrStalePlacement` survive the wire.

`RPCTransport`: registers one `Register2Func("brief")` on the node's
rpc_hybrid server (shared with the Tube client) and keeps one
`rpc.Client` per peer, dialing `NodeRec.Addr`; body =
`{method, from, payload}` JSON.

## 7. Replication (`replication.go`)

Exactly the TLA design, per shard.

### 7.1 Messages

```go
type ReplicateReq struct {
    Shard ShardKey; Term int64; Primary NodeID; GCP uint64
    Kind  int      // Append, Hello, Resync, CopyBegin, CopyDocs, CopyEnd
    From  uint64   // first seq in Ops (Append/Resync)
    Ops   []OpRec; Docs []DocRec; CopyLCP uint64
}
type ReplicateResp struct { LCP uint64; NeedFrom uint64; KnownTerm int64; Code int }
```

### 7.2 Backup rules (`(*Shard).HandleReplicate`)

1. `Term < KnownTerm` → `ErrStaleTerm{KnownTerm}` (fences old primaries).
2. Persist `KnownTerm = Term`.
3. If `Term > SyncedTerm`:
   - `Hello` → reply `NeedFrom = ResyncPoint(GCP)+1`, change nothing else.
   - `Resync` with `From-1 ≤ ResyncPoint(GCP)` → atomic `Resync`;
     `SyncedTerm = Term`.
   - `Copy*` → full copy protocol (§7.4); on `CopyEnd`, `SyncedTerm = Term`.
   - `Append` → reply `NeedFrom` (forces the primary to send `Hello`).
4. If `Term == SyncedTerm`: `Append` with `From ≤ LCP+1` applies the ops
   above LCP (ops at or below LCP are identical in the same term and are
   skipped); `From > LCP+1` → `NeedFrom = LCP+1`.
5. Always `GCP = max(GCP, min(req.GCP, LCP))`; reply `LCP`.

### 7.3 Primary side

Per shard where `cfg.Primary == self && cfg.Term == KnownTerm` and the
node's membership lease is valid:

- **Writer loop** collects queued `WriteReq`s (group commit, ≤ 1000 ops or
  ≤ 4 MiB per batch), `ApplyPrimary`, wakes pumps, waits until every
  `InSync` member's `match ≥ batchEnd` or `ReplicaTimeout`; then commits:
  `GCP = min(match over InSync ∪ {self})`, replies to callers.
- On `ReplicaTimeout` for backup b: `UpdateRecord(... WithInSyncRemoved(b))`
  (term + 1). Only when the CAS succeeds does the batch commit without b. A
  CAS conflict → refresh; if no longer primary, fail the batch with
  `ErrNotPrimary` (coordinator retries elsewhere).
- **Pumps**: one goroutine per other member. State: `match`, `synced`.
  Starts unsynced: `Hello` → `NeedFrom`; if `NeedFrom-1 < OplogLow` →
  full copy (if b is in-sync, first shrink it: copy is not atomic);
  else `Resync` with ops `[NeedFrom, LCP]` (must reach
  `min(b.LCP, LCP)` in one message, else shrink b first and page).
  Then streams `Append` frames from `match+1`. A `ErrStaleTerm` reply
  makes the node refresh its placement.
- **Join**: when a non-in-sync member's `match == LCP` with the writer
  paused, `UpdateRecord(WithInSyncAdded(b))`.
- Lease check before every batch: `membership.LeaseValid(now)`; if not,
  the batch fails `ErrNotPrimary` (fencing, TLA `alive`).

### 7.3a Read authority and read leases (`leases.go`)

A replica may answer a read only if it holds every acknowledged write.
Neither a backup nor a primary can tell that from its own view of the
record, which may be stale: a backup may have been shrunk, a primary
deposed (a failover of a live primary: a drain, a move), without hearing
of it. So reads are answered under authority that runs out on its own,
and no write is acknowledged while an older authority may still run.
The rules are proved in Lean (`proof/`, theorem `no_stale_read`) and
model-checked (`tla/BriefHandoffLease.tla`).

- **Read authority.** A primary answers reads (searches, realtime gets,
  opening a point in time or a snapshot, seeding a split's children, and
  the results of writes that change nothing: a 409, a 404, a noop) only
  while every backup it needs
  has answered, in its current term, a frame it sent less than
  `ReadLease` ago (`authorityLocked`). It needs the in-sync set of its
  view and any backup it is joining. A primary with no backup to need
  always has it.
- **Read leases.** Every `ReplicateResp` carries the backup's `Stamp`:
  its monotonic clock when it took the request, in its incarnation
  `StampEpoch`. The primary grants a lease by echoing the latest stamp of
  an in-sync, synced backup in the next frame (`LeaseStamp`,
  `LeaseNanos`): only while it has read authority and its membership
  lease, and not to a backup it is shrinking (`revoked`). The backup
  serves searches until `stamp + ReadLease` by its own clock. The stamp
  predates the primary's receipt of it, so the lease ends by that receipt
  plus `ReadLease` plus a 10% clock-rate margin (`leaseEnd`,
  `leaseBound`); a delayed frame only shortens it. A backup gives its
  lease up before its store is replaced by a copy.
- **Waiting out what this primary granted.** `waitInSync` waits for
  every peer outside the in-sync set that may still hold a lease from
  this primary: it must have acked through the batch, or its lease must
  have run out.
- **The fence.** A primary acknowledges nothing until `2 x leaseBound`
  after this replica last took a replication frame (`lastAccept`; for a
  store reopened after a restart, after the restart). By then every
  authority and lease that an earlier primary held or granted without
  it has run out: the earlier primary needed this replica (it was in
  sync), so it had authority only for `ReadLease` after a frame this
  replica answered, and its leases end a `leaseBound` after they were
  granted. A replica that has never taken a frame (a new shard) has no
  fence.
- **Stepping down.** A primary that takes a frame of a newer term stops
  at once (`leadsLocked`: primary of its config and of the newest term
  its store knows), and a config makes a replica primary only in the
  newest term its store knows.
- **Joining a backup.** The CAS that adds a backup to the in-sync set
  can take effect long after it is sent, or without its answer coming
  back, and the backup may be made primary from that moment. So the
  primary needs the backup, for acknowledgements and for its read
  authority, from before it sends the CAS until it loads a newer config
  (`want`), and starts to need it only if the backup answered a frame of
  its term within `ReadLease`. Shrinking a backup that is still being
  joined writes a new term, which voids a join still on its way.
- **A silent backup.** An in-sync backup that answers nothing for
  `ReplicaTimeout` is shrunk even with no write waiting (`dropSilent`):
  otherwise an idle shard with a dead backup could not be read.
- `ServesReads`: in sync in its latest config, and the primary with read
  authority and its membership lease, or a backup holding a read lease.
- **What it costs.** `ReadLease` defaults to min(1 s, ReplicaTimeout/2).
  A dead or cut-off backup stalls reads of its shard from about
  `ReadLease` after its last answer until it is shrunk (at most
  `ReplicaTimeout`); coordinators retry (`ErrNotPrimary`, `ErrNeedSync`)
  and other in-sync replicas with a lease go on serving searches until
  theirs runs out. A planned handoff (drain, move) stalls writes and
  realtime gets for up to `2 x leaseBound` (about 2.2 s at the
  defaults). A live backup the primary shrinks (too slow) delays that
  ack by at most one `leaseBound`.
- Tests: `handoff_read_test.go` (`TestHandoff_*`, each failed before
  its fix), `TestReplication_ShrunkBackupStopsServingReads`,
  `TestReplication_RemovedBackupStopsServingReads`.
- Proof and models: `proof/` (Lean 4; `no_stale_read`,
  `acked_in_sync`, `primary_complete`, `primary_read`, and a witness
  that both replicas do serve reads after an acknowledged write).
  `tla/BriefHandoffLease.tla` is the same design over a record changed
  by CAS, stale views, lost CAS answers, restarts and drifting clocks:
  the `Fixed*` configs pass `NoStaleRead` and `AckedOnInSync`, the
  `AsBuilt*` configs (the design before these rules) and one config per
  rule left out (`NoPrimaryLease`, `NoGrantLease`, `FenceOnce`,
  `NoFreshJoin`, `NoJoinPending`) each violate one of them.
  `tla/BriefReadLease.tla` models the lease alone (one primary, frames
  delayed, reordered and lost, backup clocks within the margin):
  `BriefReadLease_TRUE.cfg` and `_TRUE_big.cfg` pass `NoStaleRead` and
  `LeaseBounded`, `_FALSE.cfg` acknowledges without waiting out the
  leases of backups out of sync and TLC finds the stale read.

### 7.3b Copies and restarts that could leave a replica wrong

- **A copy by pages is exact.** The pages are read while the giver goes
  on writing, so the copy ends at the giver's LCP read after the last
  page, and the taker applies the ops above the GCP over the pages, each
  with the before-image the giver recorded (`FinishCopy`). The taker's
  store is then the giver's at that LCP, and its uncommitted tail can be
  rolled back. A giver whose log a newer primary replaced during the
  copy gives the copy up.
- **A copy is one try.** A copy by pages begins only with the id the
  taker offered in its last Hello answer (`ReplicateResp.Copy`,
  `ReplicateReq.CopyID`), and its pages and end carry it; a copy by
  files is named by its giver's service name in every frame. A frame of
  an earlier try, arriving late, is refused. A Hello or a resync ends a
  copy by pages in progress, and a resync from the first op first
  empties a store that holds documents but no op (a copy that stopped
  half way).
- **A replica that may have lost ops leaves the in-sync set**
  (`lostops.go`). With async durability a crash loses the commits that
  were not synced. The store records that its commits may be unsynced
  (`ShardMeta.Async`, synced before the first such commit) and whether
  it was closed cleanly (`ShardMeta.Clean`), so a store opened after an
  unclean stop knows (`MayHaveLostOps`). Its replica then is no primary
  and takes no frame until the record has it out of the in-sync set, and
  gets itself out by CAS: as the primary it hands the shard to another
  in-sync member, as a backup it removes itself. Only the last in-sync
  member goes on, with the loss logged.

**Rolling upgrade.** Leases need no upgrade in lockstep. The new fields
(ReplicateReq 11–13, ReplicateResp 4–5) are skipped by older decoders
and read as zero by newer ones. An upgraded backup under an older
primary is never granted a lease, so it serves no reads (the primary
still does) until its primary is upgraded. An upgraded primary never
grants an older backup a lease (that backup stamps nothing), so it has
none to wait out when it cuts that backup off, and acknowledges as
promptly as before; the older backup itself keeps its old serving rule
until it is upgraded. `leasecompat_test.go` checks both.

### 7.3c A write sent again is applied once (`requests.go`)

A coordinator sends a write again when it cannot tell whether the primary
took it: the answer was lost, the primary changed, the primary applied
the write and could not commit it. Before request ids the write was then
applied as often as it arrived: a create answered 409 for the document
it had made itself, a delete 404 for the one it had deleted, and a late
second try put its value back over a write that another client had been
told replaced it (`TestRetry_*`, red in commit 178d45cd).

The design is that of the client sessions of Tube's Raft (Ongaro's
dissertation, ch. 6: a client id and a serial number per request; the
state machine keeps each client's answers and applies no serial twice),
changed where Brief's replication differs from a Raft log.

- **Names.** A coordinator names each write by its client id
  (`WriteRPC.Client`: 144 random bits, new each time the node starts)
  and a serial number (`WriteReq.Serial`: one counter per node, never
  used twice). The writes of one request are numbered one by one from
  its first serial, the request's base. Every try carries the same
  names. The primary puts the name in the op (`OpRec.Name`: serial,
  base, floor and client id, packed into one field).
- **Kept with the op.** Every replica that applies a named op, as the
  primary, as a backup, or from the ops a copy by pages ends with, keeps
  the name with the op's answer in the transaction that writes the
  document and the op (`writeOp`, `keepName`). A replica that rolls an
  op back drops its name with it (`rollbackAbove`, `dropNamesAbove`):
  the write was not acknowledged, and it is new to the next primary's
  log.
- **Where they are kept.** The names of one request that a replica
  applies in one transaction are one record
  (`q/<client>/<base>/<seq>`, about 11 bytes a write), and the client's
  record (`c/<client>`) lists the client's records. A primary applies a
  request in one transaction and so keeps one record of it; a backup
  keeps one for each frame the request's ops came in. The records and
  the client's record are built in the transaction and written once at
  its commit (`storeTx.flushNames`). Nothing is read or scanned to keep
  a name: a floor drops the listed records under it, a second try reads
  the records of its request, a rollback rewrites the one it cuts.
- **Answered, not applied.** The primary looks each named write up
  before it applies it (`ApplyBatches`). One whose name it has kept
  produces no op and gets the answer it got (`created`, `updated` or
  `deleted`, with its seq, term and version). Like any item that
  produces no op, that answer is a read: it waits until all that is
  applied here is committed in this term, and for read authority
  (§7.3a).
- **The floor.** Each try carries the client's floor for the shard
  (`WriteRPC.Floor`): the first serial of the oldest request it is still
  sending there. It is done with every serial below (it has the answer
  or has given up) and sends none of them again. The op records the
  floor; a replica that applies the op drops what it keeps of the
  client's requests that begin under it, and keeps the floor in the
  client's record. So a replica holds, for each coordinator, the names
  of the requests in flight and of its last one. A write with no name
  here, of a request that begins under the stored floor, is refused:
  only a stray copy of an old try can come that late.
- **Forgetting a client** (`trimWriters`, run with op-log truncation). A
  coordinator that stopped leaves its last names and its floor. A
  replica drops them once the client's last op is `KeepWriterOps`
  (default 2^24) behind its GCP, and raises `ShardMeta.ReqLow` to the
  seq they were all under.
- **Copies.** A copy forgets nothing. A copy by files brings the store,
  so the names, the floors and the giver's `ReqLow` come with it. A
  copy by pages ends with them: its end frame carries the giver's `c/`
  and `q/` records and its `ReqLow` (`Shard.Names`, read in one step
  with the LCP the copy ends at), and the taker installs them in the
  commit that ends the copy (`FinishCopy`). The ops above the GCP that
  the frame also carries are then stored without keeping their names
  again. The taker keeps what the giver keeps and vouches for what the
  giver vouches for. (Before, a copy by pages brought the names of the
  ops above the giver's GCP only and set `ReqLow = GCP + 1`: the taker,
  as the next primary, refused the second try of a write that was
  committed and in its documents,
  `TestForget_PageCopiedPrimaryAnswersARetry`. An end frame without
  names, `ReqLow` 0, still gets that rule.)
- **The token.** A replica that has dropped a name must not take the
  write for new. Each request carries a token (`WriteRPC.Since`, and the
  `UUID` of the shard incarnation it is a seq of): a seq the coordinator
  knew to be committed when it gave the writes their serials. If a write
  is ever applied, its op is above its token: what was committed before
  the write had a name does not hold it. So a write with no name here
  and a token at or above `ReqLow - 1` was not applied below `ReqLow`,
  where this replica has forgotten; and from `ReqLow` up this replica
  has the name of every op in its log, or a floor over it. A write with
  no name here whose token is below `ReqLow - 1`, or of another
  incarnation, is refused: `ErrStaleRequest{UUID, Point}`, where `Point`
  is this replica's GCP, a token for the coordinator's next writes.
- **A refusal is whole.** If one write of a request is refused, none of
  the request is applied (`plan`). The coordinator can then give all of
  them new names without one being applied under both.
- **The coordinator** (`writeShard`). It keeps, per shard, its token
  (raised by the `Point` of every answer) and the requests it is still
  sending. `ErrNotPrimary`, `ErrNoReplica`, `ErrStaleTerm`,
  `ErrNeedSync` and `ErrStaleRequest` say that the primary applied none
  of the request; any other failure may hide that it did. On
  `ErrStaleRequest` the coordinator takes the new token and, if no try
  so far can have been applied, sends the writes under new serials (at
  most three times, then 503). If one can, no primary can tell it what
  became of the write, and it answers `ErrOutcomeUnknown`. A write the
  primary applied and could not commit (`ErrOutcomeUnknown` from the
  primary, which was not sent again before, §16) is now sent again: the
  next primary holds it and answers for it, or does not and applies it.
- **A token of now** (`freshToken`). A coordinator names a write with a
  token that a replica gave it within `Timing.TokenFresh` (default 5 s):
  the answer to a write brings one (`Point`), and a coordinator without
  such a one (a node that has just started and has seq 0, a shard it
  has not written to for a while) asks the shard's primary for its GCP
  first (method `token`). Nothing is sent before it has one, so a
  failure to get one is a write that was not applied. A token is never
  wrong for being old; but a primary that has forgotten above it
  refuses the write, and if the try before failed in a way that may
  hide that it was applied, the answer is `ErrOutcomeUnknown`. Before,
  that was the fate of the first write of any restarted node to a
  shard past `KeepWriterOps` ops, if its first answer was lost
  (`TestForget_FirstWriteOfACoordinatorAnswerLost`). A steady writer
  asks once; a writer that pauses longer than `TokenFresh` pays one
  small call to the primary it is about to write to.
- **Not undone by a rollback**: the floor an op raised and the names
  that floor dropped (facts about the client, whatever becomes of the
  op), and `WriterRec.Last` (an upper bound, and still one). `ReqLow`
  never goes down.

**Where this differs from Tube.** Tube registers a session with an entry
in the log, the leader chooses its id, a session expires at a time the
log agrees on, and a request of a session the state machine does not
know is rejected. Brief has no op that is not a document write, its
replicas trim and are copied independently of each other, and a
coordinator that starts should not have to write to every shard before
its first request. So the coordinator chooses its own id, its first
named op on a shard makes its record there, and the token does what
registration does in Tube: it shows that the request is younger than
anything the replica has forgotten. The floor is Tube's acknowledgement
of answers received (the lowest serial still waiting), sent with each
request for the same purpose.

**What it does not cover.**

- A client of Brief that sends its own HTTP request again without an
  `Idempotency-Key` header. Each arrival is a new write with a new
  name. `op_type=create` and `if_seq_no`/`if_primary_term` are what
  protect such a client, as in OpenSearch. With the header the
  arrivals are one request (§7.3d).
- A coordinator that stops while a write is in flight: nobody is left
  to answer, and the write is applied once or not at all.
- An outcome that stays unknown. A try failed in a way that may hide
  that it was applied, and the next primary refuses the write because
  it has forgotten below a seq above the write's token. Since a copy
  forgets nothing and a token is at most `TokenFresh` old when a write
  is named, that takes `KeepWriterOps` (2^24) ops committed on the
  shard within `TokenFresh` plus the request's own time (at most
  `WriteWait`): some 250,000 ops a second on one shard for a minute.
  The answer is then `ErrOutcomeUnknown` (503), and no write is applied
  twice. It is what a client session that expires under a request in
  flight is in Raft; only a replica that never forgets has no such
  case.
- A coordinator that gives up after `Timing.WriteWait` answers with its
  last error, as before.

**Cost.** On each replica a request costs one more record (its names),
the delete of the last request's, and the client's record written once.
Each op record and replication frame grows by the packed name, about 45
bytes. Bulk indexing of 1000-document requests of small documents on a
three-node in-memory cluster went from 59 to 62 µs a document (5%);
the first version, with a key for each write and the name in four
fields of the op record, cost 27%. What is left is the op record's
growth, which every reader of the op log pays (the pumps, the indexer,
truncation); it could go into one record for each run of ops, kept as
long as the op log. A coordinator whose token no replica gave within
`TokenFresh` (its first write to a shard, or one after a pause) pays
one small call for a token. A copy by pages ends with the giver's
names, which are those of the requests in flight and of each
coordinator's last one.

**Checked.** `tla/BriefRequestIds.tla` has a switch for each rule (the
token, the floor, dropping the name of a rolled-back op, `ReqLow` after
a copy, forgetting only below the GCP, a token that is committed). With
all on, TLC finds no request twice in a log and no name without its op;
with any one off it finds a request applied twice (`NoUndo`: a name
whose op is gone). `proof/Brief/Requests.lean` proves the same for any
number of replicas, clients and requests (`applied_once`,
`answer_is_true`, `floor_spares_open`). In the code, `requests_test.go`
has a test for each rule that fails when the rule is taken out, and
`retry_test.go` the cluster cases: an answer lost, a late second try
after another client's write, a primary that died before answering, a
primary deposed before it could commit, a refusal for an old token.
`forget_test.go` has the cases that ended as outcome unknown and need
not have: a primary filled by a copy by pages, a coordinator's first
write, a write after a pause. In the model a copy by pages with names
is `Clone` (the taker's log, names, floors and `low` are the giver's),
which TLC and the Lean proof already cover, and a token asked of a
replica is a committed position, as `Create` requires: neither fix
adds a rule.

### 7.3d A client's request sent again is applied once (`idempotency.go`)

An HTTP client sends its request again when no answer came: the
connection broke, it timed out, the node it spoke to died. To Brief each
arrival was a new request: a document sent with no id was indexed twice,
a create answered 409 for the document it had made, an update by script
counted twice, a late arrival put its value back over a write another
client had been told replaced it, and a request cut off half way left
the client no way to finish it (`TestIdem_*`, red in commit dad508ce).
The server cannot tell a second arrival from a second request, so the
client says so: a document write (`_doc`, `_create`, `_update`, `_bulk`,
a document's delete) with an `Idempotency-Key` header is one request at
every arrival with that key, on whatever node. Without the header
nothing changes.

The writes of such a request are named as a coordinator names its own
(§7.3c), so that a shard's primary applies each once and answers a
second try from the name it kept. What is new is that the names must be
the same at every arrival, on every node, and a coordinator's are its
own.

- **The record** (`idemRec`). A document of the hidden index
  `.brief-idempotency`, whose id is the hash of the user's name and the
  key. The first arrival makes it with `op_type=create`, so one arrival
  makes it and the others read it (a realtime get on the primary). It
  holds the request's fingerprint (method, path, parameters, body), a
  client id that is the request's alone, the index each target name of
  the request was first resolved to (with its UUID and number of
  shards), the request's token for each shard it writes to, and when it
  was made.
- **The names.** Every arrival sends the request's writes under the
  record's client id, with each write's place in the request (from 1)
  as its serial, base 1 and floor 1. One request's writes go out in
  several calls (to several shards, around an update's read, from
  several nodes), so a call says which request its writes are of
  (`WriteRPC.Base`): their serials then rise and need not follow one
  another, and a primary looks each up by its serial. A document sent
  with no id gets its id from the key and its place.
- **The token.** A token is a seq of a shard that was committed before
  any write of the request was sent there; a primary that has forgotten
  above it refuses the write rather than apply it twice. A later
  arrival does not know when the first sent its writes. So the token is
  in the record, asked of the shard before the record that holds it is
  written (`keyToken`), and no write of the request goes to a shard
  before the record holds a token for it.
- **Adding to the record.** An arrival may need an index or a shard the
  record lacks: an item of an earlier arrival failed before it had one
  (its index was not there). The arrival adds them with a write
  conditional on the record's seq (`if_seq_no`). One such write wins;
  the token it adds is of before it, and nothing was sent to that shard
  before it. What a record holds is never changed.
- **The index is the first arrival's.** An alias or a data stream may
  point elsewhere when the request arrives again; its writes still go
  to the index the record names. If that index is gone, was made anew
  under its name, or has another number of shards, the item is refused
  (410): under the same names a write must go to the same shard.
- **What an arrival is answered.** A write whose name the primary keeps
  gets the answer of its one application. A write that produced no op
  (a create of a document that was there, a delete of one that was not)
  has no name and is evaluated again at the next arrival, so in all it
  is applied at most once. An update that an arrival finds needless
  (its document already is what the update makes it), in conflict, or
  without its document first asks the primary whether an earlier
  arrival applied it (`OpProbe`, which applies nothing): then that
  write is why, and its answer is the answer.
- **Never named anew.** A coordinator gives its own refused writes new
  serials when no try can have been applied (§7.3c). A keyed write is
  not: another arrival may be sending the old names. A primary that
  cannot vouch for it has forgotten the request, and the answer is 410
  (`ErrKeyExpired`).
- **How long.** An arrival more than `ESConfig.IdempotencyKeep`
  (default one hour) after the record was made is refused (410,
  `idempotency_key_expired_exception`), and each node deletes records
  older than twice that now and then (`idemSweep`). A shard forgets the
  request's names once `KeepWriterOps` (2^24) ops were committed after
  its last write there (`trimWriters`); an arrival after that is
  refused too. So an arrival is applied once or refused, until the
  record is deleted; after that the key is new, and only a document
  sent with no id is still safe (its id is of the key, and it is a
  create).
- **Refused.** The key with another request is 422
  (`idempotency_key_reused_exception`). A key on `_update_by_query`,
  `_delete_by_query` or `_reindex` is 400: their writes are what a
  search finds at each arrival, not what the request says.

**Cost.** A request with a key costs one more replicated write (its
record, in one of the hidden index's four shards) and, for a shard the
node has no fresh token of, one small call. Each shard the request
writes to keeps its client record and names (about 100 bytes and 11 a
write) until 2^24 ops later; a coordinator's own names are dropped by
its next request. An update item costs a probe only when it is about
to be answered without a write.

**What it does not cover.** A request by query. An arrival after the
record was deleted. A cluster where some node does not know
`WriteRPC.Base` (an older binary numbers a call's writes from its
first): keys are for clusters whose nodes all do. The answer of an
item that produced no op may differ between arrivals, as what the
index holds differs.

**Checked.** The rules that apply a write once are those of §7.3c: the
request's client id is a client that never settles a request (its
floor stays at its first serial), the record's token is the position
`create` took when the name was made, and a try "however old, from
wherever" is what `apply` already allows. That was an argument; it is
now in the model and proved.

`tla/BriefRequestIds.tla` has the keyed request beside the
coordinators: the record (`Make`, `Read`, `Add`), the arrivals and what
each holds of the record, a token fetched in a step of its own before
the write that records it (`Fetch`), and tries that carry the client id
and the token of the record the arrival holds (`Try`). `NoDupWrite`: no
log holds two ops of one write of the request, under one name or two.
`KeyedInv`: one record, one client id, and the record's token is the
token of every write under it. Each rule of the record has a switch.

| config | result |
|---|---|
| `_Keyed` (2 replicas, 2 arrivals, 2 writes, logs of 3 ops) | **No error.** 56,724 distinct states, depth 27, complete. |
| `_Keyed3` (3 arrivals, 1 write) | **No error.** 4,461 distinct states, depth 18, complete. |
| `_KeyedLong` (2 arrivals, 3 writes, logs of 4 ops) | **No error.** 4,057,689 distinct states, depth 33, complete, 1 min 06 s. |
| `_KeyedMix` (beside a coordinator with a request of its own) | **No error.** 6,628,409 distinct states, depth 34, complete, 1 min 42 s. |
| `_KeyedSpare` (a second client id a record could take) | **No error.** 1,887 distinct states, depth 17, complete: it is never taken. |
| `_Keyed3x3` (3 replicas, 3 arrivals, 3 writes) | No error in the part searched: 55,185,676 distinct states (899,893,038 generated), to depth 19, when stopped after 39 minutes with 28,159,016 states still queued. Not complete. |
| `_KeyDeletedLate` (the record deleted at any time; `DupOnlyAfterRemake`) | **No error.** 1,606,616 distinct states, depth 35, complete. An arrival that still holds a deleted record applies nothing twice, however late its tries. |
| `_KeyDeleted` (same; `NoDupWrite`) | Violated, as documented: a second record, made after the first was deleted, has a new client id. |
| `_KeyNoCreateOnce` (the record made without `op_type=create`) | `NoDupWrite` violated: two arrivals make two records. |
| `_KeyNoCAS` (a token written over the record, no `if_seq_no`) | `NoDupWrite` violated: the second token is of after the first write. |
| `_KeyTokenOfNow` (a try under a token the arrival fetched itself) | `NoDupWrite` violated. |
| `_KeyDirtyRead` (an arrival reads a record that a failover then undoes) | `NoDupWrite` violated: it writes under a client id no later arrival learns. |
| `_KeyRenamed` (a refused keyed write named anew) | `NoDupWrite` violated: another arrival had applied it. |
| `_KeyedReach`, `_KeyedReachRefused` | Reached: a try answered from a name; a try refused by a replica that forgot. |

The older configs give what they gave (`_RulesSmall` complete with no
error, 5,379,389 distinct states; each rule's config its violation).
The two large ones were stopped by the clock and are not complete:
`_Rules3` (3 replicas) with no error in 57,086,079 distinct states, to
depth 18, in 24 minutes; `_Rules2` (2 clients) with no error in
164,542,647 distinct states, to depth 14, in 25 minutes.
TLC found no fault in the design. It did show a rule with no test:
`_KeyNoCAS`. With `if_seq_no` taken out of the write that adds a token
to the record, every test still passed.
`TestIdem_TokenIsAddedOnlyToTheRecordAsRead` is that run in a cluster,
and fails (the delete is applied twice) without the condition.

`proof/Brief/Keyed.lean` proves, for any number of replicas, client
ids, keys and arrivals, that every step of a keyed request is a step of
the model of `Requests.lean`, or several, or none (`refines`), so that
model's theorems hold of a keyed request's writes; that every arrival
sends one token (`one_token`); that a key has one client id while no
record of it was deleted (`one_client`); and with these that a write of
a keyed request is applied once (`keyed_once`; `record_once` after a
deletion, under the arrival's own client id). `proof/README.md` maps the
steps to the code.

Neither has the record's store (that a create succeeds once, a
conditional write sees the latest version and a read returns committed
writes are §7.3 and `BriefReplication.tla`; `_KeyDirtyRead` shows the
last is needed, and `Node.Get` reads through `Replica.ReadCommitted`),
time (the model deletes a record whenever; the code after twice
`IdempotencyKeep`), or more than one shard.

Tests: `idem_test.go` (through the HTTP API of three nodes: sent again
to the same node and to others, nine arrivals at once, the first
arrival cut off at each of its write calls, an alias moved and an index
replaced between arrivals, expiry by time and by a shard that forgot,
two arrivals adding to the record), and `requests_test.go` for
`WriteRPC.Base` and `OpProbe` on one shard. Ten rules of
`idempotency.go` and `coordinator.go` were taken out in turn; nine fail
a test, and the tenth (the coordinator's check that the index is the
one first written to) is also enforced by the shard, which refuses a
token of another incarnation.

### 7.4 Full copy

`CopyBegin{CopyLCP = S}` (taker resets to an empty store at a new
incarnation) → `CopyDocs` pages of `d/*` read with short yogadb `View`s →
`CopyEnd{S, GCP}`: taker sets `LCP = S`, `GCP = min(GCP, S)`,
`OplogLow = S+1`, `SyncedTerm = Term`, rebuilds bleve. The primary holds a
retention floor at `S+1` for the pump, so ops after S are kept and are
then appended normally; replaying ops `> S` over pages that already
reflect some of them converges, because ops are whole-document
idempotent writes applied in seq order.

## 8. Node (`node.go`)

`Node` = membership + control plane + transport + local replicas.

- Start: write `NodeRec`, load placement, open existing replica dirs
  (`<data>/shards/<index>/<shard>/<uuid>/`), start controller loop, start
  poll loop.
- Poll loop (every `PollInterval`, default 250 ms, and on demand):
  read `brief-ctl/version`; if changed, re-read catalog, shard maps,
  copysets; `reconcile()`:
  - for each shard whose copyset includes self: ensure an open replica;
    push the shard's `ShardCfg` to its replicator (becomes primary, steps
    down, changes in-sync set).
  - replicas of shards no longer ours (moved, index deleted, we were
    replaced): close and delete.
- RPC methods: `write` (to the primary), `replicate`, `get` (multi-get),
  `search` (leaf), `status`.

## 9. Controller (`controller.go`, `planner.go`)

Lease: `brief-ctl/leader` = `LeaseRec{Holder, Until, Epoch}` taken by CAS
when absent or `now > Until + ClockDriftBound`, renewed every `Lease/3`.
The lease is a performance device, not a safety one: every decision is
re-validated by the CAS of the record it changes (§7, TLA).

`Plan(state PlanInput) []Action` is pure; `PlanInput{Now, Live map[NodeID]NodeInfo,
Nodes, Catalog, ShardMaps, Copysets, DownSince map[NodeID]time.Time, Cfg}`.
Actions, in priority order:

1. **Failover**: shard whose primary is not live → new primary = first live
   member of `InSync` in member order; remove the dead primary from
   `InSync`. (No live in-sync member: shard stays unavailable, reported.)
2. **Drop dead backups** from `InSync` (they are rejoined by the primary
   after they come back and catch up).
3. **Replace** a member down longer than `DelayedReplacement` with a
   spare (`PickReplacement`); the new member is not in any `InSync`.
4. **Form copysets** from spares (`BuildCopysets`).
5. **Assign shards** of `creating` indexes (`PickCopysetForShard`), then
   flip the index to `ready`.
6. **Delete**: remove shards of `deleting` indexes, then the catalog entry.

DONE/FIXED (§1.4): index incarnations. Every `ShardCfg` carries the UUID
of the incarnation it was made for, and the lifecycle actions act only on
their own incarnation:

- **Prune** (before assign in the plan): `ActPruneMap` removes a shard map
  whose UUID is not the catalog's; `ActPrune` removes a config whose UUID
  is not the catalog's, or a config of a ready index on a copyset its map
  does not name. Configs of a creating index are left alone. Hand-built
  configs with an empty UUID are never pruned.
- **Assign** writes the map only into an empty slot, re-reads the stored
  map and writes configs on its copysets; a slot or config held by
  another incarnation ends the action without marking the index ready
  (it is pruned, then the next plan retries).
- **Delete** removes only configs, map and catalog entry with its UUID.
- **Reconcile** opens a replica only for a config of the catalog's UUID
  on the copyset the map names; routing ignores any other config.

Each action is applied with `UpdateRecord`; then `brief-ctl/version` is
bumped.

## 10. Tube bindings (`tubectl.go`, `tubemember.go`)

- `TubeControlPlane` wraps a `*tube.TubeNode` session (`CreateNewSession`)
  and maps `Get/CAS/Delete/List` to `Read/CAS(oldVersionCAS)/DeleteKey/
  ReadKeyRange` in tables of tablespace `brief`.
- `TubeMembership` turns `RMember.UpcallMembershipChangeCh` rosters into
  `View{Version, Live}` (node ids = member names) and
  `OperatingLeaseRenewCh` into `LeaseValid(now) = now < until - drift`.

Implementation notes (DONE):
- Create-if-absent needed a Tube extension: `oldVersionCAS =
  tube.CASKeyMustNotExist` (-1). Added to Tube with the user's OK
  (commit 904b869e). `CAS(oldVersion 0)` maps to it. Without it, two
  concurrent creates could both succeed.
- Versions are Tube leaf versions (create = 1, +1 per write), so a CAS
  from v returns v+1 without another read.
- Tube's DeleteKey is unconditional. `Delete` reads the version, then
  deletes. That is safe for Brief because nothing moves a record out of
  the state it is deleted in.
- Requests go through `TubeNode.Read/CAS/DeleteKey/ReadKeyRange` with a
  nil session, as the czar does. Version CAS makes retries safe without
  session dedup.
- Tests: `controlPlaneConformance` runs the same behavioral suite on
  `MemControlPlane` and on a three-node Tube cluster through a follower.
  The Tube run is skipped under `-short`; the fast inner loop is
  `go test -short`. `TubeMembership` is tested from its two input
  channels with an injected clock: roster to live set, lease discounted
  by drift, older grants never shortening newer ones, malformed upcalls
  ignored.

## 11. Coordinator and search (`coordinator.go`, `search.go`)

- `Bulk([]WriteReq)`: group by shard, send per-shard sub-batches to
  primaries in parallel; on `ErrNotPrimary`/`ErrStaleTerm`/unreachable,
  refresh placement and retry (≤ 5 times with backoff); per-item results.
  Every try of a sub-batch carries the same names, so the shard applies
  it once however often it is sent (`writeShard`, §7.3c).
- `Get(index, id)`: any in-sync replica, primary first when `realtime`.
- Search: (superseded) a bleve-query search over `remoteShard`
  adapters and `bleve.MultiSearch` was built first and has been removed;
  searches are the ES API's (§20). Replica choice: rendezvous
  hash of (shard, node, query-hash) among live in-sync replicas; on
  error, next replica. Then fetch `_source` for the page with `get`
  grouped by the node that answered.
- Leaf wire format: hits `{id, score, sort, fragments, fields}`, total,
  max score, facets (bleve facet results JSON), so no `error` interfaces
  cross the wire.

## 12. HTTP API and web demo (`httpapi.go`, `webdemo.go`)

Endpoints of ARCHITECTURE §13 (subset): index create/delete/list, doc
put/get/delete, `_bulk` (NDJSON), `_search` (bleve query JSON or `q=`
query-string), `/_cat/nodes|copysets|shards`, `/_cluster/health`.

`brief webdemo` serves a single-page "search engine" (search box, result
list with title, URL/path, snippet, hit count, latency, pagination) that
calls a brief node's `_search` (proxied to avoid CORS): by default the
node at `http://localhost:9200` (`-backend URL` for another), or, with
`-memonly`, one node in this process, in memory, loaded with the sample
corpus.

## 13. Unit test design

The unit tests are the primary regression barrier. Each sub-system has a
behavioral test file; names state the behavior.

### 13.1 Routing and placement (`routing_test.go`, `copyset_test.go`)

- `TestShardOf_IsStableAndInRange`, `TestShardOf_SplitSendsDocsToChildren`
  (`ShardOf(k, 2n) ∈ {2s, 2s+1}` when `ShardOf(k, n) = s`),
  `TestShardOf_SpreadsUniformly` (χ² bound on 64k keys).
- `TestBuildCopysets_DistinctDomains`, `_Disjoint`, `_RespectsMinSpares`,
  `_Deterministic`, `_NoDomainLabelsMeansPerNodeDomains`,
  `_TooFewDomainsMakesNone`.
- `TestPickReplacement_PrefersFailedDomain`, `_NeverDuplicatesADomain`,
  `_NoSpareNoReplacement`.
- `TestPickCopysetForShard_LeastLoaded`.
- `TestLossProbability_MatchesArchitectureTable` (the §6.1 numbers).
- Property test (seeded): random clusters → every copyset valid; the number of
  copysets is ⌊N/R⌋ when domains allow.

### 13.2 Records and control plane (`records_test.go`, `ctlplane_test.go`)

- `TestCopysetValidate_*` (primary ∉ in-sync, in-sync ⊄ members, dup
  members, term 0).
- `TestShardCfgTransitions_BumpTermExactlyWhenConfigChanges`.
- `TestMemControlPlane_CASCreateConflictDelete`, `_ListSorted`,
  `_FaultInjection`.
- `TestUpdateRecord_RetriesOnConflict`, `_GivesUpAfterN`, `_NoChange`.

### 13.3 Shard storage (`shard_test.go`)

- `TestShard_IndexThenGetIsRealtime`, `_DeleteThenGetIsGone`,
  `_VersionsIncrement`, `_IfSeqNoConflict`, `_PartialUpdateMerges`,
  `_CreateOpTypeRejectsExisting`.
- `TestShard_SearchFindsIndexedDocAfterWaitIndexed`.
- `TestShard_ReopenRecoversDocsOplogAndMeta` (disk, t.TempDir).
- `TestShard_IndexerCatchesUpAfterReopen` (bleve behind oplog).
- `TestShard_ApplyReplicaSkipsDuplicatesAndRejectsGaps`.
- `TestShard_ResyncRollsBackAboveKAndInstallsSuffixAtomically`
  (before-images restore prior docs; deleted docs come back; created docs
  vanish; bleve agrees after).
- `TestShard_ResyncPointIsMinOfPrimaryGCPOwnGCPAndLCP`.
- `TestShard_TruncateKeepsWindowAndNeverAboveGCPOrIndexed`.
- `TestShard_FullCopyPagesAndInstall` (+ replay of ops > S converges).
- Model-based randomized test: a random sequence of
  index/delete/update/rollback; compare `d/*` with a map model and bleve
  search results with the model.

### 13.4 Replication (`replication_test.go`) — 3 shard replicas on MemNetwork, MemControlPlane

- `TestReplication_AckedWriteIsOnAllInSync`.
- `TestReplication_SlowBackupIsShrunkThenWritesContinue`.
- `TestReplication_ShrinkCASMustSucceedBeforeAck` (control plane down →
  write not acked).
- `TestReplication_StalePrimaryIsFenced` (old term rejected by backups).
- `TestReplication_FailoverKeepsAckedWrites` (TLA counterexample replay:
  ack, shrink, failover twice → write still present).
- `TestReplication_BackupWithUnackedSuffixIsRolledBack`.
- `TestReplication_LaggingBackupCatchesUpFromOplog`.
- `TestReplication_FarBehindBackupDoesFullCopyThenJoins`.
- `TestReplication_JoinAddsToInSyncOnlyWhenCaughtUp`.
- `TestReplication_LeaseExpiredPrimaryStopsAcking`.
- Randomized chaos (seeded, short): random writes, partitions, crashes,
  failovers via the planner; check TLA invariants (`NoAckedLoss`,
  `CommittedPrefixAgrees`) on real shards after healing.

### 13.5 Controller (`planner_test.go`, `controller_test.go`)

- `TestPlan_FailoverPicksLiveInSyncMember`, `_NoLiveInSyncNoFailover`,
  `_DropsDeadBackups`, `_ReplacesAfterDelayOnly`, `_FormsCopysetsFromSpares`,
  `_AssignsShardsLeastLoaded`, `_DeletesIndex`, `_Idempotent` (plan of
  applied plan is empty).
- DONE, planner test drive (`planner_drive_test.go`):
  - `TestPlanDrive_RandomHistories`: 200 seeded histories per run (40
    under `-short`). Each is 40 rounds of random kill, revive, add-node,
    create-index and delete-index events, then a quiet phase.
  - Every round checks that Plan is deterministic and does not mutate its
    input, and that each action is safe against its input:
    - failover only to a live in-sync member at the current term;
    - drop only of dead non-primaries;
    - replace only of a member that has been down longer than the delay
      and is out of every in-sync set, with a live spare;
    - form only from spares, in R distinct domains, with an id unused so
      far;
    - assign only to a usable copyset, with a live member as primary;
    - no node given two roles in one plan.
  - After applying the plan and a simulated catch-up, the structural
    invariants are checked:
    - primary in InSync, and InSync a subset of Members;
    - each node in at most one active copyset of size R;
    - each ready index fully placed.
  - In the quiet phase the plan must reach empty within 30 rounds. The
    fixpoint must have:
    - all-live copysets Healthy;
    - no dead primary while a live in-sync member exists;
    - no index stuck creating or deleting;
    - no idle spares that could form a copyset (at least R+MinSpares
      spares in at least R domains).
  - Replay with `BRIEF_PLAN_SEED`. A soak of 8,000 histories after the
    fixes found no violation.
  - Regression tests: `TestPlan_AssignNeverPicksDeadPrimary`,
    `_AssignSkipsDeadCopysets`, `_FormedCopysetIDNeverCollides`,
    `_ResumesAssignFromWrittenShardMap`, `_ApplyToInputRefusesStaleTerm`.
- DONE (`controller_test.go`):
  - `TestControllerLease_SingleHolder`: 5 nodes; at most one believes it
    leads at any sampled instant; holder and epoch are stable; 5-25 renewal
    writes in 1.5 s with a 200 ms lease, not one per 20 ms tick.
  - `_TakeoverWhenHolderNotLive`: a cut-off holder steps down at once and
    is replaced without waiting; epoch+1; it never regains the lease while
    cut off.
  - `_TakeoverAfterExpiry`: a frozen holder that is still listed live is
    replaced no earlier than Until+ClockDrift.
  - `_NotTakenWithoutMembershipLease`.
  - `controller.leader/until` are now mutex-guarded so `Node.IsController`
    is race-free.

### 13.6 Cluster behavior (`cluster_test.go`) — N in-process nodes

- `TestCluster_CreateIndexBulkSearchGet`.
- `TestCluster_NodeFailureFailoverNoAckedLoss`.
- `TestCluster_ReplacementRestoresThreeReplicas`.
- `TestCluster_NewNodesFormNewCopyset`.
- `TestCluster_TubeQuietUnderIngest` (control-plane writes during 10k-doc
  ingest == 0 apart from lease renewals).
- `TestCluster_SearchPaginationSortFacetsAcrossShards` (merged results
  equal a single-index bleve oracle).

HTTP test drive (`httpapi_drive_test.go`) — DONE:
- `TestHTTPDrive_MalformedAndEdgeRequests`: 30 malformed or edge
  requests, each with its expected 4xx and Elasticsearch error type:
  - bad JSON, bad index names, a non-power-of-two shard count, a
    duplicate index;
  - a missing index for each verb;
  - bad `if_*` parameters, bad update bodies, `_create` on an existing
    doc;
  - bad search JSON or parameters, malformed NDJSON bulk bodies.
  No request may get a 5xx, and the data must be unharmed afterwards.
- `TestHTTPDrive_OptimisticConcurrency`: stale `if_seq_no` and
  `if_primary_term` get a 409 on index, delete and update and change
  nothing; the current pair succeeds.
- `TestHTTPDrive_RandomOpsMatchModel`: random index, create, update,
  upsert, delete and get operations on ids that need escaping (`é/x`,
  `with space`, `q?x`) agree with an in-memory model, status by status.
  Search returns exactly the model's ids.

### 13.8 Chaos test drive (`chaos_test.go`) — DONE

`TestChaos_NoAckedWriteLost` (skipped with `-short`; about 5 s):

Setup:
- Five on-disk nodes, R=3, 4 shards, DelayedReplacement 400 ms.
- Three writers send bulks of unique docs plus overwrites of per-writer
  hot keys through random coordinators.

Nemesis, one action every 80-230 ms, from a seeded RNG:
- kill (at most 2 down, at least 3 running) and restart on the same
  data dir;
- cut a link;
- isolate a node from the data plane only (Tube still sees it live);
- zombie: cut from Tube *and* the data plane while it keeps running, so
  its lease lapses and it must stop acking;
- 30% call drops on a link;
- heal.

After a final heal and restart, the checker requires:
1. Every acked unique id is readable: no acked loss.
2. Every hot key's value is at least its last acked write and no newer
   than the highest attempted.
3. Every in-sync replica equals the primary doc-for-doc (seq and source)
   once LCPs agree.
4. A match-all search total equals the documents the primaries hold, and
   that is at least the number of acked ids.

`BRIEF_CHAOS_SEED` replays a run; `BRIEF_CHAOS_SECS` lengthens it.

Results (2026-12-06):
- 5/5 default runs passed.
- A soak of 12 runs of 10 s each under `-race` passed 12/12, with 45-59
  nemesis actions and 381-1173 acked writes per run.

Checker validated by mutation: acking a write while one in-sync backup
still lags (`len(lagging) <= 1` in the batch wait) was caught in 5/6 runs
("acked write ... lost"). The mutation was reverted.

### 13.7 API and CLI (`httpapi_test.go`, `cmd/brief/main_test.go`)

- HTTP round trips with `httptest`; NDJSON bulk; error codes.
- CLI argument parsing; `brief admin` against an `httptest` server.

---

## 14. Decision log

| Date | Decision |
|---|---|
| 2026-12-06 | Terms per shard inside the per-copyset Tube record (TLA §1.2). |
| 2026-12-06 | Atomic resync (rollback + install in one yogadb tx) — FIXED the naive design's acked-write loss found by TLC. |
| 2026-12-06 | Full copy is page-based over the data-plane transport, with the taker rebuilding bleve locally (ARCHITECTURE option `rebuild_index_locally`). File-level storesync/jsync copy is DONE (user decision, 2026-12-06: do not defer): sub-system 13 below, with its own behavioral tests and test drive. The page copy stays as the fallback and as the oracle the file copy is tested against. |
| 2026-12-06 | Wire and record encoding: greenpack (user decision), replacing the first JSON draft. `Transport.Call` takes `msgp.Marshaler`/`msgp.Unmarshaler`; `UpdateRecord[T, *T Msg]`. |
| 2026-12-06 | Search merge reuses `bleve.MultiSearch` over remote-shard adapters. |


## 15. Sub-system 13: file-level shard copy via storesync/jsync (DONE)

User decision (2026-12-06): integrate it; do not defer. Built after the
node, controller, coordinator, transport and CLI stages were green.

### 15.1 Design (as built)

Only the yogadb document store is copied. bleve is rebuilt locally by the
taker (the same `rebuild_index_locally` choice as the page copy). A bleve
index is derived data and its segment files differ per node, so shipping
it would mostly send bytes the taker can recompute.

Giver (primary), `Replica.fileCopy`, entered from `fullCopy` when the
replica has a `FileCopier` and an on-disk shard:
1. `KindFileBegin{File: giver service}` to the taker. The taker opens its
   jsync gate for exactly that giver (`Gate.Expect`) and makes a staging
   directory beside its store, `docs.yoga.sync-*`. The staging directory
   holds a *copy* (not hard links) of the taker's current store files. That
   copy is the basis jsync diffs against; links would let the still-open
   store change the basis underneath. The reply carries the staging path.
2. `Shard.SnapshotDocs`: under the shard's write lock, yogadb
   `BeginSnapshot` freezes one durable checkpoint and the LCP is read, so
   the image holds exactly the ops <= LCP. The frozen files are hard-linked
   into a view directory. Writes continue meanwhile; they go to yogadb's
   snapshot WAL and are not in the image.
3. `storesync.Push` of the view into the staging path, over the node's
   rpc_hybrid server. jsync sends only the chunks that differ.
4. `DocImage.End`: yogadb leaves snapshot mode. Its snapshot WAL is
   deleted, because brief catches the taker up from its own op log, not
   from yogadb's.
5. `KindFileEnd{CopyLCP}`. The taker runs `Shard.InstallDocStore`:
   - It reads the image's ShardMeta and refuses a different
     index/shard/UUID, leaving the store untouched.
   - Under imu, mu and dbmu it closes bleve and yogadb, renames
     live -> prev and staging -> live, then reopens. If the image does not
     open, it puts prev back.
   - It sets meta (`SyncedTerm` = copy term, `LCP` = image LCP, GCP
     clamped), wipes bleve and rebuilds it.
   - It checks image LCP == CopyLCP.
6. The primary records the peer synced at the image LCP. The ordinary
   append stream replays the rest.
- Any failure: `KindFileAbort` discards the staging directory and closes
  the gate. The pump retries, starting again with Hello.
- `ErrFileCopyBusy`, sent when the taker is already taking a copy (or
  returned when the giver's one image is still in use): an ordinary error;
  the pump retries the file copy later. A second image on the giver waits
  for the first one's End rather than failing.
- `ErrNoFileCopy` means only that the taker keeps the shard in memory: the
  primary then uses the page copy (§7). An on-disk shard on a node without
  a FileCopier is refused at StartNode.

Concurrency:
- `Shard.dbmu` (RWMutex, innermost: imu, mu, dbmu) guards the db handle.
  `Get`, `DocPage`, `OpsFrom` and the indexer's doc reads hold it shared.
  Install holds it exclusively during the swap.
- Op-log retention: the copying peer pins the log at its copy start
  (`p.retain`). After the copy it stays pinned (`p.catchingUp`) until it
  has replayed to within `MaxRetainOps`. Both pins override the
  `MaxRetainOps` cap. The pin is dropped on the peer's first pump error,
  so a dead taker cannot hold the log forever.

Wiring:
- `RPCFileSync` (jsync over the `RPCTransport`'s rpc_hybrid server,
  service `brief-sync-<node>`) is the `FileCopier`. `brief serve` in Tube
  mode enables it.
- The in-process local clusters (tests; `brief serve -memonly` and the web
  demo run one node, in memory) run on `MemNetwork`; with a data directory each node also gets a loopback
  rpc_hybrid server for `RPCFileSync`, so their on-disk shards are copied
  as files too. Without one, every shard is in memory and copied by pages.

### 15.2 Tests (filecopy_test.go)

| Planned | Test | Status |
|---|---|---|
| EquivalentToPageCopy | `TestFileCopy_ShardImageInstallsExactly`: doc-by-doc (seq, version, source) equality with the giver at the image LCP; the taker's stale doc gone; a post-snapshot write absent; meta synced; index rebuilt and searchable; op catch-up from LCP+1 works; no leftovers. `TestFileCopy_ReplacementFilledByFileCopy`: over TCP, a spare replacing a dead member is filled by a file copy (asserted by `FileCopies` > 0), docs equal the primary's, search works. | DONE |
| DeltaSendsFewBytes | `TestFileCopy_RestartedMemberGetsDeltaAndKeepsConcurrentWrites`, second outage. Measured: 1.15-1.8 MB sent for a 7.2-8.5 MB store. | DONE |
| WritesDuringCopyNotLost | same test: continuous ingest during both outages; every acked id on the member afterwards | DONE |
| DonorCrashMidCopy | `TestFileCopy_FailedPushIsRetried`: an injected push failure; the taker discards staging, a retry succeeds, no staging left, all docs present. A real donor crash goes through the same abort path, plus a new primary's ordinary full copy; chaos (§14) covers it. | DONE (injected) |
| CorruptChunkDetected | jsync verifies chunk hashes itself (its own tests). At brief level, `TestFileCopy_MismatchedImageRejected`: an image of another incarnation is refused and the store is unharmed. | DONE (brief level) |
| (new) | `TestFileCopy_InMemoryShardsCannotFileCopy`: `ErrNoFileCopy` -> page fallback | DONE |

The restart test takes about 20 s (35 s with `-race`) and is skipped with
`-short`.

Measured fact: the *first* file copy to a member whose store was built
from ops is not a delta (5.7 MB of 6.2 MB). Two yogadb stores with the same
content but different histories share few chunks. The delta pays off when
the taker's store descends from an earlier image of the giver's, which is
the common restart case after one full copy.

Observation, not a bug: a member whose replica opens after the first bulk
of a freshly created index can get a full copy, because the primary does
not count it in the truncation floor until its pump exists. This is
correct (it is a copy, not a loss) but wasteful. It is noted for the
test-drive phase.

### 15.3 Bugs found (FIXED)

- FIXED (jsync): `DirTaker`, `DirGiver`, `Giver`, `Taker` and
  `SyncService.Start` re-panicked when the circuit was cancelled.
  rpc_hybrid's `ErrContextCancelledCkt` is a distinct error value, so the
  `r != rpc.ErrContextCancelled` check missed it, and a giver that went
  away mid-push crashed the taker's whole process. All five now use
  `isNormalShutdown`, which applies `errors.Is` to all three shutdown
  errors. User approved the fix (2026-12-06).
- FIXED (replication): copy livelock. Under `-race` a copy outlasted
  `MaxRetainOps` of concurrent ingest. The cap truncated the ops after the
  image, the member needed another copy, and this repeated forever (seen:
  six copies in 30 s). Fixed with the `catchingUp` pin, and `copying` now
  overrides the cap (§15.1).

## 16. Bugs found by tests (FIXED)

- FIXED (shard): `commitMeta` took the meta by value, so LCP never
  advanced. Now it takes a pointer.
- FIXED (shard): lock-order deadlock between the index lock and the
  meta lock in Resync/ResetForCopy. Order is now imu before mu.
- FIXED (node): concurrent `reload` calls (poll loop, coordinator retry,
  CreateIndex) could each open a replica of one shard. The orphan kept
  acting, as a primary too, and an acknowledged write was lost after
  failover (`TestCluster_NodeFailureFailoverNoAckedLoss`, about 1 run in
  3). `reload` now holds `recMu`. Verified with 25 stress iterations and
  `-race`.
- FIXED (coordinator): a realtime get could fall back to a backup that a
  stale view still listed as in sync. Get now reads the primary only, and
  a replica whose own config lists it out of sync refuses reads with
  `ErrNeedSync` (retryable).
- FIXED (planner, found by the planner drive): a new shard on a degraded
  copyset could get a dead member as primary. If the same plan replaced
  that member, the shard ended up with a primary that was neither a
  member nor in sync. The CAS applier had the same flaw whenever the
  planned primary was replaced between planning and applying.
  - New shards now go only to copysets with a live member, and
    primaries are picked among live members.
  - Both appliers build the config with `NewShardCfg`. It checks again
    that the primary is still a live member (re-picking if not), and
    puts only live members in sync. The CAS applier errors instead of
    marking an index ready when one of its shards cannot be placed.
- FIXED (planner, found by the planner drive): copyset ids hash the
  founding members and survive replacements. Founders that came back as
  spares therefore re-formed a copyset with the id of the one they had
  founded.
  - In Tube, the create-if-absent CAS failed on every tick, so those
    spares were never used: a liveness bug. The dry-run applier
    overwrote the live copyset and its shards.
  - `form` now takes the next free `-N` suffix, deterministically.
- FIXED (shard/replication, found by TLC; pre-existing since the page
  copy of sub-system 5): `FinishCopy` set the op-log floor at the copy's
  LCP, but the copy holds ops above its GCP that may be uncommitted.
  Resync keeps every op below the floor as "committed and identical
  everywhere", so after a failover to a member that never had those ops,
  the copied replica kept phantom writes and diverged. The trace is
  `BriefReplication_PageFloorBug.cfg`, invariant `FloorIsCommitted`.
  - The floor is now the GCP. The copy-end frame carries the op records
    (GCP, LCP] with their before-images, so they stay rollbackable.
  - The primary pins its op log at the copy's GCP, not its LCP.
  - `InstallDocStore` (file copy) refuses an image whose floor is above
    its GCP. A file image carries the giver's own op log and floor, and
    the giver's floor is never above its GCP, so file copy was already
    safe.
  - Regression test: `TestShard_PageCopyKeepsUncommittedOpsRollbackable`.
    Without the fix the taker ends with `[x1 x2 x3]` against the new
    primary's `[x1 y2]`.
  - The chaos drive never hit this: it needs a copy taken while ops are
    uncommitted, then a failover to the one member that lacks them.
- FIXED (`brief serve`, found by the live Tube run in §17): an invalid
  Tube client config panicked inside Tube's validation. It is now an
  error (`loadTubeConfig`), covered by
  `TestServe_BadTubeConfigIsAnErrorNotAPanic`.
- FIXED (controller appliers, found by TLC on `tla/BriefPlacement.tla`,
  §1.4; each reproduced by a failing Go test before the fix):
  - Racing assigns of one index to different copysets could leave it
    ready with no config where its map points: writes and searches to
    that shard fail forever
    (`TestPlacement_RacingAssignsUseTheStoredMap`).
  - A stale delete of a deleted incarnation removed a re-created index's
    configs and map (`TestPlacement_StaleDeleteSparesTheNewIncarnation`).
  - A stale assign of a deleted incarnation overwrote a re-created
    index's map (`TestPlacement_StaleAssignNeverReplacesALiveMap`).
  - Leftovers are never served and are pruned
    (`TestPlacement_LeftoversAreNotServedAndArePruned`).
- FIXED (node, found by the DST): a realtime get was served by any
  replica its own config listed in sync, so a zombie old primary served
  stale values. Only the primary of its config, holding its lease,
  answers (`TestDST_DeposedPrimaryRefusesRealtimeGet`).
- FIXED (replication, found by the DST): a write the primary applied but
  could not commit failed with ErrNotPrimary, and the coordinator
  retried it on the next primary, applying it twice (an old value over
  newer acked writes; one delete removing two documents). It now fails
  with ErrOutcomeUnknown, which is not retried
  (`TestDST_AppliedUncommittedWriteIsNotRetried`). The cost: a write
  caught by a planned primary handoff can now end with an unknown
  outcome (a 503) where it was retried before; safe retries would need
  write-id deduplication. (They have it now: §7.3c, and the entry on
  request ids below.)
- FIXED (node, found by the DST under -race): a realtime get read writes
  the primary had applied but not yet replicated, which a failover could
  lose. Gets now run on the writer goroutine once everything applied is
  on every in-sync backup (`ReadCommitted`,
  `TestDST_RealtimeGetSeesOnlyCommittedWrites`); a realtime get now
  waits behind the current batch's replication.
- FIXED (coordinator and replication, found by review after the
  read-consistency proof): a write the coordinator sent again was
  applied again when the first try had been applied: its answer was
  lost, or the primary died after replicating it. A create answered 409
  for its own document, and a late second try put an old value back
  over a write another client had been told replaced it
  (`TestRetry_CreateWhoseAnswerWasLost`,
  `TestRetry_LateRetryDoesNotUndoALaterWrite`,
  `TestRetry_CreateWhosePrimaryDiedBeforeAnswering`). Coordinators now
  name their writes and replicas keep the names (§7.3c). A write the
  primary applied and could not commit is sent again too
  (`TestRetry_WriteThePrimaryCouldNotCommit`), so a write caught by a
  planned handoff gets its answer from the next primary, unless that
  primary has to refuse it (§7.3c, what it does not cover).
- FIXED (shard, found by the full suite on a machine loaded by TLC, once
  in sixteen runs): at the end of a copy the taker's op log is made to
  begin at the copy's GCP, and then its index is built from the
  documents. The indexer could run in between, with a checkpoint from
  before the copy, fail with "requested ops were truncated from the op
  log", and its error was kept for ever: every later wait for the index
  on that replica (a search after a write, `refresh=wait_for`) failed
  until the node restarted. `FinishCopy` and `InstallDocStore` now hold
  the indexer's lock from the change of the op log to the end of the
  rebuild (`TestShard_CopyEndsWhileTheIndexerRuns`). Two faults beside
  it: an index whose checkpoint is under the op log's floor for another
  reason (its directory lost, or older than the store) was never built
  again, and is now emptied and built from the documents
  (`TestShard_IndexBehindTheOpLogIsRebuilt`); and an indexer error is
  now kept only until a pass works, a failed pass is tried again without
  a write to wake it, and a wait is ended only by a pass that fails
  after the wait began (`TestShard_IndexerErrorThatPassedIsForgotten`).
- FIXED (coordinator, found by the same loaded run): a new index's
  shards have every member in sync from the start, and `CreateIndex`
  returned when the catalog said ready, before the members had read the
  placement and opened their shards. A first write in that window waited
  for a member that answered "no replica here", and after
  `ReplicaTimeout` the primary dropped it: a new term and a full copy,
  for a member one poll behind. Ten of 28 parallel runs of
  `TestOS_KNNDifferential` saw `_primary_term` 3 or 5 on a new index.
  `CreateIndex` now asks the live in-sync members of each shard until
  all have opened their shards, for `ReplicaTimeout` at most
  (`TestCreateIndex_ReturnsWhenItsReplicasAreOpen`,
  `TestCreateIndex_DoesNotWaitForEverForAMember`). None of 28 parallel
  copies of six runs failed after it.
- FIXED (coordinator, found by the full suite under `-race` on a loaded
  machine): a page of a scroll and a search of a point in time are asked
  of the node that holds the cursor, with one call. A node that did not
  serve reads at that moment, a primary whose read authority had lapsed
  between two heartbeats, answered "replica needs resync for this term"
  and the request failed with 503, though the node serves reads again a
  heartbeat later with its cursor as it was (`TestES_ScrollPaged`). The
  refusal comes before the cursor is touched, so the call is made again
  for `ReadWait` while the node gives that answer (`pinnedCall`), as
  `readCall` does for a read any copy can answer
  (`TestES_PinnedReadOutlastsAMomentWithoutReadAuthority`).
- FIXED (replication, found by `TestBigDoc_AtTheFileLimit` under
  `-race`, where it failed every time): the primary dropped a backup the
  moment the backup answered a long call. `dropSilent` counted silence
  from when the last answered frame was sent, which is what read
  authority counts from, and not from when the answer came. A frame
  that carries a large document may take longer than `ReplicaTimeout`
  (`transferAllowance`), so at its answer the backup had been "silent"
  for the whole call; if the writer looked before the next heartbeat
  was out, it was dropped: a new term, and the large frame sent again
  to every backup. With the default five seconds, a 100 MB document
  over a slow link does the same. Silence now counts from when an
  answer came (`pump.silent`,
  `TestRepl_BackupThatJustAnsweredIsNotSilent`). The test had two
  faults of its own under `-race`, where its three nodes are one slow
  process: the failover tests' 150 ms `ReplicaTimeout`, and a search
  that waits for bleve to index 100 MB (over 20 s there) against a
  10 s `ReadWait`. It now runs at a served cluster's times.
  `TestCluster_ControlPlaneQuietUnderIngest` had the first of these
  too, and got the default `ReplicaTimeout`.
- FIXED (`jsync`, found by the same run): the directory taker added up
  its workers' byte counts without waiting for the workers when it was
  told to give up, a data race that the race detector charged to all
  five file-copy tests running at the time. The counts are under a
  mutex. The race did not show again in 640 runs before the change; the
  fix is by reading the code.

---

## 17. Live run on a real Tube cluster (outside tests)

`scripts/tube_demo.sh` starts a single-replica Tube server on
127.0.0.1:17000 and three `brief serve` nodes (n1..n3, domains rack1..3)
under one demo directory. It points `XDG_CONFIG_HOME`/`XDG_DATA_HOME`
there, so the user's `~/.config/tube` is never touched. `DEMO=dir
scripts/tube_demo.sh stop` stops it.

Bootstrap notes (Tube):
- The config directory is `$XDG_CONFIG_HOME/.config/tube`.
- A fresh cluster's membership is empty, so even a one-node cluster
  never elects itself. `tubeadd -f node_0 -c node_0` (which reads
  `tup.default.config`) forces node_0 in once.

Run on 2026-12-06:
1. All three nodes joined as Tube members, formed one copyset and
   elected n3 controller. Health was green.
2. `brief admin load code <brief source dir> -shards 4` indexed 54
   files. `brief admin search` returned ranked hits. `brief admin shards`
   showed every shard with in-sync {n1,n2,n3} and equal LCPs.
3. `kill -9` of n1, the primary of code/0. Tube's membership lease lapsed
   about 7 s later. Every shard failed over to term 2 with in-sync
   {n2,n3}, the cluster went yellow, and search through n2 kept working.
4. A write during the outage was acknowledged. n1 restarted on its data
   directory, caught up from the op log, and the cluster was green within
   about 2 s. Search through n1 found the outage write.
5. `brief webdemo -backend http://127.0.0.1:19201 -index code` served the
   search page and `/api/search` with highlighted snippets.
6. The script was then re-run from scratch, unattended: the cluster came
   up, and load and search worked through a different node.

---

## 18. Process audit: how closely the build followed the goal's order

The goal asked for, per sub-system: behavioral tests first, then the
implementation, then a test drive; and a TLA+ model before implementing.
This is what the git history shows, without claiming more than it can.

| Requirement | Evidence | Verdict |
|---|---|---|
| TLA+ model before implementation (replication) | `3eab4a67` (17:24) commits `BriefReplication.tla` with TLC verdicts before the first code commit `4b26f3e4` (17:31). The acked-loss bug it found shaped the atomic resync design. | Met |
| TLA+ for file copy and op-log truncation | Added to `BriefReplication.tla` after `filecopy.go` existed (§1.3). It found a real page-copy floor bug, fixed test-first. | Not in order: model after code |
| TLA+ for the planner (index lifecycle) | `BriefPlacement.tla` (`006468e4`) was written after `planner.go`/`controller.go`. It was checked against the code as built, found three races, and the fix followed with failing tests first (`3f2b52e2`). | Not in order: model after code |
| Behavioral tests before implementation | Each sub-system's `*_test.go` was committed in the same commit as its implementation (sub-systems 1-6, 8-11, 13), so the history cannot show which came first. `controller_test.go` came 37 min after `controller.go`. | Not shown |
| Test-first for fixes | §16 entries found after the first build (page-copy floor, placement races, `brief serve` panic) each have a regression test that was run failing before the fix. | Met for these fixes |
| Detailed design before code | `DETAILED_DESIGN.md` was first committed together with the first code (`4b26f3e4`), not before it. Its §1 model results predate the code. | Partly |
| Test drive per sub-system | Status board, column "Test drive"; each drive is a committed test file. | Met |

For future sub-systems: commit the design section and the behavioral
tests, failing, before the implementation commit; and commit any TLA+
extension, with TLC run against the planned design, before the code it
models.

---

## 19. Sub-system 14: shard moves, rebalance, drain, `no_spare: shrink`

### 19.1 The move protocol

A shard moves whole from copyset S to copyset D (ARCHITECTURE §9.5). S's
record holds the shard's config throughout, until the map flips. The
config gains one field:

```go
type ShardMove struct {
    To      string   // destination copyset id
    Members []string // D's members when the move started
    Flipped bool     // the flip (step 2) happened: the config is frozen
}
ShardCfg.Moving *ShardMove // zid 4; nil when not moving
```

The shard's *effective members* are the nodes that host it and that the
primary streams to, copies to and joins:

| config | effective members |
|---|---|
| `Moving == nil` | S.Members |
| `Moving`, not flipped | S.Members ∪ Moving.Members |
| `Moving.Flipped` | Moving.Members |

Steps, each one CAS by the controller, re-validated against a fresh read:

1. **Start** (`ActMoveStart`). The config gets `Moving{To: D, Members:
   D.Members}`; the term is unchanged. Nodes of D now open the shard as
   recovering backups. The primary pumps to them and copies its store to
   them (sub-system 13). `tryJoin` adds each one to InSync when it has
   caught up (term+1 per join), as for any recovering member.
2. **Flip** (`ActMoveFlip`), when `Moving.Members ⊆ InSync` and one of
   them is live. Exactly one CAS of S's record sets:
   - Term = T+1;
   - Primary = a live D member;
   - InSync = Moving.Members;
   - `Flipped = true`.

   This is TLA+ `MoveFlip`. It fences the old primary as a failover does.
   The old primary can no longer commit: every D member is in its in-sync
   set, and they now reject term-T frames. The old primary need not be
   dead.
3. **Finish** (`ActMoveFinish`), when S's config is flipped:
   1. Copy the config, without `Moving`, into D's record. Same term,
      same UUID.
   2. CAS the shard map's slot from S to D.

   Routing now finds the config on D. S's config is then an orphan: the
   map names D. `planPrunes` removes it, and the S-only nodes close and
   destroy their replica.

**Abort** (`ActMoveAbort`, TLA+ `MoveAbort`). If a move has not flipped
and D stops being usable (a member dead, or the copyset retired), the
controller removes `Moving` and drops the D-only members from InSync
(term+1). This needs the primary to be an S member. If a failover has
already put the primary on D, the move goes on to the flip.

### 19.2 Why the frozen config is safe

The model has one record. The code has two: S's and D's. Between steps 2
and 3.2, both may hold the shard's config. If either could change on its
own, the two could diverge. Example:

- the map flips to D;
- a stale primary then shrinks InSync in S's record (term T+2);
- it commits without a backup that D's record (term T+1) still counts as
  in sync.

So a flipped config is **frozen**:

- `UpdateShardCfg` refuses to mutate a config with `Moving.Flipped`;
- the planner plans no failover and no drop for one.

The copy in D is therefore identical to S's config, term included. The
first change after the map flip happens in D's record at T+2, and every
node follows the map to it. The cost is that writes stall if a D member
dies between steps 2 and 3. Step 3 is two controller CASes that the same
controller step runs right after step 2.

### 19.3 Other appliers that a move touches

- **`planPrunes` exempts D's copy** while the map still names S and S's
  config is flipped toward D. Otherwise step 3.1 would be pruned before
  step 3.2.
- **`ActPrune` re-validates the term** (new field `Action.Term`). Suppose
  a stale prune of S's old config is applied after the shard has moved
  back to S. It must not delete the new config. Every flip bumps the
  term, so the two differ.
- **Failover candidates** are drawn from the effective members that are
  in sync.
- **Copyset state:**
  - "full" means every member of the copyset is in the config's InSync,
    not that the counts are equal. A moving config has more members.
  - Flipped configs are ignored.
- **Node reconcile.** A node wants shard k when:
  - the map's copyset holds k's live-incarnation config; and
  - the node is one of that config's effective members.

  `SetConfig` gets the effective members.
- **One move at a time, cluster-wide.** That keeps the extra copy
  traffic bounded.

### 19.4 Policies that start moves

1. **Rebalance.** Only usable copysets take part: healthy, with all R
   members live and no draining member. If the shard counts of the most
   and least loaded of these differ by 2 or more, move one shard from
   the most loaded to the least loaded. Which shard:
   - its index is ready;
   - it is not moving;
   - it has the smallest key.

   New copysets formed from spares fill up this way.
2. **Drain a node.** `POST /_brief/drain/{node}` writes
   `brief-drain/<node>`; `DELETE` cancels it. A draining node is
   replaced in its copyset as if it had failed (ARCHITECTURE §9.5), but
   only when a spare is available, so redundancy is never lowered while
   none is. The steps reuse the existing actions:
   - fail over its primaries to in-sync live members;
   - drop it from InSync;
   - `ActReplace` with the spare. A drain needs no `DownSince` wait.

   The spare then recovers the copyset's shards (sub-system 13). The
   drained node holds no copyset membership and becomes a spare. The
   operator can stop it once `_cat/copysets` no longer lists it.
3. **`no_spare: shrink`.** Set `PlannerConfig.NoSpare = "shrink"`; the
   operator's approval is that setting. Shrinking happens when:
   - a member has been down longer than `DelayedReplacement`; and
   - no spare exists.

   The planner then marks the degraded copyset `draining` and moves its
   shards away, one at a time, to usable copysets. When it holds no
   config, it becomes `retired`. Its live nodes are then spares, and
   other degraded copysets can use them. A draining copyset takes no
   new shards and is never a move target.

### 19.5 Model checking (TLA+ `BriefReplication`, constants `Src`, `Dst`)

| Config | Src → Dst | Fencing | Verdict |
|---|---|---|---|
| `Move` | {n1,n2} → {n3} | lease | see §19.7 |
| `MoveOverlap` | {n1,n2} → {n2,n3} | stale controller | see §19.7 |
| `MoveFileCopy` | {n1,n2} → {n3}, with copies and truncation | lease | see §19.7 |

The existing configs set `Src = Nodes` and `Dst = {}`, so they are
unchanged.

### 19.6 Tests (`move_test.go`), written before the code

1. `TestMove_PlannerRebalancesOntoNewCopyset`. Two copysets: A holds 4
   shards and B none. The plan holds exactly one `ActMoveStart` A→B. A
   second plan, while that move is in progress, starts no other move.
2. `TestMove_FlipFencesOldPrimary`. Apply start and flip by hand (no
   nodes). The config's term is T+1; its primary and InSync are on D;
   `UpdateShardCfg` refuses to mutate it.
3. `TestMove_FinishCopiesThenFlipsMap`. After finish:
   - the map names D;
   - D's config equals the flipped one minus `Moving`;
   - `settle` prunes S's config;
   - `requireServable` holds after every step.
4. `TestMove_StalePruneSparesMovedBackConfig`: the term guard.
5. `TestMove_AbortWhenDestinationDies`.
6. `TestCluster_MoveUnderLoad` (cluster). Three copysets' worth of nodes,
   an index, and a writer goroutine acking writes. A new copyset forms
   from added nodes. Wait until a shard has moved. Then:
   - every acked write is found;
   - search equals the oracle;
   - the S-only nodes no longer host the shard.
7. `TestCluster_DrainNode`. Drain a member while a spare exists. The
   cluster goes green with the spare in its place; no acked write is
   lost; the drained node hosts nothing.
8. `TestCluster_ShrinkWhenNoSpare`. Kill a node with no spare and
   `NoSpare = shrink`. Its copyset's shards move to the other copysets,
   it retires, and the cluster goes green.

### 19.7 Results

- TLC: `Move` and `MoveOverlap` complete with no error (§1 table);
  `MoveFileCopy` (a move whose joiner recovers by file copy) **found a
  bug**. NoAckedLoss was violated at depth 14: a late, older copy image of
  the same term reached a replica after a newer one. Installing it took
  the replica's log back, below ops that were already acknowledged.
  - The fix is in the model and the code. An image is installed only if
    its term is at least the replica's known term, and, within the
    replica's synced term, only if it does not shorten the log.
    - In the model, `RecvImage` is guarded by `ImageRegress` (FALSE in
      every cfg). `BriefReplication_ImageRegressBug.cfg` sets it TRUE and
      reproduces the bug.
    - In the code, the guard is in `InstallDocStore`, which refuses
      before the swap (`img.LCP != wantLCP`, `term < KnownTerm`,
      `term == SyncedTerm && img.LCP < LCP`).
    - The test is `TestFileCopy_RefusesOlderImageOfSameTerm`.
  - TLC on the fixed model, bounded by disk rather than completed:
    - `MoveFileCopy` (MaxTerm 4): no violation through about 718M
      distinct states (443M still queued) when the disk filled.
    - `MoveFileCopySmall` (MaxTerm 3): no violation through depth 19
      and 836M distinct states (367M queued), stopped as its state
      directory neared the disk. At this size the bug twin,
      `ImageRegressBugSmall`, still violates `NoAckedLoss` at depth 13
      in 38 s, so the fixed model is clean six levels past the depth at
      which the bug shows.
    - Neither run completed; finishing either needs more disk than the
      machine has spare (its state directory grows about 2 GB a minute).
- Rebalance, drain and `no_spare: shrink` are implemented and tested
  (status row 14).

---

## 20. Sub-system 19: OpenSearch wire compatibility for OpenSearch-Dashboards (absorbs 18)

The goal is to run **OpenSearch-Dashboards (OSD) 3.10.1** unmodified on
Brief: core OSD and the full docker image with its 16 bundled plugins.
OPENSEARCH_DASH_SPEC.md (the spec) says, call by call, what OSD sends and
what it needs back. This section is how Brief does it.

Brief speaks the OpenSearch REST API at `/`, and every index is an
OpenSearch index. Its own API, under `/_brief/`, keeps only what that
API has no place for (`data_dir`, `_cat/copysets`, drain).

**History.** This work began as Elasticsearch compatibility for Kibana
9.5.0, specified in KIBANA_SPEC.md. Current Kibana is no longer Apache-2
licensed, so Kibana is no longer a goal. OPENSEARCH_DASH_SPEC.md is
self-contained, and KIBANA_SPEC.md was removed (it remains in git
history). The Elasticsearch dialect it produced is still served (§20.10):
OpenSearch and Elasticsearch share most of their REST surface, so the
same code serves both. Its tests stay green as regression tests
(§20.8), but no new work targets Kibana.

### 20.1 Evidence first

**The capture is the source of truth** (spec §0.1). The calls OSD makes
depend on its version, its plugins and its configuration, so they are
recorded rather than guessed. Tooling (spec §8):

- `tools/esproxy` sits between OSD and a backend and logs every
  exchange as JSON lines.
- `tools/osd/capture.sh <out.jsonl> [backend]` boots, on the host:
  - real OpenSearch 3.10.1 (`osgold`, :9278, security off);
  - the proxy;
  - OSD.

  It waits for OSD's `overall.state == green`. `OSD_CORE=1` strips the
  bundled plugins. Given a backend (for example `brief serve` on
  :9333), it captures OSD against that backend instead.
- The captures are in `test_vectors/capture/os3.10.1/`:

  | file | what it records |
  |---|---|
  | `osd_core_boot.jsonl` | core OSD on real OpenSearch |
  | `osd_full_boot.jsonl` | the full image on real OpenSearch |
  | `osd_core_on_brief.jsonl` | core OSD on Brief |
  | `osd_full_on_brief.jsonl` | the full image on Brief |

What the captures say OSD needs:

- Core OSD boots with **nine calls** (spec §3.1):
  - identity (`GET /`) and the `_nodes` version poll;
  - `_cat/plugins`;
  - its index template check (`_cat/templates`);
  - creating `.kibana_1` and aliasing `.kibana` to it, after a 404 from
    each;
  - the GET form of `_refresh`.
- The full image adds only **four saved-object finds** (spec §6.1).
- Discover, Visualize and Dashboards then need:
  - the search and aggregation surface (spec §4);
  - point in time on OpenSearch's routes (spec §4.6);
  - OSD core's Painless scripts (spec §5).
- The plugins' own APIs (`/_plugins/...`) are needed only when a plugin
  is used. ISM and observability are implemented (spec §6).

Spec §9 is the endpoint checklist, with each row marked as measured.

### 20.2 Shape

One HTTP handler, `NewESHandler(n, ESConfig)`, serves both dialects at
`/`. `brief serve` mounts it with Brief's own API under `/_brief/`.

Files:

| file | contents |
|---|---|
| `es_http.go` | router, version headers, the error shape (spec §1.4), unknown-parameter 400s, `filter_path`, NDJSON, gzip, dialect choice (§20.10) |
| `es_meta.go` | index metadata, mappings, dynamic mapping, aliases, generic resource store, index-expression resolution |
| `es_cluster.go`, `os_t0.go`, `os_cat.go` | identity, `_nodes`, `_cluster/*`, `_stats`, `_cat` |
| `es_doc.go` | single-doc APIs, `_bulk`, `_mget`, `_update` (including scripts), by-query, `_tasks` |
| `es_query.go`, `os_query_check.go` | query-DSL parser and evaluator, date math, analysis; mapping-aware shard failures |
| `es_search.go`, `os_search.go`, `es_scan.go`, `os_pit.go` | `_search`, `_count`, `_msearch`, PIT (both route families), sort, `search_after`, `_source`/`fields` |
| `es_aggs.go`, `os_aggs_*.go` | aggregations, including pipelines, t-digest and HDR percentiles, geo |
| `es_script.go`, `es_painless.go` | Painless (§20.7) |
| `os_ism.go`, `os_ism_run.go`, `os_obs.go` | the ISM and observability plugin APIs |
| `highlight.go`, `os_highlight.go` | highlighting (the unified highlighter's passages and scoring; native `<mark>`) |
| `es_bleve_doc.go`, `es_ixview.go`, `es_prune.go` | ES documents indexed into bleve as the evaluator sees them; the shard phase's view of bleve; candidate pruning |
| `os_list.go`, `os_cat_more.go`, `os_cat_more_cols.go` | `_list/*` and the further `_cat` APIs |
| `os_search_pipeline.go` | search pipelines |
| `os_reports.go`, `os_reports_run.go` | the reports-scheduler plugin |
| `os_async.go`, `os_async_query.go` | asynchronous search; `_async_query` errors |
| `os_knn.go`, `os_knn_query.go` | `knn_vector`, the `knn` query, the k-NN plugin API |
| `os_sql*.go` | the SQL plugin (v2 engine) |
| `os_ppl*.go` | PPL |
| `os_ml.go`, `os_ml_predict.go` | ML Commons: connectors, remote models, predict, tasks, profile, stats |
| `os_alerting*.go`, `os_notify.go` | alerting (monitors, triggers, actions, scheduler) and notifications |
| `os_security.go`, `os_security_api.go`, `os_security_authz.go` | the security plugin: authentication, REST API, authorization, tenants |
| `os_*_test.go`, `es_*_test.go` | behavioural and differential tests (§20.8) |

### 20.3 Metadata: linearizable, in the control plane

OSD's saved-object migration (spec §3.3) depends on these operations
being linearizable:

- index creation, where exactly one of several racing creators wins;
- the alias swap;
- mappings, settings and blocks.

They all live in Tube and change by CAS.

- **`IndexMeta.ES`** holds the index's definition: mappings (with
  `_meta`, verbatim), flat settings, and creation date. Changes are made
  by CAS on the catalog record.
  - Names follow OpenSearch rules (spec §1.6):
    - lowercase;
    - may start with `.`;
    - must not start with `_`, `-` or `+`;
    - none of `\ / * ? " < > | , #` or space;
    - not `.` or `..`;
    - at most 255 bytes.

    `ValidIndexName` widens to that.
  - `.kibana_1`, the name OSD still uses for its saved objects, is an
    ordinary index. An index name never appears in a file path: shard
    directories use the UUID.
- **Aliases: one record, `brief-es/aliases`.**
  - `POST /_aliases` is one CAS of that record, so all its actions apply
    atomically or not at all. This is the migration's linearization
    point: `.kibana` moves to the new index in one step.
  - `must_exist` and `remove_index` are validated against the same read.
  - `remove_index` first marks the index deleting in the catalog, then
    CASes the aliases record. A crash between the two leaves an alias to
    a deleting index, which the resolver skips.
- **Other resources** are stored verbatim in table `brief-es`, keyed
  `<kind>/<name>`, and GET returns them as stored. These are index and
  component templates, legacy templates, ingest pipelines, data streams
  and cluster settings.
- **Plugin state** is kept where the real plugins keep it, as documents
  in their hidden indices. ISM uses `.opendistro-ism-config` and
  observability uses `.opensearch-observability`, so the plugins' own
  index reads see the same documents.
  - Composable templates take effect when an index is **auto-created**:
    the highest-priority match is merged with its component templates.
  - `data_stream: {}` makes a matching name a data stream: a backing
    index `.ds-<name>-000001` plus a record. Writes go to the backing
    index, and searches fan out to it.
  - Ingest pipelines are stored, never run. A write that names one with
    `pipeline=` gets a 400, never a silent skip.

### 20.4 Documents

Brief already has what spec §1.5 asks for:

- per-doc `_seq_no` (the shard op seq), `_primary_term` (the shard term),
  `_version`;
- OCC via `if_seq_no`/`if_primary_term`.

The API layer adds:

- **Dynamic mapping.** Before a write is forwarded, the coordinator
  checks the doc against the index's mapping.
  - `dynamic: strict` → 400 `strict_dynamic_mapping_exception`, with the
    reason string from spec §1.4.
  - `dynamic: true` adds the new fields by CAS on `IndexMeta.ES` before
    the write is acknowledged. A JSON value maps as follows:
    - a string becomes `text` plus `.keyword`, or `date` if it parses
      as one;
    - an integer becomes `long`;
    - a float becomes `float`;
    - a boolean becomes `boolean`.

  A new field is in the mapping before any doc that uses it is visible,
  so `_mapping` and `_field_caps` never lag the data.
- **Auto-create** on a write to a missing name, unless `require_alias`
  is set. A matching template applies.
- **`_update`:**
  - partial doc merge (objects recurse, arrays replace);
  - `upsert`, `doc_as_upsert`, `detect_noop`;
  - `retry_on_conflict`;
  - scripts (§20.7);
  - `get._source` in the response, which OSD's saved-objects update
    requires (spec §3.5).

  It runs as a read, then a conditional write with
  `if_seq_no`/`if_primary_term`, retried. That is OCC, so it is atomic
  per document.
- **Write blocks:** see §20.6.

### 20.5 Search executor

OSD needs exact OpenSearch semantics over its saved objects (a small,
mostly keyword-typed corpus) as well as over user data. Each kind of field must behave per its mapping:

- `term` on `text` compares against analysed tokens;
- `term` on `keyword` is exact;
- dates go through date math;
- an unmapped field matches nothing.

bleve's own query DSL does not mean what OpenSearch's does. So the API
layer has its **own exact evaluator**: a pure Go
function of (document `_source`, ES mapping, query). The same code runs
on the shard (filtering, aggregating) and the coordinator (sorting,
merging). Steps:

1. **Shard phase:** an RPC per shard, sent to the primary, or to the
   node holding a PIT.
   1. Take a view of the shard's bleve index (`esIxView`, below).
   2. If the search wants no hits (`size: 0`) and bleve answers its
      query exactly (`es_exact.go`), the matches are a set of bleve
      document numbers: the count is the set's, the aggregations are
      collected from doc values, and no source is read.
   3. Otherwise read the candidates bleve's postings allow, from the
      store, and evaluate the query. BM25 for `match`-family clauses
      uses shard-local statistics (the default `query_then_fetch`).
   4. Return the count and the shard's top `from+size` by the sort,
      after `search_after`; with aggregations, their partial results
      (below). When the coordinator needs every match (`post_filter`,
      `collapse`, `min_score`, OpenSearch's `terminate_after`, or an
      aggregation not collected as parts), return every match instead.
2. **Coordinator phase:** merge, sort and page; merge the shards'
   aggregation parts and render them (or aggregate every match's
   document); then shape the response (`hits.total` modes, `_source`
   filtering, `fields`, `seq_no_primary_term`, `version`, `sort`
   values, `pit_id`).

Visibility: the shard phase first waits until the shard's bleve index
covers every write committed so far (`WaitIndexed` to the LCP), then
reads the store. Every acknowledged write is therefore searchable once
the shard has indexed it; `refresh` (including `wait_for`) and
`_refresh` need not wait. A write racing a search may or may not be
seen.

Indexing. Nothing is kept per replica beyond the store and bleve. A
shard of an index with an ES definition indexes each document into
bleve as the evaluator sees it (`esBleveDoc`):

- each mapped field's values as the mapping converts them;
- a text field's by the evaluator's own analyzer (`analyze`, as a
  chunkable bleve tokenizer), with frequencies and the field's length
  (its norm), no locations;
- any other field's distinct values a term each (a value over 256 bytes
  as one shared term); numbers and dates also as numbers, for ranges;
- a keyword, number, date or boolean field's values, in order with
  duplicates, as one doc value of a field of its own that has no terms
  (the zapx fork's `DocValueField`); and a marker, so a document
  indexed before doc values existed is read from its source instead.

As in OpenSearch, a mapping change applies to documents indexed after
it (a multi-field added, a field mapped under `dynamic: false`): those
already indexed are not re-indexed, and `_update_by_query` re-indexes
them. A field is read from bleve only if the shard's mappings have it
as the request's do.

Searching. A search's view is a bleve snapshot, from which come:

- the field statistics (documents with the field and their total
  length: the field lengths section of the zapx fork), `docFreq` (a
  term's postings) and phrase-prefix expansion (the field dictionary),
  without a pass over the documents;
- a candidate superset (bleve document numbers) for `term`, `terms`,
  `match`, `match_phrase`, `match_phrase_prefix`, `multi_match` and
  `bool`/`constant_score` over them;
- a candidate's term frequency and field length, for BM25, from the
  postings, when bleve holds the candidate's current version: scoring
  tokenizes only phrase and prefix candidates;
- exact sets, for `match_all`, `match_none`, `term`/`terms` on a plain
  keyword field, `range` on a number or date, and `bool`/
  `constant_score` over them;
- `_shard_doc` positions, from the sorted `_id` dictionary.

Candidates' sources are read from the store and decoded through a
node-wide cache of decoded sources (least recently used out, at most
`NodeConfig.SourceCacheBytes`, 64 MB by default), each entry checked
against the document's current term and seq. The evaluator stays the
semantics: `TestES_IxViewEqualsFullScan` checks hits and scores equal a
full scan, `TestES_ExactScanEqualsDocuments` that exact sets and
aggregations from doc values equal evaluating the documents. A query
that cannot be narrowed, a DFS gather pass and a `_doc` sort with
nested objects read every source, for that search only.

Aggregations (`es_aggs_part.go`). The bucket aggregations (`terms`,
`rare_terms`, `histogram`, `date_histogram`, `auto_date_histogram`,
`range`, `date_range`, `filter`, `filters`, `missing`) and the metrics
(`avg`, `sum`, `min`, `max`, `value_count`, `stats`, `extended_stats`,
`cardinality`, `percentiles`, `percentile_ranks`,
`median_absolute_deviation`) collect, over documents, a part: a
bucket's key, count and sub-aggregations' parts; a metric's count, sum,
sum of squares and extremes, HyperLogLog++ registers, a t-digest, or
its values (HDR percentiles, MAD). A response is rendered from a part.
Parts of one aggregation merge. When every aggregation of a search is
of these kinds (pipelines aside, which run on the merged result), each
shard collects over its matches, in id order (or, from an exact set,
bleve's order), and sends its parts; the coordinator merges them shard
by shard and renders once. Buckets are exact, not cut to a shard size.
A shard that cannot collect (an aggregation's error) says so, and the
coordinator aggregates every match's document, reporting the error as
it always has. Scripted aggregations, `top_hits`, `composite`,
`global`, `significant_terms`, `nested` and the like, indexes without
mappings and `min_score` searches aggregate documents at the
coordinator.

Cost. Indexing 100 MB of text: 39.1x allocated, 4.9x peak heap, 171 MB
on disk; four searches: 0.02x peak, nothing left live
(`TestMemCorpus`). A dashboard search (`size: 0`, a filtered
`date_histogram` with `avg`, `terms`, `stats`, `cardinality`) over a
shard of 20000 documents: 17.7 ms and 7.8 MB from bleve, against
127 ms and 36.6 MB from the documents (`BenchmarkES_DashboardAggs`).
The corpus cache this replaced kept every source decoded, several
times the shard's size, for as long as the replica was open.

Point in time (shared with status-board row 17):

- At open, on the shard's primary, the PIT records per shard (node,
  S = the primary's LCP, store generation), and pins a bleve snapshot
  covering S (the seq it covers, at least S, becomes the PIT's). S is
  the LCP, not the GCP: right after a failover the new primary's GCP
  lags the last writes the old one acknowledged, and a PIT at the GCP
  would leave them out (`TestES_PitAfterFailoverSeesAckedWrite`; TLA+
  BriefSnapshot `OpenAtGCP`).
- It pins that node's op-log truncation at its GCP (ops above the GCP
  are needed to undo writes, and may be rolled back).
- A search under the PIT reads its candidates, statistics, exact sets
  and doc values from the pinned snapshot, and a candidate's source as
  of the PIT: the current document if unchanged since, else the
  before-image (`OpRec.Prev`) of the earliest op above the PIT's seq.
  Only a query that cannot be narrowed reads every document as of the
  PIT (the current docs with those ops undone).
- PITs live on the node that opened them. If that node or its replica
  goes away (restart; a full copy or a `Resync` rollback, both of which
  move the shard's generation counter), a search with the PIT gets 404
  `search_context_missing_exception`, never a different snapshot. The
  snapshot is released when the PIT closes or expires, or the node
  stops.
- `keep_alive` expiry is measured from the last use.
- `_shard_doc` = `shardIndex<<32 | ordinal`, the ordinal being the
  doc's position in the snapshot's `_id` dictionary: unique and in id
  order, not dense (it may list documents deleted since a merge).

### 20.6 Write blocks and their linearization

`index.blocks.write=true` must mean that after the call returns, no
further write succeeds. Shard split relies on this, and so do clients
that block an index before copying or migrating it. Writes are admitted by shard
primaries, so a flag in the catalog is not enough: a primary with a
stale view would keep admitting writes. Protocol:

1. CAS `IndexMeta.ES` with the block set. From now on coordinators
   refuse writes with 403 `cluster_block_exception`.
2. For every shard, CAS the shard config: `Blocked = true`, term+1.
3. Each shard's primary, on its writer goroutine, observes the blocked
   config. It stops admitting ops, then waits until GCP = LCP: every op
   it admitted has committed or failed. It then answers the
   coordinator's `blockWait` RPC.
4. The settings request returns `acknowledged` only when every shard
   has answered.

Why no write succeeds afterwards:

- A deposed primary at an older term cannot commit. Its in-sync set
  includes the current primary, which has observed the newer term and
  rejects older frames. This is the lease-free argument of §1.2.
- The current primary admits nothing after step 3.

Unblocking is the reverse: catalog first, then the configs. While a
config is blocked, a write to it fails with 403.

TLA+: `BriefReplication` gains `Block` (CAS term+1 with blocked),
`BlockConfirm` and the invariant `NoAckAfterBlock`: an op appended
after the confirm is never acked (§20.9).

### 20.7 Painless

Brief does not embed Painless. It recognises scripts and runs Go
equivalents, in three tiers (`es_script.go`, `os_aggs_script.go`,
`es_painless.go`). A script's source is first normalised: comments
stripped, whitespace collapsed.

1. **Registry.** Fingerprints of the normalised source select a Go
   equivalent.
   - OSD core's saved-object scripts (spec §5) are here:
     - `incrementCounter` (with `upsert`);
     - `deleteByNamespace`;
     - `deleteByWorkspace`.
   - The rest of the registry are the Kibana scripts from the earlier
     work. They are kept for the ES dialect:
     - update scripts (usage counters, the lock manager, reference and
       namespace removal);
     - doc-value scripts (the task manager's sorts, Fleet's agent
       status, alerting fields).
2. **Expressions**, for one-line doc-value scripts such as an OSD
   scripted field (`doc['timestamp'].value.getHour()`) and for
   `bucket_script`/`bucket_selector`. This tier is a small expression
   language with Painless's arithmetic:
   - literals, `params`, `doc['f']` values, `Math.*`, and the
     `ZonedDateTime` getters;
   - `+ - * / %`, with integer division of integers;
   - comparisons, `&&`/`||`/`!`, the ternary, and numeric casts.
3. **Interpreter**, for statement scripts:
   - **Doc-value scripts** (runtime fields, script sorts, script
     queries):
     - declarations, `if`/`else`, `for (x in e)`, `emit`, `return`;
     - `params`, `params._source`, and `doc['f']` (`.value`, `.size()`,
       and `doc.containsKey`, meaning "is mapped");
     - map and list access, casts, comparisons and boolean operators.
   - **Update scripts** (`_update`, `_update_by_query`):
     - `ctx._source` read and written;
     - `ctx.op`;
     - `=`, `+=` and `-=`;
     - the list and map mutators, with `Collections.singleton`.

     OSD core's scripts are inside this subset too, so the registry is
     only a fast path for them (tested both ways by
     `TestPainless_OSDScriptsBothTiers`).
   - A runtime error (a null dereference, a bad cast) yields no value
     for that document.

A script outside all three gets 400 `script_exception` (`brief: unsupported
painless script` in `caused_by`): the plugin that sent it degrades;
Brief never guesses. OpenSearch compiles scripts per shard, so a search
that reaches no shard (a missing index with `ignore_unavailable`, a PIT
over nothing) answers 200 without compiling them, as OpenSearch does.

### 20.8 Tests (written before the code)

Every expected answer comes from real OpenSearch 3.10.1, either from a
capture or from a golden recorded against `osgold` (spec §8.3).

1. **T0: handshake and identity** (`os_t0_test.go`, `os_cat_test.go`,
   spec §2.6). These cover:
   - `GET /` and `HEAD /`;
   - dialect selection;
   - the `_nodes` version poll;
   - `_cluster/health`;
   - the `_cat` renames and `_cat/plugins`;
   - errors: no handler, wrong method, `_`-prefixed index names, a
     missing or wrong `Content-Type`, and error type names;
   - the GET form of `_refresh` and `_flush`.
2. **T1: saved objects and migrations** (`os_meta_test.go`,
   `os_doc_test.go`, `es_api_test.go`, spec §3.6). These cover:
   - `.kibana_1`'s mappings round trip;
   - settings, `_field_caps` and data streams;
   - `_update` returning `get._source`;
   - a 16-goroutine index-creation race in which exactly one creator
     wins;
   - alias atomicity: action 3 of 3 fails and nothing changes;
   - write blocks, including `TestES_WriteBlockIsLinearizable`: a writer
     hammers an index, and no write succeeds after
     `PUT _settings {blocks.write}` returns.
3. **T2: search** (`os_search_test.go`, `os_query_test.go`,
   `os_query_analyze_test.go`, `os_geo_query_test.go`,
   `os_float_fields_test.go`, `os_pit_test.go`):
   - the query differential: 113 OSD-shaped cases
     (`test_vectors/os_query/`, generated by `gen.py`) against goldens
     from OpenSearch;
   - mapping-aware shard failures;
   - PIT on OpenSearch's routes.
4. **T2: aggregations** (`os_aggs_test.go`): 98 differential cases
   against OpenSearch goldens (`test_vectors/os_aggs/`), exact to 1e-15.
   Recording uses `OS_AGGS_RECORD_PREFIX` so it never touches another
   run's indices.
5. **Painless** (`os_painless_test.go`): OSD's scripts through the
   registry and through the interpreter alone.
6. **T3: plugins** (`os_ism_test.go`, `os_obs_test.go`):
   - ISM: policy CRUD and validation, the runner's state machine, step
     messages, retries, `change_policy` and the `query_string` filter,
     with shapes captured from the real plugin's runner;
   - observability objects.
7. **Replay** (`es_replay_test.go`): request sequences with
   OpenSearch's answers (`test_vectors/replay/os_*.json`):
   - core boot;
   - second boot;
   - migration;
   - saved objects;
   - the full image's finds.

   Brief must give the same status and scrubbed body.
8. **Real OSD** (spec §8.4): `tools/osd/capture.sh` against
   `brief serve`, run twice: core, then the full image. OSD must reach
   green, and the method/path/status multiset must match the run on
   real OpenSearch. Every difference found became a replay step or a
   test first.

**ES-dialect regression.** The Kibana-era tests still run unchanged:
- `es_*_test.go`;
- the 90-case search differential against ES 9.5.0 goldens
  (`test_vectors/search/`);
- the Kibana replays in `test_vectors/replay/`.

They pin the Elasticsearch dialect (§20.10) and the shared code under
it. `tools/kibana/drive.sh` and the ES 9.5.0 capture remain, but are no
longer run as part of the goal.

### 20.9 Phases 5 and 6 items that ride on this

- **Shard split** (row 15): §22. The first plan here seeded only the
  child on the parent primary's node and let the other members recover
  by copy; the built version writes the copy through each child's normal
  replicated write path instead.
- **PIT and `search_after`** (row 17): §20.5.
- **Global-BM25 pre-search (DFS)** (row 17): `search_type=
  dfs_query_then_fetch`. A first round gathers per-shard term
  statistics for the query's terms; the scoring round uses the summed
  statistics.
- **Snapshots** (row 16): §21.

### 20.10 Two dialects from one router

OpenSearch and Elasticsearch both descend from Elasticsearch 7.10.2, and
most of their REST surface is shared. Brief serves both from one router.
OpenSearch is the target; the ES dialect is the Kibana-era remainder
(§20, History).
- **Dialect choice.** `osDialect` picks per request. A request gets the
  ES dialect only if it carries an Elasticsearch vendor media type or
  `X-Elastic-Product-Origin`, as the ES clients always do. Everything
  else, OSD included, gets the OpenSearch dialect.
  `esReq.os` carries the choice to the handlers.
- **Differences** are confined to the places where the products diverge:
  identity (`GET /`, `_nodes`: OpenSearch 3.11.0), headers
  (`X-OpenSearch-Version`, never `X-Elastic-Product`), error shapes, PIT
  routes, `runtime_mappings` (ES) versus `derived` (OpenSearch), and
  `_field_caps`.
- **Extension points.** New endpoint families register through
  `esRouteHooks`, and new node RPCs through `nodeRPCHooks`. Their files
  then need no edits to the shared router or the dispatch switch.
- **Plugin APIs.** OpenSearch plugin APIs (`/_plugins/...`) are
  implemented per plugin, by value. ISM and observability are done
  (§20.1).
- **Mapping-aware checks.** A query is compiled once, without the
  mapping; `os_query_check.go` fails the shards of indices whose mapping
  cannot run it, as OpenSearch does (`geo_bounding_box` on an unmapped
  or non-geo field), with all-failed and partial-failure shapes.
- **Verified.** OSD 3.10.1, core and the full image with 16 plugins,
  boots green on Brief with the same calls and statuses as on
  OpenSearch; every T0-T3 row of OPENSEARCH_DASH_SPEC §9 is served and
  pinned by tests and goldens recorded from OpenSearch 3.10.1
  (aggregations: 98 differential cases, exact to 1e-15).
- **Known differences, by design or by necessity:**
  - error texts that carry a JVM object hash (a non-geo field in
    `geo_bounding_box`, ISM `replica_count` without a count): Brief's
    text has the same shape with a stable hash;
  - `moving_avg` with `minimize`: OpenSearch anneals with
    `Math.random`, so no two runs agree, there or here;
  - Brief reports a store size of 0 (`_cat/indices`, `_stats`), so ISM
    `min_size` conditions are met only at 0;
  - ISM's transient `starting` step state is never visible (Brief
    writes each step in one go);
  - sibling pipelines run in name order, not declaration order (only
    visible when one sibling reads another);
  - `cumulative_cardinality` is refused only when evaluated: under a
    parent with no buckets it gives 200, not OpenSearch's parse error.

---

## 21. Sub-system 16: snapshots and restore (`snapshot*.go`)

Status-board row 16. Files: `snapshot.go` (repository, shard
capture, chunk store, run/finalize, restore), `snapshot_http.go` (REST
routes in OpenSearch's shapes, registered through `esRouteHooks`),
`snapshot_wire.go` (+ `_gen`), `snapshot_test.go`, `tla/BriefSnapshot.tla`.

### 21.1 Evidence first

The reference server (OpenSearch 3.10.1 at :9278) has no `path.repo`, so an
`fs` repository is refused there. What it pins, and Brief copies:

| Request | Answer |
|---|---|
| `PUT /_snapshot/r` without `type` | 400 `action_request_validation_exception` `Validation Failed: 1: type is missing;` |
| `PUT /_snapshot/r` `type: zzz` | 500 `repository_exception` `[r] repository type [zzz] does not exist` |
| `PUT /_snapshot/r` `fs`, no location | 500 `repository_exception` `[r] failed to create repository`, `caused_by` and `root_cause` `[r] missing location` |
| `GET/DELETE /_snapshot/nope[...]`, `_cat/snapshots/nope`, `_verify` | 404 `repository_missing_exception` `[nope] missing` |
| `GET /_snapshot/_status` with nothing running | `{"snapshots":[]}` |

From the OpenSearch source (`SnapshotInfo.toXContent`, `RestoreInfo`,
`SnapshotStatus`, `RestSnapshotAction`, `SnapshotsService`,
`RestoreService`):
- create/restore with `wait_for_completion=true` answer
  `{"snapshot": SnapshotInfo | RestoreInfo}`; otherwise `{"accepted": true}`;
- a snapshot is `SUCCESS` when no shard failed, `PARTIAL` when some did
  (whatever `partial` said), `FAILED` only with a whole-snapshot reason;
  `partial: false` refuses at start when a primary is missing
  (`Indices don't have primary shards [x]`);
- restore over an open index: `snapshot_restore_exception`
  `[repo:snap/uuid] cannot restore index [x] because an open index with same
  name already exists in the cluster. Either close or delete the existing
  index or restore the index under a different name by providing a rename
  pattern and replacement name`. OpenSearch answers **500** (the exception
  sets no status). Brief answers 500 in the OpenSearch dialect and 400 in the
  Elasticsearch dialect;
- restore of a partly failed index without `partial: true`:
  `index [x] wasn't fully snapshotted - cannot restore`; of a `FAILED`
  snapshot: `unsupported snapshot state [FAILED]`;
- a second operation while one runs: 409
  `concurrent_snapshot_execution_exception` `Cannot start another operation,
  already running [1] operations and the current limit for concurrent
  snapshot operations is set to [1]`;
- a duplicate name: 400 `invalid_snapshot_name_exception`
  `[repo:snap] Invalid snapshot name [snap], snapshot with the same name
  already exists`; missing: 404 `snapshot_missing_exception`
  `[repo:snap] is missing`.

### 21.2 Repository

A repository is a control-plane record `TableES` `snapshot_repo/<name>` =
`{"type":"fs","settings":{...}}` (linearizable like all ES metadata, §20.3).
Only `fs` exists. `settings.location` must be an absolute path (Brief has
no `path.repo`; a relative one is refused with ES's path.repo message). As
in ES, an `fs` location must be the *same shared filesystem* on every node
that serves snapshot requests: the coordinating node reads and writes it.
`PUT` verifies (unless `?verify=false`): it creates the directory and
writes and removes a probe file; failure is 500
`repository_verification_exception`. `_verify` does the same and lists the
live nodes.

Layout of a location:

```
index.json                 {"generation":N,"snapshots":[{name,uuid,state}]}
snap-<uuid>.json           the snapshot's metadata (below)
blobs/<h[:2]>/<h>          content-addressed chunks, h = sha256 of the bytes
```

`index.json` is written to a temporary file and renamed (atomic). Only
the holder of the operation lock (§21.6) writes the repository.

### 21.3 What a shard snapshot is

A shard snapshot is the shard's documents **as of one sequence number S**,
captured with the point-in-time machinery of `es_scan.go`, not with
files. A file image (`SnapshotDocs`, §15) needs an on-disk shard and holds
yogadb in snapshot mode for the whole upload, and the in-process
clusters are in memory; the logical capture works for both and costs one
op-log pin.

On the shard's **primary** (RPC `snapshot_shard`, a `nodeRPCHooks` method):

1. `open`: `PinOps(session, GCP)` (keeps every op above the GCP), then
   `S = LCP`. The session remembers the shard's UUID, store generation
   and the primary's term. It expires 60 s after its last use (a dead
   coordinator cannot hold the log forever).
2. `page(after)`: read a page of *current* docs with `DocPage`, **then**
   read the ops `(S, LCP]`. The page covers the id range
   `(after, last]` (`(after, ∞)` for the last page). In that range the
   state at S is: every current doc no op above S touched, plus, for each
   touched id, the before-image (`Prev`) of its *earliest* op above S
   (absent if nil). After the reads the replica must still be primary,
   with the same UUID and generation; otherwise, or with a truncated
   log, the shard fails.
3. `close`: unpin.

Why S is the primary's **LCP**, not its GCP: after a failover the new
primary's GCP can lag ops the old primary already acked (it learns the
GCP from the old primary's frames). Every acked op is in the new
primary's log, so `S = LCP` contains every op acked before `open`
(TLA+ `OpenAtGCP` is the counterexample for S = GCP). The ops in
`(GCP, S]` are not yet committed; a snapshot may contain an op that is
later rolled back, as an ES snapshot of a Lucene commit can. While the
session runs they can only be rolled back by a `Resync` (this replica
deposed and resynced by a newer primary), which moves the generation
that the check after each page compares.

Why the page is consistent: a doc's current state visible in the page
was written by an op that is in the log before the page was read, so the
ops read *after* the page include every op above S that the page
reflects; undoing them by the earliest before-image gives the state at
S. Reading the ops *before* the page is wrong: a write between the two
reads leaks into the snapshot (TLA+ `OpsBeforePage`; a test hook,
`snapBetweenReads`, writes in exactly that window, and the mutant that
swaps the reads fails `TestSnapshot_ShardPageAsOf`). A `Resync` rollback
bumps the store generation (`TestShard_ResyncMovesGeneration`), so the
generation check catches one (TLA+ `NoGenCheck`). The session does not
compare terms: a term bump with the same primary (a backup leaving the
in-sync set) rolls nothing back, and the shard snapshot succeeds
(`TestSnapshot_BackupLossMidSnapshotStillSucceeds`). A replica that is
no longer primary loses the session.

Different shards have different S (as in ES, a snapshot is per-shard
consistent, not a cross-shard cut). The shard's S is in the manifest.

### 21.4 Chunks: content-addressed, incremental

The coordinator streams the pages, in id order, into chunks. A chunk ends
after a doc whose `fnv64a(id) % 64 == 0`, or at 4 MiB: content-defined
boundaries, so an unchanged run of ids produces the same bytes in the next
snapshot. A chunk is gzip'd JSON lines of `{id, seq, term, version,
source}`; its name is the sha256 of those bytes; it is written only if
absent (write temp + rename). A second snapshot of an unchanged index
writes no blobs; `_status` reports `incremental` vs `total` file counts.
(The per-doc `seq` makes a chunk change when a doc in it is rewritten
with the same source; that is the intended granularity.)

### 21.5 Snapshot metadata (`snap-<uuid>.json`)

`name, uuid, state, reason, start/end ms, include_global_state, partial,
indices[], failures[], shards{total,failed,successful}` and, per index:
`{name, uuid, shards, mapping (bleve), es (esIndexDef JSON: mappings,
settings), aliases {alias: props}, shard[]: {shard, seq, docs, bytes,
blobs[], node, failure}}`.

Global state: with `include_global_state` (create's default) the
snapshot stores, under `global`, the persistent cluster settings and
each global control-plane kind: legacy templates (`template/`),
composable and component templates, ingest pipelines, search pipelines
and ILM policies (ES only). They are read when the snapshot is
finalized, as OpenSearch writes the global Metadata of the cluster state
it finalizes in.

### 21.6 Running one snapshot

One snapshot operation at a time in the cluster (OpenSearch's limit set to
1): a control-plane record `TableES` `snapshot/running` taken by CAS:
`{op: snapshot|delete, repo, snapshot, uuid, node, start, shards{k: state}}`.

- A request finding the record held by a **live** node (membership), or by
  this process while its goroutine runs, gets 409.
- A record whose node is dead is stale: the taker first finalizes it as
  `FAILED` (reason `node [x] left while the snapshot was running`) in its
  repository — unless `index.json` already lists it — then takes over.
- Start: resolve `indices` (default all, hidden included;
  `ignore_unavailable`), name checks, duplicate check, and with
  `partial: false` every shard must have a primary.
- Shards run in parallel (4 at a time). A shard whose primary dies, whose
  session is lost, or whose generation changes is **failed**, not retried:
  `failures[]` gets `{index, index_uuid, shard_id, reason, node_id,
  status: INTERNAL_SERVER_ERROR}`, and the snapshot ends `PARTIAL`.
- Finalize: write `snap-<uuid>.json`, then `index.json`, then delete the
  running record. A crash between steps leaves an orphan file (ignored,
  swept by the next delete) or a stale record (taken over as above).
- `wait_for_completion=false` runs it in the background on the
  coordinating node and answers `{"accepted":true}`.
- Delete takes the same lock, removes the snapshot from `index.json`,
  removes `snap-<uuid>.json`, then sweeps every blob no remaining snapshot
  names (safe: no snapshot can be writing blobs meanwhile). Deleting a
  snapshot while one runs is 409 (ES would abort the running one).

### 21.7 Restore

`POST /_snapshot/r/s/_restore {indices, ignore_unavailable, partial,
rename_pattern, rename_replacement, include_aliases (true),
index_settings, ignore_index_settings}`:

1. Validate everything before changing anything: the snapshot exists and
   is `SUCCESS` or `PARTIAL`; selected indices exist in it; each target
   name (Go regexp `ReplaceAllString`, `$1` as in Java) is valid; an
   index with a failed shard needs `partial: true`; a target that exists
   and is **open** is refused (§21.1). Brief has no closed indices yet, so
   "closed" is a hook (`snapshotIndexClosed`, false for now); a closed or
   absent target is (re)created.
2. Per target: delete a closed one, create it with the snapshot's
   mapping and settings (overridden by `index_settings`, minus
   `ignore_index_settings`, write blocks held back), then load every doc
   of every successful shard through the normal bulk path, then apply any
   held-back block settings and the aliases.

With `include_global_state: true` (restore's default is false), before
any index is created, the persistent settings are replaced (transient
ones stay), legacy templates are put by name and every other kind is
replaced whole (names the snapshot lacks are deleted), as OpenSearch's
`RestoreService` does with Metadata customs. A kind a snapshot lacks,
and the whole global state of a snapshot written before global capture,
is left alone. It is a series of single-key CAS writes, not one atomic
step; re-running the restore repairs a crash partway. In the TLA+ model
the global section is a control-plane value read once at finalize,
outside the shard-level protocol, so it needs no new variables
(`TestOS_SnapshotGlobalState`, 63 steps recorded from OpenSearch 3.10.1).

Restore makes a **fresh** index; it never merges into existing docs.
That is the "no resurrection" property: a doc deleted before S is absent
from the snapshot, and nothing of the old target survives (TLA+
`RestoreExact`; the bug config merges and fails).

Divergences from ES: restored docs get new seq numbers and `_version` 1
(they are written through the bulk path, not as files); the index is
writable during the load.

### 21.8 Model (`tla/BriefSnapshot.tla`)

One shard: a store of keys, an op log with before-images (the full
history is a ghost; `low` is the truncation floor the reader sees), the
committed GCP and the primary's own view of it (`kgcp`, which lags after
a failover), writes and commits interleaved with the snapshot's open /
page / ops-read steps (one key per page), op-log truncation (respecting
the pin unless the bug config drops it), a rollback of the uncommitted
suffix (a term change: the generation moves, the new primary's GCP view
may lag), and restore into a target that has leftover docs. Invariants:

- `SnapshotIsStateAtS`: a finished snapshot equals the docs at S (a
  ghost taken at open).
- `AckedInSnapshot`: every op acked before `open` is ≤ S.
- `RestoreExact`: after restore, the target equals the snapshot (no
  resurrected doc, no leftover).

| Config | Constants | Result |
|---|---|---|
| `TRUE` | NK=2 keys, NV=2 values, MaxOps=4, 1 rollback | no error: 48,387,454 distinct states (150.6 M generated), depth 24, 1 min 53 s on 8 workers |
| `Reach` | NK=2, MaxOps=3; invariant `NeverDone` | violated, as it must be: a snapshot can finish |
| `OpsBeforePage` | read the ops before the page | `SnapshotIsStateAtS` violated (depth 10) |
| `NoPin` | truncation passes the pin; the reader reads what is left | `SnapshotIsStateAtS` violated (depth 12) |
| `NoGenCheck` | no generation/term check | `SnapshotIsStateAtS` violated (depth 10) |
| `MergeRestore` | restore writes over the target's docs | `RestoreExact` violated (depth 9) |
| `OpenAtGCP` | S = the primary's own GCP | `AckedInSnapshot` violated (depth 7) |

### 21.9 Tests (`snapshot_test.go`, written before the code)

| Test | Checks |
|---|---|
| `TestSnapshot_RepositoryCRUDAndErrors` | PUT/GET/DELETE/_verify; the 21.1 shapes (type missing, unknown type, missing location, repository missing) |
| `TestSnapshot_RestoreUnderNewName` | snapshot, `_cat/snapshots`, GET, `_status`; restore with rename; every doc equal; mapping and alias restored |
| `TestSnapshot_ConcurrentWritesConsistentAtPoint` | writes (index, update, delete) injected between pages and a background writer; per shard the restored docs equal the model of acked ops with seq ≤ S |
| `TestSnapshot_NodeKilledMidSnapshot` | the primary of one shard is killed between pages: `PARTIAL`, a failure for that shard; restore refused without `partial`, works with it; a new snapshot after failover is `SUCCESS` and complete |
| `TestSnapshot_RestoreOverOpenIndexRefused` | 400 (ES dialect) / 500 (OpenSearch dialect) `snapshot_restore_exception`, exact reason; nothing changed |
| `TestSnapshot_DeleteAndGC` | delete; 404 after; blobs only the remaining snapshot needs survive; that snapshot still restores; the second snapshot of unchanged data wrote no blobs (incremental) |
| `TestSnapshot_MultiIndexMultiShard` | two indices, 4 and 2 shards, a pattern selection; restore all with rename; counts and docs per index |
| `TestSnapshot_OneAtATime` | a held running record by a live node -> 409; by a dead node -> taken over, the stale one listed `FAILED` |
| `TestSnapshot_ShardPageAsOf` | unit: the shard page RPC, with writes between pages and inside a page between its two reads (`snapBetweenReads`), equals the state at S; a closed session is lost. Mutants checked: no correction fails it and `ConcurrentWrites`; ops read before the page fails it |

## 22. Sub-system 15: shard split (`split*.go`)

Code: `split.go`, `split_wire.go`; tests: `split_test.go`; model:
`tla/BriefSplit.tla`. This refines the plan first sketched in §20.9.

### 22.1 Semantics (ES/OpenSearch, pinned against OpenSearch 3.10.1)

| request | answer |
|---|---|
| source not `index.blocks.write: true` | **500** `illegal_state_exception`: `index S must block write operations to resize index. use "index.blocks.write=true"` (OpenSearch answers 500, not 400) |
| no `index.number_of_shards` in the body | 400 `action_request_validation_exception`: `Validation Failed: 1: index.number_of_shards is required for split operations;` |
| target shards t < source shards n | 400 `illegal_argument_exception`: `the number of source shards [n] must be less that the number of target shards [t]` (sic) |
| t not a multiple of n | 400 `illegal_argument_exception`: `the number of source shards [n] must be a factor of [t]` |
| t = f·n with f not a power of two (or t > MaxShards) | **500** `illegal_state_exception`: `the number of routing shards [R] must be a multiple of the target shards [t]` (OpenSearch's error for the same case; R = n doubled up to MaxShards) |
| a body key other than `settings`, `aliases` | 400 `x_content_parse_exception`: `[resize_request] unknown field [k]` (OpenSearch also gives a position) |
| target exists (index, alias or data stream) | 400 `resource_already_exists_exception` / `invalid_index_name_exception` |
| source missing, or an alias | 404 `index_not_found_exception` (OpenSearch 3.10.1 answers a 500 null-pointer exception) |
| success | 200 `{"acknowledged":true,"shards_acknowledged":true,"index":T}`, after the documents are copied |

- f = 1 (same shard count) is allowed, as in OpenSearch: a copy.
- The target gets the source's mappings and settings, **the write block
  included** (as ES: the ES docs' examples clear it with
  `"index.blocks.write": null`), overlaid by the body's settings (null
  removes a setting), plus `index.resize.source.name` / `.uuid`. Brief
  accepts `number_of_shards` without the `index.` prefix as well.
- Body aliases are added when the split finishes.
- `wait_for_active_shards` is accepted; the answer always waits for the
  copy (every child has a primary and all the documents).

Differences from ES, by design:
- Each document's `_version` restarts at 1 and `_seq_no` follows the
  child's own op log (ES hard-links segments and keeps both).
- Brief routes by `_id` only (`?routing=` is accepted and ignored by the
  whole ES layer), so a routed doc lands on `ShardOf(_id, t)`. If custom
  routing is added, the seeder must carry the routing key with each doc.

### 22.2 Placement

Routing's top-bits rule (`ShardOf`) sends parent s's keys only to children
s·f … s·f+f−1. Child t is placed on the copyset of parent t/f, with the
parent's current primary as its primary when that node is still a live
member. The seeder then reads and writes on the same node, and the
children's backups are the parent's.

The planner places new indexes by load, so the split places the target
itself, in a catalog state the planner ignores:

| step | record | write |
|---|---|---|
| 1 | `brief-split/T` | `SplitRec{source, source UUID, n, T, target UUID, t, final ES def, aliases}`, create (or take over a stale one) |
| 2 | `brief-catalog/T` | `IndexMeta{State: splitting, UUID: u, ES: final def + blocks.write=true}`, create-if-absent; an existing record of u is kept |
| 3 | `brief-shardmap/T` | child t → source map's copyset of t/f; written only into an empty slot (a dead incarnation's map is waited out: the planner prunes it) |
| 4 | `brief-copysets/cs` | per child: `NewShardCfg(members, parent primary, live, u)`: term 1, in sync = live members (an empty shard needs no catch-up) |
| 5 | `brief-catalog/T` | splitting → ready; bump `brief-ctl/version` |

`IndexSplitting` ("splitting") is the only new state. The planner
neither assigns it (it assigns `creating` only) nor prunes its map
(same UUID as the catalog) or configs (not `ready`). The catalog record
is written before the map, as BriefPlacement requires. A DELETE of a
splitting index works as for any index.

### 22.3 Steps

1. Validate (§22.1). Store the SplitRec (step 1 above).
2. `SetWriteBlock(source, true)`: idempotent; returns once every source
   shard's config is blocked and its primary confirmed (§20.6). This
   covers a block whose own `_settings` call did not finish.
3. Place the target (§22.2). The target is write-blocked **in the catalog**
   from its first record: every ES coordinator refuses client writes with
   403. Its shard configs are not blocked, so the seeder's writes, sent
   by the node's internal `bulk` step directly, are admitted.
4. Seed: for each source shard, the coordinator calls `splitseed` on the
   shard's primary (from its view; after a failure it reloads and calls
   the new primary). The seeder (§22.4) copies every document into the
   target with `create`. When every shard is done, the SplitRec is
   marked `Seeded`.
5. Finish: CAS the target's ES definition to the final one (unblocking it
   unless the block was copied; a copied block is then also set on the
   shard configs with `SetWriteBlock`, so it is linearizable), add the
   aliases, delete the SplitRec.

### 22.4 The seeder (`splitseed`, on the source shard's primary)

It reads its store only when:

1. it is the primary, its config is blocked, and the block's barrier has
   passed (`WaitBlocked`: every write it admitted has committed or
   failed);
2. **GCP = LCP** (it calls `advanceGCP`, pokes the pumps, waits up to
   2 s, else answers "unavailable" and the coordinator retries): every op
   it holds is on every in-sync member at its term.

Then it pages through its documents (`DocPage`, 1 MiB pages) and, per
page, `Bulk`s `create`s into the target. A 409 `document_already_exists`
is success: it was copied by an earlier attempt. At the end the LCP and
the shard generation must be unchanged (nothing was applied while it
read), else the split fails (§22.5).

The children replicate the seed through their ordinary write path (ack =
every child in-sync replica has it), so they need no special recovery:
a child backup that is down is dropped and later recovers by the
ordinary copy and join (sub-system 13). (§20.9 first planned to seed
only the parent primary's local child, in sync = {that node}, and to let
the others recover by copy. Going through the write path keeps the
locality, since the child primary is on the same node, and adds no new
replication rule.)

### 22.5 Failure cases

| failure | effect |
|---|---|
| a source primary dies while seeding | the coordinator's call fails (unreachable/closed); the controller fails over to an in-sync member (still blocked); the retry seeds there. Docs already copied answer 409; the rest are copied. Test `TestSplit_DuringNodeFailure`. |
| a source backup dies | GCP = LCP waits until the controller drops it from the in-sync set (term+1); the seeder retries meanwhile. |
| a child node dies | `Bulk` retries after the controller fails the child over or drops the backup. |
| the coordinator dies, or the client goes away | the target stays write-blocked (catalog) with the SplitRec. The same `_split` request resumes: all steps are create-or-confirm, the copy is create-if-absent. A split already `Seeded` only finishes (it does not copy again: once the target is unblocked, a client may have deleted a doc that a second copy would bring back). Test `TestSplit_ResumeAfterAbandonedRequest`. A DELETE of the target also clears it (the stale SplitRec is taken over by the next split into that name; if the catalog record is gone, the resumed split uses a new target UUID, since UUIDs are never reused). |
| the source is unblocked during the split | the coordinator sees the unblocked config (or the seeder sees its LCP move) and fails the split: the target is deleted, the answer is the not-blocked 500. |
| the source is deleted | the coordinator sees another (or no) incarnation and fails the split the same way. |
| the target name is taken meanwhile | create-if-absent of the catalog fails: 400 already exists. |

### 22.6 Consistency argument

Claim: when `_split` answers 200, the target holds exactly the source's
documents as of the confirmed block, and keeps them.

- After step 2 every source shard is blocked: no primary of any later
  term admits a write (the block is in every later config; §20.6,
  `NoAckAfterBlock`).
- A seeder reads only at GCP = LCP. Every op in its store is then on
  every member of its in-sync set; later in-sync sets are subsets of it
  plus members that caught up with it, so every later primary holds the
  same ops (`NoAckedLoss` / `PrimaryComplete` of BriefReplication).
  Nothing is admitted afterwards, so the store it reads is the shard's
  final state: every acknowledged write, and nothing that a later
  failover could roll back.
- Without the GCP = LCP check this fails (TLC, `BriefSplit_FALSE.cfg`,
  depth 8): primary n1 admits op 1 (not acked), the block is set and n1
  sees it, the controller fails over to n2, which lacks op 1 and confirms
  the block; n1, deposed but still believing it is primary, seeds op 1.
  The children hold a write the source lost. The same happens without
  a stale primary: a new primary that seeds an op its backups lack and
  then dies.
- Each doc goes to child `ShardOf(id, t)`, which is in s·f … s·f+f−1
  (checked per doc). Writes are `create`: retries are idempotent, and no
  client writes the target meanwhile (catalog block from its first
  record; a coordinator that sees the target at all sees the block).
- The target is unblocked only after every source shard's seeder
  returned: every later client write follows the copy.

### 22.7 TLA+ (`tla/BriefSplit.tla`)

`INSTANCE BriefReplication` (unchanged; write block on) plus `child`
(the ids written into the children) and `Seed(p)`: on a node that
believes it is primary with a blocked view after the block is confirmed,
`child := child ∪ Ids(log[p])` (create-if-absent: union; any number of
times, on any node). `SeedGuard = "committed"` adds `gcpOf[p] = Len(log[p])`.
Invariants: `ChildHasAcked` (seeded ⇒ acked ⊆ child), `ChildNoPhantom`
(child ⊆ Ids(log[rec.primary])), plus the parent's `NoAckedLoss`,
`NoAckAfterBlock`, `TypeOK`.

| config | result |
|---|---|
| `BriefSplit_FALSE.cfg` (`SeedGuard = "blocked"`; 3 nodes, 2 ops, terms ≤ 3, ≤ 4 msgs, lease fencing off) | `ChildNoPhantom` violated, depth 8 (trace in §22.6), 1 s |
| `BriefSplit_TRUE.cfg` (`SeedGuard = "committed"`, same constants) | **No error.** 41,188,206 distinct states (217,088,450 generated), depth 24, complete, 11 min 16 s on 8 workers. At ≤ 5 msgs the run did not finish (> 29 M distinct states at depth 17; the disk filled). |

### 22.8 Tests (`split_test.go`), written before the code

- `TestSplit_RefusedWithoutBlockAndBadRequests`: the §22.1 error table; no
  target is created.
- `TestSplit_TwoToFour`: 120 docs (every third written with `?routing=`),
  several seed pages per shard; a client write during the copy gets 403;
  then: every doc by GET (with and without routing), `_count`, per-tag
  counts equal to the source's, every child holds exactly the docs that
  route to it, child t on parent t/2's copyset; settings, provenance and
  aliases; the source still blocked. Then writes to the target: index,
  update, delete, a write through the write alias, a `_create` conflict,
  and the same checks.
- `TestSplit_OneToEight`: the copied write block stays on the target
  (403) until cleared.
- `TestSplit_DuringNodeFailure`: the seeding primary of a source shard is
  killed after its second page; the shard is seeded again by the new
  primary; the target is exact.
- `TestSplit_ResumeAfterAbandonedRequest`: the client cancels mid-copy;
  the target stays blocked; the same request resumes and finishes.
- `TestSplit_TargetShardsAndDef`: the pure validation and settings rules.
