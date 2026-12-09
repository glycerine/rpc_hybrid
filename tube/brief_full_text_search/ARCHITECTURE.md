# Brief: distributed full text search on Tube, Bleve and YogaDB

Status: phases 1-4 built and tested (2026-12-06); since then shard
split, snapshots, PIT, DFS and the OpenSearch-compatible API
(`OPENSEARCH_DASH_SPEC.md`) are built. Progress markers live in
DETAILED_DESIGN.md's status board.

Brief is a distributed, fault-tolerant full text search engine in the
spirit of Elasticsearch and Quickwit. It is assembled from parts that
already exist:

| Part | Role in Brief |
|---|---|
| `rpc_hybrid` | Authenticated transport. All data-plane traffic uses Circuits/Fragments and the streaming (Bistream/Upload/Download) APIs between peers. |
| `tube` | Raft. Holds membership (via `czar.go` / `RMember` / `ReliableMembershipList`) and a small amount of control-plane state. Nothing else. |
| `tube/storesync` + `jsync` | Bulk copying of whole shard directories (pre-copy, directory sync, delta transfer of only the chunks that differ). |
| `yogadb` | Per-shard document store and the source of truth: `_source` documents, per-doc versions, and the shard's operation log. |
| `bleve` (scorch) | Per-shard inverted index. A derived, rebuildable artifact of the yogadb store. |

The single most important rule:

> **Raft carries membership and small control-plane records only. Documents,
> operation logs, index segments and query traffic never touch Tube.**
> Every byte proportional to the corpus or to the ingest rate moves on the
> data plane, peer to peer, within a copyset.

The second most important rule:

> **Replicas of a shard are placed only on the members of one copyset.**
> The cluster has about N/R copysets, not the ~C(N,R) that random placement
> produces, so a simultaneous failure of R random nodes almost never destroys
> all replicas of anything.

---

## 1. Goals and non-goals

Goals

- Elasticsearch-like document model: indexes, JSON documents with ids,
  mappings, index/update/delete by id, `_bulk`, real-time get by id,
  near-real-time search with BM25 scoring, sorting, pagination
  (`search_after`), facets/aggregations to the extent bleve supports them.
- No acknowledged write is lost unless all R members of one copyset lose
  their disks at the same time.
- Probability of data loss under correlated failure (power loss, rack loss,
  1% of nodes failing together) is minimized by copyset placement.
- Horizontal scaling of storage, ingest and query by adding nodes; no
  global bottleneck on the write or read path.
- Deterministic simulation testing with `synctest` and the simnet, as for
  hermes and zeusdb. DONE: `dst_test.go` (`TestDST_PerDocLinearizable`)
  runs three in-memory nodes in a synctest bubble under `-tags synctest`
  (on the real clock otherwise). Clients do get/index/create/update/
  delete/CAS on shared keys while a nemesis crashes and restarts nodes,
  fails over primaries, makes zombies, cuts links and drops calls;
  porcupine checks per-document linearizability (invariant 7) and
  ES searches after a write are checked for read-your-writes. It found three
  bugs (DETAILED_DESIGN §16). The on-disk chaos drive (§13.8) still
  covers file copies.
- An OpenSearch wire-compatible HTTP API, to the extent that
  OpenSearch-Dashboards needs it: `OPENSEARCH_DASH_SPEC.md` (was a
  non-goal in the first version). DONE (DETAILED_DESIGN §20).

Non-goals (first version)

- Multi-document transactions. The unit of atomicity is one document in
  one shard.
- Cross-cluster replication, multi-region active-active.
- Storing indexes on object storage like Quickwit does. We borrow Quickwit's
  ideas (immutable segments, stateless query roots, rendezvous hashing for
  cache affinity, a control plane that schedules rather than carries data)
  but keep data on local disks, replicated by copyset, because Brief is
  update-heavy and document-store-backed rather than append-only logs.

---

## 2. Vocabulary

| Term | Meaning |
|---|---|
| node | One `brief` process with its own disk. Identified by its tube peer id / name. |
| failure domain | A label (rack, PDU, zone) in the node's config. Copysets never put two members in the same domain. |
| index | A named collection of documents with one mapping. |
| shard | A hash range of one index. The unit of placement, replication and recovery. Holds one yogadb store and one bleve index. |
| replica | One copy of a shard on one node. Exactly one replica of each shard is the **primary**; the rest are **backups**. |
| copyset | An ordered set of R nodes in distinct failure domains. Every replica of a shard lives on the members of exactly one copyset. |
| spare | A live member that belongs to no copyset. Spares are the replacements for failed copyset members. |
| controller | The one node (elected by a Tube lease) that writes placement decisions to Tube. |
| coordinator | Whatever node receives a client request. Any node can coordinate. |
| term | A per-shard counter kept inside the copyset record in Tube, bumped whenever that shard's primary or in-sync set changes. Fences stale primaries. (As built: per shard, not per copyset; see §6.4 and DETAILED_DESIGN §1.2. A copyset-wide term would make every shard of the copyset resync on any one shard's change.) |
| seqno | Per-shard, primary-assigned, dense sequence number of a write operation. |
| GCP | Global checkpoint: the highest seqno known to be durable on every in-sync replica of the shard. |

R (replication factor) defaults to 3.

---

## 3. Process layout

Every node runs the same binary, `brief`, with these services registered
on one `rpc_hybrid` server:

```
                         clients (HTTP/JSON, or Go client over rpc_hybrid)
                                         |
                    +--------------------v---------------------+
                    |  brief node                              |
                    |                                          |
                    |  coordinator   (ingest router, query     |
                    |                 root, fetch phase)       |
                    |  shard host    (primary/backup replicas: |
                    |                 yogadb + bleve per shard)|
                    |  controller    (only active on the lease |
                    |                 holder)                  |
                    |  RMember       (tube membership client)  |
                    |  [tube replica](only on 3 or 5 nodes)    |
                    +------------------------------------------+
```

The Tube Raft group itself runs on a small fixed set of 3 or 5 nodes
(they may also be regular brief nodes, or small dedicated ones). All other
nodes are Tube *clients*: they hold an `RMember` that heartbeats the czar
and receives membership upcalls, exactly as hermes and zeusdb do. Tube's
size does not grow with the cluster.

---

## 4. What goes through Tube, and what does not

### 4.1 Through Tube (control plane)

Tube tables, all in tablespace `brief`:

| Table / key | Contents | Size | Write rate |
|---|---|---|---|
| membership (czar) | `ReliableMembershipList`: live nodes, their URLs, failure domains (in `PeerDetail`), member leases, `RMVersionTuple` / `TenureEpoch`. Maintained by `czar.go`, unchanged. | ~200 B/node | lease renewals ride the czar; list changes only on join/leave/expiry |
| `brief-catalog/<index>` | Index settings: mapping JSON (bleve `IndexMapping`), shard count (power of 2), R, refresh interval, durability mode, creation/delete state. | ≤64 KiB per index (enforced) | per DDL operation |
| `brief-copysets/<csid>` | Copyset record (§6): members in order, state, `term`, per-shard primary and in-sync set, recovery targets. | ~100 B + ~40 B per shard | on failure, recovery completion, rebalance |
| `brief-shardmap/<index>` | shard number → csid. | ~8 B per shard | on index create, shard split, shard move |
| `brief-ctl/leader` | Controller lease (CAS with `leaseDur`, like the czar key). | tiny | lease renewal every few seconds |
| `brief-ctl/version` | Monotone placement version, bumped with every placement change so caches can detect staleness with one small read. | 8 B | with every placement change |

Budget: for 100 indexes × 64 shards × R=3 the whole placement state is
well under 1 MiB, and changes at the rate of failures and administrative
actions, i.e. minutes to hours apart. Tube snapshots stay small and
`InstallSnapshot` stays cheap.

Everything written to Tube uses `CAS` with `oldVersionCAS`, so concurrent
writers (controller vs. a primary shrinking its in-sync set) serialize
without locks and every record carries its own version.

As built:
- Creating a record (an index's catalog entry, a new copyset, the first
  controller lease) must fail if it already exists. A read-then-write
  would let two concurrent creates both succeed. Tube therefore gained
  `CASKeyMustNotExist` (`OldVersionCAS == -1`), an atomic
  create-if-absent done inside the state machine.
- Every Tube record, and every data-plane frame, is greenpack-encoded
  (`records.go`, `wire.go`; `//go:generate greenpack`): compact and
  versioned by field id (`zid`), so fields can be added without breaking
  older readers. JSON appears only at the HTTP API.

### 4.2 Never through Tube (data plane)

- documents, `_bulk` bodies, update scripts, deletes
- the per-shard operation log and its replication stream
- bleve segments, yogadb files, shard recovery copies (storesync/jsync)
- queries, partial results, fetched documents
- per-shard checkpoints (local and global), refresh notifications, stats

Explicitly forbidden even though they look small: per-write metadata, per
refresh seqnos, per-query anything, per-shard doc counts updated on every
write. Anything whose rate scales with traffic stays off Raft. Stats are
gossiped/aggregated by the coordinators on demand.

---

## 5. Data model on a node

Each shard replica is one directory:

```
<datadir>/shards/<index>/<shard>/<incarnation>/
    docs.yoga/      yogadb FlexDB  (source of truth)
    bleve/          bleve scorch index (derived)
    SHARD           small file: index uuid, shard, incarnation, last known term
```

`<incarnation>` is a random id minted when a replica is created. A
replica directory is never reused across a copyset membership change
except as a jsync base (§9.3), which keeps "old bytes masquerading as
current" impossible.

One yogadb and one bleve per shard (not per node) because:

- A shard is the unit of movement. A whole directory is what
  `storesync.PushStore` / pre-copy already know how to ship, with jsync
  sending only changed chunks.
- Deleting an index or moving a shard is `rm -rf` of a directory, no
  range-delete compaction.
- yogadb's single-writer mutex is per DB; per-shard DBs give parallel
  ingest across shards on one node.

### 5.1 yogadb key layout (per shard)

```
d/<docid>         -> doc record: {term, seqno, version, deleted bool, _source bytes}
o/<seqno:be64>    -> op record:  {term, seqno, docid, op (index|delete), _source or nil}
m/lcp             -> local checkpoint (highest contiguous seqno applied to d/*)
m/gcp             -> last global checkpoint learned from the primary
m/term            -> highest term this replica has accepted
m/retain/<node>   -> retention lease: keep o/* above this seqno for <node>
q/<client>/<base>/<seqno> -> the answers of the ops one request's writes were applied as
c/<client>        -> a coordinator's floor (it is done with the requests below), and its q/ records
```

- `d/*` is the current state; real-time `GET /<index>/_doc/<id>` reads it
  directly, no index refresh needed.
- `o/*` is the shard's operation log (Elasticsearch's translog plus its
  soft-delete history, in one place). It is truncated below
  `min(GCP, retention leases, bleve-persisted-seqno)`.
- A write applies `d/<docid>` and `o/<seqno>` in one yogadb write
  transaction (`db.Update`), so the two never disagree.
- Large `_source` values land in yogadb's VLOG (Blake3-checked), which
  suits documents.
- yogadb values are HLC-stamped and the highest HLC wins on merge. Brief
  does not rely on HLC for correctness: (term, seqno) is the order. HLC is
  still useful for `ymerge_into`-style offline repair.

### 5.2 bleve per shard

- scorch index, mapping from the catalog. `_source` is **not** stored in
  bleve (fields are `Store: false` unless needed for highlighting); bleve
  holds the inverted index, doc values for sorting/faceting, and the doc
  id. The fetch phase reads `_source` from yogadb.
- The shard host feeds bleve from `o/*` in seqno order, in batches. Each
  `bleve.Batch` also does `SetInternal("brief-seq", <last seqno in batch>)`,
  which scorch commits atomically with the batch. On restart, the indexer
  resumes from `GetInternal("brief-seq")+1`, replaying `o/*`. bleve may lose
  its last unpersisted segment in a crash; yogadb's log covers that gap.
- Refresh: a batch is searchable as soon as `Batch()` returns (scorch
  introduces the in-memory segment). The refresh interval (default 1 s)
  is therefore just the batching cadence of the shard's indexer goroutine.
- bleve is derived state. If its directory is lost or corrupt, the shard
  rebuilds it from `d/*` locally, without network traffic.

---

## 6. Copysets: placement that minimizes data loss

### 6.1 Why

With random placement (Elasticsearch, HDFS, Cassandra vnodes), a cluster
with many shards has a replica set on almost every R-subset of nodes. Any R
simultaneous node failures then probably destroy some shard. Copyset
replication (Cidon et al., *Copysets: Reducing the Frequency of Data Loss
in Cloud Storage*, USENIX ATC 2013; and *Tiered Replication*, 2015)
restricts replica sets to a small fixed family of node sets.

Probability that at least one shard loses all replicas when `f` random
nodes fail at once, R=3, shards spread over every node:

| N nodes | f failed | shards | random placement | Brief (N/3 disjoint copysets) |
|---:|---:|---:|---:|---:|
| 30 | 3 | 3,000 | 52% | 0.25% |
| 99 | 3 | 10,000 | 6.2% | 0.021% |
| 300 | 3 | 30,000 | 0.67% | 0.0022% |
| 5,000 | 50 (1%) | 1,000,000 | 61% | 0.16% |

(`1-(1-p)^k`, `p = C(f,3)/C(N,3)`, `k` = number of distinct replica
sets.) The losses copysets do suffer are rarer but larger: one
copyset's worth of shards. For durability this is the right trade, since
the cost of a loss event (restore from backup, incident) is dominated by
the event, not its size.

### 6.2 The copyset family

Brief uses the minimal design, **scatter width S = R-1**: nodes are
partitioned into disjoint copysets of exactly R members. Each node belongs to
at most one copyset. That gives the fewest possible copysets, ⌊N/R⌋.

Construction rules, applied by the controller:

1. Every member of a copyset is in a different failure domain. With D
   domains and R ≤ D this is a matching problem; the controller fills
   copysets greedily by taking one spare from each of the R domains with
   the most spares (round-robin across domains), which always succeeds
   when the spare pool spans ≥ R domains.
2. Nodes not in any copyset are **spares**. A healthy cluster keeps at
   least one spare per failure domain (configurable `min_spares`); spares
   host no shards but serve as coordinators and query roots.
3. Copysets are never merged or interleaved. A node changes copyset only
   by being a replacement (§9) or by being drained.

Optional: `scatter_width` > R-1 (e.g. 4) using Cidon's permutation
construction, which lets recovery pull from more donors at the cost of a
proportionally higher loss probability. Off by default; the controller
code takes the copyset family as an input so this is a policy swap.

### 6.3 Shards on copysets

- Index creation: the controller assigns each new shard to the copyset
  with the lowest load (bytes, then shard count), writes
  `brief-shardmap/<index>`, and appends the shard to each chosen copyset
  record with an empty in-sync set. Hosts create the replicas on seeing
  the new placement version.
- **Primaries are spread across copyset members.** Within a copyset of R
  members holding k shards, shard j's initial primary is member
  `j mod R`, so ingest CPU is balanced inside the copyset.
- A shard is moved only as a whole set of replicas, from one copyset to
  another (§9.5). Never "one replica here, two there".

### 6.4 The copyset record

```go
type Copyset struct {
    ID      string
    Members []string      // R node ids, distinct failure domains
    State   CopysetState  // Healthy, Degraded, Recovering, Draining, Retired
    Shards  map[ShardKey]*ShardConfig
    Pending []Replacement // member being replaced, by whom, since when
}

type ShardConfig struct {
    Term    int64    // bumped on every change of this shard's Primary or InSync
    Primary string
    InSync  []string // subset of Members that hold every acked write
    // members in Members but not InSync are recovering or failed
}
```

Stored at `brief-copysets/<ID>`, changed only by `CAS` on its Tube
version. Writers: the controller (failover, replacement, rebalance) and a
primary (shrinking a shard's in-sync set, §7.3). Each successful CAS that
changes a shard's `Primary` or `InSync` increments that shard's `Term`.
(Revised from a copyset-wide term during the TLA+ modeling; one CAS may
still change several shards, each getting its own term bump.)

---

## 7. Write path and replication (data plane)

Replication within a copyset follows the PacificA model (Lin et al.,
Microsoft, 2008), which Elasticsearch also follows: configuration in a
consensus service, data by primary/backup with "write all in-sync
replicas" and fencing by term. Tube is the configuration service.

### 7.1 Routing

- `shard = top_k_bits(blake3(routing_key))` where `routing_key` defaults to
  the doc id and the index has `2^k` shards. Using top bits means a shard
  split (§9.6) sends shard s to 2s and 2s+1 with no other doc moving.
- The coordinator holds a cached placement (catalog, shardmap, copysets)
  tagged with `brief-ctl/version`. A replica that receives a request with a
  stale term answers `ErrStalePlacement{currentTerm}`; the coordinator
  re-reads the affected copyset record from Tube and retries. Coordinators
  also re-read when the controller version changes (polled at ~1 s; one
  8-byte read).

### 7.2 Normal operation

```
client --bulk--> coordinator --(per shard sub-batch, Circuit)--> primary P
                                                                    |
     P: check term, lease; assign seqno; write d/,o/ (one yogadb tx)
                                                                    |
                    +----------- Fragment stream (term, seqnos, ops) ------+
                    v                                                      v
                backup B1                                              backup B2
           check term; apply to d/,o/                            check term; apply
           group-commit fsync                                    group-commit fsync
                    |                                                      |
                    +-------------- ack(term, durable seqno) --------------+
                                                                    |
     P: when every replica in InSync acked: op is committed;
        advance GCP; reply to coordinator; piggyback GCP on next stream frame
```

- Each primary keeps one long-lived Circuit per (shard, backup). Ops are
  streamed in seqno order and pipelined; acks are cumulative. A single
  `_bulk` therefore costs one round trip to the backups, not one per doc.
- Durability mode per index:
  - `durable` (default): each replica fsyncs (yogadb `Sync`, group commit
    over a few ms) before acking. An acked write survives any R-1 crashes.
  - `async`: replicas ack after applying in memory, and sync every
    `sync_interval`; a crash loses a replica's unsynced commits. An acked
    write survives as long as one in-sync replica does not crash before
    it syncs: a replica that restarts after a crash leaves the in-sync
    set before it does anything else, so it is never the copy the others
    are made to match (DETAILED_DESIGN §7.3b). Lost when every in-sync
    replica crashes within one sync interval. For bulk reindexing.
- Writes are acked to the client only when **every** replica in `InSync`
  has acked. `wait_for_active_shards` (default: majority of R) is a
  precondition checked before accepting the write: a primary whose in-sync
  set has shrunk below it rejects writes rather than silently running
  with one copy.
- Optimistic concurrency per doc: requests may carry `if_term` +
  `if_seqno` (like ES `if_seq_no`/`if_primary_term`); the primary checks
  against `d/<docid>`. Updates (partial doc, scripts) execute only on the
  primary, which then replicates the resulting full document, so backups
  never re-run user logic.
- A write the coordinator sends again is applied once. The coordinator
  names each write (its client id, random and new at each start, and a
  serial number), every try carries the same name, the name is
  replicated in the op, and every replica keeps it with the op's answer.
  A primary that finds the name answers from it and applies nothing.
  This is the client-session design of Tube's Raft, without registered
  sessions: a request carries a committed seq it is younger than, and a
  replica that has forgotten above that seq refuses it instead of
  guessing (DETAILED_DESIGN §7.3c).

### 7.3 Backup failure

If a backup stops acking within `replica_timeout` (default 30 s, or
immediately when the membership upcall says it left):

1. The primary CASes the copyset record: remove the backup from that
   shard's `InSync`, `Term++`. **Only after the CAS succeeds** may it ack
   writes the removed backup has not acked. This is the PacificA rule that
   makes the in-sync set in Tube a superset of every replica holding an
   acked write that is not on the others.
2. If the CAS fails because the record moved (e.g. the controller already
   failed this primary over), the primary re-reads, finds it is no longer
   primary (or has a new term), and fails the pending writes back to the
   coordinator for retry.

### 7.4 Primary failure and fencing

The failure detector is the czar's member lease. A primary may accept a
write only while (a) its own `RMember` operating grant is unexpired,
discounted by `clockDriftBound`, and (b) its term equals the term in the
last copyset record it read. When the czar expires a node, the membership
upcall reaches the controller, which:

1. For every shard whose primary was the failed node, picks a new primary
   from `InSync \ {failed}` (preferring the replica with the highest
   durable seqno as reported over the data plane, ties by member order),
   removes the failed node from `InSync`, `Term++`, single CAS for the
   whole copyset.
2. Waits until the failed node's lease has certainly expired before
   publishing (the czar already does this before removing a member: an
   operating grant never outlives the czar lease that produced it).

Why a stale primary cannot commit: to commit it needs acks from all of its
`InSync`. Every other in-sync replica learns the new term (the new primary
contacts them immediately) and rejects frames from the old term. If the old
`InSync` was `{old primary}` alone, the old primary may only write while its
lease is valid, and the controller does not promote anyone until it has
expired. Either way no write is acked by two primaries.

### 7.5 Primary/replica resync

After promotion, backups may hold ops above the new primary's position
(the old primary replicated them but never committed). The new primary:

1. Collects each in-sync backup's seqno ≥ GCP.
2. For every seqno in `(GCP, max]` on any replica, takes the doc ids
   affected and sends **its own** current `d/<docid>` (or a tombstone if
   absent) stamped with the new term. Backups overwrite, rewrite their
   `o/*` tail to the primary's, and reindex those docs in bleve.
3. Continues seqno assignment above its own maximum.

Because only docs touched above GCP can differ, resync is proportional to
the in-flight window, not the shard.

---

## 8. Read path

### 8.1 Get by id

Coordinator → any in-sync replica of the shard (primary if
`realtime=true&preference=_primary`), reads `d/<docid>` from yogadb.
Real-time; no refresh needed.

### 8.2 Search

Two (or three) phases, Quickwit "root/leaf" style; any node can be root.

0. **Pre-search (optional, for global BM25 statistics).** For
   `search_type=dfs` the root collects per-shard term statistics. bleve
   already implements this inside `IndexAlias` (`preSearch` /
   `constructBM25PreSearchData`), so Brief implements a `remoteShard` type
   that satisfies the subset of `bleve.Index` that `indexAliasImpl` calls
   (`SearchInContext`, `Mapping`, `DocCount`) by RPC, and puts remote shards
   in an alias. Default is shard-local statistics (like ES
   `query_then_fetch`), which is cheaper and fine for evenly hashed shards.
1. **Query.** Root picks one replica per shard, sends the request with
   `size = from+size` (or `search_after`), each leaf returns top hits as
   (docid, score, sort values, shard), plus facet partials. Root merges
   (bleve's alias merge already handles score/sort merging and facet
   combination).
2. **Fetch.** Root fetches `_source` for the final page from yogadb on the
   replicas that answered phase 1 (same replica, so the doc version matches
   the hit), and highlights if requested.

Replica choice: rendezvous hashing of (query-cache key, replica) among
in-sync replicas, as Quickwit does for split affinity, so the same
shard/filter tends to hit the same replica and its warm OS page cache and
bleve caches; falls over to the next-ranked replica on timeout. Adaptive
backoff steers away from replicas with long queues (ES adaptive replica
selection).

Partial results: if a shard has no reachable replica before the deadline,
the result lists it in `_shards.failed` unless `allow_partial=false`.

Read-your-writes: a shard answers a search from its bleve index once
that covers every committed write (the index view pins at the LCP), so
a search after an acknowledged write sees it.

Deep pagination uses `search_after` with a point-in-time: the leaf pins
a scorch snapshot (an `IndexReader`) under a PIT id with a TTL. Pinned
snapshots stay on the node that owns them; there is no PIT state in
Tube.

---

## 9. Failures, recovery, and growth

### 9.1 Failure classification

| Event | Detected by | Reaction |
|---|---|---|
| process crash, quick restart | member lease survives or node rejoins quickly | local recovery (§9.2), ops-based catch-up |
| node gone > `delayed_replacement` (default 5 min) | czar expires member; controller timer | replace with a spare (§9.3) |
| disk loss on one node | node restarts with empty datadir | treated as a new node: wiped, becomes a spare; its copyset gets a replacement |
| whole failure domain lost | many expirations | each affected copyset loses at most one member (distinct domains), stays writable with R-1; replacements from other domains' spares |
| R members of one copyset lost | n/a | that copyset's shards are lost; restore from snapshot (§10). Other copysets unaffected. |

`delayed_replacement` avoids copying a whole node's shards during a
reboot; during the delay the copyset is `Degraded` and writes continue on
R-1 in-sync replicas (subject to `wait_for_active_shards`).

### 9.2 Local recovery after restart

1. Open yogadb (its WAL recovery restores `d/`, `o/`, `m/`).
2. Open bleve; replay `o/*` above `brief-seq` into bleve.
3. Read the copyset record. If still a member, contact each shard's
   primary with `(lcp, term)`:
   - If the primary still has `o/*` from `lcp+1` (it does, if the
     retention lease `m/retain/<node>` held), stream those ops (ops-based
     recovery). Then join `InSync` via a primary CAS.
   - Otherwise do file-based recovery (§9.3) using the local directory as
     the jsync base, so only the chunks that changed travel.

### 9.3 Replacing a failed member (file-based recovery)

The controller, in one CAS on the copyset record: replaces the failed member
with a spare from the failed member's failure domain (or any domain not
already in the copyset), sets `State=Recovering`, records the
`Replacement`. The copyset is now a different set of R nodes, but the
number of copysets has not grown: the old set is gone.

For each shard, the new member pulls from a donor (the primary or, to
balance, alternating between the two survivors, shard by shard, so both
donors' disks and NICs work in parallel):

1. **Pre-copy** (as in zeusdb's `storesync.PrecopyBeforeJoining`): the donor
   puts yogadb into snapshot mode (`BeginSnapshot`), so its files stand
   still while it keeps serving; pushes the `docs.yoga` directory via
   `storesync.PushStore` (jsync); ends the snapshot (`EndSnapshot`) and
   ships the snapshot WAL that the taker replays (`InjestSnapshotWAL`).
   The donor also creates a consistent bleve copy (`IndexCopyable.CopyTo`,
   or a pinned scorch snapshot whose segment files are immutable and so
   jsync-friendly) and pushes it.
2. **Catch-up**: the donor places a retention lease at the snapshot's
   seqno and streams `o/*` from there; the taker applies them as a
   backup, while new writes also stream to it (it is a member but not yet
   in-sync, so its acks do not gate commits).
3. **Join**: when caught up to the primary's GCP, the primary CASes the
   taker into `InSync`. When all shards are in sync, the controller sets
   the copyset `Healthy` and the retention leases are released.

Option `rebuild_index_locally`: ship only `docs.yoga` and rebuild bleve on
the taker from `d/*`. Trades taker CPU for network and donor disk; better
when the network, not CPU, is the bottleneck.

As built (DETAILED_DESIGN §15), full copy has two transports behind one
protocol. Both use `rebuild_index_locally`.
- **File copy** (the default on real nodes):
  - The primary freezes yogadb with `BeginSnapshot` at a known LCP and
    jsync-pushes the frozen files into a staging directory beside the
    taker's store. The staging directory is seeded with the taker's own
    files, so a restarted member receives only the chunks that changed.
  - The taker swaps the image in by rename after checking that the index
    UUID matches, rebuilds bleve, and catches up from the image's LCP with
    the ordinary op stream. The yogadb snapshot WAL is discarded rather
    than shipped, because brief's own op log already covers those writes.
  - While copying, and until it has replayed to within `MaxRetainOps`, the
    taker pins the primary's op log, so a slow copy cannot be overtaken by
    truncation.
- **Page copy** (in-memory shards only): the primary streams documents in
  pages over the data-plane transport. One mechanism per storage mode: an
  on-disk shard is always copied as files, including in the in-process
  local clusters, and a file copy that cannot start just now
  (`ErrFileCopyBusy`) is retried, never downgraded. Pages are used only
  when the shard, or the taker's replica of it, is in memory
  (`ErrNoFileCopy`).

Measured: the first file copy to a member whose store was built from
ops is close to the full size. Different yogadb histories share few
chunks. A later copy to the same member sent about 16-21% of the store.

Recovery traffic is rate-limited per donor (`recovery_max_bytes_per_sec`)
so that queries on the survivors keep their latency.

Recovery time is the weak point of S = R-1: only 2 donors. Mitigations:
keep per-node data moderate (more, smaller nodes), stream from both donors
at once, and keep the R-1 interval short by having spares ready (no
provisioning delay). §10's backups provide the "tier" of Tiered
Replication.

### 9.4 If there is no spare

The controller never invents a new copyset that overlaps existing ones
just to restore R. Policy `no_spare` (configurable):

- `wait` (default): stay `Degraded`, alert, and replace when a node joins.
- `shrink`: with operator approval, retire the smallest-loaded copyset,
  move its shards elsewhere (§9.5), and use its nodes as spares.

Brief never borrows a member of another healthy copyset to restore R. That
node would then hold replicas for two copysets, tying their fates together
and adding a copyset to the family.

### 9.5 Adding nodes, draining nodes, rebalancing

- New nodes join Tube membership as spares. When there are ≥ R spares in
  distinct domains beyond `min_spares`, the controller forms a new copyset.
- Rebalance moves whole shards from the most loaded copyset to the new one:
  the R destination members recover the shard as in §9.3 (donors are the
  source copyset's members, spread across them), then a single CAS flips
  `brief-shardmap` and removes the shard from the source copyset. Writes
  during the move: the source primary forwards ops to the destination
  replicas as non-in-sync backups, then a short handoff (stop writes, final
  ops, flip, redirect) like ES relocation.
- Draining a node (decommission) = replacing it with a spare (§9.3)
  without waiting for it to fail; the drained node is a donor.

### 9.6 Shard split

To grow an index's shard count from `2^k` to `2^(k+1)`: for each shard
s, the copyset hosting s gets two child shards 2s and 2s+1 created by
hard-linking/cloning the parent's directories locally (no network:
the copyset already holds the data) and then deleting, in each child, the
docs whose next hash bit does not belong to it. A single CAS on the catalog
and shardmap switches routing. The children start on the same copyset;
rebalance may then move one of them. This follows ES's split API.

---

## 10. Snapshots and backups (the outer tier)

Copysets make loss rare, not impossible. Brief takes periodic, incremental
shard snapshots to a backup target (another filesystem, another cluster,
or an object store):

- Per shard, from any in-sync replica: yogadb `BeginSnapshot`, push the
  files with jsync (only changed chunks since the last snapshot travel),
  `EndSnapshot` + WAL; bleve segment files are immutable and dedupe
  naturally.
- The snapshot manifest (list of shard snapshots, their seqnos and blake3
  roots) is written to the backup target, and only a pointer to the latest
  manifest (path + hash, a few hundred bytes) goes into Tube at
  `brief-snap/<index>`.
- Restore of a lost copyset: the controller assigns the lost shards to a
  new copyset, which recovers from the snapshot instead of from a donor.
  Writes acked after the snapshot are lost; the gap is bounded by snapshot
  frequency, and is reported.
- A snapshot can also carry the cluster's global state (persistent
  settings, templates, ingest and search pipelines), restored on request
  (DETAILED_DESIGN §21.5, §21.7).

---

## 11. The controller

A single active controller, elected the same way the czar is: a CAS with
`leaseDur` on `brief-ctl/leader`, renewed every `lease/3`. It is
stateless; all of its state is in Tube and is reread on takeover.

It reacts to: membership upcalls (node expired / joined), catalog changes
(create/delete index, split), recovery completion reports from primaries
(data plane RPC to the controller, which then writes one CAS), and a
periodic reconcile tick (desired placement vs. records, as Quickwit's
control plane re-applies its plan every minute).

It does not carry data and is not on the write or read path. If it is down,
writes and searches continue; only failover, replacement and rebalancing
wait for the next controller. (Backup-removal in §7.3 is done by primaries
directly, so a dead controller does not stall writes during a backup
failure.)

---

## 12. Failure and correctness invariants

These are what tests, porcupine histories and (eventually) TLA+ check.

1. **Placement**: every replica of shard s is on a member of
   `copyset(shardmap[s])`; no two members of a copyset share a failure
   domain; copysets are pairwise disjoint (for S = R-1).
2. **Single primary**: for a (shard, term) at most one node acts as
   primary; a write is acked only by the primary of the current term.
3. **Acked writes are on every in-sync replica**: if a write was acked at
   term t, every member of `InSync` for any term ≥ t holds it (resync,
   §7.5, never removes an acked op since acked ⇒ ≤ GCP on the new primary).
4. **In-sync shrink before ack**: a primary acks a write not held by
   replica r only after a CAS removing r from `InSync` succeeded.
5. **Tube load is independent of traffic**: Tube writes per minute depend
   only on membership and admin events. A test asserts that ingesting
   1,000,000 docs into a running simnet cluster produces zero Tube writes
   beyond lease renewals.
6. **bleve ⊆ yogadb**: the bleve index of a replica reflects exactly the
   docs of `d/*` up to its `brief-seq`; never a doc version that yogadb
   does not hold.
7. **Per-document linearizability** for get-by-id / index / delete with
   `realtime=true` against the primary, checked with porcupine in
   `dst_test.go`. A realtime get is answered only by the leased primary,
   and only from committed writes.
8. **A write is applied at most once per name**: no shard's log holds
   two ops with the same client id and serial, and a replica that keeps
   a name holds its op (`tla/BriefRequestIds.tla`,
   `proof/Brief/Requests.lean`, DETAILED_DESIGN §7.3c).

---

## 13. API sketch

HTTP/JSON on each node (plus an rpc_hybrid Go client that sends the same
requests over Circuits):

```
PUT    /<index>                       {mappings, settings:{shards, replicas, durability}}
DELETE /<index>
PUT    /<index>/_doc/<id>             [?if_term=&if_seqno=]
POST   /<index>/_update/<id>          {doc:{...}}
DELETE /<index>/_doc/<id>
GET    /<index>/_doc/<id>
POST   /_bulk                         NDJSON
POST   /<index>/_search               {query (bleve query DSL), size, from|search_after,
                                       sort, facets, highlight, min_seqno}
POST   /<index>/_split                {shards: 2^(k+1)}
GET    /_cluster/health | /_cat/copysets | /_cat/shards | /_cat/recovery
POST   /_snapshot/<repo>/<name>
```

Every index is an ES (OpenSearch) index, made, written and searched
through the OpenSearch-compatible API at `/` alone; text fields are
analyzed by their mapping's ES analyzer (standard, simple, whitespace,
keyword, stop, english: es_analyzer.go). `brief index` and `brief
copyin` make an index of files whose text is english (FilesMappings).
Brief's own API, under `/_brief/`, keeps only what that API has no place
for: the node's root (`data_dir`), `/_cluster/health`, the `_cat` views
of nodes, indexes, shards and copysets, and drain. (It once had its own
indexes, with bleve mappings and the bleve query DSL; they are gone.)
Built in the OpenSearch-compatible API: `_split`, `_snapshot`/restore,
`search_after` and point in time, and the full aggregation set
(DETAILED_DESIGN §20, §21). Also built: `_cat/recovery`,
`index.translog.durability` (request or async), and highlighting.
The OpenSearch-compatible API (`OPENSEARCH_DASH_SPEC.md`, served at
`/`) supersedes this sketch where they overlap.

---

## 14. Package layout (as built)

```
tube/brief_full_text_search/
  ARCHITECTURE.md, DETAILED_DESIGN.md, OPENSEARCH_DASH_SPEC.md
  routing.go           doc id -> shard (2^k shards), shard keys
  copyset.go           copyset construction (failure-domain aware), spares, replacement
  records.go           control-plane records (catalog, shard maps, copysets, nodes, lease)
  ctlplane.go          ControlPlane interface, UpdateRecord CAS loop, Mem and File stores
  tubectl.go           ControlPlane over Tube KV
  membership.go        Membership interface, in-memory membership
  tubemember.go        membership from Tube's RMember
  shard.go             shard replica: yogadb doc store + op log + bleve indexer
  replication.go       primary pumps, backup apply, resync, page copy, shrink/join, GCP
  filecopy.go          file-level shard copy via storesync/jsync
  transport.go         data-plane transport interface, in-memory network
  rpctransport.go      data-plane transport over rpc_hybrid
  wire.go, codec.go    greenpack wire messages
  planner.go           pure controller planner (placement, replacement, moves/rebalance)
  controller.go        controller lease, CAS appliers
  node.go              node: placement view, replica lifecycle, RPC handlers
  coordinator.go       routing, bulk, get, scatter-gather search
  httpapi.go           Brief's own HTTP API (under /_brief/): data_dir, _cat, drain
  es_*.go, os_*.go     OpenSearch wire-compatible API (served at /): indices,
                       mappings, query DSL evaluator, aggregations (os_aggs*),
                       ISM, point in time, cat/cluster endpoints
  split.go             _split: a shard count doubling
  snapshot*.go         snapshot repositories, snapshot and restore
  webdemo.go           search demo page
  local.go, sample.go  local clusters and sample data for the CLI
  tla/                 BriefReplication.tla, BriefPlacement.tla (TLC configs)
  *_test.go            behavioral tests and test drives
tube/cmd/brief/        brief serve | admin | webdemo
```

Phases 5-6 are built: snapshots (snapshot*.go), shard moves and
rebalancing in the planner (moves off draining copysets, then from the
most to the least loaded copyset), `_split`, and the OpenSearch-compatible
API that OpenSearch-Dashboards runs on (OPENSEARCH_DASH_SPEC.md).

---

## 15. Phased plan

1. Single node: shard = yogadb + bleve, oplog + indexer + crash recovery,
   JSON API. Test: kill -9 during bulk, restart, index equals `d/*`.
2. Static cluster: catalog/placement in Tube, copyset construction,
   coordinator routing, primary/backup replication, scatter-gather search.
3. Failover: member-lease fencing, controller, in-sync shrink, promotion,
   resync. Porcupine per-doc linearizability under simnet partitions.
4. Recovery: ops-based catch-up, file-based recovery via storesync with
   yogadb snapshot mode, spares and replacement, delayed replacement.
   (Phases 1-4 are DONE as of 2026-12-06, along with the HTTP API, the
   `brief` CLI and the web demo; see DETAILED_DESIGN's status board.)
5. Elasticity: new copysets, rebalance, drain, shard split. New
   copysets from spares and shard split are DONE; rebalance and drain
   are not built.
6. Snapshots and restore; global-BM25 pre-search; PIT/search_after. DONE.
7. OpenSearch wire compatibility for OpenSearch-Dashboards
   (`OPENSEARCH_DASH_SPEC.md`). DONE. (It began as Elasticsearch
   compatibility for Kibana, dropped once Kibana left Apache-2; the ES
   dialect is still served.)

---

## 16. Design choices considered and rejected

- **Documents through Raft (one Raft group per shard, or one for all).**
  Rejected by requirement and for good reason: a single Raft log serializes
  the whole cluster's ingest through one leader and bloats snapshots; many
  Raft groups multiply heartbeats and still copy documents through log
  machinery built for small entries. PacificA gives the same safety with
  the consensus service off the data path.
- **Quickwit's object-storage-only splits.** Excellent for immutable logs
  and stateless searchers, but Brief needs updates/deletes by id, real-time
  get and no external object store. We keep Quickwit's control-plane /
  data-plane split, stateless query roots, rendezvous hashing and immutable
  segment shipping.
- **Hermes/Zeus-style replication of every key to every member.** Right
  for small hot state; wrong for a corpus that must be partitioned.
- **Random (ES-style) replica placement.** Spreads recovery over the whole
  cluster (fast re-replication) but makes correlated-failure loss nearly
  certain at scale (§6.1).
- **Quorum (2 of 3) writes instead of all-in-sync.** Would let a slow
  replica not slow writes, but then recovery must reconcile divergent
  replicas and the copyset no longer guarantees every in-sync member is a
  full copy. All-in-sync plus fast in-sync shrinking via Tube gives
  equivalent availability with simpler recovery.
