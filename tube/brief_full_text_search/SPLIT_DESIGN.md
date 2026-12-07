# Shard split: `POST|PUT /{index}/_split/{target}` (status-board row 15)

Refines DETAILED_DESIGN §20.9; to be folded into it. Code: `split.go`,
`split_wire.go`; tests: `split_test.go`; model: `tla/BriefSplit.tla`.

## 1. Semantics (ES/OpenSearch, pinned against OpenSearch 3.10.1)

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

## 2. Placement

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

## 3. Steps

1. Validate (§1). Store the SplitRec (step 1 above).
2. `SetWriteBlock(source, true)`: idempotent; returns once every source
   shard's config is blocked and its primary confirmed (§20.6). This
   covers a block whose own `_settings` call did not finish.
3. Place the target (§2). The target is write-blocked **in the catalog**
   from its first record: every ES coordinator refuses client writes with
   403. Its shard configs are not blocked, so the seeder's writes, sent
   by `Node.Bulk` directly, are admitted.
4. Seed: for each source shard, the coordinator calls `splitseed` on the
   shard's primary (from its view; after a failure it reloads and calls
   the new primary). The seeder (§4) copies every document into the
   target with `create`. When every shard is done, the SplitRec is
   marked `Seeded`.
5. Finish: CAS the target's ES definition to the final one (unblocking it
   unless the block was copied; a copied block is then also set on the
   shard configs with `SetWriteBlock`, so it is linearizable), add the
   aliases, delete the SplitRec.

## 4. The seeder (`splitseed`, on the source shard's primary)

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
read), else the split fails (§5).

The children replicate the seed through their ordinary write path (ack =
every child in-sync replica has it), so they need no special recovery:
a child backup that is down is dropped and later recovers by the
ordinary copy and join (sub-system 13). (§20.9 first planned to seed
only the parent primary's local child, in sync = {that node}, and to let
the others recover by copy. Going through the write path keeps the
locality, since the child primary is on the same node, and adds no new
replication rule.)

## 5. Failure cases

| failure | effect |
|---|---|
| a source primary dies while seeding | the coordinator's call fails (unreachable/closed); the controller fails over to an in-sync member (still blocked); the retry seeds there. Docs already copied answer 409; the rest are copied. Test `TestSplit_DuringNodeFailure`. |
| a source backup dies | GCP = LCP waits until the controller drops it from the in-sync set (term+1); the seeder retries meanwhile. |
| a child node dies | `Bulk` retries after the controller fails the child over or drops the backup. |
| the coordinator dies, or the client goes away | the target stays write-blocked (catalog) with the SplitRec. The same `_split` request resumes: all steps are create-or-confirm, the copy is create-if-absent. A split already `Seeded` only finishes (it does not copy again: once the target is unblocked, a client may have deleted a doc that a second copy would bring back). Test `TestSplit_ResumeAfterAbandonedRequest`. A DELETE of the target also clears it (the stale SplitRec is taken over by the next split into that name; if the catalog record is gone, the resumed split uses a new target UUID, since UUIDs are never reused). |
| the source is unblocked during the split | the coordinator sees the unblocked config (or the seeder sees its LCP move) and fails the split: the target is deleted, the answer is the not-blocked 500. |
| the source is deleted | the coordinator sees another (or no) incarnation and fails the split the same way. |
| the target name is taken meanwhile | create-if-absent of the catalog fails: 400 already exists. |

## 6. Consistency argument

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

## 7. TLA+ (`tla/BriefSplit.tla`)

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
| `BriefSplit_FALSE.cfg` (`SeedGuard = "blocked"`; 3 nodes, 2 ops, terms ≤ 3, ≤ 4 msgs, lease fencing off) | `ChildNoPhantom` violated, depth 8 (trace in §6), 1 s |
| `BriefSplit_TRUE.cfg` (`SeedGuard = "committed"`, same constants) | **No error.** 41,188,206 distinct states (217,088,450 generated), depth 24, complete, 11 min 16 s on 8 workers. At ≤ 5 msgs the run did not finish (> 29 M distinct states at depth 17; the disk filled). |

## 8. Tests (`split_test.go`), written before the code

- `TestSplit_RefusedWithoutBlockAndBadRequests`: the §1 error table; no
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
