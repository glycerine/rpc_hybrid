# Brief replication: read consistency across changes of primary

Investigation of `tube/brief_full_text_search` (rpc_hybrid, branch master),
started at revision `209424fc13311374d9072aa967b649d9b6b0d9f5`. The only
local changes at the start were the untracked `zz_*_test.go` files, which
were not touched.

**Question.** Can a replica serve stale data by mistake, or fail to serve
data it should have found?

**Answer.** Yes, in fourteen ways at the start revision. Each was
reproduced by a failing test and then fixed; the fixes are committed. The
read rules as now built are proved in Lean and model-checked in TLA+.
Three more candidates are listed under "Unconfirmed findings".

A fifteenth bug, first listed as unconfirmed, was reproduced and fixed
afterwards on the user's request: a write the coordinator sent again
was applied again. Its design (request ids, after the client sessions
of Tube's Raft) was proved and model-checked before it was built:
section 7.

Method: code analysis (`modeling-brief.md`), a Lean 4 proof of the design
(`../../proof/`), a TLA+ model of it with one switch per rule
(`../../tla/BriefHandoffLease.tla`), then code-level reproduction of each
candidate. **Trace validation was not performed**: no implementation
traces were collected or checked against the model. On the user's request
the implementation was repaired, test first, which the skill's default
workflow does not do.

## 1. The design, and what is proved

The design before this work let a backup answer searches under a read
lease from its primary, and let a primary answer reads whenever it
believed it was the primary and held its membership lease. The second half
is the flaw: the controller deposes a *live* primary (a drain, a move),
and the old primary may not hear of it.

The rules as now built (`leases.go`, `DETAILED_DESIGN.md` §7.3a):

1. A primary answers reads only while every backup it needs answered, in
   its current term, a frame it sent less than `ReadLease` ago.
2. It grants read leases only then.
3. A primary acknowledges nothing until twice the lease bound after the
   last replication frame its replica took (after a restart: after the
   restart).
4. A primary that takes a frame of a newer term stops at once.
5. A primary needs a backup from before it sends the CAS that joins it
   until it loads a newer config, and starts to need it only if the backup
   answered a frame within `ReadLease`.
6. A primary waits out the leases it granted to backups it no longer
   needs.

### Lean (`proof/`, Lean 4.36, no `sorry`; axioms `propext`, `Classical.choice`, `Quot.sound`)

| Theorem (`Brief/Safety.lean`) | Statement |
|---|---|
| `no_stale_read` | A node that serves reads holds every acknowledged write. |
| `acked_in_sync` | Every in-sync replica of the record holds every acknowledged write. |
| `primary_complete` | The record's primary holds every acknowledged write. |
| `primary_read` | A primary with read authority holds every acknowledged write. |
| `Witness.reads_after_ack` | The rules are not vacuous: a run in which both replicas serve reads after an acknowledged write. |

Check: `cd tube/brief_full_text_search/proof && lake build` (22 jobs).
The model has any number of nodes, a record changed by CAS, views that
load any later record at any time, CAS answers that are lost, restarts,
and real time with a lease bound `B`. It leaves out the oplog (writes are
a set), index blocks, snapshots, splits and liveness; see
`proof/README.md`, "What the model leaves out".

### TLA+ (`tla/BriefHandoffLease.tla`, TLC 2026.12.06 rev ee917f6, Java 21)

Logs are in `output/`; `output/batch-8a.txt` and `output/batch-8b.txt`
summarize the final runs. `./run.sh <config> <log> [timeout-s] [workers] [-deadlock]`
repeats one.

| Config | Bounds | Result |
|---|---|---|
| `FixedSmall` | 2 nodes, 1 write, time 5, term 3, B=1, 1 restart | passes `TypeOK`, `NoStaleRead`, `AckedOnInSync`, `Inductive`; 1,045,742 distinct states, complete |
| `FixedSmallB2` | as above, B=2, time 7 | passes; 3,444,737 distinct states, complete |
| `Fixed` | 3 nodes, 1 write, time 5, term 3, B=1, no restart | passes; 162,949,607 distinct states (756,126,099 generated), depth 33, complete in 37 min 26 s (`output/handoff-Fixed-9.log`). An earlier run stopped at its 45-minute cap (`handoff-Fixed-8.log`) |
| `FixedReach`, `FixedReachBackup` | as `FixedSmall` | the primary, and a backup, do serve a read after an acknowledgement (the "never" invariants are violated, as intended) |
| `AsBuilt` | design at the start revision, planned handoff | `NoStaleRead` violated (20,817 states) |
| `AsBuiltFlap` | start revision, membership lease flaps | `NoStaleRead` violated |
| `AsBuiltLostJoin` | start revision, a join CAS answer is lost | `AckedOnInSync` violated |
| `AsBuiltCrashOnly` | start revision, primaries only fail by crashing | passes; 25,987,402 distinct states, complete (`-deadlock`) |
| `NoPrimaryLease` | rule 1 off | `NoStaleRead` violated |
| `NoGrantLease` | rule 2 off | `NoStaleRead` violated |
| `FenceOnce` | rule 3 with one lease bound | `NoStaleRead` violated |
| `NoFreshJoin` | rule 5 without the freshness test | `NoStaleRead` violated (65,990,288 distinct states, 9 min 40 s) |
| `NoJoinPending` | rule 5 without the pending join | `AckedOnInSync` violated |

So each rule is needed, the design at the start revision was safe only as
long as no live primary was ever deposed, and the corrected rules hold on
every instance checked. A clean finite check covers only its bounds; the
general statement is the Lean proof.

## 2. Reproduced bugs

All tests are in `tube/brief_full_text_search`; run one with
`go test -count=1 -run '<name>' .`. Each failed at the commit named "red"
and passes at the commit named "fix". Severity is for the default
configuration unless it says otherwise.

| # | Bug | Trigger | Consequence | Test | red / fix |
|---|---|---|---|---|---|
| 1 | A deposed live primary goes on answering searches and realtime gets (`replication.go` `ServesReads`, `ReadCommitted`) | drain failover or move flip, old primary's view stale | stale reads until the old primary reloads placement. High | `TestHandoff_DeposedLivePrimaryStopsServingReads` | 9579dcfe / 16df51c7 |
| 2 | After a move flip the source's backups keep read leases the new primary does not wait out (`leases.go`, old `fenceUntil` ranged over members) | move of a shard between copysets | stale searches for up to `ReadLease`. Medium | `TestHandoff_MoveFlipWaitsOutSourceBackupLeases` | 8164b867 / 16df51c7 |
| 3 | A primary that takes a frame of a newer term stays primary; made primary again before it reloads, it acknowledges a write its log has lost (`handleReplicate`) | two failovers in quick succession | an acknowledged write is lost. High | `TestHandoff_PrimaryStepsDownOnNewerTermFrame` | cdeb1f4b / 28a6f148 |
| 4 | Writes that change nothing (409 conflict, 404, noop) are answered from local documents with no commit wait and no authority (`processBatch`) | a deposed primary, or an earlier batch still uncommitted | a result that reflects uncommitted or stale state. Medium | `TestHandoff_DeposedPrimaryDoesNotAnswerNoOpWrites`, `TestHandoff_NoOpWriteWaitsForCommit` | 2a6b9bfb / ea1f1f84 |
| 5 | A point in time is opened by any replica that thinks it is the primary (`es_scan.go`) | deposed primary, stale view | a PIT (scroll, paged search) without acknowledged writes. Medium | `TestHandoff_DeposedPrimaryOpensNoPit` | e957cedd / 5d9dde72 |
| 6 | The CAS that joins a backup lands but its answer is lost; the primary acknowledges without the backup the record lists as in sync (`tryJoin`) | lost control-plane answer, then a failover to that backup | an acknowledged write is lost. High | `TestHandoff_JoinCASAnswerLost` | 6c6223dc / db71dfc8 |
| 7 | A backup keeps its read lease while its store is emptied for a copy (`KindCopyBegin`, `KindFileEnd`) | backup taken out of sync for a copy, its view stale | searches on an empty or half-filled store for up to `ReadLease`. Low | `TestHandoff_BackupDropsLeaseBeforePageCopy` | 761e667b / 04d2d018 |
| 8 | A snapshot's point is opened by any replica that thinks it is the primary (`snapshot.go`) | deposed primary, stale view | a snapshot without acknowledged writes. Medium | `TestHandoff_DeposedPrimaryOpensNoSnapshot` | 457a0d6e / 13955cae |
| 9 | A copy by pages reads the giver's live store: a page holds a document as a later, uncommitted write left it, and the taker records that as the write's before-image (`fullCopy`, `FinishCopy`) | giver dies with the write uncommitted; the next primary rolls it back on the taker | an in-sync replica with a document its primary does not have (in the test: unreadable, its source gone). Medium; copies by pages are for shards kept in memory | `TestHandoff_PageCopyKeepsNoUncommittedWrite` | 17c91248 / 6fc7214a |
| 10 | A copy by pages that stops half way leaves documents of no log; a resync from the first op builds on them (`Shard.Resync`) | giver dies mid-copy; next primary still holds its whole op log | an in-sync replica with a document that was never committed. Low | `TestHandoff_PageCopyStoppedHalfWayLeavesNothing` | aacd2209 / b4c1145d |
| 11 | A late copy-begin frame of an earlier try empties the taker's store during a later try (`KindCopyBegin`) | a frame delivered after its sender gave up on it | an in-sync replica that lacks documents. Low in likelihood, high in effect | `TestHandoff_PageCopySurvivesStaleBegin` | aacd2209 / b4c1145d |
| 12 | A late file-copy end frame of an earlier try ends a later try (`KindFileEnd` named only its term) | as 11, with copies by files (the default on disk) | demonstrated: the later copy is ended and its staging directory consumed. Not demonstrated: installing a partly arrived image | `TestFileCopy_LateEndOfEarlierTryIsRefused` | 0171ea6f / 982c0327 |
| 13 | With `index.translog.durability: async`, a replica that crashes and is back before its failure is seen keeps its place without the commits it lost (`NewReplica`, `SetConfig`) | process crash and restart inside `ReplicaTimeout`; yogadb holds unsynced commits in process memory | as primary: its backups diverge from it and acknowledged writes go missing; as backup: made primary, it rolls an acknowledged write back on the replica that kept it. High with async durability; not reachable with the default | `TestHandoff_PrimaryRestartsWithoutItsLastWrites`, `TestHandoff_BackupRestartsWithoutItsLastWrites`, `TestShard_KnowsItMayHaveLostOps` | 900c7624 / 9bdb70a7 |
| 14 | The split's seeder asks only whether its replica thinks it is the primary and last saw the shard blocked (`split.go` `splitSeedShard`) | deposed primary with a stale view; the block lifted, writes acknowledged, and a new split begun since | the seed is answered from a store without those writes, and the children are seeded without them. Low in likelihood | `TestHandoff_DeposedPrimarySeedsNoSplit` | 5e0a74ae / 54486e72 |
| 15 | A write the coordinator sends again is applied again (`coordinator.go` `bulk`, `retryable`) | the first try was applied and its answer lost, or its primary died after replicating it | a create answers 409 for the document it made; a late second try puts an old value back over a write another client was told replaced it (an acknowledged write undone). High | `TestRetry_CreateWhoseAnswerWasLost`, `TestRetry_LateRetryDoesNotUndoALaterWrite`, `TestRetry_CreateWhosePrimaryDiedBeforeAnswering` | 178d45cd / 4d1c86f6 |

Novelty: none of these has an entry in the repository's history or
design documents; `DETAILED_DESIGN.md` §7.3a said of the old fence that
it "is not modeled".

Verification of the fixes: `go test -count=1 .` in
`tube/brief_full_text_search` and in `tube/cmd/brief`, and
`go test -race` on the new tests. At `54486e72`
(the last code change) both pass: `ok ... brief_full_text_search 176.5s`
and `ok ... cmd/brief 21.7s`. The full suite was run after every fix
from bug 6 on; one run failed, on the timing of a test's premise (see
`5fb5ea07` below), and passed after that change.

## 3. Unconfirmed findings

- (Write retries, first listed here, are bug 15: section 7.)
- **A node that restarts with an empty in-memory store** keeps its place
  in the record like the replica of bug 13, and no flag can tell it so.
  Outside the supported deployments (`-memonly` is one node); the test
  harness's in-memory clusters never restart a node this way. Not
  reproduced.
- **Searches and points in time read through the primary's LCP**, so
  they can show a write that is applied but not yet acknowledged, and
  that a failover may still roll back (a dirty read, as in OpenSearch).
  A realtime get waits for the commit and does not. This is the design
  as documented (`es_scan.go`, "The PIT is the primary's LCP, not its
  GCP"), not one of the two failures asked about; listed so that it is
  not mistaken for covered.
- **`ResetForCopy` writes a shard meta without `Format`.** After a copy
  by pages the store's format label reads as the oldest format until the
  shard is reopened. A giver decides from that label whether a taker can
  read its files. Not a consistency issue as far as this investigation
  got; not tested.

## 4. Other dispositions

- Model artifacts, corrected and rechecked: the first model lost the
  answer of *every* CAS of a primary, which the code does not do for its
  own successful CAS (constant `AtomicJoin`); the join's freshness test
  was first placed at the CAS, where it cannot hold for a CAS that lands
  late, and moved to the moment the primary starts to count the backup
  (`want`; invariant `IW`, Lean `want_ack`, `want_bound`);
  `AsBuiltCrashOnly` and the 3-node run stop in states with no successor
  at the model's time bound, a bounded-model effect (`-deadlock`).
- `145eaf3e`: a data race in a test's use of `legacyLeases`, found by
  `-race`; now atomic.
- `5fb5ea07`: three tests sampled `ServesReads` once where they meant
  "it comes to serve reads"; under load (a full run beside a model
  check) one failed. They now wait.

## 5. What the fixes cost

- A dead or cut-off backup stalls reads of its shard from about
  `ReadLease` (1 s) after its last answer until the primary shrinks it
  (at most `ReplicaTimeout`, 5 s). Before, only writes stalled.
  Coordinators retry for `ReadWait`.
- A planned handoff (drain, move) stalls writes and realtime gets on the
  new primary for up to twice the lease bound, about 2.2 s at the
  defaults. A failover after a crash is not delayed: the detection takes
  longer than the fence.
- Every change of term interrupts reads for a moment, until the backups
  have answered in the new term.
- With async durability, a replica that restarts after a crash is
  resynced before it is in sync again, and a restarted primary hands the
  shard to a backup.
- The copy frames changed (`ReplicateReq.CopyID`, `ReplicateResp.Copy`,
  the giver's name in the end and abort frames of a copy by files, the
  end position of a copy by pages), and `ShardMeta` gained `Clean` and
  `Async`. Nothing reads the old forms, as the project's rule has it. In
  a cluster of mixed binaries a full copy between an old and a new
  replica can be refused until both run the new one; replication by ops
  is not affected.

- Request ids (section 7): each op record and replication frame grows
  by its write's name, about 45 bytes, and each replica writes one more
  record for a request. Bulk indexing of small documents on a
  three-node in-memory cluster is 5% slower.

## 6. Files

- Proof: `tube/brief_full_text_search/proof/` (`README.md`, `Brief/*.lean`).
- Model: `tube/brief_full_text_search/tla/BriefHandoffLease.tla` and its
  `BriefHandoffLease_*.cfg`.
- Tests: `handoff_read_test.go`, `filecopy_test.go`
  (`TestFileCopy_LateEndOfEarlierTryIsRefused`,
  `TestShard_KnowsItMayHaveLostOps`), harness additions in
  `replication_test.go`.
- Code: `leases.go`, `replication.go`, `lostops.go`, `shard.go`,
  `filecopy.go`, `es_scan.go`, `snapshot.go`, `wire.go`.
- This directory: `modeling-brief.md`, `NOTES.md`, `run.sh`, `output/`.

## 7. Request ids: a write sent again is applied once

Done after the report above, on the user's request, in the same order:
the design proved, then a failing test, then the code.

**The bug.** `Node.bulk` sends a write again on every error that may
mean the primary did not take it. Some of those errors also arrive when
it did: the answer was lost, or the primary died after replicating the
op. The write was then applied a second time (bug 15). A write the
primary applied and could not commit was not sent again for that reason,
and ended with an unknown outcome.

**The design** (`../../requests.go`, `../../DETAILED_DESIGN.md` §7.3c),
after the client sessions of Tube's Raft, as the user suggested: a long
random client id, new each time a node starts, and a serial number. A
coordinator sends the same name with every try; the primary puts it in
the op; every replica that applies the op keeps the name with the op's
answer; a primary that finds a write's name answers from it and applies
nothing. Brief has no registered sessions, so three rules stand in for
them: the client sends a floor under which a replica may drop its
names; a replica that forgets a stopped client, or is filled by a copy
of documents, records the seq it has forgotten under; and each write
carries a token, a seq committed when it was named, so that a replica
that has forgotten above the token refuses the write instead of taking
it for new.

**Lean** (`../../proof/Brief/Requests.lean`, no `sorry`, axioms
`propext`, `Classical.choice`, `Quot.sound`). For any number of
replicas, clients and requests: `applied_once` (a request a replica
takes for new has no op in its log), `answer_is_true` (a kept name's op
is in the log), `floor_spares_open` (the floor refuses no request still
being sent), `committed_after_token`, and `witness` (the rules are not
empty). `../../proof/README.md` maps the model to the code and lists
what it leaves out.

**TLA+** (`../../tla/BriefRequestIds.tla`, TLC 2026.12.06, logs in
`../2026-12-09-request-ids/output/`).

| Config | Bounds | Result |
|---|---|---|
| `RulesSmall` | 2 replicas, 1 client, 2 requests, logs of 3 | passes `NoDup`, `DupIsReal`, `FloorIsFact`, `Inductive`; complete: 5,379,389 distinct states (56,043,760 generated), depth 35, 58 s |
| `Rules` | 2 replicas, 1 client, 3 requests | no violation; **incomplete**, stopped at a 10-minute cap: 72,659,785 distinct states, depth 16, 45 M queued |
| `Rules2` | 2 replicas, 2 clients, 2 requests each | no violation; **incomplete**, stopped at a 30-minute cap: 239,730,596 distinct states, depth 15, 182 M queued |
| `Rules3` | 3 replicas, 1 client, 2 requests | no violation; **incomplete**, stopped at a 30-minute cap: 96,646,381 distinct states, depth 19, 40 M queued |
| `NoSince` | the token is not checked | `NoDup` violated in 8 states: a replica filled by a copy of documents applies the request again |
| `NoFloor` | the floor is not checked | `NoDup` violated in 5 states |
| `NoCopyLow` | a copy leaves `low` | `NoDup` violated in 8 states |
| `TrimAhead` | a replica forgets above its GCP | `NoDup` violated in 8 states |
| `TokenAnywhere` | a token need not be committed | `NoDup` violated in 9 states |
| `NoUndo` | a rollback keeps the name | `DupIsReal` violated in 5 states: a name with no op |
| `Reach`, `ReachForget` | reachability | a second try is answered from a name; a client is forgotten |

A second run of `Rules` with a longer cap did not start (the runner
refuses to overwrite a log), so its row is the first run's. The three
larger configurations cover only the states they reached; the general
statement is the Lean proof.

**Code and tests.** `requests.go` (the rules, the replica's side, the
coordinator's side), `shard.go` (`writeOp`, `rollbackAbove`,
`FinishCopy`, `Truncate`), `storetx.go`, `replication.go`
(`processBatch`, `WriteNamed`), `coordinator.go` (`writeShard`),
`transport.go`, `wire.go`. `retry_test.go` has the cluster cases: the
three of bug 15, a write the primary applied and was deposed before it
could commit (`TestRetry_WriteThePrimaryCouldNotCommit`, now answered
by the next primary), and a refusal for an old token
(`TestRetry_RefusedForAnOldTokenIsNamedAnew`). `requests_test.go` has a
test for each rule on one shard. Nineteen changes that each take one
rule or one piece of bookkeeping out of the code were tried (sixteen on
the replica's side, three on the coordinator's), and each fails at
least one test.

| Commit | What |
|---|---|
| `178d45cd` | red tests: a retried write is applied twice |
| `2e906898` | the proof and the model |
| `4d1c86f6` | the fix |
| `41f55636` | a new floor drops every name under it (a backup could keep one) |
| `9e72da48` | a request's names in one record; the op's name in one field |
| `56bc710b` | the documents |
| `90b51f32` / `c6b528c9` | red test and fix: a coordinator computed a floor between giving a request its serials and noting it as being sent, so a replica could refuse that request for nothing (found reading the code again; no write was applied twice by it) |

Verification at `c6b528c9` (the last change): `go test -count=1 .` in
`tube/brief_full_text_search` passes (`ok ... 176.638s`) and in
`tube/cmd/brief` (`ok ... 20.400s`), which include indexing by path and
by copy (`TestIndexByPathCopyinByCopy`, `TestES_BulkFilesByPath`,
`TestFileRef_*`); `go test -race` on the replication, DST, chaos,
handoff, file copy, move and new tests passes (`ok ... 60.628s`).

**What it cost, and what was changed for it.** The first version kept a
key for each write and put the name into four fields of the op record.
Bulk indexing of 1000-document requests of small documents on a
three-node in-memory cluster went from 57 to 73 µs a document (27%).
`9e72da48` keeps the names of a request in one packed record and the
op's name in one packed field: 59 to 62 µs (5%). What is left is the op
record's growth (113 to about 158 bytes), which every reader of the op
log pays.

**Not covered.**

- A client of Brief that sends its own HTTP request again: each arrival
  is a new write. `op_type=create` and `if_seq_no` protect it, as in
  OpenSearch.
- A try failed in a way that may hide that it was applied, and the next
  primary refuses the write because it has forgotten above the write's
  token (it was filled by a copy of documents after the coordinator's
  last answer from the shard, or 2^24 ops were committed meanwhile). The
  answer is then "outcome unknown" (503), as it was before for every
  write the primary could not commit.
- **Trace validation was not performed** for this model either.

