# Progress notes (read-consistency investigation)

Source revision at start: 209424fc13311374d9072aa967b649d9b6b0d9f5 (master).
Local changes at start: only the user's untracked zz_*_test.go files (not touched).
Scope: brief replication + read paths. Focus: a replica serving stale data,
or failing to serve data it should have found.
Order the user asked for: Lean proofs (proof/) + TLA+ first, then bug hunt,
each bug: red test -> commit -> fix -> commit.

## Read so far (in full)
replication.go, leases.go, node.go, shard.go (apply/resync/copy), controller.go,
planner.go (to planMoves), records.go, copyset.go, membership.go, tubemember.go,
coordinator.go, transport.go, ctlplane.go, es_scan.go (PIT, esScanShard),
es_ixview.go (ixViewOf, pinIndex). ARCHITECTURE.md, DETAILED_DESIGN §0-12,16-19.

## Candidate defects (ledger; none confirmed by a test yet)
F1 deposed live primary serves reads. Controller deposes a LIVE primary in
   planDrain (ActFailover, records.go WithPrimary drops old primary from InSync)
   and ActMoveFlip (WithMoveFlipped). Old primary keeps r.primary && cfg.Primary==self
   && LeaseValid() until its poll reloads placement: ServesReads (esscan),
   ServesPrimaryReads+ReadCommitted (get; waitInSync(LCP,0) passes from old acks),
   esPitShard open (checks only r.primary). New primary's pumps never contact it
   (draining members filtered in node.reconcile; S-only members not effective
   after a flip), fence only covers r.members. => stale get/search after a write
   acked by the new primary. Same hole when a lease flaps around a failover
   (czar re-admits a member; LeaseValid false->true with no view reload) and the
   controller acts on a stale Live().
F2 move flip strands S-only backups holding read leases from the old primary:
   new primary's fenceUntil check ranges over r.members only (leases.go
   leaseBlockersLocked) => stale searches for <= ReadLease.
F3 zero-op batches (version_conflict, document_already_exists, noop, not_found)
   are answered from local state with no commit wait (replication.go processBatch:
   waitInSync only if len(ops)>0): reads of uncommitted state after an earlier
   batch failed ErrOutcomeUnknown while the primary continued, and of stale state
   on a deposed primary.
F4 page copy (in-memory shards): DocPage reads the LIVE store across pages, so the
   image is fuzzy (contains effects of ops > CopyLCP, even uncommitted ones);
   FinishCopy sets LCP=S. A failover before the taker replays past them leaves a
   phantom doc/version on the taker. Also an aborted page copy leaves docs with
   meta LCP=0; a later Resync from seq 1 (OplogLow==1) applies on the dirty store.
F5 same-term primary restart with lost ops (async durability / in-memory):
   KindResync in the same term -> ApplyReplica dedupes ops <= LCP, so a backup
   keeps old ops at seqs the primary re-assigns; setMatch(resp.LCP) can exceed
   the primary's LCP and waitInSync then passes without the backup having the op.
F6 esPitShard Open checks only r.primary (no lease, no cfg.Primary==self).
F7 coordinator retries a write on ErrUnreachable/deadline (retryable()), though
   the primary may have applied and committed it: create -> 409 for its own write,
   conditional write -> version_conflict though applied.
F8 lost join-CAS reply: UpdateRecord retries, sees term moved, tryJoin gets
   errStaleView; primary's cached in-sync set lacks the joined peer until reload.
   A handoff to that peer then lets the old primary ack without it.

F9 a primary that takes a higher-term frame is not demoted (handleReplicate only
   asks for a refresh); processBatch does not re-check KnownTerm after waitInSync.

## Final design (proved in proof/, commit 8478a162; see proof/README.md)
R1 authority: a primary serves reads (search, get, PIT open, zero-op results) only
   while every backup it needs acked, in its current view, a frame SENT < ReadLease ago.
R2 it grants a read lease only then.
R3 fence: no ack before lastAccept + 2*leaseBound (lastAccept = last replicate frame
   this replica took; restart => process start). Replaces fenceUntil / members check.
R4 fresh join: join b only if b's latest acked frame was sent < ReadLease ago.
R5 pending join: count b as needed (commit + authority) from before the join CAS
   until a newer record is loaded.
R6 leaseEnd wait for backups granted a lease and no longer needed (kept).
R7 demote on a higher term: a primary that has seen a newer term stops acting.
Membership lease (LeaseValid) is not needed for read safety any more.
Cost: a dead backup stalls reads on its shard until shrunk (same window as writes).

## State of the work (final)
- Lean: proof/ committed (8478a162, 6ff84ec9, README 1cd61c6f). `lake build` clean.
- TLA: tla/BriefHandoffLease.tla + 14 configs committed; final runs in
  output/batch-8a.txt and output/batch-8b.txt (logs handoff-*-8.log).
- Bugs reproduced and fixed, red test commit / fix commit: see report.md section 2
  (14 rows). F1,F2: 16df51c7. F9: 28a6f148. F3: ea1f1f84. F6: 5d9dde72.
  F8: db71dfc8. F10: 04d2d018. snapshot open: 13955cae. F4 (page copy, three
  bugs): 6fc7214a, b4c1145d. file copy end frame: 982c0327. F5 (async restart):
  9bdb70a7. split seeder: 54486e72.
- Not reproduced: F7 (write retries are at-least-once), in-memory restart with an
  empty store, ResetForCopy drops ShardMeta.Format. See report.md section 3.
- Docs: DETAILED_DESIGN 7.3a rewritten, 7.3b added; ARCHITECTURE async bullet.
- Test harness additions (replication_test.go): testEnv.loseReply, crashLosing,
  startWith; pageCopyHook (replication.go) lets a test act between copy pages.
