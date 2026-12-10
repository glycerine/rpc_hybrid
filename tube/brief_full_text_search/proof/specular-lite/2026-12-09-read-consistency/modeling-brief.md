# Modeling brief: read consistency across a change of primary

Target: `tube/brief_full_text_search` at 209424fc (master). Question: can a
replica serve stale data, or fail to serve data it should have found?

## Mechanisms

| mechanism | source |
|---|---|
| Shard config (term, primary, in-sync), changed only by CAS, term+1 | `records.go` `ShardCfg`, `With*` |
| Primary commit: every in-sync backup of the cached config acked in the term | `replication.go` `waitInSync`, `processBatch` |
| Shrink and join by the primary's own CAS | `replication.go` `shrink`, `tryJoin` |
| Backup side: refuses older terms, resyncs on a newer one | `replication.go` `handleReplicate`, `shard.go` `Resync` |
| Controller: failover of a dead primary, drop of a dead backup, drain failover of a LIVE primary, move flip | `planner.go` (`ActFailover` at 159 and 413, `ActDrop`, move flip), `controller.go` `apply` |
| Read authority: primary by membership lease, backup by read lease | `replication.go` `ServesReads`, `ServesPrimaryReads`, `ReadCommitted`; `leases.go` |
| New primary's fence: `leaseBound` after promotion, for members out of sync | `replication.go` `startPrimaryLocked`, `leases.go` `leaseBlockersLocked` |
| Read entry points | `node.go` `handle`: `esscan` (ServesReads), `get` (ServesPrimaryReads + ReadCommitted), `espit` (`es_scan.go` `esPitShard`) |
| Full copy by pages or files | `replication.go` `fullCopy`, `fileCopy`; `shard.go` `ResetForCopy`, `InstallDocs`, `FinishCopy` |

## Properties

- **NoStaleRead**: a replica that answers a read holds every write acknowledged
  to a client.
- **AckedOnInSync**: every in-sync replica of the record holds every
  acknowledged write (so any of them may be made primary).
- Found-what-it-should: a read is refused (retried elsewhere) rather than
  answered from a replica without authority; a replica with authority is not
  refused for ever (liveness, checked by tests only).

## Assumptions

- Clock rates differ by less than the 10% folded into `leaseBound`.
- The control plane (Tube) is linearizable; CAS answers can be lost or late.
- Stores are durable across restart (the in-memory and async-durability modes
  are outside the proof; candidate F5).
- The network can drop, delay and partition; nodes crash and restart.

## Scenarios to model and to reproduce

F1 deposed live primary still reads; F2 move flip strands leased backups;
F3 zero-op batch answered without authority; F6 PIT open without authority;
F8 join CAS answer lost; F9 primary not demoted by a higher term. Outside the
handoff model, by code review and tests: F4 fuzzy page copy, F5 same-term
restart with lost ops, F7 coordinator retry of an applied write. Details in
NOTES.md.

## Models

- `tla/BriefHandoffLease.tla`: timed, one shard, a switch per rule, the design
  as first built and the corrected one. Configs `BriefHandoffLease_*.cfg`.
- `proof/`: Lean 4 proof of the corrected rules, unbounded.
- Existing: `tla/BriefReplication.tla` (oplog, resync), `tla/BriefReadLease.tla`
  (one primary for ever), `tla/BriefPlacement.tla`.

Excluded: trace validation; the op log in the handoff model; split, snapshot
and index-block interplay.
