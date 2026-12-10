# Lean proof: no stale read across a change of primary

Lean 4 (v4.36.0, core only, no Mathlib). Build and check with

    lake build

No `sorry`, no axiom beyond Lean's own (`propext`, `Classical.choice`,
`Quot.sound`).

## What is proved

For any set of nodes, any number of writes and terms, and any times
(`Brief/Safety.lean`), in every reachable state:

- `no_stale_read`: a node that serves reads holds every write
  acknowledged to a client. A node serves reads as a leading primary with
  read authority, or as the holder of a read lease.
- `acked_in_sync`: every in-sync replica of the control-plane record holds
  every acknowledged write. So the controller may name any in-sync replica
  the next primary and no acknowledged write is lost.
- `primary_complete`: the record's primary holds every acknowledged
  write, before it has loaded the record or has read authority.

`Brief/Witness.lean` shows the rules are not vacuous: a run in which a
write is acknowledged and then the primary and a backup both serve reads.

## The model (`Brief/Model.lean`)

One shard. The control plane holds its config: term, primary, in-sync
set. Every change bumps the term. Nodes act on a cached view of it. A
write is a number; `holds n` is the set of writes in node `n`'s store.
Time is a natural number that only moves forward.

| step | what it is | in the code |
|---|---|---|
| `tick` | time passes | |
| `write p` | a leading primary applies a new write | `ApplyPrimary` |
| `frame p b` | backup `b` takes a frame from `p`: it adopts `p`'s writes, `p` learns it | `handleReplicate`, the pumps |
| `grant p b` | a frame that also grants `b` a read lease | `grantLocked`, `takeLease` |
| `commit p w` | `p` acknowledges `w` to the client | `waitInSync` returning in `processBatch` |
| `want p b` | `p` starts counting `b`, which just answered, as in sync | `tryJoin`, before its CAS |
| `join p b` | `p`'s CAS adds `b` to the in-sync set | `tryJoin` |
| `control c` | any other change of the record | the controller's failover, drain, move flip, drop; a primary's `shrink` |
| `refresh n` | `n` loads the record | `SetConfig` |
| `restart n` | `n` restarts | |

`control` asks nothing of anyone: the new primary must come from the
in-sync set and the in-sync set must not grow, that is all. No membership
lease, no liveness, no consent of the old primary. The safety proved here
does not rest on when the controller acts.

A primary's own CAS (`join`, or a shrink through `control`) changes only
the record. The primary learns the outcome when it next loads the record:
an answer that is lost, or late, is the normal case in the model.

## The rules the proof needs

`p` *leads* when it is the primary of its view and has seen no newer term.
The backups `p` *needs* are the in-sync set of its view plus those it is
joining.

1. **Demote on a newer term.** Only a leading primary applies,
   acknowledges, sends frames or serves reads (`Leads`).
2. **Commit rule** (PacificA). `p` acknowledges `w` only when every backup
   it needs took `w` in a frame of `p`'s current view (`commit`).
3. **Join pending.** `p` counts `b` among the backups it needs from before
   it sends the join CAS (`want`), until it loads a newer record, and
   starts to count it only when `b` answered a frame of `p`'s view less
   than `B` ago. The CAS may then take effect at any time.
4. **Read authority.** `p` serves reads only while every backup it needs
   took a frame of `p`'s current view less than `B` ago (`Auth`).
5. **Leases need authority.** `p` grants a read lease only then, only to
   an in-sync backup, and only `B` from that backup's previous answer
   (`grant`).
6. **Fence.** `p` acknowledges nothing before `2B` after the last frame
   it took itself, or after it restarted (`commit`: `lastAccept p + 2B ≤
   now`).
7. **Join.** `p`'s CAS adds `b` to the in-sync set only if `p` counts `b`
   already (rule 3) and `b` holds all of `p`'s writes (`join`).
8. **Lease memory.** `p` acknowledges `w` without a backup it does not
   need only if that backup took `w`, or every lease `p` granted it has
   run out (`commit`: `leaseEnd`).

Why they suffice, in one paragraph. A new primary `q` was in sync in the
old primary `p`'s term or was joined later by a primary that was; either
way `q` took its last frame no earlier than some backup `x` that `p`
needs last took a frame from `p` (`Inv.late`, `Inv.fence`), and `x` has
seen a newer term, so it takes no more of `p`'s frames. `p`'s authority
therefore ends within `B` of `q`'s last frame, and any lease `p` granted
while it had authority ends within `2B` of it. `q` acknowledges nothing
before then. Rule 3 keeps the backups `p` needs a superset of the record's
in-sync set, so "the next primary is someone `p` needs" stays true when a
CAS answer is lost. Its freshness test covers the leases `p` granted
before it counted `b`: they end within `B`, and `b`, should it be the next
primary, waits `2B` from a frame it took less than `B` ago
(`Inv.want_bound`); after that `p` has no authority without `b`. Rule 8 covers the leases a primary granted to a backup
it later dropped itself.

`B` is a real-time bound. The code measures a lease of `L` on the
holder's clock and waits `L + L/10 + 1ms` on the waiter's, which is `B`
as long as clock rates differ by less than a few percent.

## What the model leaves out

- **The oplog.** Writes here are a set, and a frame copies the primary's
  whole set. Sequence numbers, resync and rollback, truncation, the page
  and file copies are the subject of `../tla/BriefReplication.tla`, which
  TLC checks on small instances. What the proof takes from them is that
  a replica that took a frame holds what the frame's sender held. The
  code keeps that true of a copy by pages, which is read while the giver
  writes, by ending it at an exact log position and by refusing frames
  of another try (`../DETAILED_DESIGN.md` §7.3b, `TestHandoff_PageCopy*`,
  `TestFileCopy_LateEndOfEarlierTryIsRefused`).
- **A frame is one atomic call.** A frame delivered late carries an older,
  smaller set of the same primary's writes; the primary records the time
  it *sent* a frame, which is no later than when the backup took it, so
  the code is more careful than the model.
- **Stores are durable.** A node keeps its store and the newest term it
  saw across a restart. An in-memory node that restarts empty is a
  different node as far as this proof goes. With async durability a
  crash loses the commits a store had not synced; the code then takes
  the replica out of the in-sync set before it acts as a member of it
  (`../lostops.go`, `TestHandoff_*RestartsWithoutItsLastWrites`), so the
  record never counts on a store that lost ops, unless it is the last
  one in sync.
- **One shard**, and no index blocks, snapshots or splits.
- **Liveness.** Nothing here says a write is ever acknowledged or a read
  ever served.

## The TLA+ twin

`../tla/BriefHandoffLease.tla` is the same model with switches for each
rule, and with the design as first built. TLC finds a stale read in the
first design as soon as the controller deposes a live primary, shows that
each rule above is needed, and checks the invariant of `Brief/Inv.lean` on
small instances of the corrected rules.

## Files

- `Brief/Model.lean`: state, steps, reachable states.
- `Brief/Inv.lean`: the invariant.
- `Brief/Lemmas.lean`: facts that follow from it in one state (`Inv.fence`).
- `Brief/Steps*.lean`: each step preserves it.
- `Brief/Safety.lean`: the theorems.
- `Brief/Witness.lean`: a run with reads after an acknowledged write.
- `Brief/Requests.lean`: the second proof, below, in one file.

# Lean proof: a write sent again is applied once

`Brief/Requests.lean`. The design is in `../DETAILED_DESIGN.md` §7.3c and
the header of `../requests.go`: a coordinator names each write by its
client id and a serial number, every try carries the name, and a replica
keeps an entry (the name, with the op's answer) for each named op in its
log.

## What is proved

For any number of replicas, clients and requests, in every reachable
state:

- `applied_once`: a request that a replica takes for new has no op in
  that replica's log: not one it still has the entry of, and not one
  whose entry it has dropped. A replica takes a request for new when it
  has no entry for it, the request's token is not under what the replica
  has forgotten (`low ≤ since + 1`), and its serial is not under the
  client's stored floor. A log is a map from requests to positions, so
  this is what keeps a request at one position in it.
- `answer_is_true`: a request a replica has an entry for has its op in
  that replica's log. So the answer "applied before" is never given for
  a write that was rolled back.
- `floor_spares_open`: a replica's stored floor for a client is at or
  below every request the client is still sending. The floor refuses
  only stray tries.
- `committed_after_token`: a request's op is committed at a position
  above its token.
- `witness`: the rules are not empty. A request is applied by one
  replica, committed, and taken by a second; both then have its entry.

## The model

One shard incarnation. A replica is its log (`app`: the position of
each request's op; `len` is the LCP), its GCP, its mark `low`
(`ShardMeta.ReqLow`), its entries (`ent`: the names in the `q/`
records), and per client a floor and the position of its last op
(`floor`, `last`: the `c/` record). What the replicas share is the committed history (`com`,
`clen`) and what the clients have done: the requests made, each with
its token (`since`), and the requests settled.

| step | what it is | in the code |
|---|---|---|
| `create c t` | a client names a request; its token `t` is a committed position | `writeNames.begin` |
| `settle i` | the client stops sending `i` | `writeNames.end` |
| `apply r i f` | a try of `i`, however old, carrying a floor `f` the client has had, reaches a replica that takes it for new | `ApplyBatches`, `plan`, `keepName` |
| `commit r i` | the committed history grows by the next op of a log that extends it | `waitInSync` returning in `processBatch` |
| `learn r k` | a replica learns that its log is committed up to `k` | `advanceGCP`, `ApplyReplica`'s GCP |
| `truncate r k` | a replica rolls back the ops above `k`, and their entries | `rollbackAbove`, `dropName` |
| `install r src i` | a replica takes the next op of another's log, with its name and floor | `ApplyReplica`, `writeOp` |
| `reset r src` | a replica is made anew from another's documents as of its GCP: no entry, `low = GCP + 1` | a copy by pages whose end frame brings no names, `FinishCopy` with `reqLow` 0 |
| `clone r src` | a replica is made anew from another's whole store | a copy by files, `InstallDocStore`; a copy by pages, which ends with the giver's names and `ReqLow` as of the LCP it ends at (`Shard.Names`, `FinishCopy`). Its taker keeps the giver's GCP of the copy's beginning: a `learn` to that lower position after the `clone` |
| `trim r h` | a replica forgets the clients whose last op is under `h`, for an `h` no higher than its GCP + 1, and raises `low` to `h` | `trimWriters` |
| `wipe r` | a replica is emptied | `ResetForCopy` |

A client's request that carries an Idempotency-Key (`idempotency.go`)
is a client of the model like a coordinator: its client id is the one
its record holds, `create` is the making of the record's token for a
shard (a committed position, asked of the shard before the record that
holds it is written), and every arrival's try at any node is an
`apply`. It never settles its request, so its floor stays at its first
serial. The model does not have the record; what the code owes it is
that no write goes to a shard before the record holds the token for it.

The model does not say who is the primary. Any replica may apply a
request at any time, roll back to any point, and take ops from any
other whose log extends its own. So the theorems hold whatever the
terms, leases and the controller do, and they are about one replica's
log; that the logs agree where they are committed is the business of
`../tla/BriefReplication.tla`.

## The rules the proof needs

Each of these is a hypothesis of a step or a field of the invariant
(`GInv`, `RInv`). Without any one of them the invariant is not kept, and
the TLA+ twin has the run that shows it.

1. **The token is committed when the request is named** (`create`:
   `t ≤ clen`). With a token that is only a position in some log, the
   request can be committed at or under its token, in another log, and
   a replica copied from that one takes it again (`_TokenAnywhere`).
2. **A request with no entry and a token under `low - 1` is refused**
   (`Takes`). Without it, a replica filled by a copy of documents, or
   one that has forgotten a client, applies a request a second time
   (`_NoSince`).
3. **A request with no entry and a serial under the stored floor is
   refused** (`Takes`). Without it, a stray try is applied again after
   the floor dropped its entry (`_NoFloor`).
4. **A rolled-back op takes its entry with it** (`trunc`). Without it
   `answer_is_true` fails: a write is answered as applied, and it is in
   no log (`_NoUndo`).
5. **A replica forgets only under its GCP + 1, and a copy of documents
   sets `low` to the giver's GCP + 1** (`trim`, `fresh`). Above its GCP
   a replica's log need not be the committed history, and an op there
   can sit at or under its request's token: a replica that forgets
   there then passes the request by its token (`_TrimAhead`). A copy
   that leaves `low` where it was passes every request the documents
   came from (`_NoCopyLow`).

The floor the client sends must be a fact about the client
(`IsFloor`: every serial under it that was made is settled, and none
under it is yet to be made). `floor_fact` and `opf_fact` carry it
through replication, and a floor is never undone, also not by a
rollback.

## What the model leaves out

- **Who may answer.** An entry is evidence that the op is in this
  replica's log, not that it is committed. The code answers from an
  entry only once all that is applied on the primary is committed in
  its term, and with read authority: the first proof's subject.
- **Batches.** In the model each write is a request. In the code a
  request is several writes, numbered from its first serial; they have
  one token and one floor, and a refusal is of all of them. The code
  compares a floor with a request's first serial, where the model
  compares it with the write's own: a replica drops what it keeps of a
  request that begins under a floor, and refuses a write with no name
  of such a request. For the floors a coordinator sends the two say the
  same of every write it has named: a floor is the first serial of one
  of its requests, or its next serial, so no request has writes on
  both sides of it. For any other floor the code drops more and refuses
  more, and what it drops it refuses.
- **Naming a write anew.** After a refusal the coordinator gives the
  write a new name if no try of the old one can have been applied. To
  the model that is a new request; that the old name was never applied
  is the coordinator's argument (every try it sent was answered with an
  error that says so), not the model's.
- **Other incarnations.** A token names the shard incarnation it is a
  seq of, and one of another incarnation is refused.
- **Crashes that lose commits.** A store with async durability goes
  back, in a crash, to an earlier state of itself, entries and floors
  together (they are written in the op's transaction). `RInv.mono`
  shows that an earlier state of a replica still satisfies the
  invariant later, so the step would keep it, but it is not among the
  steps. Such a replica leaves the in-sync set before it acts
  (`../lostops.go`).
- **Liveness.** Nothing here says a request is ever answered. A
  refusal gives the client a token at the replica's GCP, which is at or
  above `low - 1` (`trim` and `fresh` keep `low ≤ GCP + 1`), so the next
  name is not refused for its token by that replica.

## The TLA+ twin

`../tla/BriefRequestIds.tla` is the same model with a switch for each
rule. `BriefRequestIds_RulesSmall.cfg` (2 replicas, 1 client, 2
requests) passes `NoDup`, `DupIsReal`, `FloorIsFact` and `Inductive`
(the invariant above) in a complete run. `_NoSince`, `_NoFloor`,
`_NoCopyLow`, `_TrimAhead` and `_TokenAnywhere` each turn one rule off
and violate `NoDup`; `_NoUndo` violates `DupIsReal`. `_Reach` and
`_ReachForget` show that a second try is answered from an entry, and
that a client is forgotten, in reachable states.
