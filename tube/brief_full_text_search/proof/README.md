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
