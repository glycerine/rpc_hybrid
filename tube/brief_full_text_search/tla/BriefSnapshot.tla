---------------------------- MODULE BriefSnapshot ----------------------------
(***************************************************************************)
(* The shard capture of a Brief snapshot (DETAILED_DESIGN §21.3) and its   *)
(* restore (§21.7).                                                        *)
(*                                                                         *)
(* One shard primary: a store of keys, an op log whose entries carry the   *)
(* before-image of the key, LCP = Len(log), and a GCP that trails it (an   *)
(* op is acked only once GCP covers it).  The op log is the full history   *)
(* (a ghost); `low` is the truncation floor the reader sees.               *)
(*                                                                         *)
(* The snapshot opens at S = the primary's LCP and pins the log above S.  Then, one key  *)
(* per page in key order, it reads the key's current value and then the   *)
(* ops (S, LCP]: a key touched above S gets the before-image of its        *)
(* earliest such op.  A generation change (rollback of the uncommitted     *)
(* suffix after a term change) or a truncated log fails the snapshot.      *)
(*                                                                         *)
(* Restore makes the target exactly the snapshot (a fresh index).          *)
(*                                                                         *)
(* Bug switches: OpsBeforePage reads the op log before the page; NoPin     *)
(* lets truncation pass the pin and reads what is left; NoGenCheck skips   *)
(* the generation (term) check; OpenAtGCP opens at the primary's own GCP, *)
(* which lags after a failover; MergeRestore writes the snapshot over the         *)
(* target's existing docs.                                                 *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS NK,            \* number of keys (one page each, in id order 1..NK)
          NV,            \* number of document values
          MaxOps,        \* bound on writes
          MaxRollbacks,  \* bound on term changes
          OpsBeforePage, NoPin, NoGenCheck, MergeRestore, OpenAtGCP

Keys   == 1..NK
KeySeq == [j \in 1..NK |-> j]
N      == NK
Vals   == 1..NV
None   == 0            \* absent (deleted / never written)

VARIABLES log,       \* <<[key, val, prev]>>, full history (ghost)
          store,     \* the primary's current docs
          gcp,       \* global checkpoint: ops 1..gcp are committed and acked
          kgcp,      \* the primary's own GCP: after a failover it can lag gcp
          low,       \* lowest op the reader can still read
          gen,       \* store generation (bumped by a rollback)
          rolls,     \* rollbacks so far
          sp,        \* snapshot: "idle" | "page" | "ops" | "done" | "failed"
          S,         \* the snapshot point
          g0,        \* generation at open
          i,         \* page cursor (index into KeySeq)
          pv,        \* value read by the page (correct order)
          corr,      \* correction read before the page (OpsBeforePage)
          snap,      \* the snapshot's content
          ackedAtOpen, \* ops acked when the snapshot opened
          want,      \* ghost: the shard's docs at S, taken at open
          tgt,       \* restore target's docs
          restored

vars == <<log, store, gcp, kgcp, low, gen, rolls, sp, S, g0, i, pv, corr, snap, ackedAtOpen, want, tgt, restored>>

Max(T) == CHOOSE x \in T : \A y \in T : y <= x
Min(T) == CHOOSE x \in T : \A y \in T : x <= y

\* the docs after applying ops 1..n
StateUpTo(n) == [k \in Keys |->
                   LET idx == {j \in 1..n : log[j].key = k}
                   IN IF idx = {} THEN None ELSE log[Max(idx)].val]

\* what the reader learns from the ops above S that it can read now, for key k:
\* <<touched, before-image of the earliest>>
Correction(k) ==
  LET from == IF NoPin THEN Max({S + 1, low}) ELSE S + 1
      idx  == {j \in from..Len(log) : log[j].key = k}
  IN IF idx = {} THEN <<FALSE, None>> ELSE <<TRUE, log[Min(idx)].prev>>

Init ==
  /\ log = <<>>
  /\ store = [k \in Keys |-> None]
  /\ gcp = 0
  /\ kgcp = 0
  /\ low = 1
  /\ gen = 0
  /\ rolls = 0
  /\ sp = "idle"
  /\ S = 0
  /\ g0 = 0
  /\ i = 1
  /\ pv = None
  /\ corr = <<FALSE, None>>
  /\ snap = [k \in Keys |-> None]
  /\ ackedAtOpen = {}
  /\ want = [k \in Keys |-> None]
  /\ tgt = [k \in Keys |-> CHOOSE v \in Vals : TRUE]   \* leftovers in the target
  /\ restored = FALSE

---------------------------------------------------------------------------
\* the shard

Write(k, v) ==
  /\ Len(log) < MaxOps
  /\ log' = Append(log, [key |-> k, val |-> v, prev |-> store[k]])
  /\ store' = [store EXCEPT ![k] = v]
  /\ UNCHANGED <<gcp, kgcp, low, gen, rolls, sp, S, g0, i, pv, corr, snap, ackedAtOpen, want, tgt, restored>>

Commit ==
  /\ gcp < Len(log)
  /\ gcp' = gcp + 1
  /\ kgcp' = gcp + 1
  /\ UNCHANGED <<log, store, low, gen, rolls, sp, S, g0, i, pv, corr, snap, ackedAtOpen, want, tgt, restored>>

\* op-log truncation: never above GCP; never above the pin while a session is open
Truncate ==
  /\ low <= gcp
  /\ NoPin \/ sp \notin {"page", "ops"} \/ low <= S
  /\ low' = low + 1
  /\ UNCHANGED <<log, store, gcp, kgcp, gen, rolls, sp, S, g0, i, pv, corr, snap, ackedAtOpen, want, tgt, restored>>

\* a term change: the new primary's log ends at GCP; the uncommitted suffix
\* is rolled back and the store generation changes
Rollback ==
  /\ rolls < MaxRollbacks
  /\ gcp < Len(log)
  /\ log' = SubSeq(log, 1, gcp)
  /\ store' = StateUpTo(gcp)
  /\ gen' = gen + 1
  /\ rolls' = rolls + 1
  /\ kgcp' \in 0..gcp      \* the new primary may not yet know the old one's GCP
  /\ UNCHANGED <<gcp, low, sp, S, g0, i, pv, corr, snap, ackedAtOpen, want, tgt, restored>>

---------------------------------------------------------------------------
\* the snapshot session

Open ==
  /\ sp = "idle"
  /\ sp' = IF OpsBeforePage THEN "ops" ELSE "page"
  /\ S' = IF OpenAtGCP THEN kgcp ELSE Len(log)   \* S = the primary's LCP
  /\ g0' = gen
  /\ ackedAtOpen' = 1..gcp
  /\ want' = StateUpTo(S')
  /\ UNCHANGED <<log, store, gcp, kgcp, low, gen, rolls, i, pv, corr, snap, tgt, restored>>

Fail == /\ sp' = "failed"
        /\ UNCHANGED <<log, store, gcp, kgcp, low, gen, rolls, S, g0, i, pv, corr, snap, ackedAtOpen, want, tgt, restored>>

\* the reader refuses when it can no longer see every op above S
Truncated == ~NoPin /\ low > S + 1
GenMoved  == ~NoGenCheck /\ gen # g0

Finish(k, val) ==
  /\ snap' = [snap EXCEPT ![k] = val]
  /\ i' = i + 1
  /\ sp' = IF i = N THEN "done" ELSE IF OpsBeforePage THEN "ops" ELSE "page"

\* correct order: page, then ops
ReadPage ==
  /\ sp = "page"
  /\ IF OpsBeforePage
       THEN /\ Finish(KeySeq[i], IF corr[1] THEN corr[2] ELSE store[KeySeq[i]])
            /\ UNCHANGED pv
       ELSE /\ pv' = store[KeySeq[i]]
            /\ sp' = "ops"
            /\ UNCHANGED <<i, snap>>
  /\ UNCHANGED <<log, store, gcp, kgcp, low, gen, rolls, S, g0, corr, ackedAtOpen, want, tgt, restored>>

ReadOps ==
  /\ sp = "ops"
  /\ IF Truncated \/ GenMoved
       THEN Fail
       ELSE IF OpsBeforePage
         THEN /\ corr' = Correction(KeySeq[i])
              /\ sp' = "page"
              /\ UNCHANGED <<log, store, gcp, kgcp, low, gen, rolls, S, g0, i, pv, snap, ackedAtOpen, want, tgt, restored>>
         ELSE LET c == Correction(KeySeq[i])
              IN /\ Finish(KeySeq[i], IF c[1] THEN c[2] ELSE pv)
                 /\ UNCHANGED <<log, store, gcp, kgcp, low, gen, rolls, S, g0, pv, corr, ackedAtOpen, want, tgt, restored>>

\* (OpsBeforePage: the generation is checked when the ops are read; the
\* page read that follows can still see a rolled-back write, which the
\* bug config exposes as well)

Restore ==
  /\ sp = "done"
  /\ ~restored
  /\ tgt' = IF MergeRestore
              THEN [k \in Keys |-> IF snap[k] # None THEN snap[k] ELSE tgt[k]]
              ELSE snap
  /\ restored' = TRUE
  /\ UNCHANGED <<log, store, gcp, kgcp, low, gen, rolls, sp, S, g0, i, pv, corr, snap, ackedAtOpen, want>>

Next ==
  \/ \E k \in Keys, v \in Vals \cup {None} : Write(k, v)
  \/ Commit
  \/ Truncate
  \/ Rollback
  \/ Open
  \/ ReadPage
  \/ ReadOps
  \/ Restore

Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------
\* properties

TypeOK ==
  /\ gcp <= Len(log)
  /\ sp \in {"idle", "page", "ops", "done", "failed"}

\* a finished snapshot is exactly the shard's state at S
SnapshotIsStateAtS == sp = "done" => snap = want

\* every op acked before the snapshot opened is at or below its point
AckedInSnapshot == sp \in {"page", "ops", "done"} => \A j \in ackedAtOpen : j <= S

\* restore neither resurrects a doc absent from the snapshot nor keeps a leftover
RestoreExact == restored => tgt = snap

\* sanity: the correct protocol can finish (TLC reports this as violated)
NeverDone == sp # "done"
=============================================================================
