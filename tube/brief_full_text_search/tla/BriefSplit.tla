------------------------------ MODULE BriefSplit ------------------------------
(***************************************************************************)
(* Brief: seeding a split's children from a write-blocked parent shard     *)
(* (SPLIT_DESIGN.md, DETAILED_DESIGN 20.9).                                *)
(*                                                                         *)
(* The parent shard's replication is BriefReplication, unchanged, with    *)
(* the write block (Blocks = TRUE): this module INSTANCEs it and adds the *)
(* split's seeder.                                                         *)
(*                                                                         *)
(*  - child: the ids the split has written into the children. The        *)
(*    children are written through their own primaries' ordinary write    *)
(*    path (an op is acked only when every child in-sync replica has it), *)
(*    so their replication is BriefReplication again and is not repeated *)
(*    here: child is the children's acknowledged content.                 *)
(*  - Seed(p): the seeder RPC on node p reads p's document store (its log) *)
(*    and writes every doc into the children (create-if-absent, so a      *)
(*    retry after a failure only adds what an earlier attempt missed:     *)
(*    child grows by union). The seeder may run on a node whose view is   *)
(*    stale, and may run more than once, on different nodes, as failovers *)
(*    move the parent's primary.                                          *)
(*                                                                         *)
(* SeedGuard selects what the seeder checks on p before it reads:         *)
(*   "blocked"  : p believes it is the primary, its config is blocked,   *)
(*                and the block has been confirmed (the split request    *)
(*                confirms the block first). The naive design.           *)
(*   "committed": also p's global checkpoint has reached its LCP: every  *)
(*                op p holds is on every member of its in-sync set at its *)
(*                term. The Brief design (the code calls advanceGCP and  *)
(*                waits for GCP = LCP).                                   *)
(*                                                                         *)
(* Properties:                                                             *)
(*   ChildHasAcked  : once seeded, every acked parent write is in the     *)
(*                    children.                                           *)
(*   ChildNoPhantom : every id in the children is in the parent primary's *)
(*                    log: the children never hold a write the parent     *)
(*                    lost (an unacked op that a failover rolled back).   *)
(* Together: the children hold exactly the parent's final documents.      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Nodes, MaxOps, MaxTerm, MaxMsgs, AtomicResync, LeaseFencing,
          FileCopy, PageFloorAtLCP, Src, Dst, Blocks, ImageRegress,
          SeedGuard

VARIABLES rec, view, alive, log, knownTerm, syncedTerm, gcpOf, match,
          acked, msgs, nextId, low, confirmed, lateFrom, mem,
          child, seeded

R == INSTANCE BriefReplication

repVars == <<rec, view, alive, log, knownTerm, syncedTerm, gcpOf, match,
             acked, msgs, nextId, low, confirmed, lateFrom, mem>>
vars == <<repVars, child, seeded>>

Init == R!Init /\ child = {} /\ seeded = FALSE

Seed(p) ==
  /\ confirmed
  /\ R!IsPrimary(p)
  /\ view[p].blocked
  /\ SeedGuard = "committed" => gcpOf[p] = Len(log[p])
  /\ child' = child \cup R!Ids(log[p])
  /\ seeded' = TRUE
  /\ UNCHANGED repVars

Next ==
  \/ R!Next /\ UNCHANGED <<child, seeded>>
  \/ \E p \in Nodes : Seed(p)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK == R!TypeOK /\ child \subseteq 1..MaxOps

ChildHasAcked == seeded => acked \subseteq child

ChildNoPhantom == child \subseteq R!Ids(log[rec.primary])

\* the parent's own guarantees still hold
NoAckedLoss == R!NoAckedLoss
NoAckAfterBlock == R!NoAckAfterBlock

Symm == Permutations(Nodes)
=============================================================================
