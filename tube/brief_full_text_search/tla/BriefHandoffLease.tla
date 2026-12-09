--------------------------- MODULE BriefHandoffLease ---------------------------
(***************************************************************************)
(* Who may serve reads across a change of primary (leases.go,             *)
(* replication.go ServesReads / ServesPrimaryReads / ReadCommitted,       *)
(* DETAILED_DESIGN 7.3a), with time.                                      *)
(*                                                                         *)
(* BriefReadLease has one primary for ever. Here the record changes:      *)
(* the controller fails a primary over (its membership lease expired),    *)
(* or deposes a LIVE one (a drain's failover, a move's flip: Planned),    *)
(* drops backups, and primaries shrink and join. Nodes act on a cached    *)
(* view of the record, also after their own CAS, and may restart.         *)
(*                                                                         *)
(* A frame is one call: the backup takes it (if its term is not older     *)
(* than one the backup has seen), adopts the primary's writes, and the    *)
(* primary learns it at once. What can be stale is a node's view, and     *)
(* how long ago a backup last answered. holds[n] is the set of writes n   *)
(* has; the oplog (sequence numbers, resync, truncation) is               *)
(* BriefReplication's subject.                                            *)
(*                                                                         *)
(* The design as first built (Fence = "members", the other rules FALSE):  *)
(* a primary serves reads while it is primary in its view and holds its   *)
(* membership lease; a new primary waits B after its promotion before     *)
(* acknowledging a write that a member outside the in-sync set lacks.     *)
(* That is sound only if a primary is deposed after its membership lease  *)
(* expired, for good. TLC finds a stale read as soon as the controller    *)
(* deposes a live primary (Planned), or a lease comes back (Flap).        *)
(*                                                                         *)
(* The corrected rules (proof/Brief/Safety.lean proves them sound for     *)
(* any number of nodes, writes and terms, and any times):                 *)
(*  DemoteOnTerm     a primary that has seen a newer term stops acting;   *)
(*  PrimaryLease     a primary serves reads only while every backup it    *)
(*                   needs has taken a frame of its view less than B ago  *)
(*                   (Authority);                                         *)
(*  GrantNeedsLease  it grants a backup a read lease only then;           *)
(*  Fence="lastAccept" a new primary acknowledges no write before         *)
(*                   FenceMult*B (2B) after the last frame it took        *)
(*                   itself, or after it restarted;                       *)
(*  JoinPending      it counts a backup as needed (for acknowledgements   *)
(*                   and for Authority) from before it sends the join     *)
(*                   CAS: the CAS may land at any later time, and the     *)
(*                   primary learns the outcome only when it next loads   *)
(*                   the record;                                          *)
(*  FreshJoin        it starts to count a backup (without JoinPending:    *)
(*                   it joins it) only if that backup took a frame less   *)
(*                   than B ago.                                          *)
(* Each rule is needed: the configs that drop one find a stale read or a  *)
(* lost write.                                                            *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Nodes, MaxWrites, MaxTime, MaxTerm, B,
          Planned,          \* the controller may depose a live primary, and drop a live backup
          Expiry,           \* membership leases may expire
          Flap,             \* an expired membership lease may come back
          MaxRestarts,      \* how many times nodes may restart, in all
          AtomicJoin,       \* a primary learns the outcome of its join CAS at once
          DemoteOnTerm, PrimaryLease, Fence, FenceMult, GrantNeedsLease, FreshJoin,
          JoinPending

ASSUME Fence \in {"members", "lastAccept"}

VARIABLES
    now,        \* real time
    rec,        \* the shard's config in the control plane
    view,       \* view[n]: n's cached copy of rec
    known,      \* known[n]: highest term n has seen (it refuses frames of older terms)
    holds,      \* holds[n]: the writes n has
    acked,      \* writes acknowledged to a client
    nextW,
    ackT,       \* ackT[p][b]: when b last took a frame of p's view (0: never)
    ackd,       \* ackd[p][b]: the writes b held then
    lastAccept, \* lastAccept[b]: when b last took a frame, or restarted
    fence,      \* fence[p]: see Commit
    readUntil,  \* readUntil[b]: b's read lease
    leaseEnd,   \* leaseEnd[p][b]: p's bound on the leases it granted b
    expired,    \* nodes whose membership lease has expired
    want,       \* want[p]: the backups p is joining
    restarts,   \* restarts so far
    \* history, for the invariants only
    hist,       \* hist[t]: the record of term t
    ackTerm,    \* ackTerm[w]: the term of the view w was acknowledged in
    lt          \* lt[b]: the term of the view that last granted b a lease

vars == <<now, rec, view, known, holds, acked, nextW, ackT, ackd, lastAccept,
          fence, readUntil, leaseEnd, expired, want, restarts, hist, ackTerm, lt>>

Max(a, b) == IF a > b THEN a ELSE b
Zero == [n \in Nodes |-> 0]
None == [n \in Nodes |-> {}]

PV(p) == view[p].primary = p

\* p leads: it is the primary of its view, holds its membership lease
\* and (DemoteOnTerm) has seen no newer term.
Leads(p) == p \notin expired /\ PV(p) /\ (DemoteOnTerm => view[p].term = known[p])

\* the backups p needs: the in-sync set of its view, and those it is joining
Needs(p) == (view[p].inSync \cup (IF JoinPending THEN want[p] ELSE {})) \ {p}

\* every backup p needs took a frame of its view less than B ago
Authority(p) == \A b \in Needs(p) : ackT[p][b] > 0 /\ now < ackT[p][b] + B

PrimaryServes(p) == Leads(p) /\ (PrimaryLease => Authority(p))

\* a backup serves on its read lease: ServesReads does not ask for its
\* membership lease
BackupServes(b) == ~PV(b) /\ b \in view[b].inSync /\ now < readUntil[b]

Init ==
    \E p \in Nodes :
      LET c == [term |-> 1, primary |-> p, inSync |-> Nodes, mem |-> Nodes] IN
      /\ rec = c
      /\ view = [n \in Nodes |-> c]
      /\ hist = [t \in 1..MaxTerm |-> c]
      /\ now = 1
      /\ known = [n \in Nodes |-> 1]
      /\ holds = None /\ acked = {} /\ nextW = 1
      /\ ackT = [n \in Nodes |-> Zero] /\ ackd = [n \in Nodes |-> None]
      /\ lastAccept = Zero /\ fence = Zero /\ readUntil = Zero
      /\ leaseEnd = [n \in Nodes |-> Zero]
      /\ expired = {} /\ want = None /\ restarts = 0
      /\ ackTerm = [w \in 1..MaxWrites |-> 0] /\ lt = Zero

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<rec, view, known, holds, acked, nextW, ackT, ackd, lastAccept,
                   fence, readUntil, leaseEnd, expired, want, restarts, hist, ackTerm, lt>>

\* ApplyPrimary refuses a term older than one the shard has seen
Write(p) ==
    /\ Leads(p) /\ view[p].term = known[p] /\ nextW <= MaxWrites
    /\ holds' = [holds EXCEPT ![p] = @ \cup {nextW}]
    /\ nextW' = nextW + 1
    /\ UNCHANGED <<now, rec, view, known, acked, ackT, ackd, lastAccept,
                   fence, readUntil, leaseEnd, expired, want, restarts, hist, ackTerm, lt>>

\* p sends b a frame, and b takes it. With grant, the frame echoes the
\* stamp of b's previous answer: a read lease until then + B (grantLocked,
\* takeLease).
Frame(p, b, grant) ==
    /\ Leads(p) /\ b # p
    /\ b \in view[p].mem \cup view[p].inSync
    /\ known[b] <= view[p].term
    /\ grant => /\ b \in view[p].inSync /\ ackT[p][b] > 0
                /\ (GrantNeedsLease => Authority(p))
    /\ LET until == ackT[p][b] + B
       IN /\ known' = [known EXCEPT ![b] = view[p].term]
          /\ holds' = [holds EXCEPT ![b] = holds[p]]
          /\ lastAccept' = [lastAccept EXCEPT ![b] = now]
          /\ ackT' = [ackT EXCEPT ![p][b] = now]
          /\ ackd' = [ackd EXCEPT ![p][b] = holds[p]]
          /\ readUntil' = IF grant THEN [readUntil EXCEPT ![b] = Max(@, until)] ELSE readUntil
          /\ leaseEnd' = IF grant THEN [leaseEnd EXCEPT ![p][b] = Max(@, until)] ELSE leaseEnd
          /\ lt' = IF grant THEN [lt EXCEPT ![b] = view[p].term] ELSE lt
    /\ UNCHANGED <<now, rec, view, acked, nextW, fence, expired, want, restarts, hist, ackTerm>>

\* p acknowledges w (waitInSync): every backup it needs has it; any other
\* backup that p granted a lease has it, or that lease has run out; and
\* the fence.
Commit(p, w) ==
    /\ Leads(p) /\ w \in holds[p] \ acked
    /\ \A b \in Needs(p) : w \in ackd[p][b]
    /\ \A b \in Nodes \ (Needs(p) \cup {p}) : w \in ackd[p][b] \/ leaseEnd[p][b] <= now
    /\ IF Fence = "members"
         THEN now < fence[p] =>
                \A b \in view[p].mem \ (view[p].inSync \cup {p}) : w \in ackd[p][b]
         ELSE fence[p] <= now
    /\ acked' = acked \cup {w}
    /\ ackTerm' = [ackTerm EXCEPT ![w] = view[p].term]
    /\ UNCHANGED <<now, rec, view, known, holds, nextW, ackT, ackd, lastAccept,
                   fence, readUntil, leaseEnd, expired, want, restarts, hist, lt>>

SetRec(r) == rec' = r /\ hist' = [hist EXCEPT ![r.term] = r]

\* A primary's own CAS changes the record only: the primary learns the
\* outcome when it next loads the record (Refresh). Until then it acts on
\* its view, which a shrink leaves a superset of the record's in-sync set.
Shrink(p, b) ==
    /\ p \notin expired /\ view[p] = rec /\ rec.primary = p
    /\ b \in rec.inSync \ {p} /\ rec.term < MaxTerm
    /\ SetRec([rec EXCEPT !.term = @ + 1, !.inSync = @ \ {b}])
    /\ UNCHANGED <<now, view, known, holds, acked, nextW, ackT, ackd, lastAccept,
                   fence, readUntil, leaseEnd, expired, want, restarts, ackTerm, lt>>

\* p starts to count b as in sync, before it sends the join CAS: a
\* backup that answered a frame of its view, less than B ago
Want(p, b) ==
    /\ JoinPending /\ Leads(p) /\ b \in view[p].mem \ (view[p].inSync \cup want[p])
    /\ ackT[p][b] > 0 /\ (FreshJoin => now < ackT[p][b] + B)
    /\ want' = [want EXCEPT ![p] = @ \cup {b}]
    /\ UNCHANGED <<now, rec, view, known, holds, acked, nextW, ackT, ackd, lastAccept,
                   fence, readUntil, leaseEnd, expired, restarts, hist, ackTerm, lt>>

\* The join CAS. Its answer can be lost (tryJoin then only asks for a
\* reload): unless AtomicJoin, the primary acts on its old view until it
\* loads the record.
Join(p, b) ==
    /\ p \notin expired /\ view[p] = rec /\ rec.primary = p
    /\ b \in rec.mem \ rec.inSync /\ rec.term < MaxTerm
    /\ JoinPending => b \in want[p]
    /\ ackT[p][b] > 0 /\ ackd[p][b] = holds[p]
    /\ (FreshJoin /\ ~JoinPending) => now < ackT[p][b] + B
    /\ SetRec([rec EXCEPT !.term = @ + 1, !.inSync = @ \cup {b}])
    /\ IF AtomicJoin
         THEN /\ view' = [view EXCEPT ![p] = rec']
              /\ known' = [known EXCEPT ![p] = rec'.term]
              /\ ackT' = [ackT EXCEPT ![p] = Zero]
              /\ ackd' = [ackd EXCEPT ![p] = None]
              /\ want' = [want EXCEPT ![p] = {}]
         ELSE UNCHANGED <<view, known, ackT, ackd, want>>
    /\ UNCHANGED <<now, holds, acked, nextW, lastAccept, fence, readUntil, leaseEnd,
                   expired, restarts, ackTerm, lt>>

\* The controller names a new primary q, with in-sync set S and members M.
\* Unplanned (a failover): the old primary's lease has expired; it leaves
\* the in-sync set. Planned: a drain's failover (the old primary leaves
\* the members too) or a move's flip (S is the destination).
Handoff(q, S, M) ==
    /\ q \in rec.inSync \ {rec.primary} /\ q \notin expired
    /\ q \in S /\ S \subseteq rec.inSync /\ S \subseteq M /\ M \subseteq rec.mem
    /\ Fence = "lastAccept" => M = rec.mem   \* members only matter to the first fence
    /\ rec.term < MaxTerm
    /\ \/ rec.primary \in expired /\ S = rec.inSync \ {rec.primary} /\ M = rec.mem
       \/ Planned
    /\ SetRec([term |-> rec.term + 1, primary |-> q, inSync |-> S, mem |-> M])
    /\ UNCHANGED <<now, view, known, holds, acked, nextW, ackT, ackd, lastAccept,
                   fence, readUntil, leaseEnd, expired, want, restarts, ackTerm, lt>>

\* The controller drops a backup: its lease expired, or it is draining
\* (then it leaves the members too).
Remove(b, drained) ==
    /\ b \in rec.inSync \ {rec.primary} /\ rec.term < MaxTerm
    /\ IF drained THEN Planned /\ Fence = "members" ELSE Planned \/ b \in expired
    /\ SetRec([rec EXCEPT !.term = @ + 1, !.inSync = @ \ {b},
                          !.mem = IF drained THEN @ \ {b} ELSE @])
    /\ UNCHANGED <<now, view, known, holds, acked, nextW, ackT, ackd, lastAccept,
                   fence, readUntil, leaseEnd, expired, want, restarts, ackTerm, lt>>

\* n's fence when it finds itself primary: as first built, B after it
\* becomes primary; corrected, FenceMult*B after the last frame it took.
NewFence(n, becomes) ==
    IF rec.primary # n THEN fence
    ELSE IF Fence = "members"
         THEN IF becomes THEN [fence EXCEPT ![n] = now + B] ELSE fence
         ELSE [fence EXCEPT ![n] = Max(@, lastAccept[n] + FenceMult * B)]

\* n loads the record (SetConfig): it must hear from its backups again.
Refresh(n) ==
    /\ view[n] # rec
    /\ view' = [view EXCEPT ![n] = rec]
    /\ known' = [known EXCEPT ![n] = Max(@, rec.term)]
    /\ ackT' = [ackT EXCEPT ![n] = Zero]
    /\ ackd' = [ackd EXCEPT ![n] = None]
    /\ want' = [want EXCEPT ![n] = {}]
    /\ fence' = NewFence(n, ~PV(n))
    /\ UNCHANGED <<now, rec, holds, acked, nextW, lastAccept, readUntil, leaseEnd,
                   expired, restarts, hist, ackTerm, lt>>

\* n restarts: it keeps its store and the newest term it saw, loses the
\* rest, and loads the record. Its clock for "the last frame I took"
\* starts now.
Restart(n) ==
    /\ restarts < MaxRestarts
    /\ restarts' = restarts + 1
    /\ view' = [view EXCEPT ![n] = rec]
    /\ known' = [known EXCEPT ![n] = Max(@, rec.term)]
    /\ ackT' = [ackT EXCEPT ![n] = Zero]
    /\ ackd' = [ackd EXCEPT ![n] = None]
    /\ want' = [want EXCEPT ![n] = {}]
    /\ readUntil' = [readUntil EXCEPT ![n] = 0]
    /\ leaseEnd' = [leaseEnd EXCEPT ![n] = Zero]
    /\ lastAccept' = [lastAccept EXCEPT ![n] = now]
    /\ fence' = IF rec.primary # n THEN [fence EXCEPT ![n] = 0]
                ELSE IF Fence = "members" THEN [fence EXCEPT ![n] = now + B]
                     ELSE [fence EXCEPT ![n] = now + FenceMult * B]
    /\ UNCHANGED <<now, rec, holds, acked, nextW, expired, hist, ackTerm, lt>>

Expire(n) ==
    /\ Expiry /\ n \notin expired
    /\ expired' = expired \cup {n}
    /\ UNCHANGED <<now, rec, view, known, holds, acked, nextW, ackT, ackd, lastAccept,
                   fence, readUntil, leaseEnd, want, restarts, hist, ackTerm, lt>>

Renew(n) ==
    /\ Flap /\ n \in expired
    /\ expired' = expired \ {n}
    /\ UNCHANGED <<now, rec, view, known, holds, acked, nextW, ackT, ackd, lastAccept,
                   fence, readUntil, leaseEnd, want, restarts, hist, ackTerm, lt>>

Next ==
    \/ Tick
    \/ \E p \in Nodes : Write(p) \/ Refresh(p) \/ Restart(p) \/ Expire(p) \/ Renew(p)
    \/ \E p, b \in Nodes : Shrink(p, b) \/ Want(p, b) \/ Join(p, b)
                             \/ \E g \in BOOLEAN : Frame(p, b, g)
    \/ \E p \in Nodes, w \in 1..MaxWrites : Commit(p, w)
    \/ \E q \in Nodes, S, M \in SUBSET Nodes : Handoff(q, S, M)
    \/ \E b \in Nodes, d \in BOOLEAN : Remove(b, d)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
    /\ now \in 1..MaxTime
    /\ rec.term \in 1..MaxTerm /\ rec.primary \in rec.inSync /\ rec.inSync \subseteq rec.mem
    /\ acked \subseteq 1..MaxWrites
    /\ \A n \in Nodes : known[n] <= rec.term /\ view[n].term <= known[n]

\* A node that serves reads has every acknowledged write.
NoStaleRead ==
    \A n \in Nodes : (PrimaryServes(n) \/ BackupServes(n)) => acked \subseteq holds[n]

\* Every in-sync replica of the record has every acknowledged write.
AckedOnInSync == \A n \in rec.inSync : acked \subseteq holds[n]

\* Not invariants: TLC shows a state where a write is acknowledged and a
\* primary, or a backup, serves reads (the rules are not vacuous).
NeverPrimaryReadAfterAck == ~(acked # {} /\ \E p \in Nodes : PrimaryServes(p))
NeverBackupReadAfterAck == ~(acked # {} /\ \E b \in Nodes : BackupServes(b))

-----------------------------------------------------------------------------
\* The invariant of the corrected rules, as proved inductive in proof/
\* (Brief/Inv.lean; there with no membership leases and no member lists:
\* any node may be sent a frame, the controller may depose and drop at
\* will; and with the fence read off lastAccept, which makes IQ a lemma
\* and IL1, IL2 one fact).
Later(p, n) == \E T \in view[p].term..rec.term : n \in hist[T].inSync
Pending(p, w, n) == n \in Needs(p) /\ w \notin ackd[p][n]
Blocked(p, w) == \E x \in Needs(p) : w \notin ackd[p][x] /\ view[p].term < known[x]
Cur(p) == PV(p) /\ view[p].term = known[p]

IHist == /\ hist[rec.term] = rec
         /\ \A T \in 1..rec.term : hist[T].term = T /\ hist[T].primary \in hist[T].inSync
IView == \A n \in Nodes : view[n] = hist[view[n].term] /\ view[n].term <= known[n]
                          /\ known[n] <= rec.term
IAck == \A p, b \in Nodes :
          /\ ackT[p][b] > 0 => /\ PV(p) /\ b # p /\ view[p].term <= known[b]
                               /\ ackT[p][b] <= lastAccept[b]
          /\ ackd[p][b] # {} => ackT[p][b] > 0
ITime == \A n \in Nodes : lastAccept[n] <= now /\ readUntil[n] <= now + B
ISame == \A p, b \in Nodes :
           PV(p) /\ ackT[p][b] > 0 /\ known[b] = view[p].term => holds[b] = ackd[p][b]
ILead == \A p, b \in Nodes : Cur(p) /\ ackT[p][b] > 0 => lastAccept[p] <= ackT[p][b]
ILate == \A p, n \in Nodes :
           PV(p) /\ Later(p, n) /\ n \notin Needs(p) \cup {p} =>
             /\ view[p].term < known[n]
             /\ \E x \in Needs(p) : view[p].term < known[x] /\ ackT[p][x] <= lastAccept[n]
IFull == \A p, n \in Nodes : \A w \in holds[p] :
           Cur(p) /\ (Later(p, n) \/ w \in ackd[p][n]) =>
             w \in holds[n] \/ Pending(p, w, n) \/ Blocked(p, w)
IG == \A w \in acked :
        /\ ackTerm[w] \in 1..rec.term
        /\ \A T \in ackTerm[w]..rec.term : \A n \in hist[T].inSync :
             w \in holds[n] /\ ackTerm[w] <= known[n]
IQ == \A p, q \in Nodes :
        PV(p) /\ PV(q) /\ view[p].term < view[q].term =>
          \E x \in Needs(p) :
            view[p].term < known[x] /\ ackT[p][x] + FenceMult * B <= fence[q]
IR == \A w \in acked, p \in Nodes :
        PV(p) /\ view[p].term < ackTerm[w] =>
          \E x \in Needs(p) : view[p].term < known[x] /\ ackT[p][x] + B <= now
IL1 == \A q, b \in Nodes :
         PV(q) /\ lt[b] <= view[q].term /\ b # q =>
           readUntil[b] <= Max(fence[q], leaseEnd[q][b])
IL2 == \A n \in rec.inSync, b \in Nodes :
         n # b => readUntil[b] <= Max(lastAccept[n] + FenceMult * B, leaseEnd[n][b])
IL5 == \A b \in Nodes : readUntil[b] > 0 => lt[b] \in 1..known[b] /\ b \in hist[lt[b]].inSync
IL8 == \A w \in acked, b \in Nodes :
         now < readUntil[b] => w \in holds[b] /\ ackTerm[w] <= known[b]
\* a lease ends before the fence of any backup the record's primary counts
IW == \A p \in Nodes : \A b \in want[p] : \A c \in Nodes \ {b} :
        view[p] = rec /\ rec.primary = p =>
          /\ ackT[p][b] > 0
          /\ readUntil[c] <= Max(lastAccept[b] + FenceMult * B, leaseEnd[b][c])

Inductive == /\ IHist /\ IView /\ IAck /\ ITime /\ ISame /\ ILead /\ ILate /\ IFull
             /\ IG /\ IQ /\ IR /\ IL1 /\ IL2 /\ IL5 /\ IL8 /\ IW

Symm == Permutations(Nodes)
=============================================================================
