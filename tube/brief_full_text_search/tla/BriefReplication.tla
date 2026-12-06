--------------------------- MODULE BriefReplication ---------------------------
(***************************************************************************)
(* Brief: replication of ONE shard inside ONE copyset.                     *)
(*                                                                         *)
(* What is modeled                                                         *)
(*  - rec: the copyset record kept in Tube (Raft). Changed only by atomic  *)
(*    compare-and-swap; we model the CAS as an atomic step whose guard is  *)
(*    "the writer's cached view equals rec" (primary) or a fresh read     *)
(*    (controller).                                                        *)
(*  - view[n]: n's possibly stale cached copy of rec.                      *)
(*  - alive[n]: n holds a valid membership lease.  A node whose lease has  *)
(*    expired is fenced and takes no steps (the czar lease plus            *)
(*    clockDriftBound give us this in the implementation).  Its messages  *)
(*    already in flight are still delivered.                               *)
(*  - log[n]: the shard operation log (o/<seqno>) of node n; the document  *)
(*    store d/* is a function of it, so we model only the log.  Durable    *)
(*    across crash (yogadb fsync before ack).                              *)
(*  - msgs: a set; messages may be delayed, reordered, duplicated, or     *)
(*    never delivered.                                                     *)
(*                                                                         *)
(* The constant AtomicResync selects how a backup adopts a new term:      *)
(*    FALSE: the naive design: truncate to the known-committed point, and  *)
(*           wait for the primary to resend the rest.                      *)
(*    TRUE : the Brief design: in ONE step (one yogadb transaction),       *)
(*           roll back above k and install the primary's suffix above k.   *)
(* TLC finds acknowledged-write loss with FALSE; none with TRUE.           *)
(*                                                                         *)
(* LeaseFencing = FALSE lets a controller with a stale membership view    *)
(* fail over a primary (or drop a backup) that is in fact still alive.    *)
(* Safety must not depend on it: commit needs every in-sync ack, and the  *)
(* CAS-ed term fences the deposed primary.                                *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Nodes, MaxOps, MaxTerm, MaxMsgs, AtomicResync, LeaseFencing

VARIABLES rec, view, alive, log, knownTerm, syncedTerm, gcpOf, match,
          acked, msgs, nextId

vars == <<rec, view, alive, log, knownTerm, syncedTerm, gcpOf, match,
          acked, msgs, nextId>>

Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max(a, b) == IF a > b THEN a ELSE b
Zeros == [m \in Nodes |-> 0]
Ids(s) == {s[i].id : i \in 1..Len(s)}

Init ==
  /\ \E p \in Nodes : rec = [term |-> 1, primary |-> p, inSync |-> Nodes]
  /\ view = [n \in Nodes |-> rec]
  /\ alive = [n \in Nodes |-> TRUE]
  /\ log = [n \in Nodes |-> <<>>]
  /\ knownTerm = [n \in Nodes |-> 1]
  /\ syncedTerm = [n \in Nodes |-> 1]
  /\ gcpOf = [n \in Nodes |-> 0]
  /\ match = [n \in Nodes |-> Zeros]
  /\ acked = {}
  /\ msgs = {}
  /\ nextId = 1

\* p believes it is the primary of the newest term it knows.
IsPrimary(p) == alive[p] /\ view[p].primary = p /\ view[p].term = knownTerm[p]

(* A client write arrives at the primary: assign the next seqno.          *)
ClientWrite(p) ==
  /\ IsPrimary(p)
  /\ nextId <= MaxOps
  /\ log' = [log EXCEPT ![p] = Append(@, [t |-> view[p].term, id |-> nextId])]
  /\ nextId' = nextId + 1
  /\ UNCHANGED <<rec, view, alive, knownTerm, syncedTerm, gcpOf, match, acked, msgs>>

(* The primary streams its log (and its global checkpoint) to any other   *)
(* copyset member, in-sync or recovering.                                 *)
SendRep(p, b) ==
  /\ IsPrimary(p)
  /\ b # p
  /\ Cardinality(msgs) < MaxMsgs
  /\ msgs' = msgs \cup {[type |-> "rep", from |-> p, to |-> b,
                         term |-> view[p].term, log |-> log[p], sf |-> gcpOf[p]]}
  /\ UNCHANGED <<rec, view, alive, log, knownTerm, syncedTerm, gcpOf, match, acked, nextId>>

(* Backup b handles a replication frame.                                  *)
RecvRep(m) ==
  LET b == m.to IN
  /\ m.type = "rep"
  /\ alive[b]
  /\ m.term >= knownTerm[b]
  /\ LET k == Min({m.sf, gcpOf[b], Len(log[b])})
         newLog ==
           IF m.term > syncedTerm[b]
           THEN IF AtomicResync
                THEN SubSeq(log[b], 1, k) \o SubSeq(m.log, k + 1, Len(m.log))
                ELSE SubSeq(log[b], 1, k)
           ELSE IF Len(log[b]) < Len(m.log)
                THEN log[b] \o SubSeq(m.log, Len(log[b]) + 1, Len(m.log))
                ELSE log[b]
     IN /\ log' = [log EXCEPT ![b] = newLog]
        /\ syncedTerm' = [syncedTerm EXCEPT ![b] = m.term]
        /\ knownTerm' = [knownTerm EXCEPT ![b] = m.term]
        /\ gcpOf' = [gcpOf EXCEPT ![b] = Max(@, m.sf)]
        /\ msgs' = IF Cardinality(msgs) < MaxMsgs
                   THEN msgs \cup {[type |-> "ack", from |-> b, to |-> m.from,
                                    term |-> m.term, len |-> Len(newLog)]}
                   ELSE msgs
  /\ UNCHANGED <<rec, view, alive, match, acked, nextId>>

RecvAck(m) ==
  LET p == m.to IN
  /\ m.type = "ack"
  /\ IsPrimary(p)
  /\ m.term = view[p].term
  /\ match[p][m.from] < m.len
  /\ match' = [match EXCEPT ![p][m.from] = m.len]
  /\ UNCHANGED <<rec, view, alive, log, knownTerm, syncedTerm, gcpOf, acked, msgs, nextId>>

(* Commit = acknowledge to the client: every replica the primary believes *)
(* in-sync has acked index i in the current term.                         *)
Commit(p) ==
  /\ IsPrimary(p)
  /\ \E i \in 1..Len(log[p]) :
       /\ i > gcpOf[p]
       /\ \A n \in view[p].inSync \ {p} : match[p][n] >= i
       /\ acked' = acked \cup {log[p][j].id : j \in 1..i}
       /\ gcpOf' = [gcpOf EXCEPT ![p] = i]
  /\ UNCHANGED <<rec, view, alive, log, knownTerm, syncedTerm, match, msgs, nextId>>

(* The primary drops a slow or silent backup from the in-sync set. It must *)
(* CAS the record before it may commit without that backup.               *)
PrimaryShrink(p, b) ==
  /\ IsPrimary(p)
  /\ view[p] = rec
  /\ b \in rec.inSync /\ b # p
  /\ rec.term < MaxTerm
  /\ rec' = [rec EXCEPT !.term = @ + 1, !.inSync = @ \ {b}]
  /\ view' = [view EXCEPT ![p] = rec']
  /\ knownTerm' = [knownTerm EXCEPT ![p] = rec'.term]
  /\ syncedTerm' = [syncedTerm EXCEPT ![p] = rec'.term]
  /\ match' = [match EXCEPT ![p] = Zeros]
  /\ UNCHANGED <<alive, log, gcpOf, acked, msgs, nextId>>

(* A recovering member that has acked everything the primary holds (in    *)
(* the current term) is CASed into the in-sync set.                       *)
Join(p, b) ==
  /\ IsPrimary(p)
  /\ view[p] = rec
  /\ b \notin rec.inSync
  /\ match[p][b] = Len(log[p])
  /\ rec.term < MaxTerm
  /\ rec' = [rec EXCEPT !.term = @ + 1, !.inSync = @ \cup {b}]
  /\ view' = [view EXCEPT ![p] = rec']
  /\ knownTerm' = [knownTerm EXCEPT ![p] = rec'.term]
  /\ syncedTerm' = [syncedTerm EXCEPT ![p] = rec'.term]
  /\ match' = [match EXCEPT ![p] = Zeros]
  /\ UNCHANGED <<alive, log, gcpOf, acked, msgs, nextId>>

(* Controller: the primary's lease has expired; promote an in-sync live   *)
(* member.                                                                *)
Failover(q) ==
  /\ LeaseFencing => ~alive[rec.primary]
  /\ q \in rec.inSync /\ q # rec.primary /\ alive[q]
  /\ rec.term < MaxTerm
  /\ rec' = [term |-> rec.term + 1, primary |-> q, inSync |-> rec.inSync \ {rec.primary}]
  /\ UNCHANGED <<view, alive, log, knownTerm, syncedTerm, gcpOf, match, acked, msgs, nextId>>

(* Controller: remove a dead backup.                                       *)
RemoveDeadBackup(b) ==
  /\ LeaseFencing => ~alive[b]
  /\ b \in rec.inSync /\ b # rec.primary
  /\ rec.term < MaxTerm
  /\ rec' = [rec EXCEPT !.term = @ + 1, !.inSync = @ \ {b}]
  /\ UNCHANGED <<view, alive, log, knownTerm, syncedTerm, gcpOf, match, acked, msgs, nextId>>

(* A node re-reads the record (poll, or after a stale-term rejection).    *)
Refresh(n) ==
  /\ alive[n]
  /\ view[n] # rec
  /\ view' = [view EXCEPT ![n] = rec]
  /\ knownTerm' = [knownTerm EXCEPT ![n] = Max(@, rec.term)]
  /\ syncedTerm' = IF rec.primary = n
                   THEN [syncedTerm EXCEPT ![n] = rec.term]
                   ELSE syncedTerm
  /\ match' = IF rec.term # view[n].term THEN [match EXCEPT ![n] = Zeros] ELSE match
  /\ UNCHANGED <<rec, alive, log, gcpOf, acked, msgs, nextId>>

(* Lease loss / crash: the node is fenced. Disk state is durable.         *)
Crash(n) ==
  /\ alive[n]
  /\ alive' = [alive EXCEPT ![n] = FALSE]
  /\ UNCHANGED <<rec, view, log, knownTerm, syncedTerm, gcpOf, match, acked, msgs, nextId>>

(* Restart: re-acquire a lease and re-read the record before acting.      *)
Restart(n) ==
  /\ ~alive[n]
  /\ alive' = [alive EXCEPT ![n] = TRUE]
  /\ view' = [view EXCEPT ![n] = rec]
  /\ knownTerm' = [knownTerm EXCEPT ![n] = Max(@, rec.term)]
  /\ syncedTerm' = IF rec.primary = n
                   THEN [syncedTerm EXCEPT ![n] = rec.term]
                   ELSE syncedTerm
  /\ match' = [match EXCEPT ![n] = Zeros]
  /\ UNCHANGED <<rec, log, gcpOf, acked, msgs, nextId>>

Next ==
  \/ \E p \in Nodes : ClientWrite(p) \/ Commit(p) \/ Refresh(p) \/ Crash(p) \/ Restart(p)
  \/ \E p, b \in Nodes : SendRep(p, b) \/ PrimaryShrink(p, b) \/ Join(p, b)
  \/ \E q \in Nodes : Failover(q) \/ RemoveDeadBackup(q)
  \/ \E m \in msgs : RecvRep(m) \/ RecvAck(m)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety properties                                                      *)

TypeOK ==
  /\ rec.primary \in Nodes /\ rec.inSync \subseteq Nodes
  /\ rec.primary \in rec.inSync
  /\ \A n \in Nodes : gcpOf[n] \in Nat /\ knownTerm[n] <= rec.term

(* No acknowledged write is missing from any replica in the in-sync set   *)
(* recorded in Tube: whoever is promoted next holds every acked write.    *)
NoAckedLoss ==
  \A x \in acked : \A n \in rec.inSync : x \in Ids(log[n])

(* Acked writes sit at the same position on every in-sync replica (the    *)
(* committed prefix is identical), and no log holds an id twice.          *)
CommittedPrefixAgrees ==
  \A x \in acked : \A a, b \in rec.inSync :
     \A i \in 1..Len(log[a]) : \A j \in 1..Len(log[b]) :
        (log[a][i].id = x /\ log[b][j].id = x) => i = j

NoDuplicates ==
  \A n \in Nodes : \A i, j \in 1..Len(log[n]) : i # j => log[n][i].id # log[n][j].id

(* Everything at or below a node's global checkpoint has been acked: the  *)
(* rollback point k = min(sf, gcp, len) never cuts into an unacked op    *)
(* that differs, and never cuts an acked one.                             *)
GcpIsCommitted ==
  \A n \in Nodes : \A i \in 1..Min({gcpOf[n], Len(log[n])}) : log[n][i].id \in acked

(* The newest primary's log contains every acked write.                   *)
PrimaryComplete ==
  acked \subseteq Ids(log[rec.primary])

Symm == Permutations(Nodes)
=============================================================================
