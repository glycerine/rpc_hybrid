--------------------------- MODULE BriefReadLease ---------------------------
(***************************************************************************)
(* Backup read leases (leases.go, DETAILED_DESIGN 7.3a), for one primary  *)
(* and its backups over a network that delays, reorders and loses         *)
(* messages, with time.                                                    *)
(*                                                                         *)
(* A backup answers each frame with a stamp: its clock when it took the   *)
(* frame. The primary grants a lease by echoing the latest stamp it has   *)
(* received from an in-sync backup in a later frame; the backup may then  *)
(* serve reads until stamp + ReadLease by its own clock, which may run    *)
(* slow: in real time, until stamp + some L in ReadLease..LeaseBound. On  *)
(* granting, the primary records leaseEnd = receipt of that stamp +       *)
(* LeaseBound. It acknowledges a write once every in-sync backup has it   *)
(* and every other backup either has it or holds no lease any more        *)
(* (leaseEnd passed). The primary may shrink a backup out of the in-sync  *)
(* set at any time (a timeout); the backup is not told.                   *)
(*                                                                         *)
(* NoStaleRead: a backup serving reads has every acknowledged write.      *)
(* With WaitForLeases FALSE (acknowledging without waiting out the        *)
(* leases of backups no longer in sync) TLC finds a stale read.           *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Backups, MaxSeq, MaxTime, MaxMsgs, ReadLease, LeaseBound, WaitForLeases

ASSUME ReadLease \in Nat /\ LeaseBound \in Nat /\ ReadLease <= LeaseBound

VARIABLES
    now,        \* real time
    pLog,       \* highest seq the primary has written
    acked,      \* highest seq acknowledged to a client
    inSync,     \* the primary's in-sync set
    has,        \* has[b]: highest seq backup b has applied (a prefix)
    ackOf,      \* ackOf[b]: highest seq the primary knows b has
    stamp,      \* stamp[b]: latest stamp from b the primary holds (0: none)
    stampAt,    \* stampAt[b]: when the primary received it
    leaseEnd,   \* leaseEnd[b]: by when any lease granted to b has run out
    readUntil,  \* readUntil[b]: b serves reads while now < readUntil[b]
    msgs        \* messages in flight

vars == <<now, pLog, acked, inSync, has, ackOf, stamp, stampAt, leaseEnd, readUntil, msgs>>

Time == 0..(MaxTime + LeaseBound + 1)
Seq == 0..MaxSeq

Frame(b, upto, grant) == [kind |-> "frame", to |-> b, upto |-> upto, grant |-> grant]
Resp(b, h, t) == [kind |-> "resp", from |-> b, has |-> h, stamp |-> t]

TypeOK ==
    /\ now \in 0..MaxTime
    /\ pLog \in Seq /\ acked \in Seq /\ acked <= pLog
    /\ inSync \subseteq Backups
    /\ has \in [Backups -> Seq] /\ ackOf \in [Backups -> Seq]
    /\ stamp \in [Backups -> Time] /\ stampAt \in [Backups -> Time]
    /\ leaseEnd \in [Backups -> Time] /\ readUntil \in [Backups -> Time]

Init ==
    /\ now = 1
    /\ pLog = 0 /\ acked = 0
    /\ inSync = Backups
    /\ has = [b \in Backups |-> 0] /\ ackOf = [b \in Backups |-> 0]
    /\ stamp = [b \in Backups |-> 0] /\ stampAt = [b \in Backups |-> 0]
    /\ leaseEnd = [b \in Backups |-> 0] /\ readUntil = [b \in Backups |-> 0]
    /\ msgs = {}

\* time passes
Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<pLog, acked, inSync, has, ackOf, stamp, stampAt, leaseEnd, readUntil, msgs>>

\* a client write reaches the primary
Write ==
    /\ pLog < MaxSeq
    /\ pLog' = pLog + 1
    /\ UNCHANGED <<now, acked, inSync, has, ackOf, stamp, stampAt, leaseEnd, readUntil, msgs>>

\* the primary sends b its log, granting a lease with b's latest stamp if
\* b is in sync (grantLocked); a backup out of sync gets no grant
SendFrame(b) ==
    /\ LET g == IF b \in inSync THEN stamp[b] ELSE 0 IN
         /\ msgs' = msgs \cup {Frame(b, pLog, g)}
         /\ leaseEnd' = IF g > 0 /\ stampAt[b] + LeaseBound > leaseEnd[b]
                          THEN [leaseEnd EXCEPT ![b] = stampAt[b] + LeaseBound]
                          ELSE leaseEnd
    /\ UNCHANGED <<now, pLog, acked, inSync, has, ackOf, stamp, stampAt, readUntil>>

\* b takes a frame: applies its ops, takes its lease (its clock running at
\* any rate within the margin: L), and answers with a stamp
BackupRecv(m, L) ==
    /\ m \in msgs /\ m.kind = "frame"
    /\ LET b == m.to
           h == IF m.upto > has[b] THEN m.upto ELSE has[b]
       IN /\ has' = [has EXCEPT ![b] = h]
          /\ readUntil' = IF m.grant > 0 /\ m.grant + L > readUntil[b]
                            THEN [readUntil EXCEPT ![b] = m.grant + L]
                            ELSE readUntil
          /\ msgs' = (msgs \ {m}) \cup {Resp(b, h, now)}
    /\ UNCHANGED <<now, pLog, acked, inSync, ackOf, stamp, stampAt, leaseEnd>>

\* the primary takes b's answer: what it has, and its stamp (noteStamp)
PrimaryRecv(m) ==
    /\ m \in msgs /\ m.kind = "resp"
    /\ LET b == m.from IN
         /\ ackOf' = [ackOf EXCEPT ![b] = IF m.has > @ THEN m.has ELSE @]
         /\ IF m.stamp >= stamp[b]
              THEN /\ stamp' = [stamp EXCEPT ![b] = m.stamp]
                   /\ stampAt' = [stampAt EXCEPT ![b] = now]
              ELSE UNCHANGED <<stamp, stampAt>>
    /\ msgs' = msgs \ {m}
    /\ UNCHANGED <<now, pLog, acked, inSync, has, leaseEnd, readUntil>>

\* the network loses a message
Lose(m) ==
    /\ m \in msgs
    /\ msgs' = msgs \ {m}
    /\ UNCHANGED <<now, pLog, acked, inSync, has, ackOf, stamp, stampAt, leaseEnd, readUntil>>

\* the primary shrinks b out of the in-sync set (it timed out); b is not told
Shrink(b) ==
    /\ b \in inSync
    /\ inSync' = inSync \ {b}
    /\ UNCHANGED <<now, pLog, acked, has, ackOf, stamp, stampAt, leaseEnd, readUntil, msgs>>

\* the primary acknowledges the next write (waitInSync)
Ack ==
    /\ acked < pLog
    /\ LET s == acked + 1 IN
         /\ \A b \in inSync : ackOf[b] >= s
         /\ WaitForLeases =>
              \A b \in Backups \ inSync : ackOf[b] >= s \/ leaseEnd[b] <= now
         /\ acked' = s
    /\ UNCHANGED <<now, pLog, inSync, has, ackOf, stamp, stampAt, leaseEnd, readUntil, msgs>>

Next ==
    \/ Tick
    \/ Write
    \/ Ack
    \/ \E b \in Backups : SendFrame(b) \/ Shrink(b)
    \/ \E m \in msgs : PrimaryRecv(m) \/ Lose(m)
    \/ \E m \in msgs, L \in ReadLease..LeaseBound : BackupRecv(m, L)

Spec == Init /\ [][Next]_vars

\* a backup serving reads has every acknowledged write
NoStaleRead == \A b \in Backups : now < readUntil[b] => has[b] >= acked

\* the primary's record bounds every lease it granted
LeaseBounded == \A b \in Backups : readUntil[b] <= leaseEnd[b]

\* bound the messages in flight at once
StateConstraint == Cardinality(msgs) <= MaxMsgs

\* backups are interchangeable
Symm == Permutations(Backups)
=============================================================================
