--------------------------- MODULE BriefRequestIds ---------------------------
(***************************************************************************)
(* A write that is sent again is applied once (requests.go, shard.go      *)
(* applyOne / writeOp / rollbackAbove / trimSessions / FinishCopy,        *)
(* coordinator.go bulk, DETAILED_DESIGN 7.3c).                            *)
(*                                                                         *)
(* A coordinator names each write it sends by its own long random id and  *)
(* a serial number, and sends the same name with every try. A replica     *)
(* keeps, for each op in its log that has a name, an entry (the name and  *)
(* the op's answer); a primary that finds the entry answers from it       *)
(* and applies nothing.                                                    *)
(*                                                                         *)
(* Entries cannot be kept for ever, and a replica that forgot one must    *)
(* not take the name for new. Three rules let it forget:                  *)
(*                                                                         *)
(*  Floor.  Each try carries the client's floor: every serial below it    *)
(*          is settled (answered, or given up for good). The op records   *)
(*          the floor, and every replica that applies the op drops the    *)
(*          client's entries below it and keeps the floor. A serial       *)
(*          below the stored floor with no entry is refused (UseFloor).   *)
(*                                                                         *)
(*  Since.  Each request carries a position of the log that the client    *)
(*          knew to be committed when it made the request (its token).    *)
(*          If the request is ever applied it is at a later position. A   *)
(*          replica keeps a mark, low: whatever it forgot by the two      *)
(*          ways below was at a position under low. A request with no     *)
(*          entry whose token is under low - 1 is refused: the replica    *)
(*          cannot tell (UseSince).                                        *)
(*                                                                         *)
(*    Trim: a replica forgets a client's floor and entries when the       *)
(*          client's last op is under h, for an h it chooses no higher    *)
(*          than its GCP + 1 (TrimCommitted), and raises low to h.        *)
(*    Copy: a replica made by a copy of documents alone has the giver's   *)
(*          ops above the giver's GCP g only; it sets low to g + 1        *)
(*          (CopySetsLow). A copy that brings the giver's entries,        *)
(*          floors and low with the documents forgets nothing (Clone).    *)
(*                                                                         *)
(* An op that is rolled back takes its entry with it (UndoEntries); the   *)
(* floor it raised stays raised (it is a fact about the client).          *)
(*                                                                         *)
(* The replication protocol is abstract here (BriefReplication and        *)
(* BriefHandoffLease are about it): there is one committed history; any   *)
(* replica may act as a primary and append to its own log, also a stale   *)
(* one; the history grows by the next op of a log that extends it; a      *)
(* replica's GCP is a position up to which its log is the history. A      *)
(* replica rolls back, takes another's next op, is made by a copy of      *)
(* documents (Reset, then Install), or by a copy of the whole store       *)
(* (Clone).                                                                *)
(*                                                                         *)
(* NoDup: no log holds two ops of one request. DupIsReal: an entry's op   *)
(* is in the log (the answer "already applied" is true). FloorIsFact: a   *)
(* stored floor covers settled serials only (no request still being       *)
(* sent is refused for the floor). proof/Brief/Requests.lean proves the   *)
(* three for any number of replicas, clients and requests.                *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Rep, Cli, MaxSerial, MaxLen,
          UseSince, UseFloor, UndoEntries, CopySetsLow, TrimCommitted,
          TokenCommitted  \* a token is a committed position (else: any position of any log)

VARIABLES
    committed,  \* the committed history: a sequence of ops
    log,        \* log[r]: the ops of replica r; an op is [id |-> <<c, n>>, fl |-> floor]
    gcp,        \* gcp[r]: log[r] is the history up to here
    low,        \* low[r]: see Since
    ent,        \* ent[r]: the names r has an entry for
    floor,      \* floor[r][c]: the stored floor of client c (0: none)
    last,       \* last[r][c]: the position of c's last op at r, or more (0: no session)
    next,       \* next[c]: the client's next serial
    since,      \* since[id]: the token of a request
    settled     \* the requests their client has stopped sending

vars == <<committed, log, gcp, low, ent, floor, last, next, since, settled>>

Ids == Cli \X (1..MaxSerial)
Created == {id \in Ids : id[2] < next[id[1]]}
Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b
Prefix(s, n) == SubSeq(s, 1, n)
IdsOf(s) == {s[i].id : i \in 1..Len(s)}

\* The client's floor: its lowest serial still being sent, or its next one.
CliFloor(c) ==
    LET open == {n \in 1..MaxSerial : n < next[c] /\ <<c, n>> \notin settled}
    IN IF open = {} THEN next[c] ELSE CHOOSE n \in open : \A m \in open : n <= m

TypeOK ==
    /\ committed \in Seq([id : Ids, fl : 0..MaxSerial + 1])
    /\ \A r \in Rep :
        /\ log[r] \in Seq([id : Ids, fl : 0..MaxSerial + 1])
        /\ gcp[r] \in 0..MaxLen /\ low[r] \in 0..MaxLen + 1
        /\ ent[r] \subseteq Ids
        /\ floor[r] \in [Cli -> 0..MaxSerial + 1]
        /\ last[r] \in [Cli -> 0..MaxLen]
    /\ next \in [Cli -> 1..MaxSerial + 1]
    /\ settled \subseteq Ids

Init ==
    /\ committed = <<>>
    /\ log = [r \in Rep |-> <<>>]
    /\ gcp = [r \in Rep |-> 0]
    /\ low = [r \in Rep |-> 0]
    /\ ent = [r \in Rep |-> {}]
    /\ floor = [r \in Rep |-> [c \in Cli |-> 0]]
    /\ last = [r \in Rep |-> [c \in Cli |-> 0]]
    /\ next = [c \in Cli |-> 1]
    /\ since = [id \in Ids |-> 0]
    /\ settled = {}

\* ---- the client ----

LongestLog == CHOOSE n \in 0..MaxLen : (\E r \in Rep : Len(log[r]) = n) /\ \A r \in Rep : Len(log[r]) <= n

Create(c) ==
    /\ next[c] <= MaxSerial
    /\ \E s \in 0..(IF TokenCommitted THEN Len(committed) ELSE LongestLog) :
        since' = [since EXCEPT ![<<c, next[c]>>] = s]
    /\ next' = [next EXCEPT ![c] = @ + 1]
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, settled>>

Settle(id) ==
    /\ id \in Created /\ id \notin settled
    /\ settled' = settled \cup {id}
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, next, since>>

\* ---- the table ----

\* What applying op at position pos does to r's entries, floors and lasts.
EntAfter(e, f, op) ==
    LET c == op.id[1]
        e1 == e \cup {op.id}
    IN IF op.fl > f[c] THEN {x \in e1 : x[1] # c \/ x[2] >= op.fl} ELSE e1
FloorAfter(f, op) == [f EXCEPT ![op.id[1]] = Max(@, op.fl)]
LastAfter(l, op, pos) == [l EXCEPT ![op.id[1]] = pos]

Append1(r, op) ==
    /\ log' = [log EXCEPT ![r] = Append(@, op)]
    /\ ent' = [ent EXCEPT ![r] = EntAfter(@, floor[r], op)]
    /\ floor' = [floor EXCEPT ![r] = FloorAfter(@, op)]
    /\ last' = [last EXCEPT ![r] = LastAfter(@, op, Len(log[r]) + 1)]

\* ---- a primary (any replica that takes itself for one) ----

\* A try of request id reaches r with floor f: any floor the client has had.
\* It is applied unless r has its entry (the answer is the entry's), or
\* refuses it. A try may arrive long after its client settled the request.
Apply(r, id, f) ==
    /\ id \in Created
    /\ f <= CliFloor(id[1])
    /\ Len(log[r]) < MaxLen
    /\ id \notin ent[r]
    /\ UseSince => since[id] + 1 >= low[r]
    /\ UseFloor => id[2] >= floor[r][id[1]]
    /\ Append1(r, [id |-> id, fl |-> f])
    /\ UNCHANGED <<committed, gcp, low, next, since, settled>>

\* ---- replication, abstractly ----

CommitNext(r) ==
    /\ Len(log[r]) > Len(committed)
    /\ Prefix(log[r], Len(committed)) = committed
    /\ committed' = Append(committed, log[r][Len(committed) + 1])
    /\ UNCHANGED <<log, gcp, low, ent, floor, last, next, since, settled>>

Learn(r, g) ==
    /\ g > gcp[r] /\ g <= Len(committed) /\ g <= Len(log[r])
    /\ Prefix(log[r], g) = Prefix(committed, g)
    /\ gcp' = [gcp EXCEPT ![r] = g]
    /\ UNCHANGED <<committed, log, low, ent, floor, last, next, since, settled>>

\* r rolls back every op above k.
Truncate(r, k) ==
    /\ k < Len(log[r])
    /\ log' = [log EXCEPT ![r] = Prefix(@, k)]
    /\ gcp' = [gcp EXCEPT ![r] = Min(@, k)]
    /\ ent' = [ent EXCEPT ![r] = IF UndoEntries
                                  THEN @ \ {log[r][i].id : i \in k + 1..Len(log[r])}
                                  ELSE @]
    /\ UNCHANGED <<committed, low, floor, last, next, since, settled>>

\* r takes the next op of src's log (a frame of ops, or the ops a copy ends with).
Install(r, src) ==
    /\ r # src
    /\ Len(log[r]) < Len(log[src])
    /\ Prefix(log[src], Len(log[r])) = log[r]
    /\ Append1(r, log[src][Len(log[r]) + 1])
    /\ UNCHANGED <<committed, gcp, low, next, since, settled>>

\* r is made anew from src's documents as of src's GCP: it has no entry.
\* (A copy by pages whose end frame brings no names. One that brings the
\* giver's names, as givers now send them, is Clone below.)
Reset(r, src) ==
    /\ r # src
    /\ log' = [log EXCEPT ![r] = Prefix(log[src], gcp[src])]
    /\ gcp' = [gcp EXCEPT ![r] = gcp[src]]
    /\ low' = [low EXCEPT ![r] = IF CopySetsLow THEN gcp[src] + 1 ELSE 0]
    /\ ent' = [ent EXCEPT ![r] = {}]
    /\ floor' = [floor EXCEPT ![r] = [c \in Cli |-> 0]]
    /\ last' = [last EXCEPT ![r] = [c \in Cli |-> 0]]
    /\ UNCHANGED <<committed, next, since, settled>>

\* r is made anew from a copy of src's whole store: a copy by files, or
\* a copy by pages that ends with src's names (Shard.Names, FinishCopy).
\* The code's taker keeps src's GCP as of the copy's beginning, which is
\* no higher than this one: a lower GCP allows fewer steps, not more.
Clone(r, src) ==
    /\ r # src
    /\ log' = [log EXCEPT ![r] = log[src]]
    /\ gcp' = [gcp EXCEPT ![r] = gcp[src]]
    /\ low' = [low EXCEPT ![r] = low[src]]
    /\ ent' = [ent EXCEPT ![r] = ent[src]]
    /\ floor' = [floor EXCEPT ![r] = floor[src]]
    /\ last' = [last EXCEPT ![r] = last[src]]
    /\ UNCHANGED <<committed, next, since, settled>>

\* r forgets the clients whose last op is under h.
Trim(r, h) ==
    /\ h > low[r]
    /\ h <= (IF TrimCommitted THEN gcp[r] ELSE Len(log[r])) + 1
    /\ LET gone == {c \in Cli : last[r][c] < h} IN
        /\ ent' = [ent EXCEPT ![r] = {x \in @ : x[1] \notin gone}]
        /\ floor' = [floor EXCEPT ![r] = [c \in Cli |-> IF c \in gone THEN 0 ELSE @[c]]]
        /\ last' = [last EXCEPT ![r] = [c \in Cli |-> IF c \in gone THEN 0 ELSE @[c]]]
    /\ low' = [low EXCEPT ![r] = h]
    /\ UNCHANGED <<committed, log, gcp, next, since, settled>>

Next ==
    \/ \E c \in Cli : Create(c)
    \/ \E id \in Ids : Settle(id)
    \/ \E r \in Rep, id \in Ids, f \in 0..MaxSerial + 1 : Apply(r, id, f)
    \/ \E r \in Rep : CommitNext(r)
    \/ \E r \in Rep, g \in 1..MaxLen : Learn(r, g)
    \/ \E r \in Rep, k \in 0..MaxLen : Truncate(r, k)
    \/ \E r, src \in Rep : Install(r, src) \/ Reset(r, src) \/ Clone(r, src)
    \/ \E r \in Rep, h \in 1..MaxLen + 1 : Trim(r, h)

Spec == Init /\ [][Next]_vars

Symm == Permutations(Rep)

\* ---- what must hold ----

NoDupIn(s) == \A i, j \in 1..Len(s) : i # j => s[i].id # s[j].id

\* A request has at most one op in any log.
NoDup == \A r \in Rep : NoDupIn(log[r])
\* ... and in the committed history (weaker: follows from NoDup).
CommittedNoDup == NoDupIn(committed)

\* An entry's op is in the log: "already applied" is a true answer.
DupIsReal == \A r \in Rep : ent[r] \subseteq IdsOf(log[r])

\* A stored floor covers settled requests only, and no request to come.
FloorIsFact ==
    \A r \in Rep, c \in Cli :
        /\ floor[r][c] <= next[c]
        /\ \A n \in 1..MaxSerial : (n < floor[r][c] /\ n < next[c]) => <<c, n>> \in settled

\* The inductive invariant of the Lean proof (proof/Brief/Requests.lean, RInv).
Evidence ==
    \A r \in Rep : \A i \in 1..Len(log[r]) :
        LET id == log[r][i].id IN
        /\ id \in Created
        /\ id \in ent[r] \/ id[2] < floor[r][id[1]] \/ since[id] + 1 < low[r]
        /\ i <= last[r][id[1]] \/ since[id] + 1 < low[r]
Agree ==
    /\ \A r \in Rep : gcp[r] <= Len(log[r]) /\ gcp[r] <= Len(committed)
                      /\ Prefix(log[r], gcp[r]) = Prefix(committed, gcp[r])
    /\ \A i \in 1..Len(committed) : since[committed[i].id] < i
    /\ \A id \in Created : since[id] <= Len(committed)
Inductive == NoDup /\ DupIsReal /\ Evidence /\ Agree

\* ---- that the model is not empty (each is to be violated) ----

\* A second replica has the entry of a committed request: it answers a retry.
NeverAnswersARetry ==
    ~ \E r1, r2 \in Rep : r1 # r2 /\ \E id \in ent[r1] \cap ent[r2] : id \in IdsOf(committed)
\* A replica has forgotten the entry of a request in its log.
NeverForgets == \A r \in Rep : IdsOf(log[r]) \subseteq ent[r]
=============================================================================
