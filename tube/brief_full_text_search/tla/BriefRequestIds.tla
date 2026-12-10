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
(* A client's request with an Idempotency-Key (idempotency.go,            *)
(* coordinator.go writeShardKeyed, DETAILED_DESIGN 7.3d). It arrives      *)
(* any number of times, at any nodes (Arr: its arrivals), and its writes  *)
(* are to be applied once. Its names are not a coordinator's: they are    *)
(* in a record that every arrival reads, a client id of the request's own *)
(* (KCli: the ids a record may take, each once) and the request's token.  *)
(* A write's serial is its place in the request, and its floor is the     *)
(* first serial at every try: nothing of the request is ever settled.     *)
(*                                                                         *)
(*  Make.   The first arrival makes the record, with a new client id, and *)
(*          with a token if it fetched one. A record is made only if      *)
(*          there is none (RecordCreateOnce: op_type=create).             *)
(*  Read.   An arrival that found a record reads it: a committed one      *)
(*          (ReadCommittedRecord; else one a failover may still undo).    *)
(*  Add.    An arrival that read a record with no token fetches one and   *)
(*          adds it, if the record is as it was read (RecordCAS:          *)
(*          if_seq_no). A token is fetched before the write that records  *)
(*          it, so it is a committed position of before that write.       *)
(*  Try.    An arrival sends a write only under the client id and the     *)
(*          token of the record it holds (TokenFromRecord; else under a   *)
(*          token it fetched itself). A try may come however late.        *)
(*  A refused try is the answer (410): the write is never given a new     *)
(*  name, as a coordinator gives its own (KeyedRename is the mistake).    *)
(*  The record is kept (RecordKept; else it may be deleted, as it is      *)
(*  after twice IdempotencyKeep: then the key is new, and the next        *)
(*  arrival's writes are another request's).                              *)
(*                                                                         *)
(* NoDupWrite: no log holds two ops of one write of the request, under    *)
(* one name or two. A probe (OpProbe) changes nothing; what it answers is *)
(* DupIsReal ("applied": the entry's op is in the log) and TakenIsNew     *)
(* ("not applied": a request a replica would take has no op in its log).  *)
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
(* three for any number of replicas, clients and requests, and that the   *)
(* keyed request's steps are steps of that model (Brief/Keyed.lean).      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Rep, Cli, MaxSerial, MaxLen,
          UseSince, UseFloor, UndoEntries, CopySetsLow, TrimCommitted,
          TokenCommitted, \* a token is a committed position (else: any position of any log)
          KCli,                \* the client ids a keyed request's record may take (a subset of Cli)
          Arr,                 \* the arrivals of the keyed request
          RecordCreateOnce,    \* the record is made only if there is none (else: a later Make replaces it)
          RecordCAS,           \* a token is added only to the record as it was read (else: it is written over)
          ReadCommittedRecord, \* an arrival reads a committed record (else: also one that is then undone)
          TokenFromRecord,     \* a try carries the record's token (else: one the arrival fetched itself)
          RecordKept,          \* the record is not deleted
          KeyedRename          \* FALSE: a refused keyed write is not named anew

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
    settled,    \* the requests their client has stopped sending
    \* the keyed request
    rec,        \* its record: {} or {[cli |-> its client id, tk |-> 0 (no token) or its token + 1]}
    pend,       \* a record a primary applied and did not commit: it is undone (RecDrop)
    view,       \* view[a]: the record as arrival a holds it (read, or written by a)
    tokA,       \* tokA[a]: 0, or 1 + a token a fetched and has not recorded
    used,       \* the client ids records were made with
    tried       \* the arrivals that sent a try (kept only if KeyedRename)

kvars == <<rec, pend, view, tokA, used, tried>>
vars == <<committed, log, gcp, low, ent, floor, last, next, since, settled, kvars>>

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

RecVals == [cli : KCli, tk : 0..MaxLen + 1]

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
    /\ KCli \subseteq Cli
    /\ rec \subseteq RecVals /\ pend \subseteq RecVals
    /\ view \in [Arr -> SUBSET RecVals]
    /\ tokA \in [Arr -> 0..MaxLen + 1]
    /\ used \subseteq KCli /\ tried \subseteq Arr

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
    /\ rec = {} /\ pend = {}
    /\ view = [a \in Arr |-> {}]
    /\ tokA = [a \in Arr |-> 0]
    /\ used = {} /\ tried = {}

\* ---- the client ----

LongestLog == CHOOSE n \in 0..MaxLen : (\E r \in Rep : Len(log[r]) = n) /\ \A r \in Rep : Len(log[r]) <= n

\* The positions a token may be.
Tokens == 0..(IF TokenCommitted THEN Len(committed) ELSE LongestLog)

Create(c) ==
    /\ c \notin KCli
    /\ next[c] <= MaxSerial
    /\ \E s \in Tokens :
        since' = [since EXCEPT ![<<c, next[c]>>] = s]
    /\ next' = [next EXCEPT ![c] = @ + 1]
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, settled, kvars>>

Settle(id) ==
    /\ id[1] \notin KCli
    /\ id \in Created /\ id \notin settled
    /\ settled' = settled \cup {id}
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, next, since, kvars>>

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

\* A try of request id reaches r with floor f and token t. It is applied
\* unless r has its entry (the answer is the entry's), or refuses it.
Take(r, id, f, t) ==
    /\ id \in Created
    /\ f <= CliFloor(id[1])
    /\ Len(log[r]) < MaxLen
    /\ id \notin ent[r]
    /\ UseSince => t + 1 >= low[r]
    /\ UseFloor => id[2] >= floor[r][id[1]]
    /\ Append1(r, [id |-> id, fl |-> f])

\* A coordinator's try: with any floor the client has had, and the token
\* the request was made with. A try may arrive long after its client
\* settled the request.
Apply(r, id, f) ==
    /\ id[1] \notin KCli
    /\ Take(r, id, f, since[id])
    /\ UNCHANGED <<committed, gcp, low, next, since, settled, kvars>>

\* ---- the request with a key ----

\* The writes that go under client id c are made, all at once, with token t.
Named(c, t) ==
    /\ since' = [id \in Ids |-> IF id[1] = c THEN t ELSE since[id]]
    /\ next' = [next EXCEPT ![c] = MaxSerial + 1]

\* An arrival that holds no token of the record asks the shard for one
\* (keyToken): a committed position, of now or of a while ago.
Fetch(a) ==
    /\ ~TokenFromRecord \/ \A v \in view[a] : v.tk = 0
    /\ \E t \in Tokens : tokA' = [tokA EXCEPT ![a] = t + 1]
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, next, since, settled,
                   rec, pend, view, used, tried>>

\* An arrival that holds no record makes it, with a client id that is
\* new and the token it fetched, if it fetched one.
Make(a, c) ==
    /\ view[a] = {} /\ c \in KCli \ used
    /\ RecordCreateOnce => rec = {} /\ pend = {}
    /\ LET v == [cli |-> c, tk |-> tokA[a]] IN
        /\ rec' = {v} /\ view' = [view EXCEPT ![a] = {v}]
        /\ IF v.tk # 0 THEN Named(c, v.tk - 1) ELSE UNCHANGED <<since, next>>
    /\ used' = used \cup {c}
    /\ tokA' = [tokA EXCEPT ![a] = 0]
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, settled, pend, tried>>

\* The same, at a primary that does not commit it: the arrival gets no
\* answer and holds nothing. (It matters only to one that reads it.)
MakeLost(a, c) ==
    /\ ~ReadCommittedRecord
    /\ view[a] = {} /\ c \in KCli \ used /\ rec = {} /\ pend = {}
    /\ pend' = {[cli |-> c, tk |-> tokA[a]]}
    /\ IF tokA[a] # 0 THEN Named(c, tokA[a] - 1) ELSE UNCHANGED <<since, next>>
    /\ used' = used \cup {c}
    /\ tokA' = [tokA EXCEPT ![a] = 0]
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, settled, rec, view, tried>>

RecDrop ==
    /\ pend # {} /\ pend' = {}
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, next, since, settled,
                   rec, view, tokA, used, tried>>

\* An arrival reads the record (a create answered that there is one).
Read(a) ==
    /\ \E v \in {rec} \cup (IF ReadCommittedRecord THEN {} ELSE {pend} \ {{}}) :
        /\ v # view[a]
        /\ view' = [view EXCEPT ![a] = v]
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, next, since, settled,
                   rec, pend, tokA, used, tried>>

\* An arrival adds the token it fetched to the record it read, which had none.
Add(a) ==
    /\ tokA[a] # 0
    /\ \E v \in view[a] :
        /\ v.tk = 0
        /\ RecordCAS => rec = {v}
        /\ LET w == [v EXCEPT !.tk = tokA[a]] IN
            /\ rec' = {w} /\ view' = [view EXCEPT ![a] = {w}]
            /\ Named(v.cli, tokA[a] - 1)
    /\ tokA' = [tokA EXCEPT ![a] = 0]
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, settled, pend, used, tried>>

\* A try of the request's n-th write, from arrival a, reaches r: under
\* the client id of the record a holds, the first serial as its floor,
\* and the record's token.
Try(a, r, n) ==
    /\ \E v \in view[a] :
        LET tk == IF TokenFromRecord THEN v.tk ELSE tokA[a] IN
        /\ tk # 0
        /\ Take(r, <<v.cli, n>>, 1, tk - 1)
    /\ tried' = IF KeyedRename THEN tried \cup {a} ELSE tried
    /\ UNCHANGED <<committed, gcp, low, next, since, settled, rec, pend, view, tokA, used>>

\* (The mistake.) An arrival that has sent no try finds that r would
\* refuse its write for its token, takes the write for never applied,
\* and names it anew with a token of now, as a coordinator does its own.
Rename(a, r, c) ==
    /\ KeyedRename /\ a \notin tried /\ c \in KCli \ used
    /\ \E v \in view[a], n \in 1..MaxSerial :
        v.tk # 0 /\ <<v.cli, n>> \notin ent[r] /\ v.tk < low[r]
    /\ \E t \in Tokens :
        /\ view' = [view EXCEPT ![a] = {[cli |-> c, tk |-> t + 1]}]
        /\ Named(c, t)
    /\ used' = used \cup {c}
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, settled, rec, pend, tokA, tried>>

\* The record is deleted: it is twice as old as a key is kept.
RecDelete ==
    /\ ~RecordKept /\ rec # {} /\ rec' = {}
    /\ UNCHANGED <<committed, log, gcp, low, ent, floor, last, next, since, settled,
                   pend, view, tokA, used, tried>>

\* ---- replication, abstractly ----

CommitNext(r) ==
    /\ Len(log[r]) > Len(committed)
    /\ Prefix(log[r], Len(committed)) = committed
    /\ committed' = Append(committed, log[r][Len(committed) + 1])
    /\ UNCHANGED <<log, gcp, low, ent, floor, last, next, since, settled, kvars>>

Learn(r, g) ==
    /\ g > gcp[r] /\ g <= Len(committed) /\ g <= Len(log[r])
    /\ Prefix(log[r], g) = Prefix(committed, g)
    /\ gcp' = [gcp EXCEPT ![r] = g]
    /\ UNCHANGED <<committed, log, low, ent, floor, last, next, since, settled, kvars>>

\* r rolls back every op above k.
Truncate(r, k) ==
    /\ k < Len(log[r])
    /\ log' = [log EXCEPT ![r] = Prefix(@, k)]
    /\ gcp' = [gcp EXCEPT ![r] = Min(@, k)]
    /\ ent' = [ent EXCEPT ![r] = IF UndoEntries
                                  THEN @ \ {log[r][i].id : i \in k + 1..Len(log[r])}
                                  ELSE @]
    /\ UNCHANGED <<committed, low, floor, last, next, since, settled, kvars>>

\* r takes the next op of src's log (a frame of ops, or the ops a copy ends with).
Install(r, src) ==
    /\ r # src
    /\ Len(log[r]) < Len(log[src])
    /\ Prefix(log[src], Len(log[r])) = log[r]
    /\ Append1(r, log[src][Len(log[r]) + 1])
    /\ UNCHANGED <<committed, gcp, low, next, since, settled, kvars>>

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
    /\ UNCHANGED <<committed, next, since, settled, kvars>>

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
    /\ UNCHANGED <<committed, next, since, settled, kvars>>

\* r forgets the clients whose last op is under h.
Trim(r, h) ==
    /\ h > low[r]
    /\ h <= (IF TrimCommitted THEN gcp[r] ELSE Len(log[r])) + 1
    /\ LET gone == {c \in Cli : last[r][c] < h} IN
        /\ ent' = [ent EXCEPT ![r] = {x \in @ : x[1] \notin gone}]
        /\ floor' = [floor EXCEPT ![r] = [c \in Cli |-> IF c \in gone THEN 0 ELSE @[c]]]
        /\ last' = [last EXCEPT ![r] = [c \in Cli |-> IF c \in gone THEN 0 ELSE @[c]]]
    /\ low' = [low EXCEPT ![r] = h]
    /\ UNCHANGED <<committed, log, gcp, next, since, settled, kvars>>

Next ==
    \/ \E c \in Cli : Create(c)
    \/ \E id \in Ids : Settle(id)
    \/ \E r \in Rep, id \in Ids, f \in 0..MaxSerial + 1 : Apply(r, id, f)
    \/ \E r \in Rep : CommitNext(r)
    \/ \E r \in Rep, g \in 1..MaxLen : Learn(r, g)
    \/ \E r \in Rep, k \in 0..MaxLen : Truncate(r, k)
    \/ \E r, src \in Rep : Install(r, src) \/ Reset(r, src) \/ Clone(r, src)
    \/ \E r \in Rep, h \in 1..MaxLen + 1 : Trim(r, h)
    \/ \E a \in Arr : Fetch(a) \/ Read(a) \/ Add(a)
    \/ \E a \in Arr, c \in KCli : Make(a, c) \/ MakeLost(a, c)
    \/ \E a \in Arr, r \in Rep, n \in 1..MaxSerial : Try(a, r, n)
    \/ \E a \in Arr, r \in Rep, c \in KCli : Rename(a, r, c)
    \/ RecDrop \/ RecDelete

Spec == Init /\ [][Next]_vars

Symm == Permutations(Rep)
SymmK == Permutations(Rep) \cup Permutations(Arr)

\* ---- what must hold ----

NoDupIn(s) == \A i, j \in 1..Len(s) : i # j => s[i].id # s[j].id

\* A request has at most one op in any log.
NoDup == \A r \in Rep : NoDupIn(log[r])
\* ... and in the committed history (weaker: follows from NoDup).
CommittedNoDup == NoDupIn(committed)

\* An entry's op is in the log: "already applied" is a true answer.
DupIsReal == \A r \in Rep : ent[r] \subseteq IdsOf(log[r])

\* A request a replica would take has no op in its log: "not applied",
\* a probe's answer when there is no entry and no refusal, is true.
TakenIsNew ==
    \A r \in Rep, id \in Created :
        (id \notin ent[r] /\ since[id] + 1 >= low[r] /\ id[2] >= floor[r][id[1]])
            => id \notin IdsOf(log[r])

\* The keyed request's n-th write is one write, whatever its name.
SameWrite(x, y) == x = y \/ (x[1] \in KCli /\ y[1] \in KCli /\ x[2] = y[2])
\* No log holds two ops of one write.
NoDupWrite ==
    \A r \in Rep : \A i, j \in 1..Len(log[r]) :
        i # j => ~SameWrite(log[r][i].id, log[r][j].id)

\* With a record that may be deleted: a write is applied twice only if a
\* second record was made, by an arrival that found none. An arrival that
\* still holds the first record does no harm, however late its tries.
DupOnlyAfterRemake == Cardinality(used) <= 1 => NoDupWrite

\* What makes the keyed request a client of the rules above: there is one
\* record and one client id; whoever holds a record holds that one, or
\* that one before it had its token; and the record's token is the token
\* of every write under its client id.
KeyedInv ==
    /\ Cardinality(rec) <= 1 /\ Cardinality(used) <= 1 /\ pend = {}
    /\ \A c \in KCli \ used : next[c] = 1
    /\ \A v \in rec \cup UNION {view[a] : a \in Arr} :
        /\ v.cli \in used
        /\ \E w \in rec : w.cli = v.cli /\ (v.tk = 0 \/ v.tk = w.tk)
        /\ v.tk # 0 => /\ next[v.cli] = MaxSerial + 1
                       /\ \A n \in 1..MaxSerial : since[<<v.cli, n>>] = v.tk - 1
        /\ v.tk = 0 => \/ next[v.cli] = 1
                       \/ \E w \in rec : w.cli = v.cli /\ w.tk # 0
    /\ \A r \in Rep : \A i \in 1..Len(log[r]) :
        log[r][i].id[1] \in KCli => log[r][i].id[1] \in used /\ log[r][i].fl = 1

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
\* Every arrival holds the record with its token, a write of the request
\* is committed, and a second replica has its entry: any arrival's try,
\* at either, is answered from it.
KeyedNeverAnswered ==
    ~ /\ \A a \in Arr : \E v \in view[a] : v.tk # 0
      /\ \E r1, r2 \in Rep : r1 # r2 /\ \E id \in ent[r1] \cap ent[r2] :
            id[1] \in KCli /\ id \in IdsOf(committed)
\* A replica that has a write of the request in its log would refuse a
\* try of it: it forgot, and the arrival is answered 410.
KeyedNeverRefused ==
    ~ \E r \in Rep, a \in Arr : \E v \in view[a] : \E n \in 1..MaxSerial :
        /\ v.tk # 0 /\ <<v.cli, n>> \in IdsOf(log[r])
        /\ <<v.cli, n>> \notin ent[r] /\ v.tk < low[r]
=============================================================================
