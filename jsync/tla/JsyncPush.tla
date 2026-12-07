------------------------------ MODULE JsyncPush ------------------------------
(***************************************************************************)
(* The jsync single-file push protocol: the local Giver (giver.go) and the *)
(* remote Taker (taker.go) over one rpc_hybrid circuit, at the level of    *)
(* FragOps. Which branch each side takes depends on the two files; the     *)
(* model chooses that "world" nondeterministically at the start, so every  *)
(* branch is explored:                                                     *)
(*                                                                         *)
(*   exists    the taker already has the path                              *)
(*   sizeEq    ... with the giver's size                                   *)
(*   mtimeEq   ... and modification time        -> 7 FileSizeModTimeMatch *)
(*   hashEq    same size, other mtime, same contents (34/35 hash check)    *)
(*   tSize0    the taker's file is empty (it then sends no chunk packs)    *)
(*   gone      the giver's file vanished before it sends the plan          *)
(*   gSize0    the giver's file is empty (plan of size 0)                  *)
(*   zeroTail  a size-0 plan is still followed by a HeavyDiffChunksLast    *)
(*                                                                         *)
(* Channels are the circuit's two directions: reliable and FIFO, as        *)
(* rpc_hybrid promises. A side that returns closes the circuit: its        *)
(* CallPeerEndCircuit ("END") ends the other side's loop; frames to a side *)
(* that has returned are dropped (the pump's "no circuit" drop).           *)
(*                                                                         *)
(* LossyFin = TRUE lets the two FIN helpers (ackBackFINToGiver,            *)
(* ackBackFINToTaker in service.go) fail to send their frame. Every other  *)
(* send is panicOn(err): a failure there crashes, it does not hang.        *)
(*   FinFailCloses: the fix -- a failed FIN send closes the circuit        *)
(*     (sendFIN); without it the error was discarded and the frame lost.   *)
(*   LostFrames: rpc_hybrid may lose any frame it reported sent, END       *)
(*     included (not expected; the defence in depth).                      *)
(*   IdleTimeout: the fix for that -- a side that has waited with nothing  *)
(*     arriving closes the circuit with ErrFrameIdleTimeout.               *)
(***************************************************************************)
EXTENDS Sequences, Naturals

CONSTANTS LossyFin, FinFailCloses, LostFrames, IdleTimeout

VARIABLES w, g, t, g2t, t2g, tChecked

vars == <<w, g, t, g2t, t2g, tChecked>>

Bool == BOOLEAN
Worlds == [exists : Bool, sizeEq : Bool, mtimeEq : Bool, hashEq : Bool,
           tSize0 : Bool, gone : Bool, gSize0 : Bool, zeroTail : Bool]
\* only coherent worlds: equal size and time or contents need a file
Coherent(x) ==
  /\ x.sizeEq => x.exists
  /\ x.mtimeEq => x.sizeEq
  /\ x.hashEq => x.sizeEq
  /\ x.tSize0 => x.exists
  /\ (x.exists /\ x.sizeEq) => (x.tSize0 <=> x.gSize0)

GStates == {"loop", "chunks", "done"}
TStates == {"none", "loop", "done"}

TypeOK ==
  /\ w \in Worlds /\ g \in GStates /\ t \in TStates /\ tChecked \in Bool

Init ==
  /\ w \in {x \in Worlds : Coherent(x)}
  /\ g = "loop" /\ t = "none" /\ tChecked = FALSE
  /\ g2t = <<"req">>          \* 1 RequestRemoteToTake: the circuit's first frag
  /\ t2g = <<>>

\* send helpers; a returned side's inbound frames are dropped, and with
\* LostFrames a send may be lost in transit
ToT(ms) == \/ g2t' = IF t = "done" THEN g2t ELSE g2t \o ms
           \/ LostFrames /\ UNCHANGED g2t
ToG(ms) == \/ t2g' = IF g = "done" THEN t2g ELSE t2g \o ms
           \/ LostFrames /\ UNCHANGED t2g
\* FIN helpers (sendFIN): sent; or the send fails and is either ignored
\* (the frame is lost) or, FinFailCloses, closes the circuit
TFin(pre, ts) == \/ t' = ts /\ ToG(pre \o <<"fin16">>)
                 \/ LossyFin /\ ~FinFailCloses /\ t' = ts /\ ToG(pre)
                 \/ LossyFin /\ FinFailCloses /\ t' = "done" /\ ToG(pre \o <<"END">>)
GFin == \/ g' = g /\ ToT(<<"fin15">>)
        \/ LossyFin /\ ~FinFailCloses /\ g' = g /\ UNCHANGED g2t
        \/ LossyFin /\ FinFailCloses /\ g' = "done" /\ ToT(<<"END">>)

\* ---------------- Taker ----------------
\* send LightRequestEnclosed (8), then chunk packs if its file is not empty
TLight == IF w.exists /\ ~w.tSize0 THEN <<"light8", "chunksLast">> ELSE <<"light8">>

TRecv ==
  /\ t # "done" /\ g2t # <<>>
  /\ LET m == Head(g2t) IN
     /\ g2t' = Tail(g2t)
     /\ CASE m = "END" ->
               t' = "done" /\ UNCHANGED <<t2g, tChecked>>
          [] m = "fin15" ->                               \* AckBackFIN_ToTaker: return, close
               t' = "done" /\ ToG(<<"END">>) /\ UNCHANGED tChecked
          [] m = "req" ->
               /\ IF w.exists /\ w.sizeEq /\ w.mtimeEq
                    THEN TFin(<<"match7">>, "loop")
                    ELSE t' = "loop" /\
                         IF w.exists /\ w.sizeEq
                           THEN ToG(<<"check34">>)         \* ToGiverSizeMatchButCheckHash
                           ELSE ToG(TLight)
               /\ tChecked' = (w.exists /\ w.sizeEq /\ ~w.mtimeEq)
          [] m = "ack35" ->                               \* hash check answer
               /\ UNCHANGED tChecked
               /\ IF w.hashEq THEN TFin(<<>>, t) ELSE t' = t /\ ToG(TLight)
          [] m = "meta14" ->                              \* ToTakerMetaUpdateAtLeast
               UNCHANGED tChecked /\ TFin(<<>>, t)
          [] m = "plan11del" ->                           \* plan: file deleted on giver
               UNCHANGED tChecked /\ TFin(<<>>, t)
          [] m = "plan11zero" ->                          \* plan of size 0: ack all read
               UNCHANGED <<t, tChecked>> /\ ToG(<<"ackAll">>)
          [] m = "plan11" ->
               UNCHANGED <<t, tChecked, t2g>>
          [] m = "last10" ->                              \* HeavyDiffChunksLast
               UNCHANGED <<t, tChecked>> /\ ToG(<<"ackAll">>)
  /\ UNCHANGED <<w, g>>

\* ---------------- Giver ----------------
GPlan == IF w.gone THEN <<"plan11del">>
         ELSE IF w.exists /\ w.hashEq THEN <<"meta14">>
         ELSE IF w.gSize0 THEN (IF w.zeroTail THEN <<"plan11zero", "last10">> ELSE <<"plan11zero">>)
         ELSE <<"plan11", "last10">>

GRecv ==
  /\ g # "done" /\ t2g # <<>>
  /\ LET m == Head(t2g) IN
     /\ t2g' = Tail(t2g)
     /\ IF g = "chunks"
          THEN \* getMoreChunks: only chunk packs are expected
               IF m = "chunksLast" THEN g' = "loop" /\ ToT(GPlan)
               ELSE IF m = "END" THEN g' = "done" /\ UNCHANGED g2t
               ELSE g' = "crash" /\ UNCHANGED g2t  \* panic("unexpected: fragX")
          ELSE CASE m = "END" ->
                      g' = "done" /\ UNCHANGED g2t
                 [] m = "fin16" ->                        \* AckBackFIN_ToGiver: return, close
                      g' = "done" /\ ToT(<<"END">>)
                 [] m = "check34" ->
                      UNCHANGED g /\ ToT(<<"ack35">>)
                 [] m = "match7" ->
                      GFin
                 [] m = "ackAll" ->                       \* FileAllReadAckToGiver
                      GFin
                 [] m = "light8" ->
                      IF w.exists /\ ~w.tSize0
                        THEN g' = "chunks" /\ UNCHANGED g2t
                        ELSE UNCHANGED g /\ ToT(GPlan)
                 [] m = "chunksLast" ->
                      g' = "crash" /\ UNCHANGED g2t   \* chunks outside getMoreChunks
  /\ UNCHANGED <<w, t, tChecked>>

\* frames that reach a side after it returned are dropped
Drop ==
  \/ t = "done" /\ g2t # <<>> /\ g2t' = Tail(g2t) /\ UNCHANGED <<w, g, t, t2g, tChecked>>
  \/ g = "done" /\ t2g # <<>> /\ t2g' = Tail(t2g) /\ UNCHANGED <<w, g, t, g2t, tChecked>>

\* IdleTimeout: a side waiting with nothing to receive gives up and closes
\* the circuit (its END may itself be lost with LostFrames).
TTimeout == /\ IdleTimeout /\ t = "loop" /\ g2t = <<>>
            /\ t' = "done" /\ ToG(<<"END">>)
            /\ UNCHANGED <<w, g, g2t, tChecked>>
GTimeout == /\ IdleTimeout /\ g \in {"loop", "chunks"} /\ t2g = <<>>
            /\ g' = "done" /\ ToT(<<"END">>)
            /\ UNCHANGED <<w, t, t2g, tChecked>>

Finished == g = "done" /\ t \in {"done", "none"} /\ g2t = <<>> /\ t2g = <<>>

Next == TRecv \/ GRecv \/ Drop \/ TTimeout \/ GTimeout \/ (Finished /\ UNCHANGED vars)

\* Timeouts are weakly fair: a wait with nothing arriving eventually ends.
Spec == Init /\ [][Next]_vars /\ WF_vars(TRecv) /\ WF_vars(GRecv) /\ WF_vars(Drop)
        /\ WF_vars(TTimeout) /\ WF_vars(GTimeout)

\* ---------------- properties ----------------
NoCrash == g # "crash"
\* Hung: both sides wait for a frame and none is in flight.
NotHung == ~(g \in {"loop", "chunks"} /\ t \in {"none", "loop"} /\ g2t = <<>> /\ t2g = <<>>)
Terminates == <>Finished
=============================================================================
