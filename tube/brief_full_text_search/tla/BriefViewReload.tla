--------------------------- MODULE BriefViewReload ---------------------------
(***************************************************************************)
(* Brief: a node's view of placement, its reload, and the locks around it. *)
(*                                                                         *)
(* A search resolves index names with the node's view (esAPI.viewState),   *)
(* not with a read of the control plane: that is Tube, its leader perhaps  *)
(* on another machine, and a search read it 8 times. The view carries the *)
(* ES aliases (and data streams, which behave the same and are left out),  *)
(* so their writer (esUpdate) bumps the placement version and reloads its  *)
(* own node's view before it returns; other nodes' poll loops see the new  *)
(* version and reload theirs.                                              *)
(*                                                                         *)
(* reload (node.go) holds recMu while it reads the control plane, installs *)
(* the view under n.mu, and reconciles: reconcile closes and opens local   *)
(* replicas, and Replica.Close takes the replica's r.mu and waits for its  *)
(* goroutines (r.wg). So a thread must not call reload while it holds     *)
(* something reconcile waits for. The threads:                            *)
(*                                                                         *)
(*  - poll:   the node's poll loop: reloads when the control-plane version *)
(*            differs from its view's, or when poked (RequestRefresh).     *)
(*  - http:   an alias change by an HTTP handler (applyAliasActions):     *)
(*            CAS the alias record, bump the version, reload.             *)
(*  - ism:    the same from the ISM runner, which holds its pass lock     *)
(*            throughout (os_ism_run.go).                                  *)
(*  - remote: an alias change made on another node: CAS and bump only.    *)
(*  - rep:    a local replica's goroutine: takes r.mu, and asks for a     *)
(*            reload by poking the poll loop (nodeEnv.RequestRefresh),    *)
(*            never by reloading itself, then exits.                      *)
(*  - search: reads the view under n.mu.                                  *)
(*                                                                         *)
(* Seeded bugs (each constant TRUE breaks a rule, except BumpOnAliasWrite, *)
(* which FALSE breaks):                                                    *)
(*  - ReplicaReloads:   the replica goroutine calls reload itself.        *)
(*  - WriteInReconcile: reconcile changes an alias (and so reloads),      *)
(*                      holding recMu.                                     *)
(*  - BumpOnAliasWrite = FALSE: the alias writer neither bumps nor reloads *)
(*                      (the code before the fix, with a cached view).    *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
  MaxWrites,        \* alias changes each of http, ism, remote makes
  MaxOpens,         \* times reconcile may (re)open the replica
  ReplicaReloads, WriteInReconcile, BumpOnAliasWrite

None == "none"
Threads == {"poll", "http", "ism", "remote", "rep", "search"}
Writers == {"http", "ism", "remote"}
Reloaders == {"poll", "http", "ism", "rep"}

VARIABLES
  cpVer, cpAlias,     \* the control plane: placement version, alias record version
  viewVer, viewAlias, \* the node's view
  recMu, nmu, repMu, pass, \* lock holders (None = free)
  repLive,            \* the replica is open
  repGo,              \* its goroutine is running (counted in r.wg)
  opens,              \* times reconcile has opened it
  refresh,            \* a RequestRefresh poke is pending
  pc, ret,            \* each thread's step, and where its reload returns
  rv, ra,             \* what a reload has read: version, alias
  writes,             \* alias changes each writer has made
  wrote,              \* the alias version a writer last wrote
  localDone,          \* highest alias version a local writer finished writing
  sAfter, sSeen       \* search: localDone when it began; the alias it read

vars == <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass,
          repLive, repGo, opens, refresh, pc, ret, rv, ra, writes, wrote,
          localDone, sAfter, sSeen>>

Init ==
  /\ cpVer = 0 /\ cpAlias = 0 /\ viewVer = 0 /\ viewAlias = 0
  /\ recMu = None /\ nmu = None /\ repMu = None /\ pass = None
  /\ repLive = TRUE /\ repGo = TRUE /\ opens = 0 /\ refresh = FALSE
  /\ pc = [t \in Threads |->
            CASE t = "poll"   -> "p_idle"
              [] t = "http"   -> "w_cas"
              [] t = "ism"    -> "i_pass"
              [] t = "remote" -> "w_cas"
              [] t = "rep"    -> "g_lock"
              [] t = "search" -> "s_begin"]
  /\ ret = [t \in Threads |-> "none"]
  /\ rv = [t \in Threads |-> 0] /\ ra = [t \in Threads |-> 0]
  /\ writes = [t \in Writers |-> 0] /\ wrote = [t \in Writers |-> 0]
  /\ localDone = 0 /\ sAfter = 0 /\ sSeen = 0

Goto(t, l) == pc' = [pc EXCEPT ![t] = l]
CallReload(t, back) == /\ pc' = [pc EXCEPT ![t] = "r_lock"]
                       /\ ret' = [ret EXCEPT ![t] = back]

\* ---------------- reload, run by thread t ----------------

RLock(t) ==
  /\ pc[t] = "r_lock" /\ recMu = None
  /\ recMu' = t /\ Goto(t, "r_ver")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, nmu, repMu, pass, repLive,
                 repGo, opens, refresh, ret, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

\* loadView reads the version first, then placement; loadESMeta the aliases.
RVer(t) ==
  /\ pc[t] = "r_ver"
  /\ rv' = [rv EXCEPT ![t] = cpVer] /\ Goto(t, "r_alias")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass, repLive,
                 repGo, opens, refresh, ret, ra, writes, wrote, localDone, sAfter, sSeen>>

RAlias(t) ==
  /\ pc[t] = "r_alias"
  /\ ra' = [ra EXCEPT ![t] = cpAlias] /\ Goto(t, "r_install")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass, repLive,
                 repGo, opens, refresh, ret, rv, writes, wrote, localDone, sAfter, sSeen>>

\* under n.mu: a view older than the installed one is dropped
RInstall(t) ==
  /\ pc[t] = "r_install" /\ nmu = None
  /\ IF rv[t] >= viewVer
       THEN /\ viewVer' = rv[t] /\ viewAlias' = ra[t]
       ELSE UNCHANGED <<viewVer, viewAlias>>
  /\ Goto(t, "r_reconcile")
  /\ UNCHANGED <<cpVer, cpAlias, recMu, nmu, repMu, pass, repLive,
                 repGo, opens, refresh, ret, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

\* reconcile: leave the replica, close it (Replica.Close: r.mu, then wait
\* for r.wg), or open it again (and start its goroutine). With
\* WriteInReconcile it may instead change an alias, which reloads.
RReconcile(t) ==
  /\ pc[t] = "r_reconcile"
  /\ \/ /\ Goto(t, "r_unlock")
        /\ UNCHANGED <<repLive, repGo, opens>>
     \/ /\ repLive /\ repMu = None
        /\ Goto(t, "r_closewait")
        /\ UNCHANGED <<repLive, repGo, opens>>
     \/ /\ ~repLive /\ ~repGo /\ opens < MaxOpens /\ pc["rep"] = "g_off"
        /\ repLive' = TRUE /\ repGo' = TRUE /\ opens' = opens + 1
        /\ pc' = [pc EXCEPT ![t] = "r_unlock", !["rep"] = "g_lock"]
     \/ /\ WriteInReconcile
        /\ Goto(t, "r_nested")
        /\ UNCHANGED <<repLive, repGo, opens>>
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass,
                 refresh, ret, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

\* Replica.Close: r.wg.Wait()
RCloseWait(t) ==
  /\ pc[t] = "r_closewait" /\ ~repGo
  /\ repLive' = FALSE /\ Goto(t, "r_unlock")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass,
                 repGo, opens, refresh, ret, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

\* an alias change from inside reconcile: its reload waits for recMu,
\* which this thread holds
RNested(t) ==
  /\ pc[t] = "r_nested" /\ recMu = None
  /\ Goto(t, "r_unlock")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass, repLive,
                 repGo, opens, refresh, ret, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

RUnlock(t) ==
  /\ pc[t] = "r_unlock"
  /\ recMu' = None /\ Goto(t, ret[t])
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, nmu, repMu, pass, repLive,
                 repGo, opens, refresh, ret, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

Reload(t) == RLock(t) \/ RVer(t) \/ RAlias(t) \/ RInstall(t) \/ RReconcile(t)
             \/ RCloseWait(t) \/ RNested(t) \/ RUnlock(t)

\* ---------------- the poll loop ----------------

PIdle ==
  /\ pc["poll"] = "p_idle"
  /\ cpVer # viewVer \/ refresh
  /\ refresh' = FALSE
  /\ CallReload("poll", "p_idle")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass, repLive,
                 repGo, opens, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

\* ---------------- alias writers (esUpdate) ----------------

ICanStart == pc["ism"] = "i_pass" /\ pass = None /\ writes["ism"] < MaxWrites

IPass ==
  /\ ICanStart
  /\ pass' = "ism" /\ Goto("ism", "w_cas")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, repLive,
                 repGo, opens, refresh, ret, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

WCas(t) ==
  /\ pc[t] = "w_cas" /\ writes[t] < MaxWrites
  /\ cpAlias' = cpAlias + 1 /\ wrote' = [wrote EXCEPT ![t] = cpAlias + 1]
  /\ Goto(t, "w_bump")
  /\ UNCHANGED <<cpVer, viewVer, viewAlias, recMu, nmu, repMu, pass, repLive,
                 repGo, opens, refresh, ret, rv, ra, writes, localDone, sAfter, sSeen>>

\* BumpVersion, then (on this node) reload
WBump(t) ==
  /\ pc[t] = "w_bump"
  /\ IF BumpOnAliasWrite \/ t = "remote" THEN cpVer' = cpVer + 1 ELSE UNCHANGED cpVer
  /\ IF BumpOnAliasWrite /\ t # "remote"
       THEN CallReload(t, "w_done")
       ELSE /\ Goto(t, "w_done") /\ UNCHANGED ret
  /\ UNCHANGED <<cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass, repLive,
                 repGo, opens, refresh, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

WDone(t) ==
  /\ pc[t] = "w_done"
  /\ writes' = [writes EXCEPT ![t] = writes[t] + 1]
  /\ localDone' = IF t = "remote" THEN localDone ELSE IF wrote[t] > localDone THEN wrote[t] ELSE localDone
  /\ IF t = "ism"
       THEN /\ pass' = None /\ Goto(t, "i_pass")
       ELSE /\ Goto(t, "w_cas") /\ UNCHANGED pass
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, repLive,
                 repGo, opens, refresh, ret, rv, ra, wrote, sAfter, sSeen>>

\* ---------------- the replica's goroutine ----------------

GLock ==
  /\ pc["rep"] = "g_lock" /\ repMu = None
  /\ repMu' = "rep" /\ Goto("rep", "g_work")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, pass, repLive,
                 repGo, opens, refresh, ret, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

\* releases r.mu, then asks for a reload (UpdateShardCfg's end)
GWork ==
  /\ pc["rep"] = "g_work"
  /\ repMu' = None
  /\ IF ReplicaReloads
       THEN /\ CallReload("rep", "g_exit") /\ UNCHANGED refresh
       ELSE /\ refresh' = TRUE /\ Goto("rep", "g_exit") /\ UNCHANGED ret
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, pass, repLive,
                 repGo, opens, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

GExit ==
  /\ pc["rep"] = "g_exit"
  /\ repGo' = FALSE /\ Goto("rep", "g_off")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass, repLive,
                 opens, refresh, ret, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

\* ---------------- a search ----------------

SBegin ==
  /\ pc["search"] = "s_begin"
  /\ sAfter' = localDone /\ Goto("search", "s_read")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass, repLive,
                 repGo, opens, refresh, ret, rv, ra, writes, wrote, localDone, sSeen>>

\* curView, under n.mu
SRead ==
  /\ pc["search"] = "s_read" /\ nmu = None
  /\ sSeen' = viewAlias /\ Goto("search", "s_done")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass, repLive,
                 repGo, opens, refresh, ret, rv, ra, writes, wrote, localDone, sAfter>>

SAgain ==
  /\ pc["search"] = "s_done" /\ localDone > sAfter
  /\ Goto("search", "s_begin")
  /\ UNCHANGED <<cpVer, cpAlias, viewVer, viewAlias, recMu, nmu, repMu, pass, repLive,
                 repGo, opens, refresh, ret, rv, ra, writes, wrote, localDone, sAfter, sSeen>>

Step ==
  \/ PIdle \/ IPass \/ GLock \/ GWork \/ GExit \/ SBegin \/ SRead \/ SAgain
  \/ \E t \in Reloaders : Reload(t)
  \/ \E t \in Writers : WCas(t) \/ WBump(t) \/ WDone(t)

\* Everything has finished: every writer has made all its changes and is
\* back at its start, the replica's goroutine has exited, and the view is
\* current. (The poll loop and the search then wait for ever, as they do.)
Finished ==
  /\ \A t \in Writers : writes[t] = MaxWrites
  /\ pc["http"] = "w_cas" /\ pc["remote"] = "w_cas" /\ pc["ism"] = "i_pass"
  /\ pc["rep"] = "g_off" /\ pc["poll"] = "p_idle"
  /\ viewVer = cpVer /\ ~refresh

Next == Step \/ (Finished /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars /\ WF_vars(Step)

\* ---------------- properties ----------------

TypeOK ==
  /\ recMu \in Threads \cup {None} /\ nmu \in Threads \cup {None}
  /\ repMu \in Threads \cup {None} /\ pass \in Threads \cup {None}
  /\ repLive \in BOOLEAN /\ repGo \in BOOLEAN /\ refresh \in BOOLEAN

\* No deadlock: until everything has finished, some thread can move.
DeadlockFree == Finished \/ ENABLED Step

\* A node's view never goes back.
ViewMonotonic == [][viewVer' >= viewVer]_vars

\* Read your writes: once a local alias change has returned, the node's
\* view has it, so a search that begins then resolves the alias from the
\* view (with no control-plane call).
SearchSeesLocalWrites == pc["search"] = "s_done" => sSeen >= sAfter

\* Every alias change, also one made on another node, reaches the view.
Converges == <>[](viewAlias = cpAlias)
=============================================================================
