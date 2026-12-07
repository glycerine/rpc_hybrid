---------------------------- MODULE BriefPlacement ----------------------------
(***************************************************************************)
(* The controller's index lifecycle: create, assign (shard map + shard     *)
(* configs + catalog ready) and delete, as the planner plans them and the  *)
(* CAS appliers in controller.go write them.                               *)
(*                                                                         *)
(* One index name with one shard; copysets CS; each index incarnation has  *)
(* a fresh UUID. The control-plane records are                             *)
(*   catalog   the brief-catalog record of the name: state and UUID        *)
(*   smap      the brief-shardmap record: UUID and the copyset of shard 0  *)
(*   cfg[x]    the ShardCfg of shard 0 in copyset x's record, NoU when     *)
(*             absent, else the UUID of the incarnation that wrote it      *)
(*             (a ghost in the original code, a real field once FIXED)     *)
(* Each is written by its own CAS; an action's steps are separate CASes.   *)
(* Controllers plan from a snapshot and may apply after the world moved    *)
(* (a stale controller: lease lost, or slow) and may stop between any two  *)
(* steps (crash or lease loss). Lease fencing is not modelled: the         *)
(* appliers' own re-validation must make every interleaving safe.          *)
(*                                                                         *)
(* FIXED = FALSE is the applier as first written; TRUE is the fix:         *)
(*   - assign writes configs on the stored map's copysets, not its own    *)
(*     plan's, and refuses a slot holding another incarnation's config;    *)
(*   - delete removes only its own incarnation's map, configs and catalog; *)
(*   - assign writes the map only into an empty slot (or finds its own);  *)
(*   - the planner prunes configs no live incarnation maps (Prune) and a  *)
(*     map of a dead incarnation (PruneMap);                              *)
(*   - reconcile serves a config only if its UUID is the catalog's and    *)
(*     the map places the shard on that copyset (Served).                  *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Ctl, CS, UUIDs, NoU, FIXED

States == {"none", "creating", "ready", "deleting"}
Ops    == {"idle", "assign", "delete", "prune", "prunemap"}

VARIABLES catalog, smap, cfg, used, pc

vars == <<catalog, smap, cfg, used, pc>>

Idle == [op |-> "idle", u |-> NoU, x |-> CHOOSE x \in CS : TRUE, step |-> 0, todo |-> {}]

TypeOK ==
  /\ catalog \in [st : States, u : UUIDs \cup {NoU}]
  /\ smap \in [u : UUIDs \cup {NoU}, cs : CS]
  /\ cfg \in [CS -> UUIDs \cup {NoU}]
  /\ used \subseteq UUIDs
  /\ \A c \in Ctl : pc[c].op \in Ops /\ pc[c].todo \subseteq CS

Init ==
  /\ catalog = [st |-> "none", u |-> NoU]
  /\ smap = [u |-> NoU, cs |-> CHOOSE x \in CS : TRUE]
  /\ cfg = [x \in CS |-> NoU]
  /\ used = {}
  /\ pc = [c \in Ctl |-> Idle]

(* ---- clients ---- *)
Create(u) ==
  /\ catalog.st = "none" /\ u \notin used
  /\ catalog' = [st |-> "creating", u |-> u]
  /\ used' = used \cup {u}
  /\ UNCHANGED <<smap, cfg, pc>>

UserDelete ==
  /\ catalog.st \in {"creating", "ready"}
  /\ catalog' = [catalog EXCEPT !.st = "deleting"]
  /\ UNCHANGED <<smap, cfg, used, pc>>

(* ---- planner (pure, from a snapshot taken now) ---- *)
Orphan(x) ==
  LET g == cfg[x] IN
  /\ g # NoU
  /\ \/ catalog.u # g
     \/ catalog.st = "ready" /\ smap.u = g /\ smap.cs # x

PlanAssign(c) ==
  /\ pc[c].op = "idle" /\ catalog.st = "creating"
  /\ IF smap.u = catalog.u
       THEN pc' = [pc EXCEPT ![c] = [op |-> "assign", u |-> catalog.u, x |-> smap.cs, step |-> 1, todo |-> {}]]
       ELSE \E x \in CS :
              pc' = [pc EXCEPT ![c] = [op |-> "assign", u |-> catalog.u, x |-> x, step |-> 1, todo |-> {}]]
  /\ UNCHANGED <<catalog, smap, cfg, used>>

PlanDelete(c) ==
  /\ pc[c].op = "idle" /\ catalog.st = "deleting"
  /\ pc' = [pc EXCEPT ![c] = [op |-> "delete", u |-> catalog.u, x |-> pc[c].x, step |-> 1,
                              todo |-> {x \in CS : cfg[x] # NoU}]]
  /\ UNCHANGED <<catalog, smap, cfg, used>>

PlanPruneMap(c) ==
  /\ FIXED /\ pc[c].op = "idle" /\ smap.u # NoU /\ smap.u # catalog.u
  /\ pc' = [pc EXCEPT ![c] = [op |-> "prunemap", u |-> smap.u, x |-> pc[c].x, step |-> 1, todo |-> {}]]
  /\ UNCHANGED <<catalog, smap, cfg, used>>

PlanPrune(c) ==
  /\ FIXED /\ pc[c].op = "idle"
  /\ \E x \in CS : Orphan(x) /\
       pc' = [pc EXCEPT ![c] = [op |-> "prune", u |-> cfg[x], x |-> x, step |-> 1, todo |-> {}]]
  /\ UNCHANGED <<catalog, smap, cfg, used>>

Plan(c) == PlanAssign(c) \/ PlanDelete(c) \/ PlanPruneMap(c) \/ PlanPrune(c)

(* The planner lists prunes before assigns and the controller applies a
   plan in order, so an assign is applied only once the prunes it needs
   are done. Spec checks safety with an unordered planner (a superset);
   LiveSpec uses the order. *)
PruneWork == (smap.u # NoU /\ smap.u # catalog.u) \/ \E x \in CS : Orphan(x)
PlanAssignInOrder(c) == PlanAssign(c) /\ ~PruneWork

(* A controller may stop between any two CASes. *)
Abandon(c) ==
  /\ pc[c].op # "idle"
  /\ pc' = [pc EXCEPT ![c] = Idle]
  /\ UNCHANGED <<catalog, smap, cfg, used>>

Done(c) == pc' = [pc EXCEPT ![c] = Idle]
Next1(c) == pc' = [pc EXCEPT ![c].step = @ + 1]

(* ---- assign: map, then the shard config, then catalog ready ---- *)
AssignMap(c) ==
  LET a == pc[c] IN
  /\ a.op = "assign" /\ a.step = 1
  /\ IF ~FIXED
       THEN /\ smap' = IF smap.u = a.u THEN smap ELSE [u |-> a.u, cs |-> a.x]
            /\ Next1(c)
       ELSE \* FIXED: write only into an empty slot, never over another
            \* incarnation's map; continue on the copyset the stored map names
            IF smap.u \in {NoU, a.u}
              THEN /\ smap' = IF smap.u = a.u THEN smap ELSE [u |-> a.u, cs |-> a.x]
                   /\ pc' = [pc EXCEPT ![c].step = 2, ![c].x = smap'.cs]
              ELSE UNCHANGED smap /\ Done(c)
  /\ UNCHANGED <<catalog, cfg, used>>

AssignCfg(c) ==
  LET a == pc[c] IN
  /\ a.op = "assign" /\ a.step = 2
  /\ IF cfg[a.x] = NoU
       THEN cfg' = [cfg EXCEPT ![a.x] = a.u] /\ Next1(c)
       ELSE IF ~FIXED \/ cfg[a.x] = a.u
              THEN UNCHANGED cfg /\ Next1(c)       \* "exists": no change
              ELSE UNCHANGED cfg /\ Done(c)        \* FIXED: another incarnation's; fail, replan later
  /\ UNCHANGED <<catalog, smap, used>>

AssignReady(c) ==
  LET a == pc[c] IN
  /\ a.op = "assign" /\ a.step = 3
  /\ catalog' = IF catalog = [st |-> "creating", u |-> a.u]
                  THEN [catalog EXCEPT !.st = "ready"] ELSE catalog
  /\ Done(c)
  /\ UNCHANGED <<smap, cfg, used>>

(* ---- delete: configs (one CAS per copyset), map, catalog ---- *)
DeleteCfg(c) ==
  LET a == pc[c] IN
  /\ a.op = "delete" /\ a.step = 1
  /\ \E x \in a.todo :
       /\ cfg' = IF cfg[x] # NoU /\ (~FIXED \/ cfg[x] = a.u)
                   THEN [cfg EXCEPT ![x] = NoU] ELSE cfg
       /\ pc' = [pc EXCEPT ![c].todo = @ \ {x}]
  /\ UNCHANGED <<catalog, smap, used>>

DeleteMap(c) ==
  LET a == pc[c] IN
  /\ a.op = "delete" /\ a.step = 1 /\ a.todo = {}
  /\ smap' = IF smap.u # NoU /\ (~FIXED \/ smap.u = a.u)
               THEN [smap EXCEPT !.u = NoU] ELSE smap
  /\ Next1(c)
  /\ UNCHANGED <<catalog, cfg, used>>

DeleteCatalog(c) ==
  LET a == pc[c] IN
  /\ a.op = "delete" /\ a.step = 2
  /\ catalog' = IF catalog.st = "deleting" /\ (~FIXED \/ catalog.u = a.u)
                  THEN [st |-> "none", u |-> NoU] ELSE catalog
  /\ Done(c)
  /\ UNCHANGED <<smap, cfg, used>>

(* ---- prune (FIXED only): remove a config of an incarnation no one serves ---- *)
PruneCfg(c) ==
  LET a == pc[c] IN
  /\ a.op = "prune"
  /\ cfg' = IF cfg[a.x] = a.u THEN [cfg EXCEPT ![a.x] = NoU] ELSE cfg
  /\ Done(c)
  /\ UNCHANGED <<catalog, smap, used>>

PruneMap(c) ==
  LET a == pc[c] IN
  /\ a.op = "prunemap"
  /\ smap' = IF smap.u = a.u THEN [smap EXCEPT !.u = NoU] ELSE smap
  /\ Done(c)
  /\ UNCHANGED <<catalog, cfg, used>>

Next ==
  \/ \E u \in UUIDs : Create(u)
  \/ UserDelete
  \/ \E c \in Ctl :
       \/ Plan(c) \/ Abandon(c)
       \/ AssignMap(c) \/ AssignCfg(c) \/ AssignReady(c)
       \/ DeleteCfg(c) \/ DeleteMap(c) \/ DeleteCatalog(c)
       \/ PruneCfg(c) \/ PruneMap(c)

Spec == Init /\ [][Next]_vars

(* Liveness: once controllers stop failing (no Abandon), every step they
   can take is eventually taken. *)
Steps(c) == AssignMap(c) \/ AssignCfg(c) \/ AssignReady(c) \/ DeleteCfg(c) \/ DeleteMap(c)
            \/ DeleteCatalog(c) \/ PruneCfg(c) \/ PruneMap(c)
LiveNext == \/ \E u \in UUIDs : Create(u)
            \/ UserDelete
            \/ \E c \in Ctl : \/ PlanAssignInOrder(c) \/ PlanDelete(c) \/ PlanPruneMap(c)
                             \/ PlanPrune(c) \/ Steps(c)
LiveSpec == Init /\ [][LiveNext]_vars
            /\ \A c \in Ctl : /\ WF_vars(PlanAssignInOrder(c)) /\ WF_vars(PlanDelete(c))
                              /\ WF_vars(PlanPruneMap(c)) /\ WF_vars(PlanPrune(c))
                              /\ WF_vars(Steps(c))

Symm == Permutations(Ctl)

(* ---- properties ---- *)

(* reconcile opens a replica of shard 0 on copyset x's members *)
Served(x) ==
  /\ catalog.st = "ready"
  /\ smap.u = catalog.u
  /\ cfg[x] # NoU
  /\ FIXED => (cfg[x] = catalog.u /\ smap.cs = x)

(* A ready index is servable: its map is its own and the copyset the map
   names holds a config for the shard. Otherwise writes and searches to
   the shard fail forever (the planner only assigns creating indexes). *)
ReadyIsServable ==
  catalog.st = "ready" =>
    /\ smap.u = catalog.u
    /\ cfg[smap.cs] # NoU

(* No two copysets serve the shard at once. *)
SingleHome == \A x, y \in CS : Served(x) /\ Served(y) => x = y

(* Every create completes or is deleted; every delete completes. *)
CreateCompletes == \A u \in UUIDs :
  catalog = [st |-> "creating", u |-> u] ~> catalog # [st |-> "creating", u |-> u]
DeleteCompletes == \A u \in UUIDs :
  catalog = [st |-> "deleting", u |-> u] ~> catalog.st = "none"

(* A dead incarnation's records never resurface as the live one's map. *)
MapIsLive == smap.u # NoU /\ catalog.st = "ready" => smap.u = catalog.u
=============================================================================
