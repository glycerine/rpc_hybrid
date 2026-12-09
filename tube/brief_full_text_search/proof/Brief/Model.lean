/-
Brief: who may serve reads across a change of primary.

The model of `tla/BriefHandoffLease.tla` with the corrected rules, for any
set of nodes, any number of writes and terms, and any times. `README.md`
maps it to the Go code.
-/
namespace Brief

/-- A shard's configuration as the control plane records it. Every change
bumps the term. -/
structure Cfg (Node : Type) where
  term : Nat
  primary : Node
  inSync : Node → Prop

/-- The state of one shard. Writes are numbered. -/
structure State (Node : Type) where
  /-- real time -/
  now : Nat
  /-- the shard's configuration in the control plane -/
  cfg : Cfg Node
  /-- a node's cached copy of the record -/
  view : Node → Cfg Node
  /-- the newest term a node has seen; it takes no frame of an older one -/
  known : Node → Nat
  /-- the writes a node's store holds -/
  holds : Node → Nat → Prop
  /-- the number of the next write -/
  nextW : Nat
  /-- the writes acknowledged to a client -/
  acked : Nat → Prop
  /-- `ackT p b`: when `b` last took a frame of `p`'s view (0: never) -/
  ackT : Node → Node → Nat
  /-- `ackd p b`: the writes `b` held then -/
  ackd : Node → Node → Nat → Prop
  /-- when a node last took a frame, or restarted -/
  lastAccept : Node → Nat
  /-- a backup's read lease: it serves reads before this time -/
  readUntil : Node → Nat
  /-- `leaseEnd p b`: `p`'s bound on the leases it granted `b` -/
  leaseEnd : Node → Node → Nat
  /-- `want p b`: `p` is joining `b`, and already counts it as in sync -/
  want : Node → Node → Prop
  /-- history: `since T n` says `n` was in sync in a record of term `T` or later -/
  since : Nat → Node → Prop
  /-- history: the term of the view a write was acknowledged in -/
  ackTerm : Nat → Nat
  /-- history: the term of the view that last granted a node a lease -/
  lt : Node → Nat

variable {Node : Type} [DecidableEq Node]

/-- `p` is the primary of its own view. -/
def PV (s : State Node) (p : Node) : Prop := (s.view p).primary = p

/-- `p` leads: it is the primary of its view and has seen no newer term. -/
def Leads (s : State Node) (p : Node) : Prop := PV s p ∧ (s.view p).term = s.known p

/-- The backups `p` needs: the in-sync set of its view and those it is joining. -/
def Needs (s : State Node) (p b : Node) : Prop := (s.view p).inSync b ∨ s.want p b

/-- `p`'s read authority: every backup it needs took a frame of its view
less than `B` ago. -/
def Auth (B : Nat) (s : State Node) (p : Node) : Prop :=
  ∀ b, b ≠ p → Needs s p b → 0 < s.ackT p b ∧ s.now < s.ackT p b + B

/-- The control plane's record becomes `c`. -/
def State.setRec (s : State Node) (c : Cfg Node) : State Node :=
  { s with cfg := c, since := fun T n => s.since T n ∨ (T ≤ c.term ∧ c.inSync n) }

/-- `n` loads the record: it must hear from its backups again. -/
def State.load (s : State Node) (n : Node) : State Node :=
  { s with
    view := fun x => if x = n then s.cfg else s.view x
    known := fun x => if x = n then max (s.known n) s.cfg.term else s.known x
    ackT := fun x y => if x = n then 0 else s.ackT x y
    ackd := fun x y w => if x = n then False else s.ackd x y w
    want := fun x y => if x = n then False else s.want x y }

/-- `b` takes a frame from `p`: it adopts `p`'s writes, and `p` learns it. -/
def State.framed (s : State Node) (p b : Node) : State Node :=
  { s with
    known := fun x => if x = b then (s.view p).term else s.known x
    holds := fun x w => if x = b then s.holds p w else s.holds x w
    lastAccept := fun x => if x = b then s.now else s.lastAccept x
    ackT := fun x y => if x = p ∧ y = b then s.now else s.ackT x y
    ackd := fun x y w => if x = p ∧ y = b then s.holds p w else s.ackd x y w }

/-- The frame also grants `b` a read lease, `B` from `b`'s previous answer. -/
def State.granted (B : Nat) (s : State Node) (p b : Node) : State Node :=
  { s.framed p b with
    readUntil := fun x => if x = b then max (s.readUntil b) (s.ackT p b + B) else s.readUntil x
    leaseEnd := fun x y =>
      if x = p ∧ y = b then max (s.leaseEnd p b) (s.ackT p b + B) else s.leaseEnd x y
    lt := fun x => if x = b then (s.view p).term else s.lt x }

/-- `n` restarts: it keeps its store and the newest term it saw, and loads
the record; its clock for "the last frame I took" starts now. -/
def State.restarted (s : State Node) (n : Node) : State Node :=
  { s.load n with
    readUntil := fun x => if x = n then 0 else s.readUntil x
    leaseEnd := fun x y => if x = n then 0 else s.leaseEnd x y
    lastAccept := fun x => if x = n then s.now else s.lastAccept x }

/-- One step of the system. `B` bounds a lease, in real time. -/
inductive Step (B : Nat) : State Node → State Node → Prop
  /-- time passes -/
  | tick (s : State Node) (t : Nat) : s.now ≤ t → Step B s { s with now := t }
  /-- a leading primary applies a new write -/
  | write (s : State Node) (p : Node) : Leads s p →
      Step B s { s with
        holds := fun n w => s.holds n w ∨ (n = p ∧ w = s.nextW)
        nextW := s.nextW + 1 }
  /-- a backup takes a frame of a term no older than it has seen -/
  | frame (s : State Node) (p b : Node) :
      Leads s p → b ≠ p → s.known b ≤ (s.view p).term → Step B s (s.framed p b)
  /-- the frame grants a read lease: only to an in-sync backup that has
  answered in this view, and only while the primary has read authority -/
  | grant (s : State Node) (p b : Node) :
      Leads s p → b ≠ p → s.known b ≤ (s.view p).term →
      (s.view p).inSync b → 0 < s.ackT p b → Auth B s p → Step B s (s.granted B p b)
  /-- a leading primary acknowledges a write: past its fence, with the
  write on every backup it needs, and on every other backup whose lease
  from it may still run -/
  | commit (s : State Node) (p : Node) (w : Nat) :
      Leads s p → s.holds p w → ¬ s.acked w → s.lastAccept p + 2 * B ≤ s.now →
      (∀ b, b ≠ p → Needs s p b → s.ackd p b w) →
      (∀ b, b ≠ p → ¬ Needs s p b → s.ackd p b w ∨ s.leaseEnd p b ≤ s.now) →
      Step B s { s with
        acked := fun v => s.acked v ∨ v = w
        ackTerm := fun v => if v = w then (s.view p).term else s.ackTerm v }
  /-- a primary starts to count a backup as in sync, before joining it:
  one that answered a frame of its view less than `B` ago -/
  | want (s : State Node) (p b : Node) :
      0 < s.ackT p b → s.now < s.ackT p b + B →
      Step B s { s with want := fun x y => s.want x y ∨ (x = p ∧ y = b) }
  /-- the primary's CAS adds to the in-sync set a backup it counts already
  and that holds all its writes. The CAS may take effect at any later
  time, and the primary learns the outcome only when it next loads the
  record. -/
  | join (s : State Node) (p b : Node) :
      s.view p = s.cfg → s.cfg.primary = p → ¬ s.cfg.inSync b → s.want p b →
      (∀ w, s.ackd p b w ↔ s.holds p w) →
      Step B s (s.setRec ⟨s.cfg.term + 1, p, fun n => s.cfg.inSync n ∨ n = b⟩)
  /-- any other change of the record: a new primary from the in-sync set,
  an in-sync set no larger. The controller's failover, drain and move, and
  a primary's own shrink. No lease or liveness is asked of anyone. -/
  | control (s : State Node) (c : Cfg Node) :
      c.term = s.cfg.term + 1 → c.inSync c.primary → (∀ n, c.inSync n → s.cfg.inSync n) →
      Step B s (s.setRec c)
  /-- a node loads the record -/
  | refresh (s : State Node) (n : Node) : Step B s (s.load n)
  /-- a node restarts -/
  | restart (s : State Node) (n : Node) : Step B s (s.restarted n)

/-- A shard as formed: one config that every node has loaded, no writes,
no frames taken, no leases. -/
structure Init (s : State Node) : Prop where
  now_pos : 0 < s.now
  prim : s.cfg.inSync s.cfg.primary
  view : ∀ n, s.view n = s.cfg
  known : ∀ n, s.known n = s.cfg.term
  since : ∀ T n, s.since T n ↔ (T ≤ s.cfg.term ∧ s.cfg.inSync n)
  holds : ∀ n w, ¬ s.holds n w
  acked : ∀ w, ¬ s.acked w
  ackT : ∀ p b, s.ackT p b = 0
  ackd : ∀ p b w, ¬ s.ackd p b w
  lastAccept : ∀ n, s.lastAccept n = 0
  readUntil : ∀ n, s.readUntil n = 0
  leaseEnd : ∀ p b, s.leaseEnd p b = 0
  want : ∀ p b, ¬ s.want p b

/-- The states a shard can reach. -/
inductive Reachable (B : Nat) : State Node → Prop
  | init (s : State Node) : Init s → Reachable B s
  | step (s s' : State Node) : Reachable B s → Step B s s' → Reachable B s'

end Brief
