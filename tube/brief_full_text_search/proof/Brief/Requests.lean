/-
Brief: a write that is sent again is applied once.

The model of `tla/BriefRequestIds.tla` with its rules on, for any number
of replicas, clients and requests. `README.md` maps it to the Go code.

A coordinator names each write by its own id and a serial number, and
sends the name with every try. A replica keeps an entry for each named op
in its log, and a primary that has the entry of a request applies nothing.
A replica may forget entries: below a floor its client sent (every serial
under it is settled), and, for a client whose ops are all under a position
`h` no higher than the replica's GCP + 1, everything, if it raises its
mark `low` to `h`. A replica made by a copy of documents has no entry
below the giver's GCP `g`, and sets `low` to `g + 1`. A request with no
entry is refused if its serial is under the stored floor, or if its token
(a position that was committed when the request was made) is under
`low - 1`.

A log is `app`, the position of each request's op. That it gives a
request one position at most is what is to be shown: `applied_once` says
that the request a primary takes has none.
-/
namespace Brief.Requests

/-- The name of a request: the client that made it, and its serial number. -/
structure Id (Cli : Type) where
  c : Cli
  n : Nat
deriving DecidableEq

/-- What the replicas have in common. -/
structure Glob (Cli : Type) where
  /-- the requests made so far -/
  created : Id Cli → Prop
  /-- a request's token: a position that was committed when it was made -/
  since : Id Cli → Nat
  /-- the requests their client has stopped sending -/
  settled : Id Cli → Prop
  /-- a client's next serial -/
  next : Cli → Nat
  /-- the length of the committed history -/
  clen : Nat
  /-- the position of a request's op in the committed history -/
  com : Id Cli → Option Nat

/-- One replica. -/
structure Rep (Cli : Type) where
  /-- the length of its log (LCP) -/
  len : Nat
  /-- its log is the committed history up to here (GCP) -/
  gcp : Nat
  /-- what it forgot was at positions under this -/
  low : Nat
  /-- the position of a request's op in its log -/
  app : Id Cli → Option Nat
  /-- the floor that op recorded -/
  opf : Id Cli → Nat
  /-- it has the request's entry -/
  ent : Id Cli → Prop
  /-- the stored floor of a client -/
  floor : Cli → Nat
  /-- the position of a client's last op, or more -/
  last : Cli → Nat

structure State (R Cli : Type) where
  g : Glob Cli
  rep : R → Rep Cli

variable {R Cli : Type} [DecidableEq R] [DecidableEq Cli]

/-- The positions up to `k`. -/
def keep (a : Id Cli → Option Nat) (k : Nat) : Id Cli → Option Nat :=
  fun j => match a j with
    | some p => if p ≤ k then some p else none
    | none => none

omit [DecidableEq Cli] in
theorem keep_some (a : Id Cli → Option Nat) (k : Nat) (j : Id Cli) (p : Nat) :
    keep a k j = some p ↔ a j = some p ∧ p ≤ k := by
  unfold keep
  cases h : a j with
  | none => simp
  | some q =>
    by_cases hq : q ≤ k
    · simp only [hq, ite_true, Option.some.injEq]
      constructor
      · intro e; subst e; exact ⟨rfl, hq⟩
      · intro e; exact e.1
    · simp only [hq, ite_false, Option.some.injEq]
      constructor
      · intro e; cases e
      · intro e; rw [e.1] at hq; exact absurd e.2 hq

/-- The replica with one more op: request `i`, recording the floor `f`. The
client's entries under a higher floor go, and the floor is kept. -/
def Rep.put (x : Rep Cli) (i : Id Cli) (f : Nat) : Rep Cli where
  len := x.len + 1
  gcp := x.gcp
  low := x.low
  app := fun j => if j = i then some (x.len + 1) else x.app j
  opf := fun j => if j = i then f else x.opf j
  ent := fun j => (j = i ∨ x.ent j) ∧ (j.c = i.c → x.floor i.c < f → f ≤ j.n)
  floor := fun c => if c = i.c then (if x.floor c < f then f else x.floor c) else x.floor c
  last := fun c => if c = i.c then x.len + 1 else x.last c

/-- The replica with every op above `k` rolled back, and its entry with it.
The floors stay. -/
def Rep.trunc (x : Rep Cli) (k : Nat) : Rep Cli :=
  { x with
    len := k
    gcp := if x.gcp ≤ k then x.gcp else k
    app := keep x.app k
    ent := fun j => x.ent j ∧ ∃ p, x.app j = some p ∧ p ≤ k }

/-- A replica made from the documents of `y` as of `y`'s GCP: no entry, no
floor, and `low` above all it has. -/
def Rep.fresh (y : Rep Cli) : Rep Cli where
  len := y.gcp
  gcp := y.gcp
  low := y.gcp + 1
  app := keep y.app y.gcp
  opf := y.opf
  ent := fun _ => False
  floor := fun _ => 0
  last := fun _ => 0

/-- The replica having forgotten the clients whose last op is under `h`. -/
def Rep.trim (x : Rep Cli) (h : Nat) : Rep Cli :=
  { x with
    low := if x.low < h then h else x.low
    ent := fun j => x.ent j ∧ h ≤ x.last j.c
    floor := fun c => if x.last c < h then 0 else x.floor c
    last := fun c => if x.last c < h then 0 else x.last c }

/-- An emptied replica. -/
def Rep.empty : Rep Cli where
  len := 0
  gcp := 0
  low := 0
  app := fun _ => none
  opf := fun _ => 0
  ent := fun _ => False
  floor := fun _ => 0
  last := fun _ => 0

def State.setRep (s : State R Cli) (r : R) (x : Rep Cli) : State R Cli :=
  { s with rep := fun q => if q = r then x else s.rep q }

/-- Two logs are the same up to position `k`. -/
def Agree (a b : Id Cli → Option Nat) (k : Nat) : Prop :=
  ∀ j p, p ≤ k → (a j = some p ↔ b j = some p)

/-- A replica that takes itself for the primary applies request `i`: it has
no entry for it, the request's token is not under what it forgot, and its
serial is not under the client's floor. -/
def Takes (g : Glob Cli) (x : Rep Cli) (i : Id Cli) : Prop :=
  ¬ x.ent i ∧ x.low ≤ g.since i + 1 ∧ x.floor i.c ≤ i.n

/-- `f` is a floor the client of `i` has had: no serial under it is still
being sent, and none under it is yet to be made. -/
def IsFloor (g : Glob Cli) (c : Cli) (f : Nat) : Prop :=
  f ≤ g.next c ∧ ∀ j : Id Cli, j.c = c → j.n < f → g.created j → g.settled j

inductive Step : State R Cli → State R Cli → Prop
  /-- a client makes a request, with a committed position as its token -/
  | create (s : State R Cli) (c : Cli) (t : Nat) (ht : t ≤ s.g.clen) :
      Step s { s with g := { s.g with
        created := fun j => j = ⟨c, s.g.next c⟩ ∨ s.g.created j
        since := fun j => if j = ⟨c, s.g.next c⟩ then t else s.g.since j
        next := fun d => if d = c then s.g.next c + 1 else s.g.next d } }
  /-- a client stops sending a request -/
  | settle (s : State R Cli) (i : Id Cli) :
      Step s { s with g := { s.g with settled := fun j => j = i ∨ s.g.settled j } }
  /-- a try of a request, however old, reaches a replica that applies it -/
  | apply (s : State R Cli) (r : R) (i : Id Cli) (f : Nat)
      (hc : s.g.created i) (hf : IsFloor s.g i.c f) (hg : Takes s.g (s.rep r) i) :
      Step s (s.setRep r ((s.rep r).put i f))
  /-- the committed history grows by the next op of a log that extends it -/
  | commit (s : State R Cli) (r : R) (i : Id Cli)
      (hi : (s.rep r).app i = some (s.g.clen + 1))
      (ha : Agree (s.rep r).app s.g.com s.g.clen) :
      Step s { s with g := { s.g with
        clen := s.g.clen + 1
        com := fun j => if j = i then some (s.g.clen + 1) else s.g.com j } }
  /-- a replica learns that more of its log is committed -/
  | learn (s : State R Cli) (r : R) (k : Nat)
      (hk : k ≤ (s.rep r).len ∧ k ≤ s.g.clen)
      (ha : Agree (s.rep r).app s.g.com k) :
      Step s (s.setRep r { s.rep r with gcp := k })
  /-- a replica rolls back the ops above `k` -/
  | truncate (s : State R Cli) (r : R) (k : Nat) (hk : k ≤ (s.rep r).len) :
      Step s (s.setRep r ((s.rep r).trunc k))
  /-- a replica takes the next op of another's log -/
  | install (s : State R Cli) (r src : R) (i : Id Cli)
      (hi : (s.rep src).app i = some ((s.rep r).len + 1))
      (ha : Agree (s.rep r).app (s.rep src).app (s.rep r).len) :
      Step s (s.setRep r ((s.rep r).put i ((s.rep src).opf i)))
  /-- a replica is made anew from another's documents -/
  | reset (s : State R Cli) (r src : R) :
      Step s (s.setRep r (s.rep src).fresh)
  /-- a replica is made anew from a copy of another's whole store -/
  | clone (s : State R Cli) (r src : R) :
      Step s (s.setRep r (s.rep src))
  /-- a replica forgets the clients whose last op is under `h` -/
  | trim (s : State R Cli) (r : R) (h : Nat) (hh : h ≤ (s.rep r).gcp + 1) :
      Step s (s.setRep r ((s.rep r).trim h))
  /-- a replica is emptied -/
  | wipe (s : State R Cli) (r : R) :
      Step s (s.setRep r Rep.empty)

def Init (s : State R Cli) : Prop :=
  (∀ j, ¬ s.g.created j) ∧ (∀ j, s.g.com j = none) ∧ s.g.clen = 0 ∧ ∀ r, s.rep r = Rep.empty

inductive Reachable : State R Cli → Prop
  | init (s : State R Cli) (h : Init s) : Reachable s
  | step (s s' : State R Cli) (h : Reachable s) (hs : Step s s') : Reachable s'

/-! ## The invariant -/

structure GInv (g : Glob Cli) : Prop where
  /-- serials are given in order -/
  serial : ∀ j, g.created j → j.n < g.next j.c
  /-- a token is a committed position -/
  token : ∀ j, g.created j → g.since j ≤ g.clen
  /-- a request is committed after its token -/
  com_pos : ∀ j p, g.com j = some p → 1 ≤ p ∧ p ≤ g.clen ∧ g.created j ∧ g.since j < p

structure RInv (g : Glob Cli) (x : Rep Cli) : Prop where
  pos : ∀ j p, x.app j = some p → 1 ≤ p ∧ p ≤ x.len ∧ g.created j
  gcp_le : x.gcp ≤ x.len ∧ x.gcp ≤ g.clen
  /-- the log is the committed history up to the GCP -/
  agree : Agree x.app g.com x.gcp
  /-- an entry's op is in the log -/
  real : ∀ j, x.ent j → ∃ p, x.app j = some p
  /-- an op in the log has its entry, or is under the floor, or under `low` -/
  evid : ∀ j p, x.app j = some p → x.ent j ∨ j.n < x.floor j.c ∨ g.since j + 1 < x.low
  /-- `last` bounds the positions of a client that is not forgotten -/
  last_ge : ∀ j p, x.app j = some p → p ≤ x.last j.c ∨ g.since j + 1 < x.low
  /-- a stored floor is a floor of its client -/
  floor_fact : ∀ c, IsFloor g c (x.floor c)
  /-- so is the floor an op recorded -/
  opf_fact : ∀ i p, x.app i = some p → IsFloor g i.c (x.opf i)

def Inv (s : State R Cli) : Prop := GInv s.g ∧ ∀ r, RInv s.g (s.rep r)

omit [DecidableEq Cli] in
/-- The request a primary takes has no op in its log. -/
theorem RInv.takes_fresh {g : Glob Cli} {x : Rep Cli} (I : RInv g x) {i : Id Cli}
    (h : Takes g x i) : x.app i = none := by
  cases ha : x.app i with
  | none => rfl
  | some p =>
    obtain ⟨h1, h2, h3⟩ := h
    rcases I.evid i p ha with e | e | e
    · exact absurd e h1
    · omega
    · omega

omit [DecidableEq Cli] in
theorem rinv_empty {g : Glob Cli} (G : GInv g) : RInv g (Rep.empty : Rep Cli) where
  pos := fun j p h => by simp [Rep.empty] at h
  gcp_le := by simp [Rep.empty]
  agree := fun j p hp => by
    constructor
    · intro h; simp [Rep.empty] at h
    · intro h
      have := (G.com_pos j p h).1
      simp [Rep.empty] at hp
      omega
  real := fun j h => by simp [Rep.empty] at h
  evid := fun j p h => by simp [Rep.empty] at h
  last_ge := fun j p h => by simp [Rep.empty] at h
  floor_fact := fun c => by simp [Rep.empty, IsFloor]
  opf_fact := fun i p h => by simp [Rep.empty] at h

/-- One more op, of a request that had none. -/
theorem rinv_put {g : Glob Cli} {x : Rep Cli} (I : RInv g x) {i : Id Cli} {f : Nat}
    (hc : g.created i) (hf : IsFloor g i.c f) (hn : x.app i = none) : RInv g (x.put i f) where
  pos := fun j p h => by
    have h1 := I.pos j p
    simp only [Rep.put] at h ⊢
    grind
  gcp_le := by
    have := I.gcp_le
    simp only [Rep.put]
    omega
  agree := fun j p hp => by
    have h1 := I.agree j p
    have h2 := I.gcp_le
    simp only [Rep.put] at hp ⊢
    grind
  real := fun j h => by
    by_cases hj : j = i
    · exact ⟨x.len + 1, by simp [Rep.put, hj]⟩
    · have h' : x.ent j := by
        simp only [Rep.put] at h
        grind
      obtain ⟨p, hp⟩ := I.real j h'
      exact ⟨p, by simp [Rep.put, hj, hp]⟩
  evid := fun j p h => by
    have h1 := I.evid j p
    simp only [Rep.put] at h ⊢
    grind
  last_ge := fun j p h => by
    have h1 := I.last_ge j p
    have h2 := I.pos j p
    simp only [Rep.put] at h ⊢
    grind
  floor_fact := fun c => by
    have h1 := I.floor_fact c
    simp only [Rep.put, IsFloor] at *
    grind
  opf_fact := fun k p h => by
    have h1 := I.opf_fact k p
    simp only [Rep.put] at h ⊢
    grind

omit [DecidableEq Cli] in
/-- A rollback. -/
theorem rinv_trunc {g : Glob Cli} {x : Rep Cli} (I : RInv g x) (k : Nat) : RInv g (x.trunc k) where
  pos := fun j p h => by
    have h' := (keep_some x.app k j p).1 h
    have := I.pos j p h'.1
    exact ⟨this.1, h'.2, this.2.2⟩
  gcp_le := by
    have := I.gcp_le
    simp only [Rep.trunc]
    grind
  agree := fun j p hp => by
    have h1 := I.agree j p
    have h2 := keep_some x.app k j p
    simp only [Rep.trunc] at hp ⊢
    grind
  real := fun j h => by
    obtain ⟨_, p, hp, hpk⟩ := h
    exact ⟨p, (keep_some x.app k j p).2 ⟨hp, hpk⟩⟩
  evid := fun j p h => by
    have h' := (keep_some x.app k j p).1 h
    rcases I.evid j p h'.1 with e | e | e
    · exact Or.inl ⟨e, p, h'.1, h'.2⟩
    · exact Or.inr (Or.inl e)
    · exact Or.inr (Or.inr e)
  last_ge := fun j p h => I.last_ge j p ((keep_some x.app k j p).1 h).1
  floor_fact := I.floor_fact
  opf_fact := fun i p h => I.opf_fact i p ((keep_some x.app k i p).1 h).1

omit [DecidableEq Cli] in
/-- A replica made from another's documents: all it has is committed, and
under its `low`. -/
theorem rinv_fresh {g : Glob Cli} {y : Rep Cli} (G : GInv g) (I : RInv g y) : RInv g y.fresh where
  pos := fun j p h => by
    have h' := (keep_some y.app y.gcp j p).1 h
    have := I.pos j p h'.1
    exact ⟨this.1, h'.2, this.2.2⟩
  gcp_le := ⟨Nat.le_refl _, I.gcp_le.2⟩
  agree := fun j p hp => by
    have h1 := I.agree j p hp
    have h2 := keep_some y.app y.gcp j p
    have hp' : p ≤ y.gcp := hp
    show keep y.app y.gcp j = some p ↔ g.com j = some p
    grind
  real := fun j h => h.elim
  evid := fun j p h => by
    have h' := (keep_some y.app y.gcp j p).1 h
    have hc := (I.agree j p h'.2).1 h'.1
    have := (G.com_pos j p hc).2.2.2
    refine Or.inr (Or.inr ?_)
    show g.since j + 1 < y.gcp + 1
    omega
  last_ge := fun j p h => by
    have h' := (keep_some y.app y.gcp j p).1 h
    have hc := (I.agree j p h'.2).1 h'.1
    have := (G.com_pos j p hc).2.2.2
    refine Or.inr ?_
    show g.since j + 1 < y.gcp + 1
    omega
  floor_fact := fun c => ⟨Nat.zero_le _, fun j _ h => absurd h (Nat.not_lt_zero _)⟩
  opf_fact := fun i p h => I.opf_fact i p ((keep_some y.app y.gcp i p).1 h).1

omit [DecidableEq Cli] in
/-- Forgetting the clients whose ops are all under `h`: those ops are
committed, so their requests' tokens are under `h - 1`. -/
theorem rinv_trim {g : Glob Cli} {x : Rep Cli} (G : GInv g) (I : RInv g x) {h : Nat}
    (hh : h ≤ x.gcp + 1) : RInv g (x.trim h) := by
  have key : ∀ j p, x.app j = some p → x.last j.c < h →
      g.since j + 1 < h ∨ g.since j + 1 < x.low := by
    intro j p ha hl
    rcases I.last_ge j p ha with l | l
    · have hp : p ≤ x.gcp := by omega
      have hc := (I.agree j p hp).1 ha
      have := (G.com_pos j p hc).2.2.2
      left; omega
    · right; exact l
  exact {
    pos := I.pos
    gcp_le := I.gcp_le
    agree := I.agree
    real := fun j e => I.real j e.1
    evid := fun j p ha => by
      have k := key j p ha
      have e := I.evid j p ha
      simp only [Rep.trim]
      grind
    last_ge := fun j p ha => by
      have k := key j p ha
      have e := I.last_ge j p ha
      simp only [Rep.trim]
      grind
    floor_fact := fun c => by
      have := I.floor_fact c
      simp only [Rep.trim, IsFloor] at *
      grind
    opf_fact := I.opf_fact }

omit [DecidableEq Cli] in
/-- What a replica has stays true as requests are made and settled and the
committed history grows. -/
theorem RInv.mono {g g' : Glob Cli} {x : Rep Cli} (I : RInv g x)
    (hcr : ∀ j, g.created j → g'.created j)
    (hsi : ∀ j, g.created j → g'.since j = g.since j)
    (hcl : g.clen ≤ g'.clen)
    (hco : ∀ j p, p ≤ g.clen → (g'.com j = some p ↔ g.com j = some p))
    (hfl : ∀ c f, IsFloor g c f → IsFloor g' c f) : RInv g' x where
  pos := fun j p h => by
    have := I.pos j p h
    exact ⟨this.1, this.2.1, hcr j this.2.2⟩
  gcp_le := ⟨I.gcp_le.1, Nat.le_trans I.gcp_le.2 hcl⟩
  agree := fun j p hp => by
    have h1 := I.agree j p hp
    have h2 := hco j p (Nat.le_trans hp I.gcp_le.2)
    grind
  real := I.real
  evid := fun j p h => by
    have h1 := I.evid j p h
    have h2 := hsi j (I.pos j p h).2.2
    grind
  last_ge := fun j p h => by
    have h1 := I.last_ge j p h
    have h2 := hsi j (I.pos j p h).2.2
    grind
  floor_fact := fun c => hfl c _ (I.floor_fact c)
  opf_fact := fun i p h => hfl _ _ (I.opf_fact i p h)

omit [DecidableEq Cli] in
theorem inv_setRep {s : State R Cli} (I : Inv s) (r : R) {x : Rep Cli} (h : RInv s.g x) :
    Inv (s.setRep r x) :=
  ⟨I.1, fun q => by
    show RInv s.g (if q = r then x else s.rep q)
    split
    · exact h
    · exact I.2 q⟩

omit [DecidableEq R] [DecidableEq Cli] in
theorem inv_init {s : State R Cli} (h : Init s) : Inv s := by
  obtain ⟨h1, h2, h3, h4⟩ := h
  have G : GInv s.g := {
    serial := fun j hj => absurd hj (h1 j)
    token := fun j hj => absurd hj (h1 j)
    com_pos := fun j p hp => by rw [h2 j] at hp; cases hp }
  exact ⟨G, fun r => by rw [h4 r]; exact rinv_empty G⟩

theorem inv_step {s s' : State R Cli} (I : Inv s) (h : Step s s') : Inv s' := by
  obtain ⟨G, RI⟩ := I
  cases h with
  | create c t ht =>
    have fresh : ¬ s.g.created ⟨c, s.g.next c⟩ := fun hc => by
      have := G.serial _ hc
      simp at this
    refine ⟨?_, fun r => (RI r).mono ?_ ?_ ?_ ?_ ?_⟩
    · exact {
        serial := fun j hj => by
          have h1 := G.serial j
          simp only at hj ⊢
          grind
        token := fun j hj => by
          have h1 := G.token j
          simp only at hj ⊢
          grind
        com_pos := fun j p hp => by
          have h1 := G.com_pos j p hp
          simp only at hp ⊢
          grind }
    · intro j hj; exact Or.inr hj
    · intro j hj
      show (if j = ⟨c, s.g.next c⟩ then t else s.g.since j) = s.g.since j
      grind
    · exact Nat.le_refl _
    · intro j p _; exact Iff.rfl
    · intro d f hf
      have h1 := G.serial
      simp only [IsFloor] at hf ⊢
      grind
  | settle i =>
    refine ⟨⟨G.serial, G.token, G.com_pos⟩, fun r => (RI r).mono ?_ ?_ ?_ ?_ ?_⟩
    · intro j hj; exact hj
    · intro j _; rfl
    · exact Nat.le_refl _
    · intro j p _; exact Iff.rfl
    · intro d f hf
      exact ⟨hf.1, fun j h1 h2 h3 => Or.inr (hf.2 j h1 h2 h3)⟩
  | apply r i f hc hf hg =>
    exact inv_setRep ⟨G, RI⟩ r (rinv_put (RI r) hc hf ((RI r).takes_fresh hg))
  | commit r i hi ha =>
    have hnone : s.g.com i = none := by
      cases hc : s.g.com i with
      | none => rfl
      | some p =>
        have h1 := (G.com_pos i p hc).2.1
        have h2 := (ha i p h1).2 hc
        rw [hi] at h2
        simp at h2
        omega
    have hpos := (RI r).pos i _ hi
    refine ⟨?_, fun q => (RI q).mono ?_ ?_ ?_ ?_ ?_⟩
    · exact {
        serial := G.serial
        token := fun j hj => Nat.le_succ_of_le (G.token j hj)
        com_pos := fun j p hp => by
          have h1 := G.com_pos j p
          have h2 := G.token i hpos.2.2
          simp only at hp ⊢
          grind }
    · intro j hj; exact hj
    · intro j _; rfl
    · exact Nat.le_succ _
    · intro j p hp
      show (if j = i then some (s.g.clen + 1) else s.g.com j) = some p ↔ s.g.com j = some p
      grind
    · intro d f hf; exact hf
  | learn r k hk ha =>
    have I := RI r
    exact inv_setRep ⟨G, RI⟩ r {
      pos := I.pos
      gcp_le := hk
      agree := ha
      real := I.real
      evid := I.evid
      last_ge := I.last_ge
      floor_fact := I.floor_fact
      opf_fact := I.opf_fact }
  | truncate r k hk =>
    exact inv_setRep ⟨G, RI⟩ r (rinv_trunc (RI r) k)
  | install r src i hi ha =>
    have hn : (s.rep r).app i = none := by
      cases hr : (s.rep r).app i with
      | none => rfl
      | some p =>
        have h1 := ((RI r).pos i p hr).2.1
        have h2 := (ha i p h1).1 hr
        rw [hi] at h2
        simp at h2
        omega
    exact inv_setRep ⟨G, RI⟩ r
      (rinv_put (RI r) ((RI src).pos i _ hi).2.2 ((RI src).opf_fact i _ hi) hn)
  | reset r src =>
    exact inv_setRep ⟨G, RI⟩ r (rinv_fresh G (RI src))
  | clone r src =>
    exact inv_setRep ⟨G, RI⟩ r (RI src)
  | trim r h hh =>
    exact inv_setRep ⟨G, RI⟩ r (rinv_trim G (RI r) hh)
  | wipe r =>
    exact inv_setRep ⟨G, RI⟩ r (rinv_empty G)

theorem inv_reachable {s : State R Cli} (h : Reachable s) : Inv s := by
  induction h with
  | init s h => exact inv_init h
  | step s s' _ hs ih => exact inv_step ih hs

/-! ## What it gives -/

/-- **A request is applied once.** In every reachable state, the request
that a replica takes (it has no entry for it, the request's token is not
under what the replica forgot, and its serial is not under the client's
stored floor) has no op in that replica's log: not one it still has the
entry of, and not one it forgot. -/
theorem applied_once {s : State R Cli} (h : Reachable s) (r : R) (i : Id Cli)
    (ht : Takes s.g (s.rep r) i) : (s.rep r).app i = none :=
  ((inv_reachable h).2 r).takes_fresh ht

/-- **The answer "already applied" is true.** A request a replica has an
entry for has its op in that replica's log. -/
theorem answer_is_true {s : State R Cli} (h : Reachable s) (r : R) (i : Id Cli)
    (he : (s.rep r).ent i) : ∃ p, (s.rep r).app i = some p :=
  ((inv_reachable h).2 r).real i he

/-- **The floor refuses no request still being sent.** -/
theorem floor_spares_open {s : State R Cli} (h : Reachable s) (r : R) (i : Id Cli)
    (hc : s.g.created i) (ho : ¬ s.g.settled i) : (s.rep r).floor i.c ≤ i.n := by
  have hf := ((inv_reachable h).2 r).floor_fact i.c
  cases Nat.lt_or_ge i.n ((s.rep r).floor i.c) with
  | inl hlt => exact absurd (hf.2 i rfl hlt hc) ho
  | inr hge => exact hge

/-- A request's op is committed at a position above its token: what was
committed when the request was made does not hold it. -/
theorem committed_after_token {s : State R Cli} (h : Reachable s) (i : Id Cli) (p : Nat)
    (hc : s.g.com i = some p) : s.g.since i < p :=
  ((inv_reachable h).1.com_pos i p hc).2.2.2

/-! ## That the rules are not empty -/

/-- A request is made, applied by one replica and committed, and a second
replica takes the op: both then have its entry, and either answers a second
try from it. -/
theorem witness : ∃ s : State Bool Unit, Reachable s ∧
    s.g.com ⟨(), 0⟩ = some 1 ∧ (s.rep true).ent ⟨(), 0⟩ ∧ (s.rep false).ent ⟨(), 0⟩ := by
  let i : Id Unit := ⟨(), 0⟩
  let s0 : State Bool Unit :=
    ⟨⟨fun _ => False, fun _ => 0, fun _ => False, fun _ => 0, 0, fun _ => none⟩, fun _ => Rep.empty⟩
  have r0 : Reachable s0 := .init s0 ⟨fun _ h => h, fun _ => rfl, rfl, fun _ => rfl⟩
  have r1 := Reachable.step _ _ r0 (Step.create s0 () 0 (Nat.le_refl _))
  have r2 := Reachable.step _ _ r1 (Step.apply _ true i 0 (Or.inl rfl)
    ⟨Nat.zero_le _, fun j _ h => absurd h (Nat.not_lt_zero _)⟩
    ⟨fun h => h, Nat.zero_le _, Nat.le_refl _⟩)
  have r3 := Reachable.step _ _ r2 (Step.commit _ true i
    (by simp [State.setRep, Rep.put, Rep.empty, s0])
    (by intro j p hp; simp [State.setRep, Rep.put, Rep.empty, s0] at hp ⊢; grind))
  have r4 := Reachable.step _ _ r3 (Step.install _ false true i
    (by simp [State.setRep, Rep.put, Rep.empty, s0])
    (by intro j p hp; simp [State.setRep, Rep.put, Rep.empty, s0] at hp ⊢; grind))
  refine ⟨_, r4, ?_, ?_, ?_⟩ <;> simp [State.setRep, Rep.put, Rep.empty, s0, i]

end Brief.Requests
