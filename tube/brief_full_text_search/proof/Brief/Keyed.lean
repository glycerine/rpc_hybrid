/-
Brief: a client's request with an Idempotency-Key is applied once.

The keyed request of `tla/BriefRequestIds.tla` (`idempotency.go`,
`DETAILED_DESIGN.md` §7.3d) with its rules on, for any number of
replicas, client ids, keys and arrivals. `README.md` maps it to the Go
code.

A request that carries a key arrives any number of times, at any nodes,
and each arrival sends the request's writes. The writes are named as a
coordinator names its own (`Requests.lean`), but the names are not a
coordinator's: they are in a record that every arrival reads. The record
holds a client id that is the request's alone and, once an arrival has
fetched and recorded one, the request's token. An arrival sends a write
only under the client id and the token of the record it holds; the
write's serial is its place in the request, and its floor is the
request's first serial.

What is shown here is that nothing more is needed. Every step of a keyed
request is a step of the model of `Requests.lean`, or several, or none
(`refines`): recording the token names the request's writes, as many
`create` steps; an arrival's try is an `apply`; the rest changes the
record and what the arrivals hold of it, and no replica. So what is
proved there holds of a keyed request's writes, and with one fact about
the record (a key has one client id while its record is not deleted,
`one_client`) it gives `keyed_once`.
-/
import Brief.Requests

namespace Brief.Keyed
open Brief.Requests

/-- The record of a request that carries a key: the client id its writes
go under, and its token, once it has one. -/
structure Record (Cli : Type) where
  cli : Cli
  tok : Option Nat

/-- The replicas and the clients of `Requests.lean`, with the records of
the requests that carry a key. -/
structure KState (R Cli K A : Type) where
  s : State R Cli
  /-- the record of a key -/
  record : K → Option (Record Cli)
  /-- the record of a key as an arrival holds it -/
  view : A → K → Option (Record Cli)
  /-- the key whose record took a client id -/
  own : Cli → Option K
  /-- the number of writes of the request under a client id -/
  size : Cli → Nat
  /-- a record of the key was deleted -/
  gone : K → Prop

variable {R Cli K A : Type} [DecidableEq R] [DecidableEq Cli] [DecidableEq K] [DecidableEq A]

/-- One more request of client `c` with token `t`: what `Step.create` does. -/
def mk1 (g : Glob Cli) (c : Cli) (t : Nat) : Glob Cli :=
  { g with
    created := fun j => j = ⟨c, g.next c⟩ ∨ g.created j
    since := fun j => if j = ⟨c, g.next c⟩ then t else g.since j
    next := fun d => if d = c then g.next c + 1 else g.next d }

/-- The next `N` requests of client `c`, all with token `t`. -/
def name (g : Glob Cli) (c : Cli) (t : Nat) : Nat → Glob Cli
  | 0 => g
  | N + 1 => mk1 (name g c t N) c t

omit [DecidableEq Cli] in
theorem id_eq (j : Requests.Id Cli) (c : Cli) (m : Nat) : j = ⟨c, m⟩ ↔ j.c = c ∧ j.n = m := by
  cases j
  simp

theorem name_clen (g : Glob Cli) (c : Cli) (t N : Nat) : (name g c t N).clen = g.clen := by
  induction N with
  | zero => rfl
  | succ N ih => exact ih

theorem name_next (g : Glob Cli) (c : Cli) (t N : Nat) (d : Cli) :
    (name g c t N).next d = if d = c then g.next c + N else g.next d := by
  induction N with
  | zero =>
    by_cases hd : d = c
    · subst hd; simp [name]
    · simp [name, hd]
  | succ N ih =>
    simp only [name, mk1]
    by_cases hd : d = c
    · subst hd
      simp only [ite_true] at ih ⊢
      omega
    · simp only [hd, ite_false] at ih ⊢
      exact ih

theorem name_created (g : Glob Cli) (c : Cli) (t N : Nat) (j : Requests.Id Cli) :
    (name g c t N).created j ↔ g.created j ∨ (j.c = c ∧ g.next c ≤ j.n ∧ j.n < g.next c + N) := by
  induction N with
  | zero =>
    simp only [name]
    constructor
    · intro h; exact Or.inl h
    · intro h
      rcases h with h | h
      · exact h
      · omega
  | succ N ih =>
    have hn := name_next g c t N c
    simp only [ite_true] at hn
    show (j = ⟨c, (name g c t N).next c⟩ ∨ (name g c t N).created j) ↔ _
    rw [ih, hn, id_eq]
    constructor
    · intro h
      rcases h with h | h | h
      · exact Or.inr ⟨h.1, by omega, by omega⟩
      · exact Or.inl h
      · exact Or.inr ⟨h.1, h.2.1, by omega⟩
    · intro h
      rcases h with h | h
      · exact Or.inr (Or.inl h)
      · by_cases e : j.n = g.next c + N
        · exact Or.inl ⟨h.1, e⟩
        · exact Or.inr (Or.inr ⟨h.1, h.2.1, by omega⟩)

theorem name_since (g : Glob Cli) (c : Cli) (t N : Nat) (j : Requests.Id Cli) :
    (name g c t N).since j =
      if j.c = c ∧ g.next c ≤ j.n ∧ j.n < g.next c + N then t else g.since j := by
  induction N with
  | zero =>
    have : ¬ (j.c = c ∧ g.next c ≤ j.n ∧ j.n < g.next c + 0) := by omega
    simp only [name, this, ite_false]
  | succ N ih =>
    have hn := name_next g c t N c
    simp only [ite_true] at hn
    show (if j = ⟨c, (name g c t N).next c⟩ then t else (name g c t N).since j) = _
    rw [ih, hn]
    simp only [id_eq]
    grind

/-- Naming a request's writes is so many `create` steps. -/
theorem reach_name {s : State R Cli} (h : Reachable s) (c : Cli) (t : Nat) (ht : t ≤ s.g.clen) :
    ∀ N, Reachable ({ s with g := name s.g c t N } : State R Cli)
  | 0 => h
  | N + 1 =>
    Reachable.step _ _ (reach_name h c t ht N)
      (Step.create ({ s with g := name s.g c t N } : State R Cli) c t
        (by rw [name_clen]; exact ht))

/-- A replica that takes itself for the primary applies request `i`, sent
with token `t`: `Takes`, with the token the try carries. -/
def TakesT (x : Rep Cli) (i : Requests.Id Cli) (t : Nat) : Prop :=
  ¬ x.ent i ∧ x.low ≤ t + 1 ∧ x.floor i.c ≤ i.n

inductive KStep : KState R Cli K A → KState R Cli K A → Prop
  /-- a step of the replicas, or of a coordinator: one that makes no
  request under a record's client id -/
  | base (ks : KState R Cli K A) (s' : State R Cli) (h : Step ks.s s')
      (hn : ∀ c, ks.own c ≠ none → s'.g.next c = ks.s.g.next c) :
      KStep ks { ks with s := s' }
  /-- an arrival makes the record of key `k`, which has none, for a
  request of `N` writes: with a client id `c` that nothing has used -/
  | mkrec (ks : KState R Cli K A) (k : K) (c : Cli) (N : Nat)
      (hr : ks.record k = none) (ho : ks.own c = none) (hn : ks.s.g.next c = 0) :
      KStep ks { ks with
        record := fun q => if q = k then some ⟨c, none⟩ else ks.record q
        own := fun d => if d = c then some k else ks.own d
        size := fun d => if d = c then N else ks.size d }
  /-- an arrival adds a token to the record of `k`, which has none: a
  position that is committed now, or was before -/
  | addtok (ks : KState R Cli K A) (k : K) (c : Cli) (t : Nat)
      (hr : ks.record k = some ⟨c, none⟩) (ht : t ≤ ks.s.g.clen) :
      KStep ks { ks with
        s := { ks.s with g := name ks.s.g c t (ks.size c) }
        record := fun q => if q = k then some ⟨c, some t⟩ else ks.record q }
  /-- an arrival reads the record of `k` -/
  | read (ks : KState R Cli K A) (a : A) (k : K) :
      KStep ks { ks with
        view := fun b q => if b = a ∧ q = k then ks.record k else ks.view b q }
  /-- a try of the request's `n`-th write, from an arrival that holds the
  record with its token, however long ago it read it, reaches a replica
  that takes it for new -/
  | send (ks : KState R Cli K A) (a : A) (k : K) (r : R) (c : Cli) (t n : Nat)
      (hv : ks.view a k = some ⟨c, some t⟩) (hn : n < ks.size c)
      (hg : TakesT (ks.s.rep r) ⟨c, n⟩ t) :
      KStep ks { ks with s := ks.s.setRep r ((ks.s.rep r).put ⟨c, n⟩ 0) }
  /-- the record of `k` is deleted -/
  | delrec (ks : KState R Cli K A) (k : K) :
      KStep ks { ks with
        record := fun q => if q = k then none else ks.record q
        gone := fun q => q = k ∨ ks.gone q }

def KInit (ks : KState R Cli K A) : Prop :=
  Init ks.s ∧ (∀ k, ks.record k = none) ∧ (∀ a k, ks.view a k = none) ∧
    (∀ c, ks.own c = none) ∧ ∀ k, ¬ ks.gone k

inductive KReachable : KState R Cli K A → Prop
  | init (ks : KState R Cli K A) (h : KInit ks) : KReachable ks
  | step (ks ks' : KState R Cli K A) (h : KReachable ks) (hs : KStep ks ks') : KReachable ks'

/-! ## The invariant -/

/-- The writes under the client id of record `v` are made, all of them,
with the record's token: if it has one. -/
def Named (g : Glob Cli) (size : Cli → Nat) (v : Record Cli) : Prop :=
  ∀ t, v.tok = some t →
    g.next v.cli = size v.cli ∧
      ∀ n, n < size v.cli → g.created ⟨v.cli, n⟩ ∧ g.since ⟨v.cli, n⟩ = t

structure KInv (ks : KState R Cli K A) : Prop where
  /-- a record's client id is its key's -/
  rec_own : ∀ k v, ks.record k = some v → ks.own v.cli = some k
  /-- a record's token is the token of its writes -/
  rec_named : ∀ k v, ks.record k = some v → Named ks.s.g ks.size v
  /-- before a record has a token, nothing is made under its client id -/
  rec_new : ∀ k v, ks.record k = some v → v.tok = none → ks.s.g.next v.cli = 0
  /-- so with what an arrival holds -/
  view_own : ∀ a k v, ks.view a k = some v → ks.own v.cli = some k
  view_named : ∀ a k v, ks.view a k = some v → Named ks.s.g ks.size v
  /-- the client ids of a key are its record's, while none was deleted -/
  one : ∀ k c, ¬ ks.gone k → ks.own c = some k → ∃ v, ks.record k = some v ∧ v.cli = c

/-- A step makes no request anew and gives none another token. -/
theorem step_keeps {s s' : State R Cli} (I : Inv s) (h : Step s s') :
    ∀ j, s.g.created j → s'.g.created j ∧ s'.g.since j = s.g.since j := by
  cases h with
  | create c t ht =>
    intro j hj
    have h1 := I.1.serial j hj
    refine ⟨Or.inr hj, ?_⟩
    show (if j = ⟨c, s.g.next c⟩ then t else s.g.since j) = s.g.since j
    have : j ≠ ⟨c, s.g.next c⟩ := by
      intro e
      rw [e] at h1
      simp at h1
    simp [this]
  | settle i => intro j hj; exact ⟨hj, rfl⟩
  | apply r i f hc hf hg => intro j hj; exact ⟨hj, rfl⟩
  | commit r i hi ha => intro j hj; exact ⟨hj, rfl⟩
  | learn r k hk ha => intro j hj; exact ⟨hj, rfl⟩
  | truncate r k hk => intro j hj; exact ⟨hj, rfl⟩
  | install r src i hi ha => intro j hj; exact ⟨hj, rfl⟩
  | reset r src => intro j hj; exact ⟨hj, rfl⟩
  | clone r src => intro j hj; exact ⟨hj, rfl⟩
  | trim r h hh => intro j hj; exact ⟨hj, rfl⟩
  | wipe r => intro j hj; exact ⟨hj, rfl⟩

omit [DecidableEq K] [DecidableEq A] in
/-- A step of the replicas or of a coordinator leaves the records true. -/
theorem kinv_base {ks : KState R Cli K A} (I : Inv ks.s) (KI : KInv ks) {s' : State R Cli}
    (h : Step ks.s s') (hn : ∀ c, ks.own c ≠ none → s'.g.next c = ks.s.g.next c) :
    KInv { ks with s := s' } := by
  have keep := step_keeps I h
  have named : ∀ (v : Record Cli) (k : K), ks.own v.cli = some k →
      Named ks.s.g ks.size v → Named s'.g ks.size v := by
    intro v k ho hv t ht
    obtain ⟨h1, h2⟩ := hv t ht
    refine ⟨?_, fun n hn' => ?_⟩
    · rw [hn v.cli (by rw [ho]; simp)]; exact h1
    · obtain ⟨c1, c2⟩ := h2 n hn'
      obtain ⟨k1, k2⟩ := keep _ c1
      exact ⟨k1, by rw [k2]; exact c2⟩
  exact {
    rec_own := KI.rec_own
    rec_named := fun k v hv => named v k (KI.rec_own k v hv) (KI.rec_named k v hv)
    rec_new := fun k v hv ht => by
      show s'.g.next v.cli = 0
      rw [hn v.cli (by rw [KI.rec_own k v hv]; simp)]
      exact KI.rec_new k v hv ht
    view_own := KI.view_own
    view_named := fun a k v hv => named v k (KI.view_own a k v hv) (KI.view_named a k v hv)
    one := KI.one }

omit [DecidableEq R] [DecidableEq Cli] [DecidableEq K] [DecidableEq A] in
theorem kinv_init {ks : KState R Cli K A} (h : KInit ks) : KInv ks := by
  obtain ⟨_, h2, h3, h4, _⟩ := h
  exact {
    rec_own := fun k v hv => by rw [h2 k] at hv; cases hv
    rec_named := fun k v hv => by rw [h2 k] at hv; cases hv
    rec_new := fun k v hv => by rw [h2 k] at hv; cases hv
    view_own := fun a k v hv => by rw [h3 a k] at hv; cases hv
    view_named := fun a k v hv => by rw [h3 a k] at hv; cases hv
    one := fun k c _ hc => by rw [h4 c] at hc; cases hc }

omit [DecidableEq K] [DecidableEq A] in
/-- A try of a keyed write is an `apply` of the model. -/
theorem send_is_apply {ks : KState R Cli K A} (KI : KInv ks) (a : A) (k : K) (r : R) (c : Cli)
    (t n : Nat) (hv : ks.view a k = some ⟨c, some t⟩) (hn : n < ks.size c)
    (hg : TakesT (ks.s.rep r) ⟨c, n⟩ t) :
    Step ks.s (ks.s.setRep r ((ks.s.rep r).put ⟨c, n⟩ 0)) := by
  obtain ⟨hc, hs⟩ := (KI.view_named a k _ hv t rfl).2 n hn
  exact Step.apply ks.s r ⟨c, n⟩ 0 hc
    ⟨Nat.zero_le _, fun j _ h => absurd h (Nat.not_lt_zero _)⟩
    ⟨hg.1, by rw [hs]; exact hg.2.1, hg.2.2⟩

/-- Every reachable state of the replicas with keyed requests is a
reachable state of the model without them, and the records are true. -/
theorem kreach {ks : KState R Cli K A} (h : KReachable ks) : Reachable ks.s ∧ KInv ks := by
  induction h with
  | init ks h => exact ⟨.init ks.s h.1, kinv_init h⟩
  | step ks ks' _ hs ih =>
    obtain ⟨hr, KI⟩ := ih
    have I := inv_reachable hr
    cases hs with
    | base s' h hn => exact ⟨.step _ _ hr h, kinv_base I KI h hn⟩
    | send a k r c t n hv hn hg =>
      have st := send_is_apply KI a k r c t n hv hn hg
      exact ⟨.step _ _ hr st, kinv_base I KI st (fun _ _ => rfl)⟩
    | mkrec k c N hr' ho hn =>
      refine ⟨hr, ?_⟩
      have notc : ∀ (v : Record Cli) (q : K), ks.own v.cli = some q → v.cli ≠ c := by
        intro v q hq e
        rw [e, ho] at hq
        cases hq
      have named : ∀ (v : Record Cli) (q : K), ks.own v.cli = some q →
          Named ks.s.g ks.size v →
          Named ks.s.g (fun d => if d = c then N else ks.size d) v := by
        intro v q hq hv t ht
        have := hv t ht
        simp only [notc v q hq, ite_false]
        exact this
      exact {
        rec_own := fun q v hv => by
          by_cases e : q = k
          · subst e
            simp only [ite_true, Option.some.injEq] at hv
            subst hv
            simp
          · simp only [e, ite_false] at hv
            have := KI.rec_own q v hv
            simp only [notc v q this, ite_false]
            exact this
        rec_named := fun q v hv => by
          by_cases e : q = k
          · subst e
            simp only [ite_true, Option.some.injEq] at hv
            subst hv
            intro t ht
            cases ht
          · simp only [e, ite_false] at hv
            exact named v q (KI.rec_own q v hv) (KI.rec_named q v hv)
        rec_new := fun q v hv ht => by
          by_cases e : q = k
          · subst e
            simp only [ite_true, Option.some.injEq] at hv
            subst hv
            exact hn
          · simp only [e, ite_false] at hv
            exact KI.rec_new q v hv ht
        view_own := fun b q v hv => by
          have := KI.view_own b q v hv
          simp only [notc v q this, ite_false]
          exact this
        view_named := fun b q v hv =>
          named v q (KI.view_own b q v hv) (KI.view_named b q v hv)
        one := fun q d hg hd => by
          by_cases e : d = c
          · subst e
            simp only [ite_true, Option.some.injEq] at hd
            subst hd
            exact ⟨⟨d, none⟩, by simp, rfl⟩
          · simp only [e, ite_false] at hd
            obtain ⟨v, hv, hc⟩ := KI.one q d hg hd
            have qk : q ≠ k := by
              intro e'
              rw [e', hr'] at hv
              cases hv
            exact ⟨v, by simp only [qk, ite_false]; exact hv, hc⟩ }
    | addtok k c t hr' ht =>
      refine ⟨reach_name hr c t ht (ks.size c), ?_⟩
      have hown := KI.rec_own k _ hr'
      have hzero : ks.s.g.next c = 0 := KI.rec_new k _ hr' rfl
      -- a record or a view under another client id is as it was
      have other : ∀ (v : Record Cli), v.cli ≠ c → Named ks.s.g ks.size v →
          Named (name ks.s.g c t (ks.size c)) ks.size v := by
        intro v hv hnm u hu
        obtain ⟨h1, h2⟩ := hnm u hu
        refine ⟨by rw [name_next]; simp only [hv, ite_false]; exact h1, fun n hn' => ?_⟩
        obtain ⟨c1, c2⟩ := h2 n hn'
        refine ⟨(name_created _ _ _ _ _).2 (Or.inl c1), ?_⟩
        rw [name_since]
        grind
      -- one under this client id holds the token just recorded, or the
      -- request has no writes
      have same : ∀ (v : Record Cli), v.cli = c →
          (∀ u, v.tok = some u → u = t ∨ ks.size c = 0) →
          Named (name ks.s.g c t (ks.size c)) ks.size v := by
        intro v hv hu u hu'
        rw [hv]
        refine ⟨by rw [name_next]; simp only [ite_true]; omega, fun n hn' => ?_⟩
        refine ⟨(name_created _ _ _ _ _).2 (Or.inr ⟨rfl, by show ks.s.g.next c ≤ n; omega,
          by show n < ks.s.g.next c + ks.size c; omega⟩), ?_⟩
        rw [name_since]
        have := hu u hu'
        grind
      -- what an arrival held under this client id before: no token, or
      -- one of a request with no writes
      have held : ∀ (v : Record Cli), v.cli = c → Named ks.s.g ks.size v →
          ∀ u, v.tok = some u → u = t ∨ ks.size c = 0 := by
        intro v hv hnm u hu
        have := (hnm u hu).1
        rw [hv] at this
        right
        omega
      exact {
        rec_own := fun q v hv => by
          by_cases e : q = k
          · subst e
            simp only [ite_true, Option.some.injEq] at hv
            subst hv
            exact hown
          · simp only [e, ite_false] at hv
            exact KI.rec_own q v hv
        rec_named := fun q v hv => by
          by_cases e : q = k
          · subst e
            simp only [ite_true, Option.some.injEq] at hv
            subst hv
            exact same _ rfl (fun u hu => by
              simp only [Option.some.injEq] at hu
              exact Or.inl hu.symm)
          · simp only [e, ite_false] at hv
            have ho := KI.rec_own q v hv
            have : v.cli ≠ c := by
              intro e'
              rw [e', hown] at ho
              simp only [Option.some.injEq] at ho
              exact e ho.symm
            exact other v this (KI.rec_named q v hv)
        rec_new := fun q v hv hnone => by
          by_cases e : q = k
          · subst e
            simp only [ite_true, Option.some.injEq] at hv
            subst hv
            cases hnone
          · simp only [e, ite_false] at hv
            have ho := KI.rec_own q v hv
            have : v.cli ≠ c := by
              intro e'
              rw [e', hown] at ho
              simp only [Option.some.injEq] at ho
              exact e ho.symm
            show (name ks.s.g c t (ks.size c)).next v.cli = 0
            rw [name_next]
            simp only [this, ite_false]
            exact KI.rec_new q v hv hnone
        view_own := KI.view_own
        view_named := fun b q v hv => by
          by_cases e : v.cli = c
          · exact same v e (held v e (KI.view_named b q v hv))
          · exact other v e (KI.view_named b q v hv)
        one := fun q d hg hd => by
          obtain ⟨v, hv, hc⟩ := KI.one q d hg hd
          by_cases e : q = k
          · subst e
            rw [hr'] at hv
            simp only [Option.some.injEq] at hv
            subst hv
            exact ⟨⟨c, some t⟩, by simp, hc⟩
          · exact ⟨v, by simp only [e, ite_false]; exact hv, hc⟩ }
    | read a k =>
      refine ⟨hr, ?_⟩
      exact {
        rec_own := KI.rec_own
        rec_named := KI.rec_named
        rec_new := KI.rec_new
        view_own := fun b q v hv => by
          by_cases e : b = a ∧ q = k
          · simp only [e, and_self, ite_true] at hv
            rw [e.2]
            exact KI.rec_own k v hv
          · simp only [e, ite_false] at hv
            exact KI.view_own b q v hv
        view_named := fun b q v hv => by
          by_cases e : b = a ∧ q = k
          · simp only [e, and_self, ite_true] at hv
            exact KI.rec_named k v hv
          · simp only [e, ite_false] at hv
            exact KI.view_named b q v hv
        one := KI.one }
    | delrec k =>
      refine ⟨hr, ?_⟩
      exact {
        rec_own := fun q v hv => by
          by_cases e : q = k
          · simp only [e, ite_true] at hv
            cases hv
          · simp only [e, ite_false] at hv
            exact KI.rec_own q v hv
        rec_named := fun q v hv => by
          by_cases e : q = k
          · simp only [e, ite_true] at hv
            cases hv
          · simp only [e, ite_false] at hv
            exact KI.rec_named q v hv
        rec_new := fun q v hv => by
          by_cases e : q = k
          · simp only [e, ite_true] at hv
            cases hv
          · simp only [e, ite_false] at hv
            exact KI.rec_new q v hv
        view_own := KI.view_own
        view_named := KI.view_named
        one := fun q d hg hd => by
          have hq : q ≠ k := fun e => hg (Or.inl e)
          obtain ⟨v, hv, hc⟩ := KI.one q d (fun g' => hg (Or.inr g')) hd
          exact ⟨v, by simp only [hq, ite_false]; exact hv, hc⟩ }

/-! ## What it gives -/

/-- **A keyed request is a client of the model.** What the replicas and
clients do with requests that carry a key, they could do without them:
every theorem of `Requests.lean` holds of a keyed request's writes. -/
theorem refines {ks : KState R Cli K A} (h : KReachable ks) : Reachable ks.s :=
  (kreach h).1

/-- **Every arrival sends one token.** The token of the record an arrival
holds is the token each of the request's writes was made with: a position
that was committed before any try of the write was sent. -/
theorem one_token {ks : KState R Cli K A} (h : KReachable ks) (a : A) (k : K) (c : Cli)
    (t n : Nat) (hv : ks.view a k = some ⟨c, some t⟩) (hn : n < ks.size c) :
    ks.s.g.created ⟨c, n⟩ ∧ ks.s.g.since ⟨c, n⟩ = t :=
  ((kreach h).2.view_named a k _ hv t rfl).2 n hn

/-- **A key has one client id**, while no record of it was deleted. -/
theorem one_client {ks : KState R Cli K A} (h : KReachable ks) (k : K) (c c' : Cli)
    (hk : ¬ ks.gone k) (hc : ks.own c = some k) (hc' : ks.own c' = some k) : c = c' := by
  obtain ⟨v, hv, e⟩ := (kreach h).2.one k c hk hc
  obtain ⟨v', hv', e'⟩ := (kreach h).2.one k c' hk hc'
  rw [hv] at hv'
  simp only [Option.some.injEq] at hv'
  rw [← e, ← e', hv']

/-- **Under one record, a write is applied once**, also after the record
was deleted. An arrival holds a record with client id `c`, however long
ago it read it, and its try of the request's `n`-th write reaches a
replica that takes it for new. Then that replica's log has no op of the
write under `c`. -/
theorem record_once {ks : KState R Cli K A} (h : KReachable ks) (a : A) (k : K) (r : R) (c : Cli)
    (t n : Nat) (hv : ks.view a k = some ⟨c, some t⟩) (hn : n < ks.size c)
    (hg : TakesT (ks.s.rep r) ⟨c, n⟩ t) : (ks.s.rep r).app ⟨c, n⟩ = none := by
  have hs := (one_token h a k c t n hv hn).2
  exact applied_once (refines h) r ⟨c, n⟩ ⟨hg.1, by rw [hs]; exact hg.2.1, hg.2.2⟩

/-- **A write of a keyed request is applied once.** An arrival holds the
record of key `k`, however long ago it read it, and its try of the
request's `n`-th write reaches a replica that takes it for new. Then that
replica's log has no op of the `n`-th write of `k`'s request, under any
client id a record of `k` ever had: while no record of `k` was deleted. -/
theorem keyed_once {ks : KState R Cli K A} (h : KReachable ks) (a : A) (k : K) (r : R) (c : Cli)
    (t n : Nat) (hk : ¬ ks.gone k) (hv : ks.view a k = some ⟨c, some t⟩) (hn : n < ks.size c)
    (hg : TakesT (ks.s.rep r) ⟨c, n⟩ t) :
    ∀ c', ks.own c' = some k → (ks.s.rep r).app ⟨c', n⟩ = none := by
  intro c' hc'
  have hc := (kreach h).2.view_own a k _ hv
  have e : c' = c := one_client h k c' c hk hc' hc
  subst e
  exact record_once h a k r c' t n hv hn hg

/-- **A probe's answers are true.** Of a keyed write a replica answers
"applied" from its entry, and then the write's op is in its log; and
when it would take the write for new, there is none. -/
theorem probe_is_true {ks : KState R Cli K A} (h : KReachable ks) (r : R) (i : Requests.Id Cli) :
    ((ks.s.rep r).ent i → ∃ p, (ks.s.rep r).app i = some p) ∧
      (Takes ks.s.g (ks.s.rep r) i → (ks.s.rep r).app i = none) :=
  ⟨answer_is_true (refines h) r i, applied_once (refines h) r i⟩

/-! ## That the rules are not empty -/

/-- A request with a key and one write. Its record is made and given a
token; two arrivals read it; the first one's try is applied by a replica.
The second arrival's try of the same write, at that replica, is then not
taken for new: the replica has the entry, and answers from it. -/
theorem witness : ∃ ks : KState Bool Unit Unit Bool, KReachable ks ∧
    ks.view true () = some ⟨(), some 0⟩ ∧ ks.view false () = some ⟨(), some 0⟩ ∧
    (ks.s.rep true).ent ⟨(), 0⟩ ∧ ¬ TakesT (ks.s.rep true) ⟨(), 0⟩ 0 := by
  let s0 : State Bool Unit :=
    ⟨⟨fun _ => False, fun _ => 0, fun _ => False, fun _ => 0, 0, fun _ => none⟩, fun _ => Rep.empty⟩
  let k0 : KState Bool Unit Unit Bool :=
    ⟨s0, fun _ => none, fun _ _ => none, fun _ => none, fun _ => 0, fun _ => False⟩
  have r0 : KReachable k0 :=
    .init k0 ⟨⟨fun _ h => h, fun _ => rfl, rfl, fun _ => rfl⟩, fun _ => rfl, fun _ _ => rfl,
      fun _ => rfl, fun _ h => h⟩
  have r1 := KReachable.step _ _ r0 (KStep.mkrec k0 () () 1 rfl rfl rfl)
  have r2 := KReachable.step _ _ r1 (KStep.addtok _ () () 0 (by simp) (Nat.le_refl _))
  have r3 := KReachable.step _ _ r2 (KStep.read _ true ())
  have r4 := KReachable.step _ _ r3 (KStep.read _ false ())
  have r5 := KReachable.step _ _ r4 (KStep.send _ true () true () 0 0 (by simp) (by simp)
    (by simp [TakesT, Rep.empty, k0, s0]))
  refine ⟨_, r5, ?_, ?_, ?_, ?_⟩ <;>
    simp [State.setRep, Rep.put, Rep.empty, TakesT, k0, s0]

end Brief.Keyed

