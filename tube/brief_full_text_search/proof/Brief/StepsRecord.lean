import Brief.Lemmas

/-! The invariant is preserved by a change of the record: the controller's
(or a primary's shrink), and a primary's join. -/
namespace Brief

variable {Node : Type} [DecidableEq Node] {B : Nat} {s : State Node}

omit [DecidableEq Node] in
/-- A record that only drops nodes adds nothing to the history of a term
that existed already. -/
theorem since_control (I : Inv B s) {c : Cfg Node} (hc3 : ∀ n, c.inSync n → s.cfg.inSync n)
    {T : Nat} {n : Node} (hT : T ≤ s.cfg.term)
    (h : s.since T n ∨ (T ≤ c.term ∧ c.inSync n)) : s.since T n := by
  rcases h with h | ⟨_, h⟩
  · exact h
  · exact I.since_mono _ _ _ ((I.since_cfg n).2 (hc3 n h)) hT

omit [DecidableEq Node] in
theorem inv_control (I : Inv B s) (c : Cfg Node) (hc1 : c.term = s.cfg.term + 1)
    (hc2 : c.inSync c.primary) (hc3 : ∀ n, c.inSync n → s.cfg.inSync n) :
    Inv B (s.setRec c) :=
  { I with
    cfg_prim := hc2
    since_le := fun T n h => by
      rcases h with h | ⟨h, _⟩
      · have := I.since_le T n h; st; omega
      · exact h
    since_mono := fun T T' n h hle => by
      rcases h with h | ⟨h1, h2⟩
      · exact Or.inl (I.since_mono T T' n h hle)
      · exact Or.inr ⟨Nat.le_trans hle h1, h2⟩
    since_cfg := fun n => by
      constructor
      · intro h
        rcases h with h | ⟨_, h⟩
        · have := I.since_le _ n h; st; omega
        · exact h
      · intro h; exact Or.inr ⟨Nat.le_refl _, h⟩
    since_view := fun m n h => Or.inl (I.since_view m n h)
    known_cfg := fun n => by have := I.known_cfg n; st; omega
    view_cfg := fun n h => by have := I.view_le n; st; omega
    late := fun p n hp hs hN => I.late p n hp (since_control I hc3 (I.view_le p) hs) hN
    full := fun p w n hl hh hs => by
      refine I.full p w n hl hh ?_
      rcases hs with hs | hs
      · exact Or.inl (since_control I hc3 (I.view_le p) hs)
      · exact Or.inr hs
    acked_on := fun w hw => by
      obtain ⟨h1, h2⟩ := I.acked_on w hw
      exact ⟨by st; omega, fun n hn => h2 n (since_control I hc3 h1 hn)⟩
    lease_term := fun b hb => ⟨(I.lease_term b hb).1, Or.inl (I.lease_term b hb).2⟩
    lease_bound := fun n b hne hs => by
      by_cases hz : 0 < s.readUntil b
      · have hlt : s.lt b ≤ s.cfg.term :=
          Nat.le_trans (I.lease_term b hz).1 (I.known_cfg b)
        exact I.lease_bound n b hne (since_control I hc3 hlt hs)
      · have : s.readUntil b = 0 := by omega
        st; omega
    want_bound := fun p b c hv _ _ _ => by
      -- no node has loaded the new record yet
      have h1 := I.view_le p; have h2 := congrArg Cfg.term hv
      st; omega }

omit [DecidableEq Node] in
theorem inv_join (I : Inv B s) (p0 b0 : Node) (hv : s.view p0 = s.cfg)
    (hp : s.cfg.primary = p0) (hnb : ¬ s.cfg.inSync b0) (hw : s.want p0 b0)
    (heq : ∀ w, s.ackd p0 b0 w ↔ s.holds p0 w) :
    Inv B (s.setRec ⟨s.cfg.term + 1, p0, fun n => s.cfg.inSync n ∨ n = b0⟩) := by
  have ha : 0 < s.ackT p0 b0 := I.want_ack p0 b0 hw
  have hl : Leads s p0 := I.leads_cfg hv hp
  have hT : (s.view p0).term = s.cfg.term := by rw [hv]
  obtain ⟨_, hne, hkb, hab⟩ := I.ack_pv p0 b0 ha
  have hkb' : s.known b0 = s.cfg.term := by have := I.known_cfg b0; omega
  have hsame : ∀ w, s.holds b0 w ↔ s.holds p0 w := fun w =>
    Iff.trans (I.same p0 b0 hl.1 ha (by omega) w) (heq w)
  have hsp : ∀ T, T ≤ s.cfg.term → s.since T p0 := fun T h =>
    I.since_later hl.1 (by omega)
  -- the history of an existing term gains only `b0`
  have key : ∀ {T n}, T ≤ s.cfg.term →
      (s.since T n ∨ (T ≤ s.cfg.term + 1 ∧ (s.cfg.inSync n ∨ n = b0))) →
      s.since T n ∨ n = b0 := by
    intro T n hle h
    rcases h with h | ⟨_, h | h⟩
    · exact Or.inl h
    · exact Or.inl (I.since_mono _ _ _ ((I.since_cfg n).2 h) hle)
    · exact Or.inr h
  -- a primary of an older view
  have older : ∀ p, PV s p → p ≠ p0 → (s.view p).term < s.cfg.term := by
    intro p hpv hpne
    have h1 := I.view_le p
    have h2 : (s.view p).term ≠ s.cfg.term := fun e => hpne (I.pv_inj hpv hl.1 (by omega))
    omega
  exact
  { I with
    cfg_prim := Or.inl (by have := I.cfg_prim; rw [hp] at this; exact this)
    since_le := fun T n h => by
      rcases h with h | ⟨h, _⟩
      · have := I.since_le T n h; st; omega
      · exact h
    since_mono := fun T T' n h hle => by
      rcases h with h | ⟨h1, h2⟩
      · exact Or.inl (I.since_mono T T' n h hle)
      · exact Or.inr ⟨Nat.le_trans hle h1, h2⟩
    since_cfg := fun n => by
      constructor
      · intro h
        rcases h with h | ⟨_, h⟩
        · have := I.since_le _ n h; st; omega
        · exact h
      · intro h; exact Or.inr ⟨Nat.le_refl _, h⟩
    since_view := fun m n h => Or.inl (I.since_view m n h)
    known_cfg := fun n => by have := I.known_cfg n; st; omega
    view_cfg := fun n h => by have := I.view_le n; st; omega
    late := fun p n hpv hs hN => by
      rcases key (I.view_le p) hs with hs | e
      · exact I.late p n hpv hs hN
      · subst e
        by_cases ep : p = p0
        · subst ep; exact absurd (Or.inr hw) hN
        · have hlt := older p hpv ep
          refine ⟨by st; omega, ?_⟩
          have h1 := I.lead p0 n hl ha
          by_cases hNp : Needs s p p0
          · refine ⟨p0, Ne.symm ep, hNp, ?_, ?_⟩
            · have := I.view_known p0; st; omega
            · have := I.ackT_le p p0; st; omega
          · obtain ⟨_, x, x1, x2, x3, x4⟩ := I.late p p0 hpv (hsp _ (Nat.le_of_lt hlt)) hNp
            exact ⟨x, x1, x2, x3, by st; omega⟩
    full := fun p w n hlp hh hs => by
      have hs' : (s.since (s.view p).term n ∨ s.ackd p n w) ∨ n = b0 := by
        rcases hs with hs | hs
        · rcases key (I.view_le p) hs with h | h
          · exact Or.inl (Or.inl h)
          · exact Or.inr h
        · exact Or.inl (Or.inr hs)
      rcases hs' with hs' | e
      · exact I.full p w n hlp hh hs'
      · subst e
        by_cases ep : p = p0
        · subst ep
          by_cases hk : s.ackd p n w
          · exact Or.inl ((hsame w).2 ((heq w).1 hk))
          · exact Or.inr (Or.inl ⟨hne, Or.inr hw, hk⟩)
        · have hlt := older p hlp.1 ep
          rcases I.full p w p0 hlp hh (Or.inl (hsp _ (Nat.le_of_lt hlt))) with
            h | ⟨_, h2, h3⟩ | h
          · exact Or.inl ((hsame w).2 h)
          · refine Or.inr (Or.inr ⟨p0, Ne.symm ep, h2, h3, ?_⟩)
            have := I.view_known p0; st; omega
          · exact Or.inr (Or.inr h)
    acked_on := fun w hwa => by
      obtain ⟨h1, h2⟩ := I.acked_on w hwa
      refine ⟨by st; omega, fun n hn => ?_⟩
      rcases key h1 hn with hn | e
      · exact h2 n hn
      · subst e
        exact ⟨(hsame w).2 (h2 p0 (hsp _ h1)).1, by st; omega⟩
    lease_term := fun b hb => ⟨(I.lease_term b hb).1, Or.inl (I.lease_term b hb).2⟩
    lease_bound := fun n b hnb' hs => by
      by_cases hz : 0 < s.readUntil b
      · have hlt : s.lt b ≤ s.cfg.term :=
          Nat.le_trans (I.lease_term b hz).1 (I.known_cfg b)
        rcases key hlt hs with hs | e
        · exact I.lease_bound n b hnb' hs
        · -- the joined backup: counted since it last answered within B
          subst e
          exact I.want_bound p0 n b hv hp hw (fun h => hnb' h.symm)
      · have : s.readUntil b = 0 := by st; omega
        st; omega
    want_bound := fun p b c hv' _ _ _ => by
      have h1 := I.view_le p; have h2 := congrArg Cfg.term hv'
      st; omega }

end Brief
