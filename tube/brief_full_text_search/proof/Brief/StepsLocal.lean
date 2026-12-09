import Brief.Lemmas

/-! The invariant is preserved by the steps that change neither the
record nor a view: time, a write, an acknowledgement, a join started. -/
namespace Brief

variable {Node : Type} [DecidableEq Node] {B : Nat} {s : State Node}

omit [DecidableEq Node] in
theorem inv_tick (I : Inv B s) (t : Nat) (h : s.now ≤ t) : Inv B { s with now := t } :=
  { I with
    now_pos := Nat.lt_of_lt_of_le I.now_pos h
    accept_le := fun n => Nat.le_trans (I.accept_le n) h
    lease_le := fun b => by have := I.lease_le b; simp only []; omega
    acked_old := fun w p hw hp hlt => by
      obtain ⟨x, h1, h2, h3, h4⟩ := I.acked_old w p hw hp hlt
      exact ⟨x, h1, h2, h3, by simp only []; omega⟩
    lease_safe := fun w b hw hl => I.lease_safe w b hw (by simp only [] at hl; omega) }

omit [DecidableEq Node] in
theorem inv_want (I : Inv B s) (p0 b0 : Node) (ha : 0 < s.ackT p0 b0)
    (hfr : s.now < s.ackT p0 b0 + B) :
    Inv B { s with want := fun x y => s.want x y ∨ (x = p0 ∧ y = b0) } :=
  { I with
    want_ack := fun p b h => by
      rcases h with h | ⟨e1, e2⟩
      · exact I.want_ack p b h
      · subst e1 e2; exact ha
    want_bound := fun p b c hv hp h hc => by
      rcases h with h | ⟨e1, e2⟩
      · exact I.want_bound p b c hv hp h hc
      · subst e1 e2
        -- every lease ends within B of now, and the backup answered less than B ago
        have h1 := I.lease_le c; have h2 := I.ackT_le p b
        show s.readUntil c ≤ max (s.lastAccept b + 2 * B) (s.leaseEnd b c)
        omega
    late := fun p n hp hs hN => by
      obtain ⟨h1, x, h2, h3, h4, h5⟩ := I.late p n hp hs (by st; grind)
      exact ⟨h1, x, h2, by st; grind, h4, h5⟩
    full := fun p w n hl hh hs => by
      rcases I.full p w n hl hh hs with h | h | ⟨x, h1, h2, h3, h4⟩
      · exact Or.inl h
      · exact Or.inr (Or.inl (by st; grind))
      · exact Or.inr (Or.inr ⟨x, h1, by st; grind, h3, h4⟩)
    acked_old := fun w p hw hp hlt => by
      obtain ⟨x, h1, h2, h3, h4⟩ := I.acked_old w p hw hp hlt
      exact ⟨x, h1, by st; grind, h3, h4⟩ }

theorem inv_write (I : Inv B s) (p0 : Node) (hl : Leads s p0) :
    Inv B { s with
      holds := fun n w => s.holds n w ∨ (n = p0 ∧ w = s.nextW)
      nextW := s.nextW + 1 } :=
  { I with
    same := fun p b hp ha hk w => by
      have h1 := I.same p b hp ha hk w
      have h2 := I.ack_pv p b ha
      have h3 : b = p0 → p0 = p := fun e => I.pv_inj hl.1 hp (by st; grind)
      st; grind
    holds_fresh := fun n w h => by
      have h1 := I.holds_fresh n w
      st; grind
    ackd_fresh := fun p b w h => by
      have h1 := I.ackd_fresh p b w h
      st; omega
    full := fun p w n hlp hh hs => by
      rcases hh with hh | ⟨e1, e2⟩
      · rcases I.full p w n hlp hh hs with h | h | h
        · exact Or.inl (Or.inl h)
        · exact Or.inr (Or.inl h)
        · exact Or.inr (Or.inr h)
      · subst e1 e2
        have fr : ∀ b, ¬ s.ackd p b s.nextW := fun b h => by
          have := I.ackd_fresh p b _ h; omega
        rcases hs with hs | hs
        · by_cases e : n = p
          · exact Or.inl (Or.inr ⟨e, rfl⟩)
          · by_cases hN : Needs s p n
            · exact Or.inr (Or.inl ⟨e, hN, fr n⟩)
            · obtain ⟨_, x, h2, h3, h4, _⟩ := I.late p n hl.1 hs hN
              exact Or.inr (Or.inr ⟨x, h2, h3, fr x, h4⟩)
        · exact absurd hs (fr n)
    acked_on := fun w hw => by
      obtain ⟨h1, h2⟩ := I.acked_on w hw
      exact ⟨h1, fun n hn => ⟨Or.inl (h2 n hn).1, (h2 n hn).2⟩⟩
    lease_safe := fun w b hw hlive => by
      obtain ⟨h1, h2⟩ := I.lease_safe w b hw hlive
      exact ⟨Or.inl h1, h2⟩ }

omit [DecidableEq Node] in
/-- What an acknowledgement rests on: the write is on every node in sync
since the primary's view, and they have all seen its term. -/
theorem commit_all (I : Inv B s) {p0 : Node} {w0 : Nat} (hl : Leads s p0) (hh : s.holds p0 w0)
    (g1 : ∀ b, b ≠ p0 → Needs s p0 b → s.ackd p0 b w0) (n : Node)
    (hs : s.since (s.view p0).term n ∨ s.ackd p0 n w0) :
    s.holds n w0 ∧ (s.view p0).term ≤ s.known n := by
  constructor
  · rcases I.full p0 w0 n hl hh hs with h | ⟨h1, h2, h3⟩ | ⟨x, h1, h2, h3, _⟩
    · exact h
    · exact absurd (g1 n h1 h2) h3
    · exact absurd (g1 x h1 h2) h3
  · by_cases e : n = p0
    · subst e; exact Nat.le_of_eq hl.2
    · have key : s.ackd p0 n w0 → (s.view p0).term ≤ s.known n := fun h =>
        (I.ack_pv p0 n (I.ackd_ack p0 n w0 h)).2.2.1
      rcases hs with hs | hs
      · by_cases hN : Needs s p0 n
        · exact key (g1 n e hN)
        · exact Nat.le_of_lt (I.late p0 n hl.1 hs hN).1
      · exact key hs

omit [DecidableEq Node] in
theorem inv_commit (I : Inv B s) (p0 : Node) (w0 : Nat) (hl : Leads s p0) (hh : s.holds p0 w0)
    (hna : ¬ s.acked w0) (hf : s.lastAccept p0 + 2 * B ≤ s.now)
    (g1 : ∀ b, b ≠ p0 → Needs s p0 b → s.ackd p0 b w0)
    (g2 : ∀ b, b ≠ p0 → ¬ Needs s p0 b → s.ackd p0 b w0 ∨ s.leaseEnd p0 b ≤ s.now) :
    Inv B { s with
      acked := fun v => s.acked v ∨ v = w0
      ackTerm := fun v => if v = w0 then (s.view p0).term else s.ackTerm v } :=
  { I with
    acked_on := fun w hw => by
      by_cases e : w = w0
      · subst e
        simp only [↓reduceIte]
        exact ⟨I.view_le p0, fun n hn => commit_all I hl hh g1 n (Or.inl hn)⟩
      · have hw' : s.acked w := by rcases hw with h | h; exact h; exact absurd h e
        simp only [e, ↓reduceIte]
        exact I.acked_on w hw'
    acked_old := fun w p hw hp hlt => by
      by_cases e : w = w0
      · subst e
        simp only [↓reduceIte] at hlt
        obtain ⟨x, h1, h2, h3, h4⟩ := I.fence hp hl.1 hlt
        exact ⟨x, h1, h2, h3, by simp only []; omega⟩
      · have hw' : s.acked w := by rcases hw with h | h; exact h; exact absurd h e
        simp only [e, ↓reduceIte] at hlt
        exact I.acked_old w p hw' hp hlt
    lease_safe := fun w b hw hlive => by
      by_cases e : w = w0
      · subst e
        simp only [↓reduceIte]
        by_cases eb : b = p0
        · subst eb; exact ⟨hh, Nat.le_of_eq hl.2⟩
        · have hpos : 0 < s.readUntil b := by simp only [] at hlive; omega
          obtain ⟨t1, t2⟩ := I.lease_term b hpos
          by_cases hc : (s.view p0).term ≤ s.lt b
          · exact commit_all I hl hh g1 b (Or.inl (I.since_mono _ _ _ t2 hc))
          · have hb := I.lease_bound p0 b (Ne.symm eb)
              (I.since_later hl.1 (by omega))
            have hlive' : s.now < s.readUntil b := hlive
            have hle : ¬ s.leaseEnd p0 b ≤ s.now := by omega
            have hackd : s.ackd p0 b w := by
              by_cases hN : Needs s p0 b
              · exact g1 b eb hN
              · rcases g2 b eb hN with h | h
                · exact h
                · exact absurd h hle
            exact commit_all I hl hh g1 b (Or.inr hackd)
      · have hw' : s.acked w := by rcases hw with h | h; exact h; exact absurd h e
        simp only [e, ↓reduceIte]
        exact I.lease_safe w b hw' hlive }

end Brief
