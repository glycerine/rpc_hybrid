import Brief.Lemmas

/-! The invariant is preserved when a backup takes a frame, with or
without a read lease. -/
namespace Brief

variable {Node : Type} [DecidableEq Node] {B : Nat} {s : State Node}

theorem inv_frame (I : Inv B s) (p0 b0 : Node) (hl : Leads s p0) (hb : b0 ≠ p0)
    (hk : s.known b0 ≤ (s.view p0).term) : Inv B (s.framed p0 b0) := by
  -- the frame makes no term older and no last frame earlier
  have kmono : ∀ x, s.known x ≤ (s.framed p0 b0).known x := by intro x; st; grind
  have amono : ∀ x, s.lastAccept x ≤ (s.framed p0 b0).lastAccept x := by
    intro x; have := I.accept_le x; st; grind
  -- the backup does not lead after it
  have notlead : ∀ p, Leads (s.framed p0 b0) p → p ≠ b0 := by
    intro p hlp e
    have h1 : PV s p := hlp.1
    have h2 : (s.view p).term = (s.view p0).term := by have := hlp.2; st; grind
    exact hb (e ▸ I.pv_inj h1 hl.1 h2)
  -- the primary holds every write acknowledged up to its term
  have hold0 : ∀ w, s.acked w → s.ackTerm w ≤ (s.view p0).term → s.holds p0 w :=
    fun w hw h => ((I.acked_on w hw).2 p0 (I.since_later hl.1 h)).1
  exact
  { I with
    view_known := fun n => Nat.le_trans (I.view_known n) (kmono n)
    known_cfg := fun n => by
      have h1 := I.known_cfg n; have h2 := I.view_known p0; have h3 := I.known_cfg p0
      st; grind
    ack_pv := fun p b h => by
      have h1 := I.ack_pv p b; have h2 := kmono b; have h3 := I.accept_le b
      st; grind
    ackd_ack := fun p b w h => by
      have h1 := I.ackd_ack p b w; have h2 := I.now_pos
      st; grind
    accept_le := fun n => by have h1 := I.accept_le n; st; grind
    same := fun p b hp ha hkn w => by
      have h1 := I.same p b
      have h2 : (s.view p0).term = (s.view p).term → p0 = p := fun e => I.pv_inj hl.1 hp e
      st; grind
    lead := fun p b hlp ha => by
      have hne := notlead p hlp
      have hlp' : Leads s p := by st; grind
      have h1 := I.lead p b hlp'; have h2 := I.accept_le p
      st; grind
    holds_fresh := fun n w h => by
      have h1 := I.holds_fresh n w; have h2 := I.holds_fresh p0 w
      st; grind
    ackd_fresh := fun p b w h => by
      have h1 := I.ackd_fresh p b w; have h2 := I.holds_fresh p0 w
      st; grind
    late := fun p n hp hs hN => by
      obtain ⟨h1, x, x1, x2, x3, x4⟩ := I.late p n hp hs hN
      have k1 := kmono n; have k2 := kmono x; have a1 := amono n
      refine ⟨Nat.lt_of_lt_of_le h1 k1, x, x1, x2, Nat.lt_of_lt_of_le x3 k2, ?_⟩
      have hx : ¬ (p = p0 ∧ x = b0) := by
        rintro ⟨e1, e2⟩; rw [e1, e2] at x3; omega
      st; grind
    full := fun p w n hlp hh hs => by
      have hpb := notlead p hlp
      have hlp' : Leads s p := by st; grind
      have hh' : s.holds p w := by st; grind
      by_cases ep : p = p0
      · by_cases en : n = b0
        · exact Or.inl (by st; grind)
        · have hs' : s.since (s.view p).term n ∨ s.ackd p n w := by st; grind
          rcases I.full p w n hlp' hh' hs' with h | ⟨h1, h2, h3⟩ | ⟨x, x1, x2, x3, x4⟩
          · exact Or.inl (by st; grind)
          · exact Or.inr (Or.inl ⟨h1, h2, by st; grind⟩)
          · have hx : x ≠ b0 := by
              intro e; rw [e, ep] at x4; omega
            exact Or.inr (Or.inr ⟨x, x1, x2, by st; grind, by st; grind⟩)
      · have hs' : s.since (s.view p).term n ∨ s.ackd p n w := by st; grind
        rcases I.full p w n hlp' hh' hs' with h | ⟨h1, h2, h3⟩ | ⟨x, x1, x2, x3, x4⟩
        · by_cases en : n = b0
          · have hT : (s.view p).term ≠ (s.view p0).term := fun e => ep (I.pv_inj hlp'.1 hl.1 e)
            by_cases hlt : (s.view p).term < (s.view p0).term
            · rcases I.full p w p0 hlp' hh' (Or.inl (I.since_later hl.1 (Nat.le_of_lt hlt))) with
                g | ⟨g1, g2, g3⟩ | ⟨x, x1, x2, x3, x4⟩
              · exact Or.inl (by st; grind)
              · refine Or.inr (Or.inr ⟨p0, g1, g2, ?_, ?_⟩)
                · st; grind
                · have := hl.2; st; grind
              · have k2 := kmono x
                exact Or.inr (Or.inr ⟨x, x1, x2, by st; grind, by st; grind⟩)
            · have hgt : (s.view p0).term < (s.view p).term := by omega
              have nack : ¬ s.ackd p b0 w := fun h => by
                have := (I.ack_pv p b0 (I.ackd_ack p b0 w h)).2.2.1; omega
              by_cases hN : Needs s p b0
              · exact Or.inr (Or.inl ⟨by rw [en]; exact Ne.symm hpb, by rw [en]; exact hN,
                  by st; grind⟩)
              · rcases hs' with hs' | hs'
                · have := (I.late p n hlp'.1 hs' (by rw [en]; exact hN)).1
                  rw [en] at this; omega
                · rw [en] at hs'; exact absurd hs' nack
          · exact Or.inl (by st; grind)
        · exact Or.inr (Or.inl ⟨h1, h2, by st; grind⟩)
        · have k2 := kmono x
          exact Or.inr (Or.inr ⟨x, x1, x2, by st; grind, by st; grind⟩)
    acked_on := fun w hw => by
      obtain ⟨h1, h2⟩ := I.acked_on w hw
      refine ⟨h1, fun n hn => ?_⟩
      obtain ⟨a1, a2⟩ := h2 n hn
      by_cases en : n = b0
      · have h3 : s.ackTerm w ≤ (s.view p0).term := by rw [en] at a2; omega
        have h4 := hold0 w hw h3
        constructor <;> (st; grind)
      · constructor <;> (st; grind)
    acked_old := fun w p hw hp hlt => by
      obtain ⟨x, x1, x2, x3, x4⟩ := I.acked_old w p hw hp hlt
      have k2 := kmono x
      have hx : ¬ (p = p0 ∧ x = b0) := by
        rintro ⟨e1, e2⟩; rw [e1, e2] at x3; omega
      exact ⟨x, x1, x2, Nat.lt_of_lt_of_le x3 k2, by st; grind⟩
    lease_term := fun b hb' =>
      ⟨Nat.le_trans (I.lease_term b hb').1 (kmono b), (I.lease_term b hb').2⟩
    lease_bound := fun n b hne hs => by
      have h1 := I.lease_bound n b hne hs; have a1 := amono n
      show s.readUntil b ≤ max ((s.framed p0 b0).lastAccept n + 2 * B) (s.leaseEnd n b)
      omega
    lease_safe := fun w b hw hlive => by
      obtain ⟨a1, a2⟩ := I.lease_safe w b hw hlive
      by_cases en : b = b0
      · have h3 : s.ackTerm w ≤ (s.view p0).term := by rw [en] at a2; omega
        have h4 := hold0 w hw h3
        constructor <;> (st; grind)
      · constructor <;> (st; grind)
    want_ack := fun p b h => by
      have h1 := I.want_ack p b h; have h2 := I.now_pos
      st; grind
    want_bound := fun p b c hv hp h hc => by
      have h1 := I.want_bound p b c hv hp h hc; have a1 := amono b
      show s.readUntil c ≤ max ((s.framed p0 b0).lastAccept b + 2 * B) (s.leaseEnd b c)
      omega }

theorem inv_grant (I : Inv B s) (p0 b0 : Node) (hl : Leads s p0) (hb : b0 ≠ p0)
    (hk : s.known b0 ≤ (s.view p0).term) (hin : (s.view p0).inSync b0)
    (ha : 0 < s.ackT p0 b0) (hauth : Auth B s p0) : Inv B (s.granted B p0 b0) := by
  have J : Inv B (s.framed p0 b0) := inv_frame I p0 b0 hl hb hk
  have hab : s.ackT p0 b0 ≤ s.now := Nat.le_trans (I.ackT_le p0 b0) (I.accept_le b0)
  -- with read authority, every node in sync since the primary's view took
  -- a frame less than B ago: a lease granted now ends before its fence
  have bound : ∀ n, n ≠ p0 → s.since (s.view p0).term n → s.now < s.lastAccept n + B := by
    intro n hn hs
    by_cases hN : Needs s p0 n
    · have h1 := hauth n hn hN; have h2 := I.ackT_le p0 n; omega
    · obtain ⟨_, x, x1, x2, _, x4⟩ := I.late p0 n hl.1 hs hN
      have h1 := hauth x x1 x2; omega
  exact
  { J with
    lease_le := fun b => by
      have h1 := I.lease_le b; have h2 := I.lease_le b0
      st; split <;> omega
    lease_term := fun b hb' => by
      by_cases e : b = b0
      · have h1 := I.since_view p0 b0 hin
        st; grind
      · have h1 := J.lease_term b
        st; grind
    lease_bound := fun n b hne hs => by
      by_cases e : b = b0
      · have hs' : s.since (s.view p0).term n := by st; grind
        have hnb : n ≠ b0 := fun h => hne (h.trans e.symm)
        have A : s.readUntil b0 ≤ max (s.lastAccept n + 2 * B) (s.leaseEnd n b0) := by
          by_cases hz : 0 < s.readUntil b0
          · obtain ⟨t1, _⟩ := I.lease_term b0 hz
            exact I.lease_bound n b0 hnb (I.since_mono _ _ _ hs' (by omega))
          · omega
        by_cases en : n = p0
        · subst e en
          st; simp only [↓reduceIte, and_self, hnb]
          omega
        · have Bn := bound n en hs'
          subst e
          st; simp only [↓reduceIte, and_true, en, hnb]
          omega
      · have h1 := J.lease_bound n b hne (by st; grind)
        st; grind
    lease_safe := fun w b hw hlive => by
      by_cases e : b = b0
      · by_cases hc : s.ackTerm w ≤ (s.view p0).term
        · have h4 := ((I.acked_on w hw).2 p0 (I.since_later hl.1 hc)).1
          constructor <;> (st; grind)
        · obtain ⟨x, x1, x2, _, x4⟩ := I.acked_old w p0 hw hl.1 (by omega)
          have h1 := hauth x x1 x2
          exfalso; omega
      · have h1 := J.lease_safe w b hw
        st; grind
    want_bound := fun p b c hv hp hw hc => by
      have h1 := I.want_bound p b c hv hp hw hc
      have a1 := I.accept_le b
      by_cases e : c = b0
      · -- the lease granted now: the primary that counts `b` leads the
        -- record, so `b` took a frame less than B ago, or grants it itself
        have hlp : Leads s p := I.leads_cfg hv hp
        have hwa := I.want_ack p b hw
        have hbp : b ≠ p := (I.ack_pv p b hwa).2.1
        have key : b ≠ p0 → s.now < s.lastAccept b + B := by
          intro e1
          have h4 := I.ackT_le p b
          by_cases e2 : p = p0
          · subst e2
            have h2 := hauth b hbp (Or.inr hw)
            omega
          · have hlt : (s.view p0).term < (s.view p).term := by
              have h5 := I.view_le p0
              have h6 : (s.view p0).term ≠ (s.view p).term := fun h =>
                e2 (I.pv_inj hlp.1 hl.1 h.symm)
              have h7 : (s.view p).term = s.cfg.term := congrArg Cfg.term hv
              omega
            obtain ⟨x, x1, x2, _, x4⟩ := I.fence hl.1 hlp.1 hlt
            have h2 := hauth x x1 x2
            have h3 := I.lead p b hlp hwa
            omega
        subst e
        have hbc : b ≠ c := fun h => hc h.symm
        by_cases e1 : b = p0
        · subst e1
          st; simp only [↓reduceIte, and_self, hbc]
          omega
        · have k := key e1
          st; simp only [↓reduceIte, and_true, e1, hbc]
          omega
      · st; grind }

end Brief
