import Brief.Lemmas

/-! The invariant is preserved when a node loads the record, and when it
restarts. -/
namespace Brief

variable {Node : Type} [DecidableEq Node] {B : Nat} {s : State Node}

theorem inv_load (I : Inv B s) (n0 : Node) : Inv B (s.load n0) := by
  have hk0 := I.known_cfg n0
  -- a node sees no older term by loading
  have kmono : ∀ x, s.known x ≤ (s.load n0).known x := by
    intro x; st; grind
  exact
  { I with
    view_prim := fun n => by
      have h1 := I.view_prim n; have h2 := I.cfg_prim
      st; grind
    since_view := fun m n h => by
      have h1 := I.since_view m n; have h2 := I.since_cfg n
      st; grind
    view_known := fun n => by
      have h1 := I.view_known n
      st; grind
    known_cfg := fun n => by
      have h1 := I.known_cfg n
      st; grind
    view_uniq := fun n m h => by
      have h1 := I.view_uniq n m; have h2 := I.view_cfg n; have h3 := I.view_cfg m
      st; grind
    view_cfg := fun n h => by
      have h1 := I.view_cfg n
      st; grind
    ack_pv := fun p b h => by
      have h1 := I.ack_pv p b
      have h2 := kmono b
      st; grind
    ackd_ack := fun p b w h => by
      have h1 := I.ackd_ack p b w
      st; grind
    same := fun p b hp ha hk w => by
      have h1 := I.same p b; have h2 := I.ack_pv p b
      st; grind
    lead := fun p b hl ha => by
      have h1 := I.lead p b
      st; grind
    ackd_fresh := fun p b w h => by
      have h1 := I.ackd_fresh p b w
      st; grind
    late := fun p n hp hs hN => by
      by_cases e : p = n0
      · subst e
        have h1 := I.since_cfg n
        st; grind
      · have hp' : PV s p := by st; grind
        have hs' : s.since (s.view p).term n := by st; grind
        have hN' : ¬ Needs s p n := by st; grind
        obtain ⟨h1, x, x1, x2, x3, x4⟩ := I.late p n hp' hs' hN'
        have k1 := kmono n; have k2 := kmono x
        refine ⟨by st; grind, x, x1, by st; grind, by st; grind, by st; grind⟩
    full := fun p w n hl hh hs => by
      by_cases e : p = n0
      · subst e
        have h1 := I.since_cfg n
        by_cases en : n = p
        · subst en; exact Or.inl hh
        · refine Or.inr (Or.inl ⟨en, ?_, ?_⟩) <;> (st; grind)
      · have hl' : Leads s p := by st; grind
        have hs' : s.since (s.view p).term n ∨ s.ackd p n w := by st; grind
        rcases I.full p w n hl' hh hs' with h | ⟨h1, h2, h3⟩ | ⟨x, x1, x2, x3, x4⟩
        · exact Or.inl h
        · exact Or.inr (Or.inl ⟨h1, by st; grind, by st; grind⟩)
        · have k2 := kmono x
          exact Or.inr (Or.inr ⟨x, x1, by st; grind, by st; grind, by st; grind⟩)
    acked_on := fun w hw => by
      obtain ⟨h1, h2⟩ := I.acked_on w hw
      exact ⟨h1, fun n hn => ⟨(h2 n hn).1, Nat.le_trans (h2 n hn).2 (kmono n)⟩⟩
    acked_old := fun w p hw hp hlt => by
      by_cases e : p = n0
      · subst e
        have h1 := (I.acked_on w hw).1
        st; grind
      · have hp' : PV s p := by st; grind
        have hlt' : (s.view p).term < s.ackTerm w := by st; grind
        obtain ⟨x, x1, x2, x3, x4⟩ := I.acked_old w p hw hp' hlt'
        have k2 := kmono x
        exact ⟨x, x1, by st; grind, by st; grind, by st; grind⟩
    lease_term := fun b hb =>
      ⟨Nat.le_trans (I.lease_term b hb).1 (kmono b), (I.lease_term b hb).2⟩
    lease_safe := fun w b hw hlive =>
      ⟨(I.lease_safe w b hw hlive).1, Nat.le_trans (I.lease_safe w b hw hlive).2 (kmono b)⟩
    want_ack := fun p b h => by
      have h1 := I.want_ack p b
      st; grind
    want_bound := fun p b c hv hp h hc => by
      have h1 := I.want_bound p b c
      st; grind }

theorem inv_restart (I : Inv B s) (n0 : Node) : Inv B (s.restarted n0) := by
  have J : Inv B (s.load n0) := inv_load I n0
  have amono : ∀ x, (s.load n0).lastAccept x ≤ (s.restarted n0).lastAccept x := by
    intro x; have := I.accept_le x; st; grind
  exact
  { J with
    ack_pv := fun p b h => by
      obtain ⟨h1, h2, h3, h4⟩ := J.ack_pv p b h
      exact ⟨h1, h2, h3, Nat.le_trans h4 (amono b)⟩
    accept_le := fun n => by
      have h1 := I.accept_le n
      st; grind
    lease_le := fun b => by
      have h1 := I.lease_le b
      st; grind
    lead := fun p b hl ha => by
      have h1 := J.lead p b hl ha
      st; grind
    late := fun p n hp hs hN => by
      obtain ⟨h1, x, x1, x2, x3, x4⟩ := J.late p n hp hs hN
      exact ⟨h1, x, x1, x2, x3, Nat.le_trans x4 (amono n)⟩
    lease_term := fun b hb => by
      have h1 := J.lease_term b
      st; grind
    lease_bound := fun n b hne hs => by
      have h1 := J.lease_bound n b hne hs
      have h2 := I.lease_le b
      st; grind
    lease_safe := fun w b hw hlive => by
      have h1 := J.lease_safe w b hw
      st; grind
    want_bound := fun p b c hv hp h hc => by
      have h1 := J.want_bound p b c hv hp h hc
      have h2 := I.lease_le c; have h3 := I.accept_le b
      st; grind }

end Brief
