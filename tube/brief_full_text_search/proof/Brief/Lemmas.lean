import Brief.Inv

/-! Facts that follow from the invariant in one state. -/
namespace Brief

variable {Node : Type} [DecidableEq Node] {B : Nat} {s : State Node}

/-- Unfold the state updates and the predicates over them. -/
macro "st" : tactic =>
  `(tactic| try simp only [State.framed, State.granted, State.load, State.restarted,
      State.setRec, PV, Leads, Needs, Pending, Blocked, Auth] at *)

omit [DecidableEq Node] in
/-- A primary of its view was in sync in that view's term. -/
theorem Inv.since_self (I : Inv B s) {p : Node} (hp : PV s p) :
    s.since (s.view p).term p := by
  have h1 := I.since_view p p
  have h2 := I.view_prim p
  st; grind

omit [DecidableEq Node] in
/-- A term has one primary. -/
theorem Inv.pv_inj (I : Inv B s) {p q : Node} (hp : PV s p) (hq : PV s q)
    (h : (s.view p).term = (s.view q).term) : p = q := by
  have h1 := I.view_uniq p q h
  st; grind

omit [DecidableEq Node] in
/-- Views are no newer than the record. -/
theorem Inv.view_le (I : Inv B s) (p : Node) : (s.view p).term ≤ s.cfg.term :=
  Nat.le_trans (I.view_known p) (I.known_cfg p)

omit [DecidableEq Node] in
/-- The record's primary, with the record as its view, leads. -/
theorem Inv.leads_cfg (I : Inv B s) {p : Node} (hv : s.view p = s.cfg)
    (hp : s.cfg.primary = p) : Leads s p := by
  have h1 := I.view_known p
  have h2 := I.known_cfg p
  st; grind

omit [DecidableEq Node] in
/-- The primary of a newer view was in sync since any older view. -/
theorem Inv.since_later (I : Inv B s) {q : Node} (hq : PV s q) {T : Nat}
    (h : T ≤ (s.view q).term) : s.since T q :=
  I.since_mono _ _ _ (I.since_self hq) h

omit [DecidableEq Node] in
/-- What a primary recorded of a backup is no later than the backup's last frame. -/
theorem Inv.ackT_le (I : Inv B s) (p b : Node) : s.ackT p b ≤ s.lastAccept b := by
  have h1 := I.ack_pv p b
  omega

omit [DecidableEq Node] in
/-- The fence. The primary `q` of a newer view took its last frame no
earlier than some backup that `p` needs last took one of `p`'s; that backup
has seen a newer term and takes no more of them. So `p`'s read authority
ends within `B` of `q`'s last frame. -/
theorem Inv.fence (I : Inv B s) {p q : Node} (hp : PV s p) (hq : PV s q)
    (h : (s.view p).term < (s.view q).term) :
    ∃ x, x ≠ p ∧ Needs s p x ∧ (s.view p).term < s.known x ∧ s.ackT p x ≤ s.lastAccept q := by
  have hs : s.since (s.view p).term q := I.since_later hq (Nat.le_of_lt h)
  by_cases hN : Needs s p q
  · refine ⟨q, ?_, hN, ?_, I.ackT_le p q⟩
    · intro e; subst e; omega
    · have := I.view_known q; omega
  · exact (I.late p q hp hs hN).2

end Brief
