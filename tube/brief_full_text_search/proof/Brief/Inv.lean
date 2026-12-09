import Brief.Model

/-!
The invariant of the corrected rules. Each field is a fact about one
reachable state; together they are preserved by every step
(`Brief/Steps.lean`), and they give the safety theorems (`Brief/Safety.lean`).
-/
namespace Brief

variable {Node : Type} [DecidableEq Node]

/-- `p` still waits for `n` to take `w`. -/
def Pending (s : State Node) (p : Node) (w : Nat) (n : Node) : Prop :=
  n ≠ p ∧ Needs s p n ∧ ¬ s.ackd p n w

/-- `p` can never acknowledge `w`: a backup it needs has not taken `w`
from it and has seen a newer term, so it will take no more of `p`'s frames. -/
def Blocked (s : State Node) (p : Node) (w : Nat) : Prop :=
  ∃ x, x ≠ p ∧ Needs s p x ∧ ¬ s.ackd p x w ∧ (s.view p).term < s.known x

structure Inv (B : Nat) (s : State Node) : Prop where
  now_pos : 0 < s.now
  /-- the primary of a config is in its in-sync set -/
  cfg_prim : s.cfg.inSync s.cfg.primary
  view_prim : ∀ n, (s.view n).inSync (s.view n).primary
  /-- `since` is the history of the in-sync sets -/
  since_le : ∀ T n, s.since T n → T ≤ s.cfg.term
  since_mono : ∀ T T' n, s.since T n → T' ≤ T → s.since T' n
  since_cfg : ∀ n, s.since s.cfg.term n ↔ s.cfg.inSync n
  since_view : ∀ m n, (s.view m).inSync n → s.since (s.view m).term n
  /-- views are past records; a term names one record -/
  view_known : ∀ n, (s.view n).term ≤ s.known n
  known_cfg : ∀ n, s.known n ≤ s.cfg.term
  view_uniq : ∀ n m, (s.view n).term = (s.view m).term → s.view n = s.view m
  view_cfg : ∀ n, (s.view n).term = s.cfg.term → s.view n = s.cfg
  /-- what a primary knows of a backup comes from a frame of its view -/
  ack_pv : ∀ p b, 0 < s.ackT p b →
    PV s p ∧ b ≠ p ∧ (s.view p).term ≤ s.known b ∧ s.ackT p b ≤ s.lastAccept b
  ackd_ack : ∀ p b w, s.ackd p b w → 0 < s.ackT p b
  accept_le : ∀ n, s.lastAccept n ≤ s.now
  lease_le : ∀ b, s.readUntil b ≤ s.now + B
  /-- a backup still in the primary's term holds what it last acked -/
  same : ∀ p b, PV s p → 0 < s.ackT p b → s.known b = (s.view p).term →
    ∀ w, s.holds b w ↔ s.ackd p b w
  /-- a leading primary took its last frame before any backup took one of its view -/
  lead : ∀ p b, Leads s p → 0 < s.ackT p b → s.lastAccept p ≤ s.ackT p b
  holds_fresh : ∀ n w, s.holds n w → w < s.nextW
  ackd_fresh : ∀ p b w, s.ackd p b w → w < s.nextW
  /-- a node in sync after `p`'s view that `p` does not need was joined by
  a later primary: it has seen a newer term, and it took a frame after some
  backup `p` needs last took one of `p`'s -/
  late : ∀ p n, PV s p → s.since (s.view p).term n → ¬ Needs s p n →
    (s.view p).term < s.known n ∧
    ∃ x, x ≠ p ∧ Needs s p x ∧ (s.view p).term < s.known x ∧ s.ackT p x ≤ s.lastAccept n
  /-- a write a leading primary holds is on every node in sync since its
  view, and on every node that acked it, unless the primary still waits
  for that node or can never acknowledge the write -/
  full : ∀ p w n, Leads s p → s.holds p w → (s.since (s.view p).term n ∨ s.ackd p n w) →
    s.holds n w ∨ Pending s p w n ∨ Blocked s p w
  /-- an acknowledged write is on every node in sync since its term -/
  acked_on : ∀ w, s.acked w → s.ackTerm w ≤ s.cfg.term ∧
    ∀ n, s.since (s.ackTerm w) n → s.holds n w ∧ s.ackTerm w ≤ s.known n
  /-- once a write is acknowledged, the primary of an older view has lost
  its read authority for good -/
  acked_old : ∀ w p, s.acked w → PV s p → (s.view p).term < s.ackTerm w →
    ∃ x, x ≠ p ∧ Needs s p x ∧ (s.view p).term < s.known x ∧ s.ackT p x + B ≤ s.now
  /-- a lease was granted in a view that had its holder in sync -/
  lease_term : ∀ b, 0 < s.readUntil b → s.lt b ≤ s.known b ∧ s.since (s.lt b) b
  /-- a lease ends before the fence of any node in sync since it was
  granted, or that node granted it and remembers -/
  lease_bound : ∀ n b, n ≠ b → s.since (s.lt b) n →
    s.readUntil b ≤ max (s.lastAccept n + 2 * B) (s.leaseEnd n b)
  /-- a node with a live lease holds every acknowledged write -/
  lease_safe : ∀ w b, s.acked w → s.now < s.readUntil b →
    s.holds b w ∧ s.ackTerm w ≤ s.known b
  /-- a primary counts a backup only after a frame of its view -/
  want_ack : ∀ p b, s.want p b → 0 < s.ackT p b
  /-- a lease ends before the fence of any backup the record's primary
  counts, or that backup granted it and remembers: the backup may be in
  sync as soon as the primary's CAS lands -/
  want_bound : ∀ p b c, s.view p = s.cfg → s.cfg.primary = p → s.want p b → c ≠ b →
    s.readUntil c ≤ max (s.lastAccept b + 2 * B) (s.leaseEnd b c)

end Brief
