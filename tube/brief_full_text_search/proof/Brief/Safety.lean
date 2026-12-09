import Brief.StepsLocal
import Brief.StepsRecord
import Brief.StepsLoad
import Brief.StepsFrame

/-!
The safety of the corrected rules.

`no_stale_read`: in every reachable state, a node that serves reads, as a
primary with read authority or as a backup with a read lease, holds every
write acknowledged to a client. `acked_in_sync`: so does every in-sync
replica of the record, hence any primary the controller may name next.
-/
namespace Brief

variable {Node : Type} [DecidableEq Node] {B : Nat}

omit [DecidableEq Node] in
/-- A shard as formed satisfies the invariant. -/
theorem inv_init {s : State Node} (h : Init s) : Inv B s where
  now_pos := h.now_pos
  cfg_prim := h.prim
  view_prim := fun n => by rw [h.view n]; exact h.prim
  since_le := fun T n hs => ((h.since T n).1 hs).1
  since_mono := fun T T' n hs hle =>
    (h.since T' n).2 ⟨Nat.le_trans hle ((h.since T n).1 hs).1, ((h.since T n).1 hs).2⟩
  since_cfg := fun n => ⟨fun hs => ((h.since _ n).1 hs).2, fun hc => (h.since _ n).2 ⟨Nat.le_refl _, hc⟩⟩
  since_view := fun m n hi => by
    rw [h.view m] at hi ⊢; exact (h.since _ n).2 ⟨Nat.le_refl _, hi⟩
  view_known := fun n => by rw [h.view n, h.known n]; exact Nat.le_refl _
  known_cfg := fun n => by rw [h.known n]; exact Nat.le_refl _
  view_uniq := fun n m _ => by rw [h.view n, h.view m]
  view_cfg := fun n _ => h.view n
  ack_pv := fun p b ha => by rw [h.ackT p b] at ha; omega
  ackd_ack := fun p b w ha => absurd ha (h.ackd p b w)
  accept_le := fun n => by rw [h.lastAccept n]; exact Nat.zero_le _
  lease_le := fun b => by rw [h.readUntil b]; exact Nat.zero_le _
  same := fun p b _ ha => by rw [h.ackT p b] at ha; omega
  lead := fun p b _ ha => by rw [h.ackT p b] at ha; omega
  holds_fresh := fun n w hh => absurd hh (h.holds n w)
  ackd_fresh := fun p b w ha => absurd ha (h.ackd p b w)
  late := fun p n _ hs hN => by
    rw [h.view p] at hs
    exact absurd (Or.inl (by rw [h.view p]; exact ((h.since _ n).1 hs).2)) hN
  full := fun p w _ _ hh => absurd hh (h.holds p w)
  acked_on := fun w hw => absurd hw (h.acked w)
  acked_old := fun w _ hw => absurd hw (h.acked w)
  lease_term := fun b hb => by rw [h.readUntil b] at hb; omega
  lease_bound := fun n b _ _ => by rw [h.readUntil b]; exact Nat.zero_le _
  lease_safe := fun w _ hw => absurd hw (h.acked w)
  want_ack := fun p b hw => absurd hw (h.want p b)
  want_bound := fun p b _ _ _ hw => absurd hw (h.want p b)

/-- Every step preserves the invariant. -/
theorem inv_step {s s' : State Node} (I : Inv B s) (h : Step B s s') : Inv B s' := by
  cases h with
  | tick t ht => exact inv_tick I t ht
  | write p hl => exact inv_write I p hl
  | frame p b hl hb hk => exact inv_frame I p b hl hb hk
  | grant p b hl hb hk hin ha hauth => exact inv_grant I p b hl hb hk hin ha hauth
  | commit p w hl hh hna hf g1 g2 => exact inv_commit I p w hl hh hna hf g1 g2
  | want p b ha hfr => exact inv_want I p b ha hfr
  | join p b hv hp hnb hw heq => exact inv_join I p b hv hp hnb hw heq
  | control c h1 h2 h3 => exact inv_control I c h1 h2 h3
  | refresh n => exact inv_load I n
  | restart n => exact inv_restart I n

/-- The invariant holds in every reachable state. -/
theorem inv_reachable {s : State Node} (h : Reachable B s) : Inv B s := by
  induction h with
  | init s hi => exact inv_init hi
  | step s s' _ hs ih => exact inv_step ih hs

/-- A node serves reads as a leading primary with read authority, or as
a holder of a read lease. -/
def ServesReads (B : Nat) (s : State Node) (n : Node) : Prop :=
  (Leads s n ∧ Auth B s n) ∨ s.now < s.readUntil n

omit [DecidableEq Node] in
/-- A leading primary with read authority holds every acknowledged write. -/
theorem primary_read {s : State Node} (I : Inv B s) {p : Node} (hl : Leads s p)
    (ha : Auth B s p) {w : Nat} (hw : s.acked w) : s.holds p w := by
  by_cases hc : s.ackTerm w ≤ (s.view p).term
  · exact ((I.acked_on w hw).2 p (I.since_later hl.1 hc)).1
  · obtain ⟨x, x1, x2, _, x4⟩ := I.acked_old w p hw hl.1 (by omega)
    have h1 := ha x x1 x2
    exfalso; omega

/-- No stale read: a node that serves reads holds every acknowledged write. -/
theorem no_stale_read {s : State Node} (h : Reachable B s) {n : Node}
    (hs : ServesReads B s n) {w : Nat} (hw : s.acked w) : s.holds n w := by
  have I := inv_reachable h
  rcases hs with ⟨hl, ha⟩ | hlease
  · exact primary_read I hl ha hw
  · exact (I.lease_safe w n hw hlease).1

/-- No acknowledged write is lost: every in-sync replica of the record
holds it, so the next primary, whoever it is, does. -/
theorem acked_in_sync {s : State Node} (h : Reachable B s) {n : Node}
    (hn : s.cfg.inSync n) {w : Nat} (hw : s.acked w) : s.holds n w := by
  have I := inv_reachable h
  obtain ⟨h1, h2⟩ := I.acked_on w hw
  exact (h2 n (I.since_mono _ _ _ ((I.since_cfg n).2 hn) h1)).1

/-- The record's primary holds every acknowledged write, whether or not it
has loaded the record yet or has read authority: a new primary starts
from a store that misses nothing. -/
theorem primary_complete {s : State Node} (h : Reachable B s) {w : Nat} (hw : s.acked w) :
    s.holds s.cfg.primary w :=
  acked_in_sync h (inv_reachable h).cfg_prim hw

end Brief
