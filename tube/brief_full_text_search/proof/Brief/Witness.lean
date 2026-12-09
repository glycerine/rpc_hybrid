import Brief.Safety

/-!
The rules are not vacuous: a run in which a write is acknowledged and
then both the primary and a backup serve reads.

Two nodes, `true` the primary and `false` its backup, leases of 10, time
100: the primary applies write 0, the backup takes it, the primary
acknowledges it, and its next frame grants the backup a read lease.
-/
namespace Brief.Witness

def c0 : Cfg Bool := ⟨1, true, fun _ => True⟩

def s0 : State Bool where
  now := 100
  cfg := c0
  view := fun _ => c0
  known := fun _ => 1
  holds := fun _ _ => False
  nextW := 0
  acked := fun _ => False
  ackT := fun _ _ => 0
  ackd := fun _ _ _ => False
  lastAccept := fun _ => 0
  readUntil := fun _ => 0
  leaseEnd := fun _ _ => 0
  want := fun _ _ => False
  since := fun T _ => T ≤ 1
  ackTerm := fun _ => 0
  lt := fun _ => 0

def s1 : State Bool :=
  { s0 with holds := fun n w => s0.holds n w ∨ (n = true ∧ w = s0.nextW), nextW := s0.nextW + 1 }

def s2 : State Bool := s1.framed true false

def s3 : State Bool :=
  { s2 with
    acked := fun v => s2.acked v ∨ v = 0
    ackTerm := fun v => if v = 0 then (s2.view true).term else s2.ackTerm v }

def s4 : State Bool := s3.granted 10 true false

theorem init0 : Init s0 := by
  constructor <;> simp [s0, c0]

theorem step1 : Step 10 s0 s1 :=
  Step.write s0 true (by simp [Leads, PV, s0, c0])

theorem step2 : Step 10 s1 s2 :=
  Step.frame s1 true false (by simp [Leads, PV, s1, s0, c0]) (by decide) (by simp [s1, s0, c0])

theorem step3 : Step 10 s2 s3 :=
  Step.commit s2 true 0 (by simp [Leads, PV, s2, State.framed, s1, s0, c0])
    (by simp [s2, State.framed, s1, s0])
    (by simp [s2, State.framed, s1, s0])
    (by simp [s2, State.framed, s1, s0])
    (by intro b hb _; cases b <;> simp_all [s2, State.framed, s1, s0])
    (by intro b _ hN; exact absurd (Or.inl trivial) hN)

theorem step4 : Step 10 s3 s4 :=
  Step.grant s3 true false (by simp [Leads, PV, s3, s2, State.framed, s1, s0, c0])
    (by decide)
    (by simp [s3, s2, State.framed, s1, s0, c0])
    trivial
    (by simp [s3, s2, State.framed, s1, s0])
    (by intro b hb _; cases b <;> simp_all [s3, s2, State.framed, s1, s0])

theorem reach4 : Reachable 10 s4 :=
  .step _ _ (.step _ _ (.step _ _ (.step _ _ (.init _ init0) step1) step2) step3) step4

/-- A reachable state with an acknowledged write in which the primary
and the backup both serve reads (and, by `no_stale_read`, both hold it). -/
theorem reads_after_ack :
    ∃ s : State Bool, Reachable 10 s ∧ s.acked 0 ∧
      ServesReads 10 s true ∧ ServesReads 10 s false := by
  refine ⟨s4, reach4, ?_, ?_, ?_⟩
  · simp [s4, State.granted, State.framed, s3]
  · refine Or.inl ⟨?_, ?_⟩
    · simp [Leads, PV, s4, State.granted, State.framed, s3, s2, s1, s0, c0]
    · intro b hb _
      cases b
      · simp [s4, State.granted, State.framed, s3, s2, s1, s0]
      · exact absurd rfl hb
  · exact Or.inr (by simp [s4, State.granted, State.framed, s3, s2, s1, s0])

end Brief.Witness
