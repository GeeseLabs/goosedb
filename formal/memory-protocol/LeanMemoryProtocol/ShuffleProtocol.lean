-- Copyright 2026 GooseDB Developers
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

import Lean.Data.Json

open Lean
namespace ShuffleProtocol

structure ShuffleCfg where
  memLimit : Nat
  highWatermark : Nat
  lowWatermark : Nat
  diskCap : Nat
  localSlots : Nat
  s3Slots : Nat
  deriving DecidableEq, FromJson, ToJson

structure ShuffleState where
  cfg : ShuffleCfg
  directTopology : Bool
  localDiskHealthy : Bool
  s3Enabled : Bool
  draining : Bool
  hotMemBytes : Nat
  inflightLocalBytes : Nat
  inflightS3Bytes : Nat
  qLocal : Nat
  qS3 : Nat
  localDiskUsed : Nat
  s3CommittedBytes : Nat
  gatePeakMem : Nat
  drainedSinceOpen : Nat
  localBlocks : Nat
  remoteBlocks : Nat
  consumerHasTunnel : Bool
  stageHasTunnel : Bool
  attempt : Nat
  replaysLocal : Nat
  replaysRemoteOnly : Nat
  pendingLocalGc : Nat
  pendingS3Gc : Nat
  deriving DecidableEq, FromJson, ToJson

inductive ShuffleEvent where
  | produce (bytes : Nat)
  | dispatchDrain (blockBytes : Nat)
  | completeLocal (blockBytes : Nat) (ok : Bool)
  | completeS3 (blockBytes : Nat) (ok : Bool)
  | consumeHot (bytes : Nat)
  | setTopology (direct : Bool)
  | admitConsumer (isTunnel : Bool)
  | workerKill (hasLocalLoss : Bool)
  | finishOrCancelJob (localDeleteOk : Bool) (s3DeleteOk : Bool)
  | reconcileCleanup (localAvailable : Bool) (s3Available : Bool)
  deriving DecidableEq, FromJson, ToJson

inductive ShuffleAction where
  | admitted
  | gateOpened
  | gateClosed
  | dispatchedLocal
  | dispatchedS3
  | backpressure
  | localFailedFallback
  | completed
  | topologyUpdated
  | consumerAdmitted
  | consumerRejected
  | replayedLocal
  | remoteZeroReplay
  | gcDeferred
  | gcClean
  | noOp
  deriving DecidableEq, FromJson, ToJson

def memUsed (s : ShuffleState) : Nat :=
  s.hotMemBytes + s.inflightLocalBytes + s.inflightS3Bytes

def diskFootprint (s : ShuffleState) : Nat :=
  s.localDiskUsed + s.inflightLocalBytes

def cfgValid (c : ShuffleCfg) : Prop :=
  0 < c.lowWatermark ∧ c.lowWatermark < c.highWatermark ∧
    c.highWatermark ≤ c.memLimit ∧ 0 < c.localSlots ∧ 0 < c.s3Slots

instance (c : ShuffleCfg) : Decidable (cfgValid c) := by
  unfold cfgValid; infer_instance

def poolsBounded (s : ShuffleState) : Prop :=
  memUsed s ≤ s.cfg.memLimit ∧
    diskFootprint s ≤ s.cfg.diskCap ∧
    s.qLocal ≤ s.cfg.localSlots ∧
    s.qS3 ≤ s.cfg.s3Slots

instance (s : ShuffleState) : Decidable (poolsBounded s) := by
  unfold poolsBounded; infer_instance

def gateInv (s : ShuffleState) : Prop :=
  s.draining = true →
    s.gatePeakMem ≥ s.cfg.highWatermark ∧
      s.gatePeakMem ≤ memUsed s + s.drainedSinceOpen

instance (s : ShuffleState) : Decidable (gateInv s) := by
  unfold gateInv; infer_instance

def rosterInv (s : ShuffleState) : Prop :=
  (s.localBlocks > 0 → s.consumerHasTunnel = false) ∧
    (s.qLocal > 0 → s.directTopology = true ∧ s.stageHasTunnel = false ∧ s.consumerHasTunnel = false) ∧
    (s.stageHasTunnel = true → s.directTopology = false ∧ s.localBlocks = 0) ∧
    s.replaysRemoteOnly = 0

instance (s : ShuffleState) : Decidable (rosterInv s) := by
  unfold rosterInv; infer_instance

def shuffleInv (s : ShuffleState) : Prop :=
  cfgValid s.cfg ∧ poolsBounded s ∧ gateInv s ∧ rosterInv s

instance (s : ShuffleState) : Decidable (shuffleInv s) := by
  unfold shuffleInv; infer_instance

def localEligible (s : ShuffleState) (blockBytes : Nat) : Bool :=
  s.directTopology && !s.stageHasTunnel && !s.consumerHasTunnel && s.localDiskHealthy &&
    decide (diskFootprint s + blockBytes ≤ s.cfg.diskCap) &&
    decide (s.qLocal < s.cfg.localSlots)

def s3Eligible (s : ShuffleState) : Bool :=
  s.s3Enabled && decide (s.qS3 < s.cfg.s3Slots)

def step (s : ShuffleState) (e : ShuffleEvent) : ShuffleState × ShuffleAction :=
  match e with
  | .produce bytes =>
    if bytes = 0 then
      (s, .noOp)
    else if memUsed s + bytes > s.cfg.memLimit then
      (s, .backpressure)
    else
      let nextHot := s.hotMemBytes + bytes
      let nextMem := memUsed s + bytes
      if !s.draining && nextMem ≥ s.cfg.highWatermark then
        ({ s with
            hotMemBytes := nextHot,
            draining := true,
            gatePeakMem := nextMem,
            drainedSinceOpen := 0 }, .gateOpened)
      else
        ({ s with hotMemBytes := nextHot }, .admitted)
  | .dispatchDrain blockBytes =>
    if !s.draining || blockBytes = 0 || blockBytes > s.hotMemBytes then
      (s, .noOp)
    else if localEligible s blockBytes then
      ({ s with
          hotMemBytes := s.hotMemBytes - blockBytes,
          inflightLocalBytes := s.inflightLocalBytes + blockBytes,
          qLocal := s.qLocal + 1 }, .dispatchedLocal)
    else if s3Eligible s then
      ({ s with
          hotMemBytes := s.hotMemBytes - blockBytes,
          inflightS3Bytes := s.inflightS3Bytes + blockBytes,
          qS3 := s.qS3 + 1 }, .dispatchedS3)
    else
      (s, .backpressure)
  | .completeLocal blockBytes ok =>
    if s.qLocal = 0 || blockBytes = 0 || blockBytes > s.inflightLocalBytes then
      (s, .noOp)
    else if ok then
      let nextInflight := s.inflightLocalBytes - blockBytes
      let nextMem := s.hotMemBytes + nextInflight + s.inflightS3Bytes
      let nextDrained := if s.draining then s.drainedSinceOpen + blockBytes else s.drainedSinceOpen
      let base := { s with
        inflightLocalBytes := nextInflight,
        qLocal := s.qLocal - 1,
        localDiskUsed := s.localDiskUsed + blockBytes,
        localBlocks := s.localBlocks + 1,
        drainedSinceOpen := nextDrained }
      if s.draining && nextMem ≤ s.cfg.lowWatermark then
        ({ base with draining := false }, .gateClosed)
      else
        (base, .completed)
    else
      ({ s with
          hotMemBytes := s.hotMemBytes + blockBytes,
          inflightLocalBytes := s.inflightLocalBytes - blockBytes,
          qLocal := s.qLocal - 1,
          localDiskHealthy := false }, .localFailedFallback)
  | .completeS3 blockBytes ok =>
    if s.qS3 = 0 || blockBytes = 0 || blockBytes > s.inflightS3Bytes then
      (s, .noOp)
    else if ok then
      let nextInflight := s.inflightS3Bytes - blockBytes
      let nextMem := s.hotMemBytes + s.inflightLocalBytes + nextInflight
      let nextDrained := if s.draining then s.drainedSinceOpen + blockBytes else s.drainedSinceOpen
      let base := { s with
        inflightS3Bytes := nextInflight,
        qS3 := s.qS3 - 1,
        s3CommittedBytes := s.s3CommittedBytes + blockBytes,
        remoteBlocks := s.remoteBlocks + 1,
        drainedSinceOpen := nextDrained }
      if s.draining && nextMem ≤ s.cfg.lowWatermark then
        ({ base with draining := false }, .gateClosed)
      else
        (base, .completed)
    else
      ({ s with
          hotMemBytes := s.hotMemBytes + blockBytes,
          inflightS3Bytes := s.inflightS3Bytes - blockBytes,
          qS3 := s.qS3 - 1 }, .completed)
  | .consumeHot bytes =>
    if bytes = 0 || bytes > s.hotMemBytes then
      (s, .noOp)
    else
      let nextHot := s.hotMemBytes - bytes
      let nextMem := nextHot + s.inflightLocalBytes + s.inflightS3Bytes
      let nextDrained := if s.draining then s.drainedSinceOpen + bytes else s.drainedSinceOpen
      let base := { s with hotMemBytes := nextHot, drainedSinceOpen := nextDrained }
      if s.draining && nextMem ≤ s.cfg.lowWatermark then
        ({ base with draining := false }, .gateClosed)
      else
        (base, .completed)
  | .setTopology direct =>
    if direct then
      ({ s with directTopology := true, stageHasTunnel := false }, .topologyUpdated)
    else if s.localBlocks = 0 && s.qLocal = 0 && s.inflightLocalBytes = 0 then
      ({ s with directTopology := false, stageHasTunnel := true }, .topologyUpdated)
    else
      (s, .noOp)
  | .admitConsumer isTunnel =>
    if isTunnel && (s.localBlocks > 0 || s.qLocal > 0) then
      (s, .consumerRejected)
    else
      ({ s with consumerHasTunnel := s.consumerHasTunnel || isTunnel }, .consumerAdmitted)
  | .workerKill hasLocalLoss =>
    if s.localBlocks = 0 then
      (s, .remoteZeroReplay)
    else if hasLocalLoss then
      ({ s with
          attempt := s.attempt + 1,
          replaysLocal := s.replaysLocal + 1 }, .replayedLocal)
    else
      (s, .noOp)
  | .finishOrCancelJob localDeleteOk s3DeleteOk =>
    let addLocal := if localDeleteOk then 0 else s.localDiskUsed
    let addS3 := if s3DeleteOk then 0 else s.s3CommittedBytes
    let nextPendingLocal := s.pendingLocalGc + addLocal
    let nextPendingS3 := s.pendingS3Gc + addS3
    let post := { s with
      draining := false,
      hotMemBytes := 0,
      inflightLocalBytes := 0,
      inflightS3Bytes := 0,
      qLocal := 0,
      qS3 := 0,
      localDiskUsed := 0,
      s3CommittedBytes := 0,
      localBlocks := 0,
      remoteBlocks := 0,
      pendingLocalGc := nextPendingLocal,
      pendingS3Gc := nextPendingS3 }
    let act := if nextPendingLocal = 0 && nextPendingS3 = 0 then ShuffleAction.gcClean else .gcDeferred
    (post, act)
  | .reconcileCleanup localAvailable s3Available =>
    let nextPendingLocal := if localAvailable then 0 else s.pendingLocalGc
    let nextPendingS3 := if s3Available then 0 else s.pendingS3Gc
    let post := { s with
      pendingLocalGc := nextPendingLocal,
      pendingS3Gc := nextPendingS3 }
    let act := if nextPendingLocal = 0 && nextPendingS3 = 0 then ShuffleAction.gcClean else .gcDeferred
    (post, act)

def run : ShuffleState → List ShuffleEvent → ShuffleState
  | s, [] => s
  | s, e :: es => run (step s e).1 es

theorem shuffle_inv_preserved (s : ShuffleState) (e : ShuffleEvent)
    (h : shuffleInv s) : shuffleInv (step s e).1 := by
  rcases h with ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
  cases e with
  | produce bytes =>
    simp only [step]
    split
    · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
    · split
      · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
      · split
        · rename_i _ _ hopen
          simp only [Bool.and_eq_true, Bool.not_eq_true', decide_eq_true_eq] at hopen
          refine ⟨hcfg, ?_, ?_, ⟨hloc, hqlr, hstg, hrem⟩⟩
          · simp only [poolsBounded, memUsed, diskFootprint] at *
            omega
          · intro _
            simp only [memUsed] at *
            omega
        · refine ⟨hcfg, ?_, ?_, ⟨hloc, hqlr, hstg, hrem⟩⟩
          · simp only [poolsBounded, memUsed, diskFootprint] at *
            omega
          · intro hd
            have hg := hgate hd
            simp only [memUsed] at *
            omega
  | dispatchDrain blockBytes =>
    simp only [step]
    split
    · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
    · split
      · rename_i hnot hle
        simp only [localEligible, Bool.and_eq_true, Bool.not_eq_true', decide_eq_true_eq] at hle
        rcases hle with ⟨⟨⟨⟨⟨hdir, hst⟩, hct⟩, _⟩, hdcap⟩, hqlt⟩
        simp only [Bool.or_eq_true, Bool.not_eq_true', decide_eq_true_eq] at hnot
        refine ⟨hcfg, ?_, ?_, ?_⟩
        · simp only [poolsBounded, memUsed, diskFootprint] at *
          omega
        · intro hd
          have hg := hgate hd
          simp only [memUsed] at *
          omega
        · refine ⟨hloc, ?_, hstg, hrem⟩
          intro _
          exact ⟨hdir, hst, hct⟩
      · split
        · rename_i hnot _ hse
          simp only [s3Eligible, Bool.and_eq_true, decide_eq_true_eq] at hse
          simp only [Bool.or_eq_true, Bool.not_eq_true', decide_eq_true_eq] at hnot
          refine ⟨hcfg, ?_, ?_, ⟨hloc, hqlr, hstg, hrem⟩⟩
          · simp only [poolsBounded, memUsed, diskFootprint] at *
            omega
          · intro hd
            have hg := hgate hd
            simp only [memUsed] at *
            omega
        · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
  | completeLocal blockBytes ok =>
    simp only [step]
    split
    · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
    · rename_i hnot
      simp only [Bool.or_eq_true, decide_eq_true_eq] at hnot
      have hqpos : s.qLocal > 0 := by omega
      have hbl : blockBytes ≤ s.inflightLocalBytes := by omega
      have ⟨hdir, hst, hct⟩ := hqlr hqpos
      cases ok
      · simp only [Bool.false_eq_true, ↓reduceIte]
        refine ⟨hcfg, ?_, ?_, ?_⟩
        · simp only [poolsBounded, memUsed, diskFootprint] at *
          omega
        · intro hd
          have hg := hgate hd
          simp only [memUsed] at *
          omega
        · refine ⟨hloc, ?_, hstg, hrem⟩
          intro _
          exact ⟨hdir, hst, hct⟩
      · simp only [↓reduceIte]
        split
        · refine ⟨hcfg, ?_, ?_, ?_⟩
          · simp only [poolsBounded, memUsed, diskFootprint] at *
            omega
          · intro hd
            simp at hd
          · refine ⟨?_, ?_, ?_, hrem⟩
            · intro _; exact hct
            · intro _; exact ⟨hdir, hst, hct⟩
            · intro hst'; rw [hst] at hst'; cases hst'
        · refine ⟨hcfg, ?_, ?_, ?_⟩
          · simp only [poolsBounded, memUsed, diskFootprint] at *
            omega
          · intro hd
            have hg := hgate hd
            dsimp only at *
            rw [ite_eq_left hd]
            simp only [memUsed] at *
            omega
          · refine ⟨?_, ?_, ?_, hrem⟩
            · intro _; exact hct
            · intro _; exact ⟨hdir, hst, hct⟩
            · intro hst'; rw [hst] at hst'; cases hst'
  | completeS3 blockBytes ok =>
    simp only [step]
    split
    · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
    · rename_i hnot
      simp only [Bool.or_eq_true, decide_eq_true_eq] at hnot
      cases ok
      · simp only [Bool.false_eq_true, ↓reduceIte]
        refine ⟨hcfg, ?_, ?_, ⟨hloc, hqlr, hstg, hrem⟩⟩
        · simp only [poolsBounded, memUsed, diskFootprint] at *
          omega
        · intro hd
          have hg := hgate hd
          simp only [memUsed] at *
          omega
      · simp only [↓reduceIte]
        split
        · refine ⟨hcfg, ?_, ?_, ⟨hloc, hqlr, hstg, hrem⟩⟩
          · simp only [poolsBounded, memUsed, diskFootprint] at *
            omega
          · intro hd; simp at hd
        · refine ⟨hcfg, ?_, ?_, ⟨hloc, hqlr, hstg, hrem⟩⟩
          · simp only [poolsBounded, memUsed, diskFootprint] at *
            omega
          · intro hd
            have hg := hgate hd
            dsimp only at *
            rw [ite_eq_left hd]
            simp only [memUsed] at *
            omega
  | consumeHot bytes =>
    simp only [step]
    split
    · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
    · rename_i hnot
      simp only [Bool.or_eq_true, decide_eq_true_eq] at hnot
      split
      · refine ⟨hcfg, ?_, ?_, ⟨hloc, hqlr, hstg, hrem⟩⟩
        · simp only [poolsBounded, memUsed, diskFootprint] at *
          omega
        · intro hd; simp at hd
      · refine ⟨hcfg, ?_, ?_, ⟨hloc, hqlr, hstg, hrem⟩⟩
        · simp only [poolsBounded, memUsed, diskFootprint] at *
          omega
        · intro hd
          have hg := hgate hd
          dsimp only at *
          rw [ite_eq_left hd]
          simp only [memUsed] at *
          omega
  | setTopology direct =>
    simp only [step]
    cases direct
    · simp only [Bool.false_eq_true, ↓reduceIte]
      split
      · rename_i hzero
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hzero
        refine ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ?_⟩
        refine ⟨hloc, ?_, ?_, hrem⟩
        · intro hqp; have := hzero.1.2; dsimp only at hqp; omega
        · intro _; exact ⟨rfl, hzero.1.1⟩
      · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
    · simp only [↓reduceIte]
      refine ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ?_⟩
      refine ⟨hloc, ?_, ?_, hrem⟩
      · intro hqp
        have ⟨_, _, hct⟩ := hqlr hqp
        exact ⟨rfl, rfl, hct⟩
      · intro hfalse; cases hfalse
  | admitConsumer isTunnel =>
    simp only [step]
    split
    · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
    · rename_i hnot
      simp only [Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq] at hnot
      refine ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ?_⟩
      refine ⟨?_, ?_, hstg, hrem⟩
      · intro hlb
        have hct := hloc hlb
        cases isTunnel
        · simp [hct]
        · exfalso; exact hnot ⟨rfl, Or.inl hlb⟩
      · intro hqp
        have ⟨hdir, hst, hct⟩ := hqlr hqp
        cases isTunnel
        · simp [hdir, hst, hct]
        · exfalso; exact hnot ⟨rfl, Or.inr hqp⟩
  | workerKill hasLocalLoss =>
    simp only [step]
    split
    · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
    · split
      · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
      · exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩
  | finishOrCancelJob localDeleteOk s3DeleteOk =>
    simp only [step]
    refine ⟨hcfg, ?_, ?_, ?_⟩
    · simp only [poolsBounded, memUsed, diskFootprint]; omega
    · intro hd; simp at hd
    · refine ⟨?_, ?_, ?_, hrem⟩
      · intro h0; dsimp only at h0; omega
      · intro h0; dsimp only at h0; omega
      · intro hst; exact ⟨(hstg hst).1, rfl⟩
  | reconcileCleanup localAvailable s3Available =>
    simp only [step]
    exact ⟨hcfg, ⟨hmem, hdisk, hql, hqs⟩, hgate, ⟨hloc, hqlr, hstg, hrem⟩⟩

/-- Theorem 1: Under any sequence of events, memory usage, local disk footprint,
    and both local/S3 in-flight write slots never overflow their configured bounds. -/
theorem bounded_pools_never_overflow (s : ShuffleState) (es : List ShuffleEvent)
    (h : shuffleInv s) : poolsBounded (run s es) := by
  induction es generalizing s with
  | nil => exact h.2.1
  | cons e es ih =>
    exact ih (step s e).1 (shuffle_inv_preserved s e h)

/-- Theorem 2: Every open-to-close cycle of the dual-watermark drain gate must
    drain at least `highWatermark - lowWatermark` bytes before closing, preventing
    threshold oscillation. -/
theorem dual_watermark_no_oscillation (s : ShuffleState) (e : ShuffleEvent)
    (h : shuffleInv s) (hclose : (step s e).2 = .gateClosed) :
    (step s e).1.draining = false ∧
      memUsed (step s e).1 ≤ s.cfg.lowWatermark ∧
      (step s e).1.drainedSinceOpen ≥ s.cfg.highWatermark - s.cfg.lowWatermark := by
  have hgate := h.2.2.1
  cases e with
  | completeLocal blockBytes ok =>
    simp only [step] at hclose ⊢
    split at hclose
    · cases hclose
    · rename_i hnot
      rw [ite_eq_right hnot]
      cases ok
      · simp at hclose
      · simp only [↓reduceIte] at hclose ⊢
        split at hclose
        · rename_i hcond
          rw [ite_eq_left hcond]
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
          simp only [Bool.or_eq_true, decide_eq_true_eq] at hnot
          have hg := hgate hcond.1
          simp only [hcond.1, ↓reduceIte, memUsed] at *
          exact ⟨trivial, hcond.2, by omega⟩
        · cases hclose
  | completeS3 blockBytes ok =>
    simp only [step] at hclose ⊢
    split at hclose
    · cases hclose
    · rename_i hnot
      rw [ite_eq_right hnot]
      cases ok
      · simp at hclose
      · simp only [↓reduceIte] at hclose ⊢
        split at hclose
        · rename_i hcond
          rw [ite_eq_left hcond]
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
          simp only [Bool.or_eq_true, decide_eq_true_eq] at hnot
          have hg := hgate hcond.1
          simp only [hcond.1, ↓reduceIte, memUsed] at *
          exact ⟨trivial, hcond.2, by omega⟩
        · cases hclose
  | consumeHot bytes =>
    simp only [step] at hclose ⊢
    split at hclose
    · cases hclose
    · rename_i hnot
      rw [ite_eq_right hnot]
      split at hclose
      · rename_i hcond
        rw [ite_eq_left hcond]
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
        simp only [Bool.or_eq_true, decide_eq_true_eq] at hnot
        have hg := hgate hcond.1
        simp only [hcond.1, ↓reduceIte, memUsed] at *
        exact ⟨trivial, hcond.2, by omega⟩
      · cases hclose
  | produce _ =>
    simp only [step] at hclose
    split at hclose
    · cases hclose
    · split at hclose
      · cases hclose
      · split at hclose <;> cases hclose
  | dispatchDrain _ =>
    simp only [step] at hclose
    split at hclose
    · cases hclose
    · split at hclose
      · cases hclose
      · split at hclose <;> cases hclose
  | setTopology direct =>
    cases direct <;> simp only [step] at hclose
    · simp only [Bool.false_eq_true, ↓reduceIte] at hclose
      split at hclose <;> cases hclose
    · simp only [↓reduceIte] at hclose; cases hclose
  | admitConsumer _ =>
    simp only [step] at hclose
    split at hclose <;> cases hclose
  | workerKill _ =>
    simp only [step] at hclose
    split at hclose
    · cases hclose
    · split at hclose <;> cases hclose
  | finishOrCancelJob lOk sOk =>
    cases lOk <;> cases sOk <;> simp [step] at hclose <;> split at hclose <;> cases hclose
  | reconcileCleanup lAv sAv =>
    cases lAv <;> cases sAv <;> simp [step] at hclose <;> split at hclose <;> cases hclose

/-- Theorem 3: Work-conserving bounded-slot routing — while draining a valid hot
    block, whenever either a local slot or an S3 slot is eligible, dispatch never
    stalls in backpressure; whenever local is ineligible (slot full, disk >= 80%,
    ENOSPC, or tunnel topology) and S3 has a free slot, the block overflows to S3. -/
theorem work_conserving_s3_overflow (s : ShuffleState) (blockBytes : Nat)
    (hdrain : s.draining = true) (hpos : 0 < blockBytes) (hfit : blockBytes ≤ s.hotMemBytes) :
    ((localEligible s blockBytes = true ∨ s3Eligible s = true) →
      (step s (.dispatchDrain blockBytes)).2 ≠ .backpressure) ∧
    (localEligible s blockBytes = false → s3Eligible s = true →
      (step s (.dispatchDrain blockBytes)).2 = .dispatchedS3 ∧
        (step s (.dispatchDrain blockBytes)).1.qS3 = s.qS3 + 1 ∧
        (step s (.dispatchDrain blockBytes)).1.inflightS3Bytes = s.inflightS3Bytes + blockBytes) := by
  have hguard : (!s.draining || decide (blockBytes = 0) || decide (blockBytes > s.hotMemBytes)) = false := by
    simp [hdrain, show blockBytes ≠ 0 by omega, show ¬(blockBytes > s.hotMemBytes) by omega]
  constructor
  · intro helig
    simp only [step, hguard, Bool.false_eq_true, ↓reduceIte]
    cases hl : localEligible s blockBytes
    · rcases helig with hl' | hs
      · rw [hl] at hl'; cases hl'
      · simp [hs]
    · simp
  · intro hnl hs
    simp [step, hguard, hnl, hs]

/-- Theorem 4: Reachability and hybrid cut safety — any reachable state with Local
    blocks forbids tunnel consumers, any tunnel stage emits zero Local blocks,
    killing a worker on an all-Remote stage causes zero replays, and killing a
    worker with Local blocks monotonically advances the attempt fence. -/
theorem roster_reachability_and_hybrid_cut (s : ShuffleState) (es : List ShuffleEvent)
    (h : shuffleInv s) :
    let t := run s es
    (t.localBlocks > 0 → t.consumerHasTunnel = false) ∧
    (t.stageHasTunnel = true → t.directTopology = false ∧ t.localBlocks = 0) ∧
    t.replaysRemoteOnly = 0 ∧
    (t.localBlocks = 0 →
      (step t (.workerKill true)).2 = .remoteZeroReplay ∧
        (step t (.workerKill true)).1.replaysLocal = t.replaysLocal) ∧
    (t.localBlocks > 0 →
      (step t (.workerKill true)).2 = .replayedLocal ∧
        (step t (.workerKill true)).1.attempt = t.attempt + 1) := by
  have ht : shuffleInv (run s es) := by
    induction es generalizing s with
    | nil => exact h
    | cons e es ih => exact ih (step s e).1 (shuffle_inv_preserved s e h)
  dsimp only
  rcases ht.2.2.2 with ⟨hloc, _, hstg, hrem⟩
  refine ⟨hloc, hstg, hrem, ?_, ?_⟩
  · intro hzero
    simp [step, hzero]
  · intro hpos
    have hne : (run s es).localBlocks ≠ 0 := by omega
    simp [step, hne]

/-- Theorem 5: Eventual zero-leak garbage collection — after job completion,
    cancellation, or S3 503 cleanup failure, once local and remote backends become
    available, reconciling cleanup drains both live and pending local/remote state
    to exact zero. -/
theorem pending_gc_eventual_zero_leak (s : ShuffleState)
    (localDeleteOk s3DeleteOk : Bool) :
    let finished := (step s (.finishOrCancelJob localDeleteOk s3DeleteOk)).1
    let cleaned := (step finished (.reconcileCleanup true true)).1
    cleaned.localDiskUsed = 0 ∧
      cleaned.s3CommittedBytes = 0 ∧
      cleaned.pendingLocalGc = 0 ∧
      cleaned.pendingS3Gc = 0 ∧
      memUsed cleaned = 0 ∧
      (step finished (.reconcileCleanup true true)).2 = .gcClean := by
  cases localDeleteOk <;> cases s3DeleteOk <;> simp [step, memUsed]

end ShuffleProtocol
