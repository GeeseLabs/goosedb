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

import LeanMemoryProtocol.SpillWorkspace
import LeanMemoryProtocol.ClusterProtocol
import LeanMemoryProtocol.ShuffleProtocol

open Lean SpillWorkspace ClusterProtocol ShuffleProtocol
namespace TraceVerifier

inductive Replay where
  | spill (state : SpillState)
  | cluster (state : Cluster)
  | shuffle (state : ShuffleState)

def decode (α : Type) [FromJson α] [ToJson α] (j : Json) (key : String) : Except String α := do
  let raw ← j.getObjVal? key
  let value : α ← fromJson? raw
  unless toJson value == raw do throw s!"{key} has unexpected fields or noncanonical values"
  return value

def checkSpill (s : SpillState) : Except String Unit := do
  if spill_inv s then return ()
  if s.cfg.maxSlots = 0 then throw "spill_inv: maxSlots must be positive"
  if s.writerBytes + activeBytes s > s.cfg.totalBytes then
    throw s!"spill_inv: writerBytes + activeBytes = {s.writerBytes + activeBytes s} > totalBytes = {s.cfg.totalBytes}"
  if s.active.length > s.cfg.maxSlots then throw "spill_inv: slot limit exceeded"
  if s.dataActive > s.dataLimit then throw "spill_inv: data pool limit exceeded"
  if ¬(tickets s).Nodup then throw "spill_inv: duplicate ticket"
  throw "spill_inv: active tickets out of order"

def checkCluster (s : Cluster) : Except String Unit := do
  for w in s.pressure do
    if w ≥ s.limits.length then throw s!"pressure flag on unknown worker {w}"
  for d in s.ops do
    if d.worker ≥ s.limits.length then throw s!"unknown worker {d.worker}"
    if ¬live d ∧ held d ≠ 0 then throw "cleanDone: completed driver still owns bytes"
    if queryFloor s d.key.querySeq d.worker > dataLimit s d.worker then
      throw s!"queryFloor: query {d.key.querySeq} exceeds worker {d.worker} limit"
    for id in d.downstream do
      let targets := s.ops.filter (fun x => x.key.querySeq == d.key.querySeq && x.stageId == id)
      if targets.isEmpty || targets.any (·.key.stageDepth ≤ d.key.stageDepth) then
        throw s!"invalid DAG edge from stage {d.stageId} to {id}"
  for w in [:s.limits.length] do
    if allocated s w > dataLimit s w then
      throw s!"cluster_safety: worker {w} holds {allocated s w} > limit {dataLimit s w}"

def checkShuffle (s : ShuffleState) : Except String Unit := do
  if shuffleInv s then return ()
  if ¬cfgValid s.cfg then
    throw "shuffle_inv: invalid watermark or slot configuration"
  if memUsed s > s.cfg.memLimit then
    throw s!"bounded_pools_never_overflow: memUsed = {memUsed s} > memLimit = {s.cfg.memLimit}"
  if diskFootprint s > s.cfg.diskCap then
    throw s!"bounded_pools_never_overflow: diskFootprint = {diskFootprint s} > diskCap = {s.cfg.diskCap}"
  if s.qLocal > s.cfg.localSlots then
    throw s!"bounded_pools_never_overflow: qLocal = {s.qLocal} > localSlots = {s.cfg.localSlots}"
  if s.qS3 > s.cfg.s3Slots then
    throw s!"bounded_pools_never_overflow: qS3 = {s.qS3} > s3Slots = {s.cfg.s3Slots}"
  if ¬gateInv s then
    throw "dual_watermark_no_oscillation: drain gate invariant violated"
  if s.localBlocks > 0 ∧ s.consumerHasTunnel then
    throw "roster_reachability_and_hybrid_cut: tunnel consumer admitted for local blocks"
  if s.stageHasTunnel ∧ (s.directTopology ∨ s.localBlocks > 0) then
    throw "roster_reachability_and_hybrid_cut: tunnel stage emitted local blocks"
  throw "roster_reachability_and_hybrid_cut: roster invariant violated"

def start (j : Json) : Except String Replay := do
  match ← j.getObjValAs? String "protocol" with
  | "spill" =>
    let s ← decode SpillState j "initial"
    checkSpill s
    return .spill s
  | "cluster" =>
    let s ← decode Cluster j "initial"
    checkCluster s
    return .cluster s
  | "shuffle" =>
    let s ← decode ShuffleState j "initial"
    checkShuffle s
    return .shuffle s
  | _ => throw "expected spill, cluster or shuffle protocol"

def refinement_ok (s : SpillState) (e : SpillEvent) (post : SpillState) (a : SpillAction) :=
  SpillWorkspace.step s e = (post, a)

instance (s : SpillState) (e : SpillEvent) (post : SpillState) (a : SpillAction) :
    Decidable (refinement_ok s e post a) := by unfold refinement_ok; infer_instance

theorem refined_spill_inv {s post : SpillState} {e : SpillEvent} {a : SpillAction}
    (h : spill_inv s) (ok : refinement_ok s e post a) : spill_inv post := by
  have inv := spill_inv_preserved s e h
  rw [show SpillWorkspace.step s e = _ from ok] at inv
  exact inv

def refinement_shuffle_ok (s : ShuffleState) (e : ShuffleEvent)
    (post : ShuffleState) (a : ShuffleAction) :=
  ShuffleProtocol.step s e = (post, a)

instance (s : ShuffleState) (e : ShuffleEvent) (post : ShuffleState) (a : ShuffleAction) :
    Decidable (refinement_shuffle_ok s e post a) := by
  unfold refinement_shuffle_ok; infer_instance

theorem refined_shuffle_inv {s post : ShuffleState} {e : ShuffleEvent} {a : ShuffleAction}
    (h : shuffleInv s) (ok : refinement_shuffle_ok s e post a) : shuffleInv post := by
  have inv := shuffle_inv_preserved s e h
  rw [show ShuffleProtocol.step s e = _ from ok] at inv
  exact inv

def replay (state : Replay) (j : Json) : Except String Replay := do
  match state with
  | .spill s =>
    let e ← decode SpillEvent j "event"
    let a ← decode SpillAction j "action"
    let post ← decode SpillState j "post"
    checkSpill post
    match e with
    | .dataPoolDelta _ => pure ()
    | _ => if post.dataActive ≠ s.dataActive then throw "spill_events_preserve_data_pool: dataActive changed"
    if ¬refinement_ok s e post a then
      let expected := SpillWorkspace.step s e
      match e, s.waiters with
      | .requestPermit t _, (head,_) :: _ =>
        if a = .granted ∨ t ∈ ids post.active then
          throw s!"fifo_no_bypass: ticket {t} bypassed head {head}"
      | .grantHead, (head,_) :: _ =>
        if a = .granted ∧ head ∉ ids post.active then
          throw s!"fifo_no_bypass: expected head {head}"
      | _, _ => pure ()
      throw s!"refinement_ok: expected {(toJson expected.2).compress} {(toJson expected.1).compress}"
    return .spill post
  | .cluster s =>
    let e ← decode ClusterEvent j "event"
    let post ← decode Cluster j "post"
    checkCluster post
    let some expected := ClusterProtocol.step s e
      | throw s!"disabled cluster event {(toJson e).compress}"
    if expected ≠ post then throw s!"refinement_ok: expected {(toJson expected).compress}"
    return .cluster post
  | .shuffle s =>
    let e ← decode ShuffleEvent j "event"
    let a ← decode ShuffleAction j "action"
    let post ← decode ShuffleState j "post"
    checkShuffle post
    if ¬refinement_shuffle_ok s e post a then
      let expected := ShuffleProtocol.step s e
      if a = .gateClosed ∧ memUsed post > s.cfg.lowWatermark then
        throw s!"dual_watermark_no_oscillation: gate closed at memUsed = {memUsed post} > lowWatermark = {s.cfg.lowWatermark}"
      if a = .backpressure then
        match e with
        | .dispatchDrain blockBytes =>
          if s.draining ∧ 0 < blockBytes ∧ blockBytes ≤ s.hotMemBytes ∧
              (localEligible s blockBytes ∨ s3Eligible s) then
            throw "work_conserving_s3_overflow: stalled while a legal local or S3 slot was open"
        | _ => pure ()
      throw s!"refinement_shuffle_ok: expected {(toJson expected.2).compress} {(toJson expected.1).compress}"
    return .shuffle post

def finish : Replay → Except String Unit
  | .spill s => do
    unless s.active.isEmpty && s.waiters.isEmpty && s.writerBytes == 0 && s.dataActive == 0 do
      throw "zero_leak: outstanding permit, waiter, writer buffer or data charge"
  | .cluster s => do
    unless s.ops.all (fun d => d.stageState == .done && held d == 0) do
      throw "zero_leak: unfinished driver or outstanding bytes"
  | .shuffle s => do
    unless memUsed s == 0 && s.qLocal == 0 && s.qS3 == 0 &&
        s.localDiskUsed == 0 && s.s3CommittedBytes == 0 &&
        s.pendingLocalGc == 0 && s.pendingS3Gc == 0 do
      throw "pending_gc_eventual_zero_leak: outstanding shuffle memory, slots, disk, S3 or pending GC"

def verify (stream : IO.FS.Stream) : IO UInt32 := do
  let mut state := none
  let mut index := 0
  repeat
    let line ← stream.getLine
    if line.isEmpty then break
    if line.trimAscii.isEmpty then continue
    let result := Json.parse line >>= fun j =>
      match state with
      | none => start j
      | some prior => replay prior j
    match result with
    | .error err =>
      IO.eprintln s!"step {index}: {err}"
      return 1
    | .ok next => state := some next
    index := index + 1
  let some last := state | IO.eprintln "step 0: missing initial state"; return 1
  match finish last with
  | .error err =>
    IO.eprintln s!"step {index - 1} (end): {err}"
    return 1
  | .ok () =>
    IO.println s!"OK: {index - 1} steps, zero leak"
    return 0

end TraceVerifier
