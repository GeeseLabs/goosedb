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
import Std

open Lean
namespace SpillWorkspace

abbrev TicketId := Nat
abbrev Lease := TicketId × Nat

structure SpillConfig where
  totalBytes : Nat
  maxSlots : Nat
  deriving DecidableEq, FromJson, ToJson

structure SpillState where
  cfg : SpillConfig
  dataLimit : Nat
  dataActive : Nat
  writerBytes : Nat
  active : List Lease
  waiters : List Lease
  deriving DecidableEq, FromJson, ToJson

inductive SpillEvent where
  | requestPermit (ticket bytes : Nat)
  | grantHead
  | resizePermit (ticket newBytes : Nat)
  | releasePermit (ticket : Nat)
  | cancelWaiter (ticket : Nat)
  | reserveWriterBuffer (bytes : Nat)
  | releaseWriterBuffer (bytes : Nat)
  | setTotalBytes (newTotal : Nat)
  | dataPoolDelta (delta : Int)
  deriving FromJson, ToJson

inductive SpillAction where
  | granted | enqueued | resized | released | cancelled | tooLarge | stillWaiting
  | writerReserved | writerReleased | dataUpdated | totalUpdated
  deriving DecidableEq, FromJson, ToJson

def activeBytes (s : SpillState) := (s.active.map Prod.snd).sum
def ids (xs : List Lease) := xs.map Prod.fst
def tickets (s : SpillState) := ids s.active ++ ids s.waiters
def ordered (xs : List Lease) := (ids xs).Pairwise (· ≤ ·)
instance (xs : List Lease) : Decidable (ordered xs) := by unfold ordered; infer_instance

def canonical (xs : List Lease) := xs.mergeSort (fun a b => decide (a.1 ≤ b.1))

theorem canonical_order (xs : List Lease) : ordered (canonical xs) := by
  unfold ordered ids
  rw [List.pairwise_map]
  simpa [canonical] using List.pairwise_mergeSort (le := fun a b : Lease => decide (a.1 ≤ b.1))
    (fun a b c h k => decide_eq_true (Nat.le_trans (of_decide_eq_true h) (of_decide_eq_true k)))
    (fun a b => by simp; exact Nat.le_total _ _) xs

theorem sum_perm {xs ys : List Nat} (p : xs.Perm ys) : xs.sum = ys.sum := by
  induction p with
  | nil => rfl
  | cons _ _ ih => simp [ih]
  | swap => simp; omega
  | trans _ _ a b => exact a.trans b

def spill_inv (s : SpillState) :=
  1 ≤ s.cfg.maxSlots ∧ s.writerBytes + activeBytes s ≤ s.cfg.totalBytes ∧
  s.active.length ≤ s.cfg.maxSlots ∧ s.dataActive ≤ s.dataLimit ∧
  (tickets s).Nodup ∧ ordered s.active

instance (s : SpillState) : Decidable (spill_inv s) := by unfold spill_inv; infer_instance

theorem empty_spill_valid (totalBytes maxSlots dataLimit dataActive : Nat)
    (slots : 1 ≤ maxSlots) (data : dataActive ≤ dataLimit) :
    spill_inv ⟨⟨totalBytes,maxSlots⟩,dataLimit,dataActive,0,[],[]⟩ := by
  simp [spill_inv, slots, data, activeBytes, tickets, ids, ordered]

def room (s : SpillState) (b : Nat) :=
  s.active.length < s.cfg.maxSlots ∧ s.writerBytes + activeBytes s + b ≤ s.cfg.totalBytes
instance (s : SpillState) (b : Nat) : Decidable (room s b) := by unfold room; infer_instance

def remove (t : Nat) (xs : List Lease) := xs.filter (·.1 != t)
def resize (t b : Nat) (xs : List Lease) : List Lease :=
  xs.map fun p => (p.1, if p.1 = t then b else p.2)

def step (s : SpillState) : SpillEvent → SpillState × SpillAction
  | .requestPermit t b =>
    if b > s.cfg.totalBytes - s.writerBytes then (s, .tooLarge)
    else if t ∈ tickets s then (s, .stillWaiting)
    else if s.waiters = [] ∧ room s b then
      ({s with active := canonical ((t,b) :: s.active)}, .granted)
    else ({s with waiters := s.waiters ++ [(t,b)]}, .enqueued)
  | .grantHead =>
    match s.waiters with
    | [] => (s, .stillWaiting)
    | (t,b) :: tail =>
      if b > s.cfg.totalBytes - s.writerBytes then ({s with waiters := tail}, .tooLarge)
      else if room s b then ({s with active := canonical ((t,b) :: s.active), waiters := tail}, .granted)
      else (s, .stillWaiting)
  | .resizePermit t b =>
    let next := {s with active := resize t b s.active}
    if t ∉ ids s.active then (s, .stillWaiting)
    else if s.writerBytes + activeBytes next ≤ s.cfg.totalBytes then (next, .resized)
    else (s, .tooLarge)
  | .releasePermit t => ({s with active := remove t s.active}, if t ∈ ids s.active then .released else .stillWaiting)
  | .cancelWaiter t => ({s with waiters := remove t s.waiters}, if t ∈ ids s.waiters then .cancelled else .stillWaiting)
  | .reserveWriterBuffer b =>
    if s.writerBytes + b + activeBytes s ≤ s.cfg.totalBytes
    then ({s with writerBytes := s.writerBytes + b}, .writerReserved)
    else (s, .tooLarge)
  | .releaseWriterBuffer b => ({s with writerBytes := s.writerBytes - b}, .writerReleased)
  | .setTotalBytes n =>
    if s.writerBytes + activeBytes s ≤ n then
      ({s with cfg := {s.cfg with totalBytes := n}}, .totalUpdated)
    else (s, .tooLarge)
  | .dataPoolDelta d =>
    ({s with dataActive := min s.dataLimit (Int.toNat (s.dataActive + d))}, .dataUpdated)

theorem remove_bytes_le (xs : List Lease) (t : Nat) :
    ((remove t xs).map Prod.snd).sum ≤ (xs.map Prod.snd).sum := by
  induction xs with
  | nil => exact Nat.le_refl _
  | cons x xs ih =>
    simp only [remove, List.filter_cons, List.map_cons, List.sum_cons] at *
    split <;> try simp only [List.map_cons, List.sum_cons]
    all_goals omega

theorem grant_valid (s : SpillState) (t b : Nat) (tail : List Lease)
    (h : spill_inv s) (r : room s b) (u : (t :: (ids s.active ++ ids tail)).Nodup) :
    spill_inv {s with active := canonical ((t,b) :: s.active), waiters := tail} := by
  have p : (canonical ((t,b) :: s.active)).Perm ((t,b) :: s.active) := List.mergeSort_perm _ _
  refine ⟨h.1,?_,by dsimp; rw [p.length_eq]; exact r.1,h.2.2.2.1,
    ((p.map Prod.fst).append_right (ids tail)).nodup_iff.mpr u,canonical_order _⟩
  have cap := r.2
  simp only [activeBytes,sum_perm (p.map Prod.snd),List.map_cons,List.sum_cons] at cap ⊢
  omega

theorem spill_inv_preserved (s : SpillState) (e : SpillEvent) (h : spill_inv s) :
    spill_inv (step s e).1 := by
  obtain ⟨slots, cap, len, data, uniq, fit⟩ := h
  have same : spill_inv s := ⟨slots, cap, len, data, uniq, fit⟩
  cases e with
  | requestPermit t b =>
    simp only [step]
    split
    · exact same
    split
    · exact same
    next fresh =>
      split
      · next ready => exact grant_valid s t b _ same ready.2 (List.nodup_cons.mpr ⟨fresh,uniq⟩)
      · refine ⟨slots, cap, len, data, ?_, fit⟩
        have u := List.nodup_cons.mpr (show t ∉ tickets s ∧ (tickets s).Nodup from ⟨fresh,uniq⟩)
        simpa [tickets, ids] using (List.perm_append_comm (l₁ := [t]) (l₂ := tickets s)).nodup_iff.mp u
  | grantHead =>
    simp only [step]
    split
    · exact same
    next t b tail eq =>
      simp only [tickets, ids, eq, List.map_cons] at uniq
      have u := List.perm_middle.nodup_iff.mp uniq
      split
      · exact ⟨slots,cap,len,data,(List.nodup_cons.mp u).2,fit⟩
      split
      · next r => exact grant_valid s t b tail same r u
      · exact same
  | resizePermit t b =>
    simp only [step]
    split
    · exact same
    split
    · next space =>
        refine ⟨slots, space, by simpa [resize], data, ?_, ?_⟩
        · simpa [tickets, ids, resize, Function.comp_def] using uniq
        simpa [ordered, ids, resize, Function.comp_def] using fit
    · exact same
  | releasePermit t =>
    have sub := List.filter_sublist (p := fun p : Lease => p.1 != t) (l := s.active)
    refine ⟨slots, ?_, Nat.le_trans sub.length_le len, data,
      uniq.sublist ((sub.map Prod.fst).append_right _), fit.sublist (sub.map Prod.fst)⟩
    exact Nat.le_trans (Nat.add_le_add_left (remove_bytes_le s.active t) _) cap
  | cancelWaiter t =>
    have sub := List.filter_sublist (p := fun p : Lease => p.1 != t) (l := s.waiters)
    exact ⟨slots, cap, len, data, uniq.sublist ((sub.map Prod.fst).append_left _),
      fit⟩
  | reserveWriterBuffer b =>
    simp only [step]
    split
    · next ok => exact ⟨slots, ok, len, data, uniq, fit⟩
    · exact same
  | releaseWriterBuffer b =>
    exact ⟨slots, Nat.le_trans (Nat.add_le_add_right (Nat.sub_le _ _) _) cap, len, data, uniq, fit⟩
  | setTotalBytes n =>
    simp only [step]
    split
    · next ok => exact ⟨slots,ok,len,data,uniq,fit⟩
    · exact same
  | dataPoolDelta d => exact ⟨slots, cap, len, Nat.min_le_left _ _, uniq, fit⟩

theorem spill_events_preserve_data_pool (s : SpillState) (e : SpillEvent)
    (h : ∀ d, e ≠ .dataPoolDelta d) : (step s e).1.dataActive = s.dataActive := by
  cases e <;> simp only [step] <;> repeat' first | rfl | split | exact (h _ rfl).elim

theorem fifo_no_bypass (s : SpillState) (t b : Nat) (h : s.waiters ≠ []) :
    (step s (.requestPermit t b)).2 ≠ .granted ∧
    (t ∉ tickets s → b ≤ s.cfg.totalBytes - s.writerBytes →
      step s (.requestPermit t b) = ({s with waiters := s.waiters ++ [(t,b)]}, .enqueued)) := by
  simp [step, h]
  split <;> simp_all
  split <;> simp_all

def run (s : SpillState) (es : List SpillEvent) := es.foldl (fun x e => (step x e).1) s

theorem run_inv (s : SpillState) (es : List SpillEvent) (h : spill_inv s) : spill_inv (run s es) := by
  induction es generalizing s with
  | nil => exact h
  | cons e es ih => exact ih _ (spill_inv_preserved s e h)

theorem fifo_head_wait_bounded (s : SpillState) (t : Nat) (h : spill_inv s)
    (a : t ∈ ids s.active) :
    (step s (.releasePermit t)).1.active.length < s.active.length ∧
    s.active.length ≤ s.cfg.maxSlots ∧ (step s (.releasePermit t)).1.waiters = s.waiters := by
  refine ⟨?_, h.2.2.1, rfl⟩
  obtain ⟨p, hp, rfl⟩ := List.mem_map.mp a
  obtain ⟨l,r,eq⟩ := List.mem_iff_append.mp hp
  have hl := List.length_filter_le (fun x : Lease => x.1 != p.1) l
  have hr := List.length_filter_le (fun x : Lease => x.1 != p.1) r
  simp [step, remove, eq]
  omega

def releases (xs : List Lease) := xs.map fun p => SpillEvent.releasePermit p.1

theorem remove_fresh (xs : List Lease) (t : Nat) (h : t ∉ ids xs) : remove t xs = xs := by
  apply List.filter_eq_self.mpr
  intro p hp
  exact bne_iff_ne.mpr fun eq => h (List.mem_map.mpr ⟨p,hp,eq⟩)

theorem drain (s : SpillState) (h : spill_inv s) :
    run s (releases s.active) = {s with active := []} := by
  suffices ∀ xs, s.active = xs → run s (releases xs) = {s with active := []} from this _ rfl
  intro xs
  induction xs generalizing s with
  | nil => intro eq; cases s; simp_all [run, releases]
  | cons p xs ih =>
    intro eq
    have u := (List.nodup_append.mp h.2.2.2.2.1).1
    rw [eq] at u
    have next : (step s (.releasePermit p.1)).1 = {s with active := xs} := by
      have fresh := remove_fresh xs p.1 (List.nodup_cons.mp u).1
      simp [step, remove, eq, show xs.filter (·.1 != p.1) = xs from fresh]
    change run (step s (.releasePermit p.1)).1 (releases xs) = _
    have inv := spill_inv_preserved s (.releasePermit p.1) h
    rw [next] at inv ⊢
    exact ih _ inv rfl

theorem fifo_head_eventually_granted_or_rejected (s : SpillState) (h : spill_inv s)
    (t b : Nat) (tail : List Lease) (q : s.waiters = (t,b) :: tail) :
    (releases s.active).length = s.active.length ∧ s.active.length ≤ s.cfg.maxSlots ∧
    step (run s (releases s.active)) .grantHead =
      if b > s.cfg.totalBytes - s.writerBytes then
        ({s with active := [], waiters := tail}, .tooLarge)
      else ({s with active := [(t,b)], waiters := tail}, .granted) := by
  refine ⟨by simp [releases], h.2.2.1, ?_⟩
  rw [drain s h]
  have cap := h.2.1
  have pos := h.1
  by_cases big : b > s.cfg.totalBytes - s.writerBytes
  · simp [step,q,big]
  · have space : s.writerBytes + b ≤ s.cfg.totalBytes := by omega
    simp [step,q,big,room,activeBytes,space,show 0 < s.cfg.maxSlots from pos]
    simp [canonical]

theorem fifo_head_eventually_granted (s : SpillState) (h : spill_inv s)
    (t b : Nat) (tail : List Lease) (q : s.waiters = (t,b) :: tail)
    (fit : b ≤ s.cfg.totalBytes - s.writerBytes) :
    step (run s (releases s.active)) .grantHead =
      ({s with active := [(t,b)], waiters := tail}, .granted) := by
  rw [(fifo_head_eventually_granted_or_rejected s h t b tail q).2.2,ite_eq_right (Nat.not_lt.mpr fit)]

theorem exhausted_pool_progress (s : SpillState) (h : spill_inv s) (full : s.dataActive = s.dataLimit)
    (t b : Nat) (tail : List Lease) (q : s.waiters = (t,b) :: tail) :
    let result := step (run s (releases s.active)) .grantHead
    (result.2 = .granted ∨ result.2 = .tooLarge) ∧ result.1.dataActive = s.dataLimit := by
  simp only [(fifo_head_eventually_granted_or_rejected s h t b tail q).2.2]
  split <;> simp [full]

theorem fifo_waiter_progress (s : SpillState) (h : spill_inv s)
    (before : List Lease) (p : Lease) (tail : List Lease)
    (q : s.waiters = before ++ p :: tail) :
    ∃ es, es.countP (fun e => match e with | .grantHead => true | _ => false) = before.length ∧
      (run s es).waiters = p :: tail ∧ (step (run s es) .grantHead).1.waiters = tail := by
  induction before generalizing s with
  | nil =>
    refine ⟨releases s.active, ?_, by rw [drain s h]; exact q,
      by rw [(fifo_head_eventually_granted_or_rejected s h p.1 p.2 tail q).2.2]; split <;> rfl⟩
    simp [releases, List.countP_map, Function.comp_def]
  | cons x xs ih =>
    let es := releases s.active ++ [.grantHead]
    have next : (run s es).waiters = xs ++ p :: tail := by
      unfold es run; rw [List.foldl_append]
      change (step (run s (releases s.active)) .grantHead).1.waiters = _
      rw [(fifo_head_eventually_granted_or_rejected s h x.1 x.2 _ q).2.2]
      split <;> rfl
    obtain ⟨rest,n,w,g⟩ := ih _ (run_inv s es h) (by rw [next])
    refine ⟨es ++ rest, ?_, ?_, ?_⟩
    · simp [List.countP_append, es, n, releases, List.countP_map, Function.comp_def]
    · exact (show run s (es ++ rest) = run (run s es) rest by simp [run]) ▸ w
    · simp only [run, List.foldl_append] at g ⊢
      exact g

def cancels (xs : List Lease) := xs.map fun p => SpillEvent.cancelWaiter p.1

theorem cancel_all (s : SpillState) (xs : List Lease) (eq : s.waiters = xs)
    (u : (ids xs).Nodup) : run s (cancels xs) = {s with waiters := []} := by
  induction xs generalizing s with
  | nil => cases s; simp_all [run, cancels]
  | cons p xs ih =>
    obtain ⟨fresh,rest⟩ := List.nodup_cons.mp u
    change run (step s (.cancelWaiter p.1)).1 (cancels xs) = _
    simp only [step, eq]
    have e : remove p.1 (p :: xs) = xs := by
      simpa [remove] using remove_fresh xs p.1 fresh
    rw [e]
    exact ih _ rfl rest

theorem release_all_zero_bytes (s : SpillState) (h : spill_inv s) :
    let endState := run s (releases s.active ++ cancels s.waiters)
    activeBytes endState = 0 ∧ endState.active = [] ∧ endState.waiters = [] := by
  have eq : run s (releases s.active ++ cancels s.waiters) =
      run (run s (releases s.active)) (cancels s.waiters) := by simp [run]
  rw [drain s h, cancel_all {s with active := []} s.waiters rfl (List.nodup_append.mp h.2.2.2.2.1).2.1] at eq
  simp [eq, activeBytes]

end SpillWorkspace
