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
namespace ClusterProtocol

abbrev WorkerId := Nat

structure PriorityKey where
  querySeq : Nat
  stageDepth : Nat
  deriving DecidableEq, FromJson, ToJson

instance : LT PriorityKey where
  lt a b := a.querySeq < b.querySeq ∨
    (a.querySeq = b.querySeq ∧ a.stageDepth > b.stageDepth)

instance (a b : PriorityKey) : Decidable (a < b) := by
  change Decidable (a.querySeq < b.querySeq ∨ _ ∧ a.stageDepth > b.stageDepth)
  infer_instance

theorem priority_lt (a b : PriorityKey) :
    a < b ↔ a.querySeq < b.querySeq ∨
      (a.querySeq = b.querySeq ∧ a.stageDepth > b.stageDepth) := Iff.rfl

theorem priority_total (a b : PriorityKey) : a < b ∨ a = b ∨ b < a := by
  cases a; cases b; simp [priority_lt]; omega

theorem priority_trans {a b c : PriorityKey} (h : a < b) (g : b < c) : a < c := by
  simp [priority_lt] at *
  omega

inductive StageState where
  | waiting | admitted | done
  deriving DecidableEq, FromJson, ToJson

structure Driver where
  worker : WorkerId
  key : PriorityKey
  stageId : Nat
  downstream : List Nat
  usedBytes : Nat
  localCredit : Nat
  earmarked : Nat
  minWorkingSet : Nat
  stageState : StageState
  workLeft : Nat
  deriving DecidableEq, FromJson, ToJson

structure Cluster where
  limits : List Nat
  pressure : List WorkerId
  ops : List Driver
  deriving DecidableEq, FromJson, ToJson

def dataLimit (s : Cluster) (w : WorkerId) := s.limits[w]?.getD 0
def pressureFlag (s : Cluster) (w : WorkerId) := s.pressure.contains w
def charged (d : Driver) := d.usedBytes + d.localCredit
def held (d : Driver) := charged d + d.earmarked
def onNode (w : WorkerId) (f : Driver → Nat) (d : Driver) := if d.worker = w then f d else 0
def total (ds : List Driver) (f : Driver → Nat) := (ds.map f).sum
def allocated (s : Cluster) (w : WorkerId) := total s.ops (onNode w held)
def free (s : Cluster) (w : WorkerId) := dataLimit s w - allocated s w
def cluster_safety (s : Cluster) := ∀ w, allocated s w ≤ dataLimit s w

def live (d : Driver) := d.stageState ≠ .done
instance (d : Driver) : Decidable (live d) := by unfold live; infer_instance

def Top (ds : List Driver) (p : PriorityKey) :=
  ∀ d ∈ ds, live d → ¬ d.key < p
instance (ds : List Driver) (p : PriorityKey) : Decidable (Top ds p) := by
  unfold Top; infer_instance

def Winner (ds : List Driver) (p : PriorityKey) :=
  (∃ d ∈ ds, live d ∧ d.key = p) ∧ Top ds p

-- Each participant can scan its own enumeration of the coordinator snapshot.
def elect : List Driver → Option PriorityKey
  | [] => none
  | d :: ds =>
    let rest := elect ds
    if live d then
      match rest with
      | none => some d.key
      | some p => if d.key < p then some d.key else some p
    else rest

theorem election_correct (ds : List Driver) :
    match elect ds with
    | none => ∀ d ∈ ds, ¬live d
    | some p => Winner ds p := by
  induction ds with
  | nil => simp [elect]
  | cons d ds ih =>
    have irr : ¬ d.key < d.key := by simp [priority_lt]
    simp only [elect]
    cases e : elect ds with
    | none =>
      rw [e] at ih
      by_cases h : live d <;> simp only [h, ↓reduceIte]
      · exact ⟨⟨d, by simp, h, rfl⟩, by
            intro x hx hx'
            rcases List.mem_cons.mp hx with rfl | hx
            · exact irr
            · exact (ih x hx hx').elim⟩
      · simp_all
    | some p =>
      rw [e] at ih
      obtain ⟨⟨x,hx,lx,kx⟩,top⟩ := ih
      by_cases better : live d ∧ d.key < p
      · simp only [ite_eq_left better.1, ite_eq_left better.2]
        refine ⟨⟨d, by simp, better.1, rfl⟩, ?_⟩
        intro y hy ly lt
        rcases List.mem_cons.mp hy with rfl | hy
        · exact irr lt
        · exact top y hy ly (priority_trans lt better.2)
      · have win : Winner (d :: ds) p := by
          refine ⟨⟨x, List.mem_cons_of_mem _ hx, lx, kx⟩, ?_⟩
          intro y hy ly lt
          rcases List.mem_cons.mp hy with rfl | hy
          · exact better ⟨ly, lt⟩
          · exact top y hy ly lt
        by_cases h : live d
        · simp [h, show ¬ d.key < p from fun lt => better ⟨h,lt⟩, win]
        · simp [h,win]

theorem winner_unique {ds : List Driver} {p q : PriorityKey}
    (hp : Winner ds p) (hq : Winner ds q) : p = q := by
  obtain ⟨⟨x,hx,lx,rfl⟩,tx⟩ := hp
  obtain ⟨⟨y,hy,ly,rfl⟩,ty⟩ := hq
  exact (priority_total x.key y.key).resolve_left (ty x hx lx) |>.resolve_right (tx y hy ly)

theorem unique_global_promoted_query (s : Cluster) (h : ∃ d ∈ s.ops, live d) :
    ∃ p, Winner s.ops p ∧ (∀ q, Winner s.ops q → q = p) ∧
      (∀ (_w : WorkerId) (view : List Driver), view.Perm s.ops → elect view = some p) ∧
      ∀ d ∈ s.ops, live d → p.querySeq ≤ d.key.querySeq ∧
        (p.querySeq = d.key.querySeq → d.key.stageDepth ≤ p.stageDepth) := by
  obtain ⟨x,hx,lx⟩ := h
  have win := election_correct s.ops
  cases e : elect s.ops <;> rw [e] at win
  · exact (win x hx lx).elim
  next p =>
    refine ⟨p, win, fun _ hq => winner_unique hq win, ?_, ?_⟩
    · intro w view perm
      have result := election_correct view
      cases ev : elect view <;> rw [ev] at result
      · exact (result x (perm.mem_iff.mpr hx) lx).elim
      · have wv : Winner view p := by simpa only [Winner, Top, perm.mem_iff] using win
        exact congrArg some (winner_unique result wv)
    · intro d hd ld
      have ord := win.2 d hd ld
      simp [priority_lt] at ord
      omega

-- Depth barriers span every shard of the query, including remote workers.
def ready (ds : List Driver) (d : Driver) :=
  ∀ x ∈ ds, x.key.querySeq = d.key.querySeq →
    x.key.stageDepth > d.key.stageDepth → x.stageState = .admitted ∨ x.stageState = .done
instance (ds : List Driver) (d : Driver) : Decidable (ready ds d) := by
  unfold ready; infer_instance

theorem downstream_first {ds : List Driver} {d : Driver} (h : Top ds d.key) : ready ds d := by
  intro x hx eq depth
  exact Or.inr (Decidable.byContradiction fun a => h x hx a (Or.inr ⟨eq,depth⟩))

def upstreamDone (ds : List Driver) (d : Driver) :=
  ∀ x ∈ ds, x.key.querySeq = d.key.querySeq →
    x.key.stageDepth < d.key.stageDepth → x.stageState = .done
instance (ds : List Driver) (d : Driver) : Decidable (upstreamDone ds d) := by
  unfold upstreamDone; infer_instance

def oldest (ds : List Driver) (q : Nat) :=
  ∀ x ∈ ds, live x → q ≤ x.key.querySeq
instance (ds : List Driver) (q : Nat) : Decidable (oldest ds q) := by
  unfold oldest; infer_instance

inductive Action where
  | localReserve (n : Nat)
  | localRelease (n : Nat)
  | batchRefill (quantum : Nat)
  | flushLocalCredit
  | setPressure (flag : Bool)
  | admitOrEarmark
  | evictLowerPriority (victim : Nat)
  | shrinkSurplus (victim : Nat)
  | advanceWork
  | finishStage
  deriving FromJson, ToJson

structure ClusterEvent where
  worker : WorkerId
  op : Nat
  action : Action
  deriving FromJson, ToJson

def put (s : Cluster) (i : Nat) (d : Driver) := {s with ops := s.ops.set i d}
def clear (d : Driver) (phase : StageState) :=
  {d with usedBytes := 0, localCredit := 0, earmarked := 0, stageState := phase}
def credit (d : Driver) (n : Nat) := {d with earmarked := d.earmarked + n}
def needsMemory (d : Driver) := d.stageState ≠ .admitted ∨ held d < d.minWorkingSet
instance (d : Driver) : Decidable (needsMemory d) := by unfold needsMemory; infer_instance

def workerLocalTopWaiter (ds : List Driver) (d : Driver) :=
  ∀ x ∈ ds, x.worker = d.worker → live x → needsMemory x → ¬ x.key < d.key
instance (ds : List Driver) (d : Driver) : Decidable (workerLocalTopWaiter ds d) := by
  unfold workerLocalTopWaiter; infer_instance

-- Preserve the phase of same-query donors and retain their entire floor.
def keepBytes (v : Driver) (peer : Bool) := if peer then v.minWorkingSet else 0

def donor (v : Driver) (peer : Bool) : Driver :=
  let n := keepBytes v peer
  let used := if v.stageState = .admitted then n else 0
  { v with
    usedBytes := used, localCredit := 0, earmarked := n - used,
    stageState := if peer then v.stageState else .waiting}

def grant (d v : Driver) (peer : Bool) :=
  min (held v - keepBytes v peer) (d.minWorkingSet - held d)

def transfer (s : Cluster) (i j : Nat) (d v : Driver) (peer : Bool) :=
  put (put s j (donor v peer)) i (credit d (grant d v peer))

def evict (s : Cluster) (i j : Nat) (d : Driver) (peer : Bool) : Option Cluster := do
  let v ← s.ops[j]?
  guard (i ≠ j ∧ v.worker = d.worker ∧ live v ∧ keepBytes v peer < held v ∧
    oldest s.ops d.key.querySeq ∧ workerLocalTopWaiter s.ops d ∧ held d < d.minWorkingSet ∧
    (if peer then v.key.querySeq = d.key.querySeq else d.key.querySeq < v.key.querySeq))
  return transfer s i j d v peer

def fund (s : Cluster) (d : Driver) :=
  let n := min (free s d.worker) (d.minWorkingSet - held d)
  let funded := credit d n
  if d.minWorkingSet ≤ held funded then
    {funded with stageState := .admitted, usedBytes := d.usedBytes + funded.earmarked, earmarked := 0}
  else funded

-- Observing pressure forces a cache flush before the next batch.
def boundary (s : Cluster) (d : Driver) :=
  pressureFlag s d.worker = true → d.localCredit = 0
instance (s : Cluster) (d : Driver) : Decidable (boundary s d) := by
  unfold boundary; infer_instance

-- Free bytes are protected while a waiter exists. Only a highest priority
-- claimant can reserve them. The cache fast path never reads the pool.
def step (s : Cluster) (e : ClusterEvent) : Option Cluster := do
  let d ← s.ops[e.op]?
  guard (d.worker = e.worker ∧ live d)
  let write := fun x => some (put s e.op x)
  match e.action with
  | .localReserve n =>
    guard (d.stageState = .admitted ∧ n ≤ d.localCredit)
    write {d with usedBytes := d.usedBytes + n, localCredit := d.localCredit - n}
  | .localRelease n =>
    guard (n ≤ d.usedBytes)
    write {d with usedBytes := d.usedBytes - n, localCredit := d.localCredit + n}
  | .batchRefill n =>
    guard (d.stageState = .admitted ∧ ¬ pressureFlag s e.worker ∧ n ≤ free s e.worker ∧
      workerLocalTopWaiter s.ops d)
    write {d with localCredit := d.localCredit + n}
  | .flushLocalCredit => write {d with localCredit := 0}
  | .setPressure flag =>
    let others := s.pressure.filter (· != e.worker)
    return {s with pressure := if flag then e.worker :: others else others}
  | .admitOrEarmark =>
    guard (workerLocalTopWaiter s.ops d ∧ needsMemory d)
    write (fund s d)
  | .evictLowerPriority j => evict s e.op j d false
  | .shrinkSurplus j => evict s e.op j d true
  | .advanceWork =>
    guard (d.stageState = .admitted ∧ d.minWorkingSet ≤ held d ∧ ready s.ops d ∧ boundary s d ∧ d.workLeft > 0)
    write {d with workLeft := d.workLeft - 1}
  | .finishStage =>
    guard (d.stageState = .admitted ∧ d.workLeft = 0 ∧ ready s.ops d ∧ upstreamDone s.ops d)
    write (clear d .done)

theorem total_set {ds : List Driver} {i : Nat} {d : Driver} (atI : ds[i]? = some d)
    (x : Driver) (f : Driver → Nat) :
    total (ds.set i x) f + f d = total ds f + f x := by
  induction ds generalizing i with
  | nil => simp at atI
  | cons a ds ih =>
    cases i with
    | zero => simp at atI; subst a; simp [total]; omega
    | succ i =>
      have eq := ih (i := i) atI
      simp [total] at eq ⊢
      omega

theorem put_safety {s : Cluster} {i : Nat} {d x : Driver} (safe : cluster_safety s)
    (atI : s.ops[i]? = some d) (node : x.worker = d.worker)
    (space : held x ≤ held d + free s d.worker) : cluster_safety (put s i x) := by
  intro w
  have cap := safe w
  have eq := total_set atI x (onNode w held)
  change allocated (put s i x) w + onNode w held d = allocated s w + onNode w held x at eq
  change allocated (put s i x) w ≤ dataLimit s w
  by_cases hw : d.worker = w
  · subst w
    simp [onNode, node] at eq
    unfold free at space
    omega
  · simp [onNode, node, hw] at eq
    omega

theorem donor_held (v : Driver) (b : Bool) : held (donor v b) = keepBytes v b := by
  simp only [held,charged,donor]
  split <;> simp

theorem donor_live {v : Driver} (lv : live v) (b : Bool) : live (donor v b) := by
  cases b <;> simp_all [live, donor]

theorem transfer_total (b : Bool) {s : Cluster} {i j : Nat} {d v : Driver}
    (hi : s.ops[i]? = some d) (hj : s.ops[j]? = some v) (ne : i ≠ j) (f : Driver → Nat) :
    total (transfer s i j d v b).ops f + f v + f d =
      total s.ops f + f (donor v b) + f (credit d (grant d v b)) := by
  have a := total_set hj (donor v b) f
  have eq := total_set (show (s.ops.set j (donor v b))[i]? = some d by
    rw [List.getElem?_set_ne ne.symm, hi]) (credit d (grant d v b)) f
  unfold transfer put
  dsimp
  omega

theorem transfer_safety (b : Bool) {s : Cluster} {i j : Nat} {d v : Driver} (safe : cluster_safety s)
    (hi : s.ops[i]? = some d) (hj : s.ops[j]? = some v) (ne : i ≠ j)
    (same : v.worker = d.worker) (enough : keepBytes v b < held v) :
    cluster_safety (transfer s i j d v b) := by
  intro w
  have eq := transfer_total b hi hj ne (onNode w held)
  have cap := safe w
  change allocated (transfer s i j d v b) w + _ + _ = allocated s w + _ + _ at eq
  change allocated (transfer s i j d v b) w ≤ dataLimit s w
  have hw : (donor v b).worker = d.worker := same
  have hc : (credit d (grant d v b)).worker = d.worker := rfl
  have hg : held (credit d (grant d v b)) = held d + grant d v b := by
    simp [held, charged, credit, Nat.add_assoc]
  have le : grant d v b ≤ held v - keepBytes v b := Nat.min_le_left _ _
  by_cases loc : d.worker = w <;>
    simp only [onNode, hw, hc, same, loc, ↓reduceIte, hg, donor_held] at eq <;> omega

theorem fund_spec (s : Cluster) (d : Driver) :
    (fund s d).worker = d.worker ∧ (fund s d).key = d.key ∧
    (fund s d).workLeft = d.workLeft ∧ (fund s d).minWorkingSet = d.minWorkingSet ∧
    held (fund s d) = held d + min (free s d.worker) (d.minWorkingSet - held d) ∧
    (d.minWorkingSet ≤ held d + free s d.worker → (fund s d).stageState = .admitted) := by
  simp only [fund]
  split <;> simp [held, charged, credit] at * <;> omega

theorem bind_value {α β : Type} (x : α) (f : α → Option β) : (some x >>= f) = f x := rfl

theorem guard_some {α : Type} {p : Prop} [Decidable p] {f : Unit → Option α} {x : α} :
    (guard p >>= f) = some x ↔ p ∧ f () = some x := by
  by_cases hp : p <;> simp [guard, hp, failure]

theorem evict_safety {s t : Cluster} {i : Nat} {d : Driver} (j : Nat) (b : Bool)
    (safe : cluster_safety s) (hi : s.ops[i]? = some d)
    (ok : evict s i j d b = some t) : cluster_safety t := by
  cases hj : s.ops[j]? with
  | none => simp [evict,hj] at ok
  | some v =>
    simp only [evict, hj, bind_value, guard_some, pure, Option.some.injEq] at ok
    obtain ⟨⟨ne,node,_,enough,_⟩,rfl⟩ := ok
    exact transfer_safety b safe hi hj ne node enough

theorem cluster_safety_preserved {s t : Cluster} (e : ClusterEvent)
    (safe : cluster_safety s) (ok : step s e = some t) : cluster_safety t := by
  rcases e with ⟨w,i,a⟩
  cases hi : s.ops[i]? with
  | none => simp [step,hi] at ok
  | some d =>
    cases a <;> simp only [step, hi, bind_value, guard_some, pure, Option.some.injEq] at ok
    case evictLowerPriority j => exact evict_safety j false safe hi ok.2
    case shrinkSurplus j => exact evict_safety j true safe hi ok.2
    case setPressure => rw [← ok.2]; exact safe
    case flushLocalCredit =>
      rw [← ok.2]
      refine put_safety safe hi ?_ ?_
      · rfl
      simp [held, charged]; omega
    case admitOrEarmark =>
      rw [← ok.2.2]
      obtain ⟨node,_,_,_,eq,_⟩ := fund_spec s d
      apply put_safety safe hi node
      omega
    all_goals
      obtain ⟨⟨rfl,_⟩,conditions,rfl⟩ := ok
      refine put_safety safe hi ?_ ?_
      · rfl
      simp [held, charged, clear] at *
      <;> omega

def run (s : Cluster) (es : List ClusterEvent) := es.foldlM step s

theorem run_safety {s t : Cluster} {es : List ClusterEvent} (safe : cluster_safety s)
    (h : run s es = some t) : cluster_safety t := by
  induction es generalizing s with
  | nil => simp [run] at h; exact h ▸ safe
  | cons e es ih =>
    cases he : step s e with
    | none => simp [run, he] at h
    | some x =>
      simp [run, he] at h
      exact ih (cluster_safety_preserved e safe he) h

theorem local_credit_preserves_central_accounting {s t : Cluster} {w i n : Nat} {a : Action}
    (hot : a = .localReserve n ∨ a = .localRelease n) (safe : cluster_safety s)
    (ok : step s ⟨w,i,a⟩ = some t) :
    cluster_safety t ∧ t.limits = s.limits ∧ t.pressure = s.pressure ∧
    (∀ u, free t u = free s u) ∧ (∀ j, j ≠ i → t.ops[j]? = s.ops[j]?) ∧
    ∃ d x, s.ops[i]? = some d ∧ t.ops[i]? = some x ∧ d.worker = w ∧
      x.worker = w ∧ charged x = charged d ∧ x.earmarked = d.earmarked := by
  refine ⟨cluster_safety_preserved _ safe ok, ?_⟩
  cases hi : s.ops[i]? with
  | none => simp [step, hi] at ok
  | some d =>
    have changeOnly : ∃ x, t = put s i x ∧ d.worker = w ∧ x.worker = w ∧
        charged x = charged d ∧ x.earmarked = d.earmarked := by
      rcases hot with rfl | rfl <;>
        simp only [step, hi, bind_value, guard_some, Option.some.injEq] at ok <;>
        obtain ⟨⟨rfl,_⟩,cond,rfl⟩ := ok <;>
        exact ⟨_,rfl,rfl,rfl,by simp [charged]; omega,rfl⟩
    obtain ⟨x,rfl,hw,hx,hc,he⟩ := changeOnly
    refine ⟨rfl,rfl,?_,fun j ne => List.getElem?_set_ne ne.symm,
      d,x,rfl,List.getElem?_set_self (List.getElem?_eq_some_iff.mp hi).choose,hw,hx,hc,he⟩
    intro u
    have eq := total_set hi x (onNode u held)
    simp only [onNode, hw, hx, held, hc, he, Nat.add_right_cancel_iff] at eq
    unfold free allocated
    exact congrArg (dataLimit s u - ·) eq

-- Physical consistency requires completed drivers to own no bytes.
def cleanDone (s : Cluster) := ∀ d ∈ s.ops, ¬ live d → held d = 0
def queryFloor (s : Cluster) (q w : Nat) :=
  total s.ops (fun d => if d.key.querySeq = q ∧ d.worker = w then d.minWorkingSet else 0)
def feasible (s : Cluster) := ∀ q w, queryFloor s q w ≤ dataLimit s w

theorem all_set {ds : List Driver} {P : Driver → Prop} (h : ∀ d ∈ ds, P d)
    (i : Nat) {x : Driver} (hx : P x) : ∀ d ∈ ds.set i x, P d := by
  intro d hd
  rcases List.mem_or_eq_of_mem_set hd with m | rfl
  · exact h d m
  · exact hx

theorem positive_entry {f : Driver → Nat} {ds : List Driver} (pos : 0 < total ds f) :
    ∃ i : Nat, ∃ d, ds[i]? = some d ∧ 0 < f d := by
  induction ds with
  | nil => simp [total] at pos
  | cons d ds ih =>
    change 0 < f d + total ds f at pos
    by_cases h : 0 < f d
    · exact ⟨0,d,rfl,h⟩
    · obtain ⟨i,x,hi,hx⟩ := ih (by omega)
      exact ⟨i+1,x,hi,hx⟩

def cached (s : Cluster) (w : WorkerId) := total s.ops (onNode w Driver.localCredit)

theorem pressure_flush_recovers_all_unused_credit (s : Cluster) (w : WorkerId)
    (safe : cluster_safety s) (clean : cleanDone s) :
    ∃ es t, run s es = some t ∧
      (∀ e ∈ es, e.worker = w ∧ e.action = .flushLocalCredit) ∧
      cached t w = 0 ∧ free t w = free s w + cached s w := by
  by_cases empty : cached s w = 0
  · exact ⟨[], s, rfl, by simp, empty, by simp [empty]⟩
  obtain ⟨i,d,hi,h⟩ := positive_entry (f := onNode w Driver.localCredit)
    (ds := s.ops) (by unfold cached at empty; omega)
  have hw : d.worker = w := Decidable.byContradiction fun ne => by simp [onNode,ne] at h
  subst w
  have pos : 0 < d.localCredit := by simpa [onNode] using h
  have ld : live d := by
    apply Decidable.byContradiction
    intro dead
    have zero := clean d (List.mem_of_getElem? hi) dead
    simp [held,charged] at zero
    omega
  let e : ClusterEvent := ⟨d.worker,i,.flushLocalCredit⟩
  let x := {d with localCredit := 0}
  let u := put s i x
  have ok : step s e = some u := by simp [e,step,hi,guard,ld,u,x]
  have decrease : cached u d.worker + d.localCredit = cached s d.worker := by
    have eq := total_set hi x (onNode d.worker Driver.localCredit)
    simpa [onNode,x,cached,u,put] using eq
  have space : free u d.worker = free s d.worker + d.localCredit := by
    have eq := total_set hi x (onNode d.worker held)
    change allocated u d.worker + onNode d.worker held d =
      allocated s d.worker + onNode d.worker held x at eq
    simp [onNode,x,held,charged] at eq
    have cap := safe d.worker
    change dataLimit s d.worker - allocated u d.worker = _ - _ + _
    omega
  have smaller : cached u d.worker < cached s d.worker := by omega
  have cu : cleanDone u := all_set clean i (x := x) (fun dead => (dead ld).elim)
  obtain ⟨es,t,runOk,only,zero,gain⟩ :=
    pressure_flush_recovers_all_unused_credit u d.worker (cluster_safety_preserved _ safe ok) cu
  refine ⟨e :: es,t,?_,?_,zero,by omega⟩
  · simpa [run,ok] using runOk
  · intro y hy
    rcases List.mem_cons.mp hy with rfl | m
    · exact ⟨rfl,rfl⟩
    · exact only _ m
termination_by cached s w

def unfinished (d : Driver) := if live d then 1 else 0
def rank (s : Cluster) := (total s.ops unfinished, total s.ops Driver.workLeft)
abbrev Lower := Prod.Lex (α := Nat) (β := Nat) (· < ·) (· < ·)

def Good (s : Cluster) := cluster_safety s ∧ cleanDone s ∧ feasible s

-- Stage placement, query identity and the DAG are immutable across replay.
def placement (d : Driver) := (d.worker,d.key,d.stageId,d.downstream,d.minWorkingSet)
def Frame (s t : Cluster) := t.limits = s.limits ∧
  t.ops.map placement = s.ops.map placement ∧ cleanDone t ∧ feasible t

theorem frame_put {s : Cluster} {i : Nat} {d x : Driver}
    (clean : cleanDone s) (fit : feasible s) (hi : s.ops[i]? = some d) (_ld : live d)
    (same : placement x = placement d) (zero : ¬live x → held x = 0) : Frame s (put s i x) := by
  refine ⟨rfl,?_,all_set clean i zero,?_⟩
  · simp only [put,List.map_set,same]
    obtain ⟨bound,eq⟩ := List.getElem?_eq_some_iff.mp
      (show (s.ops.map placement)[i]? = some (placement d) by simp [hi])
    rw [← eq,List.set_getElem_self]
  · intro q w
    have eq := total_set hi x (fun a =>
      if a.key.querySeq = q ∧ a.worker = w then a.minWorkingSet else 0)
    simp [placement] at same
    simp only [same.1,same.2.1,same.2.2.2.2,Nat.add_right_cancel_iff] at eq
    unfold queryFloor put
    dsimp
    rw [eq]
    exact fit q w

theorem evict_frame {s t : Cluster} {i : Nat} {d : Driver} (j : Nat) (b : Bool)
    (g : Good s) (hi : s.ops[i]? = some d) (ld : live d)
    (ok : evict s i j d b = some t) : Frame s t := by
  cases hj : s.ops[j]? with
  | none => simp [evict,hj] at ok
  | some v =>
    simp only [evict,hj,bind_value,guard_some,pure,Option.some.injEq] at ok
    obtain ⟨⟨ne,_,lv,_⟩,rfl⟩ := ok
    let u := put s j (donor v b)
    have first : Frame s u :=
      frame_put (x := donor v b) g.2.1 g.2.2 hj lv rfl (fun h => (h (donor_live lv b)).elim)
    have hu : u.ops[i]? = some d := by simp [u,put,List.getElem?_set_ne ne.symm,hi]
    have last := frame_put (x := credit d (grant d v b)) first.2.2.1 first.2.2.2 hu ld rfl
      (fun dead => (dead ld).elim)
    exact ⟨rfl,last.2.1.trans first.2.1,last.2.2⟩

theorem step_frame {s t : Cluster} {e : ClusterEvent} (g : Good s)
    (ok : step s e = some t) : Frame s t := by
  rcases e with ⟨w,i,a⟩
  cases hi : s.ops[i]? with
  | none => simp [step,hi] at ok
  | some d =>
    cases a <;> simp only [step,hi,bind_value,guard_some,pure,Option.some.injEq] at ok
    case evictLowerPriority j => exact evict_frame j false g hi ok.1.2 ok.2
    case shrinkSurplus j => exact evict_frame j true g hi ok.1.2 ok.2
    case setPressure => rw [← ok.2]; exact ⟨rfl,rfl,g.2⟩
    case flushLocalCredit =>
      rw [← ok.2]
      refine frame_put g.2.1 g.2.2 hi ok.1.2 ?_ (fun dead => (dead ok.1.2).elim)
      rfl
    case admitOrEarmark =>
      rw [← ok.2.2]
      refine frame_put g.2.1 g.2.2 hi ok.1.2 ?_ ?_
      · simp only [fund]; split <;> rfl
      · have ld := ok.1.2
        simp only [fund]; split
        · simp [live]
        · exact fun dead => (dead ld).elim
    case finishStage =>
      rw [← ok.2.2]
      refine frame_put g.2.1 g.2.2 hi ok.1.2 ?_ ?_
      · rfl
      · simp [held,charged,clear]
    all_goals
      rw [← ok.2.2]
      refine frame_put g.2.1 g.2.2 hi ok.1.2 ?_ (fun dead => (dead ok.1.2).elim)
      rfl

theorem step_good {s t : Cluster} {e : ClusterEvent} (g : Good s)
    (ok : step s e = some t) : Good t :=
  ⟨cluster_safety_preserved _ g.1 ok,(step_frame g ok).2.2⟩

theorem reachable_frame {s t : Cluster} {es : List ClusterEvent} (g : Good s)
    (ok : run s es = some t) : Frame s t := by
  induction es generalizing s with
  | nil => simp [run] at ok; subst t; exact ⟨rfl,rfl,g.2⟩
  | cons e es ih =>
    cases he : step s e with
    | none => simp [run,he] at ok
    | some u =>
      simp [run,he] at ok
      have first := step_frame g he
      have last := ih (step_good g he) ok
      exact ⟨last.1.trans first.1,last.2.1.trans first.2.1,last.2.2⟩

-- A witness schedule serves only the global winner. Other legal executions
-- can still run concurrent work while uncontended.
def Full (ds : List Driver) (q : Nat) :=
  ∀ x ∈ ds, live x → x.key.querySeq = q → ¬needsMemory x

def servesWinner (s : Cluster) (e : ClusterEvent) : Prop :=
  match e.action with
  | .advanceWork | .finishStage => ∃ d, s.ops[e.op]? = some d ∧
      oldest s.ops d.key.querySeq ∧ Full s.ops d.key.querySeq ∧ upstreamDone s.ops d
  | _ => True

inductive Scheduled : Cluster → List ClusterEvent → Cluster → Prop
  | nil (s) : Scheduled s [] s
  | cons {s e u es t} : step s e = some u → servesWinner s e → Scheduled u es t →
      Scheduled s (e :: es) t

theorem scheduled_replay {s t es} (h : Scheduled s es t) : run s es = some t := by
  induction h with
  | nil => rfl
  | cons ok _ _ ih => simpa [run,ok] using ih

theorem scheduled_append {s t u es rest} (left : Scheduled s es t)
    (right : Scheduled t rest u) : Scheduled s (es ++ rest) u := by
  induction left with
  | nil => exact right
  | cons ok policy _ ih => exact .cons ok policy (ih right)


-- An extremal depth exists even with multiple shards at the same depth.
theorem select_depth (ds : List Driver) (P : Driver → Prop) (deep : Bool)
    (h : ∃ d ∈ ds, P d) :
    ∃ d ∈ ds, P d ∧ ∀ x ∈ ds, P x →
      if deep then x.key.stageDepth ≤ d.key.stageDepth else d.key.stageDepth ≤ x.key.stageDepth := by
  induction ds with
  | nil => simp at h
  | cons a ds ih =>
    by_cases rest : ∃ d ∈ ds, P d
    · obtain ⟨d,m,p,best⟩ := ih rest
      by_cases better : P a ∧ (if deep then d.key.stageDepth < a.key.stageDepth
        else a.key.stageDepth < d.key.stageDepth)
      · refine ⟨a,by simp,better.1,?_⟩
        intro x hx px
        rcases List.mem_cons.mp hx with rfl | hx
        · simp
        · have bx := best x hx px
          cases deep <;> simp at better bx ⊢ <;> omega
      · refine ⟨d,List.mem_cons_of_mem _ m,p,?_⟩
        intro x hx px
        rcases List.mem_cons.mp hx with rfl | hx
        · have b := fun k => better ⟨px,k⟩
          cases deep <;> simp at b ⊢ <;> omega
        · exact best x hx px
    · obtain ⟨d,m,p⟩ := h
      have eq : d = a := (List.mem_cons.mp m).resolve_right (fun k => rest ⟨d,k,p⟩)
      subst d
      refine ⟨a,by simp,p,?_⟩
      intro x hx px
      rcases List.mem_cons.mp hx with rfl | hx
      · simp
      · exact (rest ⟨x,hx,px⟩).elim

theorem excess_member {ds : List Driver} {f g : Driver → Nat}
    (h : total ds f < total ds g) : ∃ v ∈ ds, f v < g v := by
  induction ds with
  | nil => simp [total] at h
  | cons a ds ih =>
    change f a + total ds f < g a + total ds g at h
    by_cases k : f a < g a
    · exact ⟨a,by simp,k⟩
    obtain ⟨v,m,b⟩ := ih (by omega)
    exact ⟨v,List.mem_cons_of_mem _ m,b⟩

-- If no other holding exceeded its protected floor, the aggregate floor
-- bound would leave enough free space to fund the claimant.
theorem other_holder {s : Cluster} {i : Nat} {d : Driver} (g : Good s)
    (hi : s.ops[i]? = some d) (short : held d + free s d.worker < d.minWorkingSet) :
    ∃ j : Nat, ∃ v, s.ops[j]? = some v ∧ i ≠ j ∧ v.worker = d.worker ∧ live v ∧
      (if v.key.querySeq = d.key.querySeq then v.minWorkingSet else 0) < held v := by
  let f := fun x : Driver =>
    if x.key.querySeq = d.key.querySeq ∧ x.worker = d.worker then x.minWorkingSet else 0
  let a := onNode d.worker held
  have fit : total s.ops f ≤ dataLimit s d.worker := g.2.2 _ _
  change held d + (dataLimit s d.worker - total s.ops a) < d.minWorkingSet at short
  obtain ⟨l,r,eq⟩ := List.mem_iff_append.mp (List.mem_of_getElem? hi)
  have fd : f d = d.minWorkingSet := by simp [f]
  have ad : a d = held d := by simp [a,onNode]
  have excess : total (l ++ r) f < total (l ++ r) a := by
    simp only [total,eq,List.map_append,List.map_cons,List.sum_append,List.sum_cons,fd,ad] at fit short ⊢
    omega
  obtain ⟨v,m,pos⟩ := excess_member excess
  have hw : v.worker = d.worker := Decidable.byContradiction fun k => by simp [a,onNode,k] at pos
  have mv : v ∈ s.ops := by rw [eq]; simp at m ⊢; grind
  obtain ⟨j,hj⟩ := List.mem_iff_getElem?.mp mv
  have ne : i ≠ j := by
    intro e; subst j
    rw [hi] at hj
    cases hj
    omega
  simp [a,onNode,f,hw] at pos
  have lv : live v := Decidable.byContradiction fun k => by
    have z := g.2.1 v mv k
    omega
  exact ⟨j,v,hj,ne,hw,lv,pos⟩

def debt (q : Nat) (d : Driver) :=
  if d.key.querySeq = q then
    (d.minWorkingSet - held d) + (if d.stageState = .waiting then 1 else 0)
  else 0

def preparation (q : Nat) (s : Cluster) :=
  (total s.ops Driver.localCredit, total s.ops (debt q))

def Promoted (s : Cluster) (q : Nat) :=
  oldest s.ops q ∧ ∃ x ∈ s.ops, live x ∧ x.key.querySeq = q

def Prepared (s : Cluster) (q : Nat) :=
  Promoted s q ∧ Full s.ops q ∧ ∀ x ∈ s.ops, live x → x.key.querySeq = q → boundary s x

theorem put_promoted {s : Cluster} {q i : Nat} {d x : Driver} (old : oldest s.ops q)
    (hi : s.ops[i]? = some d) (lx : live x) (key : x.key.querySeq = q) :
    Promoted (put s i x) q :=
  ⟨all_set old i (x := x) (fun _ => Nat.le_of_eq key.symm),
    x,List.mem_set (List.getElem?_eq_some_iff.mp hi).choose _,lx,key⟩

theorem put_rank {s : Cluster} {i : Nat} {d x : Driver}
    (hi : s.ops[i]? = some d) (ld : live d) (lx : live x) (eq : x.workLeft = d.workLeft) :
    rank (put s i x) = rank s := by
  have a := total_set hi x unfinished
  have b := total_set hi x Driver.workLeft
  simp only [unfinished,ld,lx,↓reduceIte,Nat.add_right_cancel_iff] at a
  rw [eq] at b
  exact Prod.ext a (Nat.add_right_cancel b)

theorem transfer_rank {s : Cluster} {i j : Nat} {d v : Driver} (b : Bool)
    (hi : s.ops[i]? = some d) (hj : s.ops[j]? = some v) (ne : i ≠ j) (lv : live v) :
    rank (transfer s i j d v b) = rank s := by
  have a := transfer_total b hi hj ne unfinished
  have w := transfer_total b hi hj ne Driver.workLeft
  have keep : live (credit d (grant d v b)) ↔ live d := Iff.rfl
  simp only [unfinished,donor_live lv b,lv,keep,↓reduceIte] at a
  simp only [credit,donor,Nat.add_right_cancel_iff] at w
  exact Prod.ext (by unfold rank; dsimp; omega) w

theorem transfer_decreases {s : Cluster} {i j : Nat} {d v : Driver} (b : Bool)
    (hi : s.ops[i]? = some d) (hj : s.ops[j]? = some v) (ne : i ≠ j)
    (pos : keepBytes v b < held v) (short : held d < d.minWorkingSet)
    (kind : if b then v.key.querySeq = d.key.querySeq else d.key.querySeq < v.key.querySeq) :
    Lower (preparation d.key.querySeq (transfer s i j d v b)) (preparation d.key.querySeq s) := by
  have c := transfer_total b hi hj ne Driver.localCredit
  have a := transfer_total b hi hj ne (debt d.key.querySeq)
  have victim : debt d.key.querySeq (donor v b) = debt d.key.querySeq v := by
    cases b
    · have diff : v.key.querySeq ≠ d.key.querySeq := Nat.ne_of_gt (by simpa using kind)
      simp only [debt,donor,diff,↓reduceIte]
    · have eq := donor_held v true
      simp [keepBytes] at pos eq
      simp only [debt,eq, Nat.sub_eq_zero_of_le (Nat.le_of_lt pos)]
      simp [donor]
  have gain : debt d.key.querySeq (credit d (grant d v b)) < debt d.key.querySeq d := by
    have eq : held (credit d (grant d v b)) = held d + grant d v b := by
      simp [held,charged,credit,Nat.add_assoc]
    simp only [debt,eq]
    simp only [credit,↓reduceIte]
    change d.minWorkingSet - (held d + grant d v b) + (if d.stageState = .waiting then 1 else 0) < d.minWorkingSet - held d + (if d.stageState = .waiting then 1 else 0)
    unfold grant
    omega
  change total (transfer s i j d v b).ops Driver.localCredit + v.localCredit + d.localCredit =
    total s.ops Driver.localCredit + 0 + d.localCredit at c
  unfold preparation
  by_cases h : v.localCredit = 0
  · rw [show total (transfer s i j d v b).ops Driver.localCredit =
        total s.ops Driver.localCredit by omega]
    apply Prod.Lex.right
    omega
  · apply Prod.Lex.left; omega

theorem fund_decreases {s : Cluster} {i : Nat} {d : Driver}
    (hi : s.ops[i]? = some d) (ld : live d) (need : needsMemory d)
    (space : d.minWorkingSet ≤ held d + free s d.worker) :
    Lower (preparation d.key.querySeq (put s i (fund s d))) (preparation d.key.querySeq s) := by
  obtain ⟨_,_,_,floor,amount,phase⟩ := fund_spec s d
  have zero : debt d.key.querySeq (fund s d) = 0 := by
    simp [debt,phase space,floor,amount]
    intro; omega
  have pos : 0 < debt d.key.querySeq d := by
    cases hd : d.stageState <;> simp [live,needsMemory,hd,debt] at ld need ⊢ <;> omega
  have a := total_set hi (fund s d) (debt d.key.querySeq)
  have same : (fund s d).localCredit = d.localCredit := by simp only [fund]; split <;> rfl
  have c := total_set hi (fund s d) Driver.localCredit
  rw [same] at c
  unfold preparation put
  dsimp
  rw [Nat.add_right_cancel c]
  apply Prod.Lex.right
  omega

theorem prepare_step (s : Cluster) (q : Nat) (g : Good s)
    (prom : Promoted s q) (pending : ¬Prepared s q) :
    ∃ e t, step s e = some t ∧ servesWinner s e ∧ Promoted t q ∧ rank t = rank s ∧
      Lower (preparation q t) (preparation q s) := by
  have old := prom.1
  by_cases flush : ∃ d ∈ s.ops, live d ∧ d.key.querySeq = q ∧ ¬boundary s d
  · obtain ⟨d,m,ld,rfl,dirty⟩ := flush
    obtain ⟨i,hi⟩ := List.mem_iff_getElem?.mp m
    let x := {d with localCredit := 0}
    let e : ClusterEvent := ⟨d.worker,i,.flushLocalCredit⟩
    have ok : step s e = some (put s i x) := by simp [step,e,hi,guard,ld,x]
    refine ⟨e,_,ok,True.intro,put_promoted (x := x) old hi ld rfl,
      put_rank (x := x) hi ld ld rfl,Prod.Lex.left _ _ ?_⟩
    have pos : d.localCredit ≠ 0 := fun zero => dirty (fun _ => zero)
    have eq := total_set hi x Driver.localCredit
    change total (s.ops.set i x) Driver.localCredit + d.localCredit = total s.ops Driver.localCredit + 0 at eq
    change total (s.ops.set i x) Driver.localCredit < total s.ops Driver.localCredit
    omega
  let P := fun d : Driver => live d ∧ d.key.querySeq = q ∧ needsMemory d
  have someNeed : ∃ d ∈ s.ops, P d := by
    apply Classical.byContradiction
    intro none
    apply pending
    exact ⟨prom,fun d m l k n => none ⟨d,m,l,k,n⟩,
      fun d m l k => Decidable.byContradiction fun h => flush ⟨d,m,l,k,h⟩⟩
  obtain ⟨d,m,⟨ld,rfl,need⟩,best⟩ := select_depth s.ops P true someNeed
  obtain ⟨i,hi⟩ := List.mem_iff_getElem?.mp m
  have localBest : workerLocalTopWaiter s.ops d := by
    intro x hx _ lx nx better
    rcases (priority_lt _ _).mp better with earlier | ⟨same,deeper⟩
    · exact (Nat.not_lt.mpr (old x hx lx)) earlier
    · have depth : x.key.stageDepth ≤ d.key.stageDepth := by
        simpa using best x hx ⟨lx,same,nx⟩
      omega
  by_cases enough : d.minWorkingSet ≤ held d + free s d.worker
  · let e : ClusterEvent := ⟨d.worker,i,.admitOrEarmark⟩
    let x := fund s d
    have ok : step s e = some (put s i x) := by simp [e,step,hi,guard,ld,localBest,need,x]
    obtain ⟨_,key,work,_,_,phase⟩ := fund_spec s d
    have lx : live x := by simp [x,live,phase enough]
    exact ⟨e,_,ok,True.intro,put_promoted old hi lx (congrArg PriorityKey.querySeq key),
      put_rank hi ld lx work, fund_decreases hi ld need enough⟩
  obtain ⟨j,v,hj,ne,hw,lv,pos⟩ := other_holder g hi (Nat.lt_of_not_ge enough)
  have short : held d < d.minWorkingSet := by omega
  have later := old v (List.mem_of_getElem? hj) lv
  let b := decide (v.key.querySeq = d.key.querySeq)
  have avail : keepBytes v b < held v := by simpa [keepBytes,b] using pos
  have kind : if b then v.key.querySeq = d.key.querySeq else d.key.querySeq < v.key.querySeq := by
    simp [b]; intro; omega
  have ok : evict s i j d b = some (transfer s i j d v b) := by
    simp only [evict,hj,bind_value,guard_some,pure]
    exact ⟨⟨ne,hw,lv,avail,old,localBest,short,kind⟩,True.intro⟩
  have event : ∃ e, step s e = some (transfer s i j d v b) ∧ servesWinner s e := by
    cases hb : b
    · rw [hb] at ok
      exact ⟨⟨d.worker,i,.evictLowerPriority j⟩,by simp [step,hi,ld,guard,ok],True.intro⟩
    · rw [hb] at ok
      exact ⟨⟨d.worker,i,.shrinkSurplus j⟩,by simp [step,hi,ld,guard,ok],True.intro⟩
  obtain ⟨e,r,policy⟩ := event
  let u := put s j (donor v b)
  have hu : u.ops[i]? = some d := by simp [u,put,List.getElem?_set_ne ne.symm,hi]
  have ou : oldest u.ops d.key.querySeq := all_set old j (x := donor v b) (fun _ => later)
  exact ⟨e,_,r,policy,put_promoted (x := credit d (grant d v b)) ou hu ld rfl,
    transfer_rank b hi hj ne lv,transfer_decreases b hi hj ne avail short kind⟩

theorem prepare_promoted (s : Cluster) (q : Nat) (g : Good s) (prom : Promoted s q) :
    ∃ es t, Scheduled s es t ∧ Good t ∧ Prepared t q ∧ rank t = rank s := by
  by_cases donePrep : Prepared s q
  · exact ⟨[],s,.nil s,g,donePrep,rfl⟩
  obtain ⟨e,u,ok,policy,next,same,lt⟩ := prepare_step s q g prom donePrep
  obtain ⟨es,t,r,gt,readyNow,eq⟩ := prepare_promoted u q (step_good g ok) next
  exact ⟨e::es,t,.cons ok policy r,gt,readyNow,eq.trans same⟩
termination_by preparation q s
decreasing_by exact lt

theorem consume_prepared {s : Cluster} {q : Nat} (g : Good s) (h : Prepared s q) :
    ∃ e t, Scheduled s [e] t ∧ Good t ∧ Lower (rank t) (rank s) := by
  obtain ⟨⟨old,present⟩,full,clean⟩ := h
  obtain ⟨d,m,⟨ld,rfl⟩,best⟩ := select_depth s.ops
    (fun x => live x ∧ x.key.querySeq = q) false present
  obtain ⟨i,hi⟩ := List.mem_iff_getElem?.mp m
  have upstream : upstreamDone s.ops d := by
    intro x hx same earlier
    apply Decidable.byContradiction
    intro lx
    have depth : d.key.stageDepth ≤ x.key.stageDepth := by simpa using best x hx ⟨lx,same⟩
    omega
  have downstream : ready s.ops d := by
    intro x hx same _
    by_cases lx : live x
    · exact Or.inl (Decidable.byContradiction fun k => full x hx lx same (.inl k))
    · exact Or.inr (Decidable.byContradiction lx)
  have phase : d.stageState = .admitted :=
    Decidable.byContradiction fun k => full d m ld rfl (.inl k)
  have has := Nat.le_of_not_gt (fun k => full d m ld rfl (.inr k))
  have batch := clean d m ld rfl
  have policy : ∃ x, s.ops[i]? = some x ∧ oldest s.ops x.key.querySeq ∧
      Full s.ops x.key.querySeq ∧ upstreamDone s.ops x := ⟨d,hi,old,full,upstream⟩
  by_cases doneWork : d.workLeft = 0
  · let e : ClusterEvent := ⟨d.worker,i,.finishStage⟩
    let x := clear d .done
    have ok : step s e = some (put s i x) := by
      simp [step,e,hi,guard,ld,phase,doneWork,downstream,upstream,x]
    refine ⟨e,_,.cons ok policy (.nil _),
      step_good g ok, Prod.Lex.left _ _ ?_⟩
    have a := total_set hi x unfinished
    have dead : ¬live x := by simp [live, x, clear]
    simp only [unfinished,ld,dead,↓reduceIte] at a
    change total (s.ops.set i x) unfinished < total s.ops unfinished
    omega
  · let e : ClusterEvent := ⟨d.worker,i,.advanceWork⟩
    let x := {d with workLeft := d.workLeft - 1}
    have pos := Nat.pos_of_ne_zero doneWork
    have ok : step s e = some (put s i x) := by
      simp [step,e,hi,guard,ld,phase,has,batch,downstream,pos,x]
    refine ⟨e,_,.cons ok policy (.nil _),
      step_good g ok, ?_⟩
    have a : total (s.ops.set i x) unfinished = total s.ops unfinished :=
      Nat.add_right_cancel (total_set hi x unfinished)
    have b := total_set hi x Driver.workLeft
    unfold rank put
    dsimp only
    rw [a]
    apply Prod.Lex.right
    simp only [x] at b ⊢
    omega

theorem promoted_rank_decrease (s : Cluster) (g : Good s) (h : ∃ d ∈ s.ops, live d) :
    ∃ es t, Scheduled s es t ∧ Good t ∧ Lower (rank t) (rank s) := by
  obtain ⟨p,⟨⟨d,m,ld,rfl⟩,_⟩,_,_,least⟩ := unique_global_promoted_query s h
  have prom : Promoted s d.key.querySeq :=
    ⟨fun x hx lx => (least x hx lx).1,d,m,ld,rfl⟩
  obtain ⟨es,u,r,gu,prepared,eq⟩ := prepare_promoted s _ g prom
  obtain ⟨e,t,ok,gt,lt⟩ := consume_prepared gu prepared
  exact ⟨es ++ [e],t,scheduled_append r ok,gt,eq ▸ lt⟩

theorem cluster_progress_theorem (s : Cluster) (safe : cluster_safety s)
    (clean : cleanDone s) (fits : feasible s) :
    ∃ es t, run s es = some t ∧ Scheduled s es t ∧ cluster_safety t ∧
      (∀ d ∈ t.ops, d.stageState = .done ∧ held d = 0) ∧ ∀ w, allocated t w = 0 := by
  by_cases h : ∃ d ∈ s.ops, live d
  · obtain ⟨es,u,r,⟨su,cu,fu⟩,lt⟩ := promoted_rank_decrease s ⟨safe,clean,fits⟩ h
    obtain ⟨rest,t,_,r',prop⟩ := cluster_progress_theorem u su cu fu
    have seq := scheduled_append r r'
    exact ⟨_,t,scheduled_replay seq,seq,prop⟩
  · have none : ∀ d ∈ s.ops, ¬ live d := fun d m l => h ⟨d,m,l⟩
    refine ⟨[],s,rfl,.nil s,safe,fun d m => ⟨Decidable.byContradiction (none d m),clean d m (none d m)⟩,?_⟩
    intro w
    apply Nat.eq_zero_of_not_pos
    intro pos
    obtain ⟨i,d,hi,gt⟩ := positive_entry pos
    have m := List.mem_of_getElem? hi
    simp [onNode,clean d m (none d m)] at gt
termination_by rank s
decreasing_by exact lt

theorem query_feasibility (s : Cluster) (fit : feasible s) :
    ∀ d ∈ s.ops, d.minWorkingSet ≤ dataLimit s d.worker := by
  intro d m
  have bound := fit d.key.querySeq d.worker
  obtain ⟨l,r,eq⟩ := List.mem_iff_append.mp m
  simp [queryFloor,total,eq] at bound
  omega

theorem reachable_completion {s u : Cluster} {events : List ClusterEvent}
    (safe : cluster_safety s) (clean : cleanDone s)
    (fit : ∀ q w, queryFloor s q w ≤ dataLimit s w) (reached : run s events = some u) :
    ∃ es t, run u es = some t ∧ Scheduled u es t ∧ t.ops.map placement = s.ops.map placement ∧
      (∀ d ∈ t.ops, d.stageState = .done ∧ held d = 0) ∧ ∀ w, allocated t w = 0 := by
  have first := reachable_frame ⟨safe,clean,fit⟩ reached
  have su := run_safety safe reached
  obtain ⟨es,t,r,policy,_,doneAll⟩ := cluster_progress_theorem u su first.2.2.1 first.2.2.2
  have last := reachable_frame ⟨su,first.2.2⟩ r
  exact ⟨es,t,r,policy,last.2.1.trans first.2.1,doneAll⟩

theorem priority_protects_waiter {s : Cluster} {i : Nat} {d x : Driver}
    (hi : s.ops[i]? = some d) (hx : x ∈ s.ops) (node : x.worker = d.worker)
    (lx : live x) (needs : needsMemory x) (higher : x.key < d.key) (q : Nat) :
    step s ⟨d.worker,i,.batchRefill q⟩ = none ∧
    step s ⟨d.worker,i,.admitOrEarmark⟩ = none := by
  have blocked : ¬workerLocalTopWaiter s.ops d := fun h => h x hx node lx needs higher
  by_cases ld : live d <;> simp [step,hi,guard,ld,blocked,failure]

-- Each worker holds one full producer. Its remote consumer is waiting for
-- the same worker's entire capacity. A local policy refuses to preempt its winner.
def shard (w q depth : Nat) (phase : StageState) (used : Nat) : Driver :=
  ⟨w,⟨q,depth⟩,depth,if depth = 0 then [1] else [],used,0,0,1,phase,1⟩

def splitCluster : Cluster :=
  ⟨[1,1],[0,1],[shard 0 1 0 .admitted 1, shard 1 2 0 .admitted 1,
    shard 1 1 1 .waiting 0, shard 0 2 1 .waiting 0]⟩

def localWinner (w : WorkerId) := if w = 0 then 1 else 2

def stuckLocally (s : Cluster) (d : Driver) :=
  if d.key.querySeq = localWinner d.worker then
    d.stageState = .admitted ∧ held d = dataLimit s d.worker ∧ ¬ ready s.ops d
  else d.stageState = .waiting ∧ free s d.worker < d.minWorkingSet

instance (s : Cluster) (d : Driver) : Decidable (stuckLocally s d) := by
  unfold stuckLocally; split <;> infer_instance

theorem local_order_deadlock_witness :
    localWinner 0 ≠ localWinner 1 ∧
    (∀ d ∈ splitCluster.ops, stuckLocally splitCluster d ∧ d.minWorkingSet ≤ dataLimit splitCluster d.worker) ∧
    step splitCluster ⟨0,0,.advanceWork⟩ = none ∧ step splitCluster ⟨1,1,.advanceWork⟩ = none ∧
    step splitCluster ⟨1,2,.advanceWork⟩ = none ∧ step splitCluster ⟨0,3,.advanceWork⟩ = none ∧
    step splitCluster ⟨1,2,.evictLowerPriority 1⟩ ≠ none := by decide

-- P1 can reclaim C2 on its own worker while C1 is still the deepest live
-- stage. C1 has no remaining local batches but cannot complete before P1.
def pipeline : Cluster :=
  ⟨[2,1],[],[shard 0 1 0 .waiting 0, shard 0 2 1 .admitted 2,
    {shard 1 1 1 .admitted 1 with workLeft := 0}]⟩

theorem pipeline_reclamation :
    elect pipeline.ops = some ⟨1,1⟩ ∧
    step pipeline ⟨1,2,.finishStage⟩ = none ∧
    step pipeline ⟨0,0,.evictLowerPriority 1⟩ =
      some {pipeline with ops := [credit (shard 0 1 0 .waiting 0) 1,shard 0 2 1 .waiting 0,
        {shard 1 1 1 .admitted 1 with workLeft := 0}]} := by decide

end ClusterProtocol
