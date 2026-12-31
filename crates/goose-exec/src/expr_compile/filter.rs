// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_function::eval_between_selection;
use goose_function::eval_cmp_selection_with_active;
use goose_function::select_boolean;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::TableMap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;
use parking_lot::RwLock;

use crate::ExecError;
use crate::expr_compile::dag::Block;
use crate::expr_compile::dag::DagBlock;
use crate::expr_compile::dag::NodeId;
use crate::expr_compile::dag::Op;
use crate::expr_compile::eval::EvalRollback;
use crate::expr_compile::eval::Frame;
use crate::expr_compile::eval::bitmap_bytes;
use crate::expr_compile::eval::selection_alloc;
use crate::expr_compile::prepare::resolve_active;

pub(crate) type FilterId = usize;

#[derive(Debug, Clone)]
pub struct CompiledFilter {
    source: Block,
    pub nodes: Vec<FilterNode>,
    pub root: FilterId,
}

#[derive(Debug)]
struct ArmStats {
    rows_in: AtomicU64,
    rows_eliminated: AtomicU64,
    work_ns: AtomicU64,
}

impl ArmStats {
    fn new() -> Self {
        Self {
            rows_in: AtomicU64::new(0),
            rows_eliminated: AtomicU64::new(0),
            work_ns: AtomicU64::new(0),
        }
    }
}

/// Lock-free runtime adaptive ordering state for `Plan::And` / `Plan::Or`.
///
/// Only reorders predicates within contiguous `infallible` runs (`runs`), preserving
/// exact error-ordering semantics around any fallible child predicate. Uses low-frequency
/// sampling via `GlobalContext::monotonic_ns` to rank arms descending by
/// `(rows_eliminated / work_ns)`.
#[derive(Debug)]
pub struct AdaptiveOrder {
    runs: Vec<(usize, usize)>,
    static_costs: Vec<usize>,
    order: RwLock<Vec<usize>>,
    stats: Vec<ArmStats>,
    eval_count: AtomicU64,
}

impl AdaptiveOrder {
    fn build(children: &[FilterId], nodes: &[FilterNode]) -> Option<Arc<Self>> {
        let len = children.len();
        if len < 2 {
            return None;
        }
        let mut runs = Vec::new();
        let mut start = 0usize;
        while start < len {
            if !nodes[children[start]].infallible {
                start += 1;
                continue;
            }
            let mut end = start + 1;
            while end < len && nodes[children[end]].infallible {
                end += 1;
            }
            if end - start >= 2 {
                runs.push((start, end));
            }
            start = end;
        }
        if runs.is_empty() {
            return None;
        }
        let static_costs = children.iter().map(|&cid| nodes[cid].cost).collect();
        let order = RwLock::new((0..len).collect());
        let stats = (0..len).map(|_| ArmStats::new()).collect();
        Some(Arc::new(Self {
            runs,
            static_costs,
            order,
            stats,
            eval_count: AtomicU64::new(0),
        }))
    }

    fn approx_memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self.runs.capacity() * size_of::<(usize, usize)>()
            + self.static_costs.capacity() * size_of::<usize>()
            + self.order.read().capacity() * size_of::<usize>()
            + self.stats.capacity() * size_of::<ArmStats>()
    }

    #[inline]
    fn begin_eval(&self) -> (u64, bool) {
        let seq = self.eval_count.fetch_add(1, Ordering::Relaxed);
        let sample = seq < 8 || (seq & 15) == 0;
        (seq, sample)
    }

    #[inline]
    fn snapshot_order(&self, out: &mut Vec<usize>) {
        out.clear();
        let guard = self.order.read();
        out.extend_from_slice(&guard);
    }

    #[inline]
    fn record(&self, arm: usize, rows_in: u64, rows_eliminated: u64, work_ns: u64) {
        let st = &self.stats[arm];
        st.rows_in.fetch_add(rows_in, Ordering::Relaxed);
        st.rows_eliminated
            .fetch_add(rows_eliminated, Ordering::Relaxed);
        st.work_ns.fetch_add(work_ns.max(1), Ordering::Relaxed);
    }

    fn maybe_reorder(&self, seq: u64) {
        // Aligned with `sample = seq < 8 || (seq & 15) == 0` so warmup, post-warmup,
        // and periodic re-adaptation + decay all fire deterministically.
        if !(seq == 3 || seq == 16 || (seq >= 64 && (seq & 63) == 0)) {
            return;
        }
        let Some(mut order_guard) = self.order.try_write() else {
            return;
        };
        let decay = seq >= 64;
        for &(lo, hi) in &self.runs {
            // Snapshot per-arm counters once before sorting so concurrent writers cannot
            // violate strict weak ordering, and partition into three strictly ordered tiers:
            //   tier 0: `elim > 0` (descending `elim / work_ns`)
            //   tier 1: `elim == 0 && rows_in > 0` (ascending `work_ns / rows_in`)
            //   tier 2: `elim == 0 && rows_in == 0` (unsampled, ascending `static_cost`)
            // Ties break deterministically by `(static_cost, arm)`.
            #[derive(Clone, Copy)]
            struct ArmKey {
                arm: usize,
                tier: u8,
                elim: u64,
                rows_in: u64,
                work_ns: u64,
                static_cost: usize,
            }
            let mut keys: Vec<ArmKey> = order_guard[lo..hi]
                .iter()
                .map(|&arm| {
                    let st = &self.stats[arm];
                    let elim = st.rows_eliminated.load(Ordering::Relaxed);
                    let rows_in = st.rows_in.load(Ordering::Relaxed);
                    let work_ns = st.work_ns.load(Ordering::Relaxed).max(1);
                    let tier = if elim > 0 {
                        0
                    } else if rows_in > 0 {
                        1
                    } else {
                        2
                    };
                    ArmKey {
                        arm,
                        tier,
                        elim,
                        rows_in,
                        work_ns,
                        static_cost: self.static_costs[arm],
                    }
                })
                .collect();
            keys.sort_by(|a, b| {
                a.tier
                    .cmp(&b.tier)
                    .then_with(|| match a.tier {
                        0 => {
                            let lhs = u128::from(a.elim) * u128::from(b.work_ns);
                            let rhs = u128::from(b.elim) * u128::from(a.work_ns);
                            rhs.cmp(&lhs)
                        }
                        1 => {
                            let lhs = u128::from(a.work_ns) * u128::from(b.rows_in);
                            let rhs = u128::from(b.work_ns) * u128::from(a.rows_in);
                            lhs.cmp(&rhs)
                        }
                        _ => std::cmp::Ordering::Equal,
                    })
                    .then_with(|| a.static_cost.cmp(&b.static_cost))
                    .then_with(|| a.arm.cmp(&b.arm))
            });
            for (slot, key) in order_guard[lo..hi].iter_mut().zip(keys.iter()) {
                *slot = key.arm;
            }
            if decay {
                for &arm in &order_guard[lo..hi] {
                    let st = &self.stats[arm];
                    let r = st.rows_in.load(Ordering::Relaxed);
                    let e = st.rows_eliminated.load(Ordering::Relaxed);
                    let w = st.work_ns.load(Ordering::Relaxed);
                    st.rows_in.store(r >> 1, Ordering::Relaxed);
                    st.rows_eliminated.store(e >> 1, Ordering::Relaxed);
                    st.work_ns.store(w >> 1, Ordering::Relaxed);
                }
            }
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn current_order(&self) -> Vec<usize> {
        self.order.read().clone()
    }
}

#[derive(Debug, Clone)]
pub struct FilterNode {
    pub cost: usize,
    infallible: bool,
    pub plan: Plan,
}

#[cfg(feature = "test-utils")]
impl FilterNode {
    pub fn adaptive_order(&self) -> Option<Vec<usize>> {
        match &self.plan {
            Plan::And { adaptive, .. } | Plan::Or { adaptive, .. } => {
                adaptive.as_ref().map(|a| a.current_order())
            }
            Plan::Leaf { .. } => None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum Plan {
    And {
        children: Vec<FilterId>,
        adaptive: Option<Arc<AdaptiveOrder>>,
    },
    Or {
        children: Vec<FilterId>,
        adaptive: Option<Arc<AdaptiveOrder>>,
    },
    Leaf {
        source: Block,
        id: NodeId,
        values: Block,
        compute_ops: usize,
    },
}

/// Decides whether a leaf filter predicate should compact active rows (`values.used_slots`)
/// before evaluation rather than running masked kernels across the full batch.
///
/// Fallible predicates (`!active_safe`) must always compact when partially selected.
/// Active-safe predicates skip compaction for bare column/literal/matcher leaves (`compute_ops ==
/// 0`) and high-selectivity batches (`> 75%` active), but compact when selective arithmetic/compute
/// work would otherwise execute masked per-row loops and full-batch allocations.
fn should_compact_leaf(
    active_safe: bool,
    compute_ops: usize,
    used_slots: usize,
    active_count: usize,
    batch_len: usize,
) -> bool {
    if active_count == 0 || active_count >= batch_len {
        return false;
    }
    if !active_safe {
        return true;
    }
    compute_ops > 0
        && used_slots > 0
        && active_count.saturating_mul(4) <= batch_len.saturating_mul(3)
        && active_count.saturating_mul(used_slots.saturating_add(compute_ops))
            < batch_len.saturating_mul(compute_ops)
}

#[cfg(feature = "test-utils")]
impl Plan {
    pub fn should_compact(&self, active_count: usize, batch_len: usize) -> Option<bool> {
        match self {
            Self::Leaf {
                source,
                id,
                values,
                compute_ops,
            } => Some(should_compact_leaf(
                source.nodes[*id].active_safe,
                *compute_ops,
                values.used_slots.len(),
                active_count,
                batch_len,
            )),
            Self::And { .. } | Self::Or { .. } => None,
        }
    }
}

// Copy just the dependency schedule. The kernels, matchers and nested blocks
// stay shared with projection. Recount uses for the narrower evaluation scope.
pub fn schedule(block: &DagBlock, outputs: &[NodeId]) -> Block {
    let mut needed = BTreeSet::new();
    let mut pending = outputs.to_vec();
    while let Some(id) = pending.pop() {
        if needed.insert(id) {
            pending.extend(&block.nodes[id].inputs);
        }
    }
    let mut remap: TableMap<NodeId, NodeId> = TableMap::default();
    let mut nodes = Vec::with_capacity(needed.len());
    for id in needed {
        let mut node = block.nodes[id].clone();
        for input in &mut node.inputs {
            *input = remap[&*input];
        }
        remap.insert(id, nodes.len());
        nodes.push(node);
    }
    DagBlock::new(nodes, outputs.iter().map(|i| remap[i]).collect())
}

// A nested filter borrows its parent's current mask. The parent still
// owns that allocation when it settles the result against its own mark.
#[derive(Clone, Copy)]
struct BorrowedAllocs<'a> {
    frame: Frame<'a>,
    slots: &'a [usize],
    caller: Option<usize>,
    active: Option<usize>,
}

impl<'a> BorrowedAllocs<'a> {
    pub fn new(frame: Frame<'a>, slots: &'a [usize], active: Option<&SelectivityVector>) -> Self {
        Self {
            frame,
            slots,
            caller: active.and_then(selection_alloc).map(|(ptr, _)| ptr),
            active: None,
        }
    }

    fn with_active(self, active: Option<&SelectivityVector>) -> Self {
        Self {
            active: active.and_then(selection_alloc).map(|(ptr, _)| ptr),
            ..self
        }
    }

    pub fn contains(self, ptr: usize) -> bool {
        !goose_vector::eval_memory::is_active()
            || self.active == Some(ptr)
            || self.caller == Some(ptr)
            || self
                .frame
                .batch
                .selection
                .as_ref()
                .and_then(selection_alloc)
                .is_some_and(|(id, _)| id == ptr)
            || borrows_bitmap(self.frame, self.slots, ptr)
    }
}

// Selections can alias only validity and Boolean values. Check their backing
// allocations on demand, including slices, without indexing payload buffers.
pub fn borrows_bitmap(frame: Frame<'_>, slots: &[usize], ptr: usize) -> bool {
    let same = |bitmap: &goose_vector::Bitmap| {
        let mut found = false;
        bitmap.visit_allocation(&mut |id, _| found |= id == ptr);
        found
    };
    slots.iter().any(|&slot| match frame.column(slot) {
        Vector::Dictionary(d) => {
            d.nulls.as_ref().is_some_and(same)
                || d.values.nulls().is_some_and(same)
                || matches!(d.values.as_ref(), FlatVector::Boolean { values, .. } if same(values))
        }
        Vector::Flat(f) => {
            f.nulls().is_some_and(same)
                || matches!(f, FlatVector::Boolean { values, .. } if same(values))
        }
        Vector::Constant(_) => false,
    })
}

fn owned_selection_bytes(sel: &SelectivityVector, borrowed: BorrowedAllocs<'_>) -> usize {
    match selection_alloc(sel) {
        Some((ptr, bytes)) if !borrowed.contains(ptr) => bytes,
        _ => 0,
    }
}

fn pair_owned_selection_bytes(
    a: Option<&SelectivityVector>,
    b: &SelectivityVector,
    borrowed: BorrowedAllocs<'_>,
) -> usize {
    let bytes = owned_selection_bytes(b, borrowed);
    if let Some((ptr, size)) = a.and_then(selection_alloc)
        && !borrowed.contains(ptr)
        && selection_alloc(b).is_none_or(|(other, _)| ptr != other)
    {
        bytes.saturating_add(size)
    } else {
        bytes
    }
}

pub fn admit(bytes: usize) -> exn::Result<EvalScratchGuard, ExecError> {
    let mut scratch = EvalScratchGuard::default();
    scratch
        .try_reserve_total(bytes)
        .map_err(ExecError::from_vector)?;
    Ok(scratch)
}

pub fn selection(
    bytes: usize,
    build: impl FnOnce() -> exn::Result<SelectivityVector, ExecError>,
) -> exn::Result<SelectivityVector, ExecError> {
    let mut scratch = admit(bytes)?;
    let out = build()?;
    if !out.is_all_selected() {
        scratch.transfer_to_scope();
    }
    Ok(out)
}

pub fn empty(n: usize) -> exn::Result<SelectivityVector, ExecError> {
    selection(bitmap_bytes(n), || Ok(SelectivityVector::empty(n)))
}

fn scalar_selection(
    matched: bool,
    n: usize,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, ExecError> {
    if matched {
        Ok(active.cloned().unwrap_or_else(|| SelectivityVector::all(n)))
    } else {
        empty(n)
    }
}

pub fn compare(
    lhs: &Vector,
    op: BinaryOp,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, ExecError> {
    let n = lhs.len();
    // A true scalar comparison can return the parent's mask without a second bitmap.
    if matches!((lhs, rhs), (Vector::Constant(_), Vector::Constant(_))) {
        let scalar = if op.is_distinct_comparison() {
            goose_function::eval_distinct(op, lhs, rhs, None).map_err(ExecError::from_function)?
        } else {
            goose_function::eval_comparison(lhs, op, rhs).map_err(ExecError::from_vector)?
        };
        return scalar_selection(
            matches!(scalar, Vector::Constant(c) if *c.value() == ScalarValue::Boolean(true)),
            n,
            active,
        );
    }
    let bits = bitmap_bytes(n);
    if op.is_distinct_comparison() {
        let need =
            if op == BinaryOp::IsDistinctFrom || (lhs.may_have_nulls() && rhs.may_have_nulls()) {
                2 * bits
            } else {
                bits
            };
        selection(need, || {
            goose_function::eval_distinct_selection(op, lhs, rhs, active)
                .map_err(ExecError::from_function)
        })
    } else {
        selection(bits, || {
            eval_cmp_selection_with_active(lhs, op, rhs, active).map_err(ExecError::from_vector)
        })
    }
}

fn null_selection(
    input: &Vector,
    negated: bool,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, ExecError> {
    let len = input.len();
    let rows = active
        .cloned()
        .unwrap_or_else(|| SelectivityVector::all(len));
    if matches!(input, Vector::Constant(_)) || !input.may_have_nulls() {
        return if input.may_have_nulls() != negated {
            Ok(rows)
        } else {
            empty(len)
        };
    }
    if matches!(input, Vector::Dictionary(d) if d.values.may_have_nulls()) {
        return selection(bitmap_bytes(len), || {
            Ok(crate::expr_compile::matchers::selected(
                len,
                active,
                |row| input.is_null(row) != negated,
            ))
        });
    }
    let valid = SelectivityVector::from_bitmap(input.null_bitmap().expect("nullable input"));
    if negated && rows.is_all_selected() {
        return Ok(valid);
    }
    selection(bitmap_bytes(len), || {
        Ok(if negated {
            rows.intersect(&valid)
        } else {
            rows.difference(&valid)
        })
    })
}

pub(crate) fn boolean_selection(
    input: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, ExecError> {
    let bits = bitmap_bytes(input.len());
    let masked = active.is_some_and(|s| !s.is_all_selected());
    let bytes = match input {
        Vector::Constant(c) if *c.value() == ScalarValue::Boolean(true) => 0,
        Vector::Flat(f) => bits * (usize::from(masked) + usize::from(f.nulls().is_some())),
        Vector::Dictionary(d)
            if d.values.len() <= active.map_or(input.len(), SelectivityVector::active_count) =>
        {
            bits.saturating_add(bitmap_bytes(d.values.len()))
        }
        _ => bits,
    };
    selection(bytes, || {
        select_boolean(input, true, active).map_err(ExecError::from_vector)
    })
}

fn settle_bytes(mark: usize, keep: usize) -> exn::Result<(), ExecError> {
    let target = mark.saturating_add(keep);
    let current = goose_vector::eval_memory::held_bytes();
    if current > target {
        goose_vector::eval_memory::release_eval_bytes(current - target);
    } else if target > current {
        goose_vector::eval_memory::try_reserve_eval_bytes(target - current)
            .map_err(ExecError::from_vector)?;
    }
    Ok(())
}

impl CompiledFilter {
    pub fn approx_memory_bytes(&self) -> usize {
        // Leaf schedules share their operators and matchers with the source DAG.
        self.nodes.capacity() * size_of::<FilterNode>()
            + self
                .nodes
                .iter()
                .map(|node| match &node.plan {
                    Plan::And { children, adaptive } | Plan::Or { children, adaptive } => {
                        children.capacity() * size_of::<FilterId>()
                            + adaptive.as_ref().map_or(0, |a| a.approx_memory_bytes())
                    }
                    Plan::Leaf { source, values, .. } if !Arc::ptr_eq(source, values) => {
                        values.schedule_bytes()
                    }
                    Plan::Leaf { .. } => 0,
                })
                .sum::<usize>()
    }

    pub fn compile(block: &Block) -> Self {
        let mut nodes = Vec::new();
        let root = Self::build(&mut nodes, block, block.outputs[0]);
        Self {
            source: block.clone(),
            nodes,
            root,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn root_node(&self) -> &FilterNode {
        &self.nodes[self.root]
    }

    fn logical(block: &Block, id: NodeId, op: BinaryOp) -> Option<(NodeId, &Block, NodeId)> {
        let node = &block.nodes[id];
        match node.op.as_ref() {
            Op::Binary(entry) if entry.op == op => Some((node.inputs[0], block, node.inputs[1])),
            Op::Guard(entry, rhs) if entry.op == op => Some((node.inputs[0], rhs, rhs.outputs[0])),
            _ => None,
        }
    }

    #[stacksafe::stacksafe]
    pub fn build(nodes: &mut Vec<FilterNode>, block: &Block, id: NodeId) -> FilterId {
        let node = &block.nodes[id];
        let infallible = node.infallible;
        let general = |count: usize| count.saturating_add(15);
        if Self::logical(block, id, BinaryOp::And).is_some() {
            let mut pending = vec![(block, id)];
            let mut conjuncts = Vec::new();
            let mut seen = BTreeSet::new();
            while let Some((scope, index)) = pending.pop() {
                if !seen.insert((Arc::as_ptr(scope), index)) {
                    continue;
                }
                if let Some((left, rhs, right)) = Self::logical(scope, index, BinaryOp::And) {
                    pending.push((rhs, right));
                    pending.push((scope, left));
                } else {
                    conjuncts.push(Self::build(nodes, scope, index));
                }
            }
            // A later cheap predicate could hide the first error. Exclude
            // each fallible predicate from both neighboring sort ranges.
            for run in conjuncts.split_mut(|&cid| !nodes[cid].infallible) {
                run.sort_by_key(|&cid| nodes[cid].cost);
            }
            let adaptive = AdaptiveOrder::build(&conjuncts, nodes);
            let out = nodes.len();
            nodes.push(FilterNode {
                plan: Plan::And {
                    children: conjuncts,
                    adaptive,
                },
                infallible,
                cost: general(node.node_count),
            });
            return out;
        }
        if Self::logical(block, id, BinaryOp::Or).is_some() {
            let mut pending = vec![(block, id)];
            let mut disjuncts = Vec::new();
            while let Some((scope, index)) = pending.pop() {
                if let Some((left, rhs, right)) = Self::logical(scope, index, BinaryOp::Or) {
                    pending.push((rhs, right));
                    pending.push((scope, left));
                } else {
                    disjuncts.push(Self::build(nodes, scope, index));
                }
            }
            let adaptive = AdaptiveOrder::build(&disjuncts, nodes);
            let out = nodes.len();
            nodes.push(FilterNode {
                plan: Plan::Or {
                    children: disjuncts,
                    adaptive,
                },
                infallible,
                cost: general(node.node_count),
            });
            return out;
        }

        let arg = |i: usize| &block.nodes[node.inputs[i]];
        let column = |i| matches!(arg(i).op.as_ref(), Op::Column(_));
        let lit = |i| matches!(arg(i).op.as_ref(), Op::Literal(_));
        let direct = match node.op.as_ref() {
            Op::Binary(entry) => entry.op.is_comparison() || entry.op.is_distinct_comparison(),
            Op::Between { .. } | Op::IsNull(_) | Op::ShortPrefixIn(..) | Op::LiteralIn(_) => true,
            _ => false,
        };
        let values =
            if matches!(node.op.as_ref(), Op::Between { negated: false }) && lit(1) && lit(2) {
                schedule(block, &node.inputs[..1])
            } else if direct {
                schedule(block, &node.inputs)
            } else if block.outputs == [id] {
                block.clone()
            } else {
                schedule(block, &[id])
            };
        let cost = match node.op.as_ref() {
            Op::IsNull(_) if column(0) => 1,
            Op::Binary(_)
                if direct && (column(0) && (column(1) || lit(1)) || lit(0) && column(1)) =>
            {
                match arg(0).output_type {
                    DataType::Utf8 | DataType::Binary => 6,
                    DataType::Variant => general(node.node_count),
                    _ => 2,
                }
            }
            Op::Between { .. } if lit(1) && lit(2) => 2,
            Op::LiteralIn(set) => set.cost(),
            Op::ShortPrefixIn(..) => 4,
            Op::CompiledLike(_) => 10,
            Op::CompiledRegex(_) => 20,
            _ => general(node.node_count),
        };
        let compute_ops = values
            .nodes
            .iter()
            .filter(|n| {
                !matches!(
                    n.op.as_ref(),
                    Op::Column(_)
                        | Op::Literal(_)
                        | Op::LiteralIn(_)
                        | Op::ShortPrefixIn(_, _)
                        | Op::CompiledLike(_)
                        | Op::CompiledRegex(_)
                )
            })
            .count();
        let out = nodes.len();
        nodes.push(FilterNode {
            cost,
            infallible,
            plan: Plan::Leaf {
                source: block.clone(),
                id,
                values,
                compute_ops,
            },
        });
        out
    }

    pub fn eval_with_active(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        let mut rollback = EvalRollback::enter();
        let frame = Frame {
            udfs: None,
            batch,
            slots: None,
            preserve_dictionaries: false,
        };
        let borrowed = BorrowedAllocs::new(frame, &self.source.used_slots, active);
        let effective = resolve_active(batch, active)?;
        let out = self.eval_node(self.root, frame, effective.as_deref(), borrowed)?;
        drop(effective);
        settle_bytes(rollback.mark, owned_selection_bytes(&out, borrowed))?;
        rollback.disarm();
        Ok(out)
    }

    pub(crate) fn eval_frame(
        &self,
        frame: Frame<'_>,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        self.eval_node(
            self.root,
            frame,
            active,
            BorrowedAllocs::new(frame, &self.source.used_slots, active),
        )
    }

    #[stacksafe::stacksafe]
    fn eval_node(
        &self,
        filter_id: FilterId,
        frame: Frame<'_>,
        active: Option<&SelectivityVector>,
        borrowed: BorrowedAllocs<'_>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        let batch = frame.batch;
        let n = batch.num_rows;
        if let Some(mask) = active
            && mask.is_empty_selection()
        {
            return Ok(mask.clone());
        }
        if n == 0 {
            return Ok(SelectivityVector::all(0));
        }
        let bits = bitmap_bytes(n);
        let borrowed = borrowed.with_active(active);
        let mut rollback = EvalRollback::enter();
        let mark = rollback.mark;
        let out = match &self.nodes[filter_id].plan {
            Plan::And {
                children: conjuncts,
                adaptive,
            } => {
                let mut rows = active.cloned().unwrap_or_else(|| SelectivityVector::all(n));
                if let Some(adaptive) = adaptive {
                    let (seq, sample) = adaptive.begin_eval();
                    let mut order = Vec::with_capacity(conjuncts.len());
                    adaptive.snapshot_order(&mut order);
                    let clock = sample.then(goose_ir::GlobalContext::current);
                    for &arm in &order {
                        let conjunct = conjuncts[arm];
                        let before = rows.active_count() as u64;
                        let t0 = clock.as_ref().map(|c| c.monotonic_ns());
                        rows = self.eval_node(conjunct, frame, Some(&rows), borrowed)?;
                        if let (Some(c), Some(start)) = (clock.as_ref(), t0) {
                            let elapsed = c.monotonic_ns().saturating_sub(start);
                            let after = rows.active_count() as u64;
                            adaptive.record(arm, before, before.saturating_sub(after), elapsed);
                        }
                        settle_bytes(mark, owned_selection_bytes(&rows, borrowed))?;
                        if rows.is_empty_selection() {
                            break;
                        }
                    }
                    if sample {
                        adaptive.maybe_reorder(seq);
                    }
                } else {
                    for &conjunct in conjuncts {
                        rows = self.eval_node(conjunct, frame, Some(&rows), borrowed)?;
                        settle_bytes(mark, owned_selection_bytes(&rows, borrowed))?;
                        if rows.is_empty_selection() {
                            break;
                        }
                    }
                }
                rows
            }
            Plan::Or {
                children: disjuncts,
                adaptive,
            } => {
                let mut matched: Option<SelectivityVector> = None;
                let mut remaining = active.cloned().unwrap_or_else(|| SelectivityVector::all(n));
                let adaptive = adaptive.as_ref();
                let mut order = Vec::new();
                let (seq, sample) = if let Some(a) = adaptive {
                    a.snapshot_order(&mut order);
                    a.begin_eval()
                } else {
                    (0, false)
                };
                let clock = sample.then(goose_ir::GlobalContext::current);
                let total_arms = disjuncts.len();
                for pos in 0..total_arms {
                    if remaining.is_empty_selection() {
                        break;
                    }
                    let arm = order.get(pos).copied().unwrap_or(pos);
                    let disjunct = disjuncts[arm];
                    let before = remaining.active_count() as u64;
                    let t0 = clock.as_ref().map(|c| c.monotonic_ns());
                    let hits = self.eval_node(disjunct, frame, Some(&remaining), borrowed)?;
                    if let (Some(a), Some(c), Some(start)) = (adaptive, clock.as_ref(), t0) {
                        let elapsed = c.monotonic_ns().saturating_sub(start);
                        a.record(arm, before, hits.active_count() as u64, elapsed);
                    }
                    if hits.is_all_selected() {
                        matched = Some(hits);
                        break;
                    }
                    if hits.is_empty_selection() {
                        if matched.is_none() && pos + 1 == total_arms {
                            remaining = hits;
                        } else {
                            drop(hits);
                        }
                    } else {
                        if pos + 1 < total_arms {
                            remaining = selection(bits, || Ok(remaining.difference(&hits)))?;
                        } else {
                            // No later arm needs the old mask.
                            remaining = SelectivityVector::all(n);
                        }
                        settle_bytes(
                            mark,
                            pair_owned_selection_bytes(matched.as_ref(), &remaining, borrowed)
                                .saturating_add(owned_selection_bytes(&hits, borrowed)),
                        )?;
                        matched = Some(match matched {
                            None => hits,
                            Some(previous) => selection(bits, || Ok(previous.union(&hits)))?,
                        });
                    }
                    settle_bytes(
                        mark,
                        pair_owned_selection_bytes(matched.as_ref(), &remaining, borrowed),
                    )?;
                }
                if let Some(a) = adaptive
                    && sample
                {
                    a.maybe_reorder(seq);
                }
                match matched {
                    Some(matched) => matched,
                    None if remaining.is_empty_selection() => remaining,
                    None => empty(n)?,
                }
            }
            Plan::Leaf {
                source,
                id,
                values,
                compute_ops,
            } => {
                let node = &source.nodes[*id];
                if let Some(mask) = active
                    && should_compact_leaf(
                        node.active_safe,
                        *compute_ops,
                        values.used_slots.len(),
                        mask.active_count(),
                        n,
                    )
                {
                    let count = mask.active_count();
                    let _indices = admit(count.saturating_mul(size_of::<u32>()))?;
                    let mut rows = Vec::with_capacity(count);
                    for row in mask.iter_selected() {
                        rows.push(row as u32);
                    }
                    let cols: Vec<_> = values
                        .used_slots
                        .iter()
                        .map(|&slot| frame.index(slot))
                        .collect();
                    let compact = batch
                        .gather_selected(&cols, &rows)
                        .map_err(ExecError::from_vector)?;
                    let compact_frame = Frame {
                        udfs: frame.udfs,
                        batch: &compact,
                        slots: Some(&values.used_slots),
                        preserve_dictionaries: frame.preserve_dictionaries,
                    };
                    let selected = self.eval_node(
                        filter_id,
                        compact_frame,
                        None,
                        BorrowedAllocs::new(compact_frame, &values.used_slots, None),
                    )?;
                    drop(compact);
                    settle_bytes(mark, owned_selection_bytes(&selected, borrowed))?;
                    selection(bits, || {
                        let mut out = MutableBitmap::new_all_unset(n);
                        for row in selected.iter_selected() {
                            out.set(rows[row] as usize);
                        }
                        Ok(SelectivityVector::from_bitmap(out.freeze()))
                    })?
                } else {
                    let args = values.run(frame, active)?;
                    match node.op.as_ref() {
                        Op::Binary(entry)
                            if entry.op.is_distinct_comparison() || entry.op.is_comparison() =>
                        {
                            compare(&args[0], entry.op, &args[1], active)?
                        }
                        Op::Between { negated } => {
                            let input = &args[0];
                            if !*negated
                                && let (Op::Literal(lo), Op::Literal(hi)) = (
                                    source.nodes[node.inputs[1]].op.as_ref(),
                                    source.nodes[node.inputs[2]].op.as_ref(),
                                )
                            {
                                if let Vector::Constant(c) = input {
                                    let matched =
                                        goose_function::constant_matches_between(c, lo, hi)
                                            .map_err(ExecError::from_vector)?;
                                    scalar_selection(matched, n, active)?
                                } else {
                                    selection(bits, || {
                                        eval_between_selection(input, lo, hi, active)
                                            .map_err(ExecError::from_vector)
                                    })?
                                }
                            } else if *negated {
                                let below = compare(input, BinaryOp::Lt, &args[1], active)?;
                                let above = compare(input, BinaryOp::Gt, &args[2], active)?;
                                if below.is_empty_selection() || above.is_all_selected() {
                                    above
                                } else if above.is_empty_selection() || below.is_all_selected() {
                                    below
                                } else {
                                    selection(bits, || Ok(below.union(&above)))?
                                }
                            } else {
                                let lower = compare(input, BinaryOp::GtEq, &args[1], active)?;
                                if lower.is_empty_selection() {
                                    lower
                                } else {
                                    compare(input, BinaryOp::LtEq, &args[2], Some(&lower))?
                                }
                            }
                        }
                        Op::IsNull(negated) => null_selection(&args[0], *negated, active)?,
                        Op::LiteralIn(set) if matches!(&args[0], Vector::Constant(_)) => {
                            scalar_selection(set.probe(&args[0], 0) == Some(true), n, active)?
                        }
                        Op::LiteralIn(set) => selection(set.filter_workspace(&args[0]), || {
                            Ok(set.eval_filter(&args[0], active))
                        })?,
                        Op::ShortPrefixIn(prefix, fallback) => {
                            let mut scratch = admit(bits)?;
                            if let Some(sel) =
                                prefix.eval_filter_input(frame.column(prefix.slot), active)
                            {
                                scratch.transfer_to_scope();
                                sel
                            } else {
                                drop(scratch);
                                boolean_selection(&fallback.value(frame, active)?, active)?
                            }
                        }
                        _ => boolean_selection(&args[0], active)?,
                    }
                }
            }
        };
        settle_bytes(mark, owned_selection_bytes(&out, borrowed))?;
        rollback.disarm();
        Ok(out)
    }
}
