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

//! Hypergraph conflict-rule join enumeration for mixed `Inner`, `Left`, `Right`,
//! `LeftSemi`, and `LeftAnti` join trees.
//!
//! Uses Total Eligibility Sets (TES) derived from operator conflict rules so
//! valid associativity and left-asscom reorderings (e.g. pushing selective
//! inner/semi/anti joins below outer joins, or reassociating null-rejecting
//! outer-join chains) are cost-optimized without violating null-padding or
//! duplicate multiplicity semantics.

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::join_condition;
use goose_ir::stats::CardinalityEstimate;
use goose_ir::stats::RowEstimate;
use goose_ir::stats::combine_conjunctive_selectivities;
use goose_ir::stats::estimate_join_cardinality_with_ndvs;
use goose_ir::stats::estimate_predicate_selectivity;

use crate::rules::join_reorder::Context;
use crate::rules::join_reorder::JoinCostModel;
use crate::rules::join_reorder::join_domain;
use crate::rules::join_reorder::split_reorder_condition;

const MAX_HYPERGRAPH_LEAVES: usize = 12;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum HyperOp {
    Inner,
    Left,
    LeftSemi,
    LeftAnti,
}

impl HyperOp {
    fn to_join_type(self) -> JoinType {
        match self {
            Self::Inner => JoinType::Inner,
            Self::Left => JoinType::Left,
            Self::LeftSemi => JoinType::LeftSemi,
            Self::LeftAnti => JoinType::LeftAnti,
        }
    }

    fn drops_right_columns(self) -> bool {
        matches!(self, Self::LeftSemi | Self::LeftAnti)
    }
}

struct CollectedOp {
    kind: HyperOp,
    /// Leaf bitmask of original left subtree (after normalizing `Right` -> `Left`).
    left_leaves: usize,
    /// Leaf bitmask of original right subtree.
    right_leaves: usize,
    /// Direct descendant operator indices inside original left/right subtrees.
    left_ops: Vec<usize>,
    right_ops: Vec<usize>,
    /// Original equality pairs (oriented `left_expr` in `left_leaves`, `right_expr` in
    /// `right_leaves`).
    equi: Vec<(Expr, Expr)>,
    /// Residual non-equi predicate belonging to this operator.
    residual: Option<Expr>,
    /// Full original condition expression (for null-rejection and visibility checks).
    raw_condition: Option<Expr>,
    /// Syntactic eligibility set (leaf bitmask referenced by `raw_condition`).
    ses: usize,
    /// Total eligibility set on left side.
    left_tes: usize,
    /// Total eligibility set on right side.
    right_tes: usize,
}

struct HyperTree<'a> {
    leaves: Vec<&'a LogicalPlan>,
    ops: Vec<CollectedOp>,
    has_non_inner: bool,
}

fn collect_tree<'a>(
    plan: &'a LogicalPlan,
    tree: &mut HyperTree<'a>,
) -> Option<(usize, Vec<usize>)> {
    if tree.leaves.len() > MAX_HYPERGRAPH_LEAVES {
        return None;
    }
    let LogicalPlan::Join {
        left,
        right,
        kind: JoinKind::Regular(jt),
        condition,
        ..
    } = plan
    else {
        let idx = tree.leaves.len();
        if idx >= MAX_HYPERGRAPH_LEAVES {
            return None;
        }
        tree.leaves.push(plan);
        return Some((1usize << idx, Vec::new()));
    };

    let (op, norm_left, norm_right, swapped) = match jt {
        JoinType::Inner | JoinType::Cross => (HyperOp::Inner, left.as_ref(), right.as_ref(), false),
        JoinType::Left => {
            tree.has_non_inner = true;
            (HyperOp::Left, left.as_ref(), right.as_ref(), false)
        }
        JoinType::Right => {
            tree.has_non_inner = true;
            (HyperOp::Left, right.as_ref(), left.as_ref(), true)
        }
        JoinType::LeftSemi => {
            tree.has_non_inner = true;
            (HyperOp::LeftSemi, left.as_ref(), right.as_ref(), false)
        }
        JoinType::LeftAnti => {
            tree.has_non_inner = true;
            (HyperOp::LeftAnti, left.as_ref(), right.as_ref(), false)
        }
        _ => {
            // Treat Full, RightSemi, Single, LeftMark, etc. as opaque leaves.
            let idx = tree.leaves.len();
            if idx >= MAX_HYPERGRAPH_LEAVES {
                return None;
            }
            tree.leaves.push(plan);
            return Some((1usize << idx, Vec::new()));
        }
    };

    // Only flatten operators with deterministic, infallible conditions so reordering never
    // introduces/hides errors or changes volatile sampling cardinality.
    if let Some(cond) = condition
        && (!cond.is_infallible() || !cond.is_deterministic_scalar())
    {
        let idx = tree.leaves.len();
        if idx >= MAX_HYPERGRAPH_LEAVES {
            return None;
        }
        tree.leaves.push(plan);
        return Some((1usize << idx, Vec::new()));
    }

    let (left_leaves, left_ops) = collect_tree(norm_left, tree)?;
    let (right_leaves, right_ops) = collect_tree(norm_right, tree)?;
    if tree.leaves.len() > MAX_HYPERGRAPH_LEAVES {
        return None;
    }

    let ls = norm_left.schema_ref();
    let rs = norm_right.schema_ref();
    let (orig_ls, orig_rs) = if swapped {
        (rs.as_ref(), ls.as_ref())
    } else {
        (ls.as_ref(), rs.as_ref())
    };
    let (raw_on, residual) = split_reorder_condition(condition.as_ref(), orig_ls, orig_rs);
    let equi = if swapped {
        raw_on.into_iter().map(|(l, r)| (r, l)).collect()
    } else {
        raw_on
    };

    let op_idx = tree.ops.len();
    tree.ops.push(CollectedOp {
        kind: op,
        left_leaves,
        right_leaves,
        left_ops: left_ops.clone(),
        right_ops: right_ops.clone(),
        equi,
        residual,
        raw_condition: condition.clone(),
        ses: 0,
        left_tes: 0,
        right_tes: 0,
    });

    let mut all_ops = left_ops;
    all_ops.extend(right_ops);
    all_ops.push(op_idx);
    Some((left_leaves | right_leaves, all_ops))
}

fn expr_leaf_mask(expr: &Expr, owners: &HashMap<ColumnId, usize>) -> Option<usize> {
    let mut ids = HashSet::new();
    expr.referenced_column_ids(&mut ids);
    let mut mask = 0usize;
    for id in ids {
        let &leaf = owners.get(&id)?;
        mask |= 1usize << leaf;
    }
    Some(mask)
}

fn expr_references_mask(
    expr: &Expr,
    target_mask: usize,
    owners: &HashMap<ColumnId, usize>,
) -> bool {
    let mut ids = HashSet::new();
    expr.referenced_column_ids(&mut ids);
    ids.iter().any(|id| {
        owners
            .get(id)
            .is_some_and(|&leaf| target_mask & (1usize << leaf) != 0)
    })
}

fn compute_tes(ops: &mut [CollectedOp], owners: &HashMap<ColumnId, usize>) -> bool {
    // Initialize syntactic eligibility sets (SES) and baseline TES.
    for op in ops.iter_mut() {
        let ses = match &op.raw_condition {
            Some(cond) => match expr_leaf_mask(cond, owners) {
                Some(m) => m,
                None => return false,
            },
            None => 0,
        };
        op.ses = ses;
        let ses_l = ses & op.left_leaves;
        let ses_r = ses & op.right_leaves;
        if ses_l == 0 || ses_r == 0 {
            // Degenerate / cross condition: anchor to full child subtrees so it never floats.
            op.left_tes = op.left_leaves;
            op.right_tes = op.right_leaves;
        } else {
            op.left_tes = ses_l;
            op.right_tes = if op.kind == HyperOp::Inner {
                ses_r
            } else {
                // Non-inner operators (`Left`, `LeftSemi`, `LeftAnti`) must wait for every
                // operator inside their non-preserved right subtree to complete first.
                op.right_leaves
            };
        }
    }

    // Apply algebraic conflict rules to fixpoint.
    for a in 0..ops.len() {
        let a_kind = ops[a].kind;
        let a_cond = ops[a].raw_condition.clone();
        let left_desc = ops[a].left_ops.clone();
        let right_desc = ops[a].right_ops.clone();

        loop {
            let prev_l = ops[a].left_tes;
            let prev_r = ops[a].right_tes;

            for &b in &left_desc {
                let b_kind = ops[b].kind;
                let b_left = ops[b].left_leaves;
                let b_right = ops[b].right_leaves;
                if ops[a].left_tes & b_right != 0 {
                    // Check L-Assoc: `(A op_b B) op_a C == A op_b (B op_a C)`.
                    // Valid for `op_b == Inner`, or `(Left, Left)` when `p_a` rejects NULLs on `B`.
                    let l_assoc_ok = match (b_kind, a_kind) {
                        (HyperOp::Inner, _) => true,
                        (HyperOp::Left, HyperOp::Left) => a_cond.as_ref().is_some_and(|c| {
                            crate::support::outer::rejects(c, &|e| {
                                expr_references_mask(e, b_right, owners)
                            })
                        }),
                        _ => false,
                    };
                    if !l_assoc_ok {
                        ops[a].left_tes |= b_left | b_right;
                    }
                }
            }

            if a_kind == HyperOp::Inner {
                for &b in &right_desc {
                    let b_kind = ops[b].kind;
                    let b_left = ops[b].left_leaves;
                    let b_right = ops[b].right_leaves;
                    if ops[a].right_tes & b_right != 0 && b_kind != HyperOp::Inner {
                        // Commuted `(B op_b C) Inner A`: only `op_b == Inner` allows pushing
                        // `Inner` past `op_b` into `R(op_b)`.
                        ops[a].right_tes |= b_left | b_right;
                    }
                }
            }

            if ops[a].left_tes == prev_l && ops[a].right_tes == prev_r {
                break;
            }
        }
    }

    true
}

#[derive(Clone)]
struct DpEntry {
    cost: f64,
    rows: CardinalityEstimate,
    row_bytes: usize,
    emitted_ops: u16,
    visible_leaves: usize,
    hash_keys: Vec<ColumnId>,
    split: DpSplit,
}

#[derive(Clone)]
enum DpSplit {
    Leaf(usize),
    Join {
        left: usize,
        right: usize,
        kind: HyperOp,
        op_indices: Vec<usize>,
    },
}

fn equi_key_column_ids(
    left_mask: usize,
    op_indices: &[usize],
    ops: &[CollectedOp],
    owners: &HashMap<ColumnId, usize>,
) -> (Vec<ColumnId>, Vec<ColumnId>) {
    let mut left_ids = Vec::new();
    let mut right_ids = Vec::new();
    for &idx in op_indices {
        for (le, re) in &ops[idx].equi {
            let l_in_left =
                expr_leaf_mask(le, owners).is_some_and(|m| m != 0 && (left_mask & m) == m);
            let (l_expr, r_expr) = if l_in_left { (le, re) } else { (re, le) };
            if let Expr::Column { id, .. } = l_expr
                && id.is_bound()
                && !left_ids.contains(id)
            {
                left_ids.push(*id);
            }
            if let Expr::Column { id, .. } = r_expr
                && id.is_bound()
                && !right_ids.contains(id)
            {
                right_ids.push(*id);
            }
        }
    }
    (left_ids, right_ids)
}

struct ExchangeInput<'a> {
    rows: f64,
    width: usize,
    hash_keys: &'a [ColumnId],
    join_keys: &'a [ColumnId],
}

fn step_exchange_bytes(
    left: ExchangeInput<'_>,
    right: ExchangeInput<'_>,
    kind: HyperOp,
    pool: crate::rules::join_reorder::JoinReorder,
) -> (u64, Vec<ColumnId>) {
    if pool.workers <= 1 {
        return (0, Vec::new());
    }
    let l_bytes = (left.rows * left.width as f64).ceil() as u64;
    let r_bytes = (right.rows * right.width as f64).ceil() as u64;
    let l_aligned = !left.hash_keys.is_empty()
        && !left.join_keys.is_empty()
        && left.join_keys.iter().any(|k| left.hash_keys.contains(k));
    let r_aligned = !right.hash_keys.is_empty()
        && !right.join_keys.is_empty()
        && right.join_keys.iter().any(|k| right.hash_keys.contains(k));
    let (strategy, cost) = pool.choose_exchange(
        l_bytes,
        r_bytes,
        l_aligned,
        r_aligned,
        kind == HyperOp::Inner,
        false,
    );
    let out_keys = match strategy {
        crate::rules::join_reorder::ExchangeStrategy::BroadcastRight => left.hash_keys.to_vec(),
        crate::rules::join_reorder::ExchangeStrategy::BroadcastLeft => right.hash_keys.to_vec(),
        crate::rules::join_reorder::ExchangeStrategy::Repartition => {
            if kind == HyperOp::Inner {
                let mut keys = left.join_keys.to_vec();
                for k in right.join_keys {
                    if !keys.contains(k) {
                        keys.push(*k);
                    }
                }
                keys
            } else {
                left.join_keys.to_vec()
            }
        }
    };
    (cost, out_keys)
}

struct HyperCostCtx<'a, 'c, 'p, 'q> {
    ops: &'a [CollectedOp],
    leaves: &'a [&'p LogicalPlan],
    leaf_ests: &'a [CardinalityEstimate],
    leaf_widths: &'a [usize],
    owners: &'a HashMap<ColumnId, usize>,
    cx: Context<'c>,
    cte_plans: &'a HashMap<u64, &'q LogicalPlan>,
    cost_model: JoinCostModel,
}

fn estimate_step(
    left_rows: CardinalityEstimate,
    right_rows: CardinalityEstimate,
    kind: HyperOp,
    op_indices: &[usize],
    cost_ctx: &HyperCostCtx<'_, '_, '_, '_>,
) -> CardinalityEstimate {
    let mut ndvs = Vec::new();
    let mut residual_sels = Vec::new();
    for &idx in op_indices {
        let op = &cost_ctx.ops[idx];
        for (le, re) in &op.equi {
            let l_ndv = expr_leaf_mask(le, cost_ctx.owners)
                .filter(|m| m.is_power_of_two())
                .and_then(|m| {
                    let leaf_i = m.trailing_zeros() as usize;
                    join_domain(
                        cost_ctx.leaves[leaf_i],
                        le,
                        cost_ctx.cx.stats,
                        cost_ctx.cte_plans,
                    )
                });
            let r_ndv = expr_leaf_mask(re, cost_ctx.owners)
                .filter(|m| m.is_power_of_two())
                .and_then(|m| {
                    let leaf_i = m.trailing_zeros() as usize;
                    join_domain(
                        cost_ctx.leaves[leaf_i],
                        re,
                        cost_ctx.cx.stats,
                        cost_ctx.cte_plans,
                    )
                });
            ndvs.push((l_ndv, r_ndv));
        }
        if let Some(res) = &op.residual {
            residual_sels.push(estimate_predicate_selectivity(res));
        }
    }
    let mut est = estimate_join_cardinality_with_ndvs(
        left_rows,
        right_rows,
        kind.to_join_type(),
        ndvs.len(),
        &ndvs,
        None,
    );
    if !residual_sels.is_empty() {
        let sel = combine_conjunctive_selectivities(&mut residual_sels);
        est.est_rows = match kind {
            HyperOp::Left => (est.est_rows * sel).max(left_rows.est_rows),
            HyperOp::LeftAnti => {
                // Residual on anti-join lowers match probability, keeping at least as many left
                // rows.
                est.est_rows.min(left_rows.est_rows).max(1.0)
            }
            HyperOp::Inner | HyperOp::LeftSemi => (est.est_rows * sel).max(1.0),
        };
    }
    est
}

fn evaluate_original_cost(
    root_op: usize,
    cost_ctx: &HyperCostCtx<'_, '_, '_, '_>,
) -> (f64, CardinalityEstimate, usize) {
    fn eval_subtree(
        mask: usize,
        desc_ops: &[usize],
        cost_ctx: &HyperCostCtx<'_, '_, '_, '_>,
    ) -> (f64, CardinalityEstimate, usize, Vec<ColumnId>) {
        if mask.is_power_of_two() {
            let i = mask.trailing_zeros() as usize;
            return (
                0.0,
                cost_ctx.leaf_ests[i],
                cost_ctx.leaf_widths[i],
                Vec::new(),
            );
        }
        let op_idx = *desc_ops.last().expect("non-leaf subtree has root op");
        let op = &cost_ctx.ops[op_idx];
        let (lc, lr, lw, lk) = eval_subtree(op.left_leaves, &op.left_ops, cost_ctx);
        let (rc, rr, rw, rk) = eval_subtree(op.right_leaves, &op.right_ops, cost_ctx);
        let out_rows = estimate_step(lr, rr, op.kind, &[op_idx], cost_ctx);
        let out_width = if op.kind.drops_right_columns() {
            lw
        } else {
            lw.saturating_add(rw)
        };
        let (ljk, rjk) =
            equi_key_column_ids(op.left_leaves, &[op_idx], cost_ctx.ops, cost_ctx.owners);
        let (net, out_keys) = step_exchange_bytes(
            ExchangeInput {
                rows: lr.est_rows,
                width: lw,
                hash_keys: &lk,
                join_keys: &ljk,
            },
            ExchangeInput {
                rows: rr.est_rows,
                width: rw,
                hash_keys: &rk,
                join_keys: &rjk,
            },
            op.kind,
            cost_ctx.cx.pool,
        );
        let step_cost = cost_ctx.cost_model.estimate_step_cost(
            lr.est_rows,
            rr.est_rows,
            rw,
            out_rows.est_rows,
            out_width,
            net,
        );
        (lc + rc + step_cost, out_rows, out_width, out_keys)
    }

    let full_mask = cost_ctx.ops[root_op].left_leaves | cost_ctx.ops[root_op].right_leaves;
    let mut all_ops = cost_ctx.ops[root_op].left_ops.clone();
    all_ops.extend_from_slice(&cost_ctx.ops[root_op].right_ops);
    all_ops.push(root_op);
    let (cost, rows, width, _) = eval_subtree(full_mask, &all_ops, cost_ctx);
    (cost, rows, width)
}

fn build_dp_plan(
    mask: usize,
    dp: &[Option<DpEntry>],
    leaf_plans: &mut [Option<LogicalPlan>],
    ops: &[CollectedOp],
    owners: &HashMap<ColumnId, usize>,
) -> LogicalPlan {
    let entry = dp[mask].as_ref().expect("winning DP mask must exist");
    match &entry.split {
        DpSplit::Leaf(i) => leaf_plans[*i].take().expect("leaf used once"),
        DpSplit::Join {
            left,
            right,
            kind,
            op_indices,
        } => {
            let left_plan = build_dp_plan(*left, dp, leaf_plans, ops, owners);
            let right_plan = build_dp_plan(*right, dp, leaf_plans, ops, owners);
            let ls = left_plan.schema();
            let rs = right_plan.schema();

            let mut on = Vec::new();
            let mut residuals = Vec::new();
            for &idx in op_indices {
                let op = &ops[idx];
                for (le, re) in &op.equi {
                    let le_in_left =
                        expr_leaf_mask(le, owners).is_some_and(|m| m != 0 && (*left & m) == m);
                    if le_in_left {
                        on.push((le.clone(), re.clone()));
                    } else {
                        on.push((re.clone(), le.clone()));
                    }
                }
                if let Some(res) = &op.residual {
                    residuals.push(res.clone());
                }
            }

            let join_type = kind.to_join_type();
            let schema = Schema::new(join_type.output_columns(
                ls.fields,
                rs.fields.iter().cloned(),
                |f| f.nullable = true,
            ));
            let condition = if on.is_empty() {
                combine_conjunction(residuals)
            } else {
                join_condition(on, combine_conjunction(residuals))
            };
            LogicalPlan::Join {
                left: Box::new(left_plan),
                right: Box::new(right_plan),
                kind: JoinKind::Regular(if join_type == JoinType::Inner && condition.is_none() {
                    JoinType::Cross
                } else {
                    join_type
                }),
                condition,
                schema,
            }
        }
    }
}

/// Attempt conflict-rule hypergraph reordering on a join tree that contains at least
/// one `Left`, `Right`, `LeftSemi`, or `LeftAnti` join alongside other joins (`3..=12` leaves).
///
/// Returns `Ok(Some(reordered_plan))` only when a strictly lower-cost, semantically equivalent
/// join tree is found; otherwise returns `Ok(None)` so the caller retains existing behavior.
pub(crate) fn try_reorder_hypergraph(
    orig_plan: &LogicalPlan,
    cx: Context<'_>,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
) -> Result<Option<LogicalPlan>, IrError> {
    if cx.admission {
        return Ok(None);
    }

    let mut tree = HyperTree {
        leaves: Vec::new(),
        ops: Vec::new(),
        has_non_inner: false,
    };
    let Some((full_mask, all_ops)) = collect_tree(orig_plan, &mut tree) else {
        return Ok(None);
    };
    let n = tree.leaves.len();
    if !tree.has_non_inner || !(3..=MAX_HYPERGRAPH_LEAVES).contains(&n) || tree.ops.len() > 15 {
        return Ok(None);
    }

    // Require pairwise-disjoint bound ColumnIds across all leaves.
    let mut owners = HashMap::new();
    for (i, leaf) in tree.leaves.iter().enumerate() {
        for field in &leaf.schema_ref().fields {
            let id = field.column_id();
            if !id.is_bound() || owners.insert(id, i).is_some() {
                return Ok(None);
            }
        }
    }

    if !compute_tes(&mut tree.ops, &owners) {
        return Ok(None);
    }

    let leaf_ests: Vec<CardinalityEstimate> = tree
        .leaves
        .iter()
        .map(|leaf| cx.estimate(leaf, cte_plans, cte_ests).cardinality())
        .collect();
    let leaf_widths: Vec<usize> = tree
        .leaves
        .iter()
        .map(|leaf| leaf.schema_ref().nominal_row_bytes().max(1))
        .collect();
    let cost_model = JoinCostModel::default();

    let cost_ctx = HyperCostCtx {
        ops: &tree.ops,
        leaves: &tree.leaves,
        leaf_ests: &leaf_ests,
        leaf_widths: &leaf_widths,
        owners: &owners,
        cx,
        cte_plans,
        cost_model,
    };
    let root_op = *all_ops.last().expect("tree has at least 2 ops");
    let (orig_cost, _, _) = evaluate_original_cost(root_op, &cost_ctx);

    let size = 1usize << n;
    let all_ops_mask: u16 = ((1u32 << tree.ops.len()) - 1) as u16;
    let mut dp: Vec<Option<DpEntry>> = vec![None; size];

    for i in 0..n {
        let bit = 1usize << i;
        dp[bit] = Some(DpEntry {
            cost: 0.0,
            rows: leaf_ests[i],
            row_bytes: leaf_widths[i],
            emitted_ops: 0,
            visible_leaves: bit,
            hash_keys: Vec::new(),
            split: DpSplit::Leaf(i),
        });
    }

    let root_left_mask = tree.ops[root_op].left_leaves;
    let root_right_mask = tree.ops[root_op].right_leaves;
    let mut best_same_root_cost = orig_cost;

    let mut crossing = Vec::with_capacity(tree.ops.len());
    for mask in 1..size {
        if mask.is_power_of_two() {
            continue;
        }
        let mut best: Option<DpEntry> = None;

        // Enumerate all non-empty proper submasks `s1` of `mask`.
        let mut s1 = (mask - 1) & mask;
        while s1 != 0 {
            let s2 = mask ^ s1;
            if let (Some(e1), Some(e2)) = (&dp[s1], &dp[s2])
                && (e1.emitted_ops & e2.emitted_ops) == 0
            {
                let done_ops = e1.emitted_ops | e2.emitted_ops;
                crossing.clear();
                let mut skipped_internal = false;
                for (k, op) in tree.ops.iter().enumerate() {
                    if done_ops & (1u16 << k) != 0 {
                        continue;
                    }
                    let req = op.left_tes | op.right_tes;
                    if (req & mask) != req {
                        continue;
                    }
                    let touches_s1 = (req & s1) != 0;
                    let touches_s2 = (req & s2) != 0;
                    if touches_s1 && touches_s2 {
                        crossing.push(k);
                    } else {
                        // An unapplied operator is already completely inside `s1` or `s2`,
                        // meaning that child skipped applying an eligible operator.
                        skipped_internal = true;
                        break;
                    }
                }

                if !skipped_internal && !crossing.is_empty() {
                    let all_inner = crossing.iter().all(|&k| tree.ops[k].kind == HyperOp::Inner);
                    let visible_both = e1.visible_leaves | e2.visible_leaves;

                    let valid_kind = if all_inner {
                        let ok = crossing.iter().all(|&k| {
                            let op = &tree.ops[k];
                            let oriented = ((op.left_tes & s1) == op.left_tes
                                && (op.right_tes & s2) == op.right_tes)
                                || ((op.left_tes & s2) == op.left_tes
                                    && (op.right_tes & s1) == op.right_tes);
                            oriented && (op.ses & visible_both) == op.ses
                        });
                        ok.then_some(HyperOp::Inner)
                    } else if crossing.len() == 1 {
                        let op = &tree.ops[crossing[0]];
                        let oriented = (op.left_tes & s1) == op.left_tes
                            && (op.right_tes & s2) == op.right_tes;
                        let right_exact = !op.kind.drops_right_columns() || s2 == op.right_leaves;
                        let visible_ok = (op.ses & visible_both) == op.ses;
                        (oriented && right_exact && visible_ok).then_some(op.kind)
                    } else {
                        None
                    };

                    if let Some(kind) = valid_kind {
                        let out_rows = estimate_step(e1.rows, e2.rows, kind, &crossing, &cost_ctx);
                        let row_bytes = if kind.drops_right_columns() {
                            e1.row_bytes
                        } else {
                            e1.row_bytes.saturating_add(e2.row_bytes)
                        };
                        let (ljk, rjk) = equi_key_column_ids(s1, &crossing, &tree.ops, &owners);
                        let (net, hash_keys) = step_exchange_bytes(
                            ExchangeInput {
                                rows: e1.rows.est_rows,
                                width: e1.row_bytes,
                                hash_keys: &e1.hash_keys,
                                join_keys: &ljk,
                            },
                            ExchangeInput {
                                rows: e2.rows.est_rows,
                                width: e2.row_bytes,
                                hash_keys: &e2.hash_keys,
                                join_keys: &rjk,
                            },
                            kind,
                            cx.pool,
                        );
                        let step_cost = cost_model.estimate_step_cost(
                            e1.rows.est_rows,
                            e2.rows.est_rows,
                            e2.row_bytes,
                            out_rows.est_rows,
                            row_bytes,
                            net,
                        );
                        let total_cost = e1.cost + e2.cost + step_cost;
                        if mask == full_mask
                            && ((s1 == root_left_mask && s2 == root_right_mask)
                                || (s1 == root_right_mask && s2 == root_left_mask))
                        {
                            best_same_root_cost = best_same_root_cost.min(total_cost);
                        }
                        let crossing_bits = crossing.iter().fold(0u16, |acc, &k| acc | (1u16 << k));
                        let visible_leaves = if kind.drops_right_columns() {
                            e1.visible_leaves
                        } else {
                            visible_both
                        };
                        if best.as_ref().is_none_or(|b| total_cost < b.cost) {
                            best = Some(DpEntry {
                                cost: total_cost,
                                rows: out_rows,
                                row_bytes,
                                emitted_ops: done_ops | crossing_bits,
                                visible_leaves,
                                hash_keys,
                                split: DpSplit::Join {
                                    left: s1,
                                    right: s2,
                                    kind,
                                    op_indices: crossing.clone(),
                                },
                            });
                        }
                    }
                }
            }
            s1 = (s1 - 1) & mask;
        }

        dp[mask] = best;
    }

    let Some(winner) = dp[full_mask].as_ref() else {
        return Ok(None);
    };
    // Only apply hypergraph reordering when it crosses a non-inner operator boundary for a
    // meaningful cost reduction; when the root split stays unchanged or tied, let the caller's
    // partitioned inner-join rebuilder handle child subtrees with full distributed desired-key
    // propagation.
    let same_non_inner_root = tree.ops[root_op].kind != HyperOp::Inner
        && matches!(
            &winner.split,
            DpSplit::Join { left, right, .. }
                if (*left == root_left_mask && *right == root_right_mask)
                    || (*left == root_right_mask && *right == root_left_mask)
        );
    if winner.emitted_ops != all_ops_mask
        || same_non_inner_root
        || winner.cost >= best_same_root_cost * 0.95
    {
        return Ok(None);
    }

    // Recursively optimize each opaque leaf subplan before assembling the new join tree.
    let mut leaf_plans: Vec<Option<LogicalPlan>> = tree
        .leaves
        .iter()
        .map(|leaf| {
            crate::rules::join_reorder::reorder((*leaf).clone(), cx, cte_plans, cte_ests, &[])
                .map(|r| Some(r.data))
        })
        .collect::<Result<_, _>>()?;

    let built = build_dp_plan(full_mask, &dp, &mut leaf_plans, &tree.ops, &owners);
    let orig_schema = orig_plan.schema();
    if built == *orig_plan {
        return Ok(None);
    }

    let result = if built.schema() == orig_schema {
        built
    } else {
        // Verify every original output field is still present in `built.schema()`.
        let built_schema = built.schema();
        let mut exprs = Vec::with_capacity(orig_schema.len());
        for f in &orig_schema.fields {
            let Some(idx) = built_schema.index_of_id(f.column_id()) else {
                return Ok(None);
            };
            exprs.push(col_ref(built_schema.field(idx)));
        }
        LogicalPlan::Project {
            input: Box::new(built),
            exprs,
            schema: orig_schema,
        }
    };

    if result == *orig_plan {
        return Ok(None);
    }
    Ok(Some(result))
}
