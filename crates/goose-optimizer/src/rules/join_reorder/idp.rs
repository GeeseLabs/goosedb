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

//! Adaptive GOO + Iterative Dynamic Programming (IDP) join ordering for large
//! connected components (`> 12` tables), preserving bushy join shapes, NDV
//! fanout pricing, cross-table residual selectivities, and distributed
//! `HashLayout` / exchange cost awareness.

use std::collections::HashMap;

use goose_ir::LogicalPlan;
use goose_ir::stats::RowEstimate;
use goose_ir::stats::combine_conjunctive_selectivities;

use super::Context;
use super::EquiEdge;
use super::JoinTree;
use super::PairPricing;
use super::join_step_work;
use super::partitioned;
use super::price_join_pairs;
use super::price_subsets_with_residuals;
use crate::cardinality::CardinalityEstimate;

/// Maximum active nodes handled by the bitmask IDP loop (`u64` bitmask).
const MAX_IDP_LEAVES: usize = 64;
/// Exact DP handoff threshold once contraction shrinks the active graph.
const FINAL_EXACT_DP_LIMIT: usize = 10;
/// Cap on connected subsets enumerated per IDP iteration so dense graphs remain fast.
const MAX_CONNECTED_SUBSETS: usize = 2_048;

struct ActiveNode {
    tree: JoinTree,
    est: CardinalityEstimate,
    orig_mask: u64,
    row_bytes: usize,
}

#[derive(Clone)]
struct IdpEntry {
    cost: f64,
    rows: f64,
    row_bytes: usize,
    left: u64,
    right: u64,
}

fn estimate_subset_rows(
    mask: u64,
    active: &[ActiveNode],
    orig_ests: &[CardinalityEstimate],
    orig_edges: &[EquiEdge],
    pricing: &PairPricing,
    orig_residuals: &[(u64, f64)],
) -> f64 {
    let mut orig_union = 0u64;
    let mut cur = mask;
    while cur != 0 {
        let i = cur.trailing_zeros() as usize;
        orig_union |= active[i].orig_mask;
        cur &= cur - 1;
    }

    let mut base = 1.0_f64;
    let mut sel = 1.0_f64;
    let mut u = orig_union;
    while u != 0 {
        let i = u.trailing_zeros() as usize;
        let est = orig_ests[i];
        base = base.max(est.base_rows);
        sel *= (est.est_rows / est.base_rows.max(1.0)).clamp(1e-6, 1.0);
        u &= u - 1;
    }

    let leaf_count = orig_union.count_ones() as usize;
    let internal = orig_edges
        .iter()
        .filter(|e| {
            orig_union & (1u64 << e.left_leaf) != 0 && orig_union & (1u64 << e.right_leaf) != 0
        })
        .count();
    let extra = internal.saturating_sub(leaf_count.saturating_sub(1));

    for pf in &pricing.factors {
        let pair_mask = (1u64 << pf.edge.left_leaf) | (1u64 << pf.edge.right_leaf);
        if (orig_union & pair_mask) == pair_mask {
            sel *= pf.factor;
        }
    }

    let mut res_sels: Vec<f64> = orig_residuals
        .iter()
        .filter(|&&(rmask, _)| rmask != 0 && (orig_union & rmask) == rmask)
        .map(|&(_, s)| s)
        .collect();
    let residual_factor = if res_sels.is_empty() {
        1.0
    } else {
        combine_conjunctive_selectivities(&mut res_sels)
    };

    let point =
        (base * sel * crate::cardinality::extra_key_selectivity(extra) * residual_factor).max(1.0);

    // Respect high-risk fanout estimates when pricing unknown M:N joins.
    pricing.risks.iter().fold(point, |largest, risk| {
        let pair_mask = risk.pair as u64;
        if (orig_union & pair_mask) == pair_mask {
            largest.max(goose_ir::stats::cardinality::price_join_uncertainty(
                point,
                std::iter::once(risk.estimate),
            ))
        } else {
            largest
        }
    })
}

fn enumerate_connected_subsets(adj: &[u64], max_k: usize) -> Vec<Vec<u64>> {
    let n = adj.len();
    let mut by_size: Vec<Vec<u64>> = vec![Vec::new(); max_k + 1];
    for i in 0..n {
        by_size[1].push(1u64 << i);
    }

    let mut total_emitted = 0usize;
    let mut seen: std::collections::HashSet<u64> = std::collections::HashSet::new();
    for size in 2..=max_k {
        seen.clear();
        let (head, tail) = by_size.split_at_mut(size);
        let prev = &head[size - 1];
        let cur = &mut tail[0];
        for &subset in prev {
            // Compute neighborhood of `subset`.
            let mut neigh = 0u64;
            let mut s = subset;
            while s != 0 {
                let u = s.trailing_zeros() as usize;
                neigh |= adj[u];
                s &= s - 1;
            }
            neigh &= !subset;
            while neigh != 0 {
                let v = neigh.trailing_zeros() as usize;
                neigh &= neigh - 1;
                let next = subset | (1u64 << v);
                if seen.insert(next) {
                    cur.push(next);
                    total_emitted += 1;
                    if total_emitted >= MAX_CONNECTED_SUBSETS {
                        return by_size;
                    }
                }
            }
        }
        if cur.is_empty() {
            break;
        }
    }
    by_size
}

fn build_idp_subtree(
    mask: u64,
    dp: &HashMap<u64, IdpEntry>,
    active_trees: &mut [Option<JoinTree>],
) -> JoinTree {
    if mask.is_power_of_two() {
        let i = mask.trailing_zeros() as usize;
        return active_trees[i].take().expect("active node used once");
    }
    let entry = dp.get(&mask).expect("IDP subset entry must exist");
    let left = build_idp_subtree(entry.left, dp, active_trees);
    let right = build_idp_subtree(entry.right, dp, active_trees);
    JoinTree::join(left, right)
}

fn distributed_step_exchange(
    l_rows: f64,
    l_width: usize,
    r_rows: f64,
    r_width: usize,
    pool: super::JoinReorder,
) -> f64 {
    if pool.workers <= 1 {
        return 0.0;
    }
    let l_bytes = (l_rows * l_width as f64).ceil() as u64;
    let r_bytes = (r_rows * r_width as f64).ceil() as u64;
    let repart = goose_ir::stats::repartition_exchange_cost(
        l_bytes.saturating_add(r_bytes),
        pool.broadcast_threshold,
        pool.workers,
    );
    let r_bcast = goose_ir::stats::broadcast_exchange_cost(
        r_bytes,
        l_bytes,
        Some(repart),
        pool.broadcast_threshold,
        pool.workers,
    );
    let l_bcast = goose_ir::stats::broadcast_exchange_cost(
        l_bytes,
        r_bytes,
        Some(repart),
        pool.broadcast_threshold,
        pool.workers,
    );
    [Some(repart), r_bcast, l_bcast]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(repart) as f64
}

/// Build a bushy, NDV-aware, layout-aware join tree for large connected components (`> 12` tables)
/// using Iterative Dynamic Programming (IDP) with window size `k = 5..6` and final exact DP.
pub(crate) fn idp_tree(
    leaves: &[LogicalPlan],
    ests: &[CardinalityEstimate],
    sources: &[RowEstimate],
    edges: &[EquiEdge],
    residuals: &[(u64, f64)],
    cx: Context<'_>,
    cte_plans: &HashMap<u64, &LogicalPlan>,
) -> Option<JoinTree> {
    let n = leaves.len();
    if n > MAX_IDP_LEAVES {
        return super::greedy_tree(ests, edges, cx.trace);
    }

    let pricing = price_join_pairs(leaves, ests, sources, edges, cx.stats, cte_plans, false);
    let avg_width = if cx.pool.workers > 1 {
        (leaves
            .iter()
            .map(|l| l.schema_ref().nominal_row_bytes().max(1))
            .sum::<usize>()
            / n.max(1))
        .max(1) as f64
    } else {
        1.0
    };

    let mut active: Vec<ActiveNode> = (0..n)
        .map(|i| ActiveNode {
            tree: JoinTree::Leaf(i),
            est: ests[i],
            orig_mask: 1u64 << i,
            row_bytes: leaves[i].schema_ref().nominal_row_bytes().max(1),
        })
        .collect();

    let mut step_num = 0usize;
    while active.len() > FINAL_EXACT_DP_LIMIT {
        step_num += 1;
        let m = active.len();
        let mut adj = vec![0u64; m];
        for e in edges {
            let a = active
                .iter()
                .position(|node| node.orig_mask & (1u64 << e.left_leaf) != 0);
            let b = active
                .iter()
                .position(|node| node.orig_mask & (1u64 << e.right_leaf) != 0);
            if let (Some(a), Some(b)) = (a, b)
                && a != b
            {
                adj[a] |= 1u64 << b;
                adj[b] |= 1u64 << a;
            }
        }

        let window_k = if m <= 18 { 6 } else { 5 };
        let subsets_by_size = enumerate_connected_subsets(&adj, window_k);
        let mut dp: HashMap<u64, IdpEntry> = HashMap::new();
        for (i, node) in active.iter().enumerate() {
            dp.insert(
                1u64 << i,
                IdpEntry {
                    cost: 0.0,
                    rows: node.est.est_rows,
                    row_bytes: node.row_bytes,
                    left: 0,
                    right: 0,
                },
            );
        }

        let mut best_block: Option<(usize, u64, f64, f64)> = None;
        for (size, masks) in subsets_by_size
            .iter()
            .enumerate()
            .take(window_k + 1)
            .skip(2)
        {
            for &mask in masks {
                let rows = estimate_subset_rows(mask, &active, ests, edges, &pricing, residuals);
                let mut best: Option<IdpEntry> = None;

                let mut s1 = (mask - 1) & mask;
                while s1 != 0 {
                    let s2 = mask ^ s1;
                    if let (Some(e1), Some(e2)) = (dp.get(&s1), dp.get(&s2)) {
                        // Verify at least one edge connects `s1` and `s2`.
                        let mut s1_neigh = 0u64;
                        let mut tmp = s1;
                        while tmp != 0 {
                            let u = tmp.trailing_zeros() as usize;
                            s1_neigh |= adj[u];
                            tmp &= tmp - 1;
                        }
                        if (s1_neigh & s2) != 0 {
                            let work = join_step_work(e1.rows, e2.rows, rows) * avg_width;
                            let net = distributed_step_exchange(
                                e1.rows,
                                e1.row_bytes,
                                e2.rows,
                                e2.row_bytes,
                                cx.pool,
                            );
                            let cost = e1.cost + e2.cost + work + net;
                            if best.as_ref().is_none_or(|b| cost < b.cost) {
                                best = Some(IdpEntry {
                                    cost,
                                    rows,
                                    row_bytes: e1.row_bytes.saturating_add(e2.row_bytes),
                                    left: s1,
                                    right: s2,
                                });
                            }
                        }
                    }
                    s1 = (s1 - 1) & mask;
                }

                if let Some(entry) = best {
                    let cand_cost = entry.cost;
                    let cand_rows = entry.rows;
                    dp.insert(mask, entry);
                    let replace = match best_block {
                        None => true,
                        Some((best_sz, best_mask, best_cost, best_rows)) => {
                            size > best_sz
                                || (size == best_sz
                                    && (cand_cost < best_cost - 1e-9
                                        || ((cand_cost - best_cost).abs() <= 1e-9
                                            && (cand_rows < best_rows - 1e-6
                                                || ((cand_rows - best_rows).abs() <= 1e-6
                                                    && mask < best_mask)))))
                        }
                    };
                    if replace {
                        best_block = Some((size, mask, cand_cost, cand_rows));
                    }
                }
            }
        }

        let Some((chosen_size, chosen_mask, chosen_cost, chosen_rows)) = best_block else {
            return super::greedy_tree(ests, edges, cx.trace);
        };
        if let Some(out) = cx.trace {
            use std::fmt::Write;
            writeln!(
                out.borrow_mut().text,
                "idp step={step_num} contracted_size={chosen_size} cost={chosen_cost} rows={chosen_rows}"
            )
            .unwrap();
        }

        let mut merged_orig = 0u64;
        let mut merged_base = 1.0_f64;
        let mut merged_bytes = 0usize;
        for (i, node) in active.iter().enumerate() {
            if chosen_mask & (1u64 << i) != 0 {
                merged_orig |= node.orig_mask;
                merged_base = merged_base.max(node.est.base_rows);
                merged_bytes = merged_bytes.saturating_add(node.row_bytes);
            }
        }

        let mut trees: Vec<Option<JoinTree>> = active
            .iter_mut()
            .map(|node| Some(std::mem::replace(&mut node.tree, JoinTree::Leaf(0))))
            .collect();
        let contracted_tree = build_idp_subtree(chosen_mask, &dp, &mut trees);

        let mut next_active = Vec::with_capacity(m - chosen_size + 1);
        for (i, node) in active.into_iter().enumerate() {
            if chosen_mask & (1u64 << i) == 0 {
                next_active.push(ActiveNode {
                    tree: trees[i].take().unwrap(),
                    est: node.est,
                    orig_mask: node.orig_mask,
                    row_bytes: node.row_bytes,
                });
            }
        }
        next_active.push(ActiveNode {
            tree: contracted_tree,
            est: CardinalityEstimate {
                est_rows: chosen_rows,
                base_rows: merged_base,
            },
            orig_mask: merged_orig,
            row_bytes: merged_bytes,
        });
        active = next_active;
    }

    // Final exact DP over the remaining `<= FINAL_EXACT_DP_LIMIT` contracted super-nodes.
    let m = active.len();
    if m == 1 {
        return active.pop().map(|a| a.tree);
    }

    let mut super_edges = Vec::new();
    for e in edges {
        let a = active
            .iter()
            .position(|node| node.orig_mask & (1u64 << e.left_leaf) != 0);
        let b = active
            .iter()
            .position(|node| node.orig_mask & (1u64 << e.right_leaf) != 0);
        if let (Some(a), Some(b)) = (a, b)
            && a != b
        {
            super_edges.push(EquiEdge {
                left_leaf: a,
                right_leaf: b,
                left_expr: e.left_expr.clone(),
                right_expr: e.right_expr.clone(),
            });
        }
    }

    let super_ests: Vec<CardinalityEstimate> = active.iter().map(|a| a.est).collect();
    let super_residuals: Vec<(usize, f64)> = residuals
        .iter()
        .filter_map(|&(orig_rmask, sel)| {
            let mut smask = 0usize;
            for (i, node) in active.iter().enumerate() {
                if (node.orig_mask & orig_rmask) != 0 {
                    smask |= 1usize << i;
                }
            }
            (smask.count_ones() >= 2).then_some((smask, sel))
        })
        .collect();

    let (neighbors, mut rows, _) = price_subsets_with_residuals(
        &super_ests,
        &super_edges,
        &PairPricing::default(),
        None,
        &super_residuals,
    );
    // Refine exact subset rows using the original full NDV `pricing` and `orig_residuals`.
    for (set, slot) in rows.iter_mut().enumerate().take(1usize << m).skip(1) {
        if !set.is_power_of_two() {
            *slot = estimate_subset_rows(set as u64, &active, ests, edges, &pricing, residuals);
        }
    }

    let top_tree = if cx.pool.workers > 1 {
        let size = 1usize << m;
        let mut widths = vec![0usize; size];
        for set in 1..size {
            let i = set.trailing_zeros() as usize;
            widths[set] = widths[set & (set - 1)].saturating_add(active[i].row_bytes);
        }
        let mut best_cost = vec![f64::INFINITY; size];
        let mut split_left = vec![0usize; size];
        for i in 0..m {
            best_cost[1usize << i] = 0.0;
        }
        for set in 1..size {
            if set.is_power_of_two() {
                continue;
            }
            for (l, r) in super::connected_splits(set, &neighbors) {
                if !best_cost[l].is_finite() || !best_cost[r].is_finite() {
                    continue;
                }
                let work = join_step_work(rows[l], rows[r], rows[set]) * avg_width;
                let net =
                    distributed_step_exchange(rows[l], widths[l], rows[r], widths[r], cx.pool);
                let total = best_cost[l] + best_cost[r] + work + net;
                if total < best_cost[set] {
                    best_cost[set] = total;
                    split_left[set] = l;
                }
            }
        }
        fn recover_dist(set: usize, split_left: &[usize]) -> JoinTree {
            if set.is_power_of_two() {
                return JoinTree::Leaf(set.trailing_zeros() as usize);
            }
            let l = split_left[set];
            JoinTree::join(
                recover_dist(l, split_left),
                recover_dist(set ^ l, split_left),
            )
        }
        if !best_cost[size - 1].is_finite() {
            return super::greedy_tree(ests, edges, cx.trace);
        }
        recover_dist(size - 1, &split_left)
    } else {
        partitioned::search::<1>(&neighbors, &rows, None)?.0
    };

    fn expand_super_tree(tree: JoinTree, active: &mut [Option<JoinTree>]) -> JoinTree {
        match tree {
            JoinTree::Leaf(i) => active[i].take().expect("super node used once"),
            JoinTree::Join(l, r) => {
                JoinTree::join(expand_super_tree(*l, active), expand_super_tree(*r, active))
            }
        }
    }

    let mut super_trees: Vec<Option<JoinTree>> =
        active.into_iter().map(|node| Some(node.tree)).collect();
    Some(expand_super_tree(top_tree, &mut super_trees))
}
