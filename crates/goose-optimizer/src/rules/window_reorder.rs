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

//! Reorders and merges contiguous independent [`LogicalPlan::Window`] stages so
//! stages sharing a `PARTITION BY` execute consecutively, order-free whole-partition
//! aggregates fold into an ordered peer stage on the same partition, and prefix-compatible
//! `ORDER BY` chains run finest-first to enable upstream order reuse.

use std::collections::HashSet;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::SortExpr;
use goose_ir::Transformed;
use goose_ir::WindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFrameBound;
use goose_ir::WindowFrameUnits;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_ir::map_plan_children;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;

use crate::OptimizerRule;

pub struct ReorderWindows;

impl OptimizerRule for ReorderWindows {
    fn name(&self) -> &'static str {
        "ReorderWindows"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        let res = rewrite_plan(plan)?;
        Ok((res.data, res.transformed))
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        _root_id: PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        _memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        let (plan, changed) = self.optimize(plan)?;
        Ok((plan, changed, None))
    }
}

struct WindowStage {
    window_exprs: Vec<WindowExpr>,
    out_fields: Vec<Field>,
    partition_limit: Option<usize>,
    orig_idx: usize,
}

impl WindowStage {
    fn partition_by(&self) -> &[Expr] {
        self.window_exprs
            .first()
            .map_or(&[], |w| w.partition_by.as_slice())
    }

    fn order_by(&self) -> &[SortExpr] {
        self.window_exprs
            .first()
            .map_or(&[], |w| w.order_by.as_slice())
    }

    fn is_order_free_whole_partition_agg(&self) -> bool {
        self.partition_limit.is_none()
            && !self.window_exprs.is_empty()
            && self.order_by().is_empty()
            && self.window_exprs.iter().all(|w| {
                matches!(
                    w.func,
                    WindowFunc::Sum
                        | WindowFunc::Count
                        | WindowFunc::Min
                        | WindowFunc::Max
                        | WindowFunc::Avg
                ) && match &w.frame {
                    None => true,
                    Some(frame) => {
                        frame.start == WindowFrameBound::UnboundedPreceding
                            && frame.end == WindowFrameBound::UnboundedFollowing
                    }
                }
            })
    }

    fn used_ids(&self) -> HashSet<ColumnId> {
        let mut ids = HashSet::new();
        for w in &self.window_exprs {
            for e in w.expressions() {
                e.referenced_column_ids(&mut ids);
            }
        }
        ids
    }

    fn produced_ids(&self) -> Option<HashSet<ColumnId>> {
        let mut ids = HashSet::with_capacity(self.out_fields.len());
        for f in &self.out_fields {
            let id = f.column_id();
            if !id.is_bound() {
                return None;
            }
            ids.insert(id);
        }
        Some(ids)
    }
}

fn order_is_prefix(shorter: &[SortExpr], longer: &[SortExpr]) -> bool {
    shorter.len() <= longer.len() && shorter == &longer[..shorter.len()]
}

fn compute_reachability(n: usize, edges: &[Vec<usize>]) -> Vec<Vec<bool>> {
    let mut reach = vec![vec![false; n]; n];
    for (u, outs) in edges.iter().enumerate() {
        for &v in outs {
            reach[u][v] = true;
        }
    }
    for k in 0..n {
        for i in 0..n {
            if !reach[i][k] {
                continue;
            }
            for j in 0..n {
                if reach[k][j] {
                    reach[i][j] = true;
                }
            }
        }
    }
    reach
}

type WindowDag = (Vec<Vec<usize>>, Vec<Vec<bool>>);

fn build_dag(stages: &[WindowStage]) -> Option<WindowDag> {
    let n = stages.len();
    let produced: Vec<HashSet<ColumnId>> = stages
        .iter()
        .map(WindowStage::produced_ids)
        .collect::<Option<_>>()?;
    let used: Vec<HashSet<ColumnId>> = stages.iter().map(WindowStage::used_ids).collect();

    let mut edges = vec![Vec::new(); n];
    for i in 0..n {
        for j in (i + 1)..n {
            let data_dep = !used[j].is_disjoint(&produced[i]);
            let limit_barrier =
                stages[i].partition_limit.is_some() || stages[j].partition_limit.is_some();
            if data_dep || limit_barrier {
                edges[i].push(j);
            }
        }
    }
    let reach = compute_reachability(n, &edges);
    Some((edges, reach))
}

/// True iff collapsing `a` and `b` into one stage preserves acyclicity of the dependency DAG.
fn merge_preserves_acyclic(a: usize, b: usize, reach: &[Vec<bool>]) -> bool {
    if reach[a][b] || reach[b][a] {
        return false;
    }
    for k in 0..reach.len() {
        if k == a || k == b {
            continue;
        }
        if (reach[a][k] && reach[k][b]) || (reach[b][k] && reach[k][a]) {
            return false;
        }
    }
    true
}

fn merge_stage_into(
    stages: &mut Vec<WindowStage>,
    edges: &mut Vec<Vec<usize>>,
    src: usize,
    dst: usize,
    adopt_target_order: bool,
) {
    let target_order = if adopt_target_order {
        Some(stages[dst].order_by().to_vec())
    } else {
        None
    };
    let mut src_exprs = std::mem::take(&mut stages[src].window_exprs);
    let src_fields = std::mem::take(&mut stages[src].out_fields);
    if let Some(order_by) = target_order {
        for w in &mut src_exprs {
            w.order_by = order_by.clone();
            w.frame = Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start: WindowFrameBound::UnboundedPreceding,
                end: WindowFrameBound::UnboundedFollowing,
            });
        }
    }
    stages[dst].window_exprs.extend(src_exprs);
    stages[dst].out_fields.extend(src_fields);
    stages[dst].orig_idx = stages[dst].orig_idx.min(stages[src].orig_idx);

    // Redirect outgoing/incoming DAG edges from `src` to `dst`, then remove `src`.
    let src_outs = std::mem::take(&mut edges[src]);
    for v in src_outs {
        if v != dst && !edges[dst].contains(&v) {
            edges[dst].push(v);
        }
    }
    for (u, outs) in edges.iter_mut().enumerate() {
        if u == src {
            continue;
        }
        let had_src = outs.contains(&src);
        outs.retain(|&v| v != src);
        if had_src && u != dst && !outs.contains(&dst) {
            outs.push(dst);
        }
    }
    stages.remove(src);
    edges.remove(src);
    for outs in edges.iter_mut() {
        for v in outs.iter_mut() {
            if *v > src {
                *v -= 1;
            }
        }
    }
}

fn schedule_stages(stages: &[WindowStage], edges: &[Vec<usize>]) -> Vec<usize> {
    let n = stages.len();
    let mut in_deg = vec![0usize; n];
    for outs in edges {
        for &v in outs {
            in_deg[v] += 1;
        }
    }

    let mut emitted = vec![false; n];
    let mut order = Vec::with_capacity(n);
    let mut prev: Option<usize> = None;

    while order.len() < n {
        let ready: Vec<usize> = (0..n).filter(|&i| !emitted[i] && in_deg[i] == 0).collect();

        let next = if let Some(p) = prev {
            let p_part = stages[p].partition_by();
            let p_ord = stages[p].order_by();
            // 1. Same partition AND order_by is a prefix of previous stage's order_by (finest
            //    matching prefix first so downstream reuses upstream order).
            ready
                .iter()
                .copied()
                .filter(|&i| {
                    stages[i].partition_by() == p_part
                        && order_is_prefix(stages[i].order_by(), p_ord)
                })
                .max_by(|&a, &b| {
                    stages[a]
                        .order_by()
                        .len()
                        .cmp(&stages[b].order_by().len())
                        .then_with(|| stages[b].orig_idx.cmp(&stages[a].orig_idx))
                })
                // 2. Otherwise stay in the same partition group, starting the longest order_by.
                .or_else(|| {
                    ready
                        .iter()
                        .copied()
                        .filter(|&i| stages[i].partition_by() == p_part)
                        .max_by(|&a, &b| {
                            stages[a]
                                .order_by()
                                .len()
                                .cmp(&stages[b].order_by().len())
                                .then_with(|| stages[b].orig_idx.cmp(&stages[a].orig_idx))
                        })
                })
        } else {
            None
        };

        let chosen = next.unwrap_or_else(|| {
            // 3. Open the earliest ready partition group, starting with its finest (longest)
            //    order_by so shorter prefixes follow immediately.
            let earliest_part = ready
                .iter()
                .copied()
                .min_by_key(|&i| stages[i].orig_idx)
                .map(|i| stages[i].partition_by())
                .unwrap();
            ready
                .iter()
                .copied()
                .filter(|&i| stages[i].partition_by() == earliest_part)
                .max_by(|&a, &b| {
                    stages[a]
                        .order_by()
                        .len()
                        .cmp(&stages[b].order_by().len())
                        .then_with(|| stages[b].orig_idx.cmp(&stages[a].orig_idx))
                })
                .unwrap()
        });

        emitted[chosen] = true;
        order.push(chosen);
        prev = Some(chosen);
        for &v in &edges[chosen] {
            in_deg[v] -= 1;
        }
    }

    order
}

#[stacksafe::stacksafe]
fn rewrite_plan(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>, IrError> {
    if !matches!(plan, LogicalPlan::Window { .. }) {
        return map_plan_children(plan, rewrite_plan);
    }

    let orig_top_schema = plan.schema();
    let mut rev_stages: Vec<WindowStage> = Vec::new();
    let mut cur = plan;
    while let LogicalPlan::Window {
        ref mut input,
        ref mut window_exprs,
        partition_limit,
        ref mut schema,
    } = cur
    {
        let window_exprs = std::mem::take(window_exprs);
        let schema = std::mem::replace(schema, goose_ir::Schema::empty());
        let next = input.take();
        let base_len = schema.len().saturating_sub(window_exprs.len());
        let out_fields = schema.fields[base_len..].to_vec();
        rev_stages.push(WindowStage {
            window_exprs,
            out_fields,
            partition_limit,
            orig_idx: 0,
        });
        cur = next;
    }

    let base_res = rewrite_plan(cur)?;
    let mut base_plan = base_res.data;
    let mut changed = base_res.transformed;

    rev_stages.reverse();
    for (idx, stage) in rev_stages.iter_mut().enumerate() {
        stage.orig_idx = idx;
    }
    let mut stages = rev_stages;

    if stages.len() >= 2
        && let Some((mut edges, mut reach)) = build_dag(&stages)
    {
        let mut merged_any = false;

        // Pass 1: Merge independent stages with identical `(partition_by, order_by)`.
        loop {
            let mut pair = None;
            'outer_eq: for i in 0..stages.len() {
                if stages[i].partition_limit.is_some() {
                    continue;
                }
                for j in (i + 1)..stages.len() {
                    if stages[j].partition_limit.is_some() {
                        continue;
                    }
                    if stages[i].partition_by() == stages[j].partition_by()
                        && stages[i].order_by() == stages[j].order_by()
                        && merge_preserves_acyclic(i, j, &reach)
                    {
                        pair = Some((j, i));
                        break 'outer_eq;
                    }
                }
            }
            let Some((src, dst)) = pair else {
                break;
            };
            merge_stage_into(&mut stages, &mut edges, src, dst, false);
            reach = compute_reachability(stages.len(), &edges);
            merged_any = true;
        }

        // Pass 2: Fold order-free whole-partition aggregates into an independent ordered stage
        // sharing the exact same `partition_by` (preferring the finest/longest `order_by`).
        loop {
            let mut pair = None;
            for i in 0..stages.len() {
                if !stages[i].is_order_free_whole_partition_agg() {
                    continue;
                }
                let target = (0..stages.len())
                    .filter(|&j| {
                        j != i
                            && stages[j].partition_limit.is_none()
                            && !stages[j].order_by().is_empty()
                            && stages[j].partition_by() == stages[i].partition_by()
                            && merge_preserves_acyclic(i, j, &reach)
                    })
                    .max_by(|&a, &b| {
                        stages[a]
                            .order_by()
                            .len()
                            .cmp(&stages[b].order_by().len())
                            .then_with(|| stages[b].orig_idx.cmp(&stages[a].orig_idx))
                    });
                if let Some(dst) = target {
                    pair = Some((i, dst));
                    break;
                }
            }
            let Some((src, dst)) = pair else {
                break;
            };
            merge_stage_into(&mut stages, &mut edges, src, dst, true);
            reach = compute_reachability(stages.len(), &edges);
            merged_any = true;
        }

        // Pass 3: Reorder remaining stages canonically (group same partition, finest order_by
        // first).
        let schedule = schedule_stages(&stages, &edges);
        let reordered = schedule.iter().enumerate().any(|(pos, &idx)| pos != idx);

        if merged_any || reordered {
            let mut slots: Vec<Option<WindowStage>> = stages.into_iter().map(Some).collect();
            stages = schedule
                .into_iter()
                .map(|i| slots[i].take().unwrap())
                .collect();
            changed = true;
        }
    }

    for stage in stages {
        let in_schema = base_plan.schema();
        let names: Vec<&str> = stage.out_fields.iter().map(|f| f.name.as_str()).collect();
        let mut schema = WindowExpr::stage_schema(
            &stage.window_exprs,
            &names,
            stage.partition_limit,
            &in_schema,
        )?;
        let base_len = in_schema.len();
        for (field, orig) in schema.fields[base_len..].iter_mut().zip(&stage.out_fields) {
            field.id = orig.id;
        }
        base_plan = LogicalPlan::Window {
            input: Box::new(base_plan),
            window_exprs: stage.window_exprs,
            partition_limit: stage.partition_limit,
            schema,
        };
    }

    if base_plan.schema() != orig_top_schema {
        let exprs = orig_top_schema.fields.iter().map(col_ref).collect();
        base_plan = LogicalPlan::Project {
            input: Box::new(base_plan),
            exprs,
            schema: orig_top_schema,
        };
    }

    Ok(Transformed {
        data: base_plan,
        transformed: changed,
    })
}
