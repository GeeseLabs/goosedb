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

use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::TableScanSpec;

use super::TcpExecEnv;
use super::join_filter;
use crate::distributed::protocol::KeyRange;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan as P;
use crate::planner::properties::probe_columns;

/// Compile-time identity of a scan occurrence. The compiler cuts each boxed
/// fragment in place before moving it into a stage. It converts these temporary
/// identities to local scan ordinals; neither plans nor wire messages retain them.
pub(super) fn scan_id(spec: &TableScanSpec) -> usize {
    std::ptr::from_ref(spec) as usize
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilterKeySpec {
    pub slot: u32,
    pub want_membership: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanTarget {
    pub scan_id: usize,
    pub column: usize,
    pub producer_slot: u32,
    pub kind: join_filter::FilterKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeScanTarget {
    pub scan_id: usize,
    pub columns: Vec<usize>,
    pub producer_slots: Vec<u32>,
}

pub(super) fn register_filter_key(
    keys: &mut Vec<FilterKeySpec>,
    slot: u32,
    want_membership: bool,
) -> bool {
    if let Some(existing) = keys.iter_mut().find(|k| k.slot == slot) {
        existing.want_membership |= want_membership;
        return true;
    }
    if keys.len() >= KeyRange::MAX_FILTER_KEYS {
        return false;
    }
    keys.push(FilterKeySpec {
        slot,
        want_membership,
    });
    true
}

fn collect_composite_targets(
    consumer: &mut P,
    eq_slots: &[(usize, usize)],
    catalog: &std::collections::HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
) -> (Vec<Vec<u32>>, Vec<CompositeScanTarget>) {
    if eq_slots.len() < 2 {
        return (Vec::new(), Vec::new());
    }
    let mut per_scan: std::collections::HashMap<usize, Vec<(usize, u32)>> =
        std::collections::HashMap::new();
    for &(consumer_slot, producer_slot) in eq_slots {
        let Ok(prod) = u32::try_from(producer_slot) else {
            continue;
        };
        let found = probe_columns(consumer, consumer_slot, true, false, catalog);
        for (spec, column) in found {
            let sid = scan_id(spec);
            let entry = per_scan.entry(sid).or_default();
            if !entry.iter().any(|&(c, p)| c == column || p == prod)
                && entry.len() < KeyRange::MAX_COMPOSITE_KEY_COLS
            {
                entry.push((column, prod));
            }
        }
    }
    let mut composite_keys: Vec<Vec<u32>> = Vec::new();
    let mut composite_targets: Vec<CompositeScanTarget> = Vec::new();
    let mut scan_ids: Vec<usize> = per_scan.keys().copied().collect();
    scan_ids.sort_unstable();
    for sid in scan_ids {
        let pairs = &per_scan[&sid];
        if pairs.len() < 2 {
            continue;
        }
        let columns: Vec<usize> = pairs.iter().map(|&(c, _)| c).collect();
        let producer_slots: Vec<u32> = pairs.iter().map(|&(_, p)| p).collect();
        if !composite_keys.contains(&producer_slots) {
            if composite_keys.len() >= KeyRange::MAX_FILTER_KEYS {
                continue;
            }
            composite_keys.push(producer_slots.clone());
        }
        composite_targets.push(CompositeScanTarget {
            scan_id: sid,
            columns,
            producer_slots,
        });
    }
    (composite_keys, composite_targets)
}

fn collect_targets(
    consumer: &mut P,
    eq_slots: &[(usize, usize)],
    bounds: &[(usize, usize, BinaryOp)],
    unfiltered_rows: Option<f64>,
    allow_bounds_without_eq: bool,
    catalog: &std::collections::HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
) -> (
    Vec<FilterKeySpec>,
    Vec<ScanTarget>,
    Vec<Vec<u32>>,
    Vec<CompositeScanTarget>,
) {
    let mut keys = Vec::new();
    let mut targets = Vec::new();
    for &(consumer_slot, producer_slot) in eq_slots {
        let Ok(prod) = u32::try_from(producer_slot) else {
            continue;
        };
        let mut found = probe_columns(consumer, consumer_slot, true, false, catalog);
        if let Some(rows) = unfiltered_rows {
            join_filter::retain_selective_targets(&mut found, rows, catalog);
        }
        if !found.is_empty() && register_filter_key(&mut keys, prod, true) {
            for (spec, column) in found {
                targets.push(ScanTarget {
                    scan_id: scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: join_filter::FilterKind::Equality,
                });
            }
        }
    }
    let (composite_keys, composite_targets) = if unfiltered_rows.is_none() || !targets.is_empty() {
        collect_composite_targets(consumer, eq_slots, catalog)
    } else {
        (Vec::new(), Vec::new())
    };
    if allow_bounds_without_eq || !targets.is_empty() {
        for &(consumer_slot, producer_slot, op) in bounds {
            let Ok(prod) = u32::try_from(producer_slot) else {
                continue;
            };
            let found = probe_columns(consumer, consumer_slot, true, false, catalog);
            if !found.is_empty() && register_filter_key(&mut keys, prod, false) {
                for (spec, column) in found {
                    targets.push(ScanTarget {
                        scan_id: scan_id(spec),
                        column,
                        producer_slot: prod,
                        kind: join_filter::FilterKind::RangeBound(op),
                    });
                }
            }
        }
    }
    (keys, targets, composite_keys, composite_targets)
}

pub struct JoinEdge {
    pub from_left: bool,
    pub keys: Vec<FilterKeySpec>,
    pub targets: Vec<ScanTarget>,
    pub composite_keys: Vec<Vec<u32>>,
    pub composite_targets: Vec<CompositeScanTarget>,
    pub partition: Option<Partitioning>,
    pub peer_partition: Option<Partitioning>,
    pub promote: bool,
    pub keep_peer: bool,
    pub observed_limit: Option<f64>,
    pub fallback: Option<RightBuild>,
}

/// The conventional right-build route remains available if a conditional
/// left publication is declined on the actual predecessor cardinality.
pub struct RightBuild {
    pub promote: bool,
    eq_slots: Vec<(usize, usize)>,
    bounds: Vec<(usize, usize, BinaryOp)>,
    unfiltered_rows: Option<f64>,
}

impl RightBuild {
    pub(super) fn route(&self, probe: &mut P, env: &TcpExecEnv<'_>) -> JoinEdge {
        if self.eq_slots.is_empty() && self.bounds.is_empty() {
            return JoinEdge::new(false, Vec::new(), Vec::new(), self.promote, true);
        }
        let (keys, targets, composite_keys, composite_targets) = collect_targets(
            probe,
            &self.eq_slots,
            &self.bounds,
            self.unfiltered_rows,
            self.unfiltered_rows.is_none() || self.promote,
            env.stages.catalog,
        );
        let mut edge = JoinEdge::new(false, keys, targets, self.promote, true);
        edge.composite_keys = composite_keys;
        edge.composite_targets = composite_targets;
        edge
    }
}

impl JoinEdge {
    pub(super) fn new(
        from_left: bool,
        keys: Vec<FilterKeySpec>,
        targets: Vec<ScanTarget>,
        promote: bool,
        keep_peer: bool,
    ) -> Self {
        Self {
            from_left,
            keys,
            targets,
            composite_keys: Vec::new(),
            composite_targets: Vec::new(),
            partition: None,
            peer_partition: None,
            promote,
            keep_peer,
            observed_limit: None,
            fallback: None,
        }
    }
}

fn is_hash(p: &P) -> bool {
    matches!(
        p,
        P::Exchange {
            partitioning: Partitioning::Hash(..),
            ..
        }
    )
}

fn is_broadcast(p: &P) -> bool {
    matches!(
        p,
        P::Exchange {
            partitioning: Partitioning::Broadcast,
            ..
        }
    )
}

fn plan_has_single_or_ordered(plan: &P) -> bool {
    let mut found = false;
    plan.visit(&mut |n| {
        found |= matches!(
            n,
            P::OrderedProducer { .. }
                | P::Exchange {
                    partitioning: Partitioning::Single,
                    ..
                }
        );
    });
    found
}

fn is_unique_on_keys(
    plan: &P,
    keys: &[Expr],
    null_equals_null: &[bool],
    catalog: &std::collections::HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
) -> bool {
    if keys.is_empty() {
        return false;
    }
    match plan {
        P::Filter { input, .. }
        | P::Exchange { input, .. }
        | P::Sort { input, .. }
        | P::Limit { input, .. }
        | P::TopN { input, .. }
        | P::OrderedProducer { input } => is_unique_on_keys(input, keys, null_equals_null, catalog),
        P::Project {
            input,
            schema,
            exprs,
        } => {
            let mut mapped = Vec::with_capacity(keys.len());
            for key in keys {
                let Some(name) = crate::planner::cardinality::bare(key) else {
                    return false;
                };
                let Some(idx) = schema.index_of(name) else {
                    return false;
                };
                let Some(expr) = exprs.get(idx) else {
                    return false;
                };
                if crate::planner::cardinality::bare(expr).is_none() {
                    return false;
                }
                mapped.push(expr.clone());
            }
            is_unique_on_keys(input, &mapped, null_equals_null, catalog)
        }
        P::HashAgg {
            group_exprs,
            default_groups,
            mode:
                crate::operators::hash_agg::HashAggMode::Single
                | crate::operators::hash_agg::HashAggMode::Final,
            schema,
            ..
        } => {
            if !default_groups.is_empty() {
                return false;
            }
            if group_exprs.is_empty() {
                return true;
            }
            let key_names: Vec<&str> = keys
                .iter()
                .filter_map(crate::planner::cardinality::bare)
                .collect();
            if key_names.len() != keys.len() {
                return false;
            }
            (0..group_exprs.len()).all(|idx| {
                schema
                    .fields
                    .get(idx)
                    .is_some_and(|f| key_names.contains(&f.name.as_str()))
            })
        }
        P::Scan { spec } => {
            if keys.len() != 1 || null_equals_null.first().copied().unwrap_or(false) {
                return false;
            }
            let Some(col_name) = crate::planner::cardinality::bare(&keys[0]) else {
                return false;
            };
            let Some(table) = catalog.get(&spec.table_name) else {
                return false;
            };
            let Some(rows) = table
                .row_count_upper_bound()
                .or_else(|| table.estimated_row_count()?.upper_bound())
            else {
                return false;
            };
            if rows == 0 {
                return false;
            }
            match table.distinct_estimate(col_name) {
                Some(goose_ir::stats::Estimate::Exact { value: ndv, .. }) => ndv >= rows,
                Some(
                    goose_ir::stats::Estimate::Point { value: ndv, .. }
                    | goose_ir::stats::Estimate::Capped { point: ndv, .. }
                    | goose_ir::stats::Estimate::Sketch { point: ndv, .. },
                ) => {
                    if rows >= 16 {
                        ndv >= rows.saturating_mul(95) / 100
                    } else {
                        ndv >= rows
                    }
                }
                // Native catalog stats collapse near-unique HLL columns (NDV >= 80% of rows)
                // into `Estimate::Upper` with `Provenance::NativeCatalog`, while skewed small
                // columns (<= 4,096 rows) report `Estimate::Capped` instead. Restricting this
                // fallback to `rows <= 4_096` guarantees near-uniqueness without trusting
                // domain-span upper bounds on large skewed tables or Parquet footers.
                Some(goose_ir::stats::Estimate::Upper {
                    limit: ndv,
                    source: goose_ir::stats::Provenance::NativeCatalog,
                }) => rows <= 4_096 && ndv >= rows,
                _ => false,
            }
        }
        P::HashJoin {
            left,
            right,
            join_type,
            on,
            null_equals_null: inner_null_eq,
            ..
        } => {
            let ls = left.schema();
            let rs = right.schema();
            let all_in_left = keys.iter().all(|k| {
                crate::planner::cardinality::bare(k).is_some_and(|n| ls.index_of(n).is_some())
            });
            let all_in_right = keys.iter().all(|k| {
                crate::planner::cardinality::bare(k).is_some_and(|n| rs.index_of(n).is_some())
            });
            match join_type {
                JoinType::LeftSemi | JoinType::LeftAnti if all_in_left => {
                    is_unique_on_keys(left, keys, null_equals_null, catalog)
                }
                JoinType::RightSemi if all_in_right => {
                    is_unique_on_keys(right, keys, null_equals_null, catalog)
                }
                JoinType::Inner | JoinType::Left if all_in_left => {
                    let right_on: Vec<Expr> = on.iter().map(|(_, rk)| rk.clone()).collect();
                    is_unique_on_keys(right, &right_on, inner_null_eq, catalog)
                        && is_unique_on_keys(left, keys, null_equals_null, catalog)
                }
                JoinType::Right if all_in_right => {
                    let left_on: Vec<Expr> = on.iter().map(|(lk, _)| lk.clone()).collect();
                    is_unique_on_keys(left, &left_on, inner_null_eq, catalog)
                        && is_unique_on_keys(right, keys, null_equals_null, catalog)
                }
                _ => false,
            }
        }
        _ => false,
    }
}

/// Sound recursive worst-case output row bound for low-confidence Broadcast safety checks.
///
/// Unlike single-side `plan_base_rows`, this accounts for both sides and potential many-to-many
/// fanout of `HashJoin` subtrees unless uniqueness is proven on the opposite equi-join keys.
/// Returns `None` (fail closed) for operators without a reliable upper bound.
fn worst_case_rows(
    plan: &P,
    catalog: &std::collections::HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
) -> Option<u64> {
    match plan {
        P::Scan { spec } => {
            let table = catalog.get(&spec.table_name)?;
            table
                .row_count_upper_bound()
                .or_else(|| table.estimated_row_count()?.upper_bound())
        }
        P::Values { rows, .. } => Some(rows.len() as u64),
        P::EmptyRelation {
            produce_one_row, ..
        } => Some(u64::from(*produce_one_row)),
        P::Filter { input, .. }
        | P::Project { input, .. }
        | P::Exchange { input, .. }
        | P::Sort { input, .. }
        | P::Distinct { input, .. }
        | P::OrderedProducer { input }
        | P::Window { input, .. } => worst_case_rows(input, catalog),
        P::Limit { input, fetch, .. } => {
            let base = worst_case_rows(input, catalog)?;
            Some(fetch.map_or(base, |f| base.min(f as u64)))
        }
        P::TopN { input, fetch, .. } => Some(worst_case_rows(input, catalog)?.min(*fetch as u64)),
        P::HashAgg {
            input,
            group_exprs,
            default_groups,
            ..
        } => {
            let defaults = default_groups.len() as u64;
            if group_exprs.is_empty() {
                Some(defaults.max(1))
            } else {
                Some(worst_case_rows(input, catalog)?.max(defaults))
            }
        }
        P::Union { inputs, .. } if !inputs.is_empty() => {
            inputs.iter().try_fold(0u64, |acc, input| {
                Some(acc.saturating_add(worst_case_rows(input, catalog)?))
            })
        }
        P::HashJoin {
            left,
            right,
            join_type,
            on,
            null_equals_null,
            ..
        } => match join_type {
            JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::LeftMark
            | JoinType::LeftMarkIn
            | JoinType::Single => worst_case_rows(left, catalog),
            JoinType::RightSemi => worst_case_rows(right, catalog),
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                let l = worst_case_rows(left, catalog)?;
                let r = worst_case_rows(right, catalog)?;
                let left_keys: Vec<Expr> = on.iter().map(|(lk, _)| lk.clone()).collect();
                let right_keys: Vec<Expr> = on.iter().map(|(_, rk)| rk.clone()).collect();
                let left_unique = is_unique_on_keys(left, &left_keys, null_equals_null, catalog);
                let right_unique = is_unique_on_keys(right, &right_keys, null_equals_null, catalog);
                let bound = match (left_unique, right_unique) {
                    (true, true) => match join_type {
                        JoinType::Inner => l.min(r),
                        JoinType::Left => l,
                        JoinType::Right => r,
                        JoinType::Full => l.saturating_add(r),
                        _ => unreachable!(),
                    },
                    (false, true) => match join_type {
                        JoinType::Inner | JoinType::Left => l,
                        JoinType::Right | JoinType::Full => l.saturating_add(r),
                        _ => unreachable!(),
                    },
                    (true, false) => match join_type {
                        JoinType::Inner | JoinType::Right => r,
                        JoinType::Left | JoinType::Full => l.saturating_add(r),
                        _ => unreachable!(),
                    },
                    (false, false) => {
                        let prod = l.saturating_mul(r);
                        match join_type {
                            JoinType::Inner => prod,
                            JoinType::Left => prod.max(l),
                            JoinType::Right => prod.max(r),
                            JoinType::Full => prod.saturating_add(l).saturating_add(r),
                            _ => unreachable!(),
                        }
                    }
                };
                Some(bound)
            }
            _ => None,
        },
        _ => None,
    }
}

fn is_low_confidence_broadcast_build(
    build_input: &P,
    broadcast_limit: u64,
    workers: usize,
    catalog: &std::collections::HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
) -> bool {
    if broadcast_limit == 0 {
        return false;
    }
    let est = super::stage_dag::estimate_plan_memory(
        build_input,
        workers,
        catalog,
        &std::collections::HashMap::new(),
    );
    let Some(est_bytes) = est.output_bytes else {
        return true;
    };
    if est_bytes > broadcast_limit {
        return true;
    }
    if est.low_confidence || crate::planner::cardinality::plan_has_filter_or_reduction(build_input)
    {
        let row_bytes = build_input.schema().nominal_row_bytes().max(1) as u64;
        let max_bytes = worst_case_rows(build_input, catalog).map(|r| r.saturating_mul(row_bytes));
        if max_bytes.is_none_or(|b| b > broadcast_limit) {
            return true;
        }
    }
    // `estimate_plan_memory` marks every `HashJoin` subtree low-confidence even when both its
    // worst-case output and estimated output are small (e.g. `supplier JOIN nation`, `customer
    // JOIN nation`). Keep small join subtrees as direct Broadcast only when both bounds hold.
    est.low_confidence && est_bytes > broadcast_limit / 4
}

fn compatible_hash_fallback_keys(
    join_type: JoinType,
    left: &P,
    right: &P,
    on: &[(Expr, Expr)],
    filter: Option<&Expr>,
    null_equals_null: &[bool],
) -> Option<(Vec<Expr>, Vec<Expr>)> {
    let join_keys = crate::planner::distribution_keys(join_type, on, filter, null_equals_null);
    if join_keys.is_empty() {
        return None;
    }
    if join_type == JoinType::LeftMarkIn
        && !crate::planner::can_partition_uncorrelated_mark_in(
            join_type,
            on,
            filter,
            null_equals_null,
        )
    {
        return None;
    }
    let exact_key_types = join_type == JoinType::LeftMarkIn;
    let ls = left.schema();
    let rs = right.schema();
    let mut left_keys = Vec::with_capacity(join_keys.len());
    let mut right_keys = Vec::with_capacity(join_keys.len());
    for (lk, rk) in join_keys {
        if !lk.is_infallible() || !rk.is_infallible() {
            return None;
        }
        let lt = lk.data_type(&ls).ok()?;
        let rt = rk.data_type(&rs).ok()?;
        let compat = if exact_key_types {
            lt == rt
        } else {
            lt == rt
                || (lt.is_integer() && rt.is_integer())
                || matches!(
                    (&lt, &rt),
                    (
                        goose_ir::DataType::Decimal(..),
                        goose_ir::DataType::Decimal(..)
                    )
                )
        };
        if !compat {
            return None;
        }
        left_keys.push(lk.clone());
        right_keys.push(rk.clone());
    }
    Some((left_keys, right_keys))
}

fn matches_hash_exchange(plan: &P, keys: &[Expr], width: usize) -> bool {
    matches!(
        plan,
        P::Exchange {
            partitioning: Partitioning::Hash(existing, w),
            ..
        } if *w == width && existing == keys
    )
}

/// A post-aggregate `HAVING` filter (`Filter` above `HashAgg(Final)`) has selectivity
/// that static predicate heuristics cannot predict from base table histograms.
fn is_filtered_final_agg(mut plan: &P) -> bool {
    let mut saw_filter = false;
    loop {
        match plan {
            P::Filter { input, .. } => {
                saw_filter = true;
                plan = input;
            }
            P::Project { input, .. } => {
                plan = input;
            }
            P::HashAgg {
                mode: crate::HashAggMode::Final,
                ..
            } => return saw_filter,
            _ => return false,
        }
    }
}

pub enum Producer {
    Left { preserved: bool, promote: bool },
    Right { promote: bool },
}

fn selective(
    producer: &mut P,
    consumer: &mut P,
    eq_slots: &[(usize, usize)],
    bounds: &[(usize, usize, BinaryOp)],
    side: Producer,
    incoming: &impl Fn(&TableScanSpec) -> bool,
    env: &TcpExecEnv<'_>,
) -> Option<JoinEdge> {
    let P::Exchange {
        partitioning: Partitioning::Hash(peer_keys, peer_width),
        input: peer,
    } = &*consumer
    else {
        return None;
    };
    if !peer_keys.iter().all(Expr::is_infallible) {
        return None;
    }
    let catalog = env.stages.catalog;
    let source_rows = crate::planner::cardinality::estimated_filter_rows(producer, catalog)?;
    let target_rows = crate::planner::cardinality::estimated_filter_rows(consumer, catalog)?;
    let existing = is_hash(producer);
    let mut observed_limit = None;
    let prior = join_filter::committed_scan_rows(producer, catalog);
    // A prior edge can install a scan membership before these stages run.
    let pending = matches!(&*producer,P::Exchange{input,..} if matches!(&**input,P::Scan{spec} if incoming(spec)));
    if matches!(
        side,
        Producer::Left {
            preserved: true,
            ..
        }
    ) || prior.is_some()
        || pending
    {
        if target_rows < 4096.
            || (!pending
                && !crate::planner::build_side::small_preserved(
                    source_rows.min(prior.unwrap_or(f64::INFINITY)),
                    target_rows,
                ))
        {
            return None;
        }
        if pending {
            observed_limit = Some(target_rows / 8.);
        }
    } else {
        let volume = target_rows * consumer.schema().nominal_row_bytes() as f64;
        let budget = env.config.aqe_target_stage_bytes_per_worker as f64;
        let insufficient =
            source_rows * 2. >= target_rows || volume < budget * env.worker_addrs.len() as f64;
        if insufficient {
            // Decide publication using the completed nested probe or a HAVING-filtered
            // final aggregate, without blocking the compiler on a worker stage.
            let filtered_final_agg = matches!(side, Producer::Right { .. })
                && volume >= budget
                && is_filtered_final_agg(producer);
            if filtered_final_agg {
                // Static selectivity on aggregate outputs (e.g. HAVING SUM(x) > C) is
                // uncalibrated, and the pre-dispatch `observed_limit` check cannot see
                // post-HAVING output rows. Always publish its key summary and let AQE
                // promote to broadcast when the surviving group count is small.
            } else if existing
                && volume >= budget
                && matches!(&**peer, P::Scan { spec } if spec.filters.is_empty() && spec.limit.is_none())
                && crate::planner::cardinality::plan_base_rows(producer, catalog)
                    .is_some_and(|r| r as f64 <= target_rows * 8.)
                && matches!(&*producer, P::Exchange { input, .. } if matches!(&**input, P::HashJoin { left, right, join_type: JoinType::Inner, .. } if is_hash(left) && crate::planner::cardinality::plan_has_filter_or_reduction(right)))
            {
                observed_limit = Some(target_rows / 2.);
            } else {
                return None;
            }
        }
        if !crate::planner::cardinality::plan_has_filter_or_reduction(producer) {
            return None;
        }
    }
    let partition = if existing {
        None
    } else {
        let part = crate::planner::hash_partitioning(producer)?;
        if !matches!(&part,Partitioning::Hash(keys,width) if keys.len()==peer_keys.len() && width==peer_width && keys.iter().all(Expr::is_infallible))
        {
            return None;
        }
        Some(part)
    };
    let (keys, targets, composite_keys, composite_targets) =
        collect_targets(consumer, eq_slots, bounds, None, true, catalog);
    if targets.is_empty() && composite_targets.is_empty() {
        return None;
    }
    let promote = observed_limit.is_none()
        && matches!(
            side,
            Producer::Right { promote: true } | Producer::Left { promote: true, .. }
        );
    let mut edge = JoinEdge::new(
        matches!(side, Producer::Left { .. }),
        keys,
        targets,
        promote,
        true,
    );
    edge.composite_keys = composite_keys;
    edge.composite_targets = composite_targets;
    edge.partition = partition;
    edge.observed_limit = observed_limit;
    Some(edge)
}

fn broadcast_limit(env: &TcpExecEnv<'_>) -> u64 {
    goose_ir::stats::effective_broadcast_threshold(
        env.config.aqe_broadcast_join_threshold_bytes,
        env.effective_worker_memory_limit_bytes(),
        env.worker_addrs.len(),
    )
    .min(env.replication_budget())
}

fn runtime_broadcast_allowed(keep: bool, env: &TcpExecEnv<'_>) -> bool {
    env.config.aqe_enabled && env.worker_addrs.len() > 1 && !keep
}

fn left_build_can_broadcast(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner | JoinType::Right | JoinType::RightSemi
    )
}

/// A low-confidence broadcast join that runs as a hash shuffle on these keys.
struct HashedBroadcast {
    probe_left: bool,
    left_keys: Vec<Expr>,
    right_keys: Vec<Expr>,
}

/// Why a broadcast join's probe runs in a stage of its own without a planned exchange.
enum ProbeStage {
    /// The probe publishes its keys to scans nested in the broadcast build.
    Reversed(Box<JoinEdge>),
    Hashed(HashedBroadcast),
}

/// Decides whether cutting `plan` moves the probe of its broadcast join to an earlier stage.
/// An outer join asks this about its probe side before it assigns runtime filters, and
/// [`join_edge`] acts on the same answer once it reaches the join.
fn relocated_probe(plan: &mut P, keep: bool, env: &TcpExecEnv<'_>) -> Option<ProbeStage> {
    if let Some(edge) = reversed_probe(plan, keep, env) {
        return Some(ProbeStage::Reversed(Box::new(edge)));
    }
    hashed_broadcast(plan, keep, env).map(ProbeStage::Hashed)
}

/// Let a tiny selective probe prune a nested broadcast build before considering
/// low-confidence broadcast-to-hash fallback.
fn reversed_probe(plan: &mut P, keep: bool, env: &TcpExecEnv<'_>) -> Option<JoinEdge> {
    let P::HashJoin {
        left,
        right,
        join_type: JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti,
        on,
        null_equals_null,
        filter,
        ..
    } = plan
    else {
        return None;
    };
    if !is_broadcast(right) || keep || env.worker_addrs.len() <= 1 {
        return None;
    }
    let threshold = env
        .config
        .aqe_target_stage_bytes_per_worker
        .saturating_mul(env.worker_addrs.len() as u64);
    let (slot, keys, targets) = join_filter::reversed_broadcast_targets(
        left,
        right,
        on,
        null_equals_null,
        filter.as_ref(),
        env.stages.catalog,
        threshold,
    )?;
    let key = goose_ir::col_ref(left.schema().field(slot as usize));
    let mut edge = JoinEdge::new(true, keys, targets, false, false);
    edge.partition = Some(Partitioning::Hash(vec![key], env.worker_addrs.len()));
    Some(edge)
}

fn hashed_broadcast(plan: &P, keep: bool, env: &TcpExecEnv<'_>) -> Option<HashedBroadcast> {
    let P::HashJoin {
        left,
        right,
        join_type,
        on,
        null_equals_null,
        filter,
        ..
    } = plan
    else {
        return None;
    };
    let limit = broadcast_limit(env);
    if !runtime_broadcast_allowed(keep, env) || limit == 0 {
        return None;
    }
    let (probe_left, probe, build) = match (is_broadcast(left), is_broadcast(right)) {
        (false, true) if !crate::operators::hash_join::emits_build_after_probe(*join_type) => {
            (true, left, right)
        }
        (true, false) if left_build_can_broadcast(*join_type) => (false, right, left),
        _ => return None,
    };
    let P::Exchange { input, .. } = build.as_ref() else {
        return None;
    };
    if plan_has_single_or_ordered(probe) {
        return None;
    }
    let (left_keys, right_keys) = compatible_hash_fallback_keys(
        *join_type,
        left,
        right,
        on,
        filter.as_ref(),
        null_equals_null,
    )?;
    is_low_confidence_broadcast_build(input, limit, env.worker_addrs.len(), env.stages.catalog)
        .then_some(HashedBroadcast {
            probe_left,
            left_keys,
            right_keys,
        })
}

/// Whether the children of a non-join operator must keep their hash layout.
pub(super) fn child_keep(node: &P, keep: bool) -> bool {
    match node {
        // A final aggregate can rely on its partial input already owning
        // each group. Keep that layout through the partial to the join.
        P::HashAgg {
            mode: HashAggMode::Partial | HashAggMode::RollupPartial(_),
            ..
        } => keep,
        P::TopN { .. } | P::Sort { .. } | P::Limit { .. } | P::Sink { .. } => false,
        P::AsofJoin { .. }
        | P::SetOperation { .. }
        | P::HashAgg { .. }
        | P::Distinct { .. }
        | P::Window { .. } => true,
        _ => keep,
    }
}

/// Identities of the scans in `plan` that finish in an earlier stage than its root. Besides
/// planned exchanges, this counts the shuffles that [`relocated_probe`] adds to the probes of
/// nested broadcast joins when they are cut.
fn earlier_stage_scans(plan: &mut P, keep: bool, env: &TcpExecEnv<'_>) -> HashSet<usize> {
    #[stacksafe::stacksafe]
    fn walk(
        plan: &mut P,
        keep: bool,
        earlier: bool,
        env: &TcpExecEnv<'_>,
        scans: &mut HashSet<usize>,
    ) {
        match plan {
            // Cutting leaves self-contained operators whole.
            P::OrderedProducer { .. } | P::RecursiveUnion { .. } => {}
            P::Scan { spec } if earlier => {
                scans.insert(scan_id(spec));
            }
            P::HashJoin { .. } if !earlier => {
                let relocated = relocated_probe(plan, keep, env);
                let P::HashJoin { left, right, .. } = plan else {
                    unreachable!()
                };
                let relocated_left = match &relocated {
                    Some(ProbeStage::Reversed(_)) => Some(true),
                    Some(ProbeStage::Hashed(hashed)) => Some(hashed.probe_left),
                    None => None,
                };
                let broadcast = is_broadcast(right);
                walk(
                    left,
                    !broadcast || keep,
                    relocated_left == Some(true),
                    env,
                    scans,
                );
                walk(right, !broadcast, relocated_left == Some(false), env, scans);
            }
            node => {
                let earlier = earlier || matches!(node, P::Exchange { .. });
                let keep = child_keep(node, keep);
                node.for_each_child_mut(|child| walk(child, keep, earlier, env, scans));
            }
        }
    }
    let mut scans = HashSet::new();
    walk(plan, keep, false, env, &mut scans);
    scans
}

pub(super) fn join_edge(
    plan: &mut P,
    keep: bool,
    incoming: &impl Fn(&TableScanSpec) -> bool,
    env: &TcpExecEnv<'_>,
) -> Option<JoinEdge> {
    let relocated = relocated_probe(plan, keep, env);
    let P::HashJoin {
        left,
        right,
        join_type,
        on,
        null_equals_null,
        filter,
        ..
    } = plan
    else {
        return None;
    };
    let (lh, rh) = (is_hash(left), is_hash(right));
    let preserved = matches!(
        join_type,
        JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
    );
    let broadcast_limit = broadcast_limit(env);
    let can_broadcast = runtime_broadcast_allowed(keep, env);
    let left_can_broadcast =
        can_broadcast && broadcast_limit > 0 && left_build_can_broadcast(*join_type);
    let left_can_filter = matches!(join_type, JoinType::Inner | JoinType::RightSemi);
    if lh
        && !rh
        && (preserved || *join_type == JoinType::Inner)
        && let Some(edge) =
            join_filter::grouped_target(left, right, on, null_equals_null, env.stages.catalog)
    {
        return Some(edge);
    }
    let eq_slots = join_filter::all_slots(left, right, on, null_equals_null);
    let bounds = join_filter::residual_bounds(left, right, on, filter.as_ref());
    let right_can_filter = matches!(
        join_type,
        JoinType::Inner | JoinType::LeftSemi | JoinType::Right | JoinType::RightSemi
    );
    let right_build = |right: &P| RightBuild {
        promote: can_broadcast && (preserved || *join_type == JoinType::Inner),
        eq_slots: if right_can_filter {
            eq_slots.clone()
        } else {
            Vec::new()
        },
        bounds: if right_can_filter {
            bounds.clone()
        } else {
            Vec::new()
        },
        unfiltered_rows: if crate::planner::cardinality::plan_has_filter_or_reduction(right) {
            None
        } else {
            crate::planner::cardinality::estimated_filter_rows(right, env.stages.catalog)
        },
    };
    if !eq_slots.is_empty() || !bounds.is_empty() {
        if rh && (preserved || left_can_filter) {
            let flipped_eq: Vec<_> = eq_slots.iter().map(|&(l, r)| (r, l)).collect();
            let flipped_bounds: Vec<_> = bounds
                .iter()
                .map(|&(l, r, op)| (r, l, op.flip_comparison().expect("inequality")))
                .collect();
            if let Some(mut edge) = selective(
                left,
                right,
                &flipped_eq,
                &flipped_bounds,
                Producer::Left {
                    preserved,
                    promote: left_can_broadcast && lh,
                },
                incoming,
                env,
            ) {
                if lh && edge.observed_limit.is_some() {
                    edge.fallback = Some(right_build(right));
                }
                return Some(edge);
            }
        }
        if lh
            && !rh
            && right_can_filter
            && let Some(edge) = selective(
                right,
                left,
                &eq_slots,
                &bounds,
                Producer::Right {
                    promote: can_broadcast
                        && !matches!(join_type, JoinType::Right | JoinType::RightSemi),
                },
                incoming,
                env,
            )
        {
            return Some(edge);
        }
    }
    // Symmetric left-side runtime broadcast promotion for `Right`, `RightSemi`, and `Inner`
    // joins when both inputs are hash exchanges and the left side is estimated smaller and within
    // the broadcast limit. Never cut a larger left side before a smaller right side (e.g. Q04
    // `lineitem RIGHT SEMI orders`), which would skip cross-stage RF pushdown from the right.
    if lh && rh && left_can_broadcast {
        let left_filtered = crate::planner::cardinality::plan_has_filter_or_reduction(left);
        let right_filtered = crate::planner::cardinality::plan_has_filter_or_reduction(right);
        let prefer_left = if right_filtered && !left_filtered {
            false
        } else {
            let l_est =
                crate::planner::cardinality::estimated_filter_rows(left, env.stages.catalog)
                    .map(|r| r * left.schema().nominal_row_bytes().max(1) as f64);
            let r_est =
                crate::planner::cardinality::estimated_filter_rows(right, env.stages.catalog)
                    .map(|r| r * right.schema().nominal_row_bytes().max(1) as f64);
            match (l_est, r_est) {
                (Some(lb), Some(rb)) => lb < rb && lb <= broadcast_limit as f64,
                _ => left_filtered && !right_filtered,
            }
        };
        if prefer_left {
            let (keys, targets, composite_keys, composite_targets) = if left_can_filter
                && (!eq_slots.is_empty() || !bounds.is_empty())
            {
                let flipped_eq: Vec<_> = eq_slots.iter().map(|&(l, r)| (r, l)).collect();
                let flipped_bounds: Vec<_> = bounds
                    .iter()
                    .map(|&(l, r, op)| (r, l, op.flip_comparison().expect("inequality")))
                    .collect();
                let unfiltered = if crate::planner::cardinality::plan_has_filter_or_reduction(left)
                {
                    None
                } else {
                    crate::planner::cardinality::estimated_filter_rows(left, env.stages.catalog)
                };
                collect_targets(
                    right,
                    &flipped_eq,
                    &flipped_bounds,
                    unfiltered,
                    true,
                    env.stages.catalog,
                )
            } else {
                (Vec::new(), Vec::new(), Vec::new(), Vec::new())
            };
            let mut edge = JoinEdge::new(true, keys, targets, true, true);
            edge.composite_keys = composite_keys;
            edge.composite_targets = composite_targets;
            return Some(edge);
        }
    }
    // The right exchange is cut before the left side, so its committed keys reach
    // left scans in the same or later stages. A co-partitioned left side has no
    // top-level exchange to inline, so it only consumes the keys.
    if rh && (lh || right_can_filter) {
        let mut build = right_build(right);
        build.promote &= lh;
        let edge = build.route(left, env);
        return (edge.promote || !edge.keys.is_empty() || !edge.composite_keys.is_empty())
            .then_some(edge);
    }

    let hashed = match relocated {
        Some(ProbeStage::Reversed(edge)) => return Some(*edge),
        Some(ProbeStage::Hashed(hashed)) => Some(hashed),
        None => None,
    };

    // Low-confidence static broadcast on the right side: run the build as a hash exchange on the
    // join keys and either promote back to broadcast (inlining the probe) when small, or keep
    // partitioned hash shuffle in-place when runtime output exceeds the broadcast threshold.
    if let Some(HashedBroadcast {
        probe_left,
        left_keys,
        right_keys,
    }) = hashed
    {
        if probe_left {
            let workers = env.worker_addrs.len();
            if let P::Exchange { partitioning, .. } = right.as_mut() {
                *partitioning = Partitioning::Hash(right_keys, workers);
            }
            let (keys, targets, composite_keys, composite_targets) = if right_can_filter
                && (!eq_slots.is_empty() || !bounds.is_empty())
            {
                let unfiltered = if crate::planner::cardinality::plan_has_filter_or_reduction(right)
                {
                    None
                } else {
                    crate::planner::cardinality::estimated_filter_rows(right, env.stages.catalog)
                };
                collect_targets(
                    left,
                    &eq_slots,
                    &bounds,
                    unfiltered,
                    true,
                    env.stages.catalog,
                )
            } else {
                (Vec::new(), Vec::new(), Vec::new(), Vec::new())
            };
            let mut edge = JoinEdge::new(false, keys, targets, true, true);
            edge.composite_keys = composite_keys;
            edge.composite_targets = composite_targets;
            if !matches_hash_exchange(left, &left_keys, workers) {
                edge.peer_partition = Some(Partitioning::Hash(left_keys, workers));
            }
            return Some(edge);
        } else {
            // Symmetric static broadcast on the left side (`Inner`, `Right`, `RightSemi`).
            let workers = env.worker_addrs.len();
            if let P::Exchange { partitioning, .. } = left.as_mut() {
                *partitioning = Partitioning::Hash(left_keys, workers);
            }
            let (keys, targets, composite_keys, composite_targets) = if left_can_filter
                && (!eq_slots.is_empty() || !bounds.is_empty())
            {
                let flipped_eq: Vec<_> = eq_slots.iter().map(|&(l, r)| (r, l)).collect();
                let flipped_bounds: Vec<_> = bounds
                    .iter()
                    .map(|&(l, r, op)| (r, l, op.flip_comparison().expect("inequality")))
                    .collect();
                let unfiltered = if crate::planner::cardinality::plan_has_filter_or_reduction(left)
                {
                    None
                } else {
                    crate::planner::cardinality::estimated_filter_rows(left, env.stages.catalog)
                };
                collect_targets(
                    right,
                    &flipped_eq,
                    &flipped_bounds,
                    unfiltered,
                    true,
                    env.stages.catalog,
                )
            } else {
                (Vec::new(), Vec::new(), Vec::new(), Vec::new())
            };
            let mut edge = JoinEdge::new(true, keys, targets, true, true);
            edge.composite_keys = composite_keys;
            edge.composite_targets = composite_targets;
            if !matches_hash_exchange(right, &right_keys, workers) {
                edge.peer_partition = Some(Partitioning::Hash(right_keys, workers));
            }
            return Some(edge);
        }
    }

    if !is_broadcast(right) {
        return None;
    }
    if !right_can_filter {
        return None;
    }
    let earlier = earlier_stage_scans(left, keep, env);
    let (keys, targets) = join_filter::broadcast_targets(
        left,
        &earlier,
        right,
        on,
        null_equals_null,
        filter.as_ref(),
        env.stages.catalog,
    )?;
    let (composite_keys, composite_targets) =
        collect_composite_targets(left, &eq_slots, env.stages.catalog);
    let mut edge = JoinEdge::new(false, keys, targets, false, keep);
    edge.composite_keys = composite_keys;
    edge.composite_targets = composite_targets;
    Some(edge)
}
