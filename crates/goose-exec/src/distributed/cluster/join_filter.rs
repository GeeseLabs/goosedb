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

//! Propagates committed exchange keys through passthrough scan columns.
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_vector::TableSource;

use crate::distributed::protocol::KeyRange;
use crate::planner::PhysicalPlan;
use crate::planner::filter_lineage::LineageUse;
use crate::planner::filter_lineage::ProbeScope;
use crate::planner::filter_lineage::filter_origin;
use crate::planner::filter_lineage::join_exprs_are_infallible;
use crate::planner::filter_lineage::probe_columns;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterKind {
    Equality,
    RangeBound(BinaryOp),
}

pub(crate) fn is_supported_filter_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::TimestampMicros
            | DataType::Decimal(..)
            | DataType::Utf8
            | DataType::Binary
    )
}

pub(crate) fn compatible_eq_filter_types(left_ty: &DataType, right_ty: &DataType) -> bool {
    if left_ty == right_ty {
        return is_supported_filter_type(left_ty);
    }
    (left_ty.is_signed_integer() && right_ty.is_signed_integer())
        || (left_ty.is_unsigned_integer() && right_ty.is_unsigned_integer())
}

pub fn all_slots(
    probe: &PhysicalPlan,
    build: &PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
) -> Vec<(usize, usize)> {
    if !on
        .iter()
        .all(|(l, r)| l.is_infallible() && r.is_infallible())
    {
        return Vec::new();
    }
    let (left, right) = (probe.schema(), build.schema());
    goose_ir::properties::equal_key_slots(on, null_safe, &left, &right)
        .filter(|&(l, r)| {
            compatible_eq_filter_types(&left.field(l).data_type, &right.field(r).data_type)
        })
        .collect()
}

fn unwrap_bound_col<'a>(e: &Expr, schema: &'a goose_ir::Schema) -> Option<(usize, &'a DataType)> {
    fn unwrap_col(expr: &Expr, schema: &goose_ir::Schema) -> Option<usize> {
        match expr {
            Expr::Cast { expr, data_type } => {
                let source = expr.data_type(schema).ok()?;
                if source.is_integer()
                    && data_type.is_integer()
                    && source.is_signed_integer() == data_type.is_signed_integer()
                    && source.nominal_byte_width() <= data_type.nominal_byte_width()
                {
                    unwrap_col(expr, schema)
                } else {
                    None
                }
            }
            _ => goose_ir::properties::column_slot(expr, schema),
        }
    }
    let idx = unwrap_col(e, schema)?;
    let ty = &schema.field(idx).data_type;
    is_supported_filter_type(ty).then_some((idx, ty))
}

fn compatible_bound_types(left_ty: &DataType, right_ty: &DataType) -> bool {
    if left_ty == right_ty {
        return is_supported_filter_type(left_ty);
    }
    (left_ty.is_signed_integer() && right_ty.is_signed_integer())
        || (left_ty.is_unsigned_integer() && right_ty.is_unsigned_integer())
        || matches!(
            (left_ty, right_ty),
            (DataType::Decimal(_, s1), DataType::Decimal(_, s2)) if s1 == s2
        )
}

/// Extracts top-level conjunctive residual inequalities `left_col <op> right_col`
/// (`Lt`, `LtEq`, `Gt`, `GtEq`) over integer/date/timestamp columns when all join
/// predicates are proven infallible.
pub fn residual_bounds(
    left: &PhysicalPlan,
    right: &PhysicalPlan,
    on: &[(Expr, Expr)],
    filter: Option<&Expr>,
) -> Vec<(usize, usize, BinaryOp)> {
    let Some(filter) = filter else {
        return Vec::new();
    };
    let (ls, rs) = (left.schema(), right.schema());
    if !join_exprs_are_infallible(on, Some(filter), &ls, &rs) {
        return Vec::new();
    }
    let combined = ls.merge(&rs);
    let left_len = ls.len();
    fn collect(
        expr: &Expr,
        combined: &goose_ir::Schema,
        left_len: usize,
        out: &mut Vec<(usize, usize, BinaryOp)>,
    ) {
        match expr {
            Expr::BinaryExpr {
                left,
                op: BinaryOp::And,
                right,
                ..
            } => {
                collect(left, combined, left_len, out);
                collect(right, combined, left_len, out);
            }
            Expr::BinaryExpr {
                left,
                op: op @ (BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq),
                right,
                ..
            } => {
                let (Some((a_idx, a_ty)), Some((b_idx, b_ty))) = (
                    unwrap_bound_col(left, combined),
                    unwrap_bound_col(right, combined),
                ) else {
                    return;
                };
                if !compatible_bound_types(a_ty, b_ty) {
                    return;
                }
                match (a_idx < left_len, b_idx < left_len) {
                    (true, false) => out.push((a_idx, b_idx - left_len, *op)),
                    (false, true) => out.push((
                        b_idx,
                        a_idx - left_len,
                        op.flip_comparison().expect("inequality"),
                    )),
                    _ => {}
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    collect(filter, &combined, left_len, &mut out);
    out
}

/// Price a second join after a committed domain has reduced its scan. A wide
/// Bloom may admit extra keys: use its bit occupancy as a conservative floor
/// on the fraction of rows priced. No execution decision treats this as exact.
pub(crate) fn committed_scan_rows(
    producer: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<f64> {
    let PhysicalPlan::Exchange { input, .. } = producer else {
        return None;
    };
    let PhysicalPlan::Scan { spec } = input.as_ref() else {
        return None;
    };
    filtered_scan_rows(spec, catalog)
}

pub(crate) fn applied_scan_rows<'a>(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    mut domains: impl Iterator<Item = &'a ScanDomain>,
) -> Option<f64> {
    let membership = filtered_scan_rows(spec, catalog);
    let Some(first) = domains.next() else {
        return membership;
    };
    if first.mask == 0 || domains.any(|d| d.mask == 0) {
        return Some(0.);
    }
    // A narrow committed range is represented only by scan predicates.
    crate::planner::cardinality::estimated_scan_rows(spec, catalog)
        .into_iter()
        .chain(membership)
        .reduce(f64::min)
}

/// Rows passing the most selective scan membership.
fn filtered_scan_rows(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<f64> {
    let source = catalog.get(&spec.table_name)?;
    let rows = source
        .estimated_row_count()
        .map(goose_ir::stats::Estimate::costing_value)? as f64;
    spec.key_sets
        .iter()
        .filter_map(|set| {
            let domain = source
                .estimated_distinct_count(&spec.schema.fields.get(set.slot)?.name)?
                .max(1);
            let occupied: u64 = set.words.iter().map(|w| u64::from(w.count_ones())).sum();
            let bits = set.words.len().checked_mul(64)? as u64;
            let mut fraction = occupied as f64 / domain as f64;
            if set.is_bloom || set.max.abs_diff(set.base) >= bits {
                fraction = fraction.max(occupied as f64 / bits.max(1) as f64);
            }
            Some(rows * fraction.min(1.))
        })
        .reduce(f64::min)
}

/// A completed exchange can prune a grouped peer before its partial aggregate.
pub fn grouped_target(
    left: &mut PhysicalPlan,
    right: &mut PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<crate::distributed::cluster::stage_join::JoinEdge> {
    let (ls, rs) = (left.schema(), right.schema());
    if !on
        .iter()
        .all(|(l, r)| l.is_infallible() && r.is_infallible())
    {
        return None;
    }
    let (target, columns) = crate::planner::filter_lineage::partial_group_targets(right, catalog)?;
    let source = catalog.get(&target.table_name)?;
    for (l, r) in goose_ir::properties::equal_key_slots(on, null_safe, &ls, &rs) {
        let Some(Some(column)) = columns.get(r).copied() else {
            continue;
        };
        if !compatible_eq_filter_types(
            &target.schema.field(column).data_type,
            &ls.field(l).data_type,
        ) {
            continue;
        }
        let Some(domain) = source
            .estimated_distinct_count(&target.schema.field(column).name)
            .or_else(|| {
                source
                    .estimated_row_count()
                    .map(goose_ir::stats::Estimate::costing_value)
            })
        else {
            continue;
        };
        let selective = |rows| crate::planner::build_side::selective(rows, domain as f64);
        let semi = semi_key_build(left, l);
        let observed = matches!(semi, Some(PhysicalPlan::Exchange { partitioning: Partitioning::Broadcast, input }) if crate::planner::cardinality::plan_has_filter_or_reduction(input));
        if observed
            || semi
                .and_then(|input| {
                    crate::planner::cardinality::estimated_filter_rows(input, catalog)
                })
                .is_some_and(selective)
            || probe_columns(left, l, true, false, catalog)
                .iter()
                .any(|(spec, _)| {
                    !spec.filters.is_empty()
                        && crate::planner::cardinality::estimated_scan_rows(spec, catalog)
                            .is_some_and(selective)
                })
        {
            let slot = u32::try_from(l).ok()?;
            let mut edge = crate::distributed::cluster::stage_join::JoinEdge::new(
                true,
                vec![crate::distributed::cluster::stage_join::FilterKeySpec {
                    slot,
                    want_membership: true,
                }],
                vec![crate::distributed::cluster::stage_join::ScanTarget {
                    scan_id: crate::distributed::cluster::stage_join::scan_id(target),
                    column,
                    producer_slot: slot,
                    kind: FilterKind::Equality,
                }],
                false,
                true,
            );
            if observed {
                // The semi-join already needs the filtered broadcast. Its committed
                // row count bounds the distinct matching keys without guessing the
                // selectivity of the build predicate.
                edge.observed_limit =
                    Some(domain as f64 / crate::planner::build_side::FILTER_RATIO as f64);
            }
            return Some(edge);
        }
    }
    None
}

// A semi-join can emit only matching keys of its build. This prices a
// dependency; only the completed producer's actual output is published.
fn semi_key_build(plan: &PhysicalPlan, slot: usize) -> Option<&PhysicalPlan> {
    let PhysicalPlan::Exchange { input, .. } = plan else {
        return None;
    };
    let PhysicalPlan::HashJoin {
        join_type: goose_ir::JoinType::LeftSemi,
        left,
        right,
        on,
        null_equals_null,
        output_projection,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    let (ls, rs) = (left.schema(), right.schema());
    let (slot, _) =
        crate::planner::properties::join_input_slots(slot, ls.len(), output_projection.as_ref());
    let slot = slot?;
    if !goose_ir::properties::equal_key_slots(on, null_equals_null, &ls, &rs)
        .any(|(i, _)| i == slot)
    {
        return None;
    }
    Some(right)
}

fn earlier_columns<'a>(
    plan: &'a mut PhysicalPlan,
    slot: usize,
    earlier: &HashSet<usize>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Vec<(&'a mut TableScanSpec, usize)> {
    let mut found = probe_columns(plan, slot, true, false, catalog);
    found.retain(|(spec, _)| {
        earlier.contains(&crate::distributed::cluster::stage_join::scan_id(spec))
    });
    found
}

/// Only scans in an `earlier` probe-side stage need a broadcast producer's committed key
/// summary. A scan in the same stage already gets the worker's local filter.
pub(crate) fn broadcast_targets(
    left: &mut PhysicalPlan,
    earlier: &HashSet<usize>,
    right: &PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
    filter: Option<&Expr>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<(
    Vec<crate::distributed::cluster::stage_join::FilterKeySpec>,
    Vec<crate::distributed::cluster::stage_join::ScanTarget>,
)> {
    if !crate::planner::cardinality::plan_has_filter_or_reduction(right) {
        return None;
    }
    let eq_slots = all_slots(left, right, on, null_safe);
    let bounds = residual_bounds(left, right, on, filter);
    if eq_slots.is_empty() && bounds.is_empty() {
        return None;
    }
    let rows = crate::planner::cardinality::estimated_filter_rows(right, catalog)?;
    let mut keys = Vec::new();
    let mut targets = Vec::new();
    for (l, r) in eq_slots {
        let Ok(prod) = u32::try_from(r) else {
            continue;
        };
        let build_rows = crate::planner::cardinality::published_probe_keys(right, r, catalog)
            .map_or(rows, |k| k.min(rows));
        let mut found = earlier_columns(left, l, earlier, catalog);
        retain_selective_targets(&mut found, build_rows, catalog);
        if !found.is_empty()
            && crate::distributed::cluster::stage_join::register_filter_key(&mut keys, prod, true)
        {
            for (spec, column) in found {
                targets.push(crate::distributed::cluster::stage_join::ScanTarget {
                    scan_id: crate::distributed::cluster::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::Equality,
                });
            }
        }
    }
    for (l, r, op) in bounds {
        let Ok(prod) = u32::try_from(r) else {
            continue;
        };
        let found = earlier_columns(left, l, earlier, catalog);
        if !found.is_empty()
            && crate::distributed::cluster::stage_join::register_filter_key(&mut keys, prod, false)
        {
            for (spec, column) in found {
                targets.push(crate::distributed::cluster::stage_join::ScanTarget {
                    scan_id: crate::distributed::cluster::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::RangeBound(op),
                });
            }
        }
    }
    (!targets.is_empty()).then_some((keys, targets))
}

/// A statically broadcast build can contain expensive earlier shuffles. Price
/// their reachable scans before adding a stage for a much smaller probe.
pub(crate) fn reversed_broadcast_targets(
    probe: &PhysicalPlan,
    build: &mut PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
    filter: Option<&Expr>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    min_shuffle_bytes: u64,
) -> Option<(
    u32,
    Vec<crate::distributed::cluster::stage_join::FilterKeySpec>,
    Vec<crate::distributed::cluster::stage_join::ScanTarget>,
)> {
    if !ProbeScope::Sharded.safe(probe)
        || !crate::planner::cardinality::plan_has_filter_or_reduction(probe)
    {
        return None;
    }
    let eq_slots = all_slots(probe, build, on, null_safe);
    let &(primary_l, _) = eq_slots.first()?;
    let primary_slot = u32::try_from(primary_l).ok()?;
    let bounds = residual_bounds(probe, build, on, filter);
    let probe_rows = crate::planner::cardinality::estimated_filter_rows(probe, catalog)?;
    let probe_bytes = probe_rows * probe.schema().nominal_row_bytes() as f64;
    let PhysicalPlan::Exchange {
        input,
        partitioning: Partitioning::Broadcast,
    } = build
    else {
        return None;
    };
    let mut keys = Vec::new();
    let mut targets = Vec::new();
    for (l, r) in eq_slots {
        let Ok(prod) = u32::try_from(l) else {
            continue;
        };
        let mut found = probe_columns(input, r, true, true, catalog);
        found.retain(|(spec, slot)| {
            let Some(source) = catalog.get(&spec.table_name) else {
                return false;
            };
            let Some(rows) = crate::planner::cardinality::estimated_scan_rows(spec, catalog) else {
                return false;
            };
            let domain = source
                .estimated_distinct_count(&spec.schema.field(*slot).name)
                .map_or(rows, |ndv| ndv as f64);
            let shuffle_bytes = rows * spec.projected_schema().nominal_row_bytes() as f64;
            probe_rows * 2. < domain
                && crate::planner::build_side::selective(probe_bytes, shuffle_bytes)
                && shuffle_bytes >= min_shuffle_bytes as f64
        });
        if !found.is_empty()
            && crate::distributed::cluster::stage_join::register_filter_key(&mut keys, prod, true)
        {
            for (spec, column) in found {
                targets.push(crate::distributed::cluster::stage_join::ScanTarget {
                    scan_id: crate::distributed::cluster::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::Equality,
                });
            }
        }
    }
    if targets.is_empty() {
        return None;
    }
    for (l, r, op) in bounds {
        let Ok(prod) = u32::try_from(l) else {
            continue;
        };
        let flipped = op.flip_comparison().expect("inequality");
        let found = probe_columns(input, r, true, true, catalog);
        if !found.is_empty()
            && crate::distributed::cluster::stage_join::register_filter_key(&mut keys, prod, false)
        {
            for (spec, column) in found {
                targets.push(crate::distributed::cluster::stage_join::ScanTarget {
                    scan_id: crate::distributed::cluster::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::RangeBound(flipped),
                });
            }
        }
    }
    Some((primary_slot, keys, targets))
}

/// Largest expected share of a clustered scan's storage units that may still hold a build key
/// for the key summary to be worth publishing.
const MAX_SURVIVING_UNIT_FRACTION: f64 = 0.5;

/// Keep the scans whose key domain, compared with the producer's row count, lets the
/// published keys discard many probe rows. Fewer distinct values than that still prune a
/// scan clustered on the key: each build key reaches only the storage units whose bounds
/// contain it, so `build_rows` times the mean unit spread bounds the share of units read.
pub fn retain_selective_targets(
    targets: &mut Vec<(&mut TableScanSpec, usize)>,
    build_rows: f64,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) {
    if !build_rows.is_finite() || build_rows < 0.0 {
        targets.clear();
        return;
    }
    targets.retain(|(spec, slot)| {
        let Some(source) = catalog.get(&spec.table_name) else {
            return false;
        };
        let column = &spec.schema.field(*slot).name;
        source
            .estimated_distinct_count(column)
            .or_else(|| {
                source
                    .estimated_row_count()
                    .map(goose_ir::stats::Estimate::costing_value)
            })
            .is_some_and(|domain| crate::planner::build_side::selective(build_rows, domain as f64))
            || source
                .estimated_key_spread(column, &spec.filters)
                .is_some_and(|spread| {
                    spread.is_finite()
                        && spread > 0.0
                        && spread < 1.0
                        && build_rows * spread < MAX_SURVIVING_UNIT_FRACTION
                })
    });
}

/// The input which supplied the published values bounds their distinct count,
/// even when joining a few probe rows produces many matching build keys.
pub fn key_source_exchange(plan: &PhysicalPlan, slot: usize) -> Option<u64> {
    let (source, _) = filter_origin(plan, slot, LineageUse::ExchangeSource)?;
    match source {
        PhysicalPlan::ExchangeSource { exchange_id, .. } => Some(*exchange_id),
        _ => None,
    }
}

pub struct ScanDomain {
    min: i64,
    max: i64,
    mask: u64,
    pub set: Option<goose_ir::ScanKeySet>,
    pub typed_bounds: Option<(ScalarValue, ScalarValue)>,
    pub bloom_words: Option<Arc<Vec<u64>>>,
}

impl From<KeyRange> for ScanDomain {
    fn from(mut key: KeyRange) -> Self {
        if key.typed_bounds.is_tracked() {
            let mask = key.mask;
            let typed_bounds = key.typed_bounds.take_pair();
            let bloom_words = key.into_bloom_words();
            Self {
                min: 0,
                max: 0,
                mask,
                set: None,
                typed_bounds,
                bloom_words,
            }
        } else {
            let min = key.min;
            let max = key.max;
            let mask = key.mask;
            let is_bloom = key.is_bloom;
            let set = key.into_scan_set(0);
            let bloom_words = set
                .as_ref()
                .filter(|s| s.is_bloom || is_bloom)
                .map(|s| Arc::clone(&s.words));
            Self {
                min,
                max,
                mask,
                set,
                typed_bounds: None,
                bloom_words,
            }
        }
    }
}

/// Cross-stage composite-key 64-bit hash Bloom domain attached to a scan covering all key columns.
pub struct CompositeScanDomain {
    pub mask: u64,
    pub bloom_words: Option<Arc<Vec<u64>>>,
}

impl From<KeyRange> for CompositeScanDomain {
    fn from(key: KeyRange) -> Self {
        let mask = key.mask;
        let bloom_words = key.into_bloom_words();
        Self { mask, bloom_words }
    }
}

impl CompositeScanDomain {
    pub fn attach(
        &self,
        spec: &mut TableScanSpec,
        columns: &[usize],
    ) -> Option<crate::distributed::dispatch::StageScanBloom> {
        if self.mask == 0 {
            spec.filters.push(lit(false));
            return None;
        }
        let words = self.bloom_words.as_ref()?;
        let col_slots: Vec<u32> = columns
            .iter()
            .map(|&c| u32::try_from(c).ok())
            .collect::<Option<Vec<_>>>()?;
        if col_slots.len() < 2 {
            return None;
        }
        Some(crate::distributed::dispatch::StageScanBloom {
            table_name: spec.table_name.clone(),
            col_slots,
            utf8_bounds: None,
            is_empty: false,
            words: Arc::clone(words),
        })
    }
}

/// Bloom probes per key (`BloomFilter::insert_block_hash`).
const BLOOM_PROBES: f64 = 3.0;
/// A Bloom holding at least this fraction of the target column's distinct values
/// rejects too few rows to pay for its per-row probe.
const USELESS_BLOOM_KEY_FRACTION: f64 = 0.85;

/// Estimated fraction of target rows a bloom passes, and whether it is worth probing.
fn bloom_words_pass_rate(words: &[u64], target_ndv: Option<u64>) -> (f64, bool) {
    let ones: u64 = words.iter().map(|w| u64::from(w.count_ones())).sum();
    let bits = (words.len() as u64).saturating_mul(64).max(1);
    let p = ones as f64 / bits as f64;
    let false_positive = p.powi(3);
    let Some(ndv) = target_ndv.filter(|&n| n > 0) else {
        return (false_positive, true);
    };
    let keys = -(bits as f64 / BLOOM_PROBES) * (1.0 - p).max(1e-9).ln();
    let ndv = ndv as f64;
    (
        (keys / ndv).min(1.0).max(false_positive),
        keys < USELESS_BLOOM_KEY_FRACTION * ndv,
    )
}

/// Deduplicates and caps `extended_scan_blooms` to the wire limits enforced by
/// `validate_split_policy` (`<= KeyRange::MAX_FILTER_KEYS * 2` entries and
/// `sum(words.len()) <= KeyRange::MAX_WORDS`), keeping the most selective filters.
pub fn cap_extended_scan_blooms(blooms: &mut Vec<crate::distributed::dispatch::StageScanBloom>) {
    if blooms.is_empty() {
        return;
    }
    let score = |b: &crate::distributed::dispatch::StageScanBloom| -> (u8, f64, usize) {
        if b.is_empty {
            (0, 0.0, 0)
        } else {
            let (rate, _) = bloom_words_pass_rate(&b.words, None);
            (1, rate, b.words.len())
        }
    };
    let cmp_score = |a: &(u8, f64, usize), b: &(u8, f64, usize)| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.total_cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    };
    // Keep the most selective bloom per `(table_name, col_slots)` key.
    let mut deduped: Vec<crate::distributed::dispatch::StageScanBloom> =
        Vec::with_capacity(blooms.len());
    for candidate in blooms.drain(..) {
        if let Some(existing) = deduped.iter_mut().find(|old| {
            old.table_name == candidate.table_name && old.col_slots == candidate.col_slots
        }) {
            if cmp_score(&score(&candidate), &score(existing)).is_lt() {
                *existing = candidate;
            }
        } else {
            deduped.push(candidate);
        }
    }
    let max_entries = KeyRange::MAX_FILTER_KEYS * 2;
    let total_words = |items: &[crate::distributed::dispatch::StageScanBloom]| -> usize {
        items
            .iter()
            .fold(0usize, |acc, b| acc.saturating_add(b.words.len()))
    };
    while deduped.len() > max_entries || total_words(&deduped) > KeyRange::MAX_WORDS {
        let worst = (0..deduped.len())
            .max_by(|&a, &b| cmp_score(&score(&deduped[a]), &score(&deduped[b])))
            .expect("over a limit implies at least one bloom");
        deduped.swap_remove(worst);
    }
    *blooms = deduped;
}

/// Estimated fraction of target rows a membership passes, and whether it is worth
/// probing. `target_ndv` is the distinct count of the scanned column, when known.
pub fn pass_rate(set: &goose_ir::ScanKeySet, target_ndv: Option<u64>) -> (f64, bool) {
    let ones: u64 = set.words.iter().map(|w| u64::from(w.count_ones())).sum();
    let bits = (set.words.len() as u64).saturating_mul(64).max(1);
    let span = set.max.abs_diff(set.base).saturating_add(1);
    if !(set.is_bloom || span > bits) {
        return (ones as f64 / span.min(bits) as f64, true);
    }
    bloom_words_pass_rate(&set.words, target_ndv)
}

impl ScanDomain {
    pub fn attach_kind(
        &self,
        spec: &mut TableScanSpec,
        slot: usize,
        kind: FilterKind,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) -> Option<crate::distributed::dispatch::StageScanBloom> {
        match kind {
            FilterKind::Equality => self.attach(spec, slot, catalog),
            FilterKind::RangeBound(op) => {
                apply_range_bound(
                    spec,
                    slot,
                    op,
                    self.min,
                    self.max,
                    self.mask,
                    self.typed_bounds.as_ref(),
                );
                None
            }
        }
    }

    /// Every published range remains conjunctive. A scan keeps at most one
    /// membership per column, the most selective on a collision, and the most
    /// selective ones within the exchange key and word limits.
    pub fn attach(
        &self,
        spec: &mut TableScanSpec,
        slot: usize,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) -> Option<crate::distributed::dispatch::StageScanBloom> {
        if self.mask == 0 {
            spec.filters.push(lit(false));
            return None;
        }
        let target_ty = spec.schema.field(slot).data_type.clone();
        if let Some((lo, hi)) = &self.typed_bounds {
            // The scan can be reached through a grouped or projected key.
            // Check the final target before attaching either bounds or membership.
            if !compatible_eq_filter_types(&lo.data_type(), &target_ty) {
                return None;
            }
            apply_typed_bounds(spec, slot, lo, hi);
            let words = self.bloom_words.as_ref()?;
            let ndv = catalog
                .get(&spec.table_name)
                .and_then(|s| s.estimated_distinct_count(&spec.schema.field(slot).name));
            let (_, useful) = bloom_words_pass_rate(words, ndv);
            if !useful {
                return None;
            }
            let utf8_bounds = match (&target_ty, lo, hi) {
                (DataType::Utf8, ScalarValue::Utf8(a), ScalarValue::Utf8(b)) => {
                    Some((a.clone(), b.clone()))
                }
                _ => None,
            };
            let slot_u32 = u32::try_from(slot).ok()?;
            return Some(crate::distributed::dispatch::StageScanBloom {
                table_name: spec.table_name.clone(),
                col_slots: vec![slot_u32],
                utf8_bounds,
                is_empty: false,
                words: Arc::clone(words),
            });
        }
        if matches!(
            target_ty,
            DataType::Utf8
                | DataType::Binary
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Decimal(..)
        ) {
            // Typed bounds were dropped (e.g. oversized variable-width value); still push Bloom.
            let words = self.bloom_words.as_ref()?;
            let ndv = catalog
                .get(&spec.table_name)
                .and_then(|s| s.estimated_distinct_count(&spec.schema.field(slot).name));
            let (_, useful) = bloom_words_pass_rate(words, ndv);
            if !useful {
                return None;
            }
            let slot_u32 = u32::try_from(slot).ok()?;
            return Some(crate::distributed::dispatch::StageScanBloom {
                table_name: spec.table_name.clone(),
                col_slots: vec![slot_u32],
                utf8_bounds: None,
                is_empty: false,
                words: Arc::clone(words),
            });
        }
        // A short temporal span fits entirely in the residue mask. Align its
        // bits to the scan's word boundary, including spans crossing epoch zero.
        let span = self.max.abs_diff(self.min);
        let narrow = matches!(target_ty, DataType::Date32 | DataType::TimestampMicros)
            && span < 64
            && u64::from(self.mask.count_ones()) * 2 <= span + 1;
        let temporal_set = narrow.then(|| {
            let base = self.min & !63;
            let first = u64::MAX << (self.min & 63);
            let mut words = vec![self.mask & first];
            if self.max - base >= 64 {
                words.push(self.mask & !first);
            }
            goose_ir::ScanKeySet {
                base,
                max: self.max,
                slot,
                is_bloom: false,
                words: Arc::new(words),
            }
        });
        // Keep plain bounds for zone maps when the scan has exact membership.
        let mask = if narrow { u64::MAX } else { self.mask };
        apply(spec, slot, self.min, self.max, mask);
        if matches!(target_ty, DataType::Int8 | DataType::Int16) {
            let words = self.bloom_words.as_ref()?;
            let ndv = catalog
                .get(&spec.table_name)
                .and_then(|s| s.estimated_distinct_count(&spec.schema.field(slot).name));
            let (_, useful) = bloom_words_pass_rate(words, ndv);
            if !useful {
                return None;
            }
            let slot_u32 = u32::try_from(slot).ok()?;
            return Some(crate::distributed::dispatch::StageScanBloom {
                table_name: spec.table_name.clone(),
                col_slots: vec![slot_u32],
                utf8_bounds: None,
                is_empty: false,
                words: Arc::clone(words),
            });
        }
        let set = self.set.as_ref().or(temporal_set.as_ref())?;
        if matches!(target_ty, DataType::Int32 | DataType::Date32)
            && (i32::try_from(set.base).is_err() || i32::try_from(set.max).is_err())
        {
            return None;
        }
        let source = catalog.get(&spec.table_name);
        let rate = |set: &goose_ir::ScanKeySet| {
            let ndv = source.and_then(|source| {
                source.estimated_distinct_count(&spec.schema.field(set.slot).name)
            });
            pass_rate(set, ndv)
        };
        let mut mapped = set.clone();
        mapped.slot = slot;
        let (new_rate, useful) = rate(&mapped);
        if !useful {
            return None;
        }
        let mut sets = std::mem::take(&mut spec.key_sets);
        match sets.iter_mut().find(|old| old.slot == slot) {
            Some(old) if rate(old).0 <= new_rate => {}
            Some(old) => *old = mapped,
            None => sets.push(mapped),
        }
        let words =
            |sets: &[goose_ir::ScanKeySet]| -> usize { sets.iter().map(|s| s.words.len()).sum() };
        while sets.len() > KeyRange::MAX_FILTER_KEYS || words(&sets) > KeyRange::MAX_WORDS {
            let worst = (0..sets.len())
                .max_by(|&a, &b| rate(&sets[a]).0.total_cmp(&rate(&sets[b]).0))
                .expect("over a limit implies a membership");
            sets.swap_remove(worst);
        }
        spec.key_sets = sets;
        None
    }
}

fn signed_domain_bounds(dt: &DataType) -> Option<(i64, i64)> {
    match dt {
        DataType::Int8 => Some((i64::from(i8::MIN), i64::from(i8::MAX))),
        DataType::Int16 => Some((i64::from(i16::MIN), i64::from(i16::MAX))),
        DataType::Int32 | DataType::Date32 => Some((i64::from(i32::MIN), i64::from(i32::MAX))),
        DataType::Int64 | DataType::TimestampMicros => Some((i64::MIN, i64::MAX)),
        _ => None,
    }
}

fn signed_scalar(dt: &DataType, n: i64) -> ScalarValue {
    match dt {
        DataType::Int8 => ScalarValue::Int8(n as i8),
        DataType::Int16 => ScalarValue::Int16(n as i16),
        DataType::Int32 => ScalarValue::Int32(n as i32),
        DataType::Date32 => ScalarValue::Date32(n as i32),
        DataType::TimestampMicros => ScalarValue::TimestampMicros(n),
        _ => ScalarValue::Int64(n),
    }
}

fn clamp_scalar_range_to_target(
    lo: &ScalarValue,
    hi: &ScalarValue,
    target: &DataType,
) -> Option<Result<(ScalarValue, ScalarValue), ()>> {
    if lo.data_type() == *target && hi.data_type() == *target {
        return Some(Ok((lo.clone(), hi.clone())));
    }
    if target.is_signed_integer() {
        let to_i64 = |sv: &ScalarValue| match *sv {
            ScalarValue::Int8(v) => Some(i64::from(v)),
            ScalarValue::Int16(v) => Some(i64::from(v)),
            ScalarValue::Int32(v) => Some(i64::from(v)),
            ScalarValue::Int64(v) => Some(v),
            _ => None,
        };
        let (a, b) = (to_i64(lo)?, to_i64(hi)?);
        let (dom_lo, dom_hi) = signed_domain_bounds(target)?;
        let c_lo = a.max(dom_lo);
        let c_hi = b.min(dom_hi);
        if c_lo > c_hi {
            return Some(Err(()));
        }
        return Some(Ok((
            signed_scalar(target, c_lo),
            signed_scalar(target, c_hi),
        )));
    }
    if target.is_unsigned_integer() {
        let to_u64 = |sv: &ScalarValue| match *sv {
            ScalarValue::UInt8(v) => Some(u64::from(v)),
            ScalarValue::UInt16(v) => Some(u64::from(v)),
            ScalarValue::UInt32(v) => Some(u64::from(v)),
            ScalarValue::UInt64(v) => Some(v),
            _ => None,
        };
        let (a, b) = (to_u64(lo)?, to_u64(hi)?);
        let dom_hi = match target {
            DataType::UInt8 => u64::from(u8::MAX),
            DataType::UInt16 => u64::from(u16::MAX),
            DataType::UInt32 => u64::from(u32::MAX),
            DataType::UInt64 => u64::MAX,
            _ => return None,
        };
        let c_lo = a;
        let c_hi = b.min(dom_hi);
        if c_lo > c_hi {
            return Some(Err(()));
        }
        let mk = |n: u64| match target {
            DataType::UInt8 => ScalarValue::UInt8(n as u8),
            DataType::UInt16 => ScalarValue::UInt16(n as u16),
            DataType::UInt32 => ScalarValue::UInt32(n as u32),
            DataType::UInt64 => ScalarValue::UInt64(n),
            _ => unreachable!(),
        };
        return Some(Ok((mk(c_lo), mk(c_hi))));
    }
    if let (
        DataType::Decimal(tp, ts),
        ScalarValue::Decimal128(lv, _, ls),
        ScalarValue::Decimal128(hv, _, hs),
    ) = (target, lo, hi)
        && ls == ts
        && hs == ts
    {
        let limit = 10i128.checked_pow(u32::from(*tp))?.saturating_sub(1);
        let c_lo = (*lv).max(-limit);
        let c_hi = (*hv).min(limit);
        if c_lo > c_hi {
            return Some(Err(()));
        }
        return Some(Ok((
            ScalarValue::Decimal128(c_lo, *tp, *ts),
            ScalarValue::Decimal128(c_hi, *tp, *ts),
        )));
    }
    None
}

fn apply_typed_bounds(spec: &mut TableScanSpec, slot: usize, lo: &ScalarValue, hi: &ScalarValue) {
    let field = spec.schema.field(slot);
    let Some(clamped) = clamp_scalar_range_to_target(lo, hi, &field.data_type) else {
        return;
    };
    let (lo, hi) = match clamped {
        Ok(pair) => pair,
        Err(()) => {
            spec.filters.push(lit(false));
            return;
        }
    };
    let column = col_ref(field);
    let predicate = if lo == hi {
        binary(column, BinaryOp::Eq, lit(lo))
    } else {
        binary(
            binary(column.clone(), BinaryOp::GtEq, lit(lo)),
            BinaryOp::And,
            binary(column, BinaryOp::LtEq, lit(hi)),
        )
    };
    spec.filters.push(predicate);
}

pub fn apply(spec: &mut TableScanSpec, slot: usize, min: i64, max: i64, mask: u64) {
    let field = spec.schema.field(slot);
    let column = col_ref(field);
    if mask == 0 {
        spec.filters.push(lit(false));
        return;
    }
    let Some((dom_lo, dom_hi)) = signed_domain_bounds(&field.data_type) else {
        return;
    };
    let clamped_min = min.max(dom_lo);
    let clamped_max = max.min(dom_hi);
    if clamped_min > clamped_max {
        spec.filters.push(lit(false));
        return;
    }
    let val = |n: i64| lit(signed_scalar(&field.data_type, n));
    // In a wide range, distinct integers can share a mask bit. Use it only to reject
    // absent residues on Int32/Int64. Keep the range separate so file readers can prune row groups.
    if matches!(field.data_type, DataType::Int32 | DataType::Int64)
        && clamped_max.abs_diff(clamped_min) >= 64
        && (1..=8).contains(&mask.count_ones())
    {
        spec.filters.push(Expr::InList {
            expr: Box::new(binary(column.clone(), BinaryOp::BitAnd, val(63))),
            list: (0..64).filter(|n| mask & (1 << n) != 0).map(val).collect(),
            negated: false,
        });
    }
    let predicate = if clamped_min == clamped_max {
        binary(column, BinaryOp::Eq, val(clamped_min))
    } else if clamped_max.abs_diff(clamped_min) < 64
        && u64::from(mask.count_ones()) <= clamped_max.abs_diff(clamped_min) / 2
    {
        let values: Vec<Expr> = (clamped_min..=clamped_max)
            .filter(|n| mask & (1 << (*n as u64 & 63)) != 0)
            .map(val)
            .collect();
        if values.is_empty() {
            lit(false)
        } else {
            Expr::InList {
                expr: Box::new(column),
                list: values,
                negated: false,
            }
        }
    } else {
        binary(
            binary(column.clone(), BinaryOp::GtEq, val(clamped_min)),
            BinaryOp::And,
            binary(column, BinaryOp::LtEq, val(clamped_max)),
        )
    };
    spec.filters.push(predicate);
}

fn apply_typed_range_bound(
    spec: &mut TableScanSpec,
    slot: usize,
    op: BinaryOp,
    lo: &ScalarValue,
    hi: &ScalarValue,
) {
    let field = spec.schema.field(slot);
    let target = &field.data_type;
    let bound = match op {
        BinaryOp::Lt | BinaryOp::LtEq => hi,
        BinaryOp::Gt | BinaryOp::GtEq => lo,
        _ => return,
    };
    let column = col_ref(field);
    if bound.data_type() == *target {
        spec.filters.push(binary(column, op, lit(bound.clone())));
        return;
    }
    if target.is_signed_integer() {
        let to_i128 = |sv: &ScalarValue| match *sv {
            ScalarValue::Int8(v) => Some(i128::from(v)),
            ScalarValue::Int16(v) => Some(i128::from(v)),
            ScalarValue::Int32(v) => Some(i128::from(v)),
            ScalarValue::Int64(v) => Some(i128::from(v)),
            _ => None,
        };
        let (Some(b), Some((dom_min_64, dom_max_64))) =
            (to_i128(bound), signed_domain_bounds(target))
        else {
            return;
        };
        let (dom_min, dom_max) = (i128::from(dom_min_64), i128::from(dom_max_64));
        let (valid_lo, valid_hi) = match op {
            BinaryOp::Lt => (dom_min, b - 1),
            BinaryOp::LtEq => (dom_min, b),
            BinaryOp::Gt => (b + 1, dom_max),
            BinaryOp::GtEq => (b, dom_max),
            _ => return,
        };
        let c_lo = valid_lo.max(dom_min);
        let c_hi = valid_hi.min(dom_max);
        if c_lo > c_hi {
            spec.filters.push(lit(false));
            return;
        }
        if c_lo == dom_min && c_hi == dom_max {
            return;
        }
        let predicate = match op {
            BinaryOp::Lt | BinaryOp::LtEq => binary(
                column,
                BinaryOp::LtEq,
                lit(signed_scalar(target, c_hi as i64)),
            ),
            BinaryOp::Gt | BinaryOp::GtEq => binary(
                column,
                BinaryOp::GtEq,
                lit(signed_scalar(target, c_lo as i64)),
            ),
            _ => return,
        };
        spec.filters.push(predicate);
        return;
    }
    if target.is_unsigned_integer() {
        let to_i128 = |sv: &ScalarValue| match *sv {
            ScalarValue::UInt8(v) => Some(i128::from(v)),
            ScalarValue::UInt16(v) => Some(i128::from(v)),
            ScalarValue::UInt32(v) => Some(i128::from(v)),
            ScalarValue::UInt64(v) => Some(i128::from(v)),
            _ => None,
        };
        let Some(b) = to_i128(bound) else {
            return;
        };
        let dom_min = 0i128;
        let dom_max = match target {
            DataType::UInt8 => i128::from(u8::MAX),
            DataType::UInt16 => i128::from(u16::MAX),
            DataType::UInt32 => i128::from(u32::MAX),
            DataType::UInt64 => i128::from(u64::MAX),
            _ => return,
        };
        let (valid_lo, valid_hi) = match op {
            BinaryOp::Lt => (dom_min, b - 1),
            BinaryOp::LtEq => (dom_min, b),
            BinaryOp::Gt => (b + 1, dom_max),
            BinaryOp::GtEq => (b, dom_max),
            _ => return,
        };
        let c_lo = valid_lo.max(dom_min);
        let c_hi = valid_hi.min(dom_max);
        if c_lo > c_hi {
            spec.filters.push(lit(false));
            return;
        }
        if c_lo == dom_min && c_hi == dom_max {
            return;
        }
        let mk = |n: u64| match target {
            DataType::UInt8 => ScalarValue::UInt8(n as u8),
            DataType::UInt16 => ScalarValue::UInt16(n as u16),
            DataType::UInt32 => ScalarValue::UInt32(n as u32),
            DataType::UInt64 => ScalarValue::UInt64(n),
            _ => unreachable!(),
        };
        let predicate = match op {
            BinaryOp::Lt | BinaryOp::LtEq => binary(column, BinaryOp::LtEq, lit(mk(c_hi as u64))),
            BinaryOp::Gt | BinaryOp::GtEq => binary(column, BinaryOp::GtEq, lit(mk(c_lo as u64))),
            _ => return,
        };
        spec.filters.push(predicate);
        return;
    }
    if let (DataType::Decimal(tp, ts), ScalarValue::Decimal128(bv, _, bs)) = (target, bound)
        && bs == ts
        && let Some(limit) = 10i128
            .checked_pow(u32::from(*tp))
            .map(|p| p.saturating_sub(1))
    {
        let (dom_min, dom_max) = (-limit, limit);
        match op {
            BinaryOp::Lt => {
                if *bv > dom_max {
                    return;
                }
                if *bv <= dom_min {
                    spec.filters.push(lit(false));
                    return;
                }
                spec.filters.push(binary(
                    column,
                    BinaryOp::Lt,
                    lit(ScalarValue::Decimal128(*bv, *tp, *ts)),
                ));
            }
            BinaryOp::LtEq => {
                if *bv >= dom_max {
                    return;
                }
                if *bv < dom_min {
                    spec.filters.push(lit(false));
                    return;
                }
                spec.filters.push(binary(
                    column,
                    BinaryOp::LtEq,
                    lit(ScalarValue::Decimal128(*bv, *tp, *ts)),
                ));
            }
            BinaryOp::Gt => {
                if *bv < dom_min {
                    return;
                }
                if *bv >= dom_max {
                    spec.filters.push(lit(false));
                    return;
                }
                spec.filters.push(binary(
                    column,
                    BinaryOp::Gt,
                    lit(ScalarValue::Decimal128(*bv, *tp, *ts)),
                ));
            }
            BinaryOp::GtEq => {
                if *bv <= dom_min {
                    return;
                }
                if *bv > dom_max {
                    spec.filters.push(lit(false));
                    return;
                }
                spec.filters.push(binary(
                    column,
                    BinaryOp::GtEq,
                    lit(ScalarValue::Decimal128(*bv, *tp, *ts)),
                ));
            }
            _ => {}
        }
    }
}

fn apply_range_bound(
    spec: &mut TableScanSpec,
    slot: usize,
    op: BinaryOp,
    min: i64,
    max: i64,
    mask: u64,
    typed_bounds: Option<&(ScalarValue, ScalarValue)>,
) {
    if mask == 0 {
        spec.filters.push(lit(false));
        return;
    }
    if let Some((lo, hi)) = typed_bounds {
        apply_typed_range_bound(spec, slot, op, lo, hi);
        return;
    }
    let field = spec.schema.field(slot);
    let Some((dom_min_64, dom_max_64)) = signed_domain_bounds(&field.data_type) else {
        return;
    };
    let (dom_min, dom_max) = (i128::from(dom_min_64), i128::from(dom_max_64));
    let (lo_128, hi_128) = match op {
        BinaryOp::Lt => (dom_min, (max as i128) - 1),
        BinaryOp::LtEq => (dom_min, max as i128),
        BinaryOp::Gt => ((min as i128) + 1, dom_max),
        BinaryOp::GtEq => (min as i128, dom_max),
        _ => return,
    };
    let lo = lo_128.max(dom_min);
    let hi = hi_128.min(dom_max);
    if lo > hi {
        spec.filters.push(lit(false));
        return;
    }
    if lo == dom_min && hi == dom_max {
        return;
    }
    let column = col_ref(field);
    let val = |n: i64| lit(signed_scalar(&field.data_type, n));
    let predicate = match op {
        BinaryOp::Lt | BinaryOp::LtEq => binary(column, BinaryOp::LtEq, val(hi as i64)),
        BinaryOp::Gt | BinaryOp::GtEq => binary(column, BinaryOp::GtEq, val(lo as i64)),
        _ => return,
    };
    spec.filters.push(predicate);
}
