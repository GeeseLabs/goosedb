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

//! Certified integer column bounds across logical plans, shared by logical
//! optimization and physical planning.

use std::cell::RefCell;
use std::collections::HashMap;

use crate::AggFunc;
use crate::BinaryOp;
use crate::Expr;
use crate::JoinType;
use crate::LogicalPlan;
use crate::Schema;
use crate::StatisticsProvider;
use crate::WindowExpr;
use crate::WindowFunc;
use crate::domain::ProvenDomain;
use crate::properties::NumericBound;
use crate::properties::SchemaSlotIndex;
use crate::properties::checked_integer_bound;
use crate::properties::column_slot;
use crate::properties::cte_replay_slots;
use crate::properties::equal_slots;
use crate::properties::expr_numeric_bound;
use crate::split_conjunction_ref;
use crate::stats::cardinality::estimate_with_evidence;

#[cfg(feature = "test-utils")]
std::thread_local! {
    static TEST_COLUMN_BOUNDS_COMPUTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_EXACT_SLOTS_EXTRACTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_EXACT_PROPS_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_FILTER_CONJUNCTS_EXAMINED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_FILTER_RANGE_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_FILTER_SCHEMA_LOADS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "test-utils")]
pub fn reset_bounds_test_counters() {
    TEST_COLUMN_BOUNDS_COMPUTES.with(|c| c.set(0));
    TEST_EXACT_PROPS_NODES.with(|c| c.set(0));
    TEST_EXACT_SLOTS_EXTRACTED.with(|c| c.set(0));
    TEST_FILTER_CONJUNCTS_EXAMINED.with(|c| c.set(0));
    TEST_FILTER_RANGE_WORK.with(|c| c.set(0));
    TEST_FILTER_SCHEMA_LOADS.with(|c| c.set(0));
}

#[cfg(feature = "test-utils")]
pub fn bounds_test_counters() -> (usize, usize, usize) {
    (
        TEST_COLUMN_BOUNDS_COMPUTES.with(std::cell::Cell::get),
        TEST_EXACT_PROPS_NODES.with(std::cell::Cell::get),
        TEST_EXACT_SLOTS_EXTRACTED.with(std::cell::Cell::get),
    )
}

#[cfg(feature = "test-utils")]
pub fn filter_bounds_test_counters() -> (usize, usize, usize) {
    (
        TEST_FILTER_CONJUNCTS_EXAMINED.with(std::cell::Cell::get),
        TEST_FILTER_RANGE_WORK.with(std::cell::Cell::get),
        TEST_FILTER_SCHEMA_LOADS.with(std::cell::Cell::get),
    )
}

pub type IntBound = (i128, i128);

/// Bounds enclose non-null values only. Caches misses as well as proofs, and
/// drops a node's entire bucket when a mutable rewrite takes or replaces it.
#[derive(Default)]
pub struct BoundsCache {
    producer_schemas: HashMap<usize, Schema>,
    replay_slots: HashMap<usize, Vec<Option<usize>>>,
    bounds: HashMap<usize, HashMap<usize, Option<IntBound>>>,
    filter_bounds: HashMap<usize, HashMap<usize, IntBound>>,
}

impl BoundsCache {
    pub fn forget_node(&mut self, ptr: usize) {
        self.producer_schemas.remove(&ptr);
        self.replay_slots.remove(&ptr);
        self.bounds.remove(&ptr);
        self.filter_bounds.remove(&ptr);
    }

    #[cfg(feature = "test-utils")]
    pub fn cached_slot_count(&self) -> usize {
        self.bounds.values().map(HashMap::len).sum()
    }
}

/// Read-only scoped view over a [`BoundsCache`] for immutable region walks.
pub struct BoundLookup<'a> {
    stats: Option<&'a dyn StatisticsProvider>,
    ctes: &'a HashMap<u64, &'a LogicalPlan>,
    cache: RefCell<BoundsCache>,
}

impl<'a> BoundLookup<'a> {
    pub fn new(
        stats: Option<&'a dyn StatisticsProvider>,
        ctes: &'a HashMap<u64, &'a LogicalPlan>,
    ) -> Self {
        Self {
            stats,
            ctes,
            cache: RefCell::default(),
        }
    }

    pub fn column(&self, plan: &LogicalPlan, slot: usize) -> Option<NumericBound> {
        column_bounds(
            plan,
            slot,
            self.ctes,
            self.stats,
            &mut self.cache.borrow_mut(),
        )
        .map(|(lo, hi)| NumericBound::Integer(lo, hi))
    }

    #[cfg(feature = "test-utils")]
    pub fn cached_slot_count(&self) -> usize {
        self.cache.borrow().cached_slot_count()
    }
}

fn single_slot(expr: &Expr, resolve: impl Fn(&Expr) -> Option<usize>) -> Option<usize> {
    let mut found = None;
    let invalid = expr.any_expr(&mut |e| {
        if !matches!(e, Expr::Column { .. }) {
            return false;
        }
        let Some(i) = resolve(e) else { return true };
        found.replace(i).is_some_and(|prior| prior != i)
    });
    (!invalid).then_some(found).flatten()
}

fn filter_slot_restriction(
    plan_ptr: usize,
    predicate: &Expr,
    input: &LogicalPlan,
    index: usize,
    cache: &mut BoundsCache,
) -> Option<IntBound> {
    cache
        .filter_bounds
        .entry(plan_ptr)
        .or_insert_with(|| {
            #[cfg(feature = "test-utils")]
            TEST_FILTER_SCHEMA_LOADS.with(|c| c.set(c.get() + 1));
            let schema_cow = input.schema_ref();
            let schema = schema_cow.as_ref();
            let mut terms = Vec::new();
            let mut stack = vec![predicate];
            while let Some(e) = stack.pop() {
                match e {
                    Expr::BinaryExpr {
                        left,
                        op: BinaryOp::And,
                        right,
                        ..
                    } => {
                        stack.push(right);
                        stack.push(left);
                    }
                    leaf => terms.push(leaf),
                }
            }
            let fast_index =
                (terms.len() > 8 && schema.len() > 16).then(|| SchemaSlotIndex::new(schema));
            let mut slot_hulls: HashMap<usize, IntBound> = HashMap::new();
            for term in terms {
                #[cfg(feature = "test-utils")]
                TEST_FILTER_CONJUNCTS_EXAMINED.with(|c| c.set(c.get() + 1));
                let resolved = if let Some(idx) = &fast_index {
                    let Some(col_slot) = single_slot(term, |e| idx.unique_slot(e)) else {
                        continue;
                    };
                    let field = schema.field(col_slot);
                    if !field.data_type.is_integer() {
                        continue;
                    }
                    let mini = Schema::new(vec![field.clone()]);
                    ProvenDomain::from_predicate(term, &mini).map(|(_, d)| (col_slot, d))
                } else {
                    ProvenDomain::from_predicate(term, schema)
                };
                let Some((col_slot, domain)) = resolved else {
                    continue;
                };
                #[cfg(feature = "test-utils")]
                TEST_FILTER_RANGE_WORK.with(|c| c.set(c.get() + 1));
                if let Some(NumericBound::Integer(lo, hi)) = domain.to_numeric_bound() {
                    slot_hulls
                        .entry(col_slot)
                        .and_modify(|(cur_lo, cur_hi)| {
                            *cur_lo = (*cur_lo).max(lo);
                            *cur_hi = (*cur_hi).min(hi);
                        })
                        .or_insert((lo, hi));
                }
            }
            slot_hulls.retain(|_, (lo, hi)| lo <= hi);
            slot_hulls
        })
        .get(&index)
        .copied()
}

pub fn expr_bounds(
    expr: &Expr,
    input: &LogicalPlan,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
    cache: &mut BoundsCache,
) -> Option<IntBound> {
    let cell = RefCell::new(cache);
    match expr_numeric_bound(expr, &input.schema_ref(), false, &|col_slot| {
        column_bounds(input, col_slot, definitions, stats, &mut cell.borrow_mut())
            .map(|(lo, hi)| NumericBound::Integer(lo, hi))
    })? {
        NumericBound::Integer(lo, hi) => Some((lo, hi)),
        NumericBound::Decimal(..) => None,
    }
}

#[stacksafe::stacksafe]
pub fn column_bounds(
    plan: &LogicalPlan,
    index: usize,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
    cache: &mut BoundsCache,
) -> Option<IntBound> {
    let ptr = std::ptr::from_ref(plan) as usize;
    let bucket = cache.bounds.entry(ptr).or_default();
    if let Some(&cached) = bucket.get(&index) {
        return cached;
    }
    #[cfg(feature = "test-utils")]
    {
        TEST_COLUMN_BOUNDS_COMPUTES.with(|c| c.set(c.get() + 1));
        if bucket.is_empty() {
            TEST_EXACT_PROPS_NODES.with(|c| c.set(c.get() + 1));
        }
    }
    bucket.insert(index, None);
    let result =
        exact_column_bound(plan, index, definitions, stats, cache).filter(|(lo, hi)| lo <= hi);
    cache.bounds.get_mut(&ptr)?.insert(index, result);
    result
}

fn intersect_bounds(a: Option<IntBound>, b: Option<IntBound>) -> Option<IntBound> {
    match (a, b) {
        (Some((a, b)), Some((c, d))) => Some((a.max(c), b.min(d))),
        (a, b) => a.or(b),
    }
}

fn join_source<'a>(
    kind: JoinType,
    left: &'a LogicalPlan,
    right: &'a LogicalPlan,
    index: usize,
) -> Option<(&'a LogicalPlan, usize)> {
    if kind == JoinType::RightSemi {
        return Some((right, index));
    }
    let width = left.schema_ref().len();
    if index < width {
        Some((left, index))
    } else if matches!(
        kind,
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark | JoinType::LeftMarkIn
    ) {
        None
    } else {
        Some((right, index - width))
    }
}

fn exact_column_bound(
    plan: &LogicalPlan,
    index: usize,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
    cache: &mut BoundsCache,
) -> Option<IntBound> {
    #[cfg(feature = "test-utils")]
    TEST_EXACT_SLOTS_EXTRACTED.with(|c| c.set(c.get() + 1));
    let child = |input: &LogicalPlan, i, cache: &mut BoundsCache| {
        column_bounds(input, i, definitions, stats, cache)
    };
    match plan {
        LogicalPlan::Values { rows, schema } => {
            let ty = &schema.fields.get(index)?.data_type;
            let mut range: Option<IntBound> = None;
            for row in rows {
                let value = row.get(index)?;
                if value.is_null() {
                    continue;
                }
                if value.data_type() != *ty {
                    return None;
                }
                let n = value.as_integer()?;
                range = Some(range.map_or((n, n), |(lo, hi)| (lo.min(n), hi.max(n))));
            }
            range
        }
        LogicalPlan::TableScan(spec) => {
            // Scan filters are advisory. Only the source can certify a bound.
            let stats = stats?;
            let i = if !spec.scan_fields.is_empty() {
                let sf = spec.scan_fields.get(index)?;
                if sf.projection != crate::ColumnProjection::Full {
                    return None;
                }
                sf.col
            } else {
                match &spec.projection {
                    Some(indices) => *indices.get(index)?,
                    None => index,
                }
            };
            let field = spec.schema.fields.get(i)?;
            if spec
                .schema
                .fields
                .iter()
                .enumerate()
                .any(|(j, f)| i != j && f.name == field.name)
            {
                return None;
            }
            let (lo, hi) = stats.integer_bounds(&spec.table_name, &field.name)?;
            match checked_integer_bound(lo, hi, &field.data_type)? {
                NumericBound::Integer(lo, hi) => Some((lo, hi)),
                NumericBound::Decimal(..) => None,
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            let ptr = std::ptr::from_ref(plan) as usize;
            let restriction = filter_slot_restriction(ptr, predicate, input, index, cache);
            intersect_bounds(child(input, index, cache), restriction)
        }
        LogicalPlan::Project { input, exprs, .. } => {
            let expr = exprs.get(index)?;
            if let Some(i) = column_slot(expr, &input.schema_ref()) {
                child(input, i, cache)
            } else {
                expr_bounds(expr, input, definitions, stats, cache)
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            ..
        } if default_groups.is_empty() && grouping_sets.is_empty() => {
            if let Some(expr) = group_exprs.get(index) {
                return expr_bounds(expr, input, definitions, stats, cache);
            }
            let Expr::Aggregate { func, args, .. } = aggr_exprs.get(index - group_exprs.len())?
            else {
                return None;
            };
            match (func, args.as_slice()) {
                (AggFunc::Min | AggFunc::Max, [arg]) => {
                    expr_bounds(arg, input, definitions, stats, cache)
                }
                (AggFunc::Count, _) => Some((0, row_bound(input, stats)?)),
                _ => None,
            }
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            ..
        } => {
            let inputs = input.schema_ref().len();
            if index < inputs {
                return child(input, index, cache);
            }
            let func = window_exprs.get(index - inputs)?.func;
            if func.is_rank() {
                let limit = partition_limit
                    .filter(|_| WindowExpr::prefix_function(window_exprs) == Some(func));
                let upper = limit
                    .map(|n| n as i128)
                    .or_else(|| row_bound(input, stats))?;
                Some((1, upper))
            } else if func == WindowFunc::Count {
                Some((0, row_bound(input, stats)?))
            } else {
                None
            }
        }
        LogicalPlan::Sort { input, .. } | LogicalPlan::Limit { input, .. } => {
            child(input, index, cache)
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } => {
            let join_type = kind.non_asof_join_type()?;
            let (input, i) = join_source(join_type, left, right, index)?;
            let mut bound = child(input, i, cache);
            if join_type == JoinType::LeftSemi
                && let Some(expr) = condition
            {
                let (ls, rs) = (left.schema_ref(), right.schema_ref());
                for term in split_conjunction_ref(expr) {
                    if let Expr::BinaryExpr {
                        left: l,
                        op: BinaryOp::IsNotDistinctFrom,
                        right: r,
                        ..
                    } = term
                        && let Some((l_idx, r_idx)) =
                            equal_slots(l, r, &ls, &rs).or_else(|| equal_slots(r, l, &ls, &rs))
                        && l_idx == i
                    {
                        bound = intersect_bounds(bound, child(right, r_idx, cache));
                    }
                }
            }
            bound
        }
        LogicalPlan::Union { inputs, .. } => {
            let mut inputs = inputs.iter();
            let first = child(inputs.next()?, index, cache)?;
            inputs.try_fold(first, |(lo, hi), branch| {
                let (a, b) = child(branch, index, cache)?;
                Some((lo.min(a), hi.max(b)))
            })
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let mut local = definitions.clone();
            for def in ctes {
                if local.insert(def.id, &def.plan).is_some() {
                    return None;
                }
            }
            column_bounds(body, index, &local, stats, cache)
        }
        LogicalPlan::CteRef { id, schema } => {
            let def = *definitions.get(id)?;
            let slots = cache
                .replay_slots
                .entry(std::ptr::from_ref(plan) as usize)
                .or_insert_with(|| {
                    let producer = cache
                        .producer_schemas
                        .entry(std::ptr::from_ref(def) as usize)
                        .or_insert_with(|| def.schema());
                    cte_replay_slots(producer, schema)
                });
            let source = (*slots.get(index)?)?;
            child(def, source, cache)
        }
        _ => None,
    }
}

/// Returns `true` when `expr` is an integer equality `left_expr = right_expr` spanning `left`
/// and `right` whose non-bare arithmetic operands have statically certified integer bounds
/// under `lookup`, allowing safe hash-key extraction without speculative overflow.
pub fn is_bounded_int_equality(
    expr: &Expr,
    left: &LogicalPlan,
    ls: &Schema,
    right: &LogicalPlan,
    rs: &Schema,
    lookup: &BoundLookup<'_>,
) -> bool {
    let Expr::BinaryExpr {
        left: a,
        op: BinaryOp::Eq,
        right: b,
        ..
    } = expr
    else {
        return false;
    };
    if a.get_type() != b.get_type() || !a.get_type().is_integer() {
        return false;
    }
    let left_index = SchemaSlotIndex::new(ls);
    let right_index = SchemaSlotIndex::new(rs);
    let side_of = |e: &Expr| -> Option<bool> {
        let mut saw_l = false;
        let mut saw_r = false;
        let mut bad = false;
        e.any_expr(&mut |node| {
            if matches!(node, Expr::Column { .. }) {
                match (
                    left_index.unique_slot(node).is_some(),
                    right_index.unique_slot(node).is_some(),
                ) {
                    (true, false) => saw_l = true,
                    (false, true) => saw_r = true,
                    _ => bad = true,
                }
            }
            bad
        });
        if bad || saw_l == saw_r {
            None
        } else {
            Some(saw_l)
        }
    };
    let Some((left_expr, right_expr)) = (match (side_of(a), side_of(b)) {
        (Some(true), Some(false)) => Some((a.as_ref(), b.as_ref())),
        (Some(false), Some(true)) => Some((b.as_ref(), a.as_ref())),
        _ => None,
    }) else {
        return false;
    };
    [(left_expr, left, ls), (right_expr, right, rs)]
        .into_iter()
        .all(|(e, plan, schema)| {
            matches!(e, Expr::Column { .. })
                || matches!(
                    expr_numeric_bound(e, schema, false, &|slot| lookup.column(plan, slot)),
                    Some(NumericBound::Integer(..))
                )
        })
}

fn row_bound(input: &LogicalPlan, stats: Option<&dyn StatisticsProvider>) -> Option<i128> {
    let rows = estimate_with_evidence(input, stats, &HashMap::new(), |_| None);
    let limit = rows.output.upper_bound()?;
    (0.0..(1_u64 << 53) as f64)
        .contains(&limit)
        .then_some(limit.ceil() as i128)
}
