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

//! Materialize repeated deterministic relational subtrees within one query.
use std::collections::HashMap;
use std::hash::Hash;
use std::hash::Hasher;

use goose_ir::CteDef;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::hash::Xxh3_64;
use goose_ir::map_plan_children;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::stats::cardinality::distinct_tuple_bound;
use goose_ir::stats::cardinality::source_column;
use goose_ir::stats::sharing;
use goose_ir::stats::sharing::LookupConsumer;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::support::bindings::canonical;
use crate::support::bindings::map_columns;
use crate::support::bindings::slot;

#[derive(Debug, Default, Clone, Copy)]
pub struct CommonSubplans {
    pub pre_reorder: bool,
}

impl CommonSubplans {
    pub const fn new() -> Self {
        Self { pre_reorder: false }
    }

    pub(crate) const fn pre_reorder() -> Self {
        Self { pre_reorder: true }
    }
}

fn shareable(p: &LogicalPlan, allow_reorderable_joins: bool) -> bool {
    if let LogicalPlan::Window { window_exprs, .. } = p {
        return !window_exprs.iter().any(|w| {
            w.func == goose_ir::WindowFunc::RowNumber
                && w.partition_by.is_empty()
                && w.order_by.is_empty()
        });
    }
    match p {
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            ..
        } => allow_reorderable_joins,
        LogicalPlan::Join { .. } | LogicalPlan::Aggregate { .. } | LogicalPlan::Union { .. } => {
            true
        }
        _ => false,
    }
}
fn xxh3_hash<T: Hash>(value: &T) -> u64 {
    let mut hash = Xxh3_64::new();
    value.hash(&mut hash);
    hash.finish()
}

/// Reconstruct positional lineage before column pruning for inner equijoin trees.
/// The widened tree is a comparison key only. A consumer always reads the
/// payload of an actual candidate that contains all its projected columns.
fn join_lineage(p: &LogicalPlan) -> Option<(LogicalPlan, Vec<usize>)> {
    let rebind = |e: &Expr, src: &Schema, slots: &[usize], dst: &Schema| {
        map_columns(e, |c| {
            let i = slots[slot(c, src)?];
            let col = col_ref(dst.field(i));
            (slot(&col, dst) == Some(i)).then_some(col)
        })
    };
    match p {
        LogicalPlan::TableScan(s) if s.limit.is_none() => {
            let mut s = s.clone();
            let cols = s
                .projection
                .take()
                .unwrap_or_else(|| (0..s.schema.len()).collect());
            Some((LogicalPlan::TableScan(s), cols))
        }
        LogicalPlan::Project { input, exprs, .. } => {
            let (def, cols) = join_lineage(input)?;
            let schema = input.schema();
            let out = exprs
                .iter()
                .map(|e| Some(cols[slot(e, &schema)?]))
                .collect::<Option<_>>()?;
            Some((def, out))
        }
        LogicalPlan::Filter { input, predicate } => {
            let (def, cols) = join_lineage(input)?;
            let predicate = rebind(predicate, &input.schema(), &cols, &def.schema())?;
            Some((
                LogicalPlan::Filter {
                    input: Box::new(def),
                    predicate,
                },
                cols,
            ))
        }
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition,
            ..
        } => {
            let (left_input, right_input) = (left.schema(), right.schema());
            let (on, None) = crate::support::bindings::split_join_condition_infallible(
                condition.as_ref(),
                &left_input,
                &right_input,
            ) else {
                return None;
            };
            let (l, ls) = join_lineage(left)?;
            let (r, rs) = join_lineage(right)?;
            let (left_full, right_full) = (l.schema(), r.schema());
            let mut keys = on
                .iter()
                .map(|(a, b)| {
                    Some((
                        rebind(a, &left_input, &ls, &left_full)?,
                        rebind(b, &right_input, &rs, &right_full)?,
                    ))
                })
                .collect::<Option<Vec<_>>>()?;
            // Canonicalize commutative inner-join operand and key order so consumers
            // whose differently pruned projections flipped build/probe still share a CTE.
            let left_hash = canonical(&l).map(|p| xxh3_hash(&p));
            let right_hash = canonical(&r).map(|p| xxh3_hash(&p));
            let swap = match (left_hash, right_hash) {
                (Some(lh), Some(rh)) if rh != lh => rh < lh,
                (Some(_), Some(_)) => {
                    let key_hashes = |flip: bool| -> Option<Vec<(u64, u64)>> {
                        let mut out = keys
                            .iter()
                            .map(|(a, b)| {
                                let ha = xxh3_hash(&crate::support::bindings::canonical_expr(
                                    a, &left_full,
                                )?);
                                let hb = xxh3_hash(&crate::support::bindings::canonical_expr(
                                    b,
                                    &right_full,
                                )?);
                                Some(if flip { (hb, ha) } else { (ha, hb) })
                            })
                            .collect::<Option<Vec<_>>>()?;
                        out.sort_unstable();
                        Some(out)
                    };
                    matches!((key_hashes(false), key_hashes(true)), (Some(f), Some(rev)) if rev < f)
                }
                _ => false,
            };
            let (l, r, left_full, right_full, cols) = if swap {
                for (a, b) in &mut keys {
                    std::mem::swap(a, b);
                }
                let mut cols: Vec<usize> = ls.iter().map(|i| i + right_full.len()).collect();
                cols.extend(rs);
                (r, l, right_full, left_full, cols)
            } else {
                let mut cols = ls;
                cols.extend(rs.iter().map(|i| i + left_full.len()));
                (l, r, left_full, right_full, cols)
            };
            if keys.len() > 1 {
                let mut keyed: Vec<((u64, u64), (Expr, Expr))> = keys
                    .into_iter()
                    .map(|(a, b)| {
                        let ka = crate::support::bindings::canonical_expr(&a, &left_full)
                            .map(|e| xxh3_hash(&e))
                            .unwrap_or(0);
                        let kb = crate::support::bindings::canonical_expr(&b, &right_full)
                            .map(|e| xxh3_hash(&e))
                            .unwrap_or(0);
                        ((ka, kb), (a, b))
                    })
                    .collect();
                keyed.sort_unstable_by_key(|(k, _)| *k);
                keys = keyed.into_iter().map(|(_, pair)| pair).collect();
            }
            Some((
                LogicalPlan::Join {
                    left: Box::new(l),
                    right: Box::new(r),
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                    condition: goose_ir::join_condition(keys, None),
                    schema: left_full.merge(&right_full),
                },
                cols,
            ))
        }
        _ => None,
    }
}
/// A consumer with additional total conjuncts can read the output of another
/// consumer's filtered scan. Match a computed predicate to justify buffering.
fn filtered_scan(p: &LogicalPlan) -> Option<(LogicalPlan, Vec<usize>, Vec<Expr>)> {
    let LogicalPlan::Filter { input, predicate } = p else {
        return None;
    };
    let LogicalPlan::TableScan(scan) = input.as_ref() else {
        return None;
    };
    if scan.limit.is_some() || !scan.key_sets.is_empty() {
        return None;
    }
    let schema = input.schema();
    if let Some(indices) = &scan.projection {
        let full = crate::support::bindings::scan_schema(scan);
        if !crate::support::bindings::same_scan_slots(predicate, &schema, &full, indices) {
            return None;
        }
    }
    let terms = goose_ir::split_conjunction_ref(predicate);
    let keys: std::collections::HashSet<_> = terms
        .iter()
        .copied()
        .filter_map(|e| crate::support::bindings::ExprKey::new(e, &schema))
        .collect();
    if !terms
        .iter()
        .all(|e| goose_function::expr_properties(e, Some(&schema)).can_speculate())
        || !scan
            .filters
            .iter()
            .flat_map(goose_ir::split_conjunction_ref)
            .all(|e| {
                crate::support::bindings::ExprKey::new(e, &schema)
                    .is_some_and(|k| keys.contains(&k))
            })
    {
        return None;
    }
    let i = terms
        .iter()
        .copied()
        .position(crate::rules::inline_cte::has_computed_filter_expr)?;
    let predicate = terms[i].clone();
    let other_terms = terms
        .into_iter()
        .enumerate()
        .filter(|&(idx, _)| idx != i)
        .map(|(_, e)| e.clone())
        .collect();
    let mut scan = scan.clone();
    scan.filters.clear();
    let (key, cols) = join_lineage(&LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(scan)),
        predicate,
    })?;
    Some((canonical(&key)?, cols, other_terms))
}

/// The join immediately consuming a candidate, through any passthrough projection.
#[derive(Clone)]
struct Lookup<'a> {
    input: &'a LogicalPlan,
    input_key: Expr,
    distinct: Option<&'a LogicalPlan>,
    dimension: &'a LogicalPlan,
    dimension_key: Expr,
}

fn base_scan(mut plan: &LogicalPlan) -> Option<&TableScanSpec> {
    loop {
        match plan {
            LogicalPlan::TableScan(s) => return Some(s),
            LogicalPlan::Project { input, .. } | LogicalPlan::Filter { input, .. } => plan = input,
            _ => return None,
        }
    }
}

#[derive(PartialEq)]
struct LookupKeys<'a> {
    fact: (&'a str, String),
    dimension: (&'a str, String),
}

impl<'a> Lookup<'a> {
    fn cost(
        &self,
        stats: &dyn StatisticsProvider,
        memo: &mut PlanMemo,
        scope: ScopeId,
        cte_plans: &HashMap<u64, &LogicalPlan>,
    ) -> Option<(LookupKeys<'a>, LookupConsumer)> {
        let scan = base_scan(self.dimension)?;
        if scan.filters.is_empty() || scan.limit.is_some() {
            return None;
        }
        let rows = stats
            .table_stats(&scan.table_name)?
            .num_rows?
            .costing_value();
        if rows == 0 {
            return None;
        }
        let keys = LookupKeys {
            fact: source_column(self.input, &self.input_key)?,
            dimension: source_column(self.dimension, &self.dimension_key)?,
        };
        let dim_rows = memo
            .row_estimate_with_ctes(self.dimension, scope, Some(stats), cte_plans)
            .cardinality()
            .est_rows;
        let in_rows = memo
            .row_estimate_with_ctes(self.input, scope, Some(stats), cte_plans)
            .cardinality()
            .est_rows;
        let fraction = dim_rows / rows as f64;
        let joined_rows = in_rows * fraction.min(1.0);
        let output_rows = self
            .distinct
            .and_then(|p| distinct_tuple_bound(p, stats))
            .map_or(joined_rows, |n| joined_rows.min(n as f64));
        Some((
            keys,
            LookupConsumer {
                joined_rows,
                output_rows,
            },
        ))
    }
}

/// Evaluate whether independent per-consumer filtered lookups beat spooling a shared CTE,
/// delegating the materialization threshold to `goose_ir::stats::sharing`.
fn prefer_independent<'a>(
    uses: impl Iterator<Item = Option<&'a Lookup<'a>>>,
    stats: &dyn StatisticsProvider,
    memo: &mut PlanMemo,
    scope: ScopeId,
    cte_plans: &HashMap<u64, &LogicalPlan>,
) -> bool {
    let mut keys = None;
    let mut consumers = Vec::new();
    for lookup in uses {
        let Some((other, cost)) = lookup.and_then(|u| u.cost(stats, memo, scope, cte_plans)) else {
            return false;
        };
        if keys.as_ref().is_some_and(|k| *k != other) {
            return false;
        }
        keys = Some(other);
        consumers.push(cost);
    }
    sharing::prefer_independent_lookups(&consumers)
}

/// Group by inexpensive tree shape before binding every expression. A shape hash
/// only selects candidates. Structural equality of positional keys decides sharing.
#[derive(Default)]
struct Candidates<'a> {
    buckets: HashMap<u64, Vec<(usize, &'a LogicalPlan)>>,
    ends: Vec<usize>,
    lookups: HashMap<usize, Lookup<'a>>,
    last_id: u64,
}
impl<'a> Candidates<'a> {
    fn visit(
        &mut self,
        p: &'a LogicalPlan,
        inside: bool,
        consumer: Option<Lookup<'a>>,
        distinct: Option<&'a LogicalPlan>,
        allow_inner_joins: bool,
    ) -> u64 {
        let pos = self.ends.len();
        self.ends.push(pos);
        let mut hash = Xxh3_64::new();
        std::mem::discriminant(p).hash(&mut hash);
        let inside = match p {
            LogicalPlan::TableScan(s) => {
                s.table_name.hash(&mut hash);
                inside
            }
            LogicalPlan::CteRef { id, .. } => {
                if let Some(raw) = goose_ir::ordinary_cte_id(*id) {
                    self.last_id = self.last_id.max(raw);
                }
                id.hash(&mut hash);
                inside
            }
            LogicalPlan::WithCtes { ctes, .. } => {
                for c in ctes {
                    if let Some(raw) = goose_ir::ordinary_cte_id(c.id) {
                        self.last_id = self.last_id.max(raw);
                    }
                }
                // Allow sharing inside the root `WithCtes` (pos == 0), while guarding any
                // nested `WithCtes` boundary.
                inside || pos > 0
            }
            _ => inside,
        };
        if let Some(lookup) = &consumer
            && let LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                left,
                right,
                condition,
                ..
            } = p
            && base_scan(left).is_some()
            && base_scan(right).is_some()
            && crate::support::bindings::split_join_condition_infallible(
                condition.as_ref(),
                &left.schema_ref(),
                &right.schema_ref(),
            )
            .1
            .is_none()
        {
            self.lookups.insert(pos, lookup.clone());
        }
        let commutative_inner = matches!(
            p,
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                ..
            }
        );
        let mut child_shape = None;
        let mut inner_shapes = [0u64; 2];
        for (side, c) in p.children().into_iter().enumerate() {
            let lookup = match p {
                LogicalPlan::Join {
                    left,
                    right,
                    condition,
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                    ..
                } => {
                    let (on, residual) = crate::support::bindings::split_join_condition_infallible(
                        condition.as_ref(),
                        &left.schema_ref(),
                        &right.schema_ref(),
                    );
                    if residual.is_none()
                        && let [(l, r)] = on.as_slice()
                    {
                        let (input_key, dimension_key, dimension) = if side == 0 {
                            (l.clone(), r.clone(), right)
                        } else {
                            (r.clone(), l.clone(), left)
                        };
                        Some(Lookup {
                            input: c,
                            distinct,
                            input_key,
                            dimension,
                            dimension_key,
                        })
                    } else {
                        None
                    }
                }
                LogicalPlan::Project { .. } => consumer.clone(),
                _ => None,
            };
            let distinct = match p {
                LogicalPlan::Aggregate {
                    input,
                    group_exprs,
                    grouping_sets,
                    aggr_exprs,
                    default_groups,
                    ..
                } if !group_exprs.is_empty()
                    && grouping_sets.is_empty()
                    && aggr_exprs.is_empty()
                    && default_groups.is_empty() =>
                {
                    Some(input.as_ref())
                }
                LogicalPlan::Project { .. } => distinct,
                _ => None,
            };
            let shape = self.visit(c, inside, lookup, distinct, allow_inner_joins);
            if commutative_inner && side < 2 {
                inner_shapes[side] = shape;
            } else {
                shape.hash(&mut hash);
            }
            child_shape = Some(shape);
        }
        if commutative_inner {
            let (lo, hi) = if inner_shapes[0] <= inner_shapes[1] {
                (inner_shapes[0], inner_shapes[1])
            } else {
                (inner_shapes[1], inner_shapes[0])
            };
            lo.hash(&mut hash);
            hi.hash(&mut hash);
        }
        self.ends[pos] = self.ends.len();
        let shape = if matches!(p, LogicalPlan::Project { .. }) {
            child_shape.unwrap()
        } else {
            hash.finish()
        };
        if !inside
            && (shareable(p, allow_inner_joins)
                || matches!(p, LogicalPlan::Filter {input, ..} if matches!(input.as_ref(), LogicalPlan::TableScan(_))))
        {
            self.buckets.entry(shape).or_default().push((pos, p));
        }
        shape
    }
}

#[stacksafe::stacksafe]
fn is_permission_guard_subplan(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::CteRef { id, .. } => goose_ir::is_permission_cte_id(*id),
        LogicalPlan::Project { input, exprs, .. } => {
            exprs.iter().all(Expr::is_infallible) && is_permission_guard_subplan(input)
        }
        LogicalPlan::Filter { input, predicate } => {
            predicate.is_infallible() && is_permission_guard_subplan(input)
        }
        LogicalPlan::Limit { input, .. } => is_permission_guard_subplan(input),
        LogicalPlan::Join {
            left,
            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi | JoinType::LeftAnti),
            condition: None,
            ..
        } => is_permission_guard_subplan(left),
        LogicalPlan::Union { inputs, .. } => {
            !inputs.is_empty() && inputs.iter().any(is_permission_guard_subplan)
        }
        _ => false,
    }
}

fn optimize_common_subplans(
    plan: LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    allow_inner_joins: bool,
    memo: &mut PlanMemo,
) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
    struct OwnedConsumer {
        id: u64,
        source_schema: Schema,
        columns: Vec<usize>,
        residual: Vec<Expr>,
    }

    struct GroupCandidate {
        id: u64,
        def_pos: usize,
        source_schema: Schema,
        members: Vec<(usize, Vec<usize>, Vec<Expr>)>,
    }

    fn apply(
        p: LogicalPlan,
        pos: &mut usize,
        ends: &[usize],
        matches: &HashMap<usize, OwnedConsumer>,
    ) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
        let index = *pos;
        *pos += 1;
        if index > 0 && matches!(p, LogicalPlan::WithCtes { .. }) {
            *pos = ends[index];
            return Ok(Transformed::no(p));
        }
        if let Some(OwnedConsumer {
            id,
            source_schema,
            columns,
            residual,
        }) = matches.get(&index)
        {
            let id = *id;
            let schema = p.schema();
            let can_direct_ref = columns.iter().copied().eq(0..source_schema.len())
                && source_schema.len() == schema.len()
                && source_schema
                    .fields
                    .iter()
                    .zip(&schema.fields)
                    .all(|(d, s)| {
                        s.name == d.name && s.data_type == d.data_type && s.nullable == d.nullable
                    });
            if can_direct_ref {
                *pos = ends[index];
                return Ok(Transformed::yes(crate::support::bindings::wrap_filter(
                    LogicalPlan::CteRef { id, schema },
                    residual.clone(),
                )));
            }
            let mut fresh_source = source_schema.clone();
            for f in &mut fresh_source.fields {
                if f.column_id().is_bound() {
                    f.id = goose_ir::next_column_id();
                }
            }
            let exprs = columns
                .iter()
                .zip(&schema.fields)
                .map(|(&i, _d)| {
                    let f = fresh_source.field(i);
                    let e = col_ref(f);
                    (slot(&e, &fresh_source) == Some(i)).then_some(e)
                })
                .collect::<Option<Vec<_>>>();
            if let Some(exprs) = exprs {
                *pos = ends[index];
                return Ok(Transformed::yes(crate::support::bindings::wrap_filter(
                    LogicalPlan::Project {
                        input: Box::new(LogicalPlan::CteRef {
                            id,
                            schema: fresh_source,
                        }),
                        exprs,
                        schema,
                    },
                    residual.clone(),
                )));
            }
        }
        map_plan_children(p, |child| apply(child, pos, ends, matches))
    }

    fn can_emit_consumer(
        source_schema: &Schema,
        target_schema: &Schema,
        columns: &[usize],
    ) -> bool {
        if columns.iter().copied().eq(0..source_schema.len())
            && source_schema.len() == target_schema.len()
            && source_schema
                .fields
                .iter()
                .zip(&target_schema.fields)
                .all(|(d, s)| {
                    s.name == d.name && s.data_type == d.data_type && s.nullable == d.nullable
                })
        {
            return true;
        }
        let mut fresh_source = source_schema.clone();
        for f in &mut fresh_source.fields {
            if f.column_id().is_bound() {
                f.id = goose_ir::next_column_id();
            }
        }
        columns.iter().zip(&target_schema.fields).all(|(&i, _)| {
            i < fresh_source.len()
                && slot(&col_ref(fresh_source.field(i)), &fresh_source) == Some(i)
        })
    }

    let (root_scope, root_cte_plans) = if let LogicalPlan::WithCtes { ctes, .. } = &plan {
        let mut cur_scope = ScopeId::EMPTY;
        let mut map: HashMap<u64, &LogicalPlan> = HashMap::with_capacity(ctes.len());
        for cte in ctes {
            let def_scope = memo.mask_scope(cur_scope, cte.id);
            let def_id = memo.intern(&cte.plan);
            cur_scope = memo.extend_scope(cur_scope, cte.id, def_id, def_scope);
            map.insert(cte.id, &cte.plan);
        }
        (cur_scope, map)
    } else {
        (ScopeId::EMPTY, HashMap::new())
    };

    let (ends, selected_matches, new_defs) = {
        let mut candidates = Candidates::default();
        candidates.visit(&plan, false, None, None, allow_inner_joins);
        let original_last = candidates.last_id;
        let mut def_nodes: HashMap<usize, &LogicalPlan> = HashMap::new();
        let mut groups: Vec<GroupCandidate> = Vec::new();
        for bucket in candidates.buckets.into_values().filter(|b| b.len() > 1) {
            let mut exact = HashMap::<LogicalPlan, Vec<_>>::new();
            for (pos, p) in bucket {
                let entry = if matches!(p, LogicalPlan::Filter { .. }) {
                    filtered_scan(p)
                } else {
                    let lineage = matches!(p, LogicalPlan::Join { .. })
                        .then(|| join_lineage(p))
                        .flatten();
                    let (key, cols) = match lineage {
                        Some((wide, cols)) => (canonical(&wide), cols),
                        None => (canonical(p), (0..p.schema().len()).collect()),
                    };
                    key.map(|key| (key, cols, Vec::new()))
                };
                if let Some((key, columns, residual)) = entry {
                    exact
                        .entry(key)
                        .or_default()
                        .push((pos, p, columns, residual));
                }
            }
            for group in exact.into_values().filter(|g| g.len() > 1) {
                if stats.is_some_and(|s| {
                    prefer_independent(
                        group.iter().map(|(pos, ..)| candidates.lookups.get(pos)),
                        s,
                        memo,
                        root_scope,
                        &root_cte_plans,
                    )
                }) {
                    continue;
                }
                let Some((first, definition, payload, _)) = group
                    .iter()
                    .filter(|(_, _, _, rest)| rest.is_empty())
                    .max_by_key(|(_, _, cols, _)| cols.len())
                else {
                    continue;
                };
                let Some(raw_id) = original_last
                    .checked_add(*first as u64)
                    .and_then(|v| v.checked_add(1))
                    .filter(|&v| v < goose_ir::PERMISSION_CTE_ID_BIT)
                else {
                    continue;
                };
                let id = if is_permission_guard_subplan(definition) {
                    goose_ir::tag_permission_cte_id(raw_id)
                } else {
                    raw_id
                };
                let source_schema = definition.schema();
                let mut members = Vec::with_capacity(group.len());
                for (pos, node, needed, residual) in &group {
                    if let Some(columns) = needed
                        .iter()
                        .map(|c| payload.iter().position(|field| field == c))
                        .collect::<Option<Vec<_>>>()
                        && can_emit_consumer(&source_schema, &node.schema_ref(), &columns)
                    {
                        members.push((*pos, columns, residual.clone()));
                    }
                }
                if members.len() > 1 {
                    def_nodes.insert(*first, *definition);
                    groups.push(GroupCandidate {
                        id,
                        def_pos: *first,
                        source_schema,
                        members,
                    });
                }
            }
        }
        if groups.is_empty() {
            return Ok((plan, false));
        }

        // Select non-overlapping outermost match spans before mutating `plan`. A group survives
        // iff at least two of its occurrences remain visible outside enclosing surviving matches.
        let mut active = vec![true; groups.len()];
        let mut visible_occurrences: Vec<(usize, usize, usize)> = Vec::new();
        loop {
            visible_occurrences.clear();
            for (gi, g) in groups.iter().enumerate() {
                if !active[gi] {
                    continue;
                }
                for (mi, (pos, ..)) in g.members.iter().enumerate() {
                    visible_occurrences.push((*pos, gi, mi));
                }
            }
            visible_occurrences.sort_unstable_by_key(|&(pos, _, _)| pos);
            let mut kept: Vec<(usize, usize, usize)> =
                Vec::with_capacity(visible_occurrences.len());
            let mut counts = vec![0usize; groups.len()];
            let mut covered_until = 0usize;
            for (pos, gi, mi) in visible_occurrences.drain(..) {
                if pos < covered_until {
                    continue;
                }
                covered_until = candidates.ends[pos];
                counts[gi] += 1;
                kept.push((pos, gi, mi));
            }
            let mut dropped_any = false;
            for gi in 0..groups.len() {
                if active[gi] && counts[gi] < 2 {
                    active[gi] = false;
                    dropped_any = true;
                }
            }
            if !dropped_any {
                visible_occurrences = kept;
                break;
            }
        }
        if visible_occurrences.is_empty() {
            return Ok((plan, false));
        }

        let mut selected = HashMap::with_capacity(visible_occurrences.len());
        let mut seen_groups = std::collections::HashSet::new();
        let mut defs: Vec<CteDef> = Vec::new();
        for (pos, gi, mi) in visible_occurrences {
            let group = &groups[gi];
            let (_, columns, residual) = &group.members[mi];
            if seen_groups.insert(gi) {
                let def_plan =
                    (*def_nodes.get(&group.def_pos).expect("definition recorded")).clone();
                defs.push(CteDef {
                    materialized: false,
                    id: group.id,
                    plan: def_plan,
                });
            }
            selected.insert(
                pos,
                OwnedConsumer {
                    id: group.id,
                    source_schema: group.source_schema.clone(),
                    columns: columns.clone(),
                    residual: residual.clone(),
                },
            );
        }
        (candidates.ends, selected, defs)
    };

    let body = apply(plan, &mut 0, &ends, &selected_matches)?.data;
    let wrapped = crate::rules::inline_cte::wrap_or_merge_ctes(body, new_defs);
    Ok((wrapped, true))
}

impl OptimizerRule for CommonSubplans {
    fn name(&self) -> &'static str {
        "CommonSubplans"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(if self.pre_reorder {
            BuiltinRuleId::PreReorderCommonSubplans
        } else {
            BuiltinRuleId::CommonSubplans
        })
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        _root_id: PlanId,
        stats: Option<&dyn StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        let (plan, changed) = optimize_common_subplans(plan, stats, !self.pre_reorder, memo)?;
        Ok((plan, changed, None))
    }
}
