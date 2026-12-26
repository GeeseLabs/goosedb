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

//! Join key extraction, coercion, build-side orientation, and preference mapping.

use std::collections::HashSet;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::combine_conjunction;
use goose_ir::split_conjunction;

use crate::config::JoinDistribution;
use crate::error::ExecError;
use crate::planner::BuildSide;
use crate::planner::PhysicalPlan;
use crate::planner::properties::Required;
use crate::planner::search;
use crate::planner::size;

/// Complete physical join fields preserved across [`flip_join`].
#[derive(Clone, Copy)]
pub(super) struct FlipJoinSpec<'a> {
    pub(super) kind: JoinType,
    pub(super) on: &'a [(Expr, Expr)],
    pub(super) null_equals_null: &'a [bool],
    pub(super) filter: &'a Option<Expr>,
    pub(super) schema: &'a Schema,
    pub(super) output_projection: Option<&'a (Vec<usize>, Vec<usize>)>,
    pub(super) broadcast_workers: Option<usize>,
}

/// Shared join schema and worker metadata for preference mapping helpers.
#[derive(Clone, Copy)]
pub(super) struct JoinPrefCtx<'a> {
    pub(super) join_type: JoinType,
    pub(super) l_schema: &'a Schema,
    pub(super) r_schema: &'a Schema,
    pub(super) out_schema: &'a Schema,
    pub(super) num_workers: usize,
}

type JoinKeyExtraction = (Vec<(Expr, Expr)>, Option<Expr>, Vec<bool>);

pub(super) fn is_broadcast_cte_subtree(
    mut plan: &LogicalPlan,
    engine: &search::PhysicalSearchEngine<'_, '_>,
    cte_env: search::CteEnvId,
) -> bool {
    loop {
        match plan {
            LogicalPlan::CteRef { id, .. } => return engine.is_broadcast_cte(cte_env, *id),
            LogicalPlan::Filter { input, .. } | LogicalPlan::Project { input, .. } => {
                plan = input;
            }
            _ => return false,
        }
    }
}

pub(super) fn extract_null_join_keys(
    join_type: JoinType,
    original: &[(Expr, Expr)],
    filter: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
) -> Option<JoinKeyExtraction> {
    if join_type == JoinType::LeftMarkIn && original.is_empty() {
        return None;
    }
    fn column_side(expr: &Expr, schema: &Schema) -> bool {
        match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .is_some(),
            Expr::Cast { expr, data_type }
                if matches!(
                    (expr.get_type(), data_type),
                    (DataType::Float32, DataType::Float64) | (DataType::Int32, DataType::Int64)
                ) =>
            {
                column_side(expr, schema)
            }
            _ => false,
        }
    }
    let is_oriented = |left: &Expr, right: &Expr| {
        column_side(left, left_schema)
            && !column_side(left, right_schema)
            && column_side(right, right_schema)
            && !column_side(right, left_schema)
    };
    let mut keys = Vec::new();
    let mut residual = Vec::new();
    for term in split_conjunction(filter.clone()) {
        if let Expr::BinaryExpr {
            left,
            op: goose_ir::BinaryOp::IsNotDistinctFrom,
            right,
            ..
        } = &term
        {
            if is_oriented(left, right) {
                keys.push((left.as_ref().clone(), right.as_ref().clone()));
                continue;
            }
            if is_oriented(right, left) {
                keys.push((right.as_ref().clone(), left.as_ref().clone()));
                continue;
            }
        }
        residual.push(term);
    }
    if keys.is_empty() {
        return None;
    }
    if join_type == JoinType::LeftMarkIn {
        // LeftMarkIn reserves the last key slot for the IN membership key; insert
        // null-safe correlation domain keys before it so the membership slot stays last.
        let domain_len = original.len() - 1;
        let mut combined = Vec::with_capacity(original.len() + keys.len());
        combined.extend_from_slice(&original[..domain_len]);
        combined.extend(keys);
        combined.push(original[domain_len].clone());
        let mut flags = vec![false; domain_len];
        flags.resize(combined.len() - 1, true);
        flags.push(false);
        return Some((combined, combine_conjunction(residual), flags));
    }
    let count = original.len() + keys.len();
    let mut flags = vec![false; original.len()];
    flags.resize(count, true);
    Some((
        original.iter().cloned().chain(keys).collect(),
        combine_conjunction(residual),
        flags,
    ))
}

/// Returns whether an uncorrelated single-key `LeftMarkIn` join can hash-partition both
/// inputs on the membership key and reduce global `(right_is_empty, right_has_null)` facts
/// across the right build stage.
/// Returns whether `filter` imposes no residual restriction on membership candidates.
#[inline]
pub(crate) fn is_unfiltered_membership(filter: Option<&Expr>) -> bool {
    matches!(
        filter,
        None | Some(Expr::Literal(goose_ir::ScalarValue::Boolean(true)))
    )
}

/// Returns whether two join key column types hash equal values to the same bucket.
///
/// `LeftMarkIn` requires exact type equality; other joins treat all integer widths as
/// mutually hash-compatible and all decimal scales as normalized-hash-compatible.
#[inline]
pub(crate) fn join_key_types_hash_compatible(
    a: &DataType,
    b: &DataType,
    join_type: JoinType,
) -> bool {
    if join_type == JoinType::LeftMarkIn {
        a == b
    } else {
        a == b
            || (a.is_integer() && b.is_integer())
            || matches!((a, b), (DataType::Decimal(..), DataType::Decimal(..)))
    }
}

pub(crate) fn can_partition_uncorrelated_mark_in(
    join_type: JoinType,
    on: &[(Expr, Expr)],
    filter: Option<&Expr>,
    null_equals_null: &[bool],
) -> bool {
    join_type == JoinType::LeftMarkIn
        && on.len() == 1
        && is_unfiltered_membership(filter)
        && null_equals_null.iter().all(|&flag| !flag)
}

/// The final IN key tests membership. Correlated membership partitions by its outer
/// correlation domain so all values in the same binding meet on one worker; an
/// uncorrelated single-key membership without a residual filter can partition on the
/// membership key itself and share globally reduced empty/NULL facts across workers.
pub(crate) fn distribution_keys<'a>(
    join_type: JoinType,
    on: &'a [(Expr, Expr)],
    filter: Option<&Expr>,
    null_equals_null: &[bool],
) -> &'a [(Expr, Expr)] {
    if join_type == JoinType::LeftMarkIn {
        if can_partition_uncorrelated_mark_in(join_type, on, filter, null_equals_null) {
            on
        } else {
            on.split_last().map_or(&[], |(_, domain)| domain)
        }
    } else {
        on
    }
}

/// Hash keys for joins that keep an `Int64`/`UInt64` key uncast against a float key.
///
/// An integer equals a float only when the integer is exactly representable as an
/// `f64`, so equal keys have equal `Float64` casts and hash to the same worker. Distinct
/// integers above 2^53 can share a cast, so the join that consumes these keys also
/// checks the original pairs. That residual has key semantics only for joins whose
/// filter belongs to the match condition and whose mixed keys reject NULLs.
pub(super) fn float_hash_keys(
    join_type: JoinType,
    keys: &[(Expr, Expr)],
    null_equals_null: &[bool],
    left_schema: &Schema,
    right_schema: &Schema,
) -> Option<(Vec<(Expr, Expr)>, Expr)> {
    if !matches!(
        join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::LeftSemi
            | JoinType::LeftAnti
    ) {
        return None;
    }
    // Physical batches from unattributed sources carry no table qualifier, so the
    // residual expression uses `col_ref` (`qualifier: None`) and must resolve to
    // the exact side slot even when qualifiers are stripped.
    let stripped = Schema::new(
        left_schema
            .fields
            .iter()
            .chain(&right_schema.fields)
            .map(|f| {
                let mut f = f.clone();
                f.qualifier = None;
                f
            })
            .collect(),
    );
    let bind_in_combined = |expr: &Expr, side: &Schema, offset: usize| -> Option<Expr> {
        let mut unambiguous = true;
        let rebound = goose_ir::transform_expr_up(expr.clone(), &mut |node| {
            let Expr::Column {
                id,
                ref qualifier,
                ref name,
                ..
            } = node
            else {
                return Ok(goose_ir::Transformed::no(node));
            };
            let Some(slot) = side.resolve_column(id, qualifier.as_deref(), name) else {
                unambiguous = false;
                return Ok(goose_ir::Transformed::no(node));
            };
            let field = side.field(slot);
            if stripped.resolve_column(field.column_id(), None, &field.name) != Some(offset + slot)
            {
                unambiguous = false;
                return Ok(goose_ir::Transformed::no(node));
            }
            Ok(goose_ir::Transformed::yes(goose_ir::col_ref(field)))
        })
        .ok()?
        .data;
        unambiguous.then_some(rebound)
    };
    let mut hashed = Vec::with_capacity(keys.len());
    let mut exact = Vec::new();
    for (i, (l, r)) in keys.iter().enumerate() {
        let a = l.data_type(left_schema).ok()?;
        let b = r.data_type(right_schema).ok()?;
        if a.is_wide_integer_float_pair(&b) {
            if null_equals_null.get(i).copied().unwrap_or(false) {
                return None;
            }
            let l_exact = bind_in_combined(l, left_schema, 0)?;
            let r_exact = bind_in_combined(r, right_schema, left_schema.len())?;
            exact.push(goose_ir::binary(l_exact, goose_ir::BinaryOp::Eq, r_exact));
            hashed.push((
                goose_ir::cast(l.clone(), DataType::Float64),
                goose_ir::cast(r.clone(), DataType::Float64),
            ));
        } else {
            hashed.push((l.clone(), r.clone()));
        }
    }
    Some((hashed, combine_conjunction(exact)?))
}

pub(super) fn coerce_join_keys(
    on: &[(Expr, Expr)],
    left_schema: &Schema,
    right_schema: &Schema,
    join_type: Option<JoinType>,
) -> exn::Result<(Vec<(Expr, Expr)>, bool), ExecError> {
    let mut keys = Vec::with_capacity(on.len());
    let mut has_int64_float_key = false;
    for (l, r) in on {
        let a = l.data_type(left_schema).map_err(ExecError::from)?;
        let b = r.data_type(right_schema).map_err(ExecError::from)?;
        if a == b || a.is_decimal_float_pair(&b) {
            keys.push((l.clone(), r.clone()));
            continue;
        }
        let common = DataType::super_type(&a, &b)
            .ok_or_else(|| ExecError::internal(format!("Incompatible join keys {a} and {b}")))?;
        if a.is_wide_integer_float_pair(&b) {
            // Never cast Int64 to Float64: f64 loses precision for |k| > 2^53.
            has_int64_float_key = true;
            keys.push((l.clone(), r.clone()));
            continue;
        }
        if matches!(common, DataType::Decimal(..)) {
            // Keep each operand's native scale. Align the scalar representation of integers with
            // the normalized decimal keys used by mark and scalar joins.
            let exact = |e: &Expr, t: &DataType| match goose_ir::decimal::parts(t) {
                Some((p, s)) if t.is_integer() => {
                    goose_ir::cast(e.clone(), DataType::Decimal(p, s))
                }
                _ if *t == DataType::Null => goose_ir::cast(e.clone(), common.clone()),
                _ => e.clone(),
            };
            keys.push((exact(l, &a), exact(r, &b)));
            continue;
        }
        if !(a.is_integer() && b.is_integer())
            || join_type.is_some_and(JoinType::appends_subquery_value)
        {
            keys.push((
                goose_ir::cast(l.clone(), common.clone()),
                goose_ir::cast(r.clone(), common),
            ));
        } else {
            keys.push((l.clone(), r.clone()));
        }
    }
    Ok((keys, has_int64_float_key))
}

/// A filtered grouping can supply a distinct lookup domain for its peer.
pub(super) fn filtered_group_keys(input: &LogicalPlan, on: &[(Expr, Expr)]) -> bool {
    let LogicalPlan::Filter { input, .. } = input else {
        return false;
    };
    let LogicalPlan::Aggregate {
        group_exprs,
        grouping_sets,
        schema,
        default_groups,
        ..
    } = input.as_ref()
    else {
        return false;
    };
    !group_exprs.is_empty()
        && grouping_sets.is_empty()
        && default_groups.is_empty()
        && (0..group_exprs.len()).all(|slot| {
            on.iter()
                .any(|(key, _)| goose_ir::properties::column_slot(key, schema) == Some(slot))
        })
}

/// Apply a diagnostic distribution override where the join type admits it. A forced
/// broadcast replicates the smaller legal input, so an inner or right join may flip.
pub(super) fn forced_join_distribution(
    policy: JoinDistribution,
    join_type: JoinType,
    can_hash: bool,
    left_bytes: u64,
    right_bytes: u64,
) -> Option<size::Strategy> {
    match policy {
        JoinDistribution::CostBased => None,
        JoinDistribution::Repartition => can_hash.then_some(size::Strategy::Repartition),
        JoinDistribution::BroadcastSmaller => {
            let right = !matches!(join_type, JoinType::Right | JoinType::Full);
            let left = matches!(join_type, JoinType::Inner | JoinType::Right);
            if left && (!right || left_bytes < right_bytes) {
                Some(size::Strategy::BroadcastLeft)
            } else {
                right.then_some(size::Strategy::BroadcastRight)
            }
        }
    }
}

/// Minimum estimated build size on the right side before overriding a bushy
/// join-on-join orientation from `JoinReorder`. Flipping away from an already
/// L2-resident build side has negligible upside and high misestimation risk.
pub(super) const MIN_BUSHY_FLIP_RIGHT_BYTES: u64 = 256 * 1024;

/// Returns `true` when stripping passthrough projections/filters reveals a nested join.
pub(super) fn is_join_subtree(mut plan: &LogicalPlan) -> bool {
    loop {
        match plan {
            LogicalPlan::Project { input, .. } | LogicalPlan::Filter { input, .. } => {
                plan = input;
            }
            LogicalPlan::Join { .. } => return true,
            _ => return false,
        }
    }
}

pub(super) fn should_flip_local_join(
    join_type: JoinType,
    compact_groups: bool,
    left_plan: &LogicalPlan,
    right_plan: &LogicalPlan,
    left: size::PlanSizeEstimate,
    right: size::PlanSizeEstimate,
) -> bool {
    let base_cost = |build: size::PlanSizeEstimate, probe: size::PlanSizeEstimate| -> f64 {
        build.est_bytes as f64 + build.est_rows * 24.0 + probe.est_rows * 16.0
    };
    // Row-count estimates alone can make a wide relation the build side even
    // when retaining the grouped keys and measures costs less.
    let flipped = base_cost(left, right);
    let current = base_cost(right, left);
    if compact_groups {
        return flipped < current;
    }
    // Flip a general inner join (with or without a symmetric residual predicate) when
    // the left subtree has both no more estimated rows and materially lower build-side
    // byte cost. When both sides are join subtrees (bushy join already oriented by
    // JoinReorder), skip tiny L2-resident right build sides and require a decisive 3x
    // cost win to avoid flipping under chained-join cardinality uncertainty.
    if join_type == JoinType::Inner
        && left.est_rows <= right.est_rows
        && left.est_bytes < right.est_bytes
    {
        if is_join_subtree(left_plan) && is_join_subtree(right_plan) {
            return right.est_bytes >= MIN_BUSHY_FLIP_RIGHT_BYTES && flipped * 3.0 < current;
        }
        return flipped * 1.25 < current;
    }
    // A right outer join tracks matches and scans unmatched build rows.
    join_type == JoinType::Left
        && (flipped + left.est_rows * 8.0 + right.est_rows * 2.0) * 1.35 < current
}

/// A left semi join builds on its right input and probes with the preserved rows. A right
/// semi join builds the preserved rows, marks matches while streaming the right input,
/// and emits marked rows once. Reverse only when the right input has materially more
/// rows and bytes, so the retained table is smaller despite carrying the left payload.
const SEMI_BUILD_ROW_RATIO: f64 = 4.0;

/// A residual predicate keeps the left orientation, where a probe row stops at its first
/// qualifying pair and the build-side witness summary remains available.
pub(super) fn should_flip_semi_join(
    join_type: JoinType,
    filter: &Option<Expr>,
    left: size::PlanSizeEstimate,
    right: size::PlanSizeEstimate,
) -> bool {
    join_type == JoinType::LeftSemi
        && filter.is_none()
        && left.est_rows * SEMI_BUILD_ROW_RATIO < right.est_rows
        && left.est_bytes < right.est_bytes
}

// A flipped join evaluates residuals against probe followed by build. Give colliding
// names distinct internal slots, then restore the caller's exact positional schema.
pub(super) fn flip_join(
    left: &PhysicalPlan,
    right: &PhysicalPlan,
    spec: FlipJoinSpec<'_>,
) -> Option<PhysicalPlan> {
    let FlipJoinSpec {
        kind,
        on,
        null_equals_null,
        filter,
        schema,
        output_projection,
        broadcast_workers,
    } = spec;
    let ls = left.schema();
    let rs = right.schema();
    let unique_names = |s: &Schema| {
        s.fields
            .iter()
            .map(|f| &f.name)
            .collect::<HashSet<_>>()
            .len()
            == s.len()
    };
    let unique_bound_ids = |s: &Schema| {
        s.fields.iter().all(|f| f.column_id().is_bound())
            && s.fields
                .iter()
                .map(goose_ir::Field::column_id)
                .collect::<HashSet<_>>()
                .len()
                == s.len()
    };
    let disjoint_bound_ids = |a: &Schema, b: &Schema| {
        let ids: HashSet<_> = a.fields.iter().map(goose_ir::Field::column_id).collect();
        b.fields.iter().all(|f| !ids.contains(&f.column_id()))
    };
    let semi = kind == JoinType::LeftSemi;
    // Input columns that form the caller's positional output.
    let (l_idxs, r_idxs) = output_projection.cloned().unwrap_or_else(|| {
        let r_idxs = if semi {
            Vec::new()
        } else {
            (0..rs.len()).collect()
        };
        ((0..ls.len()).collect(), r_idxs)
    });
    let can_disambiguate = (unique_names(&ls) && unique_names(&rs))
        || (unique_bound_ids(&ls) && unique_bound_ids(&rs) && disjoint_bound_ids(&ls, &rs));
    if !can_disambiguate || schema.len() != l_idxs.len() + r_idxs.len() {
        return None;
    }
    let mut taken: HashSet<_> = ls
        .fields
        .iter()
        .chain(&rs.fields)
        .map(|f| f.name.clone())
        .collect();
    let mut build_schema = ls.clone();
    let mut seen_build = HashSet::with_capacity(ls.len());
    for (i, f) in build_schema.fields.iter_mut().enumerate() {
        if !seen_build.insert(f.name.clone()) {
            let mut name = format!("__build_{i}");
            while !taken.insert(name.clone()) {
                name.push('_');
            }
            f.name = name.clone();
            seen_build.insert(name);
        }
    }
    let mut probe_schema = rs.clone();
    // Only a residual sees both inputs of a semi join, which outputs build columns.
    let disjoint_names = !semi || filter.is_some();
    let mut seen_probe = HashSet::with_capacity(rs.len());
    for (i, f) in probe_schema.fields.iter_mut().enumerate() {
        let collides_build = disjoint_names && seen_build.contains(&f.name);
        if collides_build || !seen_probe.insert(f.name.clone()) {
            let mut name = format!("__probe_{i}");
            while !taken.insert(name.clone()) {
                name.push('_');
            }
            f.name = name.clone();
            seen_probe.insert(name);
        }
    }
    let renamed_left = if build_schema == ls {
        left.clone()
    } else {
        PhysicalPlan::Project {
            input: Box::new(left.clone()),
            exprs: ls.fields.iter().map(goose_ir::col_ref).collect(),
            schema: build_schema.clone(),
        }
    };
    let probe = if probe_schema == rs {
        right.clone()
    } else {
        PhysicalPlan::Project {
            input: Box::new(right.clone()),
            exprs: rs.fields.iter().map(goose_ir::col_ref).collect(),
            schema: probe_schema.clone(),
        }
    };
    let rename = |e: &Expr, from: &Schema, to: &Schema| {
        goose_ir::transform_expr_up_opt(e.clone(), &mut |node| {
            if matches!(node, Expr::Column { .. }) {
                let i = goose_ir::properties::column_slot(&node, from)?;
                return Some(goose_ir::Transformed::yes(goose_ir::col_ref(to.field(i))));
            }
            Some(goose_ir::Transformed::no(node))
        })
        .map(|v| v.data)
    };
    let on = on
        .iter()
        .map(|(l, r)| {
            Some((
                rename(r, &rs, &probe_schema)?,
                if build_schema == ls {
                    l.clone()
                } else {
                    rename(l, &ls, &build_schema)?
                },
            ))
        })
        .collect::<Option<Vec<_>>>()?;
    let restored = build_schema.merge(&probe_schema);
    let residual = match filter {
        Some(f) => Some(rename(f, &ls.merge(&rs), &restored)?),
        None => None,
    };
    if semi {
        // Each build row is emitted by the one table that owns it, so the caller keeps
        // the build partitioned. The output is exactly the build columns. When build
        // columns were disambiguated with internal `__build_i` names, wrap the join in
        // a restoring Project so downstream `prune_join_outputs` cannot expose them.
        let join_schema = if build_schema == ls {
            schema.clone()
        } else {
            Schema::new(
                l_idxs
                    .iter()
                    .map(|&i| build_schema.field(i).clone())
                    .collect(),
            )
        };
        let join = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(probe),
            right: Box::new(renamed_left),
            join_type: JoinType::RightSemi,
            on,
            null_equals_null: null_equals_null.to_vec(),
            filter: residual,
            schema: join_schema,
            output_projection: Some((Vec::new(), l_idxs.clone())),
        };
        if build_schema == ls {
            return Some(join);
        }
        let exprs = l_idxs
            .iter()
            .map(|&i| goose_ir::col_ref(build_schema.field(i)))
            .collect();
        return Some(PhysicalPlan::Project {
            input: Box::new(join),
            exprs,
            schema: schema.clone(),
        });
    }
    // Committed co-partitioned inputs already give each build row a single owner.
    let build = match broadcast_workers {
        Some(workers) => Required::partition(Partitioning::Broadcast, workers, false)
            .enforce_distribution(renamed_left),
        None => renamed_left,
    };
    // A pruned join keeps only the columns its restoring projection reads.
    let (join_schema, join_projection) = match output_projection {
        Some(_) => (
            Schema::new(
                r_idxs
                    .iter()
                    .map(|&i| probe_schema.field(i).clone())
                    .chain(l_idxs.iter().map(|&i| build_schema.field(i).clone()))
                    .collect(),
            ),
            Some((r_idxs.clone(), l_idxs.clone())),
        ),
        None => (probe_schema.merge(&build_schema), None),
    };
    let join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(probe),
        right: Box::new(build),
        join_type: match kind {
            JoinType::Right => JoinType::Left,
            JoinType::Left => JoinType::Right,
            JoinType::Inner => JoinType::Inner,
            _ => return None,
        },
        on,
        null_equals_null: null_equals_null.to_vec(),
        filter: residual,
        schema: join_schema,
        output_projection: join_projection,
    };
    let exprs = l_idxs
        .iter()
        .copied()
        .chain(r_idxs.iter().map(|&i| ls.len() + i))
        .map(|i| goose_ir::col_ref(restored.field(i)))
        .collect();
    Some(PhysicalPlan::Project {
        input: Box::new(join),
        exprs,
        schema: schema.clone(),
    })
}

/// Reverses the hash build of a join whose inputs are already co-partitioned, keeping
/// the caller's positional schema. The left semi form requires no residual, matching
/// the planner's semi flip; witness and membership builds keep their dedicated left build.
pub(crate) fn swap_build_side(join: &PhysicalPlan) -> Option<PhysicalPlan> {
    let PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left,
        right,
        join_type,
        on,
        null_equals_null,
        filter,
        schema,
        output_projection,
    } = join
    else {
        return None;
    };
    let supported = match join_type {
        JoinType::Inner | JoinType::Left => true,
        JoinType::LeftSemi => filter.is_none(),
        _ => false,
    };
    if !supported || on.is_empty() {
        return None;
    }
    flip_join(
        left,
        right,
        FlipJoinSpec {
            kind: *join_type,
            on,
            null_equals_null,
            filter,
            schema,
            output_projection: output_projection.as_ref(),
            broadcast_workers: None,
        },
    )
}

/// Resolve a parent's preferred distribution keys onto the probe side of a join
/// when the opposite side is expected to broadcast, so the probe's partitioning
/// passes straight through to the parent without an extra exchange.
pub(super) fn map_preferred_to_join_side(
    preferred: &[Expr],
    to_left: bool,
    ctx: JoinPrefCtx<'_>,
    on: &[(Expr, Expr)],
    probe_plan: &LogicalPlan,
    sizes: &size::PlanSizer,
) -> Vec<Expr> {
    let JoinPrefCtx {
        join_type,
        l_schema,
        r_schema,
        out_schema,
        num_workers,
    } = ctx;
    if preferred.is_empty() || join_type == JoinType::Full {
        return Vec::new();
    }
    if to_left && matches!(join_type, JoinType::Right | JoinType::RightSemi) {
        return Vec::new();
    }
    if !to_left
        && !matches!(
            join_type,
            JoinType::Inner | JoinType::Right | JoinType::RightSemi
        )
    {
        return Vec::new();
    }
    let probe_schema = if to_left { l_schema } else { r_schema };
    let mut mapped = Vec::new();
    let mut dropped_any = false;
    for pref in preferred {
        let Some(out_slot) = goose_ir::properties::column_slot(pref, out_schema) else {
            dropped_any = true;
            continue;
        };
        let candidate = if to_left {
            if out_slot < l_schema.len() {
                Some(goose_ir::col_ref(l_schema.field(out_slot)))
            } else if join_type == JoinType::Inner {
                let r_slot = out_slot - l_schema.len();
                on.iter().find_map(|(l, r)| {
                    (goose_ir::properties::column_slot(r, r_schema) == Some(r_slot)
                        && goose_ir::properties::column_slot(l, l_schema).is_some()
                        && l.data_type(l_schema)
                            .ok()
                            .is_some_and(|lt| r.data_type(r_schema).ok() == Some(lt)))
                    .then(|| l.clone())
                })
            } else {
                None
            }
        } else if join_type == JoinType::RightSemi {
            r_schema.fields.get(out_slot).map(goose_ir::col_ref)
        } else if out_slot >= l_schema.len() {
            let r_slot = out_slot - l_schema.len();
            r_schema.fields.get(r_slot).map(goose_ir::col_ref)
        } else if join_type == JoinType::Inner {
            on.iter().find_map(|(l, r)| {
                (goose_ir::properties::column_slot(l, l_schema) == Some(out_slot)
                    && goose_ir::properties::column_slot(r, r_schema).is_some()
                    && l.data_type(l_schema)
                        .ok()
                        .is_some_and(|lt| r.data_type(r_schema).ok() == Some(lt)))
                .then(|| r.clone())
            })
        } else {
            None
        };
        match candidate {
            Some(expr) => {
                if !mapped.contains(&expr) {
                    mapped.push(expr);
                }
            }
            None => dropped_any = true,
        }
    }
    if mapped.is_empty() {
        return Vec::new();
    }
    // Dropping a parent key narrows the partition domain; guard against routing a
    // probe subtree onto a low-NDV column such as a boolean or small enum.
    if dropped_any {
        let min_ndv = (num_workers as u64).saturating_mul(8).max(64);
        let mut ndv = 1u64;
        for expr in &mapped {
            let Ok(dt) = expr.data_type(probe_schema) else {
                return Vec::new();
            };
            let Some(domain) = sizes.preferred_key_domain(probe_plan, expr, &dt) else {
                return Vec::new();
            };
            ndv = ndv.saturating_mul(domain);
        }
        if ndv < min_ndv {
            return Vec::new();
        }
    }
    mapped
}

/// Resolve the ordered equi-join key indices whose join output columns match the
/// parent's preferred partitioning, along with whether repartitioning onto that
/// subset is safe from key-skew (`true` for full-width matches or high-NDV subsets).
pub(super) fn preferred_join_indices(
    preferred: &[Expr],
    exchange_keys: &[(Expr, Expr)],
    ctx: JoinPrefCtx<'_>,
    sides: (&LogicalPlan, &LogicalPlan),
    sizes: &size::PlanSizer,
) -> Option<(Vec<usize>, bool)> {
    let JoinPrefCtx {
        join_type,
        l_schema,
        r_schema,
        out_schema,
        num_workers,
    } = ctx;
    let (left, right) = sides;
    let mut sub_idx = Vec::new();
    for pref in preferred {
        let Some(out_slot) = goose_ir::properties::column_slot(pref, out_schema) else {
            continue;
        };
        let matched = if join_type == JoinType::RightSemi {
            (out_slot < r_schema.len())
                .then_some(out_slot)
                .and_then(|r_slot| {
                    exchange_keys.iter().position(|(_, r)| {
                        goose_ir::properties::column_slot(r, r_schema) == Some(r_slot)
                    })
                })
        } else if join_type == JoinType::Right {
            out_slot.checked_sub(l_schema.len()).and_then(|r_slot| {
                exchange_keys.iter().position(|(_, r)| {
                    goose_ir::properties::column_slot(r, r_schema) == Some(r_slot)
                })
            })
        } else if out_slot < l_schema.len() {
            exchange_keys
                .iter()
                .position(|(l, _)| goose_ir::properties::column_slot(l, l_schema) == Some(out_slot))
        } else if join_type == JoinType::Inner {
            let r_slot = out_slot - l_schema.len();
            exchange_keys
                .iter()
                .position(|(_, r)| goose_ir::properties::column_slot(r, r_schema) == Some(r_slot))
        } else {
            None
        };
        if let Some(i) = matched
            && !sub_idx.contains(&i)
        {
            sub_idx.push(i);
        }
    }
    if sub_idx.is_empty() {
        return None;
    }
    if sub_idx.len() == exchange_keys.len() {
        return Some((sub_idx, true));
    }
    let min_ndv = (num_workers as u64).saturating_mul(8).max(64);
    let mut ndv = 1u64;
    let mut allow_repart = true;
    for &i in &sub_idx {
        let (plan, key, key_schema) = if matches!(join_type, JoinType::Right | JoinType::RightSemi)
        {
            (right, &exchange_keys[i].1, r_schema)
        } else {
            (left, &exchange_keys[i].0, l_schema)
        };
        let Ok(dt) = key.data_type(key_schema) else {
            allow_repart = false;
            break;
        };
        let Some(domain) = sizes.preferred_key_domain(plan, key, &dt) else {
            allow_repart = false;
            break;
        };
        ndv = ndv.saturating_mul(domain);
    }
    if ndv < min_ndv {
        allow_repart = false;
    }
    Some((sub_idx, allow_repart))
}
