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

//! Place the existing typed partial/final aggregate stages around expansion or a dimension join.
//! Final reads states by position, so each rewrite explicitly lays out keys followed by states.
use goose_ir::AggFunc;
use goose_ir::Transformed;
use goose_ir::transform_expr_up;

use super::cardinality::bare;
use super::cardinality::fact_rows as rows;
use super::cardinality::key_ndv;
use super::cardinality::selectivity;
use super::*;
use crate::error::ExecError;

fn expand(
    input: &PhysicalPlan,
    groups: &[Expr],
    args: &[Expr],
    agg_schema: &Schema,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> exn::Result<Option<PhysicalPlan>, ExecError> {
    let PhysicalPlan::Expand {
        input,
        projections,
        schema,
    } = input
    else {
        return Ok(None);
    };
    if projections.len() < 2 {
        return Ok(None);
    }
    let mut indices = vec![];
    for g in groups {
        let Some(i) = goose_ir::properties::column_slot(g, schema) else {
            return Ok(None);
        };
        indices.push(i);
    }
    let mut keys = Vec::new();
    for set in projections {
        for &i in &indices {
            match &set[i] {
                Expr::Literal(_) => {}
                Expr::Column { .. } => {
                    if !keys.contains(&set[i]) {
                        keys.push(set[i].clone());
                    }
                }
                _ => return Ok(None),
            }
        }
    }
    // Grouping this partition before duplicating rows into grouping sets can
    // only reduce its size when the union of the grouping keys can repeat.
    if keys.is_empty()
        || super::properties::partition_keys_of(input).unique_on_exprs(&keys, &input.schema_ref())
    {
        return Ok(None);
    }
    let mut translated = vec![];
    for arg in args {
        let mut ok = true;
        let r = transform_expr_up(arg.clone(), &mut |e| {
            if let Expr::Column { .. } = &e {
                if let Some(i) = goose_ir::properties::column_slot(&e, schema) {
                    let first = &projections[0][i];
                    if projections.iter().all(|p| p[i] == *first) {
                        return Ok(Transformed::yes(first.clone()));
                    }
                }
                ok = false;
            }
            Ok(Transformed::no(e))
        })
        .map_err(ExecError::from)?;
        if !ok {
            return Ok(None);
        }
        translated.push(r.data);
    }
    let (base, states) = match join(
        input,
        &keys,
        &translated,
        catalog,
        stats,
        schema,
        AggregatePlacement::UnderExpand,
    )? {
        Some(p) => {
            let states = p.schema().fields[keys.len()..].to_vec();
            (p, states)
        }
        None => super::aggregate::partial((**input).clone(), keys, &translated, Some(schema))?,
    };
    let sets = projections
        .iter()
        .map(|p| {
            indices
                .iter()
                .map(|&i| p[i].clone())
                .chain(states.iter().map(col_ref))
                .collect()
        })
        .collect::<Vec<Vec<_>>>();
    if sets.len() == 2 && !crate::operators::hash_agg::rollup::prefix_chain(&sets, groups.len()) {
        return Ok(None);
    }
    let names = groups
        .iter()
        .enumerate()
        .map(|(i, e)| {
            agg_schema
                .fields
                .get(i)
                .map_or_else(|| e.output_name(), |f| f.name.clone())
        })
        .chain(states.iter().map(|f| f.name.clone()))
        .collect::<Vec<_>>();
    let mut schema =
        goose_ir::plan::expand_schema(&base.schema(), &sets, &names).map_err(ExecError::from)?;
    for f in &mut schema.fields {
        if !f.column_id().is_bound() {
            f.id = Some(next_column_id());
        }
    }
    Ok(Some(PhysicalPlan::Expand {
        input: Box::new(base),
        projections: sets,
        schema,
    }))
}

/// Compare weighted scalar [`PhysicalCost`] of pushing partial aggregation below
/// the join vs aggregating directly above the join.
///
/// Accounts for filtered dimension selectivity (a very selective dimension shrinks
/// the fact table before aggregation, making pushdown counterproductive, whereas a
/// non-selective or fan-out dimension benefits strongly from pre-aggregation),
/// join probe/build work, partial/final hash-table work, and optional memory spill.
#[expect(
    clippy::too_many_arguments,
    reason = "Costed eager comparison prices fact/dim rows, join output, key/state widths, placement, profile, and memory budget"
)]
fn cheaper_partial_costed(
    fact_rows: f64,
    partial_groups: f64,
    dim_rows: f64,
    joined_rows_no_push: f64,
    joined_rows_with_push: f64,
    partial_width: usize,
    final_width: usize,
    join_width: usize,
    expand_state_width: Option<usize>,
    placement: AggregatePlacement,
    profile: CostProfile,
    memory_limit: Option<usize>,
) -> bool {
    let partial_groups_clamped = partial_groups.min(fact_rows).max(1.0);
    // If pre-aggregating the fact side yields negligible row reduction (<10%) and the join does
    // not fan out the fact side, pushing Partial below the join cannot pay for the extra table.
    if partial_groups_clamped >= fact_rows * 0.90 && joined_rows_no_push <= fact_rows * 1.01 {
        return false;
    }

    let base_state = expand_state_width.unwrap_or(0);
    let post_extra = expand_state_width.map_or(0, |sw| final_width + sw * 2);

    let fact_agg_in_bytes = (fact_rows * (partial_width + base_state).max(8) as f64).ceil() as u64;
    // Key probing touches only the join key (`partial_width`) for every probe row; wide
    // dimension payloads (`join_width`) are materialized only for matched rows below.
    let fact_probe_bytes = (fact_rows * partial_width.max(8) as f64).ceil() as u64;
    let partial_state_bytes =
        (partial_groups_clamped * (partial_width + base_state).max(8) as f64).ceil() as u64;
    let partial_probe_bytes = (partial_groups_clamped * partial_width.max(8) as f64).ceil() as u64;
    let dim_bytes = (dim_rows.max(1.0) * join_width.max(8) as f64).ceil() as u64;

    // Each matched join row gathers and materializes `join_width` bytes of dimension payload
    // columns (wide string/decimal attributes such as `customer` in Q10).
    let join_mat_no_push_bytes =
        (joined_rows_no_push.max(1.0) * join_width.max(8) as f64).ceil() as u64;
    let join_mat_with_push_bytes =
        (joined_rows_with_push.max(1.0) * join_width.max(8) as f64).ceil() as u64;

    let joined_no_push_bytes =
        (joined_rows_no_push.max(1.0) * (final_width + base_state).max(8) as f64).ceil() as u64;
    let joined_with_push_bytes =
        (joined_rows_with_push.max(1.0) * (final_width + post_extra).max(8) as f64).ceil() as u64;
    let final_groups = partial_groups_clamped.min(joined_rows_no_push.max(1.0));
    let final_state_bytes = (final_groups * final_width.max(8) as f64).ceil() as u64;

    // Narrow fixed-width integer group keys (`width <= 16`, e.g. single/pair Int32/Int64 keys)
    // use compact flat/direct-mapped integer tables rather than general varlen row-tuple state.
    // Apply the same compact state weight symmetrically to both `Partial` and `Final` so a narrow
    // pre-join partial never gets an artificial advantage over an equally narrow post-join agg
    // (e.g. TPC-H Q03 where a selective dimension filters 90% of fact rows before aggregation).
    let compact_profile = |width: usize| {
        if width <= 16 && expand_state_width.is_none() {
            CostProfile {
                hash_agg_state_per_byte_milli: profile.hash_agg_state_per_byte_milli / 4,
                ..profile
            }
        } else {
            profile
        }
    };
    let partial_profile = compact_profile(partial_width);
    let final_profile = compact_profile(final_width);

    match placement {
        AggregatePlacement::Local => {
            // Local baseline runs a single HashAgg above the join; eager pushdown adds a Partial
            // HashAgg before the join and a Final HashAgg above it.
            let no_push = profile
                .hash_join_repartition_cost(0, dim_bytes, fact_probe_bytes, memory_limit)
                .saturating_add(profile.scan_cost(join_mat_no_push_bytes))
                .saturating_add(final_profile.hash_agg_cost(
                    0,
                    joined_no_push_bytes,
                    final_state_bytes,
                    memory_limit,
                ));
            let with_push = partial_profile
                .hash_agg_cost(0, fact_agg_in_bytes, partial_state_bytes, memory_limit)
                .saturating_add(profile.hash_join_repartition_cost(
                    0,
                    dim_bytes,
                    partial_probe_bytes,
                    memory_limit,
                ))
                .saturating_add(profile.scan_cost(join_mat_with_push_bytes))
                .saturating_add(final_profile.hash_agg_cost(
                    0,
                    joined_with_push_bytes,
                    final_state_bytes,
                    memory_limit,
                ));
            with_push < no_push
        }
        AggregatePlacement::Distributed => {
            // Distributed baseline already runs two-phase Partial+Exchange+Final; both plans share
            // the post-exchange Final HashAgg, so compare the pre-exchange Join+Partial stages.
            let no_push = profile
                .hash_join_repartition_cost(0, dim_bytes, fact_probe_bytes, memory_limit)
                .saturating_add(profile.scan_cost(join_mat_no_push_bytes))
                .saturating_add(final_profile.hash_agg_cost(
                    0,
                    joined_no_push_bytes,
                    final_state_bytes,
                    memory_limit,
                ));
            let with_push = partial_profile
                .hash_agg_cost(0, fact_agg_in_bytes, partial_state_bytes, memory_limit)
                .saturating_add(profile.hash_join_repartition_cost(
                    0,
                    dim_bytes,
                    partial_probe_bytes,
                    memory_limit,
                ))
                .saturating_add(profile.scan_cost(join_mat_with_push_bytes));
            with_push < no_push
        }
        AggregatePlacement::UnderExpand => {
            // Under Expand/rollup, declining pushdown lets one post-join Partial double as Level 0,
            // so eager pushdown must pay for both the pre-join Partial and post-join rollup pass.
            let no_push = profile
                .hash_join_repartition_cost(0, dim_bytes, fact_probe_bytes, memory_limit)
                .saturating_add(profile.scan_cost(join_mat_no_push_bytes))
                .saturating_add(final_profile.hash_agg_cost(
                    0,
                    joined_no_push_bytes,
                    final_state_bytes,
                    memory_limit,
                ));
            let with_push = partial_profile
                .hash_agg_cost(0, fact_agg_in_bytes, partial_state_bytes, memory_limit)
                .saturating_add(profile.hash_join_repartition_cost(
                    0,
                    dim_bytes,
                    partial_probe_bytes,
                    memory_limit,
                ))
                .saturating_add(profile.scan_cost(join_mat_with_push_bytes))
                .saturating_add(final_profile.hash_agg_cost(
                    0,
                    joined_with_push_bytes,
                    final_state_bytes,
                    memory_limit,
                ));
            with_push < no_push
        }
    }
}
// Moving a scalar expression below the join also changes its available bindings.
fn total_argument(
    expr: &Expr,
    fact_schema: &Schema,
    bounds: Option<(bool, Option<goose_ir::properties::ColBound<'_>>)>,
) -> bool {
    let unavailable = expr.any_expr(&mut |node| match node {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => fact_schema
            .resolve_column(*id, qualifier.as_deref(), name)
            .is_none(),
        Expr::OuterColumn { .. } | Expr::Aggregate { .. } => true,
        _ => false,
    });
    !unavailable
        && expr.is_infallible_with(
            Some(fact_schema),
            false,
            &|func| func == goose_ir::ScalarFunc::Coalesce,
            bounds,
        )
}

// An unfiltered dimension may itself be a tree of inner equijoins after join
// reordering. Its duplicate matches still duplicate each fact partial state.
fn unfiltered_dimension(p: &PhysicalPlan) -> bool {
    match p {
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type: JoinType::Inner,
            on,
            filter: None,
            ..
        } => {
            !on.is_empty()
                && on
                    .iter()
                    .all(|(l, r)| bare(l).is_some() && bare(r).is_some())
                && unfiltered_dimension(left)
                && unfiltered_dimension(right)
        }
        PhysicalPlan::Project { input, .. } | PhysicalPlan::Exchange { input, .. } => {
            unfiltered_dimension(input)
        }
        _ => !super::cardinality::plan_has_filter_or_reduction(p),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum AggregatePlacement {
    Local,
    Distributed,
    UnderExpand,
}

impl AggregatePlacement {
    fn for_workers(workers: usize) -> Self {
        if workers == 1 {
            Self::Local
        } else {
            Self::Distributed
        }
    }
}

fn conditional_parts<'a>(
    func: AggFunc,
    inputs: &'a [Expr],
    fs: &Schema,
    ds: &Schema,
) -> Option<(&'a Expr, &'a Expr, bool)> {
    if !matches!(func, AggFunc::Sum | AggFunc::Count) {
        return None;
    }
    let [
        Expr::Case {
            operand: None,
            when_then,
            else_expr,
            data_type: case_type,
        },
    ] = inputs
    else {
        return None;
    };
    let [(pred, value)] = when_then.as_slice() else {
        return None;
    };
    let opaque =
        |e: &Expr| e.any_expr(&mut |n| matches!(n, Expr::Try(_) | Expr::ScalarFunction { .. }));
    if opaque(pred)
        || opaque(value)
        || !total_argument(pred, ds, None)
        || !total_argument(value, fs, None)
        || value.data_type(fs).ok().as_ref() != Some(case_type)
        || (func == AggFunc::Sum
            && !case_type.is_signed_integer()
            && !matches!(case_type, DataType::Decimal(..)))
    {
        return None;
    }
    let null_else = match else_expr.as_deref() {
        None | Some(Expr::Literal(ScalarValue::Null(_))) => true,
        Some(Expr::Literal(v))
            if goose_ir::decimal::coefficient(v).is_some_and(|(n, _)| n == 0) =>
        {
            false
        }
        _ => return None,
    };
    Some((pred, value, null_else))
}

fn agg_expr(func: AggFunc, args: Vec<Expr>, data_type: DataType) -> Expr {
    Expr::Aggregate {
        func,
        args,
        data_type,
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        order_by: vec![],
    }
}

pub fn join(
    input: &PhysicalPlan,
    groups: &[Expr],
    args: &[Expr],
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
    reserved: &Schema,
    placement: AggregatePlacement,
) -> exn::Result<Option<PhysicalPlan>, ExecError> {
    join_with_cost(
        input,
        groups,
        args,
        catalog,
        stats,
        reserved,
        placement,
        CostProfile::default(),
        None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Costed eager pushdown threads join tree, group/agg expressions, catalog/stats, placement, and CostProfile"
)]
pub(super) fn join_with_cost(
    input: &PhysicalPlan,
    groups: &[Expr],
    args: &[Expr],
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
    reserved: &Schema,
    placement: AggregatePlacement,
    profile: CostProfile,
    memory_limit: Option<usize>,
) -> exn::Result<Option<PhysicalPlan>, ExecError> {
    let under_expand = placement == AggregatePlacement::UnderExpand;
    // Most aggregations have no dimension join to push through.
    if !matches!(
        input,
        PhysicalPlan::HashJoin {
            join_type: JoinType::Inner | JoinType::Left | JoinType::Right,
            ..
        } | PhysicalPlan::Project { .. }
    ) {
        return Ok(None);
    }
    let input_schema = input.schema();
    let output_groups = groups
        .iter()
        .map(|g| g.to_field(&input_schema))
        .collect::<Result<Vec<_>, _>>()
        .map_err(ExecError::from)?;
    let mut groups = groups.to_vec();
    let mut args = args.to_vec();
    let mut p = input;
    while let PhysicalPlan::Project {
        input,
        exprs,
        schema,
    } = p
    {
        // Inlining the referenced columns must not drop an error on another column.
        let input_schema = input.schema();
        if !exprs.iter().all(|e| total_argument(e, &input_schema, None)) {
            return Ok(None);
        }
        for expr in groups.iter_mut().chain(&mut args) {
            let Some(inlined) = super::prune::inline_projection(expr.take(), schema, exprs) else {
                return Ok(None);
            };
            *expr = inlined;
        }
        p = input;
    }
    let PhysicalPlan::HashJoin {
        left,
        right,
        on,
        null_equals_null,
        join_type: join_type @ (JoinType::Inner | JoinType::Left | JoinType::Right),
        filter,
        output_projection,
        ..
    } = p
    else {
        return Ok(None);
    };
    let join_type = *join_type;
    let is_outer = matches!(join_type, JoinType::Left | JoinType::Right);
    if null_equals_null.iter().any(|&flag| flag) {
        return Ok(None);
    }
    // Outer joins require exact equality keys with no residual filter so unmatched
    // rows on the preserved side never depend on non-key columns.
    if is_outer && filter.is_some() {
        return Ok(None);
    }
    let mut join_keys = on.clone();
    if let Some(filter) = filter {
        let ls = left.schema();
        let rs = right.schema();
        let combined = ls.merge(&rs);
        let side = |e: &Expr| goose_ir::properties::column_slot(e, &combined).map(|i| i < ls.len());
        for predicate in split_conjunction(filter.clone()) {
            let Expr::BinaryExpr {
                left,
                op: goose_ir::BinaryOp::Eq,
                right,
                ..
            } = &predicate
            else {
                return Ok(None);
            };
            let pair = match (side(left), side(right)) {
                (Some(true), Some(false)) => ((**left).clone(), (**right).clone()),
                (Some(false), Some(true)) => ((**right).clone(), (**left).clone()),
                _ => return Ok(None),
            };
            if pair
                .0
                .data_type(&ls)
                .ok()
                .zip(pair.1.data_type(&rs).ok())
                .is_none_or(|(a, b)| a != b)
            {
                return Ok(None);
            }
            if !join_keys.contains(&pair) {
                join_keys.push(pair);
            }
        }
    }
    let on = &join_keys;
    if on.is_empty() {
        return Ok(None);
    }
    let Some((l, r)) = rows(left, catalog).zip(rows(right, catalog)) else {
        return Ok(None);
    };
    // For LEFT/RIGHT joins, only the preserved side can be locally pre-aggregated while
    // keeping exact unmatched NULL-padded rows and matched multiplicities.
    let swapped = match join_type {
        JoinType::Left => false,
        JoinType::Right => true,
        JoinType::Inner => r > l,
        _ => unreachable!(),
    };
    let (fact, dim) = if swapped {
        (right, left)
    } else {
        (left, right)
    };
    let dim_unfiltered = unfiltered_dimension(dim);
    // Keep conditional CASE pivots on unfiltered inner dimensions only, where the
    // existing pivot mask invariants are proven.
    let allow_conditional = !under_expand && !is_outer && dim_unfiltered;
    // Outer joins only permit algebraically decomposable aggregates (`Count/Sum/Min/Max/Avg`).
    if is_outer
        && args.iter().any(|e| {
            !matches!(
                e,
                Expr::Aggregate {
                    distinct: false,
                    filter: None,
                    order_by,
                    func: AggFunc::Sum
                        | AggFunc::Min
                        | AggFunc::Max
                        | AggFunc::Avg
                        | AggFunc::Count,
                    ..
                } if order_by.is_empty()
            )
        })
    {
        return Ok(None);
    }
    let fs = fact.schema();
    let ds = dim.schema();
    if fs
        .fields
        .iter()
        .any(|f| ds.index_of_id(f.column_id()).is_some())
    {
        return Ok(None);
    }
    if let Some((li, ri)) = output_projection {
        let projected = left
            .schema()
            .project(li)
            .map_err(ExecError::from)?
            .merge(&right.schema_ref().project(ri).map_err(ExecError::from)?);
        if projected != p.schema() {
            return Ok(None);
        }
    }
    let mut dimension_key = false;
    for g in &groups {
        let mut columns = HashSet::new();
        g.referenced_ids_in(&ds, &mut columns);
        if !columns.is_empty() && columns.iter().all(|&c| ds.index_of_id(c).is_some()) {
            dimension_key = true;
        } else if !total_argument(g, &fs, None) {
            return Ok(None);
        }
    }
    enum AggEmit {
        Plain(usize),
        Conditional(Expr, usize, Option<usize>, bool),
    }
    let shared_key = |e: &Expr| {
        let Expr::Aggregate {
            func,
            args,
            data_type,
            ..
        } = e
        else {
            return None;
        };
        let slot = match args.as_slice() {
            [] => None,
            [arg] => Some(goose_ir::properties::column_slot(arg, &fs)?),
            _ => return None,
        };
        Some((*func, data_type.clone(), slot))
    };
    let mut partials: Vec<Expr> = Vec::new();
    let mut partial_specs: Vec<AggSpec> = Vec::new();
    let mut emits: Vec<AggEmit> = Vec::with_capacity(args.len());
    let mut cond_count = 0usize;
    let mut needs_exact_bound = false;
    let mut push_partial = |agg: Expr, dedup: bool| -> exn::Result<usize, ExecError> {
        if dedup
            && let Some(key) = shared_key(&agg)
            && let Some(i) = partials
                .iter()
                .position(|p| shared_key(p).as_ref() == Some(&key))
        {
            return Ok(i);
        }
        partial_specs.push(AggSpec::from_expr(&agg, &fs)?);
        partials.push(agg);
        Ok(partials.len() - 1)
    };
    let col_bound = |slot: usize| match super::properties::filter_origin(
        fact,
        slot,
        super::properties::LineageUse::ExchangeSource,
    ) {
        Some((PhysicalPlan::Scan { spec }, field)) => catalog
            .get(&spec.table_name)?
            .integer_bounds(&field.name)
            .map(|(lo, hi)| goose_ir::properties::NumericBound::Integer(lo, hi)),
        _ => None,
    };
    for agg in &args {
        let Expr::Aggregate {
            func,
            args: inputs,
            data_type,
            ..
        } = agg
        else {
            return Ok(None);
        };
        if let Some((pred, value, null_else)) = allow_conditional
            .then(|| conditional_parts(*func, inputs, &fs, &ds))
            .flatten()
        {
            let i = push_partial(
                agg_expr(*func, vec![value.clone()], data_type.clone()),
                true,
            )?;
            let pop = (*func == AggFunc::Count && !null_else)
                .then(|| push_partial(agg_expr(AggFunc::Count, vec![], DataType::Int64), true))
                .transpose()?;
            cond_count += 1;
            dimension_key = true;
            emits.push(AggEmit::Conditional(pred.clone(), i, pop, null_else));
        } else {
            // Restrict early evaluation below an inner join to total fact-side arguments.
            for e in inputs {
                if !total_argument(e, &fs, Some((false, Some(&col_bound)))) {
                    if total_argument(e, &fs, Some((true, Some(&col_bound)))) {
                        needs_exact_bound = true;
                    } else {
                        return Ok(None);
                    }
                }
            }
            emits.push(AggEmit::Plain(push_partial(agg.clone(), cond_count > 0)?));
        }
    }
    if !dimension_key && !is_outer {
        return Ok(None);
    }
    // COUNT and wide decimal SUM carry exact partial states without finalizing a discarded group.
    let exact = partials.iter().all(|agg| match agg {
        Expr::Aggregate {
            func: AggFunc::Count,
            ..
        } => true,
        Expr::Aggregate {
            func: AggFunc::Sum,
            args,
            ..
        } => matches!(
            args.first().and_then(|e| e.data_type(&fs).ok()),
            Some(DataType::Decimal(19..=38, _))
        ),
        _ => false,
    });
    if !exact && needs_exact_bound {
        return Ok(None);
    }
    let mut keys = Vec::new();
    for (l, r) in on {
        let e = if swapped { r } else { l };
        if bare(e).is_none() {
            return Ok(None);
        }
        if !keys.contains(e) {
            keys.push(e.clone());
        }
    }
    enum OutputSlot {
        FactKey(usize),
        Expr(Expr),
    }
    let mut output_slots = Vec::with_capacity(groups.len());
    for g in &groups {
        if total_argument(g, &fs, None) {
            let idx = keys.iter().position(|k| k == g).unwrap_or_else(|| {
                keys.push(g.clone());
                keys.len() - 1
            });
            output_slots.push(OutputSlot::FactKey(idx));
        } else {
            output_slots.push(OutputSlot::Expr(g.clone()));
        }
    }
    if super::properties::partition_keys_of(fact).unique_on_exprs(&keys, &fs) {
        return Ok(None);
    }
    let mut key_fields = Vec::with_capacity(keys.len());
    for k in &keys {
        key_fields.push(k.to_field(&fs).map_err(ExecError::from)?);
    }
    let mut key_keys = HashSet::new();
    if key_fields
        .iter()
        .any(|f| !key_keys.insert(f.column_id()) || ds.index_of_id(f.column_id()).is_some())
    {
        return Ok(None);
    }

    let fact_base_rows = (if swapped { r } else { l }) as f64;
    let dim_base_rows = (if swapped { l } else { r }) as f64;
    let fact_rows = (fact_base_rows * selectivity(fact, catalog, stats)).max(1.0);
    let dim_sel = selectivity(dim, catalog, stats);
    let dim_est_rows = (dim_base_rows * dim_sel).max(1.0);
    let estimate: f64 = {
        let mut key_ndvs = Vec::with_capacity(keys.len());
        for k in &keys {
            let mut columns = HashSet::new();
            k.referenced_columns(&mut columns);
            let ndv = on
                .iter()
                .find(|(l, r)| (if swapped { r } else { l }) == k)
                .and_then(|(l, r)| bare(if swapped { l } else { r }))
                .and_then(|n| key_ndv(dim, n, catalog).or_else(|| rows(dim, catalog)));
            let expression_domain = columns.iter().try_fold(1u64, |n, c| {
                Some(n.saturating_mul(key_ndv(fact, c, catalog)?))
            });
            // Grouping runs before the join. Keys without a dimension match
            // still allocate a group. Use the opposite domain only as a
            // fallback when the input has no cardinality estimate.
            let ndv = expression_domain.or(ndv);
            key_ndvs.push(ndv.map_or(fact_rows, |n| n.max(1) as f64));
        }
        key_ndvs.into_iter().product()
    };
    // After filtering rows, not every distinct group from the full source
    // survives. A key with n/d occurrences survives with probability 1-(1-f)^(n/d).
    let base_rows = fact_base_rows;
    let estimate = if exact && fact_rows < base_rows && estimate < base_rows {
        -estimate * ((-fact_rows / base_rows).ln_1p() * (base_rows / estimate)).exp_m1()
    } else {
        estimate
    };
    // Estimate join output cardinality with and without pre-aggregation so selective
    // filtered dimensions do not pay for pre-aggregating rows that the join discards.
    let join_key_ndvs: Vec<(Option<u64>, Option<u64>)> = on
        .iter()
        .map(|(lk, rk)| {
            let (fe, de) = if swapped { (rk, lk) } else { (lk, rk) };
            let f_ndv = bare(fe).and_then(|n| side_key_ndv(fact, n, catalog, stats));
            let d_ndv = bare(de).and_then(|n| side_key_ndv(dim, n, catalog, stats));
            (f_ndv, d_ndv)
        })
        .collect();
    // When the dimension is filtered, only allow costed eager pushdown if we have dimension
    // key NDVs (so join survival/fan-out is measured) or the dimension is a single lightly
    // filtered scan; never push blindly below an unmeasured multi-filtered dimension join.
    if !dim_unfiltered {
        let has_dim_ndv = join_key_ndvs.iter().any(|(_, d)| d.is_some());
        if !has_dim_ndv {
            let dim_sel = dim_est_rows / dim_base_rows.max(1.0);
            let mut dim_leaf = dim.as_ref();
            while let PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Exchange { input, .. } = dim_leaf
            {
                dim_leaf = input.as_ref();
            }
            if !matches!(dim_leaf, PhysicalPlan::Scan { .. }) || dim_sel < 0.85 {
                return Ok(None);
            }
        }
    }
    let est_join_type = match join_type {
        JoinType::Right => JoinType::Left,
        other => other,
    };
    let joined_rows_no_push = goose_ir::stats::estimate_join_cardinality_with_ndvs(
        goose_ir::stats::CardinalityEstimate {
            est_rows: fact_rows,
            base_rows: fact_base_rows,
        },
        goose_ir::stats::CardinalityEstimate {
            est_rows: dim_est_rows,
            base_rows: dim_base_rows,
        },
        est_join_type,
        on.len(),
        &join_key_ndvs,
        None,
    )
    .est_rows;
    // Pushing Partial aggregation below a selective filtered inner dimension severs
    // runtime filter pushdown from that dimension into the fact scan, forcing a full
    // fact scan and group build over rows the join would discard. Keep Partial above
    // the join unless the join fans out (M:N amplification).
    if !is_outer
        && !dim_unfiltered
        && !under_expand
        && joined_rows_no_push <= fact_rows * 1.05
        && (dim_sel < 0.85 || joined_rows_no_push < fact_rows * 0.85)
    {
        return Ok(None);
    }
    let partial_groups = estimate.min(fact_rows).max(1.0);
    let joined_rows_with_push = goose_ir::stats::estimate_join_cardinality_with_ndvs(
        goose_ir::stats::CardinalityEstimate {
            est_rows: partial_groups,
            base_rows: partial_groups.max(fact_base_rows),
        },
        goose_ir::stats::CardinalityEstimate {
            est_rows: dim_est_rows,
            base_rows: dim_base_rows,
        },
        est_join_type,
        on.len(),
        &join_key_ndvs,
        None,
    )
    .est_rows;
    // A tiny single-key integer dimension table fits in L1/L2 cache and has its Utf8
    // group keys dictionary-encoded to 4-byte u32 codes during local grouping. Splitting
    // into Partial+Final before such a tiny dimension when the partial group table already
    // exceeds L3 cache saves almost nothing on the probe while risking severe group
    // inflation when the join key is finer-grained than the dimension's grouping attributes.
    const SMALL_DICT_DIM_MAX_ROWS: u64 = 4_096;
    const SMALL_DICT_MIN_PROBE_RATIO: f64 = 32.0;
    const SMALL_DICT_MAX_PARTIAL_GROUPS: f64 = 262_144.0;
    let mut dim_base = dim.as_ref();
    while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = dim_base {
        dim_base = input.as_ref();
    }
    let small_dict_dim = placement == AggregatePlacement::Local
        && !under_expand
        && !is_outer
        && on.len() == 1
        && rows(dim, catalog).is_some_and(|n| {
            n <= SMALL_DICT_DIM_MAX_ROWS && fact_rows >= (n as f64) * SMALL_DICT_MIN_PROBE_RATIO
        })
        && matches!(dim_base, PhysicalPlan::Scan { .. })
        && on.iter().all(|(l, r)| {
            let (fe, de) = if swapped { (r, l) } else { (l, r) };
            fe.data_type(&fs).is_ok_and(|t| t.is_integer())
                && de.data_type(&ds).is_ok_and(|t| t.is_integer())
        });
    let key_width =
        |exprs: &[Expr], schema: &Schema, dict_dim: bool| -> exn::Result<usize, ExecError> {
            exprs
                .iter()
                .map(|e| {
                    let dt = e.data_type(schema)?;
                    if dict_dim
                        && dt == DataType::Utf8
                        && bare(e).is_some_and(|n| ds.index_of(n).is_some())
                    {
                        Ok(4)
                    } else {
                        Ok(dt.nominal_byte_width())
                    }
                })
                .sum::<Result<usize, goose_ir::IrError>>()
                .map_err(|e| exn::Exn::new(ExecError::from(e)))
        };
    let final_width = key_width(&groups, &fs.merge(&ds), small_dict_dim)? + cond_count;
    let partial_width = key_width(&keys, &fs, false)?;
    let join_width = ds
        .fields
        .iter()
        .map(|f| {
            if small_dict_dim && f.data_type == DataType::Utf8 {
                4
            } else {
                f.data_type.nominal_byte_width()
            }
        })
        .sum();
    let expand_state_width = under_expand.then(|| {
        partial_specs
            .iter()
            .flat_map(|spec| spec.partial_fields(0))
            .map(|f| f.data_type.nominal_byte_width())
            .sum::<usize>()
            .max(8)
    });
    let cheaper = !(small_dict_dim && estimate > SMALL_DICT_MAX_PARTIAL_GROUPS)
        && cheaper_partial_costed(
            fact_rows,
            estimate,
            dim_est_rows,
            joined_rows_no_push,
            joined_rows_with_push,
            partial_width,
            final_width,
            join_width,
            expand_state_width,
            placement,
            profile,
            memory_limit,
        );
    // A wide outer join may have no cheap grouping of its own, while a join
    // further down can aggregate on a narrow foreign key. Allow multi-hop
    // recursion for algebraically decomposable aggregates with total arguments.
    let can_recurse_multihop = !under_expand
        && !needs_exact_bound
        && partials.iter().all(|agg| {
            matches!(
                agg,
                Expr::Aggregate {
                    func: AggFunc::Count
                        | AggFunc::Sum
                        | AggFunc::Min
                        | AggFunc::Max
                        | AggFunc::Avg,
                    ..
                }
            )
        });
    if !cheaper && (!dim_unfiltered || !(exact || can_recurse_multihop)) {
        return Ok(None);
    }
    let reserved = reserved.merge(&p.schema());
    let (base, states) = match join_with_cost(
        fact,
        &keys,
        &partials,
        catalog,
        stats,
        &reserved,
        placement,
        profile,
        memory_limit,
    )? {
        Some(base) => {
            let states = base.schema().fields[keys.len()..].to_vec();
            (base, states)
        }
        None if cheaper => {
            // A producer can send mergeable states when the exchange can route
            // those states on the same keys. Final above the join combines states
            // for groups that occurred on more than one producer.
            // Every partial key other than a join key already comes from GROUP BY.
            // The unique Final fast path can carry a single join key through either
            // equal column. Keep Partial on the receiver so it sees the whole group.
            let keeps_join_key = || {
                let [(left, right)] = on.as_slice() else {
                    return false;
                };
                let schema = fs.merge(&ds);
                let slot = |e: &Expr| goose_ir::properties::direct_slot(e, &schema);
                let key_slots = [slot(left), slot(right)];
                groups
                    .iter()
                    .filter_map(slot)
                    .any(|i| key_slots.contains(&Some(i)))
            };
            let exchange = match fact.as_ref() {
                PhysicalPlan::Exchange {
                    input,
                    partitioning,
                } => match partitioning {
                    Partitioning::Broadcast => Some((input, partitioning)),
                    Partitioning::Hash(route, _)
                        if !keeps_join_key()
                            && route.iter().all(|key| {
                                matches!(key, Expr::Column { .. }) && keys.contains(key)
                            }) =>
                    {
                        Some((input, partitioning))
                    }
                    _ => None,
                },
                _ => None,
            };
            if let Some((input, partitioning)) = exchange {
                let (p, states) =
                    super::aggregate::partial((**input).clone(), keys, &partials, Some(&reserved))?;
                (
                    PhysicalPlan::Exchange {
                        input: Box::new(p),
                        partitioning: partitioning.clone(),
                    },
                    states,
                )
            } else {
                super::aggregate::partial((**fact).clone(), keys, &partials, Some(&reserved))?
            }
        }
        None => return Ok(None),
    };
    let base_schema = base.schema();
    let (left, right) = if swapped {
        (dim.clone(), Box::new(base))
    } else {
        (Box::new(base), dim.clone())
    };
    let schema = Schema::new(join_type.output_columns(
        left.schema().fields,
        right.schema_ref().fields.iter().cloned(),
        |f| f.nullable = true,
    ));
    let mut join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left,
        right,
        schema: schema.clone(),
        join_type,
        on: on.clone(),
        filter: None,
        null_equals_null: Vec::new(),
        output_projection: None,
    };
    // The local partial is materialized once in either order. Reuse its keys
    // before building the dimension, then probe normally so final grouping
    // can still verify the dimension's uniqueness from the built hash table.
    if placement == AggregatePlacement::Local && !swapped && !is_outer {
        super::build_side::prepare_grouped_probe(&mut join, catalog, estimate.min(fact_rows));
    }
    let mut exprs: Vec<Expr> = output_slots
        .into_iter()
        .zip(&output_groups)
        .map(|(slot, _field)| match slot {
            OutputSlot::FactKey(idx) => col_ref(&base_schema.fields[idx]),
            OutputSlot::Expr(e) => e,
        })
        .collect();
    let mut fields = Vec::with_capacity(exprs.len() + states.len());
    for (expr, mut original) in exprs.iter().zip(output_groups) {
        if expr.data_type(&schema).map_err(ExecError::from)? != original.data_type {
            return Ok(None);
        }
        if !original.column_id().is_bound() {
            original = original.with_id(next_column_id());
        }
        fields.push(original);
    }
    if cond_count == 0 {
        exprs.extend(states.iter().map(col_ref));
        fields.extend(states);
    } else {
        let state_slice = |i: usize| {
            let off: usize = partial_specs[..i]
                .iter()
                .map(AggSpec::partial_col_count)
                .sum();
            &states[off..off + partial_specs[i].partial_col_count()]
        };
        for emit in emits {
            match emit {
                AggEmit::Plain(i) => {
                    for s in state_slice(i) {
                        exprs.push(col_ref(s));
                        fields.push(s.clone().with_id(next_column_id()));
                    }
                }
                AggEmit::Conditional(pred, i, pop, null_else) => {
                    let slice = state_slice(i);
                    let masked = partial_specs[i].mask_partial_exprs(
                        &pred,
                        slice,
                        null_else,
                        pop.map(|p| &state_slice(p)[0]),
                    )?;
                    for (s, expr) in slice.iter().zip(masked) {
                        fields.push(
                            s.clone()
                                .with_name(format!("__pivot_{}", fields.len()))
                                .with_id(next_column_id()),
                        );
                        exprs.push(expr);
                    }
                }
            }
        }
    }
    Ok(Some(PhysicalPlan::Project {
        input: Box::new(join),
        exprs,
        schema: Schema::new(fields),
    }))
}

pub fn plan(
    input: &PhysicalPlan,
    groups: &[Expr],
    args: &[Expr],
    schema: &Schema,
    workers: usize,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> exn::Result<Option<(PhysicalPlan, HashAggMode)>, ExecError> {
    if args.is_empty()
        || args.iter().any(|e| {
            !matches!(
                e,
                Expr::Aggregate {
                    distinct: false,
                    filter: None,
                    order_by,
                    func: AggFunc::Sum
                        | AggFunc::Min
                        | AggFunc::Max
                        | AggFunc::Avg
                        | AggFunc::StddevSamp
                        | AggFunc::StddevSampCentered
                        | AggFunc::Count,
                    ..
                } if order_by.is_empty()
            )
        })
    {
        return Ok(None);
    }
    let stream = match expand(input, groups, args, schema, catalog, stats)? {
        Some(p) => Some(p),
        None => join(
            input,
            groups,
            args,
            catalog,
            stats,
            schema,
            AggregatePlacement::for_workers(workers),
        )?,
    };
    let Some(mut stream) = stream else {
        return Ok(None);
    };
    let stream_schema = stream.schema();
    let keys = stream_schema
        .fields
        .iter()
        .take(groups.len())
        .map(col_ref)
        .collect::<Vec<_>>();
    if matches!(&stream, PhysicalPlan::Expand{projections,..} if crate::operators::hash_agg::rollup::prefix_chain(projections,keys.len()))
    {
        if workers == 1 {
            return Ok(Some((stream, HashAggMode::Rollup)));
        }
        let states = stream.schema();
        stream = PhysicalPlan::HashAgg {
            input: Box::new(stream),
            group_exprs: keys.clone(),
            aggr_exprs: args.to_vec(),
            mode: HashAggMode::RollupPartial(
                schema.fields[keys.len()..]
                    .iter()
                    .map(|f| f.data_type.clone())
                    .collect(),
            ),
            default_groups: vec![],
            default_key_positions: vec![],
            schema: states,
        };
    }
    Ok(Some((stream, HashAggMode::Final)))
}

fn coalesce_i64(expr: Expr, fallback: i64) -> Expr {
    Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Coalesce,
        args: vec![expr, Expr::Literal(ScalarValue::Int64(fallback))],
        data_type: DataType::Int64,
    }
}

fn cast_if_needed(expr: Expr, target: &DataType) -> Expr {
    if *target == DataType::Int64 {
        expr
    } else {
        Expr::Cast {
            expr: Box::new(expr),
            data_type: target.clone(),
        }
    }
}

fn mul_expr(left: Expr, right: Expr, data_type: DataType) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(left),
        op: goose_ir::BinaryOp::Mul,
        right: Box::new(right),
        data_type,
    }
}

fn side_key_ndv(
    side: &PhysicalPlan,
    col_name: &str,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> Option<u64> {
    if let Some(ndv) = key_ndv(side, col_name, catalog) {
        return Some(ndv);
    }
    let stats = stats?;
    let mut cur = side;
    loop {
        match cur {
            PhysicalPlan::Scan { spec } => {
                return stats
                    .distinct_estimate(&spec.table_name, col_name)
                    .map(goose_ir::stats::Estimate::costing_value)
                    .or_else(|| {
                        stats
                            .column_stats(&spec.table_name, col_name)
                            .and_then(|c| {
                                c.distinct_count
                                    .map(goose_ir::stats::Estimate::costing_value)
                            })
                    })
                    .or_else(|| stats.column_distinct_count(&spec.table_name, col_name));
            }
            PhysicalPlan::Filter { input, .. } | PhysicalPlan::Exchange { input, .. } => {
                cur = input.as_ref();
            }
            PhysicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let idx = schema.index_of(col_name)?;
                let src_name = bare(exprs.get(idx)?)?;
                return side_key_ndv(input, src_name, catalog, Some(stats));
            }
            _ => return None,
        }
    }
}

fn estimate_side_groups(
    side: &PhysicalPlan,
    side_rows: f64,
    keys: &[Expr],
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> f64 {
    if keys.is_empty() {
        return 1.0;
    }
    let mut prod = 1.0_f64;
    let mut known = false;
    for k in keys {
        if !expr_has_columns(k) {
            known = true;
            continue;
        }
        if let Some(name) = bare(k)
            && let Some(ndv) = side_key_ndv(side, name, catalog, stats)
        {
            prod = (prod * (ndv.max(1) as f64)).min(side_rows);
            known = true;
        } else {
            return side_rows;
        }
    }
    if known {
        prod.max(1.0).min(side_rows)
    } else {
        side_rows
    }
}

fn build_side_pre_agg(
    side: PhysicalPlan,
    keys: Vec<Expr>,
    aggs: Vec<Expr>,
    join_key_count: usize,
    workers: usize,
    side_tag: &str,
) -> exn::Result<(PhysicalPlan, Vec<Field>, Field, Vec<Field>), ExecError> {
    let side_schema = side.schema();
    let mut fields = Vec::with_capacity(keys.len() + aggs.len());
    for (i, k) in keys.iter().enumerate() {
        let mut f = k.to_field(&side_schema).map_err(ExecError::from)?;
        if !f.column_id().is_bound() {
            f = f.with_id(next_column_id());
        }
        // Keep unique names across left/right sides.
        if f.name.is_empty() {
            f.name = format!("__split_{side_tag}_k{i}");
        }
        fields.push(f);
    }
    let cnt_field = Field::new(format!("__split_cnt_{side_tag}"), DataType::Int64, false)
        .with_id(next_column_id());
    fields.push(cnt_field.clone());

    let mut agg_fields = Vec::with_capacity(aggs.len().saturating_sub(1));
    for (i, agg) in aggs.iter().enumerate().skip(1) {
        let dt = agg.data_type(&side_schema).map_err(ExecError::from)?;
        let nullable = !matches!(
            agg,
            Expr::Aggregate {
                func: AggFunc::Count,
                ..
            }
        );
        let f =
            Field::new(format!("__split_{side_tag}_a{i}"), dt, nullable).with_id(next_column_id());
        agg_fields.push(f.clone());
        fields.push(f);
    }

    let key_fields = fields[..keys.len()].to_vec();
    let agg_schema = Schema::new(fields);

    let plan = if workers <= 1 {
        PhysicalPlan::HashAgg {
            input: Box::new(side),
            group_exprs: keys,
            aggr_exprs: aggs,
            mode: HashAggMode::Single,
            default_groups: Vec::new(),
            default_key_positions: Vec::new(),
            schema: agg_schema,
        }
    } else {
        let (partial_plan, _states) =
            super::aggregate::partial(side, keys.clone(), &aggs, Some(&agg_schema))?;
        let partial_schema = partial_plan.schema();
        let exch_keys: Vec<Expr> = partial_schema.fields[..join_key_count]
            .iter()
            .map(col_ref)
            .collect();
        let exchanged = PhysicalPlan::Exchange {
            input: Box::new(partial_plan),
            partitioning: Partitioning::Hash(exch_keys, workers),
        };
        let final_groups: Vec<Expr> = partial_schema.fields[..keys.len()]
            .iter()
            .map(col_ref)
            .collect();
        PhysicalPlan::HashAgg {
            input: Box::new(exchanged),
            group_exprs: final_groups,
            aggr_exprs: aggs,
            mode: HashAggMode::Final,
            default_groups: Vec::new(),
            default_key_positions: Vec::new(),
            schema: agg_schema,
        }
    };

    Ok((plan, key_fields, cnt_field, agg_fields))
}

fn expr_has_columns(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| matches!(node, Expr::Column { .. }))
}

/// Returns `true` only when evaluating `expr` with every referenced column set to `NULL`
/// is guaranteed to produce `NULL`. Used to guard null-padded outer-join side expressions
/// in `DualSideSplit` against early evaluation of non-null-preserving constructs such as
/// `COALESCE`, `CASE`, `IS NULL`, or literals.
fn is_strictly_null_preserving(expr: &Expr) -> bool {
    use goose_ir::BinaryOp;
    match expr {
        Expr::Column { .. } => true,
        Expr::Cast { expr, .. } | Expr::TryCast { expr, .. } | Expr::UnaryExpr { expr, .. } => {
            is_strictly_null_preserving(expr)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } => {
            matches!(
                op,
                BinaryOp::Add
                    | BinaryOp::Sub
                    | BinaryOp::Mul
                    | BinaryOp::Div
                    | BinaryOp::IntDiv
                    | BinaryOp::Mod
                    | BinaryOp::Eq
                    | BinaryOp::NotEq
                    | BinaryOp::Lt
                    | BinaryOp::LtEq
                    | BinaryOp::Gt
                    | BinaryOp::GtEq
                    | BinaryOp::BitAnd
                    | BinaryOp::BitOr
                    | BinaryOp::BitXor
                    | BinaryOp::ShiftLeft
                    | BinaryOp::ShiftRight
            ) && (is_strictly_null_preserving(left) || is_strictly_null_preserving(right))
        }
        _ => false,
    }
}

/// Classify an expression in `try_dual_side_split` to either Left (`Some(true)`) or Right
/// (`Some(false)`), enforcing:
/// - Column-free constant expressions always route to the preserved side (`Left` for
///   `Inner`/`Left`, `Right` for `Right`), never to the null-padded side of an outer join.
/// - Expressions referencing the null-padded side of an outer join must be strictly null-preserving
///   (`NULL` input => `NULL` output).
fn classify_split_side(expr: &Expr, join_type: JoinType, ls: &Schema, rs: &Schema) -> Option<bool> {
    if !expr_has_columns(expr) {
        let preserved_is_left = join_type != JoinType::Right;
        let schema = if preserved_is_left { ls } else { rs };
        return total_argument(expr, schema, None).then_some(preserved_is_left);
    }
    if total_argument(expr, ls, None) {
        if join_type == JoinType::Right && !is_strictly_null_preserving(expr) {
            return None;
        }
        return Some(true);
    }
    if total_argument(expr, rs, None) {
        if join_type == JoinType::Left && !is_strictly_null_preserving(expr) {
            return None;
        }
        return Some(false);
    }
    None
}

/// Build a costed M:N dual-side split pre-aggregation candidate over an `Inner`, `Left`,
/// or `Right` equi-join: both inputs are independently pre-aggregated by
/// `(join_keys U side_group_keys)` before joining, and algebraically combined above the join
/// (`COUNT -> SUM(cnt_a * cnt_b)`, `SUM -> SUM(sum_a * cnt_b)`, `MIN/MAX -> MIN/MAX`).
///
/// Returns `Ok(Some((plan, total_cost, note)))` when structurally valid and estimable;
/// the caller (`search::search_aggregate`) competes it against standard aggregate plans
/// via weighted scalar [`PhysicalCost`].
#[expect(
    clippy::too_many_arguments,
    reason = "Dual-side split aggregation coordinates both join inputs, join keys, group/agg expressions, CostProfile, and worker count"
)]
pub(super) fn try_dual_side_split(
    left: PhysicalPlan,
    right: PhysicalPlan,
    left_cost: PhysicalCost,
    right_cost: PhysicalCost,
    join_type: JoinType,
    on: &[(Expr, Expr)],
    groups: &[Expr],
    args: &[Expr],
    out_schema: &Schema,
    default_groups: &[Vec<ScalarValue>],
    workers: usize,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
    profile: CostProfile,
    memory_limit: Option<usize>,
    broadcast_threshold: u64,
) -> exn::Result<Option<(PhysicalPlan, PhysicalCost, String)>, ExecError> {
    if !matches!(
        join_type,
        JoinType::Inner | JoinType::Left | JoinType::Right
    ) || on.is_empty()
        || args.is_empty()
    {
        return Ok(None);
    }

    let ls = left.schema();
    let rs = right.schema();
    if ls
        .fields
        .iter()
        .any(|f| rs.index_of_id(f.column_id()).is_some())
    {
        return Ok(None);
    }
    if !on
        .iter()
        .all(|(lk, rk)| bare(lk).is_some() && bare(rk).is_some())
    {
        return Ok(None);
    }

    // Only allow strictly algebraically decomposable aggregates (`Count`, `Sum`, `Min`, `Max`).
    enum SplitAgg {
        CountStar,
        LeftCount(usize),
        RightCount(usize),
        LeftSum(usize, DataType),
        RightSum(usize, DataType),
        LeftMinMax(AggFunc, usize),
        RightMinMax(AggFunc, usize),
    }

    let mut l_keys: Vec<Expr> = Vec::new();
    let mut r_keys: Vec<Expr> = Vec::new();
    let mut join_key_pairs: Vec<(usize, usize)> = Vec::with_capacity(on.len());
    for (lk, rk) in on {
        let li = l_keys.iter().position(|k| k == lk).unwrap_or_else(|| {
            l_keys.push(lk.clone());
            l_keys.len() - 1
        });
        let ri = r_keys.iter().position(|k| k == rk).unwrap_or_else(|| {
            r_keys.push(rk.clone());
            r_keys.len() - 1
        });
        join_key_pairs.push((li, ri));
    }
    let l_join_key_count = l_keys.len();
    let r_join_key_count = r_keys.len();
    if workers > 1 {
        // Distributed hash repartitioning hashes `fields[..join_key_count]` on each side;
        // duplicate join keys would make the two hash tuples asymmetric, and incompatible
        // cross-type join keys (e.g. Int64 = Float64) must not be hash-repartitioned directly.
        if l_join_key_count != on.len() || r_join_key_count != on.len() {
            return Ok(None);
        }
        for (lk, rk) in on {
            let (Ok(lt), Ok(rt)) = (lk.data_type(&ls), rk.data_type(&rs)) else {
                return Ok(None);
            };
            if !super::prop_model::hash_types_compatible(&lt, &rt) {
                return Ok(None);
            }
        }
    }

    enum GroupOrigin {
        Left(usize),
        Right(usize),
    }
    let mut group_origins = Vec::with_capacity(groups.len());
    for g in groups {
        match classify_split_side(g, join_type, &ls, &rs) {
            Some(true) => {
                let idx = l_keys.iter().position(|k| k == g).unwrap_or_else(|| {
                    l_keys.push(g.clone());
                    l_keys.len() - 1
                });
                group_origins.push(GroupOrigin::Left(idx));
            }
            Some(false) => {
                let idx = r_keys.iter().position(|k| k == g).unwrap_or_else(|| {
                    r_keys.push(g.clone());
                    r_keys.len() - 1
                });
                group_origins.push(GroupOrigin::Right(idx));
            }
            None => return Ok(None),
        }
    }

    // Both sides must be non-unique on their pre-aggregation keys for dual-side split to help.
    if super::properties::partition_keys_of(&left).unique_on_exprs(&l_keys, &ls)
        || super::properties::partition_keys_of(&right).unique_on_exprs(&r_keys, &rs)
    {
        return Ok(None);
    }

    let mut l_aggs: Vec<Expr> = vec![agg_expr(AggFunc::Count, vec![], DataType::Int64)];
    let mut r_aggs: Vec<Expr> = vec![agg_expr(AggFunc::Count, vec![], DataType::Int64)];
    let mut split_aggs = Vec::with_capacity(args.len());

    for agg in args {
        let Expr::Aggregate {
            func,
            args: inputs,
            data_type,
            distinct: false,
            filter: None,
            order_by,
            ..
        } = agg
        else {
            return Ok(None);
        };
        if !order_by.is_empty() {
            return Ok(None);
        }
        match func {
            AggFunc::Count if inputs.is_empty() => {
                split_aggs.push(SplitAgg::CountStar);
            }
            AggFunc::Count if inputs.len() == 1 => {
                let arg = &inputs[0];
                match classify_split_side(arg, join_type, &ls, &rs) {
                    Some(true) => {
                        let idx = l_aggs.len() - 1;
                        l_aggs.push(agg_expr(AggFunc::Count, vec![arg.clone()], DataType::Int64));
                        split_aggs.push(SplitAgg::LeftCount(idx));
                    }
                    Some(false) => {
                        let idx = r_aggs.len() - 1;
                        r_aggs.push(agg_expr(AggFunc::Count, vec![arg.clone()], DataType::Int64));
                        split_aggs.push(SplitAgg::RightCount(idx));
                    }
                    None => return Ok(None),
                }
            }
            AggFunc::Sum if inputs.len() == 1 => {
                if !matches!(
                    data_type,
                    DataType::Int64 | DataType::UInt64 | DataType::Float64
                ) {
                    return Ok(None);
                }
                // A key may disappear at the join or cancel against another key.
                // Keep both the per-key sum and its multiplicity product wide.
                let arg = &inputs[0];
                let Some(left) = classify_split_side(arg, join_type, &ls, &rs) else {
                    return Ok(None);
                };
                let (input, ty) = if data_type.is_integer() {
                    let ty = DataType::Decimal(38, 0);
                    (goose_ir::cast(arg.clone(), ty.clone()), ty)
                } else {
                    (arg.clone(), data_type.clone())
                };
                let side = if left { &mut l_aggs } else { &mut r_aggs };
                let idx = side.len() - 1;
                side.push(agg_expr(AggFunc::Sum, vec![input], ty.clone()));
                split_aggs.push(if left {
                    SplitAgg::LeftSum(idx, ty)
                } else {
                    SplitAgg::RightSum(idx, ty)
                });
            }
            AggFunc::Min | AggFunc::Max if inputs.len() == 1 => {
                let arg = &inputs[0];
                match classify_split_side(arg, join_type, &ls, &rs) {
                    Some(true) => {
                        let idx = l_aggs.len() - 1;
                        l_aggs.push(agg_expr(*func, vec![arg.clone()], data_type.clone()));
                        split_aggs.push(SplitAgg::LeftMinMax(*func, idx));
                    }
                    Some(false) => {
                        let idx = r_aggs.len() - 1;
                        r_aggs.push(agg_expr(*func, vec![arg.clone()], data_type.clone()));
                        split_aggs.push(SplitAgg::RightMinMax(*func, idx));
                    }
                    None => return Ok(None),
                }
            }
            _ => return Ok(None),
        }
    }

    // Estimate row reduction on both sides so we only construct the candidate when both
    // sides show non-trivial pre-aggregation compression.
    let Some((l_base, r_base)) = rows(&left, catalog).zip(rows(&right, catalog)) else {
        return Ok(None);
    };
    let l_rows = (l_base as f64 * selectivity(&left, catalog, stats)).max(1.0);
    let r_rows = (r_base as f64 * selectivity(&right, catalog, stats)).max(1.0);
    let l_groups = estimate_side_groups(&left, l_rows, &l_keys, catalog, stats);
    let r_groups = estimate_side_groups(&right, r_rows, &r_keys, catalog, stats);

    // Require meaningful compression on at least both sides (M:N pattern).
    if l_groups >= l_rows * 0.85 || r_groups >= r_rows * 0.85 {
        return Ok(None);
    }

    let l_row_width = ls.nominal_row_bytes().max(8);
    let r_row_width = rs.nominal_row_bytes().max(8);
    let (l_agg_plan, l_key_fields, l_cnt_field, l_agg_fields) =
        build_side_pre_agg(left, l_keys, l_aggs, l_join_key_count, workers, "l")?;
    let (r_agg_plan, r_key_fields, r_cnt_field, r_agg_fields) =
        build_side_pre_agg(right, r_keys, r_aggs, r_join_key_count, workers, "r")?;

    let l_agg_width = l_agg_plan.schema_ref().nominal_row_bytes().max(8);
    let r_agg_width = r_agg_plan.schema_ref().nominal_row_bytes().max(8);

    let join_on: Vec<(Expr, Expr)> = join_key_pairs
        .iter()
        .map(|&(li, ri)| (col_ref(&l_key_fields[li]), col_ref(&r_key_fields[ri])))
        .collect();
    let join_schema = Schema::new(join_type.output_columns(
        l_agg_plan.schema().fields,
        r_agg_plan.schema_ref().fields.iter().cloned(),
        |f| f.nullable = true,
    ));
    let join_plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(l_agg_plan),
        right: Box::new(r_agg_plan),
        schema: join_schema.clone(),
        join_type,
        on: join_on,
        filter: None,
        null_equals_null: Vec::new(),
        output_projection: None,
    };

    let join_col = |id: goose_ir::ColumnId| -> Expr {
        let idx = join_schema
            .index_of_id(id)
            .expect("column id must exist in dual-side split join schema");
        col_ref(join_schema.field(idx))
    };
    let l_cnt_col = join_col(l_cnt_field.column_id());
    let r_cnt_col = join_col(r_cnt_field.column_id());
    let eff_r_cnt = if join_type == JoinType::Left {
        coalesce_i64(r_cnt_col.clone(), 1)
    } else {
        r_cnt_col.clone()
    };
    let eff_l_cnt = if join_type == JoinType::Right {
        coalesce_i64(l_cnt_col.clone(), 1)
    } else {
        l_cnt_col.clone()
    };

    let final_group_exprs: Vec<Expr> = group_origins
        .iter()
        .map(|origin| match origin {
            GroupOrigin::Left(i) => join_col(l_key_fields[*i].column_id()),
            GroupOrigin::Right(i) => join_col(r_key_fields[*i].column_id()),
        })
        .collect();

    let mut final_aggs: Vec<Expr> = Vec::with_capacity(split_aggs.len());
    let mut agg_is_count: Vec<bool> = Vec::with_capacity(split_aggs.len());
    for spec in &split_aggs {
        match spec {
            SplitAgg::CountStar => {
                let prod = mul_expr(eff_l_cnt.clone(), eff_r_cnt.clone(), DataType::Int64);
                final_aggs.push(agg_expr(AggFunc::Sum, vec![prod], DataType::Int64));
                agg_is_count.push(true);
            }
            SplitAgg::LeftCount(i) => {
                let lc = join_col(l_agg_fields[*i].column_id());
                let lc = if join_type == JoinType::Right {
                    coalesce_i64(lc, 0)
                } else {
                    lc
                };
                let prod = mul_expr(lc, eff_r_cnt.clone(), DataType::Int64);
                final_aggs.push(agg_expr(AggFunc::Sum, vec![prod], DataType::Int64));
                agg_is_count.push(true);
            }
            SplitAgg::RightCount(i) => {
                let rc = join_col(r_agg_fields[*i].column_id());
                let rc = if join_type == JoinType::Left {
                    coalesce_i64(rc, 0)
                } else {
                    rc
                };
                let prod = mul_expr(rc, eff_l_cnt.clone(), DataType::Int64);
                final_aggs.push(agg_expr(AggFunc::Sum, vec![prod], DataType::Int64));
                agg_is_count.push(true);
            }
            SplitAgg::LeftSum(i, dt) => {
                let ls_col = join_col(l_agg_fields[*i].column_id());
                let scaled = mul_expr(ls_col, cast_if_needed(eff_r_cnt.clone(), dt), dt.clone());
                if scaled.data_type(&join_schema).ok().as_ref() != Some(dt) {
                    return Ok(None);
                }
                final_aggs.push(agg_expr(AggFunc::Sum, vec![scaled], dt.clone()));
                agg_is_count.push(false);
            }
            SplitAgg::RightSum(i, dt) => {
                let rs_col = join_col(r_agg_fields[*i].column_id());
                let scaled = mul_expr(rs_col, cast_if_needed(eff_l_cnt.clone(), dt), dt.clone());
                if scaled.data_type(&join_schema).ok().as_ref() != Some(dt) {
                    return Ok(None);
                }
                final_aggs.push(agg_expr(AggFunc::Sum, vec![scaled], dt.clone()));
                agg_is_count.push(false);
            }
            SplitAgg::LeftMinMax(func, i) => {
                let idx = join_schema
                    .index_of_id(l_agg_fields[*i].column_id())
                    .expect("left min/max agg in join schema");
                let f = join_schema.field(idx);
                final_aggs.push(agg_expr(*func, vec![col_ref(f)], f.data_type.clone()));
                agg_is_count.push(false);
            }
            SplitAgg::RightMinMax(func, i) => {
                let idx = join_schema
                    .index_of_id(r_agg_fields[*i].column_id())
                    .expect("right min/max agg in join schema");
                let f = join_schema.field(idx);
                final_aggs.push(agg_expr(*func, vec![col_ref(f)], f.data_type.clone()));
                agg_is_count.push(false);
            }
        }
    }

    // Build outer HashAgg schema (COUNTs become nullable SUMs until coalesced in Project).
    let mut raw_agg_fields = Vec::with_capacity(out_schema.len());
    for f in out_schema.fields.iter().take(groups.len()) {
        raw_agg_fields.push(f.clone());
    }
    for (idx, (orig_f, &is_cnt)) in out_schema.fields[groups.len()..]
        .iter()
        .zip(&agg_is_count)
        .enumerate()
    {
        let ty = final_aggs[idx].get_type();
        if is_cnt || ty != orig_f.data_type {
            raw_agg_fields
                .push(Field::new(format!("__split_sum_{idx}"), ty, true).with_id(next_column_id()));
        } else {
            raw_agg_fields.push(orig_f.clone());
        }
    }
    let raw_agg_schema = Schema::new(raw_agg_fields);

    let outer_agg = if workers <= 1 {
        PhysicalPlan::HashAgg {
            input: Box::new(join_plan),
            group_exprs: final_group_exprs,
            aggr_exprs: final_aggs,
            mode: HashAggMode::Single,
            default_groups: default_groups.to_vec(),
            default_key_positions: Vec::new(),
            schema: raw_agg_schema.clone(),
        }
    } else {
        let (partial_plan, _states) = super::aggregate::partial(
            join_plan,
            final_group_exprs.clone(),
            &final_aggs,
            Some(&raw_agg_schema),
        )?;
        let partial_schema = partial_plan.schema();
        let exch_part = if groups.is_empty() {
            Partitioning::Single
        } else {
            Partitioning::Hash(
                partial_schema.fields[..groups.len()]
                    .iter()
                    .map(col_ref)
                    .collect(),
                workers,
            )
        };
        let exchanged = PhysicalPlan::Exchange {
            input: Box::new(partial_plan),
            partitioning: exch_part,
        };
        let final_groups: Vec<Expr> = partial_schema.fields[..groups.len()]
            .iter()
            .map(col_ref)
            .collect();
        PhysicalPlan::HashAgg {
            input: Box::new(exchanged),
            group_exprs: final_groups,
            aggr_exprs: final_aggs,
            mode: HashAggMode::Final,
            default_groups: default_groups.to_vec(),
            default_key_positions: Vec::new(),
            schema: raw_agg_schema.clone(),
        }
    };

    let final_plan = if raw_agg_schema != *out_schema {
        let mut proj_exprs = Vec::with_capacity(out_schema.len());
        for f in raw_agg_schema.fields.iter().take(groups.len()) {
            proj_exprs.push(col_ref(f));
        }
        for ((raw_f, target), &is_cnt) in raw_agg_schema.fields[groups.len()..]
            .iter()
            .zip(&out_schema.fields[groups.len()..])
            .zip(&agg_is_count)
        {
            if is_cnt {
                proj_exprs.push(coalesce_i64(col_ref(raw_f), 0));
            } else if raw_f.data_type != target.data_type {
                proj_exprs.push(goose_ir::cast(col_ref(raw_f), target.data_type.clone()));
            } else {
                proj_exprs.push(col_ref(raw_f));
            }
        }
        PhysicalPlan::Project {
            input: Box::new(outer_agg),
            exprs: proj_exprs,
            schema: out_schema.clone(),
        }
    } else {
        outer_agg
    };

    // Price cumulative PhysicalCost of the dual-side split candidate.
    let l_in_bytes = (l_rows * l_row_width as f64).ceil() as u64;
    let r_in_bytes = (r_rows * r_row_width as f64).ceil() as u64;
    let l_state_bytes = (l_groups * l_agg_width as f64).ceil() as u64;
    let r_state_bytes = (r_groups * r_agg_width as f64).ceil() as u64;

    let l_net = if workers > 1 {
        profile.repartition_net(l_state_bytes, broadcast_threshold, workers)
    } else {
        0
    };
    let r_net = if workers > 1 {
        profile.repartition_net(r_state_bytes, broadcast_threshold, workers)
    } else {
        0
    };

    let l_agg_cost = profile.hash_agg_cost(l_net, l_in_bytes, l_state_bytes, memory_limit);
    let r_agg_cost = profile.hash_agg_cost(r_net, r_in_bytes, r_state_bytes, memory_limit);

    let (build_b, probe_b) = if l_state_bytes <= r_state_bytes {
        (l_state_bytes, r_state_bytes)
    } else {
        (r_state_bytes, l_state_bytes)
    };
    let join_cost = profile.hash_join_repartition_cost(0, build_b, probe_b, memory_limit);

    let split_join_rows = match join_type {
        JoinType::Left => l_groups.max(l_groups.min(r_groups)),
        JoinType::Right => r_groups.max(l_groups.min(r_groups)),
        _ => l_groups.min(r_groups).max(1.0),
    };
    let split_join_bytes = (split_join_rows * (l_agg_width + r_agg_width) as f64).ceil() as u64;
    let final_state_bytes = (split_join_rows.min(l_groups.max(r_groups))
        * out_schema.nominal_row_bytes().max(8) as f64)
        .ceil() as u64;
    let final_net = if workers > 1 {
        profile.repartition_net(final_state_bytes, broadcast_threshold, workers)
    } else {
        0
    };
    let final_agg_cost =
        profile.hash_agg_cost(final_net, split_join_bytes, final_state_bytes, memory_limit);

    let total_cost = left_cost
        .saturating_add(right_cost)
        .saturating_add(l_agg_cost)
        .saturating_add(r_agg_cost)
        .saturating_add(join_cost)
        .saturating_add(final_agg_cost);

    Ok(Some((
        final_plan,
        total_cost,
        format!(
            "dual-side split pre-agg ({l_rows:.0}->{l_groups:.0} x {r_rows:.0}->{r_groups:.0})"
        ),
    )))
}
