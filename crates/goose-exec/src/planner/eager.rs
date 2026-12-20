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
        let Some(i) = bare(g).and_then(|n| schema.index_of(n)) else {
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
            if let Expr::Column { name, .. } = &e {
                if let Some(i) = schema.index_of(name) {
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

/// Hashing touches the partial keys once per input row. The second pass pays
/// for the join and the final key only on rows surviving that reduction.
/// Under `Expand`/rollup (`expand_state_width = Some(sw)`), declining pushdown
/// lets one post-join `HashAgg(Partial)` double as Level 0, so pushdown must
/// beat that single pass after paying for both passes and state transfer.
fn cheaper_partial(
    rows: f64,
    groups: f64,
    partial_width: usize,
    final_width: usize,
    join_width: usize,
    expand_state_width: Option<usize>,
) -> bool {
    let (base_state, post_extra) = match expand_state_width {
        Some(sw) => (sw, final_width + sw * 2),
        None => (0, 0),
    };
    let single = (join_width + final_width + base_state) as f64;
    let with = rows * (partial_width + base_state) as f64
        + groups.min(rows) * (join_width + final_width + post_extra) as f64;
    with < rows * single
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
    let under_expand = placement == AggregatePlacement::UnderExpand;
    // Most aggregations have no dimension join to push through.
    if !matches!(
        input,
        PhysicalPlan::HashJoin {
            join_type: JoinType::Inner,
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
        join_type: JoinType::Inner,
        filter,
        output_projection,
        ..
    } = p
    else {
        return Ok(None);
    };
    if null_equals_null.iter().any(|&flag| flag) {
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
    let swapped = r > l;
    let (fact, dim) = if swapped {
        (right, left)
    } else {
        (left, right)
    };
    if !unfiltered_dimension(dim) {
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
        if let Some((pred, value, null_else)) = (!under_expand)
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
    if !dimension_key {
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

    let fact_rows = (l.max(r) as f64 * selectivity(fact, catalog, stats)).max(1.0);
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
    let base_rows = l.max(r) as f64;
    let estimate = if exact && fact_rows < base_rows && estimate < base_rows {
        -estimate * ((-fact_rows / base_rows).ln_1p() * (base_rows / estimate)).exp_m1()
    } else {
        estimate
    };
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
        && cheaper_partial(
            fact_rows,
            estimate,
            partial_width,
            final_width,
            join_width,
            expand_state_width,
        );
    // A wide outer join may have no cheap grouping of its own, while a join
    // further down can aggregate on a narrow foreign key. Carry those states
    // through the outer join and let the original final aggregation merge them.
    if !cheaper && (!exact || under_expand) {
        return Ok(None);
    }
    let reserved = reserved.merge(&p.schema());
    let (base, states) = match join(fact, &keys, &partials, catalog, stats, &reserved, placement)? {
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
    let schema = left.schema().merge(&right.schema_ref());
    let mut join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left,
        right,
        schema: schema.clone(),
        join_type: JoinType::Inner,
        on: on.clone(),
        filter: None,
        null_equals_null: Vec::new(),
        output_projection: None,
    };
    // The local partial is materialized once in either order. Reuse its keys
    // before building the dimension, then probe normally so final grouping
    // can still verify the dimension's uniqueness from the built hash table.
    if placement == AggregatePlacement::Local && !swapped {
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
