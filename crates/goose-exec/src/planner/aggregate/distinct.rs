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

//! Pair-distinct and multi-distinct distributed aggregate lowering.

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::next_column_id;

use crate::error::ExecError;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::planner::aggregate::partial;
use crate::planner::hash_or_single_partitioning;
use crate::planner::properties::OutputLayout;
use crate::planner::properties::exchange;

/// Below this many keys or pairs, merging local distinct sets is cheaper
/// than a second aggregation pass.
pub(crate) const UNGROUPED_PAIR_COUNT_MIN_KEYS: f64 = 65_536.0;

pub(crate) struct PairDistinctSpec {
    /// Expression deduplicated per outer group (`arg`, or `CASE WHEN pred THEN arg ELSE NULL END`
    /// when every aggregate shares the same `FILTER` predicate).
    pub(crate) key: Expr,
    /// Unfiltered argument expression used for NDV estimation; filtering never increases NDV.
    pub(crate) ndv_key: Expr,
    /// Decomposable aggregate functions and output types evaluated after deduplication.
    aggs: Vec<(AggFunc, DataType)>,
    /// True when every aggregate is `COUNT(DISTINCT ...)`, which has a compact native local set.
    pub(crate) count_only: bool,
}

// Decomposable distinct aggregates ignore NULL. CASE also keeps rejected arguments unevaluated.
fn distinct_key(arg: &Expr, filter: Option<&Expr>, data_type: DataType) -> Expr {
    match filter {
        Some(pred) => Expr::Case {
            operand: None,
            when_then: vec![(pred.clone(), arg.clone())],
            else_expr: Some(Box::new(Expr::Literal(ScalarValue::Null(
                data_type.clone(),
            )))),
            data_type,
        },
        None => arg.clone(),
    }
}

// The inner grouping retains the NULL pair, so a group containing only NULL
// still reaches the outer aggregates with the correct result (0 for COUNT,
// NULL for SUM/AVG/STDDEV/etc.).
pub(crate) fn pair_distinct_spec(
    groups: &[Expr],
    aggregates: &[Expr],
    input_schema: &Schema,
    output_schema: &Schema,
) -> exn::Result<Option<PairDistinctSpec>, ExecError> {
    if aggregates.is_empty()
        || output_schema.len() != groups.len() + aggregates.len()
        || groups.iter().any(contains_sample_priority)
    {
        return Ok(None);
    }
    let mut shared_key: Option<Expr> = None;
    let mut ndv_key: Option<Expr> = None;
    let mut aggs = Vec::with_capacity(aggregates.len());
    let mut count_only = true;
    for (i, agg) in aggregates.iter().enumerate() {
        let Expr::Aggregate {
            func,
            args,
            distinct: true,
            filter,
            order_by,
            ..
        } = agg
        else {
            return Ok(None);
        };
        if !order_by.is_empty()
            || !is_decomposable_distinct_func(*func)
            || args.len() != 1
            || contains_sample_priority(&args[0])
            || filter.as_deref().is_some_and(contains_sample_priority)
        {
            return Ok(None);
        }
        if !args[0].any_expr(&mut |e| matches!(e, Expr::Column { .. })) {
            return Ok(None);
        }
        let dt = args[0].data_type(input_schema).map_err(ExecError::from)?;
        if dt == DataType::Null {
            return Ok(None);
        }
        let key_expr = distinct_key(&args[0], filter.as_deref(), dt);
        match &shared_key {
            Some(existing) if existing != &key_expr || !key_expr.is_deterministic_scalar() => {
                return Ok(None);
            }
            Some(_) => {}
            None => {
                shared_key = Some(key_expr);
                ndv_key = Some(args[0].clone());
            }
        }
        count_only &= *func == AggFunc::Count;
        let out_dt = output_schema.fields[groups.len() + i].data_type.clone();
        aggs.push((*func, out_dt));
    }
    let Some(key) = shared_key else {
        return Ok(None);
    };
    let Some(ndv_key) = ndv_key else {
        return Ok(None);
    };
    Ok(Some(PairDistinctSpec {
        key,
        ndv_key,
        aggs,
        count_only,
    }))
}

pub(crate) fn plan_pair_distinct(
    input: PhysicalPlan,
    groups: &[Expr],
    spec: &PairDistinctSpec,
    output: &Schema,
    workers: usize,
    positions: &[usize],
) -> exn::Result<PhysicalPlan, ExecError> {
    let keys: Vec<_> = groups
        .iter()
        .chain(std::iter::once(&spec.key))
        .cloned()
        .collect();
    let input_schema = input.schema();
    let fields = keys
        .iter()
        .enumerate()
        .map(|(i, e)| {
            e.to_field(&input_schema).map(|f| {
                f.with_name(format!("__pair_key_{i}"))
                    .with_id(next_column_id())
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(ExecError::from)?;
    let pair_schema = Schema::new(fields);
    let bound: Vec<_> = pair_schema.fields.iter().map(col_ref).collect();
    let aggregate = |input, keys| PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(input),
        group_exprs: keys,
        aggr_exprs: vec![],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: pair_schema.clone(),
    };
    let mut pairs = aggregate(input, keys);
    if workers > 1 {
        // Partition by the outer groups. Both the final pair deduplication
        // and the subsequent aggregation can then finish on the same worker.
        let dist = hash_or_single_partitioning(&bound[..groups.len()], positions, workers);
        let requirement = OutputLayout::partition(dist, workers, true);
        if let Some(part) = requirement.required_exchange(&pairs) {
            pairs = aggregate(exchange(pairs, part), bound.clone());
        }
    }
    let key_col = bound[groups.len()].clone();
    let aggr_exprs = spec
        .aggs
        .iter()
        .map(|(func, data_type)| Expr::Aggregate {
            func: *func,
            args: vec![key_col.clone()],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            order_by: vec![],
            data_type: data_type.clone(),
        })
        .collect();
    Ok(PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(pairs),
        group_exprs: bound[..groups.len()].to_vec(),
        aggr_exprs,
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: output.clone(),
    })
}

pub(crate) fn contains_sample_priority(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| {
        matches!(
            node,
            Expr::ScalarFunction {
                func: goose_ir::ScalarFunc::SamplePriority,
                ..
            }
        )
    })
}

fn is_decomposable_distinct_func(func: AggFunc) -> bool {
    matches!(
        func,
        AggFunc::Count
            | AggFunc::Sum
            | AggFunc::Avg
            | AggFunc::Min
            | AggFunc::Max
            | AggFunc::StddevSamp
            | AggFunc::StddevSampCentered
            | AggFunc::StddevPop
            | AggFunc::VarSamp
            | AggFunc::VarPop
            | AggFunc::BoolAnd
            | AggFunc::BoolOr
    )
}

pub(crate) fn is_lightweight_expand_plain_func(func: AggFunc) -> bool {
    matches!(
        func,
        AggFunc::Count
            | AggFunc::Sum
            | AggFunc::Avg
            | AggFunc::Min
            | AggFunc::Max
            | AggFunc::StddevSamp
            | AggFunc::StddevSampCentered
            | AggFunc::StddevPop
            | AggFunc::VarSamp
            | AggFunc::VarPop
            | AggFunc::BoolAnd
            | AggFunc::BoolOr
            | AggFunc::BitAndAgg
            | AggFunc::BitOrAgg
            | AggFunc::BitXorAgg
            | AggFunc::AnyValue
    )
}

enum DistinctAggItem {
    Distinct {
        d_idx: usize,
        func: AggFunc,
        data_type: DataType,
    },
    NonDistinct {
        plain_idx: usize,
        func: AggFunc,
        data_type: DataType,
    },
}

pub(crate) struct NonDistinctAggSpec {
    pub(crate) func: AggFunc,
    args: Vec<PlainAggArg>,
    ignore_nulls: bool,
    limit: Option<u64>,
    filter_idx: Option<usize>,
    data_type: DataType,
}

enum PlainAggArg {
    Column(usize),
    Literal(ScalarValue),
}

pub(crate) struct DistributedDistinctSpec {
    /// Unique distinct argument expressions (`0..m`).
    pub(crate) distinct_exprs: Vec<Expr>,
    /// Distinct value slot types (deduplicated by exact `DataType`).
    distinct_slot_types: Vec<DataType>,
    /// Slot index in `distinct_slot_types` for each distinct expression.
    distinct_slot_of: Vec<usize>,
    /// Unique argument expressions referenced by non-distinct aggregates.
    plain_arg_exprs: Vec<(Expr, DataType)>,
    /// Unique filter expressions referenced by non-distinct aggregates.
    plain_filter_exprs: Vec<Expr>,
    /// Non-distinct aggregates computed on branch `m`.
    pub(crate) non_distinct: Vec<NonDistinctAggSpec>,
    /// Per-output-aggregate dispatch matching `aggr_exprs` order.
    items: Vec<DistinctAggItem>,
}

/// Analyze whether a distributed aggregate containing at least one `DISTINCT`
/// aggregate (optionally mixed with multiple distinct expressions and/or
/// non-distinct decomposable aggregates) can be lowered to a three-stage
/// distributed plan (`Expand + Filter + HashAgg(Partial)` -> `HashAgg(Final)`
/// -> `HashAgg(Partial) -> HashAgg(Final)`) instead of gathering raw rows via
/// `ShuffleExchangeExec: Single`.
pub(crate) fn analyze_distributed_distinct(
    group_exprs: &[Expr],
    aggr_exprs: &[Expr],
    input_schema: &Schema,
    output_schema: &Schema,
) -> exn::Result<Option<DistributedDistinctSpec>, ExecError> {
    if aggr_exprs.is_empty()
        || output_schema.len() != group_exprs.len() + aggr_exprs.len()
        || group_exprs.iter().any(contains_sample_priority)
    {
        return Ok(None);
    }

    let mut distinct_exprs: Vec<Expr> = Vec::new();
    let mut distinct_slot_types: Vec<DataType> = Vec::new();
    let mut distinct_slot_of: Vec<usize> = Vec::new();
    let mut plain_arg_exprs: Vec<(Expr, DataType)> = Vec::new();
    let mut plain_filter_exprs: Vec<Expr> = Vec::new();
    let mut non_distinct: Vec<NonDistinctAggSpec> = Vec::new();
    let mut items: Vec<DistinctAggItem> = Vec::with_capacity(aggr_exprs.len());

    for (i, inner) in aggr_exprs.iter().enumerate() {
        let Expr::Aggregate {
            func,
            args,
            distinct,
            ignore_nulls,
            limit,
            filter,
            order_by,
            ..
        } = inner
        else {
            return Ok(None);
        };
        if !order_by.is_empty() || func.is_holistic() {
            return Ok(None);
        }
        let out_dt = output_schema.fields[group_exprs.len() + i]
            .data_type
            .clone();
        if *distinct {
            if args.len() != 1
                || !is_decomposable_distinct_func(*func)
                || contains_sample_priority(&args[0])
                || filter.as_deref().is_some_and(contains_sample_priority)
            {
                return Ok(None);
            }
            let dt = args[0].data_type(input_schema).map_err(ExecError::from)?;
            if dt == DataType::Null {
                return Ok(None);
            }
            let d_expr = distinct_key(&args[0], filter.as_deref(), dt.clone());
            let d_idx = if d_expr.is_deterministic_scalar()
                && let Some(pos) = distinct_exprs.iter().position(|e| *e == d_expr)
            {
                pos
            } else {
                let slot = if let Some(s) = distinct_slot_types.iter().position(|t| t == &dt) {
                    s
                } else {
                    distinct_slot_types.push(dt);
                    distinct_slot_types.len() - 1
                };
                distinct_exprs.push(d_expr);
                distinct_slot_of.push(slot);
                distinct_exprs.len() - 1
            };
            items.push(DistinctAggItem::Distinct {
                d_idx,
                func: *func,
                data_type: out_dt,
            });
        } else {
            if args.iter().any(contains_sample_priority)
                || filter.as_deref().is_some_and(contains_sample_priority)
                || (filter.is_some()
                    && !args
                        .iter()
                        .all(|a| goose_function::expr_is_infallible(a, Some(input_schema))))
            {
                return Ok(None);
            }
            let mut plain_args = Vec::with_capacity(args.len());
            for a in args {
                if let Expr::Literal(lit) = a {
                    plain_args.push(PlainAggArg::Literal(lit.clone()));
                } else {
                    let idx = if a.is_deterministic_scalar()
                        && let Some(pos) = plain_arg_exprs.iter().position(|(e, _)| e == a)
                    {
                        pos
                    } else {
                        let dt = a.data_type(input_schema).map_err(ExecError::from)?;
                        plain_arg_exprs.push((a.clone(), dt));
                        plain_arg_exprs.len() - 1
                    };
                    plain_args.push(PlainAggArg::Column(idx));
                }
            }
            let filter_idx = if let Some(f) = filter.as_deref() {
                if let Some(pos) = plain_filter_exprs.iter().position(|e| e == f) {
                    Some(pos)
                } else {
                    plain_filter_exprs.push(f.clone());
                    Some(plain_filter_exprs.len() - 1)
                }
            } else {
                None
            };
            let plain_idx = non_distinct.len();
            non_distinct.push(NonDistinctAggSpec {
                func: *func,
                args: plain_args,
                ignore_nulls: *ignore_nulls,
                limit: *limit,
                filter_idx,
                data_type: out_dt.clone(),
            });
            items.push(DistinctAggItem::NonDistinct {
                plain_idx,
                func: *func,
                data_type: out_dt,
            });
        }
    }

    if distinct_exprs.is_empty() {
        return Ok(None);
    }

    Ok(Some(DistributedDistinctSpec {
        distinct_exprs,
        distinct_slot_types,
        distinct_slot_of,
        plain_arg_exprs,
        plain_filter_exprs,
        non_distinct,
        items,
    }))
}

pub(crate) fn plan_distributed_distinct(
    input: PhysicalPlan,
    group_exprs: &[Expr],
    spec: DistributedDistinctSpec,
    output: &Schema,
    num_workers: usize,
    positions: &[usize],
) -> exn::Result<PhysicalPlan, ExecError> {
    let inp_schema = input.schema();
    let num_groups = group_exprs.len();
    let m = spec.distinct_exprs.len();
    let has_plain = !spec.non_distinct.is_empty();
    let plain_gid = m as i64;
    let num_slots = spec.distinct_slot_types.len();

    // 1. Build `Expand` schema: [group_0..g, __dist_gid, __dist_val_0..s, (__dist_is_plain,
    //    __dist_plain_arg_*, __dist_plain_flt_*)?]
    let mut expand_fields = Vec::with_capacity(
        num_groups
            + 1
            + num_slots
            + usize::from(has_plain)
            + spec.plain_arg_exprs.len()
            + spec.plain_filter_exprs.len(),
    );
    for (j, e) in group_exprs.iter().enumerate() {
        let f = e
            .to_field(&inp_schema)
            .map_err(ExecError::from)?
            .with_name(format!("__dist_grp_{j}"))
            .with_id(next_column_id());
        expand_fields.push(f);
    }
    let gid_field = Field::new("__dist_gid", DataType::Int64, false).with_id(next_column_id());
    expand_fields.push(gid_field.clone());

    let mut val_fields = Vec::with_capacity(num_slots);
    for (s, dt) in spec.distinct_slot_types.iter().enumerate() {
        let f = Field::new(format!("__dist_val_{s}"), dt.clone(), true).with_id(next_column_id());
        val_fields.push(f.clone());
        expand_fields.push(f);
    }

    let is_plain_field = has_plain
        .then(|| Field::new("__dist_is_plain", DataType::Boolean, false).with_id(next_column_id()));
    if let Some(f) = &is_plain_field {
        expand_fields.push(f.clone());
    }
    let mut plain_arg_fields = Vec::with_capacity(spec.plain_arg_exprs.len());
    for (k, (_, dt)) in spec.plain_arg_exprs.iter().enumerate() {
        let f =
            Field::new(format!("__dist_plain_arg_{k}"), dt.clone(), true).with_id(next_column_id());
        plain_arg_fields.push(f.clone());
        expand_fields.push(f);
    }
    let mut plain_filter_fields = Vec::with_capacity(spec.plain_filter_exprs.len());
    for k in 0..spec.plain_filter_exprs.len() {
        let f = Field::new(format!("__dist_plain_flt_{k}"), DataType::Boolean, true)
            .with_id(next_column_id());
        plain_filter_fields.push(f.clone());
        expand_fields.push(f);
    }

    let expand_schema = Schema::new(expand_fields.clone());
    let num_branches = m + usize::from(has_plain);
    let mut projections = Vec::with_capacity(num_branches);
    for d_idx in 0..m {
        let mut row = Vec::with_capacity(expand_fields.len());
        row.extend(group_exprs.iter().cloned());
        row.push(Expr::Literal(ScalarValue::Int64(d_idx as i64)));
        let slot = spec.distinct_slot_of[d_idx];
        for (s, dt) in spec.distinct_slot_types.iter().enumerate() {
            if s == slot {
                row.push(spec.distinct_exprs[d_idx].clone());
            } else {
                row.push(Expr::Literal(ScalarValue::Null(dt.clone())));
            }
        }
        if has_plain {
            row.push(Expr::Literal(ScalarValue::Boolean(false)));
            for (_, dt) in &spec.plain_arg_exprs {
                row.push(Expr::Literal(ScalarValue::Null(dt.clone())));
            }
            for _ in &spec.plain_filter_exprs {
                row.push(Expr::Literal(ScalarValue::Boolean(false)));
            }
        }
        projections.push(row);
    }
    if has_plain {
        let mut row = Vec::with_capacity(expand_fields.len());
        row.extend(group_exprs.iter().cloned());
        row.push(Expr::Literal(ScalarValue::Int64(plain_gid)));
        for dt in &spec.distinct_slot_types {
            row.push(Expr::Literal(ScalarValue::Null(dt.clone())));
        }
        row.push(Expr::Literal(ScalarValue::Boolean(true)));
        for (expr, _) in &spec.plain_arg_exprs {
            row.push(expr.clone());
        }
        for flt in &spec.plain_filter_exprs {
            row.push(flt.clone());
        }
        projections.push(row);
    }

    let expanded = PhysicalPlan::Expand {
        input: Box::new(input),
        projections,
        schema: expand_schema,
    };

    // 2. Drop NULL distinct rows on distinct branches while preserving all-NULL groups via branch
    //    `m` (when non-distinct aggs exist) or branch `0` (when grouped distinct-only). Global
    //    distinct-only relies on Stage 3's empty-input grand total.
    let any_val_not_null = val_fields
        .iter()
        .map(|f| Expr::IsNotNull(Box::new(col_ref(f))))
        .reduce(|a, b| goose_ir::binary(a, goose_ir::BinaryOp::Or, b))
        .expect("at least one distinct slot");
    let keep_pred = if let Some(is_plain) = &is_plain_field {
        goose_ir::binary(col_ref(is_plain), goose_ir::BinaryOp::Or, any_val_not_null)
    } else if num_groups == 0 {
        any_val_not_null
    } else {
        goose_ir::binary(
            goose_ir::binary(
                col_ref(&gid_field),
                goose_ir::BinaryOp::Eq,
                Expr::Literal(ScalarValue::Int64(0)),
            ),
            goose_ir::BinaryOp::Or,
            any_val_not_null,
        )
    };
    let filtered = PhysicalPlan::Filter {
        input: Box::new(expanded),
        predicate: keep_pred,
    };

    // 3. Stage 1 (local HashAgg Partial) -> Exchange(Hash all stage-1 keys) -> Stage 2 (HashAgg
    //    Final): deduplicates `(group_keys..., gid, distinct_vals...)` across all workers and
    //    merges branch `m`'s partial non-distinct states into exact finalized values.
    let stage1_key_count = num_groups + 1 + num_slots;
    let stage1_keys: Vec<Expr> = expand_fields[..stage1_key_count]
        .iter()
        .map(col_ref)
        .collect();
    let stage1_aggs: Vec<Expr> = spec
        .non_distinct
        .iter()
        .map(|plain| {
            let args = plain
                .args
                .iter()
                .map(|arg| match arg {
                    PlainAggArg::Column(idx) => col_ref(&plain_arg_fields[*idx]),
                    PlainAggArg::Literal(lit) => Expr::Literal(lit.clone()),
                })
                .collect();
            let filter_col = plain
                .filter_idx
                .map(|idx| col_ref(&plain_filter_fields[idx]))
                .unwrap_or_else(|| col_ref(is_plain_field.as_ref().expect("has_plain")));
            Expr::Aggregate {
                func: plain.func,
                args,
                distinct: false,
                ignore_nulls: plain.ignore_nulls,
                limit: plain.limit,
                filter: Some(Box::new(filter_col)),
                order_by: vec![],
                data_type: plain.data_type.clone(),
            }
        })
        .collect();

    let mut stage2_plain_fields = Vec::with_capacity(spec.non_distinct.len());
    for (plain_idx, plain) in spec.non_distinct.iter().enumerate() {
        let f = Field::new(
            format!("__dist_plain_final_{plain_idx}"),
            plain.data_type.clone(),
            true,
        )
        .with_id(next_column_id());
        stage2_plain_fields.push(f);
    }

    let (stage2_fields, stage2) = if num_workers > 1 {
        let (stage1_partial, _) = partial(filtered, stage1_keys, &stage1_aggs, None)?;
        let stage1_out_schema = stage1_partial.schema();
        let stage2_keys: Vec<Expr> = stage1_out_schema.fields[..stage1_key_count]
            .iter()
            .map(col_ref)
            .collect();
        let stage2_input = OutputLayout::partition(
            Partitioning::Hash(stage2_keys.clone(), num_workers),
            num_workers,
            true,
        )
        .enforce(stage1_partial);

        let mut fields: Vec<Field> = stage1_out_schema.fields[..stage1_key_count].to_vec();
        fields.extend(stage2_plain_fields.iter().cloned());
        let plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(stage2_input),
            group_exprs: stage2_keys,
            aggr_exprs: stage1_aggs,
            mode: HashAggMode::Final,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(fields.clone()),
        };
        (fields, plan)
    } else {
        let mut fields: Vec<Field> = expand_fields[..stage1_key_count].to_vec();
        fields.extend(stage2_plain_fields.iter().cloned());
        let plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(filtered),
            group_exprs: stage1_keys,
            aggr_exprs: stage1_aggs,
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(fields.clone()),
        };
        (fields, plan)
    };

    // 4. Stage 3: aggregate deduplicated distinct rows and pass through branch `m`'s exact
    //    finalized non-distinct results via `ANY_VALUE(...) FILTER (WHERE gid = m)`.
    let stage3_group_cols: Vec<Expr> = stage2_fields[..num_groups].iter().map(col_ref).collect();
    let stage2_gid_col = col_ref(&stage2_fields[num_groups]);
    let stage2_val_cols: Vec<Expr> = stage2_fields[num_groups + 1..stage1_key_count]
        .iter()
        .map(col_ref)
        .collect();

    let mut stage3_aggs = Vec::with_capacity(spec.items.len());
    let mut stage3_final_fields: Vec<Field> = output.fields[..num_groups].to_vec();
    let mut coalesce_count_slots: Vec<Option<Field>> = Vec::with_capacity(spec.items.len());

    for (i, item) in spec.items.iter().enumerate() {
        let out_field = &output.fields[num_groups + i];
        match item {
            DistinctAggItem::Distinct {
                d_idx,
                func,
                data_type,
            } => {
                let slot = spec.distinct_slot_of[*d_idx];
                let filter = (num_branches > 1).then(|| {
                    Box::new(goose_ir::binary(
                        stage2_gid_col.clone(),
                        goose_ir::BinaryOp::Eq,
                        Expr::Literal(ScalarValue::Int64(*d_idx as i64)),
                    ))
                });
                stage3_aggs.push(Expr::Aggregate {
                    func: *func,
                    args: vec![stage2_val_cols[slot].clone()],
                    distinct: false,
                    ignore_nulls: false,
                    limit: None,
                    filter,
                    order_by: vec![],
                    data_type: data_type.clone(),
                });
                stage3_final_fields.push(out_field.clone());
                coalesce_count_slots.push(None);
            }
            DistinctAggItem::NonDistinct {
                plain_idx,
                func,
                data_type,
            } => {
                let filter = Some(Box::new(goose_ir::binary(
                    stage2_gid_col.clone(),
                    goose_ir::BinaryOp::Eq,
                    Expr::Literal(ScalarValue::Int64(plain_gid)),
                )));
                stage3_aggs.push(Expr::Aggregate {
                    func: AggFunc::AnyValue,
                    args: vec![col_ref(&stage2_plain_fields[*plain_idx])],
                    distinct: false,
                    ignore_nulls: false,
                    limit: None,
                    filter,
                    order_by: vec![],
                    data_type: data_type.clone(),
                });
                if num_groups == 0 && matches!(*func, AggFunc::Count | AggFunc::ApproxCountDistinct)
                {
                    // Global `COUNT` / `APPROX_COUNT_DISTINCT` must return 0 (not NULL from
                    // `ANY_VALUE`) on empty input.
                    let tmp =
                        Field::new(format!("__dist_cnt_{i}"), out_field.data_type.clone(), true)
                            .with_id(next_column_id());
                    stage3_final_fields.push(tmp.clone());
                    coalesce_count_slots.push(Some(tmp));
                } else {
                    stage3_final_fields.push(out_field.clone());
                    coalesce_count_slots.push(None);
                }
            }
        }
    }

    let stage3_final = if num_workers > 1 {
        let (stage3_partial, _) = partial(stage2, stage3_group_cols, &stage3_aggs, None)?;
        let stage3_final_keys: Vec<Expr> = stage3_partial.schema().fields[..num_groups]
            .iter()
            .map(col_ref)
            .collect();
        let stage3_part = hash_or_single_partitioning(&stage3_final_keys, positions, num_workers);
        let stage3_input =
            OutputLayout::partition(stage3_part, num_workers, true).enforce(stage3_partial);
        PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(stage3_input),
            group_exprs: stage3_final_keys,
            aggr_exprs: stage3_aggs,
            mode: HashAggMode::Final,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(stage3_final_fields),
        }
    } else {
        PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(stage2),
            group_exprs: stage3_group_cols,
            aggr_exprs: stage3_aggs,
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(stage3_final_fields),
        }
    };

    if coalesce_count_slots.iter().any(Option::is_some) {
        let mut proj_exprs = Vec::with_capacity(output.len());
        for f in &output.fields[..num_groups] {
            proj_exprs.push(col_ref(f));
        }
        for (i, slot) in coalesce_count_slots.iter().enumerate() {
            if let Some(tmp_field) = slot {
                proj_exprs.push(Expr::ScalarFunction {
                    func: goose_ir::ScalarFunc::Coalesce,
                    args: vec![col_ref(tmp_field), Expr::Literal(ScalarValue::Int64(0))],
                    data_type: DataType::Int64,
                });
            } else {
                proj_exprs.push(col_ref(&output.fields[num_groups + i]));
            }
        }
        Ok(PhysicalPlan::Project {
            input: Box::new(stage3_final),
            exprs: proj_exprs,
            schema: output.clone(),
        })
    } else {
        Ok(stage3_final)
    }
}
