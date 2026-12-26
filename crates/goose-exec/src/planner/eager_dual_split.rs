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

//! Costed M:N dual-side split pre-aggregation over equi-joins.

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::next_column_id;
use goose_vector::TableSource;

use super::eager::EagerCostCtx;
use super::eager::agg_expr;
use super::eager::total_argument;
use crate::error::ExecError;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalCost;
use crate::planner::PhysicalPlan;
use crate::planner::aggregate;
use crate::planner::cardinality::bare;
use crate::planner::cardinality::fact_rows as rows;
use crate::planner::cardinality::key_ndv;
use crate::planner::cardinality::selectivity;
use crate::planner::prop_model;
use crate::planner::properties;

/// Join inputs and specification evaluated by [`try_dual_side_split`].
pub(in crate::planner) struct DualSplitJoin<'a> {
    pub(in crate::planner) left: PhysicalPlan,
    pub(in crate::planner) right: PhysicalPlan,
    pub(in crate::planner) left_cost: PhysicalCost,
    pub(in crate::planner) right_cost: PhysicalCost,
    pub(in crate::planner) join_type: JoinType,
    pub(in crate::planner) on: &'a [(Expr, Expr)],
}

/// Aggregate target specification evaluated by [`try_dual_side_split`].
#[derive(Clone, Copy)]
pub(in crate::planner) struct DualSplitAgg<'a> {
    pub(in crate::planner) groups: &'a [Expr],
    pub(in crate::planner) args: &'a [Expr],
    pub(in crate::planner) out_schema: &'a Schema,
    pub(in crate::planner) default_groups: &'a [Vec<ScalarValue>],
    pub(in crate::planner) workers: usize,
    pub(in crate::planner) broadcast_threshold: u64,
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

pub(super) fn side_key_ndv(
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
            aggregate::partial(side, keys.clone(), &aggs, Some(&agg_schema))?;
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
pub(in crate::planner) fn try_dual_side_split(
    join: DualSplitJoin<'_>,
    agg: DualSplitAgg<'_>,
    ctx: EagerCostCtx<'_>,
) -> exn::Result<Option<(PhysicalPlan, PhysicalCost, String)>, ExecError> {
    let DualSplitJoin {
        left,
        right,
        left_cost,
        right_cost,
        join_type,
        on,
    } = join;
    let DualSplitAgg {
        groups,
        args,
        out_schema,
        default_groups,
        workers,
        broadcast_threshold,
    } = agg;
    let EagerCostCtx {
        catalog,
        stats,
        profile,
        memory_limit,
    } = ctx;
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
            if !prop_model::hash_types_compatible(&lt, &rt) {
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
    if properties::partition_keys_of(&left).unique_on_exprs(&l_keys, &ls)
        || properties::partition_keys_of(&right).unique_on_exprs(&r_keys, &rs)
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
        let (partial_plan, _states) = aggregate::partial(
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
