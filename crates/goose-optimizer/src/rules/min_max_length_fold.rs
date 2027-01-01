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

//! Metadata-only folding for ungrouped `COUNT(*)`, `COUNT(col)`, `MIN/MAX(col)` over exact
//! numeric/value column summaries, `MIN/MAX(LENGTH/OCTET_LENGTH(...))` over immutable exact
//! length statistics (A4), and partition-bound voting (A5 / B1-B4).
//!
//! Runs in `PostLayout` directly before [`crate::rules::SubColumnProjection`]:
//! - When exact table-level length stats (A4) or per-partition bound voting (A5 / B1-B4) prove the
//!   exact aggregate result without scanning, the entire `Aggregate` subtree is replaced by a
//!   one-row `LogicalPlan::Values { schema, rows: vec![values] }` preserving exact output names,
//!   types, and `ColumnId`s (`io_bytes == 0`, zero scan morsels).
//! - Whenever any uncertainty remains (missing/legacy stats, `!exact`, NaN-tainted floats, deletes,
//!   fallible filters, bound-alone partitions, grouped aggregates, or mixed non-foldable
//!   aggregates), the plan is left untouched so downstream `SubColumnProjection` or scan-level
//!   pushed aggregation handles it safely.

mod partition_eval;
mod vote;

use std::collections::HashMap;

use goose_ir::AggFunc;
use goose_ir::ColumnId;
use goose_ir::ColumnLengthStats;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::map_plan_children;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::split_conjunction_ref;
use goose_ir::transform_expr_up_infallible;
use stacksafe::stacksafe;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::algebra::infallibility::expr_is_infallible_folded;
use crate::rules::min_max_length_fold::vote::fold_with_partitions;

/// Folds ungrouped `COUNT`, numeric/value `MIN`/`MAX`, and `MIN`/`MAX` over `LENGTH` /
/// `OCTET_LENGTH` into a one-row `Values` node when exact persisted summaries or partition-bound
/// voting prove the result without scanning.
pub struct MinMaxLengthFold;

impl MinMaxLengthFold {
    pub const NAME: &'static str = "MinMaxLengthFold";
}

impl OptimizerRule for MinMaxLengthFold {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::MinMaxLengthFold)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        stats: Option<&dyn StatisticsProvider>,
        _memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        let Some(stats) = stats else {
            return Ok((plan, false, Some(root_id)));
        };
        let res = rewrite_plan(plan, stats)?;
        let out_id = (!res.transformed).then_some(root_id);
        Ok((res.data, res.transformed, out_id))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LenMetric {
    Byte,
    Char,
}

#[derive(Debug, Clone)]
pub(crate) enum FoldAgg {
    MinLen {
        col_name: String,
        metric: LenMetric,
    },
    MaxLen {
        col_name: String,
        metric: LenMetric,
    },
    MinVal {
        col_name: String,
        data_type: DataType,
    },
    MaxVal {
        col_name: String,
        data_type: DataType,
    },
    CountStar,
    CountCol {
        col_name: String,
    },
}

pub(crate) struct ExtractedScan<'a> {
    pub(crate) spec: &'a TableScanSpec,
    /// Mapping from immediate input `ColumnId` (after optional `Project` wrappers) to underlying
    /// expressions over `spec.schema`.
    pub(crate) subst: HashMap<ColumnId, Expr>,
    /// All conjunctive filter atoms rewritten into `spec.schema` coordinates.
    pub(crate) filters: Vec<Expr>,
    /// Columns whose `LENGTH`/`OCTET_LENGTH` calls appear in filter/project expressions and must
    /// be proven `<= i32::MAX` across every partition so folding cannot suppress an overflow
    /// error.
    pub(crate) length_infallibility_cols: Vec<String>,
}

#[stacksafe]
fn rewrite_plan(
    plan: LogicalPlan,
    stats: &dyn StatisticsProvider,
) -> Result<Transformed<LogicalPlan>, IrError> {
    let mut res = map_plan_children(plan, |child| rewrite_plan(child, stats))?;
    if let Some(folded) = try_fold_aggregate(&res.data, stats) {
        res.data = folded;
        res.transformed = true;
    }
    Ok(res)
}

fn try_fold_aggregate(plan: &LogicalPlan, stats: &dyn StatisticsProvider) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate {
        default_groups,
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        schema,
    } = plan
    else {
        return None;
    };
    if !default_groups.is_empty()
        || !group_exprs.is_empty()
        || !grouping_sets.is_empty()
        || aggr_exprs.is_empty()
        || schema.len() != aggr_exprs.len()
    {
        return None;
    }

    let extracted = extract_scan_input(input)?;
    let aggs = classify_aggr_exprs(aggr_exprs, &extracted)?;

    let values = if extracted.filters.is_empty() {
        fold_unfiltered(&extracted, &aggs, stats)
            .or_else(|| fold_with_partitions(&extracted, &aggs, stats))?
    } else {
        fold_with_partitions(&extracted, &aggs, stats)?
    };

    Some(LogicalPlan::Values {
        schema: schema.clone(),
        rows: vec![values],
    })
}

/// Returns `true` when `expr` is infallible over `spec.schema`, treating `LENGTH(col)` and
/// `OCTET_LENGTH(col)` over `Utf8`/`Binary` scan columns as conditionally infallible once `col` is
/// added to `length_cols` for `max_byte_len <= i32::MAX` verification.
fn expr_infallible_modulo_scan_lengths(
    expr: &Expr,
    spec: &TableScanSpec,
    length_cols: &mut Vec<String>,
) -> bool {
    if expr_is_infallible_folded(expr, &spec.schema, true) {
        return true;
    }
    let mut found_len = false;
    let neutralized = transform_expr_up_infallible(expr.clone(), &mut |e| {
        if let Some((col_name, _)) = extract_length_call(&e, spec) {
            found_len = true;
            if !length_cols.iter().any(|c| c == col_name) {
                length_cols.push(col_name.to_owned());
            }
            return Transformed::yes(Expr::Literal(ScalarValue::Int32(0)));
        }
        Transformed::no(e)
    })
    .data;
    found_len && expr_is_infallible_folded(&neutralized, &spec.schema, true)
}

/// Unwraps optional `Filter` and infallible `Project` wrappers above a `TableScan`, rewriting
/// all filter predicates into `spec.schema` column coordinates.
fn extract_scan_input(input: &LogicalPlan) -> Option<ExtractedScan<'_>> {
    enum Layer<'a> {
        Filter(&'a Expr),
        Project(&'a Schema, &'a [Expr]),
    }

    let mut layers = Vec::new();
    let mut cur = input;
    let spec = loop {
        match cur {
            LogicalPlan::TableScan(spec) => break spec,
            LogicalPlan::Filter { input, predicate } => {
                layers.push(Layer::Filter(predicate));
                cur = input;
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                if exprs.len() != schema.len() {
                    return None;
                }
                layers.push(Layer::Project(schema, exprs));
                cur = input;
            }
            _ => return None,
        }
    };

    if spec.limit.is_some()
        || !spec.key_sets.is_empty()
        || !spec.scan_fields.is_empty()
        || !spec.filter_scan_fields.is_empty()
    {
        return None;
    }

    let mut subst: HashMap<ColumnId, Expr> = HashMap::new();
    let mut filters: Vec<Expr> = Vec::new();
    let mut length_infallibility_cols: Vec<String> = Vec::new();
    for f in &spec.filters {
        for atom in split_conjunction_ref(f) {
            if !expr_infallible_modulo_scan_lengths(atom, spec, &mut length_infallibility_cols) {
                return None;
            }
            filters.push(atom.clone());
        }
    }

    for layer in layers.into_iter().rev() {
        match layer {
            Layer::Project(proj_schema, exprs) => {
                let mut next_subst = HashMap::with_capacity(proj_schema.len());
                for (field, expr) in proj_schema.fields.iter().zip(exprs) {
                    let composed = substitute_expr(expr.clone(), &subst);
                    if !expr_infallible_modulo_scan_lengths(
                        &composed,
                        spec,
                        &mut length_infallibility_cols,
                    ) {
                        return None;
                    }
                    next_subst.insert(field.column_id(), composed);
                }
                subst = next_subst;
            }
            Layer::Filter(predicate) => {
                let composed = substitute_expr(predicate.clone(), &subst);
                for atom in split_conjunction_ref(&composed) {
                    if !expr_infallible_modulo_scan_lengths(
                        atom,
                        spec,
                        &mut length_infallibility_cols,
                    ) {
                        return None;
                    }
                    filters.push(atom.clone());
                }
            }
        }
    }

    Some(ExtractedScan {
        spec,
        subst,
        filters,
        length_infallibility_cols,
    })
}

fn substitute_expr(expr: Expr, subst: &HashMap<ColumnId, Expr>) -> Expr {
    if subst.is_empty() {
        return expr;
    }
    transform_expr_up_infallible(expr, &mut |e| {
        if let Expr::Column { id, .. } = &e
            && let Some(replacement) = subst.get(id)
        {
            return Transformed::yes(replacement.clone());
        }
        Transformed::no(e)
    })
    .data
}

/// Returns `true` when persisted stripe/table min/max bounds for `dt` are exact (never
/// truncated or lossy; float NaN safety is enforced separately per partition via `nan_count`).
fn is_exact_foldable_value_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::TimestampMicros
            | DataType::Decimal(_, _)
    )
}

/// Resolves a scan-level `Expr::Column` back to its base column index, name, and `DataType`.
/// Uses `spec.schema` directly so both projected columns and unprojected `spec.filters` resolve.
pub(crate) fn resolve_scan_col_with_index<'a>(
    expr: &Expr,
    spec: &'a TableScanSpec,
) -> Option<(usize, &'a str, &'a DataType)> {
    let Expr::Column { id, .. } = expr else {
        return None;
    };
    let base_idx = spec.schema.index_of_id(*id)?;
    let field = spec.schema.fields.get(base_idx)?;
    Some((base_idx, field.name.as_str(), &field.data_type))
}

/// Resolves a scan-level `Expr::Column` back to its base table column name and `DataType`.
/// Uses `spec.schema` directly so both projected columns and unprojected `spec.filters` resolve.
pub(crate) fn resolve_scan_col<'a>(
    expr: &Expr,
    spec: &'a TableScanSpec,
) -> Option<(&'a str, &'a DataType)> {
    let (_, name, dt) = resolve_scan_col_with_index(expr, spec)?;
    Some((name, dt))
}

pub(crate) fn extract_length_call<'a>(
    expr: &Expr,
    spec: &'a TableScanSpec,
) -> Option<(&'a str, LenMetric)> {
    let Expr::ScalarFunction { func, args, .. } = expr else {
        return None;
    };
    if args.len() != 1 {
        return None;
    }
    let (col_name, dt) = resolve_scan_col(&args[0], spec)?;
    match (func, dt) {
        (ScalarFunc::Length, DataType::Utf8) => Some((col_name, LenMetric::Char)),
        (ScalarFunc::Length, DataType::Binary)
        | (ScalarFunc::OctetLength, DataType::Utf8 | DataType::Binary) => {
            Some((col_name, LenMetric::Byte))
        }
        _ => None,
    }
}

fn classify_aggr_exprs(aggr_exprs: &[Expr], extracted: &ExtractedScan<'_>) -> Option<Vec<FoldAgg>> {
    let mut out = Vec::with_capacity(aggr_exprs.len());
    for expr in aggr_exprs {
        let Expr::Aggregate {
            func,
            args,
            order_by,
            distinct,
            ignore_nulls,
            limit,
            filter,
            data_type,
        } = expr
        else {
            return None;
        };
        if *distinct || *ignore_nulls || !order_by.is_empty() || limit.is_some() || filter.is_some()
        {
            return None;
        }
        match func {
            AggFunc::Min | AggFunc::Max => {
                if args.len() != 1 {
                    return None;
                }
                let arg = substitute_expr(args[0].clone(), &extracted.subst);
                if *data_type == DataType::Int32
                    && let Some((col_name, metric)) = extract_length_call(&arg, extracted.spec)
                {
                    let col_name = col_name.to_owned();
                    out.push(if *func == AggFunc::Min {
                        FoldAgg::MinLen { col_name, metric }
                    } else {
                        FoldAgg::MaxLen { col_name, metric }
                    });
                } else if let Some((col_name, col_dt)) = resolve_scan_col(&arg, extracted.spec)
                    && col_dt == data_type
                    && is_exact_foldable_value_type(col_dt)
                {
                    let col_name = col_name.to_owned();
                    let data_type = data_type.clone();
                    out.push(if *func == AggFunc::Min {
                        FoldAgg::MinVal {
                            col_name,
                            data_type,
                        }
                    } else {
                        FoldAgg::MaxVal {
                            col_name,
                            data_type,
                        }
                    });
                } else {
                    return None;
                }
            }
            AggFunc::Count => {
                if *data_type != DataType::Int64 {
                    return None;
                }
                if args.is_empty() {
                    out.push(FoldAgg::CountStar);
                } else if args.len() == 1 {
                    let arg = substitute_expr(args[0].clone(), &extracted.subst);
                    match &arg {
                        Expr::Literal(v) if !v.is_null() => out.push(FoldAgg::CountStar),
                        Expr::Column { .. } => {
                            let (col_name, _) = resolve_scan_col(&arg, extracted.spec)?;
                            out.push(FoldAgg::CountCol {
                                col_name: col_name.to_owned(),
                            });
                        }
                        _ => return None,
                    }
                } else {
                    return None;
                }
            }
            _ => return None,
        }
    }
    Some(out)
}

/// A4 fast path: answers unfiltered length (+ count) aggregates directly from table-level exact
/// `ColumnLengthStats`. Queries requiring numeric/value bounds or standalone `COUNT` fall through
/// to [`fold_with_partitions`] so exact delete/pre-prune guards are enforced per partition.
fn fold_unfiltered(
    extracted: &ExtractedScan<'_>,
    aggs: &[FoldAgg],
    stats: &dyn StatisticsProvider,
) -> Option<Vec<ScalarValue>> {
    if !aggs
        .iter()
        .any(|a| matches!(a, FoldAgg::MinLen { .. } | FoldAgg::MaxLen { .. }))
        || aggs
            .iter()
            .any(|a| matches!(a, FoldAgg::MinVal { .. } | FoldAgg::MaxVal { .. }))
    {
        return None;
    }
    let table = &extracted.spec.table_name;
    let mut exact_total_rows: Option<u64> = None;
    let mut len_cache: HashMap<&str, ColumnLengthStats> = HashMap::new();
    for col in &extracted.length_infallibility_cols {
        let s = stats.column_length_stats(table, col)?;
        if !s.exact || (s.has_non_null && i32::try_from(s.max_byte_len).is_err()) {
            return None;
        }
        len_cache.insert(col.as_str(), s);
    }
    for agg in aggs {
        if let FoldAgg::MinLen { col_name, .. } | FoldAgg::MaxLen { col_name, .. } = agg {
            let s = match len_cache.get(col_name.as_str()).copied() {
                Some(s) => s,
                None => {
                    let s = stats.column_length_stats(table, col_name)?;
                    if !s.exact {
                        return None;
                    }
                    len_cache.insert(col_name.as_str(), s);
                    s
                }
            };
            if s.has_non_null && i32::try_from(s.max_byte_len).is_err() {
                return None;
            }
            exact_total_rows = Some(s.total_rows);
        }
    }

    let mut row = Vec::with_capacity(aggs.len());
    for agg in aggs {
        match agg {
            FoldAgg::MinLen { col_name, metric } => {
                let s = len_cache.get(col_name.as_str())?;
                row.push(fold_extremum_from_summary(*s, *metric, true)?);
            }
            FoldAgg::MaxLen { col_name, metric } => {
                let s = len_cache.get(col_name.as_str())?;
                row.push(fold_extremum_from_summary(*s, *metric, false)?);
            }
            FoldAgg::MinVal { .. } | FoldAgg::MaxVal { .. } => return None,
            FoldAgg::CountStar => {
                let total = exact_total_rows?;
                row.push(ScalarValue::Int64(i64::try_from(total).ok()?));
            }
            FoldAgg::CountCol { col_name } => {
                let s = match len_cache.get(col_name.as_str()).copied() {
                    Some(s) => s,
                    None => {
                        let s = stats.column_length_stats(table, col_name)?;
                        if !s.exact {
                            return None;
                        }
                        s
                    }
                };
                let non_null = s.total_rows.checked_sub(s.null_count)?;
                row.push(ScalarValue::Int64(i64::try_from(non_null).ok()?));
            }
        }
    }
    Some(row)
}

fn fold_extremum_from_summary(
    s: ColumnLengthStats,
    metric: LenMetric,
    is_min: bool,
) -> Option<ScalarValue> {
    if !s.exact {
        return None;
    }
    if !s.has_non_null || s.total_rows == 0 || s.null_count == s.total_rows {
        return Some(ScalarValue::Null(DataType::Int32));
    }
    let v = match (metric, is_min) {
        (LenMetric::Byte, true) => s.min_byte_len,
        (LenMetric::Byte, false) => s.max_byte_len,
        (LenMetric::Char, true) => s.min_char_len,
        (LenMetric::Char, false) => s.max_char_len,
    };
    Some(ScalarValue::Int32(i32::try_from(v).ok()?))
}
