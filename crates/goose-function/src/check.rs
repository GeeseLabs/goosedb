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

//! Two-phase expression type-checker: `UntypedExpr -> type_check -> Expr`.
//!
//! Responsibilities:
//! 1. Resolve column types from `schema` and stamp every typed [`Expr`] node so [`Expr::get_type`]
//!    is O(1) and infallible.
//! 2. Validate function/operator arity & types against [`FuncRegistry`].
//! 3. Materialize explicit [`Expr::Cast`] nodes across all constructs (`BinaryExpr` including
//!    `Decimal`, `Between`, `InList`, `Case`, `Coalesce`, `NullIf`, `ScalarFunction`, `Aggregate`,
//!    `WindowFunction`).
//! 4. Preserve lossless literal narrowing (e.g. `Int32 col = 1_i64` -> `1_i32`, `Date32 col =
//!    '1998-01-01'` -> `Date32(...)`) so Parquet pushdown & zone-map pruning stay intact.

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;
use goose_ir::WindowExpr;
use stacksafe::stacksafe;

use crate::common_type::TypeInput;
use crate::common_type::common_type;
use crate::error::FunctionError;
use crate::registry::FuncRegistry;

#[derive(Clone, Copy)]
struct InputSite {
    span: Option<goose_ir::SourceSpan>,
    literal: bool,
}

impl InputSite {
    fn of(expr: &UntypedExpr) -> Self {
        match expr {
            UntypedExpr::Located { span, expr } => Self {
                span: Some(*span),
                literal: matches!(expr.as_ref(), UntypedExpr::Literal(_)),
            },
            _ => Self {
                span: None,
                literal: matches!(expr, UntypedExpr::Literal(_)),
            },
        }
    }

    fn input(self, expr: &Expr) -> TypeInput<'_> {
        TypeInput::expression(expr, self.span, self.literal)
    }
}

fn check_cast_node(
    inner_expr: UntypedExpr,
    data_type: &mut DataType,
    schema: &Schema,
    try_cast: bool,
) -> exn::Result<Expr, FunctionError> {
    let dt = std::mem::replace(data_type, DataType::Null);
    if let DataType::Decimal(p, s) = dt {
        goose_ir::decimal::decimal_type(p.into(), s.into()).map_err(FunctionError::from_ir)?;
    }
    let inner = type_check(inner_expr, schema)?;
    let src = inner.get_type();
    if src == dt {
        return Ok(inner);
    }
    if !goose_ir::is_cast_supported(&src, &dt) {
        exn::bail!(FunctionError::type_mismatch(format!(
            "Unsupported cast from {src} to {dt}"
        )));
    }
    let inner = Box::new(inner);
    Ok(if try_cast {
        Expr::TryCast {
            expr: inner,
            data_type: dt,
        }
    } else {
        Expr::Cast {
            expr: inner,
            data_type: dt,
        }
    })
}

/// Checks that TRY cannot enclose operations evaluated outside the scalar kernel.
pub fn validate_try_operand(expr: &UntypedExpr) -> exn::Result<(), FunctionError> {
    if expr.any_expr(&mut |node| {
        matches!(
            node,
            UntypedExpr::Aggregate { .. }
                | UntypedExpr::ScalarFunction {
                    func: ScalarFunc::Unnest,
                    ..
                }
                | UntypedExpr::ScalarSubquery(_)
                | UntypedExpr::InSubquery { .. }
                | UntypedExpr::Exists { .. }
        )
    }) {
        exn::bail!(FunctionError::invalid_sql(
            "TRY requires a scalar expression"
        ));
    }
    Ok(())
}

/// Type-checks a phase-1 [`goose_ir::UntypedWindowExpr`] against `schema`, returning a fully-typed
/// [`WindowExpr`] with explicit casts and resolved `data_type`.
pub fn type_check_window(
    mut w: goose_ir::UntypedWindowExpr,
    schema: &Schema,
) -> exn::Result<WindowExpr, FunctionError> {
    let reg = FuncRegistry::get();
    let mut args = Vec::with_capacity(w.args.len());
    for a in std::mem::take(&mut w.args) {
        args.push(type_check(a, schema)?);
    }
    if w.func == goose_ir::WindowFunc::Avg {
        widen_integer_average(&mut args);
    }
    let mut partition_by = Vec::with_capacity(w.partition_by.len());
    for p in std::mem::take(&mut w.partition_by) {
        partition_by.push(type_check(p, schema)?);
    }
    let mut order_by = Vec::with_capacity(w.order_by.len());
    for s in std::mem::take(&mut w.order_by) {
        order_by.push(SortExpr::new(
            type_check(s.expr, schema)?,
            s.asc,
            s.nulls_first,
        ));
    }
    if let Some(frame) = w.frame {
        frame
            .validate_order(&order_by, schema)
            .map_err(FunctionError::from_ir)?;
    }
    if w.ignore_nulls && !w.func.supports_null_treatment() {
        exn::bail!(FunctionError::invalid_sql(format!(
            "IGNORE NULLS is not supported for {:?}",
            w.func
        )));
    }
    if w.func == goose_ir::WindowFunc::Ntile
        && let Some(buckets) = args.get_mut(0)
    {
        let ty = buckets.get_type();
        if !ty.is_integer() && ty != DataType::Null {
            exn::bail!(FunctionError::type_mismatch(format!(
                "NTILE requires an integer bucket count, got {ty}"
            )));
        }
        *buckets = coerce_to(buckets.clone(), &DataType::Int64);
        if matches!(reg.eval_constant_expr(buckets), Some(ScalarValue::Int64(n)) if n <= 0) {
            exn::bail!(FunctionError::invalid_sql(
                "NTILE bucket count must be positive"
            ));
        }
    }
    if w.func == goose_ir::WindowFunc::NthValue
        && let Some(nth) = args.get_mut(1)
    {
        let ty = nth.get_type();
        if !ty.is_integer() && ty != DataType::Null {
            exn::bail!(FunctionError::type_mismatch(format!(
                "NTH_VALUE index must be an integer, got {ty}"
            )));
        }
        *nth = coerce_to(nth.clone(), &DataType::Int64);
        if matches!(reg.eval_constant_expr(nth), Some(ScalarValue::Int64(n)) if n <= 0) {
            exn::bail!(FunctionError::invalid_sql(
                "NTH_VALUE index must be positive"
            ));
        }
    }
    if w.func.is_offset() {
        if let Some(offset) = args.get_mut(1) {
            *offset = coerce_to(offset.clone(), &DataType::Int64);
            if matches!(reg.eval_constant_expr(offset), Some(ScalarValue::Int64(n)) if n < 0) {
                exn::bail!(FunctionError::invalid_sql(
                    "Window offset must be non-negative"
                ));
            }
        }
        if args.len() == 3 {
            let dt = common_super_type(
                [args[0].get_type(), args[2].get_type()],
                "window value and default",
            )?;
            args[0] = coerce_to(args[0].clone(), &dt);
            args[2] = coerce_to(args[2].clone(), &dt);
        }
    }
    let filter = w
        .filter
        .take()
        .map(|expr| {
            if w.func.aggregate().is_none() {
                exn::bail!(FunctionError::invalid_sql(
                    "FILTER is only supported on aggregate window functions"
                ));
            }
            check_aggregate_filter(*expr, schema)
        })
        .transpose()?;
    let arg_types: Vec<DataType> = args.iter().map(Expr::get_type).collect();
    let desc = reg.window(w.func).ok_or_else(|| {
        FunctionError::invalid_sql(format!("Unsupported window function {:?}", w.func))
    })?;
    let data_type = desc.resolve_return_type(&arg_types)?;
    Ok(WindowExpr {
        func: w.func,
        args,
        partition_by,
        order_by,
        frame: w.frame,
        filter,
        ignore_nulls: w.ignore_nulls,
        data_type,
    })
}

/// Type-checks a phase-1 [`UntypedExpr`] against `schema`, returning a fully-typed [`Expr`]
/// with explicit [`Expr::Cast`] nodes and O(1) infallible [`Expr::get_type`].
#[stacksafe]
pub fn type_check(mut expr: UntypedExpr, schema: &Schema) -> exn::Result<Expr, FunctionError> {
    let reg = FuncRegistry::get();
    match &mut expr {
        UntypedExpr::Located { expr, span } => type_check(expr.take(), schema).map_err(|err| {
            if err.span.is_some() {
                return err;
            }
            let mut diagnostic = (*err).clone();
            diagnostic.span = Some(*span);
            err.raise(diagnostic)
        }),
        UntypedExpr::OuterColumn {
            id,
            qualifier,
            name,
            data_type,
            nullable,
            depth,
        } => Ok(Expr::OuterColumn {
            id: *id,
            qualifier: qualifier.take(),
            name: std::mem::take(name),
            data_type: std::mem::replace(data_type, DataType::Null),
            nullable: *nullable,
            depth: *depth,
        }),
        UntypedExpr::ScalarSubquery(plan) => {
            if plan.schema().len() != 1 {
                exn::bail!(FunctionError::invalid_sql(
                    "Scalar subquery requires one column"
                ));
            }
            Ok(Expr::ScalarSubquery(Box::new(plan.take())))
        }
        UntypedExpr::Exists { subquery, negated } => Ok(Expr::Exists {
            subquery: Box::new(subquery.take()),
            negated: *negated,
        }),
        UntypedExpr::InSubquery {
            comparison,
            expr,
            subquery,
            negated,
        } => {
            let site = InputSite::of(expr);
            let typed_expr = type_check(expr.take(), schema)?;
            let right = subquery.schema();
            if right.len() != 1 {
                exn::bail!(FunctionError::invalid_sql(
                    "Subquery requires exactly one output column"
                ));
            }
            let Expr::BinaryExpr {
                left: probe,
                right: value,
                ..
            } = &mut check_binary(
                typed_expr,
                *comparison,
                goose_ir::col_ref(right.field(0)),
                [
                    site,
                    InputSite {
                        span: None,
                        literal: false,
                    },
                ],
            )?
            else {
                unreachable!("comparison produces a binary expression")
            };
            let field = right.field(0);
            let mut plan = subquery.take();
            if value.get_type() != field.data_type {
                let name = field.name.clone();
                let output = goose_ir::Field::new(&name, value.get_type(), field.nullable)
                    .with_id(goose_ir::next_column_id());
                plan = goose_ir::LogicalPlan::Project {
                    input: Box::new(plan),
                    exprs: vec![value.take()],
                    schema: Schema::new(vec![output]),
                };
            }
            Ok(Expr::InSubquery {
                comparison: *comparison,
                expr: Box::new(probe.take()),
                subquery: Box::new(plan),
                negated: *negated,
            })
        }
        UntypedExpr::Column {
            id,
            qualifier,
            name,
        } => {
            let idx = schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .ok_or_else(|| {
                    let full = match qualifier {
                        Some(q) => format!("{q}.{name}"),
                        None => name.clone(),
                    };
                    FunctionError::column_not_found(format!(
                        "Column '{full}' not found in schema: [{}]",
                        schema
                            .fields
                            .iter()
                            .map(|f| f.name.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ))
                })?;
            let field = schema.field(idx);
            let resolved_id = if id.is_bound() {
                *id
            } else {
                field.column_id()
            };
            Ok(Expr::Column {
                id: resolved_id,
                qualifier: qualifier.take(),
                name: std::mem::take(name),
                data_type: field.data_type.clone(),
            })
        }
        UntypedExpr::Literal(v) => Ok(Expr::Literal(std::mem::replace(
            v,
            ScalarValue::Null(DataType::Null),
        ))),
        UntypedExpr::BinaryExpr { left, op, right } => {
            let sites = [InputSite::of(left), InputSite::of(right)];
            let l = type_check(left.take(), schema)?;
            let r = type_check(right.take(), schema)?;
            check_binary(l, *op, r, sites)
        }
        UntypedExpr::UnaryExpr { op, expr } => {
            let inner = type_check(expr.take(), schema)?;
            let dt = match *op {
                UnaryOp::Not => {
                    let t = inner.get_type();
                    if t != DataType::Boolean && t != DataType::Null {
                        exn::bail!(FunctionError::type_mismatch(format!(
                            "NOT expects Boolean, got {t}"
                        )));
                    }
                    DataType::Boolean
                }
                UnaryOp::BitNot => {
                    let t = inner.get_type();
                    if t != DataType::Null && !t.is_integer() {
                        exn::bail!(FunctionError::type_mismatch(
                            "Bitwise NOT requires an integer"
                        ));
                    }
                    t
                }
                UnaryOp::Neg => {
                    let t = inner.get_type();
                    if t != DataType::Null && (!t.is_numeric() || t.is_unsigned_integer()) {
                        exn::bail!(FunctionError::type_mismatch(format!(
                            "Negation not supported on {t}"
                        )));
                    }
                    t
                }
            };
            Ok(Expr::UnaryExpr {
                op: *op,
                expr: Box::new(inner),
                data_type: dt,
            })
        }
        UntypedExpr::Cast { expr, data_type } => {
            check_cast_node(expr.take(), data_type, schema, false)
        }
        UntypedExpr::TryCast { expr, data_type } => {
            check_cast_node(expr.take(), data_type, schema, true)
        }
        UntypedExpr::JsonCast { expr, try_cast } => {
            let inner = type_check(expr.take(), schema)?;
            if inner.get_type() == DataType::Utf8 {
                Ok(goose_ir::scalar_fn(
                    if *try_cast {
                        ScalarFunc::TryParseJson
                    } else {
                        ScalarFunc::ParseJson
                    },
                    vec![inner],
                ))
            } else if inner.get_type() == DataType::Variant {
                Ok(inner)
            } else if *try_cast {
                Ok(Expr::TryCast {
                    expr: Box::new(inner),
                    data_type: DataType::Variant,
                })
            } else {
                Ok(Expr::Cast {
                    expr: Box::new(inner),
                    data_type: DataType::Variant,
                })
            }
        }
        UntypedExpr::Try(expr) => {
            validate_try_operand(expr)?;
            Ok(Expr::Try(Box::new(type_check(expr.take(), schema)?)))
        }
        UntypedExpr::Aggregate {
            order_by,
            func,
            args,
            distinct,
            ignore_nulls,
            limit,
            filter,
        } => {
            let mut typed = Vec::with_capacity(args.len());
            for a in std::mem::take(args) {
                typed.push(type_check(a, schema)?);
            }
            if *ignore_nulls && !func.supports_ignore_nulls() {
                exn::bail!(FunctionError::invalid_sql(format!(
                    "IGNORE NULLS is not supported for {func}"
                )));
            }
            if limit.is_some() && !func.supports_limit() {
                exn::bail!(FunctionError::invalid_sql(format!(
                    "LIMIT is not supported for {func}"
                )));
            }
            if *limit == Some(0) {
                exn::bail!(FunctionError::invalid_sql(
                    "ARRAY_AGG LIMIT must be positive"
                ));
            }
            if *distinct && func.is_extended() && *func != goose_ir::AggFunc::StddevSampCentered {
                exn::bail!(FunctionError::invalid_sql(format!(
                    "DISTINCT is not supported for {func}"
                )));
            }
            if *func == goose_ir::AggFunc::Avg {
                widen_u64_average(&mut typed);
            }
            if *func == goose_ir::AggFunc::StringAgg {
                typed = typed
                    .into_iter()
                    .map(|arg| coerce_to(arg, &DataType::Utf8))
                    .collect();
            }
            if *func == goose_ir::AggFunc::JsonObjectAgg && typed.len() == 2 {
                typed[0] = coerce_to(typed[0].clone(), &DataType::Utf8);
            }
            if matches!(
                func,
                goose_ir::AggFunc::PercentileCont
                    | goose_ir::AggFunc::PercentileDisc
                    | goose_ir::AggFunc::ApproxPercentile
                    | goose_ir::AggFunc::ApproxQuantile
            ) && typed.len() == 2
            {
                let ty = typed[1].get_type();
                if !ty.is_numeric() && ty != DataType::Null {
                    exn::bail!(FunctionError::invalid_sql(
                        "The quantile must be a numeric constant"
                    ));
                }
                let quantile = coerce_to(typed[1].clone(), &DataType::Float64);
                typed[1] = Expr::Literal(match reg.eval_constant_expr(&quantile) {
                    Some(ScalarValue::Null(_)) => ScalarValue::Null(DataType::Float64),
                    Some(ScalarValue::Float64(q)) if q.is_finite() && (0.0..=1.0).contains(&q) => {
                        ScalarValue::Float64(q)
                    }
                    Some(ScalarValue::Float64(_)) => exn::bail!(FunctionError::invalid_sql(
                        "The quantile must be between zero and one"
                    )),
                    _ => exn::bail!(FunctionError::invalid_sql(
                        "The quantile must be a numeric constant"
                    )),
                });
            }
            if *func == goose_ir::AggFunc::ApproxQuantiles && typed.len() == 2 {
                let ty = typed[1].get_type();
                if !matches!(ty, DataType::Variant | DataType::Null) {
                    exn::bail!(FunctionError::invalid_sql(
                        "APPROX_QUANTILES requires a constant array of quantiles between zero and one"
                    ));
                }
                typed[1] = Expr::Literal(match reg.eval_constant_expr(&typed[1]) {
                    Some(ScalarValue::Null(_)) => ScalarValue::Null(DataType::Variant),
                    Some(ScalarValue::Variant(v)) => {
                        let goose_ir::VariantRef::Array(items) = v.as_ref() else {
                            exn::bail!(FunctionError::invalid_sql(
                                "APPROX_QUANTILES requires a constant array of quantiles between zero and one"
                            ));
                        };
                        let mut builder = goose_ir::VariantBuilder::new();
                        builder.begin_array();
                        for elem in items.iter() {
                            let q = match elem {
                                goose_ir::VariantRef::Int(n) => n as f64,
                                goose_ir::VariantRef::UInt(n) => n as f64,
                                goose_ir::VariantRef::Float(f) => f,
                                goose_ir::VariantRef::Decimal(v, s) => {
                                    (v as f64) / 10f64.powi(i32::from(s))
                                }
                                _ => exn::bail!(FunctionError::invalid_sql(
                                    "APPROX_QUANTILES elements must be finite numbers between zero and one"
                                )),
                            };
                            if !q.is_finite() || !(0.0..=1.0).contains(&q) {
                                exn::bail!(FunctionError::invalid_sql(
                                    "APPROX_QUANTILES elements must be finite numbers between zero and one"
                                ));
                            }
                            builder.add_f64(q);
                        }
                        builder.end_array().map_err(FunctionError::from_ir)?;
                        ScalarValue::Variant(builder.finish().map_err(FunctionError::from_ir)?)
                    }
                    _ => exn::bail!(FunctionError::invalid_sql(
                        "APPROX_QUANTILES requires a constant array of quantiles between zero and one"
                    )),
                });
            }
            if *func == goose_ir::AggFunc::ApproxCountDistinct && typed.len() == 2 {
                if !typed[1].get_type().is_numeric() {
                    exn::bail!(FunctionError::invalid_sql(
                        "Approximate distinct error must be a numeric constant"
                    ));
                }
                let error = coerce_to(typed[1].clone(), &DataType::Float64);
                let Some(ScalarValue::Float64(error)) = reg.eval_constant_expr(&error) else {
                    exn::bail!(FunctionError::invalid_sql(
                        "Approximate distinct error must be a numeric constant"
                    ));
                };
                if crate::aggr::approx_distinct_precision(error).is_none() {
                    exn::bail!(FunctionError::invalid_sql(
                        "Approximate distinct error must be between 0.0040625 and 0.26"
                    ));
                }
                typed[1] = Expr::Literal(ScalarValue::Float64(error));
            }
            let filter = filter
                .take()
                .map(|expr| check_aggregate_filter(*expr, schema))
                .transpose()?;
            let arg_types: Vec<DataType> = typed.iter().map(Expr::get_type).collect();
            let desc = reg.aggregate(*func).ok_or_else(|| {
                FunctionError::invalid_sql(format!("Unsupported aggregate function {func}"))
            })?;
            let data_type = desc.resolve_return_type(&arg_types)?;
            if !order_by.is_empty() && (*distinct || !func.accepts_order_by()) {
                exn::bail!(FunctionError::invalid_sql(
                    "ORDER BY requires a non-distinct collection aggregate"
                ));
            }
            let order_by = std::mem::take(order_by)
                .into_iter()
                .map(|s| {
                    let expr = type_check(s.expr, schema)?;
                    if expr.contains_aggregate() {
                        exn::bail!(FunctionError::invalid_sql(
                            "Aggregate ORDER BY cannot contain aggregates or windows"
                        ));
                    }
                    Ok(SortExpr::new(expr, s.asc, s.nulls_first))
                })
                .collect::<exn::Result<Vec<_>, FunctionError>>()?;
            if !func.valid_ordered_set(&typed, &order_by) {
                exn::bail!(FunctionError::invalid_sql(format!(
                    "{func} requires a single WITHIN GROUP order key"
                )));
            }
            let func = if *func == goose_ir::AggFunc::StddevSamp
                && arg_types
                    .first()
                    .is_some_and(|ty| ty.is_integer() || matches!(ty, DataType::Decimal(_, _)))
            {
                goose_ir::AggFunc::StddevSampCentered
            } else {
                *func
            };
            Ok(Expr::Aggregate {
                func,
                args: typed,
                order_by,
                distinct: *distinct,
                ignore_nulls: *ignore_nulls,
                limit: *limit,
                filter,
                data_type,
            })
        }
        UntypedExpr::ScalarFunction { func, args } => {
            let sites = if reg
                .scalar(*func)
                .is_some_and(|entry| entry.needs_argument_spans())
            {
                args.iter().map(InputSite::of).collect()
            } else {
                Vec::new()
            };
            let mut typed = Vec::with_capacity(args.len());
            for a in std::mem::take(args) {
                typed.push(type_check(a, schema)?);
            }
            check_scalar_function(*func, typed, &sites)
        }
        UntypedExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            let comparison_sites = operand.as_deref().map(|op| {
                std::iter::once(InputSite::of(op))
                    .chain(when_then.iter().map(|(w, _)| InputSite::of(w)))
                    .collect::<Vec<_>>()
            });
            let sites = when_then
                .iter()
                .map(|(_, t)| InputSite::of(t))
                .chain(else_expr.as_deref().map(InputSite::of))
                .collect::<Vec<_>>();
            let op = match operand.take() {
                Some(mut o) => Some(type_check(o.take(), schema)?),
                None => None,
            };
            let mut wt = Vec::with_capacity(when_then.len());
            for (w, t) in std::mem::take(when_then) {
                wt.push((type_check(w, schema)?, type_check(t, schema)?));
            }
            let el = match else_expr.take() {
                Some(mut e) => Some(type_check(e.take(), schema)?),
                None => None,
            };
            check_case(op, wt, el, comparison_sites.as_deref(), &sites)
        }
        UntypedExpr::IsNull(inner) => Ok(Expr::IsNull(Box::new(type_check(inner.take(), schema)?))),
        UntypedExpr::IsNotNull(inner) => {
            Ok(Expr::IsNotNull(Box::new(type_check(inner.take(), schema)?)))
        }
        UntypedExpr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let v = type_check(expr.take(), schema)?;
            let lo = type_check(low.take(), schema)?;
            let hi = type_check(high.take(), schema)?;
            check_between(v, *negated, lo, hi)
        }
        UntypedExpr::InList {
            expr,
            list,
            negated,
        } => {
            let sites = std::iter::once(InputSite::of(expr))
                .chain(list.iter().map(InputSite::of))
                .collect::<Vec<_>>();
            let lhs = type_check(expr.take(), schema)?;
            let mut items = Vec::with_capacity(list.len());
            for item in std::mem::take(list) {
                items.push(type_check(item, schema)?);
            }
            check_in_list(lhs, items, *negated, &sites)
        }
    }
}

/// Convenience helper for DataFrame/builder callers that already hold an [`Expr`] tree:
/// converts to [`UntypedExpr`] and runs full [`type_check`].
pub fn type_check_expr(expr: Expr, schema: &Schema) -> exn::Result<Expr, FunctionError> {
    type_check(UntypedExpr::from(expr), schema)
}

/// Attempts lossless literal narrowing so `col = lit` predicates avoid wrapping the column
/// in a `Cast` and stay eligible for Parquet pushdown and zone-map pruning.
fn try_coerce_literal(expr: &Expr, target: &DataType) -> Option<Expr> {
    let Expr::Literal(sv) = expr else {
        return None;
    };
    crate::common_type::coerce_literal(sv, target).map(Expr::Literal)
}

/// Inserts an explicit [`Expr::Cast`] (or narrows a literal losslessly) when `expr`'s type
/// differs from `target`.
pub fn coerce_to(expr: Expr, target: &DataType) -> Expr {
    let from = expr.get_type();
    if &from == target || *target == DataType::Null {
        return expr;
    }
    if from == DataType::Null {
        return match expr {
            Expr::Literal(ScalarValue::Null(_)) => Expr::Literal(ScalarValue::Null(target.clone())),
            other => Expr::Cast {
                expr: Box::new(other),
                data_type: target.clone(),
            },
        };
    }
    if let Some(coerced_lit) = try_coerce_literal(&expr, target) {
        return coerced_lit;
    }
    Expr::Cast {
        expr: Box::new(expr),
        data_type: target.clone(),
    }
}

// The decimal accumulator sums exactly before the final division. Precision 20
// holds every signed and unsigned integer accepted by AVG.
fn widen_integer_average(args: &mut [Expr]) {
    if let [arg] = args
        && arg.get_type().is_integer()
    {
        *arg = coerce_to(arg.clone(), &DataType::Decimal(20, 0));
    }
}

// Signed integers (Int8..Int64) and UInt8..UInt32 sum into i128 without overflow
// for up to u64::MAX rows, so only UInt64 needs Decimal(20, 0) widening in HashAgg.
fn widen_u64_average(args: &mut [Expr]) {
    if let [arg] = args
        && arg.get_type() == DataType::UInt64
    {
        *arg = coerce_to(arg.clone(), &DataType::Decimal(20, 0));
    }
}

fn check_aggregate_filter(
    expr: UntypedExpr,
    schema: &Schema,
) -> exn::Result<Box<Expr>, FunctionError> {
    let expr = type_check(expr, schema)?;
    if !matches!(expr.get_type(), DataType::Boolean | DataType::Null) || expr.contains_aggregate() {
        exn::bail!(FunctionError::invalid_sql(
            "FILTER expects a Boolean predicate without aggregate, window, or GROUPING functions"
        ));
    }
    Ok(Box::new(coerce_to(expr, &DataType::Boolean)))
}

fn common_super_type(
    types: impl IntoIterator<Item = DataType>,
    context: &str,
) -> exn::Result<DataType, FunctionError> {
    common_super_type_at(types.into_iter().map(|ty| (ty, None)), context)
}

fn common_super_type_at(
    types: impl IntoIterator<Item = (DataType, Option<goose_ir::SourceSpan>)>,
    context: &str,
) -> exn::Result<DataType, FunctionError> {
    let mut out = DataType::Null;
    let mut previous: Option<(goose_ir::SourceSpan, DataType)> = None;
    for (t, span) in types {
        if t == DataType::Null {
            continue;
        }
        out = if out == DataType::Null {
            t.clone()
        } else {
            DataType::super_type(&out, &t).ok_or_else(|| {
                let mut error = FunctionError::type_mismatch(format!(
                    "Incompatible types in {context}: {out} and {t}"
                ));
                error.span = span;
                if let Some((site, ty)) = &previous {
                    error.related_span = Some(*site);
                    error.conflicting_types = Some(Box::new([t.clone(), ty.clone()]));
                }
                error.diagnostic = Some(goose_ir::TypeDiagnostic::NoCommonType);
                error
            })?
        };
        previous = span.map(|site| (site, t));
    }
    Ok(out)
}

fn widen_float32_for_exact_cmp(expr: Expr) -> Expr {
    if expr.get_type() == DataType::Float32 {
        coerce_to(expr, &DataType::Float64)
    } else {
        expr
    }
}

fn check_binary(
    l: Expr,
    op: BinaryOp,
    r: Expr,
    sites: [InputSite; 2],
) -> exn::Result<Expr, FunctionError> {
    let lt = l.get_type();
    let rt = r.get_type();

    if op.is_logical() {
        if lt != DataType::Boolean && lt != DataType::Null {
            exn::bail!(FunctionError::type_mismatch(format!(
                "{op} expects Boolean, got {lt}"
            )));
        }
        if rt != DataType::Boolean && rt != DataType::Null {
            exn::bail!(FunctionError::type_mismatch(format!(
                "{op} expects Boolean, got {rt}"
            )));
        }
        return Ok(Expr::BinaryExpr {
            left: Box::new(coerce_to(l, &DataType::Boolean)),
            op,
            right: Box::new(coerce_to(r, &DataType::Boolean)),
            data_type: DataType::Boolean,
        });
    }

    if op.is_arithmetic() || op.is_bitwise() {
        // Date arithmetic rewrites (shared by SQL & DataFrame):
        // - DATE +/- (INT | NULL) -> DATEADD('day', +/-n, date)
        // - (INT | NULL) + DATE   -> DATEADD('day', n, date)
        // - (DATE | NULL) - DATE  -> CAST(l AS BIGINT) - CAST(r AS BIGINT)
        if matches!(op, BinaryOp::Add | BinaryOp::Sub) {
            if lt == DataType::Date32 && (rt.is_integer() || rt == DataType::Null) {
                let count_i64 = coerce_to(r, &DataType::Int64);
                let n = if op == BinaryOp::Sub {
                    Expr::UnaryExpr {
                        op: UnaryOp::Neg,
                        expr: Box::new(count_i64),
                        data_type: DataType::Int64,
                    }
                } else {
                    count_i64
                };
                return Ok(Expr::ScalarFunction {
                    func: ScalarFunc::DateAdd,
                    args: vec![Expr::Literal(ScalarValue::Utf8("day".into())), n, l],
                    data_type: DataType::Date32,
                });
            }
            if op == BinaryOp::Add
                && (lt.is_integer() || lt == DataType::Null)
                && rt == DataType::Date32
            {
                let count_i64 = coerce_to(l, &DataType::Int64);
                return Ok(Expr::ScalarFunction {
                    func: ScalarFunc::DateAdd,
                    args: vec![Expr::Literal(ScalarValue::Utf8("day".into())), count_i64, r],
                    data_type: DataType::Date32,
                });
            }
            if matches!(lt, DataType::Date32 | DataType::Null)
                && rt == DataType::Date32
                && op == BinaryOp::Sub
            {
                return Ok(Expr::BinaryExpr {
                    left: Box::new(coerce_to(l, &DataType::Int64)),
                    op: BinaryOp::Sub,
                    right: Box::new(coerce_to(r, &DataType::Int64)),
                    data_type: DataType::Int64,
                });
            }
        }
        if lt.is_numeric() && rt.is_numeric() && lt.is_float() != rt.is_float() {
            if matches!(
                op,
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div
            ) {
                // Approximate arithmetic uses DOUBLE even when the float operand is REAL.
                return Ok(Expr::BinaryExpr {
                    left: Box::new(coerce_to(l, &DataType::Float64)),
                    op,
                    right: Box::new(coerce_to(r, &DataType::Float64)),
                    data_type: DataType::Float64,
                });
            }
            let exact = usize::from(lt.is_float());
            let types = [lt, rt];
            let mut error = FunctionError::type_mismatch(format!(
                "Cannot implicitly convert {} to {} for {op}. Use an explicit CAST.",
                types[exact],
                types[1 - exact]
            ));
            error.diagnostic = Some(goose_ir::TypeDiagnostic::LossyCastRequired);
            error.span = sites[exact].span;
            error.related_span = sites[1 - exact].span;
            error.conflicting_types =
                Some(Box::new([types[exact].clone(), types[1 - exact].clone()]));
            exn::bail!(error);
        }
        let binary_type_error = || {
            let bad = usize::from(lt.is_numeric() || lt == DataType::Null);
            let mut error = FunctionError::type_mismatch(format!(
                "Cannot apply binary op {op:?} to {lt:?} and {rt:?}"
            ));
            error.span = sites[bad].span.or(sites[1 - bad].span);
            error.related_span = sites[1 - bad].span;
            error.conflicting_types = Some(Box::new([lt.clone(), rt.clone()]));
            error
        };
        if lt == DataType::Null || rt == DataType::Null {
            let non_null = if lt == DataType::Null { &rt } else { &lt };
            let valid = *non_null == DataType::Null || non_null.is_numeric();
            if !valid {
                exn::bail!(binary_type_error());
            }
        }
        let result_type =
            goose_ir::decimal::arithmetic_type(&lt, op, &rt).ok_or_else(binary_type_error)?;
        // Keep the integer input types for division. The kernel distinguishes
        // integer zero from IEEE floating-point zero even when the output is DOUBLE.
        if lt == DataType::Null
            || rt == DataType::Null
            || (goose_ir::decimal::parts(&lt).is_some()
                && goose_ir::decimal::parts(&rt).is_some()
                && matches!(op, BinaryOp::Div | BinaryOp::IntDiv))
        {
            return Ok(Expr::BinaryExpr {
                left: Box::new(l),
                op,
                right: Box::new(r),
                data_type: result_type,
            });
        }
        // Decimal fixed-point arithmetic:
        // - A float mix produces Float64 -> explicitly cast both sides to Float64.
        // - Decimal op Int -> explicitly cast Int side to Decimal(10|19, 0) (preserving exact
        //   scale/precision derivation).
        if matches!(result_type, DataType::Decimal(..))
            || matches!(lt, DataType::Decimal(..))
            || matches!(rt, DataType::Decimal(..))
        {
            if result_type == DataType::Float64 {
                return Ok(Expr::BinaryExpr {
                    left: Box::new(coerce_to(l, &DataType::Float64)),
                    op,
                    right: Box::new(coerce_to(r, &DataType::Float64)),
                    data_type: DataType::Float64,
                });
            }
            let l_dec = if matches!(lt, DataType::Decimal(..)) {
                l
            } else if let Some((p, s)) = goose_ir::decimal::parts(&lt) {
                coerce_to(l, &DataType::Decimal(p, s))
            } else {
                l
            };
            let r_dec = if matches!(rt, DataType::Decimal(..)) {
                r
            } else if let Some((p, s)) = goose_ir::decimal::parts(&rt) {
                coerce_to(r, &DataType::Decimal(p, s))
            } else {
                r
            };
            return Ok(Expr::BinaryExpr {
                left: Box::new(l_dec),
                op,
                right: Box::new(r_dec),
                data_type: result_type,
            });
        }

        // Non-decimal arithmetic: cast operands to common result_type.
        let (lc, rc) = if lt == rt {
            (l, r)
        } else {
            (coerce_to(l, &result_type), coerce_to(r, &result_type))
        };
        return Ok(Expr::BinaryExpr {
            left: Box::new(lc),
            op,
            right: Box::new(rc),
            data_type: result_type,
        });
    }

    let (left, right) = comparison_operands(l, r, op)?;
    Ok(Expr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
        data_type: DataType::Boolean,
    })
}

/// Prepare comparison keys for both explicit predicates and implicit join equalities.
/// The result column of USING may have a different type from either match key.
pub fn comparison_operands(
    l: Expr,
    r: Expr,
    op: BinaryOp,
) -> exn::Result<(Expr, Expr), FunctionError> {
    let lt = l.get_type();
    let rt = r.get_type();
    if lt == rt || lt == DataType::Null || rt == DataType::Null {
        return Ok((l, r));
    }
    if lt.is_wide_integer_float_pair(&rt) || lt.is_decimal_float_pair(&rt) {
        return Ok((
            widen_float32_for_exact_cmp(l),
            widen_float32_for_exact_cmp(r),
        ));
    }

    // Lossless literal narrowing keeps column predicates eligible for pruning.
    if let Some(literal) = try_coerce_literal(&r, &lt) {
        return Ok((l, literal));
    }
    if let Some(literal) = try_coerce_literal(&l, &rt) {
        return Ok((literal, r));
    }

    let common = DataType::super_type(&lt, &rt).ok_or_else(|| {
        FunctionError::type_mismatch(format!("Cannot compare {lt} and {rt} with {op}"))
    })?;
    if matches!(common, DataType::Decimal(..))
        && (matches!(lt, DataType::Decimal(..)) || matches!(rt, DataType::Decimal(..)))
    {
        // An integer and a fractional decimal can need more than 38 digits together.
        // Keep each scale and only change the integer's physical representation.
        let decimal = |expr, ty: &DataType| match goose_ir::decimal::parts(ty) {
            Some((p, s)) if ty.is_integer() => coerce_to(expr, &DataType::Decimal(p, s)),
            _ => expr,
        };
        return Ok((decimal(l, &lt), decimal(r, &rt)));
    }
    Ok((coerce_to(l, &common), coerce_to(r, &common)))
}

fn check_between(
    expr: Expr,
    negated: bool,
    low: Expr,
    high: Expr,
) -> exn::Result<Expr, FunctionError> {
    let et = expr.get_type();
    let lt = low.get_type();
    let ht = high.get_type();

    // Fast path: narrow both bounds losslessly to the column's exact type.
    if et != DataType::Null {
        let lo_fit = if lt == et || lt == DataType::Null {
            Some(low.clone())
        } else {
            try_coerce_literal(&low, &et)
        };
        let hi_fit = if ht == et || ht == DataType::Null {
            Some(high.clone())
        } else {
            try_coerce_literal(&high, &et)
        };
        if let (Some(lo), Some(hi)) = (lo_fit, hi_fit) {
            return Ok(Expr::Between {
                expr: Box::new(expr),
                negated,
                low: Box::new(lo),
                high: Box::new(hi),
            });
        }
    }

    let common = common_super_type([et.clone(), lt.clone(), ht.clone()], "BETWEEN")?;
    if matches!(common, DataType::Decimal(..))
        || crate::common_type::needs_exact_bounds(&common, [&et, &lt, &ht])
    {
        return Ok(Expr::Between {
            expr: Box::new(widen_float32_for_exact_cmp(expr)),
            negated,
            low: Box::new(widen_float32_for_exact_cmp(low)),
            high: Box::new(widen_float32_for_exact_cmp(high)),
        });
    }
    Ok(Expr::Between {
        expr: Box::new(coerce_to(expr, &common)),
        negated,
        low: Box::new(coerce_to(low, &common)),
        high: Box::new(coerce_to(high, &common)),
    })
}

fn check_in_list(
    lhs: Expr,
    list: Vec<Expr>,
    negated: bool,
    sites: &[InputSite],
) -> exn::Result<Expr, FunctionError> {
    let inputs = sites
        .iter()
        .zip(std::iter::once(&lhs).chain(&list))
        .map(|(site, e)| site.input(e))
        .collect::<Vec<_>>();
    let common = common_type(&inputs, "IN")?;
    let lhs = coerce_to(lhs, &common);
    let list = list.into_iter().map(|e| coerce_to(e, &common)).collect();
    Ok(Expr::InList {
        expr: Box::new(lhs),
        list,
        negated,
    })
}

fn check_case(
    mut operand: Option<Expr>,
    mut when_then: Vec<(Expr, Expr)>,
    mut else_expr: Option<Expr>,
    comparison_sites: Option<&[InputSite]>,
    result_sites: &[InputSite],
) -> exn::Result<Expr, FunctionError> {
    if let (Some(op), Some(sites)) = (operand.take(), comparison_sites) {
        let inputs = sites
            .iter()
            .zip(std::iter::once(&op).chain(when_then.iter().map(|(w, _)| w)))
            .map(|(site, expr)| site.input(expr))
            .collect::<Vec<_>>();
        let target = common_type(&inputs, "CASE operand and WHEN values")?;
        operand = Some(coerce_to(op, &target));
        for (w, _) in &mut when_then {
            coerce_in_place(w, &target);
        }
    } else {
        for (c, _) in &when_then {
            let ct = c.get_type();
            if ct != DataType::Boolean && ct != DataType::Null {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "CASE WHEN condition expects Boolean, got {ct}"
                )));
            }
        }
    }

    let results = when_then.iter().map(|(_, t)| t).chain(else_expr.iter());
    let inputs = result_sites
        .iter()
        .zip(results)
        .map(|(site, e)| site.input(e))
        .collect::<Vec<_>>();
    let res_common = common_type(&inputs, "CASE")?;
    when_then = when_then
        .into_iter()
        .map(|(c, t)| (c, coerce_to(t, &res_common)))
        .collect();
    else_expr = else_expr.map(|el| coerce_to(el, &res_common));

    Ok(Expr::Case {
        operand: operand.map(Box::new),
        when_then,
        else_expr: else_expr.map(Box::new),
        data_type: res_common,
    })
}

fn coerce_in_place(slot: &mut Expr, target: &DataType) {
    let from = slot.get_type();
    if &from != target && *target != DataType::Null {
        let expr = slot.take();
        *slot = coerce_to(expr, target);
    }
}

fn coerce_temporal(arg: Expr) -> Expr {
    if matches!(
        arg.get_type(),
        DataType::Date32 | DataType::TimestampMicros | DataType::Null
    ) {
        arg
    } else if let Expr::Literal(ScalarValue::Utf8(text)) = &arg {
        if let Ok(days) = goose_ir::parse_date32(text) {
            Expr::Literal(ScalarValue::Date32(days))
        } else if let Some(micros) = crate::temporal::parse_timestamp_literal(text) {
            Expr::Literal(ScalarValue::TimestampMicros(micros))
        } else {
            coerce_to(arg, &DataType::Date32)
        }
    } else {
        coerce_to(arg, &DataType::Date32)
    }
}

fn coerce_temporal_in_place(slot: &mut Expr) {
    if !matches!(
        slot.get_type(),
        DataType::Date32 | DataType::TimestampMicros | DataType::Null
    ) {
        let expr = slot.take();
        *slot = coerce_temporal(expr);
    }
}

fn check_scalar_function(
    func: ScalarFunc,
    mut args: Vec<Expr>,
    sites: &[InputSite],
) -> exn::Result<Expr, FunctionError> {
    let reg = FuncRegistry::get();
    let entry = reg.scalar(func).ok_or_else(|| {
        FunctionError::invalid_sql(format!("Unsupported scalar function: {func}"))
    })?;
    if args.len() < entry.sig.min_args || entry.sig.max_args.is_some_and(|m| args.len() > m) {
        exn::bail!(FunctionError::invalid_sql(format!(
            "Function {} received {} arguments",
            entry.sig.name,
            args.len()
        )));
    }

    use crate::registry::ArgumentType;
    use crate::registry::ScalarArguments;
    match entry.arguments {
        ScalarArguments::Coerce(types) => {
            for (i, arg) in args.iter_mut().enumerate() {
                let kind = types[i.min(types.len() - 1)];
                let target = match kind {
                    ArgumentType::Temporal => {
                        coerce_temporal_in_place(arg);
                        continue;
                    }
                    ArgumentType::Text => DataType::Utf8,
                    ArgumentType::BigInt => DataType::Int64,
                    ArgumentType::Double => DataType::Float64,
                    _ if arg.get_type() == DataType::Null => continue,
                    ArgumentType::TextUnlessBinary if arg.get_type() == DataType::Binary => {
                        continue;
                    }
                    ArgumentType::TextUnlessBinary | ArgumentType::NullableText => DataType::Utf8,
                    ArgumentType::NullableBigInt => DataType::Int64,
                    ArgumentType::NullableDate => DataType::Date32,
                    ArgumentType::NullableVariant => DataType::Variant,
                };
                coerce_in_place(arg, &target);
            }
        }
        ScalarArguments::Any => {}
        ScalarArguments::StringConcat => {
            for (index, arg) in args.iter().enumerate() {
                let ty = arg.get_type();
                if matches!(ty, DataType::Utf8 | DataType::Null) {
                    continue;
                }
                let other = 1 - index;
                let (id, help) = if ty == DataType::Variant {
                    (
                        goose_ir::TypeDiagnostic::VariantExtractionRequired,
                        "Extract the string with an explicit CAST to VARCHAR",
                    )
                } else {
                    (
                        goose_ir::TypeDiagnostic::ExplicitCastRequired,
                        "Use an explicit CAST to VARCHAR",
                    )
                };
                let mut error = FunctionError::type_mismatch(format!(
                    "String concatenation (||) requires VARCHAR, got {ty}. {help}."
                ));
                error.diagnostic = Some(id);
                error.span = sites[index].span;
                error.related_span = sites[other].span;
                error.conflicting_types = Some(Box::new([ty, args[other].get_type()]));
                exn::bail!(error);
            }
            for arg in &mut args {
                coerce_in_place(arg, &DataType::Utf8);
            }
        }
        ScalarArguments::Overloads {
            signatures,
            null_defaults,
        } => {
            let types: Vec<_> = args.iter().map(Expr::get_type).collect();
            let signature =
                crate::overload::resolve(entry.sig.name, &types, signatures, null_defaults)
                    .map_err(|mut error| {
                        let index = if error.diagnostic
                            == Some(goose_ir::TypeDiagnostic::NoMatchingSignature)
                        {
                            types.iter().enumerate().position(|(i, arg)| {
                                *arg != DataType::Null
                                    && !signatures.iter().any(|params| {
                                        params.get(i).is_some_and(|p| arg.widens_to(p))
                                    })
                            })
                        } else {
                            types.iter().position(|arg| *arg == DataType::Null)
                        };
                        error.span = index.and_then(|i| sites.get(i)?.span);
                        error
                    })?;
            for (arg, target) in args.iter_mut().zip(signature) {
                coerce_in_place(arg, target);
            }
        }
        ScalarArguments::Numeric | ScalarArguments::Round => {
            let dt = args[0].get_type();
            if dt != DataType::Null && !dt.is_numeric() {
                let message = match func {
                    ScalarFunc::Abs => format!("ABS not supported on {dt}"),
                    ScalarFunc::Round => format!("ROUND expects a numeric argument, got {dt}"),
                    _ => format!("{func} expects a numeric argument"),
                };
                exn::bail!(FunctionError::type_mismatch(message));
            }
            if func == ScalarFunc::Round
                && args.get(1).is_some_and(|e| e.get_type() != DataType::Null)
            {
                coerce_in_place(&mut args[1], &DataType::Int64);
            }
        }
        ScalarArguments::Common => {
            let inputs = sites
                .iter()
                .zip(&args)
                .map(|(site, e)| site.input(e))
                .collect::<Vec<_>>();
            let dt = common_type(&inputs, entry.sig.name)?;
            args = args.into_iter().map(|a| coerce_to(a, &dt)).collect();
        }
        ScalarArguments::NullIf => {
            let t0 = args[0].get_type();
            let t1 = args[1].get_type();
            if t0 != DataType::Null && t1 != DataType::Null && t0 != t1 {
                let common = common_super_type([t0.clone(), t1.clone()], "NULLIF")?;
                // NULLIF returns its first operand. Numeric equality can use both native
                // values, even when the common output type would round or overflow.
                if common == t0 && !(t0.is_numeric() && t1.is_numeric()) {
                    coerce_in_place(&mut args[1], &t0);
                }
            }
        }
        ScalarArguments::JsonScalar => {
            if !matches!(
                args[0].get_type(),
                DataType::Utf8 | DataType::Variant | DataType::Null
            ) || !matches!(args[1].get_type(), DataType::Utf8 | DataType::Null)
            {
                exn::bail!(FunctionError::type_mismatch(
                    "JSON_EXTRACT_SCALAR expects JSON text or Variant and a UTF-8 path"
                ));
            }
        }
        ScalarArguments::Series => {
            for arg in &mut args {
                let ty = arg.get_type();
                if !ty.is_integer() && ty != DataType::Null {
                    exn::bail!(FunctionError::type_mismatch(
                        "GENERATE_SERIES expects integer arguments"
                    ));
                }
                coerce_in_place(arg, &DataType::Int64);
            }
        }
        ScalarArguments::Array => {
            if !matches!(args[0].get_type(), DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(
                    "UNNEST expects a VARIANT array"
                ));
            }
        }
        ScalarArguments::ParseJson => {
            if !matches!(args[0].get_type(), DataType::Variant | DataType::Null) {
                coerce_in_place(&mut args[0], &DataType::Utf8);
            }
        }
        ScalarArguments::Priority => {
            if args.iter().any(|a| a.get_type() != DataType::Int64) {
                exn::bail!(FunctionError::type_mismatch(
                    "Sampling priority requires integer arguments"
                ));
            }
        }
        ScalarArguments::Subscript => {
            if !matches!(
                args[0].get_type(),
                DataType::Variant | DataType::Utf8 | DataType::Null
            ) {
                exn::bail!(FunctionError::type_mismatch(
                    "Subscript requires a Variant or JSON text"
                ));
            }
            if func == ScalarFunc::ArrayElement && args[1].get_type() == DataType::Utf8 {
                return Ok(goose_ir::scalar_fn(ScalarFunc::VariantGetField, args));
            }
            for a in &args[1..] {
                let ty = a.get_type();
                if !ty.is_integer() && ty != DataType::Null {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "Array subscript requires an integer, got {ty}"
                    )));
                }
            }
        }
        ScalarArguments::Map => {
            if args
                .iter()
                .any(|arg| !matches!(arg.get_type(), DataType::Variant | DataType::Null))
            {
                exn::bail!(FunctionError::type_mismatch(
                    "MAP requires key and value arrays"
                ));
            }
        }
        ScalarArguments::ConvertTimezone => {
            if args.len() == 2 {
                coerce_in_place(&mut args[0], &DataType::Utf8);
                coerce_temporal_in_place(&mut args[1]);
            } else {
                coerce_in_place(&mut args[0], &DataType::Utf8);
                coerce_in_place(&mut args[1], &DataType::Utf8);
                coerce_temporal_in_place(&mut args[2]);
            }
        }
        ScalarArguments::ToTimestamp => {
            if args.len() == 1 {
                let dt = args[0].get_type();
                if dt != DataType::Null
                    && !dt.is_numeric()
                    && !matches!(
                        dt,
                        DataType::Utf8 | DataType::Date32 | DataType::TimestampMicros
                    )
                {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "TO_TIMESTAMP expects a numeric, string, date, or timestamp argument, got {dt}"
                    )));
                }
            } else {
                coerce_in_place(&mut args[0], &DataType::Utf8);
                coerce_in_place(&mut args[1], &DataType::Utf8);
            }
        }
        ScalarArguments::JsonObject => {
            if !args.len().is_multiple_of(2) {
                exn::bail!(FunctionError::invalid_sql(
                    "JSON_OBJECT requires an even number of arguments (key, value pairs)"
                ));
            }
            for [key, _] in args.as_chunks::<2>().0 {
                let kt = key.get_type();
                if !matches!(kt, DataType::Utf8 | DataType::Null) {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "JSON_OBJECT keys must be VARCHAR, got {kt}"
                    )));
                }
            }
        }
        ScalarArguments::JsonSet => {
            if args.len() < 3 || args.len().is_multiple_of(2) {
                exn::bail!(FunctionError::invalid_sql(
                    "JSON_SET requires a target Variant followed by (path, value) pairs"
                ));
            }
            let vt = args[0].get_type();
            if !matches!(vt, DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "JSON_SET expects a Variant target, got {vt}"
                )));
            }
            for [path, _] in args[1..].as_chunks::<2>().0 {
                let pt = path.get_type();
                if !matches!(pt, DataType::Utf8 | DataType::Null) {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "JSON_SET path must be VARCHAR, got {pt}"
                    )));
                }
            }
        }
        ScalarArguments::JsonRemove => {
            let vt = args[0].get_type();
            if !matches!(vt, DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "JSON_REMOVE expects a Variant target, got {vt}"
                )));
            }
            for path in &args[1..] {
                let pt = path.get_type();
                if !matches!(pt, DataType::Utf8 | DataType::Null) {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "JSON_REMOVE path must be VARCHAR, got {pt}"
                    )));
                }
            }
        }
        ScalarArguments::StrictVariant => {
            for arg in &args {
                let dt = arg.get_type();
                if !matches!(dt, DataType::Variant | DataType::Null) {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "{} expects Variant arguments, got {dt}",
                        entry.sig.name
                    )));
                }
            }
        }
        ScalarArguments::ArrayLookup => {
            let at = args[0].get_type();
            if !matches!(at, DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "{} expects a Variant array, got {at}",
                    entry.sig.name
                )));
            }
        }
        ScalarArguments::ArraySort => {
            let at = args[0].get_type();
            if !matches!(at, DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "ARRAY_SORT expects a Variant array, got {at}"
                )));
            }
            if let Some(dir) = args.get(1) {
                let dt = dir.get_type();
                if !matches!(dt, DataType::Utf8 | DataType::Null) {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "ARRAY_SORT direction must be VARCHAR, got {dt}"
                    )));
                }
            }
        }
        ScalarArguments::ArrayToString => {
            let at = args[0].get_type();
            if !matches!(at, DataType::Variant | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "ARRAY_TO_STRING expects a Variant array, got {at}"
                )));
            }
            let st = args[1].get_type();
            if !matches!(st, DataType::Utf8 | DataType::Null) {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "ARRAY_TO_STRING separator must be VARCHAR, got {st}"
                )));
            }
        }
    }
    Ok(goose_ir::scalar_fn(func, args))
}
