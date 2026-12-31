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

mod binary;
mod scalar;
mod window;

pub use binary::comparison_operands;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;
use stacksafe::stacksafe;
pub use window::type_check_window;

use crate::common_type::TypeInput;
use crate::error::FunctionError;
use crate::registry::FuncRegistry;

#[derive(Clone, Copy)]
pub(crate) struct InputSite {
    pub(crate) span: Option<goose_ir::SourceSpan>,
    pub(crate) literal: bool,
}

impl InputSite {
    pub(crate) fn of(expr: &UntypedExpr) -> Self {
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

    pub(crate) fn input(self, expr: &Expr) -> TypeInput<'_> {
        TypeInput::expression(expr, self.span, self.literal)
    }
}

fn check_cast_node(
    inner_expr: UntypedExpr,
    data_type: &mut DataType,
    schema: &Schema,
    registry: Option<&crate::UdfRegistry>,
    try_cast: bool,
) -> exn::Result<Expr, FunctionError> {
    let dt = std::mem::replace(data_type, DataType::Null);
    if let DataType::Decimal(p, s) = dt {
        goose_ir::decimal::decimal_type(p.into(), s.into()).map_err(FunctionError::from_ir)?;
    }
    let inner = check_node(inner_expr, schema, registry)?;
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
pub(crate) fn validate_try_operand(expr: &UntypedExpr) -> exn::Result<(), FunctionError> {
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

/// Type-checks a phase-1 [`UntypedExpr`] against `schema`, returning a fully-typed [`Expr`]
/// with explicit [`Expr::Cast`] nodes and O(1) infallible [`Expr::get_type`].
pub fn type_check(expr: UntypedExpr, schema: &Schema) -> exn::Result<Expr, FunctionError> {
    checked(expr, schema, None)
}

pub fn type_check_with(
    expr: UntypedExpr,
    schema: &Schema,
    registry: &crate::UdfRegistry,
) -> exn::Result<Expr, FunctionError> {
    checked(expr, schema, Some(registry))
}

fn checked(
    expr: UntypedExpr,
    schema: &Schema,
    registry: Option<&crate::UdfRegistry>,
) -> exn::Result<Expr, FunctionError> {
    let typed = check_node(expr, schema, registry)?;
    if typed.contains_volatile_external() && typed.conditional_volatile() {
        exn::bail!(FunctionError::new(
            goose_ir::ErrorCode::NotSupported,
            "Volatile external scalar requires unconditional projection"
        ));
    }
    Ok(typed)
}

#[stacksafe]
fn check_node(
    mut expr: UntypedExpr,
    schema: &Schema,
    registry: Option<&crate::UdfRegistry>,
) -> exn::Result<Expr, FunctionError> {
    let reg = FuncRegistry::get();
    match &mut expr {
        UntypedExpr::Located { expr, span } => {
            check_node(expr.take(), schema, registry).map_err(|err| {
                if err.span.is_some() {
                    return err;
                }
                let mut diagnostic = (*err).clone();
                diagnostic.span = Some(*span);
                err.raise(diagnostic)
            })
        }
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
            let typed_expr = check_node(expr.take(), schema, registry)?;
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
            } = &mut binary::check_binary(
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
            let l = check_node(left.take(), schema, registry)?;
            let r = check_node(right.take(), schema, registry)?;
            binary::check_binary(l, *op, r, sites)
        }
        UntypedExpr::UnaryExpr { op, expr } => {
            let mut inner = check_node(expr.take(), schema, registry)?;
            let dt = match *op {
                UnaryOp::Not => {
                    let t = inner.get_type();
                    if t != DataType::Boolean && t != DataType::Null {
                        exn::bail!(FunctionError::type_mismatch(format!(
                            "NOT expects Boolean, got {t}"
                        )));
                    }
                    inner = coerce_to(inner, &DataType::Boolean);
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
            check_cast_node(expr.take(), data_type, schema, registry, false)
        }
        UntypedExpr::TryCast { expr, data_type } => {
            check_cast_node(expr.take(), data_type, schema, registry, true)
        }
        UntypedExpr::JsonCast { expr, try_cast } => {
            let inner = check_node(expr.take(), schema, registry)?;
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
            let inner = check_node(expr.take(), schema, registry)?;
            if inner.contains_external() && !inner.is_deterministic_scalar() {
                exn::bail!(FunctionError::new(
                    goose_ir::ErrorCode::NotSupported,
                    "TRY cannot replay a volatile expression containing an external scalar"
                ));
            }
            Ok(Expr::Try(Box::new(inner)))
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
                typed.push(check_node(a, schema, registry)?);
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
                let scalar_q = match reg.eval_constant_expr(&typed[1]) {
                    Some(ScalarValue::Null(_)) => ScalarValue::Null(DataType::Float64),
                    Some(ScalarValue::Decimal128(v, _, s)) => {
                        let Some(q) = decimal_quantile_probability(v, s) else {
                            exn::bail!(FunctionError::invalid_sql(
                                "The quantile must be between zero and one"
                            ));
                        };
                        ScalarValue::Float64(q)
                    }
                    Some(val) => match val.cast_to(&DataType::Float64) {
                        Ok(ScalarValue::Float64(q))
                            if q.is_finite() && (0.0..=1.0).contains(&q) =>
                        {
                            ScalarValue::Float64(q)
                        }
                        Ok(ScalarValue::Float64(_)) => exn::bail!(FunctionError::invalid_sql(
                            "The quantile must be between zero and one"
                        )),
                        _ => exn::bail!(FunctionError::invalid_sql(
                            "The quantile must be a numeric constant"
                        )),
                    },
                    None => exn::bail!(FunctionError::invalid_sql(
                        "The quantile must be a numeric constant"
                    )),
                };
                typed[1] = Expr::Literal(scalar_q);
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
                            let Some(q) = variant_quantile_probability(elem) else {
                                exn::bail!(FunctionError::invalid_sql(
                                    "APPROX_QUANTILES elements must be finite numbers between zero and one"
                                ));
                            };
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
                .map(|expr| check_aggregate_filter(registry, *expr, schema))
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
                    let expr = check_node(s.expr, schema, registry)?;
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
        UntypedExpr::ExternalScalar { id, args } => {
            let registry = registry
                .ok_or_else(|| FunctionError::invalid_sql(format!("Unknown function {id}")))?;
            let args = std::mem::take(args)
                .into_iter()
                .map(|a| check_node(a, schema, Some(registry)))
                .collect::<exn::Result<_, _>>()?;
            Ok(registry.bind(id, args)?)
        }
        UntypedExpr::BoundExternal { descriptor, args } => {
            let args = std::mem::take(args)
                .into_iter()
                .map(|a| check_node(a, schema, registry))
                .collect::<exn::Result<Vec<_>, _>>()?;
            if !descriptor.accepts(&args) || !descriptor.valid() {
                exn::bail!(FunctionError::new(
                    goose_ir::ErrorCode::Internal,
                    "Bound external scalar signature changed"
                ));
            }
            Ok(Expr::ExternalScalar {
                udf: descriptor.clone(),
                args,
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
                typed.push(check_node(a, schema, registry)?);
            }
            scalar::check_scalar_function(*func, typed, &sites)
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
                Some(mut o) => Some(check_node(o.take(), schema, registry)?),
                None => None,
            };
            let mut wt = Vec::with_capacity(when_then.len());
            for (w, t) in std::mem::take(when_then) {
                wt.push((
                    check_node(w, schema, registry)?,
                    check_node(t, schema, registry)?,
                ));
            }
            let el = match else_expr.take() {
                Some(mut e) => Some(check_node(e.take(), schema, registry)?),
                None => None,
            };
            binary::check_case(op, wt, el, comparison_sites.as_deref(), &sites)
        }
        UntypedExpr::IsNull(inner) => Ok(Expr::IsNull(Box::new(check_node(
            inner.take(),
            schema,
            registry,
        )?))),
        UntypedExpr::IsNotNull(inner) => Ok(Expr::IsNotNull(Box::new(check_node(
            inner.take(),
            schema,
            registry,
        )?))),
        UntypedExpr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let v = check_node(expr.take(), schema, registry)?;
            let lo = check_node(low.take(), schema, registry)?;
            let hi = check_node(high.take(), schema, registry)?;
            binary::check_between(v, *negated, lo, hi)
        }
        UntypedExpr::InList {
            expr,
            list,
            negated,
        } => {
            let sites = std::iter::once(InputSite::of(expr))
                .chain(list.iter().map(InputSite::of))
                .collect::<Vec<_>>();
            let lhs = check_node(expr.take(), schema, registry)?;
            let mut items = Vec::with_capacity(list.len());
            for item in std::mem::take(list) {
                items.push(check_node(item, schema, registry)?);
            }
            binary::check_in_list(lhs, items, *negated, &sites)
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
pub(crate) fn try_coerce_literal(expr: &Expr, target: &DataType) -> Option<Expr> {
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

pub(crate) fn coerce_in_place(slot: &mut Expr, target: &DataType) {
    let from = slot.get_type();
    if &from != target && *target != DataType::Null {
        let expr = slot.take();
        *slot = coerce_to(expr, target);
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

pub(crate) fn check_aggregate_filter(
    registry: Option<&crate::UdfRegistry>,
    expr: UntypedExpr,
    schema: &Schema,
) -> exn::Result<Box<Expr>, FunctionError> {
    let expr = check_node(expr, schema, registry)?;
    if !matches!(expr.get_type(), DataType::Boolean | DataType::Null) || expr.contains_aggregate() {
        exn::bail!(FunctionError::invalid_sql(
            "FILTER expects a Boolean predicate without aggregate, window, or GROUPING functions"
        ));
    }
    Ok(Box::new(coerce_to(expr, &DataType::Boolean)))
}

/// Validates a decimal quantile probability in exact `[0, 1]` arithmetic before `f64`
/// conversion so values like `1.00000000000000001` cannot round down to `1.0`.
fn decimal_quantile_probability(v: i128, s: i8) -> Option<f64> {
    if v < 0 {
        return None;
    }
    let in_unit_interval = if s <= 0 {
        v == 0 || (s == 0 && v == 1)
    } else {
        10i128.checked_pow(s as u32).is_some_and(|one| v <= one)
    };
    in_unit_interval.then(|| goose_ir::decimal::to_f64(v, s))
}

/// Extracts a finite quantile probability in `[0, 1]` from a Variant array element.
pub fn variant_quantile_probability(elem: goose_ir::VariantRef<'_>) -> Option<f64> {
    let q = match elem {
        goose_ir::VariantRef::Int(n) => n as f64,
        goose_ir::VariantRef::UInt(n) => n as f64,
        goose_ir::VariantRef::Float(f) => f,
        goose_ir::VariantRef::Decimal(v, s) => decimal_quantile_probability(v, s)?,
        _ => return None,
    };
    (q.is_finite() && (0.0..=1.0).contains(&q)).then_some(q)
}

pub(crate) fn common_super_type(
    types: impl IntoIterator<Item = DataType>,
    context: &str,
) -> exn::Result<DataType, FunctionError> {
    let mut out = DataType::Null;
    for t in types {
        if t == DataType::Null {
            continue;
        }
        out = if out == DataType::Null {
            t
        } else {
            DataType::super_type(&out, &t).ok_or_else(|| {
                let mut error = FunctionError::type_mismatch(format!(
                    "Incompatible types in {context}: {out} and {t}"
                ));
                error.diagnostic = Some(goose_ir::TypeDiagnostic::NoCommonType);
                error
            })?
        };
    }
    Ok(out)
}
