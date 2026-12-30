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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;
use goose_ir::types::TemporalUnit;

use crate::binder::expr::BindScope;
use crate::binder::expr::SelectAliases;
use crate::binder::expr::SqlBinder;
use crate::binder::expr::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::BinaryOperator;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::UnaryOperator;

pub(crate) struct Width {
    calendar: Option<Component>,
    fixed: Option<Component>,
}

struct Component {
    unit: TemporalUnit,
    count: UntypedExpr,
}

pub(crate) fn unit_name(unit: TemporalUnit) -> &'static str {
    match unit {
        TemporalUnit::Microsecond => "microsecond",
        TemporalUnit::Millisecond => "millisecond",
        TemporalUnit::Second => "second",
        TemporalUnit::Minute => "minute",
        TemporalUnit::Hour => "hour",
        TemporalUnit::Day => "day",
        TemporalUnit::Week => "week",
        TemporalUnit::Month => "month",
        TemporalUnit::Quarter => "quarter",
        TemporalUnit::Year => "year",
    }
}

fn number(n: i64) -> UntypedExpr {
    UntypedExpr::Literal(ScalarValue::Int64(n))
}
fn binary(left: UntypedExpr, op: BinaryOp, right: UntypedExpr) -> UntypedExpr {
    UntypedExpr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }
}

impl Component {
    fn new(unit: &str, count: UntypedExpr) -> exn::Result<Self, SqlError> {
        let parsed = TemporalUnit::parse(unit)
            .ok_or_else(|| SqlError::invalid_sql(format!("Invalid interval unit '{unit}'")))?;
        Ok(Self {
            unit: parsed,
            count,
        })
    }

    fn scale(&self) -> (TemporalUnit, i64) {
        match self.unit {
            TemporalUnit::Month => (TemporalUnit::Month, 1),
            TemporalUnit::Quarter => (TemporalUnit::Month, 3),
            TemporalUnit::Year => (TemporalUnit::Month, 12),
            unit => (
                TemporalUnit::Microsecond,
                goose_function::temporal::fixed_unit_micros(unit)
                    .expect("non-calendar temporal unit has fixed microseconds"),
            ),
        }
    }

    fn combine(self, other: Self) -> Self {
        let (base, left) = self.scale();
        let (_, right) = other.scale();
        let (unit, divisor) = if left % right == 0 {
            (other.unit, right)
        } else if right % left == 0 {
            (self.unit, left)
        } else {
            (base, 1)
        };
        let convert = |value, factor| {
            if factor == divisor {
                value
            } else {
                binary(value, BinaryOp::Mul, number(factor / divisor))
            }
        };
        Self {
            unit,
            count: binary(
                convert(self.count, left),
                BinaryOp::Add,
                convert(other.count, right),
            ),
        }
    }

    pub(crate) fn date_add(self, value: UntypedExpr, subtract: bool) -> UntypedExpr {
        let count = if subtract {
            negate(self.count)
        } else {
            self.count
        };
        UntypedExpr::ScalarFunction {
            func: ScalarFunc::DateAdd,
            args: vec![
                UntypedExpr::Literal(ScalarValue::Utf8(unit_name(self.unit).to_owned())),
                count,
                value,
            ],
        }
    }
}

impl Width {
    fn new(component: Component) -> Self {
        if component.scale().0 == TemporalUnit::Month {
            Self {
                calendar: Some(component),
                fixed: None,
            }
        } else {
            Self {
                calendar: None,
                fixed: Some(component),
            }
        }
    }

    pub(crate) fn into_parts(self) -> exn::Result<(TemporalUnit, UntypedExpr), SqlError> {
        let component = match (self.calendar, self.fixed) {
            (Some(c), None) | (None, Some(c)) => c,
            _ => exn::bail!(SqlError::invalid_sql(
                "A stride cannot mix calendar months with fixed durations"
            )),
        };
        Ok((component.unit, component.count))
    }

    fn negated(mut self) -> Self {
        for component in [&mut self.calendar, &mut self.fixed].into_iter().flatten() {
            component.count = negate(component.count.take());
        }
        self
    }

    fn combine(self, other: Self, op: BinaryOp) -> Self {
        let other = if op == BinaryOp::Sub {
            other.negated()
        } else {
            other
        };
        fn merge(left: Option<Component>, right: Option<Component>) -> Option<Component> {
            match (left, right) {
                (Some(l), Some(r)) => Some(l.combine(r)),
                (l, r) => l.or(r),
            }
        }
        Self {
            calendar: merge(self.calendar, other.calendar),
            fixed: merge(self.fixed, other.fixed),
        }
    }

    pub(crate) fn date_add(self, value: UntypedExpr, subtract: bool) -> UntypedExpr {
        [self.calendar, self.fixed]
            .into_iter()
            .flatten()
            .fold(value, |value, component| {
                component.date_add(value, subtract)
            })
    }

    pub(crate) fn eval_range_offset(self) -> exn::Result<goose_ir::RangeOffset, SqlError> {
        let empty = goose_ir::Schema::new(Vec::new());
        let eval_part = |component: Option<Component>| -> exn::Result<i64, SqlError> {
            let Some(component) = component else {
                return Ok(0);
            };
            let (_, factor) = component.scale();
            let typed = goose_function::type_check(component.count, &empty)
                .map_err(SqlError::from_function)?;
            let Some(val) = goose_function::FuncRegistry::get().eval_constant_expr(&typed) else {
                exn::bail!(SqlError::invalid_sql(
                    "Interval RANGE offset must be a constant"
                ));
            };
            let Some(count) = val.as_integer() else {
                exn::bail!(SqlError::invalid_sql(
                    "Interval RANGE offset must be an integer duration"
                ));
            };
            let total = count
                .checked_mul(i128::from(factor))
                .and_then(|v| i64::try_from(v).ok())
                .ok_or_else(|| SqlError::overflow("Interval RANGE offset overflow"))?;
            Ok(total)
        };
        let months = eval_part(self.calendar)?;
        let micros = eval_part(self.fixed)?;
        goose_ir::RangeOffset::interval(months, micros).map_err(|e| SqlError::from(e).into())
    }
}

fn negate(count: UntypedExpr) -> UntypedExpr {
    UntypedExpr::UnaryExpr {
        op: UnaryOp::Neg,
        expr: Box::new(count),
    }
}

fn part(quantity: &str, unit: &str) -> exn::Result<Component, SqlError> {
    if let Ok(n) = quantity.parse::<i64>() {
        return Component::new(unit, number(n));
    }
    let Some((whole, fraction)) = quantity.split_once('.') else {
        exn::bail!(SqlError::invalid_sql("Invalid interval quantity"));
    };
    let sign = if whole.starts_with('-') { -1 } else { 1 };
    let whole = whole.strip_prefix(['-', '+']).unwrap_or(whole);
    if fraction.is_empty()
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || !whole.bytes().all(|b| b.is_ascii_digit())
    {
        exn::bail!(SqlError::invalid_sql("Invalid fractional interval"));
    }
    let err = || SqlError::invalid_sql("Interval precision exceeds supported duration");
    let denominator = 10i128
        .checked_pow(u32::try_from(fraction.len()).map_err(|_| err())?)
        .ok_or_else(err)?;
    let (base, width) = Component::new(unit, number(0))?.scale();
    let fraction = fraction
        .parse::<i128>()
        .map_err(|_| err())?
        .checked_mul(i128::from(width))
        .ok_or_else(err)?;
    if fraction % denominator != 0 {
        exn::bail!(err());
    }
    let whole = if whole.is_empty() {
        0
    } else {
        whole.parse::<i128>().map_err(|_| err())?
    };
    let n = whole
        .checked_mul(i128::from(width))
        .and_then(|w| w.checked_add(fraction / denominator))
        .and_then(|v| i64::try_from(v * sign).ok())
        .ok_or_else(err)?;
    Ok(Component {
        unit: base,
        count: number(n),
    })
}

impl SqlBinder<'_> {
    pub(crate) fn lower_interval(
        &self,
        iv: &ast::Interval,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<Width, SqlError> {
        let expr = self.lower_expr(&iv.value, scope, aliases)?;
        if let Some(unit) = &iv.leading_field {
            let unit = unit.to_string();
            if let ExprKind::Value(v) = &iv.value.kind
                && let ast::Value::Number(value) = &v.value
            {
                return Ok(Width::new(part(value, &unit)?));
            }
            // A signed or parenthesized number folds to a numeric literal. Parse it
            // like a bare one, since casting it to BIGINT would round a fraction.
            let width = match expr {
                UntypedExpr::Literal(
                    ref value @ (ScalarValue::Utf8(_)
                    | ScalarValue::Decimal128(..)
                    | ScalarValue::Float32(_)
                    | ScalarValue::Float64(_)),
                ) => part(&value.to_string(), &unit)?,
                _ => {
                    let mut component = Component::new(&unit, expr)?;
                    let (base, factor) = component.scale();
                    // Keep integer and calendar units intact. Fractional durations
                    // round only once, at the final checked cast to microseconds.
                    if base == TemporalUnit::Microsecond && factor != 1 {
                        let schema = self.schema_with_specials(&scope.schema());
                        let typed = goose_function::type_check(component.count.clone(), &schema)
                            .map_err(SqlError::from_function)?;
                        if matches!(
                            typed.get_type(),
                            DataType::Float32 | DataType::Float64 | DataType::Decimal(..)
                        ) {
                            component.unit = base;
                            component.count =
                                binary(component.count, BinaryOp::Mul, number(factor));
                        }
                    }
                    component.count = UntypedExpr::Cast {
                        expr: Box::new(component.count),
                        data_type: DataType::Int64,
                    };
                    component
                }
            };
            return Ok(Width::new(width));
        }
        let UntypedExpr::Literal(ScalarValue::Utf8(text)) = &expr else {
            exn::bail!(SqlError::invalid_sql(
                "Expected a quantity and unit for the interval"
            ));
        };
        let mut parts = text.split_whitespace();
        let mut result: Option<Width> = None;
        while let Some(quantity) = parts.next() {
            let unit = parts
                .next()
                .ok_or_else(|| SqlError::invalid_sql("Missing interval unit"))?;
            let width = Width::new(part(quantity, unit)?);
            result = Some(if let Some(prev) = result {
                prev.combine(width, BinaryOp::Add)
            } else {
                width
            });
        }
        result.ok_or_else(|| exn::Exn::new(SqlError::invalid_sql("Empty interval")))
    }

    #[stacksafe::stacksafe]
    pub(crate) fn additive_operand(
        &self,
        expr: &SqlExpr,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<Operand, SqlError> {
        match &expr.kind {
            ExprKind::Interval(iv) => Ok(Operand::Width(self.lower_interval(iv, scope, aliases)?)),
            ExprKind::Nested(inner) => self.additive_operand(inner, scope, aliases),
            ExprKind::UnaryOp {
                op: UnaryOperator::Plus,
                expr,
            } => self.additive_operand(expr, scope, aliases),
            ExprKind::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => Ok(match self.additive_operand(expr, scope, aliases)? {
                Operand::Width(w) => Operand::Width(w.negated()),
                Operand::Value(v) => {
                    Operand::Value(crate::binder::expr::fold_unary_minus(expr, v)?)
                }
            }),
            ExprKind::BinaryOp {
                left,
                op: op @ (BinaryOperator::Plus | BinaryOperator::Minus),
                right,
            } => self.lower_additive(left, op, right, scope, aliases),
            _ => Ok(Operand::Value(self.lower_expr(expr, scope, aliases)?)),
        }
    }

    pub(crate) fn lower_additive(
        &self,
        left: &SqlExpr,
        op: &BinaryOperator,
        right: &SqlExpr,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<Operand, SqlError> {
        let op = if *op == BinaryOperator::Plus {
            BinaryOp::Add
        } else {
            BinaryOp::Sub
        };
        Ok(
            match (
                self.additive_operand(left, scope, aliases)?,
                self.additive_operand(right, scope, aliases)?,
            ) {
                (Operand::Value(l), Operand::Value(r)) => Operand::Value(binary(l, op, r)),
                (Operand::Width(l), Operand::Width(r)) => Operand::Width(l.combine(r, op)),
                (Operand::Value(v), Operand::Width(w)) => {
                    Operand::Value(w.date_add(v, op == BinaryOp::Sub))
                }
                (Operand::Width(w), Operand::Value(v)) if op == BinaryOp::Add => {
                    Operand::Value(w.date_add(v, false))
                }
                _ => exn::bail!(SqlError::invalid_sql(
                    "Cannot subtract a temporal value from an interval"
                )),
            },
        )
    }
}

pub(crate) enum Operand {
    Width(Width),
    Value(UntypedExpr),
}

impl Operand {
    pub(crate) fn into_expr(self) -> exn::Result<UntypedExpr, SqlError> {
        match self {
            Self::Value(v) => Ok(v),
            Self::Width(_) => exn::bail!(SqlError::invalid_sql(
                "An INTERVAL value requires temporal arithmetic, a bucket width or a series step"
            )),
        }
    }

    pub(crate) fn into_width(self) -> Option<Width> {
        match self {
            Self::Width(w) => Some(w),
            _ => None,
        }
    }
}
