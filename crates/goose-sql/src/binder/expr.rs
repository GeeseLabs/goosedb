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

pub(crate) mod display;
pub(crate) mod function;
mod in_expr;
mod interval;
mod literal;
mod resolve;

use std::collections::HashMap;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UntypedExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
pub(crate) use interval::unit_name;
pub(crate) use literal::bind_data_type;
pub(crate) use literal::fold_unary_minus;
use stacksafe::stacksafe;

use crate::binder::SqlBinder;
use crate::binder::expr::in_expr::maybe_negate;
use crate::binder::expr::literal::bind_typed_string;
use crate::binder::expr::literal::bind_value_untyped;
use crate::binder::scope::BindScope;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::BinaryOperator;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::ObjectName;
use crate::syntax::ast::Value;

/// SELECT-list aliases visible to later clauses, recording whether local aliases shadow outer
/// correlated columns (`HAVING`/`QUALIFY`) or act only as a fallback after outer scopes (`WHERE`).
#[derive(Clone, Default)]
pub(crate) struct SelectAliases {
    entries: Vec<(String, Expr)>,
    shadow_outer: bool,
}

impl SelectAliases {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn push(&mut self, entry: (String, Expr)) {
        self.entries.push(entry);
    }

    pub(crate) fn iter(&self) -> std::slice::Iter<'_, (String, Expr)> {
        self.entries.iter()
    }

    pub(crate) fn shadow_outer(&self) -> bool {
        self.shadow_outer
    }

    pub(crate) fn set_shadow_outer(&mut self, shadow_outer: bool) {
        self.shadow_outer = shadow_outer;
    }
}

impl<'a> IntoIterator for &'a mut SelectAliases {
    type Item = &'a mut (String, Expr);
    type IntoIter = std::slice::IterMut<'a, (String, Expr)>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.iter_mut()
    }
}

/// Binder-local table holding `GROUPING(...)` and `OVER (...)` expressions for the
/// current `SELECT` frame. During binding they are represented by synthetic
/// `Expr::Column` placeholders with fresh `ColumnId`s and lowered away before
/// `bind_select_clauses_with_order` finishes, keeping `goose_ir::Expr` free of
/// binder-only variants.
#[derive(Default)]
pub(crate) struct SelectSpecials {
    pub(crate) groupings: HashMap<ColumnId, Vec<Expr>>,
    pub(crate) windows: HashMap<ColumnId, (String, WindowExpr)>,
}

impl SelectSpecials {
    pub(crate) fn grouping_display_name(args: &[Expr]) -> String {
        format!(
            "GROUPING({})",
            args.iter()
                .map(Expr::output_name)
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    pub(crate) fn append_fields(&self, schema: &mut Schema) {
        for (&id, args) in &self.groupings {
            schema.fields.push(
                Field::new(Self::grouping_display_name(args), DataType::Int64, false).with_id(id),
            );
        }
        for (&id, (name, w)) in &self.windows {
            let nullable = !w.func.is_rank() && w.func != WindowFunc::Count;
            schema
                .fields
                .push(Field::new(name.clone(), w.data_type.clone(), nullable).with_id(id));
        }
    }

    pub(crate) fn untyped_contains_window(&self, expr: &UntypedExpr) -> bool {
        if self.windows.is_empty() {
            return false;
        }
        expr.any_expr(&mut |e| match e {
            UntypedExpr::Column { id, .. } => self.windows.contains_key(id),
            UntypedExpr::Typed(typed) => self.contains_window(typed),
            _ => false,
        })
    }

    pub(crate) fn untyped_contains_special(&self, expr: &UntypedExpr) -> bool {
        if self.groupings.is_empty() && self.windows.is_empty() {
            return false;
        }
        expr.any_expr(&mut |e| match e {
            UntypedExpr::Column { id, .. } => {
                self.groupings.contains_key(id) || self.windows.contains_key(id)
            }
            UntypedExpr::Typed(typed) => typed.any_expr(&mut |inner| {
                matches!(
                    inner,
                    Expr::Column { id, .. }
                        if self.groupings.contains_key(id) || self.windows.contains_key(id)
                )
            }),
            _ => false,
        })
    }

    pub(crate) fn contains_window(&self, expr: &Expr) -> bool {
        if self.windows.is_empty() {
            return false;
        }
        expr.any_expr(
            &mut |e| matches!(e, Expr::Column { id, .. } if self.windows.contains_key(id)),
        )
    }

    pub(crate) fn contains_grouping(&self, expr: &Expr) -> bool {
        if self.groupings.is_empty() {
            return false;
        }
        expr.any_expr(&mut |e| match e {
            Expr::Column { id, .. } if self.groupings.contains_key(id) => true,
            Expr::Column { id, .. } => self
                .windows
                .get(id)
                .is_some_and(|(_, w)| w.expressions().any(|we| self.contains_grouping(we))),
            _ => false,
        })
    }

    pub(crate) fn contains_aggregate(&self, expr: &Expr) -> bool {
        expr.any_expr(&mut |e| match e {
            Expr::Aggregate { .. } => true,
            Expr::Column { id, .. } => self
                .windows
                .get(id)
                .is_some_and(|(_, w)| w.expressions().any(Expr::contains_aggregate)),
            _ => false,
        })
    }

    pub(crate) fn try_map_window_exprs<E>(
        &mut self,
        id: ColumnId,
        mut map_expr: impl FnMut(&mut Self, Expr) -> Result<Expr, E>,
    ) -> Result<(), E> {
        let Some((name, mut w)) = self.windows.remove(&id) else {
            return Ok(());
        };
        let res = (|| -> Result<(), E> {
            for arg in &mut w.args {
                *arg = map_expr(self, arg.take())?;
            }
            for p in &mut w.partition_by {
                *p = map_expr(self, p.take())?;
            }
            for s in &mut w.order_by {
                s.expr = map_expr(self, s.expr.take())?;
            }
            if let Some(f) = &mut w.filter {
                **f = map_expr(self, f.take())?;
            }
            Ok(())
        })();
        self.windows.insert(id, (name, w));
        res
    }

    pub(crate) fn contains_unnest(&self, expr: &Expr) -> bool {
        expr.any_expr(&mut |e| match e {
            Expr::ScalarFunction {
                func: ScalarFunc::Unnest,
                ..
            } => true,
            Expr::Column { id, .. } => {
                self.groupings
                    .get(id)
                    .is_some_and(|args| args.iter().any(Expr::contains_unnest))
                    || self
                        .windows
                        .get(id)
                        .is_some_and(|(_, w)| w.expressions().any(Expr::contains_unnest))
            }
            _ => false,
        })
    }
}

impl SqlBinder<'_> {
    pub(crate) fn schema_with_specials(&self, base: &Schema) -> Schema {
        let specials = self.specials.borrow();
        if specials.groupings.is_empty() && specials.windows.is_empty() {
            return base.clone();
        }
        let mut schema = base.clone();
        specials.append_fields(&mut schema);
        schema
    }

    pub(crate) fn contains_window(&self, expr: &Expr) -> bool {
        self.specials.borrow().contains_window(expr)
    }

    pub(crate) fn contains_grouping(&self, expr: &Expr) -> bool {
        self.specials.borrow().contains_grouping(expr)
    }

    pub(crate) fn contains_aggregate(&self, expr: &Expr) -> bool {
        self.specials.borrow().contains_aggregate(expr)
    }

    /// Two-phase SQL expression binding: lowers SQL AST into [`UntypedExpr`], then runs
    /// `goose_function::type_check` to resolve types, insert explicit casts, and stamp O(1)
    /// `Expr::get_type()`.
    pub(crate) fn bind_expr(
        &self,
        expr: &SqlExpr,
        scope: &BindScope,
    ) -> exn::Result<Expr, SqlError> {
        self.bind_expr_with_aliases(expr, scope, &SelectAliases::new())
    }

    pub(crate) fn bind_expr_with_aliases(
        &self,
        expr: &SqlExpr,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<Expr, SqlError> {
        let untyped = self.lower_expr(expr, scope, aliases)?;
        let schema = self.schema_with_specials(&scope.schema());
        goose_function::type_check(untyped, &schema)
            .map_err(SqlError::from_function)
            .map_err(|err| SqlError::at_span(err, expr.span))
    }

    #[stacksafe]
    pub(crate) fn lower_expr(
        &self,
        expr: &SqlExpr,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let result = self.lower_expr_kind(expr, scope, aliases);
        let Some(span) = expr.span else {
            return result;
        };
        let inner = result.map_err(|err| SqlError::at_span(err, span))?;
        // Literal and column leaves already have a type. Their original shape is also
        // used by interval folding and by the aggregate argument checks.
        Ok(match inner {
            UntypedExpr::Literal(_)
            | UntypedExpr::Column { .. }
            | UntypedExpr::OuterColumn { .. }
            | UntypedExpr::Typed(_) => inner,
            _ => UntypedExpr::Located {
                expr: Box::new(inner),
                span,
            },
        })
    }

    pub(crate) fn lower_type_operand(
        &self,
        expr: &SqlExpr,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let inner = self.lower_expr(expr, scope, aliases)?;
        Ok(Self::locate_operand(inner, expr))
    }

    fn locate_operand(inner: UntypedExpr, expr: &SqlExpr) -> UntypedExpr {
        match expr.span {
            Some(span) if !matches!(inner, UntypedExpr::Located { .. }) => UntypedExpr::Located {
                expr: Box::new(inner),
                span,
            },
            _ => inner,
        }
    }

    fn lower_expr_kind(
        &self,
        expr: &SqlExpr,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        match &expr.kind {
            ExprKind::Identifier(id) => self.resolve_name_untyped(scope, None, id.into(), aliases),
            ExprKind::CompoundIdentifier(parts) => {
                if let [schema_id, ident] = parts.as_slice()
                    && schema_id.quote_style.is_none()
                    && ident.quote_style.is_none()
                    && schema_id.value.eq_ignore_ascii_case("pg_catalog")
                    && !std::iter::once(scope)
                        .chain(self.outer_scopes.iter().rev())
                        .any(|level| {
                            level.cols.iter().any(|col| {
                                col.matches_qualifier(&[crate::binder::scope::IdentRef::from(
                                    schema_id,
                                )])
                            })
                        })
                {
                    if ident.value.eq_ignore_ascii_case("current_user")
                        || ident.value.eq_ignore_ascii_case("session_user")
                        || ident.value.eq_ignore_ascii_case("user")
                    {
                        self.session_dependent.set(true);
                        return Ok(UntypedExpr::Literal(ScalarValue::Utf8(
                            self.current_user.clone(),
                        )));
                    }
                    if ident.value.eq_ignore_ascii_case("current_catalog") {
                        self.session_dependent.set(true);
                        return Ok(UntypedExpr::Literal(ScalarValue::Utf8(
                            self.provider.current_database(),
                        )));
                    }
                    if ident.value.eq_ignore_ascii_case("current_schema") {
                        self.session_dependent.set(true);
                        return Ok(UntypedExpr::Literal(ScalarValue::Utf8(
                            self.provider.current_schema(),
                        )));
                    }
                }
                self.lower_compound_identifier(parts, scope, aliases)
            }
            ExprKind::Subquery(query) => Ok(UntypedExpr::ScalarSubquery(
                self.bind_expression_query(query, scope, true)?,
            )),
            ExprKind::Exists { subquery, negated } => Ok(UntypedExpr::Exists {
                subquery: self.bind_expression_query(subquery, scope, false)?,
                negated: *negated,
            }),
            ExprKind::Interval(_) => exn::bail!(SqlError::invalid_sql(
                "An INTERVAL value requires temporal arithmetic, a bucket width or a series step"
            )),
            ExprKind::Nested(inner) => self.lower_expr(inner, scope, aliases),
            ExprKind::Value(val_span) => {
                if let Value::Placeholder(token) = &val_span.value
                    && self.in_scope_pipeline
                    && self.params.is_none_or(|p| p.is_empty())
                    && let Some(digits) = token.strip_prefix('$')
                    && !digits.is_empty()
                    && digits.bytes().all(|b| b.is_ascii_digit())
                {
                    let idx = digits.parse::<usize>().map_err(|_| {
                        SqlError::invalid_sql(format!(
                            "Invalid positional column reference '{token}'"
                        ))
                    })?;
                    let visible: Vec<_> = scope
                        .cols
                        .iter()
                        .filter(|c| !c.hidden && !c.qualified_only)
                        .collect();
                    let col = visible.get(idx).ok_or_else(|| {
                        SqlError::column_not_found(format!(
                            "Positional column '{token}' is out of range (relation has {} column{})",
                            visible.len(),
                            if visible.len() == 1 { "" } else { "s" }
                        ))
                    })?;
                    return Ok(UntypedExpr::Column {
                        id: col.id,
                        qualifier: None,
                        name: col.ir_name.clone(),
                    });
                }
                bind_value_untyped(self, &val_span.value)
            }
            ExprKind::TypedString(ts) => bind_typed_string(ts),
            ExprKind::Trim {
                expr,
                trim_where,
                characters,
            } => {
                let func = match trim_where {
                    Some(ast::TrimWhereField::Leading) => ScalarFunc::Ltrim,
                    Some(ast::TrimWhereField::Trailing) => ScalarFunc::Rtrim,
                    Some(ast::TrimWhereField::Both) | None => ScalarFunc::Trim,
                };
                let mut args = vec![self.lower_expr(expr, scope, aliases)?];
                if let Some(chars) = characters {
                    args.push(self.lower_expr(chars, scope, aliases)?);
                }
                Ok(UntypedExpr::ScalarFunction { func, args })
            }
            ExprKind::Position { expr, r#in } => Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::Strpos,
                args: vec![
                    self.lower_expr(r#in, scope, aliases)?,
                    self.lower_expr(expr, scope, aliases)?,
                ],
            }),
            ExprKind::Floor {
                expr: inner,
                field: None,
            }
            | ExprKind::Ceil {
                expr: inner,
                field: None,
            } => {
                let func = if matches!(&expr.kind, ExprKind::Floor { .. }) {
                    ScalarFunc::Floor
                } else {
                    ScalarFunc::Ceil
                };
                Ok(UntypedExpr::ScalarFunction {
                    func,
                    args: vec![self.lower_expr(inner, scope, aliases)?],
                })
            }
            ExprKind::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                let mut args = vec![
                    self.lower_expr(expr, scope, aliases)?,
                    match substring_from {
                        Some(v) => self.lower_expr(v, scope, aliases)?,
                        None => UntypedExpr::Literal(ScalarValue::Int64(1)),
                    },
                ];
                if let Some(n) = substring_for {
                    args.push(self.lower_expr(n, scope, aliases)?);
                }
                Ok(UntypedExpr::ScalarFunction {
                    func: ScalarFunc::Substring,
                    args,
                })
            }
            ExprKind::Like {
                expr,
                pattern,
                negated,
                escape_char,
            } => self.lower_like(
                expr,
                pattern,
                escape_char.as_deref(),
                (*negated, false),
                (scope, aliases),
            ),
            ExprKind::ILike {
                expr,
                pattern,
                negated,
                escape_char,
            } => self.lower_like(
                expr,
                pattern,
                escape_char.as_deref(),
                (*negated, true),
                (scope, aliases),
            ),
            ExprKind::BinaryOp { left, op, right } => {
                self.lower_binary_op(left, op, right, scope, aliases)
            }
            ExprKind::IsDistinctFrom(left, right) | ExprKind::IsNotDistinctFrom(left, right) => {
                let op = if matches!(&expr.kind, ExprKind::IsDistinctFrom(..)) {
                    BinaryOp::IsDistinctFrom
                } else {
                    BinaryOp::IsNotDistinctFrom
                };
                Ok(UntypedExpr::BinaryExpr {
                    left: Box::new(self.lower_expr(left, scope, aliases)?),
                    op,
                    right: Box::new(self.lower_expr(right, scope, aliases)?),
                })
            }
            ExprKind::CompoundFieldAccess { root, access_chain } => {
                self.lower_compound_field_access(root, access_chain, scope, aliases)
            }
            ExprKind::UnaryOp { op, expr: inner } => self.lower_unary_op(op, inner, scope, aliases),
            ExprKind::Cast {
                expr: inner,
                data_type,
                kind: ast::CastKind::Cast | ast::CastKind::DoubleColon,
                ..
            } => {
                let bound_type = bind_data_type(data_type)?;
                let bound_expr = self.lower_expr(inner, scope, aliases)?;
                Ok(UntypedExpr::Cast {
                    expr: Box::new(bound_expr),
                    data_type: bound_type,
                })
            }
            ExprKind::Cast {
                expr: inner,
                data_type,
                kind: ast::CastKind::TryCast,
                ..
            } => {
                let bound_type = bind_data_type(data_type)?;
                let bound_expr = self.lower_expr(inner, scope, aliases)?;
                Ok(UntypedExpr::TryCast {
                    expr: Box::new(bound_expr),
                    data_type: bound_type,
                })
            }
            ExprKind::AtTimeZone {
                timestamp,
                time_zone,
            } => {
                // Collect consecutive left-associated `AT TIME ZONE` hops across explicit
                // parentheses so `(ts AT TIME ZONE a) AT TIME ZONE b` evaluates identically to
                // `ts AT TIME ZONE a AT TIME ZONE b`.
                //
                // A single hop converts `UTC -> tz`. Chains of 2+ hops follow left-associative
                // alternating `naive <-> timestamptz` semantics: each `[src, dst]` pair folds to
                // `CONVERT_TIMEZONE(src, dst, acc)`, and a trailing odd hop `[src]` converts the
                // preceding wall-clock timestamp `src -> UTC`.
                let mut zones = vec![time_zone.as_ref()];
                let mut base = timestamp.as_ref();
                loop {
                    match &base.kind {
                        ExprKind::Nested(inner) => base = inner.as_ref(),
                        ExprKind::AtTimeZone {
                            timestamp: next_ts,
                            time_zone: next_tz,
                        } => {
                            zones.push(next_tz.as_ref());
                            base = next_ts.as_ref();
                        }
                        _ => break,
                    }
                }
                zones.reverse();
                let mut acc = self.lower_expr(base, scope, aliases)?;
                if let [dst] = zones.as_slice() {
                    return Ok(UntypedExpr::ScalarFunction {
                        func: ScalarFunc::ConvertTimezone,
                        args: vec![self.lower_expr(dst, scope, aliases)?, acc],
                    });
                }
                for pair in zones.chunks(2) {
                    acc = match pair {
                        [src, dst] => UntypedExpr::ScalarFunction {
                            func: ScalarFunc::ConvertTimezone,
                            args: vec![
                                self.lower_expr(src, scope, aliases)?,
                                self.lower_expr(dst, scope, aliases)?,
                                acc,
                            ],
                        },
                        [src] => UntypedExpr::ScalarFunction {
                            func: ScalarFunc::ConvertTimezone,
                            args: vec![
                                self.lower_expr(src, scope, aliases)?,
                                UntypedExpr::Literal(ScalarValue::Utf8("UTC".to_owned())),
                                acc,
                            ],
                        },
                        _ => unreachable!("chunks(2) yields 1 or 2 items"),
                    };
                }
                Ok(acc)
            }
            ExprKind::IsNull(inner) => Ok(UntypedExpr::IsNull(Box::new(
                self.lower_expr(inner, scope, aliases)?,
            ))),
            ExprKind::IsNotNull(inner) => Ok(UntypedExpr::IsNotNull(Box::new(
                self.lower_expr(inner, scope, aliases)?,
            ))),
            ExprKind::Between {
                expr: inner,
                negated,
                low,
                high,
            } => Ok(UntypedExpr::Between {
                expr: Box::new(self.lower_expr(inner, scope, aliases)?),
                negated: *negated,
                low: Box::new(self.lower_expr(low, scope, aliases)?),
                high: Box::new(self.lower_expr(high, scope, aliases)?),
            }),
            ExprKind::In {
                expr: inner,
                target,
                negated,
                ..
            } => self.lower_in(inner, target, *negated, scope, aliases),
            ExprKind::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                let op = operand
                    .as_ref()
                    .map(|o| self.lower_type_operand(o, scope, aliases).map(Box::new))
                    .transpose()?;
                let mut when_then = Vec::with_capacity(conditions.len());
                for cw in conditions {
                    when_then.push((
                        self.lower_type_operand(&cw.condition, scope, aliases)?,
                        self.lower_type_operand(&cw.result, scope, aliases)?,
                    ));
                }
                let el = else_result
                    .as_ref()
                    .map(|e| self.lower_type_operand(e, scope, aliases).map(Box::new))
                    .transpose()?;
                Ok(UntypedExpr::Case {
                    operand: op,
                    when_then,
                    else_expr: el,
                })
            }
            ExprKind::Extract { field, expr, .. } => {
                self.lower_extract(field, expr, scope, aliases)
            }
            ExprKind::Array(array) => Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::MakeArray,
                args: array
                    .iter()
                    .map(|element| self.lower_expr(element, scope, aliases))
                    .collect::<Result<_, _>>()?,
            }),
            ExprKind::Function(func) => self.lower_function(func, scope, aliases),
            _ => Err(exn::Exn::new(SqlError::invalid_sql(
                "Unsupported SQL expression",
            ))),
        }
    }

    fn lower_binary_op(
        &self,
        left: &SqlExpr,
        op: &BinaryOperator,
        right: &SqlExpr,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        if matches!(op, BinaryOperator::Plus | BinaryOperator::Minus) {
            return self
                .lower_additive(left, op, right, scope, aliases)?
                .into_expr();
        }
        match op {
            BinaryOperator::PGRegexMatch
            | BinaryOperator::PGRegexIMatch
            | BinaryOperator::PGRegexNotMatch
            | BinaryOperator::PGRegexNotIMatch => {
                let mut args = vec![
                    self.lower_expr(left, scope, aliases)?,
                    self.lower_expr(right, scope, aliases)?,
                ];
                if matches!(
                    op,
                    BinaryOperator::PGRegexIMatch | BinaryOperator::PGRegexNotIMatch
                ) {
                    args.push(UntypedExpr::Literal(ScalarValue::Utf8("i".into())));
                }
                Ok(maybe_negate(
                    UntypedExpr::ScalarFunction {
                        func: ScalarFunc::RegexpMatches,
                        args,
                    },
                    matches!(
                        op,
                        BinaryOperator::PGRegexNotMatch | BinaryOperator::PGRegexNotIMatch
                    ),
                ))
            }
            BinaryOperator::StringConcat => Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::ConcatStrict,
                args: vec![
                    self.lower_type_operand(left, scope, aliases)?,
                    self.lower_type_operand(right, scope, aliases)?,
                ],
            }),
            _ => {
                let l = self.lower_type_operand(left, scope, aliases)?;
                let r = self.lower_type_operand(right, scope, aliases)?;
                let bop = match op {
                    BinaryOperator::Multiply => BinaryOp::Mul,
                    BinaryOperator::Divide => BinaryOp::Div,
                    BinaryOperator::IntegerDivide => BinaryOp::IntDiv,
                    BinaryOperator::Modulo => BinaryOp::Mod,
                    BinaryOperator::BitwiseAnd => BinaryOp::BitAnd,
                    BinaryOperator::BitwiseOr => BinaryOp::BitOr,
                    BinaryOperator::BitwiseXor => BinaryOp::BitXor,
                    BinaryOperator::PGBitwiseShiftLeft => BinaryOp::ShiftLeft,
                    BinaryOperator::PGBitwiseShiftRight => BinaryOp::ShiftRight,
                    BinaryOperator::Eq => BinaryOp::Eq,
                    BinaryOperator::NotEq => BinaryOp::NotEq,
                    BinaryOperator::Lt => BinaryOp::Lt,
                    BinaryOperator::LtEq => BinaryOp::LtEq,
                    BinaryOperator::Gt => BinaryOp::Gt,
                    BinaryOperator::GtEq => BinaryOp::GtEq,
                    BinaryOperator::And => BinaryOp::And,
                    BinaryOperator::Or => BinaryOp::Or,
                    other => {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "Unsupported binary operator: {other:?}"
                        )));
                    }
                };
                Ok(UntypedExpr::BinaryExpr {
                    left: Box::new(l),
                    op: bop,
                    right: Box::new(r),
                })
            }
        }
    }

    fn lower_compound_field_access(
        &self,
        root: &SqlExpr,
        access_chain: &[ast::Subscript],
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let mut cur = self.lower_expr(root, scope, aliases)?;
        for access in access_chain {
            match access {
                ast::Subscript::Index { index } => {
                    let idx_expr = self.lower_expr(index, scope, aliases)?;
                    let func = match &idx_expr {
                        UntypedExpr::Literal(ScalarValue::Utf8(_)) => ScalarFunc::VariantGetField,
                        _ => ScalarFunc::ArrayElement,
                    };
                    cur = UntypedExpr::ScalarFunction {
                        func,
                        args: vec![cur, idx_expr],
                    };
                }
                ast::Subscript::Slice {
                    lower_bound,
                    upper_bound,
                    stride: None,
                } => {
                    let bound = |e: &Option<Box<SqlExpr>>, default| {
                        e.as_ref()
                            .map(|e| self.lower_expr(e, scope, aliases))
                            .transpose()
                            .map(|x| x.unwrap_or(UntypedExpr::Literal(ScalarValue::Int64(default))))
                    };
                    cur = UntypedExpr::ScalarFunction {
                        func: ScalarFunc::ArraySlice,
                        args: vec![cur, bound(lower_bound, 1)?, bound(upper_bound, i64::MAX)?],
                    };
                }
                ast::Subscript::Slice {
                    stride: Some(_), ..
                } => {
                    exn::bail!(SqlError::invalid_sql(
                        "Unsupported subscript/access expression"
                    ));
                }
            }
        }
        Ok(cur)
    }
}

/// Binder-local pair of a typed expression and its target output column name.
#[derive(Clone, Debug)]
pub(crate) struct NamedExpr {
    pub(crate) expr: Expr,
    pub(crate) name: String,
    pub(crate) aliased: bool,
    pub(crate) span: Option<goose_parser::SourceSpan>,
}

impl NamedExpr {
    pub(crate) fn at(mut self, span: Option<goose_parser::SourceSpan>) -> Self {
        self.span = span;
        self
    }

    pub(crate) fn aliased(expr: Expr, name: impl Into<String>) -> Self {
        Self {
            expr,
            name: name.into(),
            aliased: true,
            span: None,
        }
    }

    pub(crate) fn with_name(expr: Expr, name: impl Into<String>) -> Self {
        let name = name.into();
        let aliased = expr.output_name() != name;
        Self {
            expr,
            name,
            aliased,
            span: None,
        }
    }

    pub(crate) fn unnamed(expr: Expr) -> Self {
        let name = expr.output_name();
        Self {
            expr,
            name,
            aliased: false,
            span: None,
        }
    }
}

pub(crate) fn ensure_arity_untyped(
    name: &str,
    args: &[UntypedExpr],
    expected: usize,
) -> exn::Result<(), SqlError> {
    if args.len() != expected {
        exn::bail!(SqlError::signature(format!(
            "Function {name} expects {expected} arguments, got {}",
            args.len()
        )));
    }
    Ok(())
}

pub(crate) fn object_name_str(name: &ObjectName) -> String {
    name.0
        .iter()
        .map(|id| id.value.as_str())
        .collect::<Vec<_>>()
        .join(".")
}
