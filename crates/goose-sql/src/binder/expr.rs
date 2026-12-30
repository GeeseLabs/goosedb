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

pub(super) mod display;
pub(super) mod function;
mod interval;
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
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::parse_date32;
pub(in crate::binder) use interval::unit_name;
use stacksafe::stacksafe;

use super::SqlBinder;
use super::scope::BindScope;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::BinaryOperator;
use crate::syntax::ast::DateTimeField;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::InTarget;
use crate::syntax::ast::ObjectName;
use crate::syntax::ast::UnaryOperator;
use crate::syntax::ast::Value;

/// SELECT-list aliases visible to later clauses, recording whether local aliases shadow outer
/// correlated columns (`HAVING`/`QUALIFY`) or act only as a fallback after outer scopes (`WHERE`).
#[derive(Clone, Default)]
pub(super) struct SelectAliases {
    entries: Vec<(String, Expr)>,
    shadow_outer: bool,
}

impl SelectAliases {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn push(&mut self, entry: (String, Expr)) {
        self.entries.push(entry);
    }

    pub(super) fn iter(&self) -> std::slice::Iter<'_, (String, Expr)> {
        self.entries.iter()
    }

    pub(super) fn shadow_outer(&self) -> bool {
        self.shadow_outer
    }

    pub(super) fn set_shadow_outer(&mut self, shadow_outer: bool) {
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
pub(in crate::binder) struct SelectSpecials {
    pub(in crate::binder) groupings: HashMap<ColumnId, Vec<Expr>>,
    pub(in crate::binder) windows: HashMap<ColumnId, (String, WindowExpr)>,
}

impl SelectSpecials {
    pub(in crate::binder) fn grouping_display_name(args: &[Expr]) -> String {
        format!(
            "GROUPING({})",
            args.iter()
                .map(Expr::output_name)
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    pub(in crate::binder) fn append_fields(&self, schema: &mut Schema) {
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

    pub(in crate::binder) fn untyped_contains_window(&self, expr: &UntypedExpr) -> bool {
        if self.windows.is_empty() {
            return false;
        }
        expr.any_expr(
            &mut |e| matches!(e, UntypedExpr::Column { id, .. } if self.windows.contains_key(id)),
        )
    }

    pub(in crate::binder) fn untyped_contains_special(&self, expr: &UntypedExpr) -> bool {
        if self.groupings.is_empty() && self.windows.is_empty() {
            return false;
        }
        expr.any_expr(&mut |e| {
            matches!(
                e,
                UntypedExpr::Column { id, .. }
                    if self.groupings.contains_key(id) || self.windows.contains_key(id)
            )
        })
    }

    pub(in crate::binder) fn contains_window(&self, expr: &Expr) -> bool {
        if self.windows.is_empty() {
            return false;
        }
        expr.any_expr(
            &mut |e| matches!(e, Expr::Column { id, .. } if self.windows.contains_key(id)),
        )
    }

    pub(in crate::binder) fn contains_grouping(&self, expr: &Expr) -> bool {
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

    pub(in crate::binder) fn contains_aggregate(&self, expr: &Expr) -> bool {
        expr.any_expr(&mut |e| match e {
            Expr::Aggregate { .. } => true,
            Expr::Column { id, .. } => self
                .windows
                .get(id)
                .is_some_and(|(_, w)| w.expressions().any(Expr::contains_aggregate)),
            _ => false,
        })
    }

    pub(in crate::binder) fn try_map_window_exprs<E>(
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

    pub(in crate::binder) fn contains_unnest(&self, expr: &Expr) -> bool {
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
    pub(in crate::binder) fn schema_with_specials(&self, base: &Schema) -> Schema {
        let specials = self.specials.borrow();
        if specials.groupings.is_empty() && specials.windows.is_empty() {
            return base.clone();
        }
        let mut schema = base.clone();
        specials.append_fields(&mut schema);
        schema
    }

    pub(in crate::binder) fn contains_window(&self, expr: &Expr) -> bool {
        self.specials.borrow().contains_window(expr)
    }

    pub(in crate::binder) fn contains_grouping(&self, expr: &Expr) -> bool {
        self.specials.borrow().contains_grouping(expr)
    }

    pub(in crate::binder) fn contains_aggregate(&self, expr: &Expr) -> bool {
        self.specials.borrow().contains_aggregate(expr)
    }

    /// Two-phase SQL expression binding: lowers SQL AST into [`UntypedExpr`], then runs
    /// `goose_function::type_check` to resolve types, insert explicit casts, and stamp O(1)
    /// `Expr::get_type()`.
    pub(super) fn bind_expr(
        &self,
        expr: &SqlExpr,
        scope: &BindScope,
    ) -> exn::Result<Expr, SqlError> {
        self.bind_expr_with_aliases(expr, scope, &SelectAliases::new())
    }

    pub(super) fn bind_expr_with_aliases(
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
    fn lower_expr(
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
            | UntypedExpr::OuterColumn { .. } => inner,
            _ => UntypedExpr::Located {
                expr: Box::new(inner),
                span: crate::syntax::from_parser_span(span),
            },
        })
    }

    fn lower_type_operand(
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
                span: crate::syntax::from_parser_span(span),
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

    fn lower_like(
        &self,
        expr: &SqlExpr,
        pattern: &SqlExpr,
        escape_char: Option<&SqlExpr>,
        (negated, case_insensitive): (bool, bool),
        (scope, aliases): (&BindScope, &SelectAliases),
    ) -> exn::Result<UntypedExpr, SqlError> {
        let mut value = self.lower_expr(expr, scope, aliases)?;
        let mut pattern = self.lower_expr(pattern, scope, aliases)?;
        let mut escape = escape_char
            .map(|esc| self.lower_expr(esc, scope, aliases))
            .transpose()?;
        if case_insensitive {
            // Without a literal sigma, wildcards treat both forms alike. Keep
            // LIKE(LOWER(column), ...) recognizable for scan pushdown.
            let normalize_sigma = match &pattern {
                UntypedExpr::Literal(ScalarValue::Utf8(s)) => s.contains(['Σ', 'σ', 'ς']),
                _ => true,
            };
            if let Some(esc) = escape.take() {
                let (quoted, token) = ilike_pattern(pattern, esc);
                pattern = quoted;
                escape = Some(token);
            }
            value = ilike_fold(value, normalize_sigma);
            pattern = ilike_fold(pattern, normalize_sigma);
        }
        let mut args = vec![value, pattern];
        args.extend(escape);
        Ok(maybe_negate(
            UntypedExpr::ScalarFunction {
                func: ScalarFunc::Like,
                args,
            },
            negated,
        ))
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

    fn lower_unary_op(
        &self,
        op: &UnaryOperator,
        inner: &SqlExpr,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let bound = self.lower_expr(inner, scope, aliases)?;
        match op {
            UnaryOperator::Not => Ok(UntypedExpr::UnaryExpr {
                op: UnaryOp::Not,
                expr: Box::new(bound),
            }),
            UnaryOperator::BitwiseNot => Ok(UntypedExpr::UnaryExpr {
                op: UnaryOp::BitNot,
                expr: Box::new(bound),
            }),
            UnaryOperator::Plus => Ok(bound),
            UnaryOperator::Minus => fold_unary_minus(inner, bound),
        }
    }

    fn lower_in(
        &self,
        inner: &SqlExpr,
        target: &InTarget,
        negated: bool,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        if let InTarget::Subquery(q) | InTarget::Quantified(_, q) = target {
            // ALL is the negation of ANY with the complementary comparison.
            let comparison = match target {
                InTarget::Quantified(op, _) => match (op, negated) {
                    (BinaryOperator::Eq, false) | (BinaryOperator::NotEq, true) => BinaryOp::Eq,
                    (BinaryOperator::NotEq, false) | (BinaryOperator::Eq, true) => BinaryOp::NotEq,
                    (BinaryOperator::Lt, false) | (BinaryOperator::GtEq, true) => BinaryOp::Lt,
                    (BinaryOperator::LtEq, false) | (BinaryOperator::Gt, true) => BinaryOp::LtEq,
                    (BinaryOperator::Gt, false) | (BinaryOperator::LtEq, true) => BinaryOp::Gt,
                    (BinaryOperator::GtEq, false) | (BinaryOperator::Lt, true) => BinaryOp::GtEq,
                    _ => exn::bail!(SqlError::invalid_sql("Invalid quantified comparison")),
                },
                _ => BinaryOp::Eq,
            };
            return Ok(UntypedExpr::InSubquery {
                comparison,
                expr: Box::new(self.lower_expr(inner, scope, aliases)?),
                subquery: self.bind_expression_query(q, scope, true)?,
                negated,
            });
        }
        if let InTarget::QuantifiedArray(op, array_expr) = target {
            let op_str = match op {
                BinaryOperator::Eq => "=",
                BinaryOperator::NotEq => "<>",
                BinaryOperator::Lt => "<",
                BinaryOperator::LtEq => "<=",
                BinaryOperator::Gt => ">",
                BinaryOperator::GtEq => ">=",
                _ => exn::bail!(SqlError::invalid_sql("Invalid quantified comparison")),
            };
            let lhs = self.lower_expr(inner, scope, aliases)?;
            let arr = self.lower_expr(array_expr, scope, aliases)?;
            return Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::QuantifiedArray,
                args: vec![
                    lhs,
                    arr,
                    UntypedExpr::Literal(ScalarValue::Utf8(op_str.to_owned())),
                    UntypedExpr::Literal(ScalarValue::Utf8(
                        if negated { "ALL" } else { "ANY" }.to_owned(),
                    )),
                ],
            });
        }
        let InTarget::List(items) = target else {
            exn::bail!(SqlError::invalid_sql(
                "Only IN (list) is currently supported"
            ));
        };
        if let ExprKind::Tuple(keys) = &inner.kind {
            let keys = keys
                .iter()
                .map(|k| self.lower_type_operand(k, scope, aliases))
                .collect::<Result<Vec<_>, _>>()?;
            let mut rows = Vec::with_capacity(items.len());
            for item in items {
                let ExprKind::Tuple(row) = &item.kind else {
                    exn::bail!(SqlError::invalid_sql("Expected a row in tuple IN"));
                };
                if row.len() != keys.len() || row.is_empty() {
                    exn::bail!(SqlError::invalid_sql("Tuple IN arity mismatch"));
                }
                let lowered_row = row
                    .iter()
                    .map(|v| self.lower_type_operand(v, scope, aliases))
                    .collect::<Result<Vec<_>, _>>()?;
                rows.push(lowered_row);
            }
            if rows.is_empty() {
                return Ok(maybe_negate(
                    UntypedExpr::Literal(ScalarValue::Boolean(false)),
                    negated,
                ));
            }
            if let [single_key] = keys.as_slice() {
                let list = rows
                    .into_iter()
                    .map(|mut r| r.pop().expect("arity 1 verified above"))
                    .collect();
                return Ok(UntypedExpr::InList {
                    expr: Box::new(single_key.clone()),
                    list,
                    negated,
                });
            }
            if rows.len() > 1 && keys.iter().any(untyped_is_volatile) {
                let schema = self.schema_with_specials(&scope.schema());
                let result = lower_volatile_tuple_in(keys, rows, &schema)?;
                return Ok(maybe_negate(result, negated));
            }
            let mut disjunction: Option<UntypedExpr> = None;
            for row in rows {
                let conjunction = keys
                    .iter()
                    .zip(row)
                    .map(|(k, v)| UntypedExpr::BinaryExpr {
                        left: Box::new(k.clone()),
                        op: BinaryOp::Eq,
                        right: Box::new(v),
                    })
                    .reduce(|a, b| UntypedExpr::BinaryExpr {
                        left: Box::new(a),
                        op: BinaryOp::And,
                        right: Box::new(b),
                    })
                    .expect("non-empty row verified above");
                disjunction = Some(match disjunction {
                    Some(prev) => UntypedExpr::BinaryExpr {
                        left: Box::new(prev),
                        op: BinaryOp::Or,
                        right: Box::new(conjunction),
                    },
                    None => conjunction,
                });
            }
            let result = disjunction.unwrap_or(UntypedExpr::Literal(ScalarValue::Boolean(false)));
            return Ok(maybe_negate(result, negated));
        }
        let mut list = Vec::with_capacity(items.len());
        for item in items {
            list.push(self.lower_type_operand(item, scope, aliases)?);
        }
        let lhs = self.lower_type_operand(inner, scope, aliases)?;
        Ok(UntypedExpr::InList {
            expr: Box::new(lhs),
            list,
            negated,
        })
    }

    fn lower_extract(
        &self,
        field: &DateTimeField,
        expr: &SqlExpr,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let value = self.lower_expr(expr, scope, aliases)?;
        let special = match field {
            DateTimeField::Year => Some(ScalarFunc::ExtractYear),
            DateTimeField::Month => Some(ScalarFunc::ExtractMonth),
            DateTimeField::Day => Some(ScalarFunc::ExtractDay),
            DateTimeField::Epoch => Some(ScalarFunc::ExtractEpoch),
            _ => None,
        };
        if let Some(func) = special {
            return Ok(UntypedExpr::ScalarFunction {
                func,
                args: vec![value],
            });
        }
        let part = match field {
            DateTimeField::Quarter => "quarter",
            DateTimeField::Week | DateTimeField::IsoWeek => "week",
            DateTimeField::Doy => "doy",
            DateTimeField::Dow => "dow",
            DateTimeField::Isodow => "isodow",
            DateTimeField::Hour => "hour",
            DateTimeField::Minute => "minute",
            DateTimeField::Second => "second",
            DateTimeField::Millisecond => "millisecond",
            DateTimeField::Microsecond => "microsecond",
            DateTimeField::Year
            | DateTimeField::Month
            | DateTimeField::Day
            | DateTimeField::Epoch => unreachable!("handled above"),
        };
        Ok(UntypedExpr::ScalarFunction {
            func: ScalarFunc::DatePart,
            args: vec![UntypedExpr::Literal(ScalarValue::Utf8(part.into())), value],
        })
    }
}

fn text(value: &str) -> UntypedExpr {
    UntypedExpr::Literal(ScalarValue::Utf8(value.into()))
}

// Wildcards count characters after LOWER, including any expansions. Normalize
// final sigma because the pattern and input can have different word boundaries.
fn ilike_fold(value: UntypedExpr, normalize_sigma: bool) -> UntypedExpr {
    let lower = UntypedExpr::ScalarFunction {
        func: ScalarFunc::Lower,
        args: vec![value],
    };
    if !normalize_sigma {
        return lower;
    }
    UntypedExpr::ScalarFunction {
        func: ScalarFunc::Replace,
        args: vec![lower, text("ς"), text("σ")],
    }
}

// Re-quote escape pairs before folding so an ordinary letter cannot turn
// into an escape. A trailing escape stays unpaired for LIKE to diagnose.
fn ilike_pattern(pattern: UntypedExpr, escape: UntypedExpr) -> (UntypedExpr, UntypedExpr) {
    if let UntypedExpr::Literal(ScalarValue::Utf8(token)) = &escape
        && token.chars().all(|c| !c.is_alphabetic())
    {
        return (pattern, escape);
    }
    let rewrite = |input, regex, replacement| UntypedExpr::ScalarFunction {
        func: ScalarFunc::RegexpReplace,
        args: vec![input, regex, text(replacement), text("g")],
    };
    // Quote the user-supplied character in the matcher. With an empty
    // escape only literal backslashes need quoting.
    let quoted = rewrite(escape.clone(), text(r"([\\.^$|?*+(){}\[\]])"), r"\\$1");
    let pairs = rewrite(quoted, text("(?s)^(.+)$"), "(?s)$1(.?)|");
    let matcher = UntypedExpr::ScalarFunction {
        func: ScalarFunc::ConcatStrict,
        args: vec![pairs, text(r"(\\)")],
    };
    let pattern = rewrite(pattern, matcher, r"\\$1$2");
    // Preserve invalid multi-character tokens for LIKE's length check.
    let token = rewrite(escape, text("(?s)^.?$"), r"\\");
    (pattern, token)
}

fn untyped_is_volatile(expr: &UntypedExpr) -> bool {
    expr.any_expr(&mut |node| match node {
        UntypedExpr::ScalarFunction { func, .. } => {
            func.volatility() == goose_ir::Volatility::Volatile
        }
        UntypedExpr::ScalarSubquery(plan)
        | UntypedExpr::Exists { subquery: plan, .. }
        | UntypedExpr::InSubquery { subquery: plan, .. } => {
            plan.volatility() == goose_ir::Volatility::Volatile
        }
        _ => false,
    })
}

/// Evaluates volatile LHS tuple keys once per row via single-operand `CASE MAKE_ARRAY(k)`
/// dispatch while preserving SQL three-valued equality across all list tuples.
fn lower_volatile_tuple_in(
    keys: Vec<UntypedExpr>,
    rows: Vec<Vec<UntypedExpr>>,
    schema: &Schema,
) -> exn::Result<UntypedExpr, SqlError> {
    let num_rows = rows.len();
    let num_cols = keys.len();
    let mut cols: Vec<Vec<UntypedExpr>> = (0..num_cols)
        .map(|_| Vec::with_capacity(num_rows))
        .collect();
    for row in rows {
        for (c, v) in row.into_iter().enumerate() {
            cols[c].push(v);
        }
    }

    let and_opt = |a: Option<UntypedExpr>, b: UntypedExpr| -> UntypedExpr {
        match a {
            Some(prev) => UntypedExpr::BinaryExpr {
                left: Box::new(prev),
                op: BinaryOp::And,
                right: Box::new(b),
            },
            None => b,
        }
    };
    let disjoin = |terms: Vec<UntypedExpr>| -> UntypedExpr {
        terms
            .into_iter()
            .reduce(|a, b| UntypedExpr::BinaryExpr {
                left: Box::new(a),
                op: BinaryOp::Or,
                right: Box::new(b),
            })
            .unwrap_or(UntypedExpr::Literal(ScalarValue::Boolean(false)))
    };

    let mut residuals: Vec<Option<UntypedExpr>> = vec![None; num_rows];
    let mut volatile_cols: Vec<(UntypedExpr, Vec<UntypedExpr>, DataType)> = Vec::new();
    for (k, col_vals) in keys.into_iter().zip(cols) {
        if !untyped_is_volatile(&k) {
            for (r, v) in residuals.iter_mut().zip(col_vals) {
                let cmp = UntypedExpr::BinaryExpr {
                    left: Box::new(k.clone()),
                    op: BinaryOp::Eq,
                    right: Box::new(v),
                };
                *r = Some(and_opt(r.take(), cmp));
            }
            continue;
        }
        // Validate every pairwise comparison first so diagnostics match standard tuple IN, then
        // coerce the column to a uniform comparison type via `InList`.
        for v in &col_vals {
            let pair = UntypedExpr::BinaryExpr {
                left: Box::new(k.clone()),
                op: BinaryOp::Eq,
                right: Box::new(v.clone()),
            };
            goose_function::type_check(pair, schema).map_err(SqlError::from_function)?;
        }
        let checked = goose_function::type_check(
            UntypedExpr::InList {
                expr: Box::new(k),
                list: col_vals,
                negated: false,
            },
            schema,
        )
        .map_err(SqlError::from_function)?;
        let Expr::InList {
            ref expr, ref list, ..
        } = checked
        else {
            unreachable!("type_check on InList returns Expr::InList")
        };
        let common_ty = expr.get_type();
        let untyped_k = UntypedExpr::from((**expr).clone());
        let untyped_vals = list.iter().cloned().map(UntypedExpr::from).collect();
        volatile_cols.push((untyped_k, untyped_vals, common_ty));
    }

    let base_residuals: Vec<UntypedExpr> = residuals
        .into_iter()
        .map(|r| r.unwrap_or(UntypedExpr::Literal(ScalarValue::Boolean(true))))
        .collect();

    fn build_case(
        vol_cols: &[(UntypedExpr, Vec<UntypedExpr>, DataType)],
        cur_residuals: Vec<UntypedExpr>,
        disjoin: &dyn Fn(Vec<UntypedExpr>) -> UntypedExpr,
    ) -> UntypedExpr {
        let Some(((k, vals, common_ty), rest)) = vol_cols.split_first() else {
            return disjoin(cur_residuals);
        };
        let wrap_arr = |e: UntypedExpr| UntypedExpr::ScalarFunction {
            func: ScalarFunc::MakeArray,
            args: vec![e],
        };
        let typed_null = || UntypedExpr::Literal(ScalarValue::Null(common_ty.clone()));
        let bool_null = || UntypedExpr::Literal(ScalarValue::Null(DataType::Boolean));

        let finish = |next_res: Vec<UntypedExpr>| build_case(rest, next_res, disjoin);

        // Arm 0: `k IS NULL` -> `MAKE_ARRAY(k) = MAKE_ARRAY(NULL)`.
        let null_arm_res: Vec<UntypedExpr> = vals
            .iter()
            .zip(&cur_residuals)
            .map(|(v, r)| UntypedExpr::BinaryExpr {
                left: Box::new(UntypedExpr::BinaryExpr {
                    left: Box::new(typed_null()),
                    op: BinaryOp::Eq,
                    right: Box::new(v.clone()),
                }),
                op: BinaryOp::And,
                right: Box::new(r.clone()),
            })
            .collect();
        let mut when_then = vec![(wrap_arr(typed_null()), finish(null_arm_res))];

        // Arms `1..`: `k` matches non-null `vals[j]`.
        for (j, vj) in vals.iter().enumerate() {
            if matches!(vj, UntypedExpr::Literal(sv) if sv.is_null()) {
                continue;
            }
            let when_val = match vj {
                UntypedExpr::Literal(_) => wrap_arr(vj.clone()),
                other => UntypedExpr::Case {
                    operand: None,
                    when_then: vec![(
                        UntypedExpr::IsNotNull(Box::new(other.clone())),
                        wrap_arr(other.clone()),
                    )],
                    else_expr: Some(Box::new(UntypedExpr::Literal(ScalarValue::Null(
                        DataType::Variant,
                    )))),
                },
            };
            let arm_res: Vec<UntypedExpr> = vals
                .iter()
                .zip(&cur_residuals)
                .enumerate()
                .map(|(m, (vm, rm))| {
                    if m == j {
                        rm.clone()
                    } else {
                        UntypedExpr::BinaryExpr {
                            left: Box::new(UntypedExpr::BinaryExpr {
                                left: Box::new(vj.clone()),
                                op: BinaryOp::Eq,
                                right: Box::new(vm.clone()),
                            }),
                            op: BinaryOp::And,
                            right: Box::new(rm.clone()),
                        }
                    }
                })
                .collect();
            when_then.push((when_val, finish(arm_res)));
        }

        // `ELSE`: `k` is non-null and unequal to every non-null `vals[m]`.
        let else_res: Vec<UntypedExpr> = vals
            .iter()
            .zip(&cur_residuals)
            .map(|(vm, rm)| {
                let eq_outcome = match vm {
                    UntypedExpr::Literal(sv) if sv.is_null() => bool_null(),
                    UntypedExpr::Literal(_) => UntypedExpr::Literal(ScalarValue::Boolean(false)),
                    other => UntypedExpr::Case {
                        operand: None,
                        when_then: vec![(
                            UntypedExpr::IsNull(Box::new(other.clone())),
                            bool_null(),
                        )],
                        else_expr: Some(Box::new(UntypedExpr::Literal(ScalarValue::Boolean(
                            false,
                        )))),
                    },
                };
                UntypedExpr::BinaryExpr {
                    left: Box::new(eq_outcome),
                    op: BinaryOp::And,
                    right: Box::new(rm.clone()),
                }
            })
            .collect();

        UntypedExpr::Case {
            operand: Some(Box::new(wrap_arr(k.clone()))),
            when_then,
            else_expr: Some(Box::new(finish(else_res))),
        }
    }

    Ok(build_case(&volatile_cols, base_residuals, &disjoin))
}

fn maybe_negate(expr: UntypedExpr, negated: bool) -> UntypedExpr {
    if negated {
        UntypedExpr::UnaryExpr {
            op: UnaryOp::Not,
            expr: Box::new(expr),
        }
    } else {
        expr
    }
}

fn fold_unary_minus(raw_expr: &SqlExpr, bound: UntypedExpr) -> exn::Result<UntypedExpr, SqlError> {
    if let ExprKind::Value(v) = &raw_expr.kind
        && let Value::Number(s) = &v.value
        && s == "9223372036854775808"
    {
        return Ok(UntypedExpr::Literal(ScalarValue::Int64(i64::MIN)));
    }
    // Fold unary minus directly onto positive numeric literals.
    match bound {
        UntypedExpr::Literal(ScalarValue::Int32(v)) => Ok(UntypedExpr::Literal(
            v.checked_neg()
                .map_or_else(|| ScalarValue::Int64(-(v as i64)), ScalarValue::Int32),
        )),
        UntypedExpr::Literal(ScalarValue::Int64(v)) => v
            .checked_neg()
            .map(|neg| UntypedExpr::Literal(ScalarValue::Int64(neg)))
            .ok_or_else(|| {
                exn::Exn::new(SqlError::overflow("Integer literal overflow on negation"))
            }),
        UntypedExpr::Literal(ScalarValue::Decimal128(v, p, s)) => v
            .checked_neg()
            .map(|neg| UntypedExpr::Literal(ScalarValue::Decimal128(neg, p, s)))
            .ok_or_else(|| {
                exn::Exn::new(SqlError::overflow("Decimal literal overflow on negation"))
            }),
        UntypedExpr::Literal(ScalarValue::Float32(v)) => {
            Ok(UntypedExpr::Literal(ScalarValue::Float32(-v)))
        }
        UntypedExpr::Literal(ScalarValue::Float64(v)) => {
            Ok(UntypedExpr::Literal(ScalarValue::Float64(-v)))
        }
        other => Ok(UntypedExpr::UnaryExpr {
            op: UnaryOp::Neg,
            expr: Box::new(other),
        }),
    }
}

fn bind_typed_string(ts: &ast::TypedString) -> exn::Result<UntypedExpr, SqlError> {
    let invalid_literal = |mut error: SqlError| {
        error.diagnostic = Some(goose_ir::TypeDiagnostic::InvalidLiteral);
        error.with_span(ts.value.span)
    };
    let raw = ts.value.clone().into_string().ok_or_else(|| {
        invalid_literal(SqlError::invalid_sql(
            "Expected a string in a typed literal",
        ))
    })?;
    let value = match ts.data_type.name.as_str() {
        "DATE" => parse_date32(&raw)
            .map(ScalarValue::Date32)
            .map_err(SqlError::from),
        "TIMESTAMP" | "TIMESTAMPTZ" => {
            bind_timestamp_type(&ts.data_type)?;
            goose_function::temporal::parse_timestamp_literal(&raw)
                .map(ScalarValue::TimestampMicros)
                .ok_or_else(|| SqlError::invalid_sql("Invalid UTC timestamp literal"))
        }
        other => Err(
            SqlError::invalid_sql(format!("Unsupported typed string literal: {other}"))
                .with_span(ts.data_type.span),
        ),
    };
    Ok(UntypedExpr::Literal(value.map_err(invalid_literal)?))
}

/// Binder-local pair of a typed expression and its target output column name.
#[derive(Clone, Debug)]
pub(in crate::binder) struct NamedExpr {
    pub(in crate::binder) expr: Expr,
    pub(in crate::binder) name: String,
    pub(in crate::binder) aliased: bool,
    pub(in crate::binder) span: Option<goose_parser::SourceSpan>,
}

impl NamedExpr {
    pub(in crate::binder) fn at(mut self, span: Option<goose_parser::SourceSpan>) -> Self {
        self.span = span;
        self
    }

    pub(in crate::binder) fn aliased(expr: Expr, name: impl Into<String>) -> Self {
        Self {
            expr,
            name: name.into(),
            aliased: true,
            span: None,
        }
    }

    pub(in crate::binder) fn with_name(expr: Expr, name: impl Into<String>) -> Self {
        let name = name.into();
        let aliased = expr.output_name() != name;
        Self {
            expr,
            name,
            aliased,
            span: None,
        }
    }

    pub(in crate::binder) fn unnamed(expr: Expr) -> Self {
        let name = expr.output_name();
        Self {
            expr,
            name,
            aliased: false,
            span: None,
        }
    }
}

pub(super) fn ensure_arity_untyped(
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

pub(super) fn object_name_str(name: &ObjectName) -> String {
    name.0
        .iter()
        .map(|id| id.value.as_str())
        .collect::<Vec<_>>()
        .join(".")
}

fn bind_value_untyped(binder: &SqlBinder<'_>, val: &Value) -> exn::Result<UntypedExpr, SqlError> {
    match val {
        Value::Number(s) => {
            if !s.contains(['e', 'E']) && (s.contains('.') || s.parse::<i64>().is_err()) {
                let (a, b) = s.split_once('.').unwrap_or((s.as_str(), ""));
                let p = u8::try_from((a.trim_start_matches('0').len() + b.len()).max(1))
                    .map_err(|_| SqlError::invalid_sql("Decimal literal too wide"))?;
                let scale = i8::try_from(b.len())
                    .map_err(|_| SqlError::invalid_sql("Decimal scale exceeds 38"))?;
                Ok(UntypedExpr::Literal(
                    goose_ir::decimal::parse(s, p, scale).map_err(SqlError::from)?,
                ))
            } else if s.contains(['e', 'E']) {
                let v = s.parse::<f64>().map_err(|e| {
                    SqlError::invalid_sql(format!("Invalid float literal '{s}': {e}"))
                })?;
                // Parsing saturates an out-of-range exponent to infinity.
                if !v.is_finite() {
                    exn::bail!(SqlError::overflow(format!(
                        "Float literal '{s}' is out of range for DOUBLE"
                    )));
                }
                Ok(UntypedExpr::Literal(ScalarValue::Float64(v)))
            } else {
                let v = s.parse::<i64>().map_err(|e| {
                    SqlError::invalid_sql(format!("Invalid integer literal '{s}': {e}"))
                })?;
                Ok(UntypedExpr::Literal(ScalarValue::Int64(v)))
            }
        }
        Value::String(s) => Ok(UntypedExpr::Literal(ScalarValue::Utf8(s.clone()))),
        Value::HexStringLiteral(s) => Ok(UntypedExpr::Literal(ScalarValue::Binary(
            goose_ir::types::decode_hex(s).map_err(|e| SqlError::invalid_sql(e.to_string()))?,
        ))),
        Value::Boolean(b) => Ok(UntypedExpr::Literal(ScalarValue::Boolean(*b))),
        Value::Null => Ok(UntypedExpr::Literal(ScalarValue::Null(DataType::Null))),
        Value::Placeholder(token) => Ok(UntypedExpr::Literal(binder.parameter(token)?.clone())),
    }
}

fn bind_timestamp_type(dt: &ast::DataType) -> exn::Result<DataType, SqlError> {
    match dt.precision {
        None | Some(6) => Ok(DataType::TimestampMicros),
        Some(p) => Err(SqlError::invalid_sql(format!(
            "{} supports only microsecond precision (6), got {p}",
            dt.name
        ))
        .with_span(dt.span)
        .into()),
    }
}

pub(super) fn bind_data_type(dt: &ast::DataType) -> exn::Result<DataType, SqlError> {
    let name = dt.name.as_str();
    let signed = match name {
        "TINYINT" | "INT1" => Some((DataType::Int8, DataType::UInt8)),
        "SMALLINT" | "INT2" | "INT16" => Some((DataType::Int16, DataType::UInt16)),
        "INT" | "INTEGER" | "INT4" | "INT32" => Some((DataType::Int32, DataType::UInt32)),
        "BIGINT" | "INT8" | "INT64" => Some((DataType::Int64, DataType::UInt64)),
        _ => None,
    };
    if let Some((signed, unsigned)) = signed {
        return Ok(if dt.unsigned { unsigned } else { signed });
    }
    if dt.unsigned {
        return Err(SqlError::invalid_sql(format!("Unsupported SQL type {dt}")).into());
    }
    Ok(match name {
        "BOOL" | "BOOLEAN" => DataType::Boolean,
        "UTINYINT" | "UINT8" => DataType::UInt8,
        "USMALLINT" | "UINT16" => DataType::UInt16,
        "UINT" | "UINTEGER" | "UINT32" => DataType::UInt32,
        "UBIGINT" | "UINT64" => DataType::UInt64,
        "BINARY" | "VARBINARY" | "BYTEA" | "BLOB" => DataType::Binary,
        "FLOAT" => match dt.precision {
            Some(1..=24) => DataType::Float32,
            None | Some(25..=53) => DataType::Float64,
            Some(p) => {
                return Err(SqlError::invalid_sql(format!(
                    "FLOAT precision must be between 1 and 53 bits, got {p}"
                ))
                .with_span(dt.span)
                .into());
            }
        },
        "REAL" | "FLOAT4" | "FLOAT32" => DataType::Float32,
        "DOUBLE" | "DOUBLE PRECISION" | "FLOAT64" | "FLOAT8" => DataType::Float64,
        "DEC" | "DECIMAL" | "NUMERIC" => {
            let p = match dt.precision {
                Some(precision) => precision.try_into().map_err(|_| {
                    SqlError::invalid_sql("Invalid decimal precision").with_span(dt.span)
                })?,
                None => 38,
            };
            let s =
                dt.scale.unwrap_or(0).try_into().map_err(|_| {
                    SqlError::invalid_sql("Invalid decimal scale").with_span(dt.span)
                })?;
            goose_ir::decimal::decimal_type(p, s)
                .map_err(|err| SqlError::from(err).with_span(dt.span))?
        }
        "VARCHAR" | "CHAR" | "CHARACTER" | "CHARACTER VARYING" | "TEXT" | "STRING" => {
            DataType::Utf8
        }
        "DATE" => DataType::Date32,
        "TIMESTAMP" | "TIMESTAMPTZ" => bind_timestamp_type(dt)?,
        "VARIANT" | "JSON" | "JSONB" => DataType::Variant,
        _ => return Err(SqlError::invalid_sql(format!("Unsupported SQL type: {dt}")).into()),
    })
}
