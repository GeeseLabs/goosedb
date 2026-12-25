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

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::Transformed;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::next_column_id;
use goose_ir::transform_expr_up_infallible;

use super::transform::reject_unnest;
use crate::binder::SqlBinder;
use crate::binder::expr::NamedExpr;
use crate::binder::expr::SelectAliases;
use crate::binder::scope::BindScope;
use crate::binder::scope::ScopeCol;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::OrderByKind;
use crate::syntax::ast::SelectItem;
use crate::syntax::ast::Value;

pub(super) enum PlannedOrderKey {
    Slot(usize),
    OutExpr(Expr),
}

pub(super) struct DistinctOnPlan {
    pub(super) keys: Vec<PlannedOrderKey>,
    pub(super) prospective_slot_by_id: HashMap<ColumnId, usize>,
}

pub(super) struct OrderPlan {
    pub(super) keys: Vec<(PlannedOrderKey, bool, bool)>,
    pub(super) prospective_slot_by_id: HashMap<ColumnId, usize>,
    pub(super) visible_len: usize,
}

impl PlannedOrderKey {
    fn resolve_over_output(
        &self,
        out_scope: &BindScope,
        prospective_slot_by_id: &HashMap<ColumnId, usize>,
    ) -> Expr {
        match self {
            Self::Slot(idx) => {
                let c = &out_scope.cols[*idx];
                col_with_id(c.id, None, &c.ir_name, c.data_type.clone())
            }
            Self::OutExpr(expr) => {
                transform_expr_up_infallible(expr.clone(), &mut |e| {
                    if let Expr::Column { id, .. } = &e
                        && let Some(&slot) = prospective_slot_by_id.get(id)
                    {
                        let c = &out_scope.cols[slot];
                        return Transformed::yes(col_with_id(
                            c.id,
                            None,
                            &c.ir_name,
                            c.data_type.clone(),
                        ));
                    }
                    Transformed::no(e)
                })
                .data
            }
        }
    }

    fn canonical_expr(
        &self,
        proj_exprs: &[NamedExpr],
        prospective_slot_by_id: &HashMap<ColumnId, usize>,
    ) -> Expr {
        match self {
            Self::Slot(idx) => proj_exprs[*idx].expr.clone(),
            Self::OutExpr(expr) => {
                transform_expr_up_infallible(expr.clone(), &mut |e| {
                    if let Expr::Column { id, .. } = &e
                        && let Some(&slot) = prospective_slot_by_id.get(id)
                    {
                        return Transformed::yes(proj_exprs[slot].expr.clone());
                    }
                    Transformed::no(e)
                })
                .data
            }
        }
    }
}

impl SqlBinder<'_> {
    pub(super) fn plan_select_order(
        &mut self,
        order_by: Option<&ast::OrderBy>,
        distinct: bool,
        projection_ast: &[SelectItem],
        (from_scope, from_schema): (&BindScope, &Schema),
        aliases: &SelectAliases,
        proj_exprs: &mut Vec<NamedExpr>,
    ) -> exn::Result<OrderPlan, SqlError> {
        let visible_len = proj_exprs.len();
        let mut keys = Vec::new();
        let mut prospective_slot_by_id = HashMap::new();

        if let Some((asc, nulls_first)) = order_by.and_then(order_all_options) {
            keys.extend((0..visible_len).map(|i| (PlannedOrderKey::Slot(i), asc, nulls_first)));
            return Ok(OrderPlan {
                keys,
                prospective_slot_by_id,
                visible_len,
            });
        }

        let Some(ast::OrderBy {
            kind: OrderByKind::Expressions(order_exprs),
            ..
        }) = order_by
        else {
            return Ok(OrderPlan {
                keys,
                prospective_slot_by_id,
                visible_len,
            });
        };

        let has_star = projection_ast.iter().any(|item| {
            matches!(
                item,
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
            )
        });
        let prospective_out_scope = build_prospective_scope(
            proj_exprs,
            from_scope,
            from_schema,
            &mut prospective_slot_by_id,
        );

        for oe in order_exprs {
            let (asc, nulls_first) = parse_sort_options(&oe.options);

            // 1. Positional ordinal (`ORDER BY 1`, `ORDER BY 2`, ...)
            if let Some(pos) = parse_order_ordinal(&oe.expr, visible_len)? {
                keys.push((PlannedOrderKey::Slot(pos), asc, nulls_first));
                continue;
            }

            // 2. Unambiguous bare SELECT output alias/column name takes precedence over pre-alias
            //    input expressions (e.g. `SELECT a AS x, -a AS a ORDER BY a`).
            if matches!(&oe.expr.kind, ExprKind::Identifier(_))
                && let Some(bound) =
                    self.bind_order_output(&oe.expr, (&prospective_out_scope, from_scope))?
                && !self.contains_aggregate(&bound)
                && !self.contains_window(&bound)
                && !self.contains_grouping(&bound)
            {
                keys.push((PlannedOrderKey::OutExpr(bound), asc, nulls_first));
                continue;
            }

            // 3. Exact AST match to a visible SELECT item
            let projected = if has_star || matches!(&oe.expr.kind, ExprKind::Value(_)) {
                None
            } else {
                projection_ast.iter().position(|item| match item {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        *e == oe.expr
                    }
                    _ => false,
                })
            };
            if let Some(idx) = projected {
                keys.push((PlannedOrderKey::Slot(idx), asc, nulls_first));
                continue;
            }

            // 4. General expression over visible SELECT outputs (including aliases)
            if let Some(bound) =
                self.bind_order_output(&oe.expr, (&prospective_out_scope, from_scope))?
                && !self.contains_aggregate(&bound)
                && !self.contains_window(&bound)
                && !self.contains_grouping(&bound)
                && !self.specials.borrow().contains_unnest(&bound)
            {
                keys.push((PlannedOrderKey::OutExpr(bound), asc, nulls_first));
                continue;
            }

            // 5. Hidden ORDER BY key (only allowed without SELECT DISTINCT)
            if !distinct {
                let hidden = self.bind_expr_with_aliases(&oe.expr, from_scope, aliases)?;
                reject_unnest(&hidden, "ORDER BY")?;
                let alias = self.next_unique_col("order");
                let slot = proj_exprs.len();
                proj_exprs.push(NamedExpr::aliased(hidden, alias).at(oe.expr.span));
                keys.push((PlannedOrderKey::Slot(slot), asc, nulls_first));
            } else {
                let ir = self.bind_expr(&oe.expr, &prospective_out_scope)?;
                check_order_expr(ir, &self.specials.borrow())?;
                exn::bail!(SqlError::invalid_sql(
                    "Could not resolve ORDER BY expression"
                ));
            }
        }

        Ok(OrderPlan {
            keys,
            prospective_slot_by_id,
            visible_len,
        })
    }

    pub(super) fn plan_distinct_on(
        &mut self,
        distinct_on: &[SqlExpr],
        order: &OrderPlan,
        projection_ast: &[SelectItem],
        (from_scope, from_schema): (&BindScope, &Schema),
        aliases: &SelectAliases,
        proj_exprs: &mut Vec<NamedExpr>,
    ) -> exn::Result<DistinctOnPlan, SqlError> {
        let visible_len = order.visible_len;
        let has_star = projection_ast.iter().any(|item| {
            matches!(
                item,
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
            )
        });
        let mut prospective_slot_by_id = HashMap::new();
        let prospective_out_scope = build_prospective_scope(
            &proj_exprs[..visible_len],
            from_scope,
            from_schema,
            &mut prospective_slot_by_id,
        );

        let mut keys = Vec::with_capacity(distinct_on.len());
        let mut canonical_distinct = Vec::with_capacity(distinct_on.len());

        for expr in distinct_on {
            let key = if let Some(pos) = parse_order_ordinal(expr, visible_len)? {
                PlannedOrderKey::Slot(pos)
            } else if matches!(&expr.kind, ExprKind::Identifier(_))
                && let Some(bound) =
                    self.bind_order_output(expr, (&prospective_out_scope, from_scope))?
                && !self.contains_aggregate(&bound)
                && !self.contains_window(&bound)
                && !self.contains_grouping(&bound)
            {
                PlannedOrderKey::OutExpr(bound)
            } else if let Some(idx) = if has_star || matches!(&expr.kind, ExprKind::Value(_)) {
                None
            } else {
                projection_ast.iter().position(|item| match item {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        *e == *expr
                    }
                    _ => false,
                })
            } {
                PlannedOrderKey::Slot(idx)
            } else if let Some(bound) =
                self.bind_order_output(expr, (&prospective_out_scope, from_scope))?
                && !self.contains_aggregate(&bound)
                && !self.contains_window(&bound)
                && !self.contains_grouping(&bound)
                && !self.specials.borrow().contains_unnest(&bound)
            {
                PlannedOrderKey::OutExpr(bound)
            } else {
                let hidden = self.bind_expr_with_aliases(expr, from_scope, aliases)?;
                reject_unnest(&hidden, "DISTINCT ON")?;
                let alias = self.next_unique_col("distinct_on");
                let slot = proj_exprs.len();
                proj_exprs.push(NamedExpr::aliased(hidden, alias).at(expr.span));
                PlannedOrderKey::Slot(slot)
            };
            let canonical = key.canonical_expr(proj_exprs, &prospective_slot_by_id);
            if !canonical_distinct.contains(&canonical) {
                canonical_distinct.push(canonical);
                keys.push(key);
            }
        }

        if !order.keys.is_empty() {
            let prefix_len = order.keys.len().min(canonical_distinct.len());
            let mut matched = Vec::with_capacity(prefix_len);
            for (order_key, _, _) in order.keys.iter().take(prefix_len) {
                let canonical = order_key.canonical_expr(proj_exprs, &order.prospective_slot_by_id);
                let Some(idx) = canonical_distinct.iter().position(|d| d == &canonical) else {
                    exn::bail!(SqlError::invalid_sql(
                        "SELECT DISTINCT ON expressions must match initial ORDER BY expressions"
                    ));
                };
                if !matched.contains(&idx) {
                    matched.push(idx);
                }
            }
            if order.keys.len() >= canonical_distinct.len()
                && matched.len() < canonical_distinct.len()
            {
                exn::bail!(SqlError::invalid_sql(
                    "SELECT DISTINCT ON expressions must match initial ORDER BY expressions"
                ));
            }
        }

        Ok(DistinctOnPlan {
            keys,
            prospective_slot_by_id,
        })
    }

    pub(super) fn apply_distinct_on(
        &mut self,
        plan: LogicalPlan,
        out_scope: &BindScope,
        distinct_on: DistinctOnPlan,
        order: &OrderPlan,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let base_schema = plan.schema();
        let partition_by: Vec<Expr> = distinct_on
            .keys
            .iter()
            .map(|key| {
                check_order_expr(
                    key.resolve_over_output(out_scope, &distinct_on.prospective_slot_by_id),
                    &self.specials.borrow(),
                )
            })
            .collect::<exn::Result<_, _>>()?;
        let order_by: Vec<SortExpr> = order
            .keys
            .iter()
            .map(|(key, asc, nulls_first)| {
                let ir = check_order_expr(
                    key.resolve_over_output(out_scope, &order.prospective_slot_by_id),
                    &self.specials.borrow(),
                )?;
                Ok(SortExpr::new(ir, *asc, *nulls_first))
            })
            .collect::<exn::Result<_, _>>()?;

        let rn_name = self.next_unique_col("__distinct_on_rn");
        let rn_field = Field::new(rn_name, DataType::Int64, false).with_id(next_column_id());
        let mut win_schema = base_schema.clone();
        win_schema.fields.push(rn_field.clone());
        let window = WindowExpr {
            func: WindowFunc::RowNumber,
            args: Vec::new(),
            partition_by,
            order_by,
            frame: None,
            filter: None,
            ignore_nulls: false,
            data_type: DataType::Int64,
        };
        let windowed = LogicalPlan::Window {
            input: Box::new(plan),
            window_exprs: vec![window],
            partition_limit: Some(1),
            schema: win_schema,
        };
        let filtered = LogicalPlan::Filter {
            input: Box::new(windowed),
            predicate: binary(
                col_ref(&rn_field),
                BinaryOp::Eq,
                Expr::Literal(ScalarValue::Int64(1)),
            ),
        };
        let exprs = base_schema.fields.iter().map(col_ref).collect();
        Ok(LogicalPlan::Project {
            input: Box::new(filtered),
            exprs,
            schema: base_schema,
        })
    }

    pub(super) fn apply_planned_order(
        &self,
        mut plan: LogicalPlan,
        mut out_scope: BindScope,
        order: OrderPlan,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        if !order.keys.is_empty() {
            let mut sort_exprs = Vec::with_capacity(order.keys.len());
            for (key, asc, nulls_first) in order.keys {
                let ir = key.resolve_over_output(&out_scope, &order.prospective_slot_by_id);
                sort_exprs.push(SortExpr::new(
                    check_order_expr(ir, &self.specials.borrow())?,
                    asc,
                    nulls_first,
                ));
            }
            plan = LogicalPlan::Sort {
                input: Box::new(plan),
                exprs: sort_exprs,
            };
        }

        if out_scope.cols.len() > order.visible_len {
            let full_schema = plan.schema();
            let visible_fields: Vec<Field> = full_schema
                .fields
                .into_iter()
                .take(order.visible_len)
                .collect();
            let exprs: Vec<Expr> = out_scope
                .cols
                .iter()
                .take(order.visible_len)
                .zip(&visible_fields)
                .map(|(c, field)| col_with_id(c.id, None, &c.ir_name, field.data_type.clone()))
                .collect();
            plan = LogicalPlan::Project {
                input: Box::new(plan),
                exprs,
                schema: Schema::new(visible_fields),
            };
            out_scope.cols.truncate(order.visible_len);
        }

        Ok((plan, out_scope))
    }

    pub(in crate::binder) fn bind_order_by(
        &mut self,
        plan: LogicalPlan,
        out_scope: &BindScope,
        order_by: &ast::OrderBy,
    ) -> exn::Result<LogicalPlan, SqlError> {
        if let Some((asc, nulls_first)) = order_all_options(order_by) {
            let exprs = out_scope
                .cols
                .iter()
                .map(|c| {
                    SortExpr::new(
                        col_with_id(c.id, None, &c.ir_name, c.data_type.clone()),
                        asc,
                        nulls_first,
                    )
                })
                .collect();
            return Ok(LogicalPlan::Sort {
                input: Box::new(plan),
                exprs,
            });
        }
        let OrderByKind::Expressions(order_exprs) = &order_by.kind else {
            unreachable!("handled ORDER BY ALL above");
        };

        let mut sort_exprs = Vec::with_capacity(order_exprs.len());
        for oe in order_exprs {
            let (asc, nulls_first) = parse_sort_options(&oe.options);
            let ir = if let Some(pos) = parse_order_ordinal(&oe.expr, out_scope.cols.len())? {
                let c = &out_scope.cols[pos];
                col_with_id(c.id, None, &c.ir_name, c.data_type.clone())
            } else {
                self.bind_expr(&oe.expr, out_scope)?
            };
            sort_exprs.push(SortExpr::new(
                check_order_expr(ir, &self.specials.borrow())?,
                asc,
                nulls_first,
            ));
        }

        Ok(LogicalPlan::Sort {
            input: Box::new(plan),
            exprs: sort_exprs,
        })
    }

    /// Binds `expr` over the SELECT outputs. A name resolves to an output first, then to
    /// a FROM column and then to an enclosing query. Returns `None` when the expression
    /// reads a FROM column, which the caller binds as a hidden key instead.
    fn bind_order_output(
        &mut self,
        expr: &SqlExpr,
        (out_scope, from_scope): (&BindScope, &BindScope),
    ) -> exn::Result<Option<Expr>, SqlError> {
        if !self.outer_scopes.is_empty() {
            // The FROM columns shadow every enclosing query.
            self.outer_scopes.push(from_scope.clone());
            let shadowed = self.bind_expr(expr, out_scope);
            self.outer_scopes.pop();
            match shadowed {
                Ok(bound) if reads_enclosing_scope(&bound, 1) => return Ok(None),
                Ok(_) => {}
                Err(error) if missing_order_column(&error) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
        match self.bind_expr(expr, out_scope) {
            Ok(bound) => Ok(Some(bound)),
            Err(error) if missing_order_column(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

fn reads_enclosing_scope(expr: &Expr, depth: usize) -> bool {
    expr.any_expr(&mut |e| match e {
        Expr::OuterColumn { depth: d, .. } => *d == depth,
        Expr::ScalarSubquery(plan)
        | Expr::Exists { subquery: plan, .. }
        | Expr::InSubquery { subquery: plan, .. } => {
            let mut names = HashSet::new();
            plan.outer_references(depth + 1, &mut names);
            !names.is_empty()
        }
        _ => false,
    })
}

fn build_prospective_scope(
    proj_exprs: &[NamedExpr],
    from_scope: &BindScope,
    from_schema: &Schema,
    prospective_slot_by_id: &mut HashMap<ColumnId, usize>,
) -> BindScope {
    let mut prospective_cols = Vec::with_capacity(proj_exprs.len());
    let mut repeated_outputs = HashSet::new();
    for (idx, pe) in proj_exprs.iter().enumerate() {
        // An unaliased scalar subquery borrows its inner column name only as a display
        // header; it does not introduce an outer SELECT alias into ORDER BY / DISTINCT ON.
        if !pe.aliased && matches!(&pe.expr, Expr::ScalarSubquery(_)) {
            continue;
        }
        let temp_id = next_column_id();
        prospective_slot_by_id.insert(temp_id, idx);
        let source_expr = &pe.expr;
        let label = pe.name.clone();
        // A qualified ORDER BY name refers to an input column before a renamed output.
        let shadowed = |src: &ScopeCol| {
            from_scope.cols.iter().any(|c| {
                c.id != src.id
                    && c.qualifier_parts == src.qualifier_parts
                    && c.orig_name.eq_ignore_ascii_case(&label)
            })
        };
        let (qualifier_parts, qualifier_suffixes) = match source_expr {
            Expr::Column { id, name, .. } => {
                let src = if id.is_bound() {
                    from_scope.cols.iter().find(|c| c.id == *id)
                } else {
                    from_scope.cols.iter().find(|c| c.ir_name == *name)
                };
                src.filter(|c| !shadowed(c))
                    .map(|c| (c.qualifier_parts.clone(), c.qualifier_suffixes))
                    .unwrap_or_default()
            }
            _ => (Vec::new(), false),
        };
        if !repeated_outputs.insert((label.clone(), source_expr)) {
            continue;
        }
        prospective_cols.push(ScopeCol {
            id: temp_id,
            qualified_only: false,
            hidden: false,
            qualifier_parts,
            qualifier_suffixes,
            orig_name: label.clone(),
            ir_name: label,
            data_type: pe.expr.get_type(),
            nullable: pe.expr.nullable(from_schema),
        });
    }
    BindScope {
        cols: prospective_cols,
    }
}

fn parse_sort_options(options: &ast::OrderByOptions) -> (bool, bool) {
    let asc = match &options.sort {
        Some(ast::OrderBySort::Desc) => false,
        Some(ast::OrderBySort::Asc) | None => true,
    };
    (asc, options.nulls_first.unwrap_or(false))
}

fn parse_order_ordinal(expr: &SqlExpr, len: usize) -> exn::Result<Option<usize>, SqlError> {
    let ExprKind::Value(v) = &expr.kind else {
        return Ok(None);
    };
    let Value::Number(raw) = &v.value else {
        return Ok(None);
    };
    if !raw.bytes().all(|c| c.is_ascii_digit()) {
        return Ok(None);
    }
    let pos = raw
        .parse::<usize>()
        .ok()
        .and_then(|n| n.checked_sub(1))
        .filter(|&n| n < len)
        .ok_or_else(|| {
            SqlError::invalid_sql("ORDER BY ordinal is outside the SELECT list")
                .with_span(expr.span)
        })?;
    Ok(Some(pos))
}

fn missing_order_column(error: &SqlError) -> bool {
    error.code == goose_ir::ErrorCode::InvalidSql
        && error.message.starts_with("Column '")
        && error.message.contains(" not found in scope [")
}

fn order_all_options(order: &ast::OrderBy) -> Option<(bool, bool)> {
    match &order.kind {
        OrderByKind::All(options) => Some(parse_sort_options(options)),
        OrderByKind::Expressions(_) => None,
    }
}

fn check_order_expr(
    expr: Expr,
    specials: &crate::binder::expr::SelectSpecials,
) -> exn::Result<Expr, SqlError> {
    if specials.contains_unnest(&expr) {
        exn::bail!(SqlError::invalid_sql("UNNEST is not allowed in ORDER BY"));
    }
    if specials.contains_grouping(&expr) {
        exn::bail!(SqlError::invalid_sql(
            "ORDER BY GROUPING requires a grouped SELECT expression"
        ));
    }
    if specials.contains_window(&expr) {
        exn::bail!(SqlError::invalid_sql(
            "ORDER BY window function must be included in the SELECT at this query level"
        ));
    }
    Ok(expr)
}
