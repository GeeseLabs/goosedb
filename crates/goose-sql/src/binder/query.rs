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

mod cte;
mod order;
mod pipe;
mod recursive_cte;
mod set_operation;
mod transform;

pub(crate) use cte::CteScope;
use goose_function::common_type::TypeInput;
use goose_function::common_type::coerce_literal;
use goose_function::common_type::common_type;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::next_column_id;
pub(crate) use transform::allocate_cte_id;
use transform::build_aggregate_plan;
pub(crate) use transform::reject_unnest;
pub(crate) use transform::require_boolean;

use crate::binder::BoundSelect;
use crate::binder::SqlBinder;
use crate::binder::declared_name;
use crate::binder::expr::NamedExpr;
use crate::binder::expr::SelectAliases;
use crate::binder::grouping::Grouping;
use crate::binder::join::is_lateral;
use crate::binder::scope::BindScope;
use crate::binder::scope::assign_project_ids;
use crate::binder::scope::build_output_scope;
use crate::binder::scope::ident_parts;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::LimitClause;
use crate::syntax::ast::Query;
use crate::syntax::ast::Select;
use crate::syntax::ast::SelectItem;
use crate::syntax::ast::SetExpr;
use crate::syntax::ast::TableWithJoins;
use crate::syntax::ast::Value;

// Output positions refer to the written projection before wildcard expansion and ORDER BY.
#[derive(Clone, Default)]
pub(crate) struct OutputSite {
    span: Option<goose_ir::SourceSpan>,
    literal: Option<goose_ir::ScalarValue>,
}

impl OutputSite {
    fn of(source: &SqlExpr, bound: &Expr) -> Self {
        let literal = if is_contextual_literal(source) {
            if let Expr::Literal(v) = bound {
                Some(v.clone())
            } else {
                None
            }
        } else {
            None
        };
        Self {
            span: source.span.map(crate::syntax::from_parser_span),
            literal,
        }
    }

    fn to_type_input(&self, data_type: &DataType) -> TypeInput<'_> {
        match &self.literal {
            Some(value) => TypeInput::literal(value, self.span),
            None => TypeInput::typed(data_type.clone(), self.span),
        }
    }
}

pub(crate) type OutputSites<'a> = Option<&'a mut Vec<OutputSite>>;

impl SqlBinder<'_> {
    pub fn bind_query(&mut self, query: &Query) -> exn::Result<LogicalPlan, SqlError> {
        self.bind_query_with_sites(query, None)
    }

    #[stacksafe::stacksafe]
    fn bind_query_with_sites(
        &mut self,
        query: &Query,
        sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let outer_windows = std::mem::take(&mut self.named_windows);
        let bound = self.bind_query_scoped(query, sites);
        self.named_windows = outer_windows;
        let plan = bound?;
        if self
            .provider
            .udf_registry()
            .is_some_and(|registry| !registry.is_empty())
        {
            plan.try_visit(&mut |node| {
                let invalid = match node {
                    LogicalPlan::Project { .. } => false,
                    LogicalPlan::Aggregate {
                        group_exprs,
                        aggr_exprs,
                        ..
                    } => {
                        group_exprs.iter().any(Expr::contains_volatile_external)
                            || aggr_exprs.iter().any(|e| match e {
                                Expr::Aggregate {
                                    filter, order_by, ..
                                } => {
                                    filter.as_deref().is_some_and(Expr::contains_volatile_external)
                                        || order_by.iter().any(|sort| sort.expr.contains_volatile_external())
                                }
                                _ => e.contains_volatile_external(),
                            })
                    }
                    _ => node.any_direct_expr(
                        &mut |e| matches!(e, Expr::ExternalScalar { udf, .. } if udf.volatility == goose_ir::Volatility::Volatile),
                    ),
                };
                if invalid {
                    return Err(SqlError::new(
                        goose_ir::ErrorCode::NotSupported,
                        "Volatile external scalar requires an unconditional projection",
                    ));
                }
                Ok(())
            })?;
        }
        Ok(plan)
    }

    fn bind_query_scoped(
        &mut self,
        query: &Query,
        sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        Self::validate_query_modifiers(&query.modifiers)?;
        let Some(with) = &query.with else {
            return self.bind_query_body(query, sites);
        };
        self.bind_with(query, with, sites)
    }

    pub(crate) fn validate_query_modifiers(
        modifiers: &ast::QueryModifiers,
    ) -> exn::Result<(), SqlError> {
        if let Some(fetch) = &modifiers.fetch {
            if fetch.percent {
                exn::bail!(SqlError::invalid_sql("FETCH ... PERCENT is not supported"));
            }
            if fetch.with_ties {
                exn::bail!(SqlError::invalid_sql(
                    "FETCH ... WITH TIES is not supported"
                ));
            }
            if modifiers
                .limit_clause
                .as_ref()
                .is_some_and(|l| l.limit.is_some())
            {
                exn::bail!(SqlError::invalid_sql(
                    "Cannot combine LIMIT and FETCH clauses"
                ));
            }
        }
        Ok(())
    }

    fn bind_query_body(
        &mut self,
        query: &Query,
        sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let plan = match query.body.as_ref() {
            SetExpr::Select(sel) => {
                self.bind_select_with_order(sel, query.modifiers.order_by.as_ref(), sites)?
                    .0
            }
            other => {
                let mut p = self.bind_set_expr(other, sites)?;
                if let Some(order) = &query.modifiers.order_by {
                    let out_scope = BindScope::from_schema(None, &p.schema());
                    p = self.bind_order_by(p, &out_scope, order)?;
                }
                p
            }
        };

        self.apply_limit(
            plan,
            query.modifiers.limit_clause.as_ref(),
            query.modifiers.fetch.as_ref(),
        )
    }

    pub(crate) fn apply_limit(
        &self,
        mut plan: LogicalPlan,
        limit: Option<&LimitClause>,
        fetch: Option<&ast::FetchClause>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        if limit.is_some() || fetch.is_some() {
            let fetch_count = if let Some(fetch_clause) = fetch {
                Some(match &fetch_clause.quantity {
                    Some(expr) => eval_usize_expr(self, expr)?,
                    None => 1,
                })
            } else {
                limit
                    .and_then(|l| l.limit.as_ref())
                    .map(|expr| eval_usize_expr(self, expr))
                    .transpose()?
            };
            let skip = limit
                .and_then(|l| l.offset.as_ref())
                .map(|expr| eval_usize_expr(self, expr))
                .transpose()?
                .unwrap_or(0);
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                skip,
                fetch: fetch_count,
            };
        }

        Ok(plan)
    }

    fn bind_set_expr(
        &mut self,
        set_expr: &SetExpr,
        sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        match set_expr {
            SetExpr::Select(sel) => Ok(self.bind_select_with_order(sel, None, sites)?.0),
            SetExpr::Query(q) => self.bind_query_with_sites(q, sites),
            SetExpr::SetOperation { .. } => self.bind_set_operation(set_expr, sites),
            SetExpr::Values(values) => self.bind_values(values, sites),
            SetExpr::ScopePipeline { source, clauses } => {
                self.bind_scope_pipeline(source, clauses, sites)
            }
        }
    }

    fn bind_values(
        &self,
        values: &[Vec<SqlExpr>],
        sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let Some(first) = values.first() else {
            return Ok(LogicalPlan::empty(Schema::empty()));
        };
        let scope = BindScope::default();
        let mut rows = Vec::with_capacity(values.len());
        let mut literals = true;
        for row in values {
            if row.len() != first.len() {
                exn::bail!(SqlError::invalid_sql(
                    "VALUES rows must have identical column counts"
                ));
            }
            let mut exprs = Vec::with_capacity(row.len());
            for cell in row {
                let expr = self.bind_expr(cell, &scope)?;
                if self.contains_window(&expr) || self.contains_grouping(&expr) {
                    exn::bail!(SqlError::invalid_sql(
                        "VALUES cannot contain GROUPING or window functions"
                    ));
                }
                literals &= matches!(expr, Expr::Literal(_));
                exprs.push(expr);
            }
            rows.push(exprs);
        }
        if let Some(sites) = sites {
            sites.extend(first.iter().zip(&rows[0]).map(|(src, expr)| {
                if values.len() == 1 {
                    OutputSite::of(src, expr)
                } else {
                    OutputSite {
                        span: src.span.map(crate::syntax::from_parser_span),
                        literal: None,
                    }
                }
            }));
        }
        let types = (0..first.len())
            .map(|column| {
                let inputs = rows
                    .iter()
                    .zip(values)
                    .map(|(row, source)| type_input(&source[column], &row[column]))
                    .collect::<Vec<_>>();
                common_type(&inputs, "VALUES").map_err(SqlError::from_function)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schema = Schema::new(
            types
                .iter()
                .enumerate()
                .map(|(i, ty)| {
                    Field::new(format!("column{}", i + 1), ty.clone(), true)
                        .with_id(next_column_id())
                })
                .collect(),
        );
        if literals {
            let rows = rows
                .into_iter()
                .map(|row| {
                    row.into_iter()
                        .zip(&types)
                        .map(|(expr, ty)| {
                            let Expr::Literal(ref scalar) = expr else {
                                unreachable!("checked literal VALUES")
                            };
                            if ty != &DataType::Null && scalar.data_type() != *ty {
                                coerce_literal(scalar, ty)
                                    .map(Ok)
                                    .unwrap_or_else(|| scalar.cast_to(ty).map_err(SqlError::from))
                            } else {
                                Ok(scalar.clone())
                            }
                        })
                        .collect()
                })
                .collect::<std::result::Result<Vec<Vec<_>>, _>>()?;
            return Ok(LogicalPlan::Values { schema, rows });
        }

        let mut inputs: Vec<_> = rows
            .into_iter()
            .map(|row| {
                let exprs = row
                    .into_iter()
                    .zip(&schema.fields)
                    .map(|(expr, field)| goose_function::coerce_to(expr, &field.data_type))
                    .collect();
                LogicalPlan::Project {
                    input: Box::new(LogicalPlan::one_row()),
                    exprs,
                    schema: schema.clone(),
                }
            })
            .collect();
        if inputs.len() == 1 {
            Ok(inputs.pop().unwrap())
        } else {
            Ok(LogicalPlan::Union { inputs, schema })
        }
    }

    // Single-pass SELECT + optional ORDER BY binding: resolves ordinals, visible SELECT aliases,
    // and hidden sort keys (aggregates, windows, GROUPING, or unprojected FROM columns) together
    // without cloning or re-binding the Select AST.
    fn bind_select_with_order(
        &mut self,
        select: &Select,
        order_by: Option<&ast::OrderBy>,
        sites: OutputSites<'_>,
    ) -> exn::Result<BoundSelect, SqlError> {
        let distinct = validate_select_shape(select)?;
        let source = self.bind_select_from(&select.from)?;
        let windows = crate::binder::expr::function::resolve_named_windows(&select.named_window)?;
        let previous = std::mem::replace(&mut self.named_windows, windows);
        let previous_specials = self
            .specials
            .replace(crate::binder::expr::SelectSpecials::default());
        let previous_pipeline = std::mem::replace(&mut self.in_scope_pipeline, false);
        let bound = self.bind_select_clauses_with_order(select, order_by, distinct, source, sites);
        self.in_scope_pipeline = previous_pipeline;
        self.named_windows = previous;
        self.specials.replace(previous_specials);
        bound
    }

    fn bind_select_clauses_with_order(
        &mut self,
        select: &Select,
        order_by: Option<&ast::OrderBy>,
        distinct: SelectDistinct<'_>,
        (mut plan, mut from_scope): BoundSelect,
        mut sites: OutputSites<'_>,
    ) -> exn::Result<BoundSelect, SqlError> {
        let implicit_group_projection = select.projection.is_empty()
            && matches!(&select.group_by, ast::GroupByExpr::Expressions(keys) if !keys.is_empty());

        let (mut proj_exprs, mut aliases) = if implicit_group_projection {
            (Vec::new(), SelectAliases::new())
        } else {
            self.bind_select_projection(&select.projection, &from_scope, sites.as_deref_mut())?
        };

        if let Some(selection) = &select.selection {
            plan = self
                .bind_where_filter(plan, selection, &from_scope, &aliases)
                .map_err(|err| SqlError::at_span(err, selection.span))?;
        }

        plan = self.lift_unnests(plan, &mut from_scope, &mut proj_exprs, &mut aliases)?;
        let grouping = Grouping::bind(
            self,
            &select.group_by,
            &from_scope,
            &plan.schema(),
            &proj_exprs,
            &aliases,
        )?;
        if implicit_group_projection {
            if grouping.exprs.is_empty() {
                exn::bail!(SqlError::invalid_sql(
                    "GROUP BY without grouping keys requires a SELECT clause"
                ));
            }
            for expr in &grouping.exprs {
                let name = match expr {
                    Expr::Column { id, .. } => from_scope
                        .cols
                        .iter()
                        .find(|col| col.id == *id)
                        .map(|col| col.orig_name.clone())
                        .unwrap_or_else(|| expr.output_name().to_owned()),
                    _ => expr.output_name().to_owned(),
                };
                proj_exprs.push(NamedExpr::with_name(expr.clone(), name));
            }
            if let Some(sites) = sites {
                sites.resize(proj_exprs.len(), OutputSite::default());
            }
        }
        let from_schema = plan.schema();
        let order = self.plan_select_order(
            order_by,
            matches!(distinct, SelectDistinct::Rows),
            &select.projection,
            (&from_scope, &from_schema),
            &aliases,
            &mut proj_exprs,
        )?;
        let distinct_on = match distinct {
            SelectDistinct::On(on_exprs) => Some(self.plan_distinct_on(
                on_exprs,
                &order,
                &select.projection,
                (&from_scope, &from_schema),
                &aliases,
                &mut proj_exprs,
            )?),
            _ => None,
        };

        aliases.set_shadow_outer(true);
        let mut bound_having = select
            .having
            .as_ref()
            .map(|h| self.bind_expr_with_aliases(h, &from_scope, &aliases))
            .transpose()?;
        let mut bound_qualify = select
            .qualify
            .as_ref()
            .map(|q| self.bind_expr_with_aliases(q, &from_scope, &aliases))
            .transpose()?;

        validate_select_clauses(
            select,
            &grouping,
            &proj_exprs,
            &mut bound_having,
            &mut bound_qualify,
            &self.specials.borrow(),
        )?;

        let has_agg = grouping.is_extended()
            || !grouping.exprs.is_empty()
            || bound_having.is_some()
            || proj_exprs.iter().any(|p| self.contains_aggregate(&p.expr))
            || bound_qualify
                .as_ref()
                .is_some_and(|e| self.contains_aggregate(e));

        let (projections, qualify) = if has_agg {
            let (next_plan, projs, qualify) = build_aggregate_plan(
                plan,
                grouping,
                proj_exprs,
                (
                    select.having.as_ref().and_then(|e| e.span),
                    select.qualify.as_ref().and_then(|e| e.span),
                ),
                (bound_having, bound_qualify),
                order.visible_len,
                &mut self.specials.borrow_mut(),
            )?;
            plan = next_plan;
            (projs, qualify)
        } else {
            (proj_exprs, bound_qualify)
        };

        let (window_plan, final_projs) = self.lift_windows(plan, projections, qualify)?;
        let window_schema = window_plan.schema();
        let mut final_fields: Vec<Field> = final_projs
            .iter()
            .map(|p| {
                p.expr
                    .to_named_field(&window_schema, &p.name)
                    .map_err(SqlError::from)
            })
            .collect::<Result<_, _>>()?;
        assign_project_ids(&final_projs, &mut final_fields);
        let final_schema = Schema::new(final_fields);
        let out_scope = build_output_scope(&final_schema, &final_projs, &from_scope);
        let final_exprs: Vec<Expr> = final_projs.into_iter().map(|p| p.expr).collect();
        plan = LogicalPlan::Project {
            input: Box::new(window_plan),
            exprs: final_exprs,
            schema: final_schema,
        };
        match distinct {
            SelectDistinct::Rows => {
                plan = LogicalPlan::distinct(plan);
            }
            SelectDistinct::On(_) => {
                plan = self.apply_distinct_on(
                    plan,
                    &out_scope,
                    distinct_on.expect("planned DISTINCT ON"),
                    &order,
                )?;
            }
            SelectDistinct::None => {}
        }

        self.apply_planned_order(plan, out_scope, order)
    }

    fn bind_select_from(&mut self, from: &[TableWithJoins]) -> exn::Result<BoundSelect, SqlError> {
        let mut iter = from.iter();
        let Some(first) = iter.next() else {
            return Ok((LogicalPlan::one_row(), BindScope::default()));
        };
        let (mut acc_plan, mut acc_scope) = self.bind_table_with_joins(first)?;
        for next_twj in iter {
            if crate::binder::join::is_unnest(&next_twj.relation) {
                (acc_plan, acc_scope) =
                    self.bind_table_unnest(acc_plan, acc_scope, &next_twj.relation)?;
                (acc_plan, acc_scope) = self.bind_joins(acc_plan, acc_scope, &next_twj.joins)?;
                continue;
            }
            if crate::binder::join::is_flatten(&next_twj.relation) {
                (acc_plan, acc_scope) =
                    self.bind_table_flatten(acc_plan, acc_scope, &next_twj.relation)?;
                (acc_plan, acc_scope) = self.bind_joins(acc_plan, acc_scope, &next_twj.joins)?;
                continue;
            }
            let (r_plan, r_scope) = if is_lateral(&next_twj.relation) {
                self.outer_scopes.push(acc_scope.clone());
                let bound = self.bind_table_with_joins(next_twj);
                self.outer_scopes.pop();
                bound?
            } else {
                self.bind_table_with_joins(next_twj)?
            };
            (acc_plan, acc_scope) =
                self.apply_join(acc_plan, acc_scope, r_plan, r_scope, JoinType::Cross, None)?;
        }
        Ok((acc_plan, acc_scope))
    }

    fn bind_select_projection(
        &self,
        projection: &[SelectItem],
        from_scope: &BindScope,
        mut sites: OutputSites<'_>,
    ) -> exn::Result<(Vec<NamedExpr>, SelectAliases), SqlError> {
        let mut proj_exprs = Vec::new();
        let mut aliases = SelectAliases::new();
        if projection.is_empty() {
            let exprs =
                self.expand_wildcard(from_scope, None, &Default::default(), &mut aliases)?;
            if let Some(sites) = sites {
                sites.resize(exprs.len(), OutputSite::default());
            }
            return Ok((exprs, aliases));
        }
        for item in projection {
            match item {
                SelectItem::UnnamedExpr(e) => {
                    let expr = self.bind_expr(e, from_scope)?;
                    fn source_name(scope: &BindScope, id: goose_ir::ColumnId) -> Option<&str> {
                        scope
                            .cols
                            .iter()
                            .find(|column| column.id == id)
                            .map(|column| column.orig_name.as_str())
                    }
                    let name = match &expr {
                        Expr::Column { id, .. } => source_name(from_scope, *id),
                        Expr::OuterColumn { id, depth, .. } => self
                            .outer_scopes
                            .iter()
                            .rev()
                            .nth(depth.saturating_sub(1))
                            .and_then(|scope| source_name(scope, *id)),
                        _ => None,
                    }
                    .or(match &e.kind {
                        ExprKind::Identifier(id) => Some(id.value.as_str()),
                        ExprKind::CompoundIdentifier(ids) => ids.last().map(|id| id.value.as_str()),
                        _ => None,
                    });
                    let output = match name {
                        Some(n) => NamedExpr::with_name(expr, n),
                        None => match crate::binder::expr::display::format_unnamed_expr(e) {
                            Some(n) => NamedExpr::with_name(expr, n),
                            None => NamedExpr::unnamed(expr),
                        },
                    };
                    proj_exprs.push(output.at(e.span));
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let ir = self.bind_expr(expr, from_scope)?;
                    let name = declared_name(alias);
                    aliases.push((name.clone(), ir.clone()));
                    proj_exprs.push(NamedExpr::aliased(ir, name).at(expr.span));
                }
                SelectItem::Wildcard(opts) => {
                    proj_exprs.extend(self.expand_wildcard(
                        from_scope,
                        None,
                        opts,
                        &mut aliases,
                    )?);
                }
                SelectItem::QualifiedWildcard(name, opts) => {
                    proj_exprs.extend(self.expand_wildcard(
                        from_scope,
                        Some(&ident_parts(name)),
                        opts,
                        &mut aliases,
                    )?);
                }
            }
            if let Some(sites) = sites.as_deref_mut() {
                let site = match item {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        OutputSite::of(
                            e,
                            &proj_exprs
                                .last()
                                .expect("one output per explicit expression")
                                .expr,
                        )
                    }
                    SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o) => OutputSite {
                        span: o.span.map(crate::syntax::from_parser_span),
                        literal: None,
                    },
                };
                sites.resize(proj_exprs.len(), site);
            }
        }
        Ok((proj_exprs, aliases))
    }

    pub(crate) fn bind_where_filter(
        &self,
        plan: LogicalPlan,
        selection: &SqlExpr,
        from_scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let mut pred = self.bind_expr_with_aliases(selection, from_scope, aliases)?;
        reject_unnest(&pred, "WHERE")?;
        require_boolean(&mut pred, "WHERE")?;
        if self.contains_aggregate(&pred) {
            exn::bail!(SqlError::invalid_sql(
                "Aggregate functions are not allowed in WHERE"
            ));
        }
        if self.contains_grouping(&pred) {
            exn::bail!(SqlError::invalid_sql("GROUPING is not allowed in WHERE"));
        }
        if self.contains_window(&pred) {
            exn::bail!(SqlError::invalid_sql(
                "Window functions are not allowed in WHERE"
            ));
        }
        Ok(LogicalPlan::Filter {
            input: Box::new(plan),
            predicate: pred,
        })
    }
}

enum SelectDistinct<'a> {
    None,
    Rows,
    On(&'a [SqlExpr]),
}

fn validate_select_shape(select: &Select) -> exn::Result<SelectDistinct<'_>, SqlError> {
    let distinct = match &select.distinct {
        None | Some(ast::Distinct::All) => SelectDistinct::None,
        Some(ast::Distinct::Rows) => SelectDistinct::Rows,
        Some(ast::Distinct::On(exprs)) => {
            if exprs.is_empty() {
                exn::bail!(SqlError::invalid_sql(
                    "DISTINCT ON requires at least one expression"
                ));
            }
            SelectDistinct::On(exprs)
        }
    };
    if select.from.is_empty()
        && let Some(opts) = select.projection.iter().find_map(|item| match item {
            SelectItem::Wildcard(opts) => Some(opts),
            _ => None,
        })
    {
        let item = if opts.columns_pattern.is_some() {
            "COLUMNS"
        } else {
            "*"
        };
        exn::bail!(
            SqlError::invalid_sql(format!("SELECT {item} requires a FROM clause"))
                .with_span(opts.span)
        );
    }
    Ok(distinct)
}

fn validate_select_clauses(
    select: &Select,
    grouping: &Grouping,
    proj_exprs: &[NamedExpr],
    bound_having: &mut Option<Expr>,
    bound_qualify: &mut Option<Expr>,
    specials: &crate::binder::expr::SelectSpecials,
) -> exn::Result<(), SqlError> {
    let having_span = select.having.as_ref().and_then(|e| e.span);
    let qualify_span = select.qualify.as_ref().and_then(|e| e.span);
    for (predicate, clause, span) in [
        (bound_having.as_mut(), "HAVING", having_span),
        (bound_qualify.as_mut(), "QUALIFY", qualify_span),
    ] {
        let Some(predicate) = predicate else { continue };
        if specials.contains_unnest(predicate) {
            exn::bail!(
                SqlError::invalid_sql(format!("UNNEST is not allowed in {clause}")).with_span(span)
            );
        }
        require_boolean(predicate, clause).map_err(|err| SqlError::at_span(err, span))?;
    }
    if bound_having
        .as_ref()
        .is_some_and(|p| specials.contains_window(p))
    {
        exn::bail!(
            SqlError::invalid_sql("Window functions are not allowed in HAVING")
                .with_span(having_span)
        );
    }
    validate_expr_specials(
        proj_exprs
            .iter()
            .map(|p| (&p.expr, p.span))
            .chain(bound_having.as_ref().map(|e| (e, having_span)))
            .chain(bound_qualify.as_ref().map(|e| (e, qualify_span))),
        grouping,
        specials,
    )
}

fn validate_expr_specials<'a>(
    items: impl IntoIterator<Item = (&'a Expr, Option<goose_parser::SourceSpan>)>,
    grouping: &Grouping,
    specials: &crate::binder::expr::SelectSpecials,
) -> exn::Result<(), SqlError> {
    for (expr, span) in items {
        // FILTER and ORDER BY evaluate per input row, like the arguments.
        let mut inputs = Vec::new();
        fn collect_agg_inputs<'a>(root: &'a Expr, inputs: &mut Vec<&'a Expr>) {
            root.any_expr(&mut |e| {
                if let Expr::Aggregate {
                    args,
                    order_by,
                    filter,
                    ..
                } = e
                {
                    inputs.extend(args.iter().chain(filter.as_deref()));
                    inputs.extend(order_by.iter().map(|s| &s.expr));
                }
                false
            });
        }
        collect_agg_inputs(expr, &mut inputs);
        expr.any_expr(&mut |e| {
            if let Expr::Column { id, .. } = e
                && let Some((_, w)) = specials.windows.get(id)
            {
                for we in w.expressions() {
                    collect_agg_inputs(we, &mut inputs);
                }
            }
            false
        });
        if inputs.iter().any(|a| specials.contains_aggregate(a)) {
            exn::bail!(
                SqlError::invalid_sql("Aggregate functions cannot be nested").with_span(span)
            );
        }
        if inputs
            .iter()
            .any(|a| specials.contains_grouping(a) || specials.contains_window(a))
        {
            exn::bail!(
                SqlError::invalid_sql(
                    "Aggregate arguments cannot contain GROUPING or window functions"
                )
                .with_span(span)
            );
        }
        if expr.any_expr(&mut |e| {
            matches!(
                e,
                Expr::Column { id, .. }
                    if specials
                        .windows
                        .get(id)
                        .is_some_and(|(_, w)| w.expressions().any(|we| specials.contains_window(we)))
            )
        }) {
            exn::bail!(SqlError::invalid_sql("Window functions cannot be nested").with_span(span));
        }
        if specials.contains_grouping(expr) && grouping.exprs.is_empty() && !grouping.is_extended()
        {
            exn::bail!(SqlError::invalid_sql("GROUPING requires GROUP BY").with_span(span));
        }
    }
    Ok(())
}

fn eval_usize_expr(binder: &SqlBinder<'_>, expr: &SqlExpr) -> exn::Result<usize, SqlError> {
    match &expr.kind {
        ExprKind::Value(v) => match &v.value {
            Value::Placeholder(token) => binder.integer_parameter(token, expr.span),
            Value::Number(s) => s.parse::<usize>().map_err(|e| {
                exn::Exn::new(SqlError::invalid_sql(format!(
                    "Invalid LIMIT/OFFSET number '{s}': {e}"
                )))
            }),
            other => Err(exn::Exn::new(SqlError::invalid_sql(format!(
                "Expected integer for LIMIT/OFFSET, got {other}"
            )))),
        },
        _ => Err(exn::Exn::new(SqlError::invalid_sql(
            "Expected integer literal for LIMIT/OFFSET",
        ))),
    }
    .map_err(|err| SqlError::at_span(err, expr.span))
}

pub(crate) fn type_input<'a>(source: &SqlExpr, bound: &'a Expr) -> TypeInput<'a> {
    TypeInput::expression(
        bound,
        source.span.map(crate::syntax::from_parser_span),
        is_contextual_literal(source),
    )
}

pub(crate) fn is_contextual_literal(mut expr: &SqlExpr) -> bool {
    loop {
        match &expr.kind {
            ExprKind::Value(_) => return true,
            ExprKind::Nested(inner)
            | ExprKind::UnaryOp {
                op: ast::UnaryOperator::Plus | ast::UnaryOperator::Minus,
                expr: inner,
            } => expr = inner,
            _ => return false,
        }
    }
}
