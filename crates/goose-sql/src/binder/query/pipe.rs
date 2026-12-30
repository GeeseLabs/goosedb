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

//! Left-to-right binding for composable ScopeQL relational pipelines.

use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::next_column_id;

use crate::binder::SqlBinder;
use crate::binder::declared_name;
use crate::binder::expr::NamedExpr;
use crate::binder::expr::SelectAliases;
use crate::binder::expr::SelectSpecials;
use crate::binder::expr::object_name_str;
use crate::binder::grouping::Grouping;
use crate::binder::query::OutputSite;
use crate::binder::query::OutputSites;
use crate::binder::query::build_aggregate_plan;
use crate::binder::query::order::OrderPlan;
use crate::binder::query::reject_unnest;
use crate::binder::query::validate_expr_specials;
use crate::binder::scope::BindScope;
use crate::binder::scope::ScopeCol;
use crate::binder::scope::assign_project_ids;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::FunctionArgumentClause;
use crate::syntax::ast::FunctionArguments;
use crate::syntax::ast::ScopeClause;
use crate::syntax::ast::ScopeGroupBy;
use crate::syntax::ast::SelectItem;
use crate::syntax::ast::SetExpr;

impl SqlBinder<'_> {
    #[inline(never)]
    #[stacksafe::stacksafe]
    pub(crate) fn bind_scope_pipeline(
        &mut self,
        source: &SetExpr,
        clauses: &[ScopeClause],
        sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let prev_pipeline = std::mem::replace(&mut self.in_scope_pipeline, true);
        let prev_specials = self.specials.replace(SelectSpecials::default());
        let bound = self.bind_scope_pipeline_inner(source, clauses, sites);
        self.in_scope_pipeline = prev_pipeline;
        self.specials.replace(prev_specials);
        bound
    }

    fn bind_scope_pipeline_inner(
        &mut self,
        source: &SetExpr,
        clauses: &[ScopeClause],
        sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let mut current_sites = Vec::new();
        let (mut plan, mut scope) = match source {
            SetExpr::Select(sel)
                if sel.projection.is_empty()
                    && sel.selection.is_none()
                    && sel.distinct.is_none()
                    && sel.having.is_none()
                    && sel.qualify.is_none()
                    && sel.named_window.is_empty()
                    && matches!(&sel.group_by, ast::GroupByExpr::Expressions(k) if k.is_empty()) =>
            {
                self.bind_select_from(&sel.from)?
            }
            SetExpr::Select(sel) => {
                self.bind_select_with_order(sel, None, Some(&mut current_sites))?
            }
            other => {
                let p = self.bind_set_expr(other, Some(&mut current_sites))?;
                let s = BindScope::from_schema(None, &p.schema());
                (p, s)
            }
        };
        current_sites.resize(plan.schema().len(), OutputSite::default());
        let mut dropped_by_select: Vec<String> = Vec::new();

        for clause in clauses {
            self.specials.replace(SelectSpecials::default());
            match clause {
                ScopeClause::Where { predicate, span } => {
                    plan = self
                        .bind_where_filter(plan, predicate, &scope, &SelectAliases::new())
                        .map_err(|err| {
                            let err = attach_dropped_column_hint(err, &dropped_by_select, "WHERE");
                            SqlError::at_span(err, predicate.span.or(Some(*span)))
                        })?;
                }
                ScopeClause::Select {
                    distinct,
                    projection,
                    span,
                } => {
                    let prev_visible: Vec<String> = scope
                        .cols
                        .iter()
                        .filter(|c| !c.hidden && !c.qualified_only)
                        .map(|c| c.orig_name.clone())
                        .collect();
                    let (next_plan, next_scope, next_sites) =
                        self.bind_scope_select(plan, scope, distinct.as_ref(), projection, *span)?;
                    dropped_by_select = prev_visible
                        .into_iter()
                        .filter(|name| {
                            !next_scope
                                .cols
                                .iter()
                                .any(|c| c.orig_name.eq_ignore_ascii_case(name))
                        })
                        .collect();
                    plan = next_plan;
                    scope = next_scope;
                    current_sites = next_sites;
                }
                ScopeClause::Join { join, span } => {
                    (plan, scope) = self
                        .bind_joins(plan, scope, std::slice::from_ref(join))
                        .map_err(|err| SqlError::at_span(err, Some(*span)))?;
                    dropped_by_select.clear();
                    current_sites.clear();
                    current_sites.resize(plan.schema().len(), OutputSite::default());
                }
                ScopeClause::Aggregate {
                    group_by,
                    within_group,
                    aggregates,
                    span,
                } => {
                    (plan, scope) = materialize_visible(plan, scope);
                    (plan, scope) = self.bind_scope_aggregate(
                        plan,
                        scope,
                        group_by,
                        within_group,
                        aggregates,
                        *span,
                    )?;
                    dropped_by_select.clear();
                    current_sites.clear();
                    current_sites.resize(plan.schema().len(), OutputSite::default());
                }
                ScopeClause::Window {
                    partition_by,
                    within_group,
                    windows,
                    span,
                } => {
                    (plan, scope) = materialize_visible(plan, scope);
                    (plan, scope) = self.bind_scope_window(
                        plan,
                        scope,
                        partition_by,
                        within_group,
                        windows,
                        *span,
                    )?;
                    dropped_by_select.clear();
                    current_sites.clear();
                    current_sites.resize(plan.schema().len(), OutputSite::default());
                }
                ScopeClause::Distinct { .. } => {
                    (plan, scope) = materialize_visible(plan, scope);
                    plan = LogicalPlan::distinct(plan);
                    current_sites.clear();
                    current_sites.resize(plan.schema().len(), OutputSite::default());
                }
                ScopeClause::DistinctOn { keys, by, span } => {
                    (plan, scope) = materialize_visible(plan, scope);
                    plan = self.bind_scope_distinct_on(plan, &scope, keys, by, *span)?;
                    current_sites.clear();
                    current_sites.resize(plan.schema().len(), OutputSite::default());
                }
                ScopeClause::OrderBy { order_by, span } => {
                    plan = self.bind_order_by(plan, &scope, order_by).map_err(|err| {
                        let err = attach_dropped_column_hint(err, &dropped_by_select, "ORDER BY");
                        SqlError::at_span(err, Some(*span))
                    })?;
                }
                ScopeClause::Limit {
                    limit_clause,
                    fetch,
                    span,
                } => {
                    let mods = ast::QueryModifiers {
                        order_by: None,
                        limit_clause: limit_clause.clone(),
                        fetch: fetch.clone(),
                    };
                    Self::validate_query_modifiers(&mods)
                        .map_err(|err| SqlError::at_span(err, Some(*span)))?;
                    plan = self
                        .apply_limit(plan, limit_clause.as_ref(), fetch.as_ref())
                        .map_err(|err| SqlError::at_span(err, Some(*span)))?;
                }
                ScopeClause::Sample { sample, span } => {
                    plan = self
                        .table_sample(plan, sample)
                        .map_err(|err| SqlError::at_span(err, Some(*span)))?;
                }
                ScopeClause::SetOp {
                    op,
                    quantifier,
                    right,
                    span,
                } => {
                    (plan, _) = materialize_visible(plan, scope);
                    let mut next_sites = Vec::new();
                    plan = self
                        .bind_pipe_set_operation(
                            plan,
                            std::mem::take(&mut current_sites),
                            *op,
                            *quantifier,
                            right,
                            Some(&mut next_sites),
                        )
                        .map_err(|err| SqlError::at_span(err, Some(*span)))?;
                    scope = BindScope::from_schema(None, &plan.schema());
                    dropped_by_select.clear();
                    current_sites = next_sites;
                    current_sites.resize(plan.schema().len(), OutputSite::default());
                }
                ScopeClause::Summarize { span } => {
                    (plan, _) = materialize_visible(plan, scope);
                    plan = crate::binder::exploratory::summarize(plan)
                        .map_err(|err| SqlError::at_span(err, Some(*span)))?;
                    scope = BindScope::from_schema(None, &plan.schema());
                    dropped_by_select.clear();
                    current_sites.clear();
                    current_sites.resize(plan.schema().len(), OutputSite::default());
                }
            }
        }

        let (plan, _) = materialize_visible(plan, scope);
        if let Some(out_sites) = sites {
            current_sites.resize(plan.schema().len(), OutputSite::default());
            out_sites.extend(current_sites);
        }
        Ok(plan)
    }

    fn bind_scope_select(
        &mut self,
        mut plan: LogicalPlan,
        mut scope: BindScope,
        distinct: Option<&ast::Distinct>,
        projection: &[SelectItem],
        span: goose_parser::SourceSpan,
    ) -> exn::Result<(LogicalPlan, BindScope, Vec<OutputSite>), SqlError> {
        let mut next_sites = Vec::new();
        let (mut proj_exprs, mut aliases) =
            self.bind_select_projection(projection, &scope, Some(&mut next_sites))?;
        for pe in &proj_exprs {
            if self.contains_aggregate(&pe.expr) {
                exn::bail!(
                    SqlError::invalid_sql(
                        "Aggregate functions are not allowed in pipeline SELECT; use AGGREGATE instead"
                    )
                    .with_span(pe.span.or(Some(span)))
                );
            }
            if self.contains_grouping(&pe.expr) {
                exn::bail!(
                    SqlError::invalid_sql(
                        "GROUPING is not allowed in pipeline SELECT; use AGGREGATE instead"
                    )
                    .with_span(pe.span.or(Some(span)))
                );
            }
        }
        let empty_grouping = Grouping::simple(Vec::new());
        validate_expr_specials(
            proj_exprs.iter().map(|p| (&p.expr, p.span)),
            &empty_grouping,
            &self.specials.borrow(),
        )?;

        plan = self.lift_unnests(plan, &mut scope, &mut proj_exprs, &mut aliases)?;
        let visible_len = proj_exprs.len();
        let empty_order = OrderPlan {
            keys: Vec::new(),
            prospective_slot_by_id: Default::default(),
            visible_len,
        };
        let distinct_on = match distinct {
            Some(ast::Distinct::On(on_exprs)) => {
                if on_exprs.is_empty() {
                    exn::bail!(
                        SqlError::invalid_sql("DISTINCT ON requires at least one expression")
                            .with_span(Some(span))
                    );
                }
                let schema = plan.schema();
                Some(self.plan_distinct_on(
                    on_exprs,
                    &empty_order,
                    projection,
                    (&scope, &schema),
                    &aliases,
                    &mut proj_exprs,
                )?)
            }
            _ => None,
        };

        let (window_plan, final_projs) = self.lift_windows(plan, proj_exprs, None)?;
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
        let full_scope = BindScope::from_schema(None, &final_schema);
        let final_exprs: Vec<Expr> = final_projs.into_iter().map(|p| p.expr).collect();
        plan = LogicalPlan::Project {
            input: Box::new(window_plan),
            exprs: final_exprs,
            schema: final_schema,
        };
        match distinct {
            Some(ast::Distinct::Rows) => {
                plan = LogicalPlan::distinct(plan);
            }
            Some(ast::Distinct::On(_)) => {
                plan = self.apply_distinct_on(
                    plan,
                    &full_scope,
                    distinct_on.expect("planned DISTINCT ON"),
                    &empty_order,
                )?;
                if full_scope.cols.len() > visible_len {
                    let schema = plan.schema();
                    let visible_fields: Vec<Field> =
                        schema.fields.into_iter().take(visible_len).collect();
                    let exprs = visible_fields.iter().map(col_ref).collect();
                    plan = LogicalPlan::Project {
                        input: Box::new(plan),
                        exprs,
                        schema: Schema::new(visible_fields),
                    };
                }
            }
            None | Some(ast::Distinct::All) => {}
        }
        let out_scope = BindScope::from_schema(None, &plan.schema());
        next_sites.resize(out_scope.cols.len(), OutputSite::default());
        Ok((plan, out_scope, next_sites))
    }

    fn bind_scope_aggregate(
        &mut self,
        mut plan: LogicalPlan,
        mut scope: BindScope,
        group_by: &ScopeGroupBy,
        within_group: &[ast::OrderByExpr],
        aggregates: &[SelectItem],
        span: goose_parser::SourceSpan,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        if !within_group.is_empty() {
            for key in within_group {
                let bound = self
                    .bind_expr(&key.expr, &scope)
                    .map_err(|err| SqlError::at_span(err, key.expr.span))?;
                reject_unnest(&bound, "WITHIN GROUP ORDER BY")?;
                if self.contains_aggregate(&bound)
                    || self.contains_grouping(&bound)
                    || self.contains_window(&bound)
                {
                    exn::bail!(
                        SqlError::invalid_sql(
                            "WITHIN GROUP ORDER BY cannot contain GROUPING, aggregate, or window functions"
                        )
                        .with_span(key.expr.span)
                    );
                }
            }
            // Clear any specials captured while validating within_group.
            self.specials.replace(SelectSpecials::default());
        }

        let rewritten_aggs: Vec<SelectItem> = if within_group.is_empty() {
            aggregates.to_vec()
        } else {
            aggregates
                .iter()
                .map(|item| inject_within_group_item(item, within_group))
                .collect()
        };

        let (grouping, combined_projs) = match group_by {
            ScopeGroupBy::None => {
                let (mut agg_projs, mut aliases) =
                    self.bind_select_projection(&rewritten_aggs, &scope, None)?;
                plan = self.lift_unnests(plan, &mut scope, &mut agg_projs, &mut aliases)?;
                (Grouping::simple(Vec::new()), agg_projs)
            }
            ScopeGroupBy::All => {
                let (mut projs, mut aliases) =
                    self.bind_select_projection(&rewritten_aggs, &scope, None)?;
                plan = self.lift_unnests(plan, &mut scope, &mut projs, &mut aliases)?;
                let grouping = Grouping::bind(
                    self,
                    &ast::GroupByExpr::All,
                    &scope,
                    &plan.schema(),
                    &projs,
                    &aliases,
                )?;
                (grouping, projs)
            }
            ScopeGroupBy::Items(items) => {
                let mut group_exprs = Vec::with_capacity(items.len());
                let mut group_projs = Vec::with_capacity(items.len());
                let mut group_aliases = SelectAliases::new();
                for item in items {
                    let bound = self
                        .bind_expr(&item.expr, &scope)
                        .map_err(|err| SqlError::at_span(err, item.expr.span))?;
                    reject_unnest(&bound, "GROUP BY")?;
                    if self.contains_grouping(&bound)
                        || self.contains_aggregate(&bound)
                        || self.contains_window(&bound)
                    {
                        exn::bail!(
                            SqlError::invalid_sql(
                                "GROUP BY cannot contain GROUPING, aggregate or window functions"
                            )
                            .with_span(item.expr.span)
                        );
                    }
                    let named = if let Some(alias) = &item.alias {
                        let name = declared_name(alias);
                        group_aliases.push((name.clone(), bound.clone()));
                        NamedExpr::aliased(bound.clone(), name).at(item.expr.span)
                    } else {
                        let name = source_expr_name(&bound, &item.expr, &scope);
                        NamedExpr::with_name(bound.clone(), name).at(item.expr.span)
                    };
                    if !group_exprs.contains(&bound) {
                        group_exprs.push(bound);
                        group_projs.push(named);
                    } else if item.alias.is_some() {
                        group_projs.push(named);
                    }
                }
                let mut agg_projs =
                    self.bind_items_with_aliases(&rewritten_aggs, &scope, &mut group_aliases)?;
                plan = self.lift_unnests(plan, &mut scope, &mut agg_projs, &mut group_aliases)?;
                group_projs.extend(agg_projs);
                (Grouping::simple(group_exprs), group_projs)
            }
            ScopeGroupBy::LegacyExprs(keys) => {
                let (mut agg_projs, mut aliases) = if rewritten_aggs.is_empty() {
                    (Vec::new(), SelectAliases::new())
                } else {
                    self.bind_select_projection(&rewritten_aggs, &scope, None)?
                };
                plan = self.lift_unnests(plan, &mut scope, &mut agg_projs, &mut aliases)?;
                let grouping = Grouping::bind(
                    self,
                    &ast::GroupByExpr::Expressions(keys.clone()),
                    &scope,
                    &plan.schema(),
                    &agg_projs,
                    &aliases,
                )?;
                let mut group_projs: Vec<NamedExpr> = grouping
                    .exprs
                    .iter()
                    .map(|expr| {
                        let name = match expr {
                            Expr::Column { id, .. } => scope
                                .cols
                                .iter()
                                .find(|col| col.id == *id)
                                .map(|col| col.orig_name.clone())
                                .unwrap_or_else(|| expr.output_name().to_owned()),
                            _ => expr.output_name().to_owned(),
                        };
                        NamedExpr::with_name(expr.clone(), name)
                    })
                    .collect();
                group_projs.extend(agg_projs);
                if group_projs.is_empty() {
                    exn::bail!(
                        SqlError::invalid_sql(
                            "GROUP BY without grouping keys requires a SELECT or AGGREGATE clause"
                        )
                        .with_span(Some(span))
                    );
                }
                (grouping, group_projs)
            }
        };

        validate_expr_specials(
            combined_projs.iter().map(|p| (&p.expr, p.span)),
            &grouping,
            &self.specials.borrow(),
        )?;

        let visible_len = combined_projs.len();
        let (agg_plan, projs, _) = build_aggregate_plan(
            plan,
            grouping,
            combined_projs,
            (None, None),
            (None, None),
            visible_len,
            &mut self.specials.borrow_mut(),
        )?;
        let (window_plan, final_projs) = self.lift_windows(agg_plan, projs, None)?;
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
        let final_exprs: Vec<Expr> = final_projs.into_iter().map(|p| p.expr).collect();
        let out_plan = LogicalPlan::Project {
            input: Box::new(window_plan),
            exprs: final_exprs,
            schema: final_schema,
        };
        let out_scope = BindScope::from_schema(None, &out_plan.schema());
        Ok((out_plan, out_scope))
    }

    fn bind_scope_window(
        &mut self,
        plan: LogicalPlan,
        scope: BindScope,
        partition_by: &[SqlExpr],
        within_group: &[ast::OrderByExpr],
        windows: &[SelectItem],
        span: goose_parser::SourceSpan,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        for key in partition_by {
            let bound = self
                .bind_expr(key, &scope)
                .map_err(|err| SqlError::at_span(err, key.span))?;
            reject_unnest(&bound, "GROUP BY")?;
            if self.contains_aggregate(&bound)
                || self.contains_grouping(&bound)
                || self.contains_window(&bound)
            {
                exn::bail!(
                    SqlError::invalid_sql(
                        "GROUP BY cannot contain GROUPING, aggregate or window functions"
                    )
                    .with_span(key.span)
                );
            }
        }
        for key in within_group {
            let bound = self
                .bind_expr(&key.expr, &scope)
                .map_err(|err| SqlError::at_span(err, key.expr.span))?;
            reject_unnest(&bound, "WITHIN GROUP ORDER BY")?;
            if self.contains_aggregate(&bound)
                || self.contains_grouping(&bound)
                || self.contains_window(&bound)
            {
                exn::bail!(
                    SqlError::invalid_sql(
                        "WITHIN GROUP ORDER BY cannot contain GROUPING, aggregate, or window functions"
                    )
                    .with_span(key.expr.span)
                );
            }
        }
        self.specials.replace(SelectSpecials::default());

        let spec = ast::WindowSpec {
            window_name: None,
            partition_by: partition_by.to_vec(),
            order_by: within_group.to_vec(),
            window_frame: None,
        };
        let mut rewritten = Vec::with_capacity(windows.len());
        for item in windows {
            match item {
                SelectItem::Wildcard(opts) | SelectItem::QualifiedWildcard(_, opts) => {
                    exn::bail!(
                        SqlError::invalid_sql(
                            "Wildcards are not allowed in pipeline WINDOW; input columns are already preserved"
                        )
                        .with_span(opts.span.or(Some(span)))
                    );
                }
                SelectItem::UnnamedExpr(e) => {
                    let mut cloned = e.clone();
                    inject_window_spec(&mut cloned, &spec);
                    rewritten.push(SelectItem::UnnamedExpr(cloned));
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let mut cloned = expr.clone();
                    inject_window_spec(&mut cloned, &spec);
                    rewritten.push(SelectItem::ExprWithAlias {
                        expr: cloned,
                        alias: alias.clone(),
                    });
                }
            }
        }

        let (win_projs, _) = self.bind_select_projection(&rewritten, &scope, None)?;
        for pe in &win_projs {
            if self.contains_aggregate(&pe.expr) {
                exn::bail!(
                    SqlError::invalid_sql(
                        "Aggregate function is not supported in pipeline WINDOW; use AGGREGATE instead"
                    )
                    .with_span(pe.span.or(Some(span)))
                );
            }
            if self.contains_grouping(&pe.expr) {
                exn::bail!(
                    SqlError::invalid_sql("GROUPING is not allowed in pipeline WINDOW")
                        .with_span(pe.span.or(Some(span)))
                );
            }
            reject_unnest(&pe.expr, "WINDOW")?;
        }
        let empty_grouping = Grouping::simple(Vec::new());
        validate_expr_specials(
            win_projs.iter().map(|p| (&p.expr, p.span)),
            &empty_grouping,
            &self.specials.borrow(),
        )?;

        let input_count = scope.cols.len();
        let mut combined_projs = Vec::with_capacity(input_count + win_projs.len());
        for col in &scope.cols {
            combined_projs.push(NamedExpr::with_name(
                col_with_id(col.id, None, &col.ir_name, col.data_type.clone()),
                &col.orig_name,
            ));
        }
        combined_projs.extend(win_projs);

        let (window_plan, final_projs) = self.lift_windows(plan, combined_projs, None)?;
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
        let mut out_cols = scope.cols;
        for field in &final_schema.fields[input_count..] {
            out_cols.push(ScopeCol {
                id: field.column_id(),
                qualified_only: false,
                hidden: false,
                qualifier_parts: Vec::new(),
                qualifier_suffixes: false,
                orig_name: field.name.clone(),
                ir_name: field.name.clone(),
                data_type: field.data_type.clone(),
                nullable: field.nullable,
            });
        }
        let final_exprs: Vec<Expr> = final_projs.into_iter().map(|p| p.expr).collect();
        let out_plan = LogicalPlan::Project {
            input: Box::new(window_plan),
            exprs: final_exprs,
            schema: final_schema,
        };
        Ok((out_plan, BindScope::new(out_cols)))
    }

    fn bind_scope_distinct_on(
        &mut self,
        plan: LogicalPlan,
        scope: &BindScope,
        keys: &[SqlExpr],
        by: &[ast::OrderByExpr],
        span: goose_parser::SourceSpan,
    ) -> exn::Result<LogicalPlan, SqlError> {
        if keys.is_empty() {
            exn::bail!(
                SqlError::invalid_sql("DISTINCT ON requires at least one expression")
                    .with_span(Some(span))
            );
        }
        let mut partition_by = Vec::with_capacity(keys.len());
        for key in keys {
            let bound = self
                .bind_expr(key, scope)
                .map_err(|err| SqlError::at_span(err, key.span))?;
            reject_unnest(&bound, "DISTINCT ON")?;
            if self.contains_aggregate(&bound)
                || self.contains_grouping(&bound)
                || self.contains_window(&bound)
            {
                exn::bail!(
                    SqlError::invalid_sql(
                        "DISTINCT ON cannot contain GROUPING, aggregate, or window functions"
                    )
                    .with_span(key.span)
                );
            }
            if !partition_by.contains(&bound) {
                partition_by.push(bound);
            }
        }
        let mut order_by = Vec::with_capacity(by.len());
        for ord in by {
            let bound = self
                .bind_expr(&ord.expr, scope)
                .map_err(|err| SqlError::at_span(err, ord.expr.span))?;
            reject_unnest(&bound, "DISTINCT ON BY")?;
            if self.contains_aggregate(&bound)
                || self.contains_grouping(&bound)
                || self.contains_window(&bound)
            {
                exn::bail!(
                    SqlError::invalid_sql(
                        "DISTINCT ON BY cannot contain GROUPING, aggregate, or window functions"
                    )
                    .with_span(ord.expr.span)
                );
            }
            let asc = !matches!(ord.options.sort, Some(ast::OrderBySort::Desc));
            let nulls_first = ord.options.nulls_first.unwrap_or(false);
            order_by.push(SortExpr::new(bound, asc, nulls_first));
        }

        let base_schema = plan.schema();
        let rn_name = self.next_unique_col("__scope_distinct_rn");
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

    fn bind_items_with_aliases(
        &self,
        items: &[SelectItem],
        scope: &BindScope,
        aliases: &mut SelectAliases,
    ) -> exn::Result<Vec<NamedExpr>, SqlError> {
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            match item {
                SelectItem::UnnamedExpr(e) => {
                    let expr = self.bind_expr_with_aliases(e, scope, aliases)?;
                    let name = source_expr_name(&expr, e, scope);
                    out.push(NamedExpr::with_name(expr, name).at(e.span));
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let ir = self.bind_expr_with_aliases(expr, scope, aliases)?;
                    let name = declared_name(alias);
                    aliases.push((name.clone(), ir.clone()));
                    out.push(NamedExpr::aliased(ir, name).at(expr.span));
                }
                SelectItem::Wildcard(opts) => {
                    out.extend(self.expand_wildcard(scope, None, opts, aliases)?);
                }
                SelectItem::QualifiedWildcard(name, opts) => {
                    out.extend(self.expand_wildcard(
                        scope,
                        Some(&crate::binder::scope::ident_parts(name)),
                        opts,
                        aliases,
                    )?);
                }
            }
        }
        Ok(out)
    }
}

fn source_expr_name(expr: &Expr, ast_expr: &SqlExpr, scope: &BindScope) -> String {
    if let Expr::Column { id, .. } = expr
        && let Some(col) = scope.cols.iter().find(|c| c.id == *id)
    {
        return col.orig_name.clone();
    }
    match &ast_expr.kind {
        ExprKind::Identifier(id) => id.value.clone(),
        ExprKind::CompoundIdentifier(ids) => ids
            .last()
            .map(|id| id.value.clone())
            .unwrap_or_else(|| expr.output_name().to_owned()),
        _ => crate::binder::expr::display::format_unnamed_expr(ast_expr)
            .unwrap_or_else(|| expr.output_name().to_owned()),
    }
}

fn materialize_visible(plan: LogicalPlan, scope: BindScope) -> (LogicalPlan, BindScope) {
    if !scope.cols.iter().any(|c| c.hidden || c.qualified_only) {
        return (plan, scope);
    }
    let visible_cols: Vec<ScopeCol> = scope
        .cols
        .into_iter()
        .filter(|c| !c.hidden && !c.qualified_only)
        .collect();
    let exprs: Vec<Expr> = visible_cols
        .iter()
        .map(|c| col_with_id(c.id, None, &c.ir_name, c.data_type.clone()))
        .collect();
    let fields: Vec<Field> = visible_cols
        .iter()
        .map(|c| Field::new(c.ir_name.clone(), c.data_type.clone(), c.nullable).with_id(c.id))
        .collect();
    let projected = LogicalPlan::Project {
        input: Box::new(plan),
        exprs,
        schema: Schema::new(fields),
    };
    (projected, BindScope::new(visible_cols))
}

fn attach_dropped_column_hint(
    err: exn::Exn<SqlError>,
    dropped: &[String],
    clause: &str,
) -> exn::Exn<SqlError> {
    if !err.column_not_found || dropped.is_empty() {
        return err;
    }
    let Some(rest) = err.message.strip_prefix("Column '") else {
        return err;
    };
    let Some((missing, _)) = rest.split_once('\'') else {
        return err;
    };
    let leaf = missing.rsplit('.').next().unwrap_or(missing);
    let Some(matched) = dropped.iter().find(|name| name.eq_ignore_ascii_case(leaf)) else {
        return err;
    };
    let mut updated = (*err).clone();
    updated.message.push_str(&format!(
        "; column '{matched}' was dropped by the preceding SELECT — move {clause} before SELECT or include '{matched}' in SELECT"
    ));
    err.raise(updated)
}

fn inject_within_group_item(item: &SelectItem, within_group: &[ast::OrderByExpr]) -> SelectItem {
    match item {
        SelectItem::UnnamedExpr(e) => {
            let mut cloned = e.clone();
            inject_within_group_expr(&mut cloned, within_group);
            SelectItem::UnnamedExpr(cloned)
        }
        SelectItem::ExprWithAlias { expr, alias } => {
            let mut cloned = expr.clone();
            inject_within_group_expr(&mut cloned, within_group);
            SelectItem::ExprWithAlias {
                expr: cloned,
                alias: alias.clone(),
            }
        }
        other => other.clone(),
    }
}

#[stacksafe::stacksafe]
fn inject_within_group_expr(expr: &mut SqlExpr, within_group: &[ast::OrderByExpr]) {
    match &mut expr.kind {
        ExprKind::Function(func) => {
            if func.over.is_none() {
                let fname = object_name_str(&func.name).to_ascii_uppercase();
                if matches!(
                    fname.as_str(),
                    "ARRAY_AGG" | "JSON_ARRAYAGG" | "STRING_AGG" | "LISTAGG"
                ) && let FunctionArguments::List(list) = &mut func.args
                    && !list
                        .clauses
                        .iter()
                        .any(|c| matches!(c, FunctionArgumentClause::OrderBy(_)))
                {
                    list.clauses
                        .push(FunctionArgumentClause::OrderBy(within_group.to_vec()));
                } else if matches!(
                    fname.as_str(),
                    "PERCENTILE_CONT" | "PERCENTILE_DISC" | "MODE"
                ) && func.within_group.is_empty()
                {
                    func.within_group = within_group.to_vec();
                }
            }
            if let FunctionArguments::List(list) = &mut func.args {
                for arg in &mut list.args {
                    let (ast::FunctionArg::Named { arg, .. } | ast::FunctionArg::Unnamed(arg)) =
                        arg;
                    if let ast::FunctionArgExpr::Expr(e) = arg {
                        inject_within_group_expr(e, within_group);
                    }
                }
            }
        }
        other => map_child_exprs_mut(other, &mut |child| {
            inject_within_group_expr(child, within_group)
        }),
    }
}

#[stacksafe::stacksafe]
fn inject_window_spec(expr: &mut SqlExpr, spec: &ast::WindowSpec) {
    match &mut expr.kind {
        ExprKind::Function(func) => {
            if func.over.is_none() {
                let fname = object_name_str(&func.name).to_ascii_uppercase();
                if fname == "COUNT_IF" || FuncRegistry::get().lookup_sql_window(&fname).is_some() {
                    func.over = Some(ast::WindowType::WindowSpec(spec.clone()));
                    return;
                }
            }
            if let FunctionArguments::List(list) = &mut func.args {
                for arg in &mut list.args {
                    let (ast::FunctionArg::Named { arg, .. } | ast::FunctionArg::Unnamed(arg)) =
                        arg;
                    if let ast::FunctionArgExpr::Expr(e) = arg {
                        inject_window_spec(e, spec);
                    }
                }
            }
        }
        other => map_child_exprs_mut(other, &mut |child| inject_window_spec(child, spec)),
    }
}

fn map_child_exprs_mut(kind: &mut ExprKind, f: &mut impl FnMut(&mut SqlExpr)) {
    match kind {
        ExprKind::UnaryOp { expr, .. }
        | ExprKind::Nested(expr)
        | ExprKind::Cast { expr, .. }
        | ExprKind::IsNull(expr)
        | ExprKind::IsNotNull(expr)
        | ExprKind::Extract { expr, .. }
        | ExprKind::Floor { expr, .. }
        | ExprKind::Ceil { expr, .. } => f(expr),
        ExprKind::BinaryOp { left, right, .. }
        | ExprKind::IsDistinctFrom(left, right)
        | ExprKind::IsNotDistinctFrom(left, right)
        | ExprKind::AtTimeZone {
            timestamp: left,
            time_zone: right,
        }
        | ExprKind::Position {
            expr: left,
            r#in: right,
        } => {
            f(left);
            f(right);
        }
        ExprKind::Like {
            expr,
            pattern,
            escape_char,
            ..
        }
        | ExprKind::ILike {
            expr,
            pattern,
            escape_char,
            ..
        } => {
            f(expr);
            f(pattern);
            if let Some(esc) = escape_char {
                f(esc);
            }
        }
        ExprKind::Between {
            expr, low, high, ..
        } => {
            f(expr);
            f(low);
            f(high);
        }
        ExprKind::In { expr, target, .. } => {
            f(expr);
            match target {
                ast::InTarget::List(list) => {
                    for item in list {
                        f(item);
                    }
                }
                ast::InTarget::QuantifiedArray(_, arr) => f(arr),
                ast::InTarget::Subquery(_) | ast::InTarget::Quantified(..) => {}
            }
        }
        ExprKind::CompoundFieldAccess { root, access_chain } => {
            f(root);
            for sub in access_chain {
                match sub {
                    ast::Subscript::Index { index } => f(index),
                    ast::Subscript::Slice {
                        lower_bound,
                        upper_bound,
                        stride,
                    } => {
                        if let Some(e) = lower_bound {
                            f(e);
                        }
                        if let Some(e) = upper_bound {
                            f(e);
                        }
                        if let Some(e) = stride {
                            f(e);
                        }
                    }
                }
            }
        }
        ExprKind::Case {
            operand,
            conditions,
            else_result,
        } => {
            if let Some(op) = operand {
                f(op);
            }
            for when in conditions {
                f(&mut when.condition);
                f(&mut when.result);
            }
            if let Some(el) = else_result {
                f(el);
            }
        }
        ExprKind::Trim {
            expr, characters, ..
        } => {
            f(expr);
            if let Some(c) = characters {
                f(c);
            }
        }
        ExprKind::Substring {
            expr,
            substring_from,
            substring_for,
        } => {
            f(expr);
            if let Some(from) = substring_from {
                f(from);
            }
            if let Some(for_expr) = substring_for {
                f(for_expr);
            }
        }
        ExprKind::Tuple(items) | ExprKind::Array(items) => {
            for item in items {
                f(item);
            }
        }
        ExprKind::Map(entries) => {
            for (k, v) in entries {
                f(k);
                f(v);
            }
        }
        ExprKind::Identifier(_)
        | ExprKind::CompoundIdentifier(_)
        | ExprKind::Value(_)
        | ExprKind::TypedString(_)
        | ExprKind::Interval(_)
        | ExprKind::Subquery(_)
        | ExprKind::Exists { .. }
        | ExprKind::Function(_)
        | ExprKind::GroupingSets(_)
        | ExprKind::Cube(_)
        | ExprKind::Rollup(_) => {}
    }
}
