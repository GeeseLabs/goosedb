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

use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::col_with_id;

use crate::binder::SqlBinder;
use crate::binder::declared_name;
use crate::binder::expr::NamedExpr;
use crate::binder::expr::SelectAliases;
use crate::binder::expr::SelectSpecials;
use crate::binder::grouping::Grouping;
use crate::binder::query::OutputSite;
use crate::binder::query::OutputSites;
use crate::binder::query::build_aggregate_plan;
use crate::binder::query::order::DistinctOnPlan;
use crate::binder::query::order::OrderPlan;
use crate::binder::query::order::PlannedOrderKey;
use crate::binder::query::reject_unnest;
use crate::binder::query::validate_expr_specials;
use crate::binder::scope::BindScope;
use crate::binder::scope::ScopeCol;
use crate::binder::scope::assign_project_ids;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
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
                    if keys.is_empty() {
                        exn::bail!(
                            SqlError::invalid_sql("DISTINCT ON requires at least one expression")
                                .with_span(Some(*span))
                        );
                    }
                    let mut seen_keys = Vec::with_capacity(keys.len());
                    let mut distinct_keys = Vec::with_capacity(keys.len());
                    for key in keys {
                        let bound = self
                            .bind_expr(key, &scope)
                            .map_err(|err| SqlError::at_span(err, key.span))?;
                        self.validate_scalar_clause_expr(&bound, "DISTINCT ON", key.span)?;
                        if !seen_keys.contains(&bound) {
                            seen_keys.push(bound.clone());
                            distinct_keys.push(PlannedOrderKey::OutExpr(bound));
                        }
                    }
                    let mut order_keys = Vec::with_capacity(by.len());
                    for ord in by {
                        let bound = self
                            .bind_expr(&ord.expr, &scope)
                            .map_err(|err| SqlError::at_span(err, ord.expr.span))?;
                        self.validate_scalar_clause_expr(&bound, "DISTINCT ON BY", ord.expr.span)?;
                        let asc = !matches!(ord.options.sort, Some(ast::OrderBySort::Desc));
                        let nulls_first = ord.options.nulls_first.unwrap_or(false);
                        order_keys.push((PlannedOrderKey::OutExpr(bound), asc, nulls_first));
                    }
                    let distinct_on = DistinctOnPlan {
                        keys: distinct_keys,
                        prospective_slot_by_id: Default::default(),
                    };
                    let order = OrderPlan {
                        keys: order_keys,
                        prospective_slot_by_id: Default::default(),
                        visible_len: scope.cols.len(),
                    };
                    plan = self.apply_distinct_on(plan, &scope, distinct_on, &order)?;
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
                self.validate_scalar_clause_expr(&bound, "WITHIN GROUP ORDER BY", key.expr.span)?;
            }
            // Clear any specials captured while validating within_group.
            self.specials.replace(SelectSpecials::default());
        }

        let prev_within = self
            .pipe_within_group
            .replace((!within_group.is_empty()).then(|| within_group.to_vec()));
        let bound_group = (|| -> exn::Result<(LogicalPlan, Grouping, Vec<NamedExpr>), SqlError> {
            match group_by {
                ScopeGroupBy::None => {
                    let (mut agg_projs, mut aliases) =
                        self.bind_select_projection(aggregates, &scope, None)?;
                    plan = self.lift_unnests(plan, &mut scope, &mut agg_projs, &mut aliases)?;
                    Ok((plan, Grouping::simple(Vec::new()), agg_projs))
                }
                ScopeGroupBy::All => {
                    let (mut projs, mut aliases) =
                        self.bind_select_projection(aggregates, &scope, None)?;
                    plan = self.lift_unnests(plan, &mut scope, &mut projs, &mut aliases)?;
                    let grouping = Grouping::bind(
                        self,
                        &ast::GroupByExpr::All,
                        &scope,
                        &plan.schema(),
                        &projs,
                        &aliases,
                    )?;
                    Ok((plan, grouping, projs))
                }
                ScopeGroupBy::Items(items)
                    if items.iter().any(ast::GroupByItem::is_extended_grouping) =>
                {
                    let keys: Vec<SqlExpr> = items.iter().map(|item| item.expr.clone()).collect();
                    let (mut agg_projs, mut aliases) = if aggregates.is_empty() {
                        (Vec::new(), SelectAliases::new())
                    } else {
                        self.bind_select_projection(aggregates, &scope, None)?
                    };
                    plan = self.lift_unnests(plan, &mut scope, &mut agg_projs, &mut aliases)?;
                    let grouping = Grouping::bind(
                        self,
                        &ast::GroupByExpr::Expressions(keys),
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
                    Ok((plan, grouping, group_projs))
                }
                ScopeGroupBy::Items(items) => {
                    let mut group_exprs = Vec::with_capacity(items.len());
                    let mut group_projs = Vec::with_capacity(items.len());
                    let mut group_aliases = SelectAliases::new();
                    for item in items {
                        let bound = self
                            .bind_expr(&item.expr, &scope)
                            .map_err(|err| SqlError::at_span(err, item.expr.span))?;
                        self.validate_scalar_clause_expr(&bound, "GROUP BY", item.expr.span)?;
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
                        self.bind_items_with_aliases(aggregates, &scope, &mut group_aliases)?;
                    plan =
                        self.lift_unnests(plan, &mut scope, &mut agg_projs, &mut group_aliases)?;
                    group_projs.extend(agg_projs);
                    Ok((plan, Grouping::simple(group_exprs), group_projs))
                }
            }
        })();
        self.pipe_within_group.replace(prev_within);
        let (plan, grouping, combined_projs) = bound_group?;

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
            self.validate_scalar_clause_expr(&bound, "GROUP BY", key.span)?;
        }
        for key in within_group {
            let bound = self
                .bind_expr(&key.expr, &scope)
                .map_err(|err| SqlError::at_span(err, key.expr.span))?;
            self.validate_scalar_clause_expr(&bound, "WITHIN GROUP ORDER BY", key.expr.span)?;
        }
        self.specials.replace(SelectSpecials::default());

        for item in windows {
            if let SelectItem::Wildcard(opts) | SelectItem::QualifiedWildcard(_, opts) = item {
                exn::bail!(
                    SqlError::invalid_sql(
                        "Wildcards are not allowed in pipeline WINDOW; input columns are already preserved"
                    )
                    .with_span(opts.span.or(Some(span)))
                );
            }
        }

        let spec = ast::WindowSpec {
            window_name: None,
            partition_by: partition_by.to_vec(),
            order_by: within_group.to_vec(),
            window_frame: None,
        };
        let prev_window = self.pipe_window_spec.replace(Some(spec));
        let bound_windows = self.bind_select_projection(windows, &scope, None);
        self.pipe_window_spec.replace(prev_window);
        let (win_projs, _) = bound_windows?;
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
