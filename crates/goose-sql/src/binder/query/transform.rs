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

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::WindowExpr;
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::next_column_id;
use goose_ir::transform_expr_up_infallible;
use goose_ir::try_transform_expr_up;

use crate::binder::SqlBinder;
use crate::binder::expr::NamedExpr;
use crate::binder::expr::SelectAliases;
use crate::binder::expr::SelectSpecials;
use crate::binder::grouping::Grouping;
use crate::binder::scope::BindScope;
use crate::binder::scope::IdentRef;
use crate::binder::scope::ScopeCol;
use crate::binder::scope::ident_parts;
use crate::error::SqlError;
use crate::syntax::ast;

impl SqlBinder<'_> {
    pub(super) fn expand_wildcard(
        &self,
        scope: &BindScope,
        qualifier: Option<&[IdentRef<'_>]>,
        opts: &ast::WildcardAdditionalOptions,
        aliases: &mut SelectAliases,
    ) -> exn::Result<Vec<NamedExpr>, SqlError> {
        let mut candidates: Vec<_> = scope
            .cols
            .iter()
            .filter(|c| {
                !c.hidden
                    && match qualifier {
                        None => !c.qualified_only,
                        Some(q) => c.matches_qualifier(q),
                    }
            })
            .collect();
        if candidates.is_empty() && qualifier.is_some() {
            exn::bail!(SqlError::invalid_sql("Unknown wildcard qualifier").with_span(opts.span));
        }
        if let Some(pattern) = &opts.columns_pattern {
            let names = candidates.iter().map(|col| col.orig_name.as_str());
            let mut hits = goose_function::regex_matches_each(pattern, "i", names)
                .map_err(|err| SqlError::at_span(SqlError::from_function(err), opts.span))?
                .into_iter();
            candidates.retain(|_| hits.next() == Some(true));
            if candidates.is_empty() {
                exn::bail!(
                    SqlError::invalid_sql(format!("No columns matched COLUMNS('{pattern}')"))
                        .with_span(opts.span)
                );
            }
        }
        if let Some(ilike) = &opts.opt_ilike {
            let pattern = goose_ir::ScalarValue::Utf8(ilike.pattern.to_lowercase());
            let mut matched = Vec::new();
            for col in candidates {
                let value = goose_ir::ScalarValue::Utf8(col.orig_name.to_lowercase());
                let hit = goose_function::FuncRegistry::get()
                    .eval_scalar_func(
                        goose_ir::ScalarFunc::Like,
                        &[value, pattern.clone()],
                        &goose_ir::DataType::Boolean,
                    )
                    .map_err(SqlError::from_function)?;
                if hit == goose_ir::ScalarValue::Boolean(true) {
                    matched.push(col);
                }
            }
            if matched.is_empty() {
                exn::bail!(SqlError::invalid_sql("No columns matched wildcard pattern"));
            }
            candidates = matched;
        }
        let renames = match &opts.opt_rename {
            Some(ast::RenameSelectItem::Single(r)) => std::slice::from_ref(r),
            Some(ast::RenameSelectItem::Multiple(rs)) => rs.as_slice(),
            None => &[],
        };
        let mut names = std::collections::HashMap::new();
        for rename in renames {
            let name = IdentRef::from(&rename.ident);
            let mut cols = candidates.iter().filter(|c| name.matches(&c.orig_name));
            let col = cols.next().ok_or_else(|| {
                SqlError::invalid_sql(format!("Unknown wildcard column '{}'", name.value))
            })?;
            if cols.next().is_some() {
                exn::bail!(SqlError::ambiguous_column(format!(
                    "Ambiguous wildcard rename '{}'",
                    name.value
                )));
            }
            if names
                .insert(col.id, crate::binder::declared_name(&rename.alias))
                .is_some()
            {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Duplicate wildcard rename '{}'",
                    name.value
                )));
            }
        }
        let excluded = collect_excluded_wildcard_cols(opts);
        if candidates.iter().any(|col| {
            names.contains_key(&col.id)
                && excluded
                    .iter()
                    .any(|path| matches_wildcard_column(path, col))
        }) {
            exn::bail!(SqlError::invalid_sql(
                "Cannot rename an excluded wildcard column"
            ));
        }
        let replacements = self.collect_wildcard_replacements(scope, opts)?;
        for path in &excluded {
            if !candidates.iter().any(|c| matches_wildcard_column(path, c)) {
                let name = path
                    .iter()
                    .map(|part| part.value)
                    .collect::<Vec<_>>()
                    .join(".");
                exn::bail!(SqlError::invalid_sql(format!(
                    "Unknown wildcard column '{name}'"
                )));
            }
        }
        for &(name, _) in &replacements {
            let mut matching = candidates.iter().filter(|c| name.matches(&c.orig_name));
            let Some(column) = matching.next() else {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Unknown wildcard column '{}'",
                    name.value
                )));
            };
            if matching.next().is_some() {
                exn::bail!(SqlError::ambiguous_column(format!(
                    "Ambiguous wildcard replacement target '{}'",
                    name.value
                )));
            }
            if excluded
                .iter()
                .any(|path| matches_wildcard_column(path, column))
                || replacements
                    .iter()
                    .filter(|(target, _)| target.matches(&column.orig_name))
                    .nth(1)
                    .is_some()
            {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Conflicting wildcard replacement for '{}'",
                    name.value
                )));
            }
        }
        let mut expanded = Vec::new();
        for col in candidates {
            if excluded
                .iter()
                .any(|path| matches_wildcard_column(path, col))
            {
                continue;
            }
            let expr = replacements
                .iter()
                .find(|(name, _)| name.matches(&col.orig_name))
                .map(|(_, expr)| expr.clone())
                .unwrap_or_else(|| col_with_id(col.id, None, &col.ir_name, col.data_type.clone()));
            let output = if let Some(name) = names.get(&col.id) {
                aliases.push((name.clone(), expr.clone()));
                name
            } else {
                &col.orig_name
            };
            expanded.push(NamedExpr::with_name(expr, output).at(opts.span));
        }
        if expanded.is_empty() && !excluded.is_empty() {
            exn::bail!(SqlError::invalid_sql("Wildcard excluded every column"));
        }
        Ok(expanded)
    }

    fn collect_wildcard_replacements<'a>(
        &self,
        scope: &BindScope,
        opts: &'a ast::WildcardAdditionalOptions,
    ) -> exn::Result<Vec<(IdentRef<'a>, Expr)>, SqlError> {
        let Some(rep) = &opts.opt_replace else {
            return Ok(Vec::new());
        };
        rep.items
            .iter()
            .map(|item| {
                let name = IdentRef::from(&item.column_name);
                Ok((name, self.bind_expr(&item.expr, scope)?))
            })
            .collect()
    }

    pub(super) fn lift_unnests(
        &mut self,
        plan: LogicalPlan,
        scope: &mut BindScope,
        projections: &mut [NamedExpr],
        aliases: &mut SelectAliases,
    ) -> exn::Result<LogicalPlan, SqlError> {
        if !projections
            .iter()
            .any(|p| self.specials.borrow().contains_unnest(&p.expr))
        {
            return Ok(plan);
        }
        let mut arrays = Vec::new();
        let mut fields = Vec::new();
        let schema = plan.schema();
        let mut lift = |expr: Expr| {
            let has_illegal_unnest = {
                let specials = self.specials.borrow();
                expr.any_expr(&mut |e| match e {
                    Expr::Aggregate {
                        args,
                        filter,
                        order_by,
                        ..
                    } => args
                        .iter()
                        .chain(order_by.iter().map(|s| &s.expr))
                        .chain(filter.as_deref())
                        .any(|a| specials.contains_unnest(a)),
                    Expr::Column { id, .. } => {
                        specials.windows.get(id).is_some_and(|(_, w)| {
                            w.expressions().any(|we| specials.contains_unnest(we))
                        }) || specials
                            .groupings
                            .get(id)
                            .is_some_and(|args| args.iter().any(|a| specials.contains_unnest(a)))
                    }
                    Expr::ScalarFunction {
                        func: ScalarFunc::Unnest,
                        args,
                        ..
                    } => args.iter().any(|arg| {
                        specials.contains_unnest(arg)
                            || specials.contains_aggregate(arg)
                            || specials.contains_grouping(arg)
                            || specials.contains_window(arg)
                    }),
                    _ => false,
                })
            };
            if has_illegal_unnest {
                exn::bail!(SqlError::invalid_sql(
                    "UNNEST cannot nest with UNNEST, aggregate, grouping, or window functions"
                ));
            }
            try_transform_expr_up::<exn::Exn<SqlError>, _>(expr, &mut |mut node| {
                let Expr::ScalarFunction {
                    func: ScalarFunc::Unnest,
                    args,
                    ..
                } = &mut node
                else {
                    return Ok(Transformed::no(node));
                };
                let arg = args
                    .pop()
                    .ok_or_else(|| SqlError::invalid_sql("UNNEST requires an array"))?;
                let index = if let Some(i) = arrays.iter().position(|a| a == &arg) {
                    i
                } else {
                    let field = self.unnest_field(&schema);
                    arrays.push(arg);
                    fields.push(field);
                    arrays.len() - 1
                };
                Ok(Transformed::yes(col_ref(&fields[index])))
            })
            .map(|r| r.data)
        };
        for item in projections {
            item.expr = lift(item.expr.take())?;
            item.aliased |= item.expr.output_name() != item.name;
        }
        for (_, alias) in aliases {
            *alias = lift(alias.take())?;
        }
        scope.cols.extend(fields.iter().map(|f| ScopeCol {
            id: f.column_id(),
            qualified_only: true,
            hidden: true,
            qualifier_parts: Vec::new(),
            qualifier_suffixes: false,
            orig_name: f.name.clone(),
            ir_name: f.name.clone(),
            data_type: DataType::Variant,
            nullable: true,
        }));
        goose_ir::plan::validate_unnest_fields(&schema, &arrays, &fields)
            .map_err(SqlError::from)?;
        Ok(LogicalPlan::Unnest {
            mode: goose_ir::UnnestMode::Unnest,
            outer_on: None,
            input: Box::new(plan),
            exprs: arrays,
            fields,
        })
    }

    pub(super) fn lift_windows(
        &mut self,
        mut plan: LogicalPlan,
        exprs: Vec<NamedExpr>,
        qualify: Option<Expr>,
    ) -> exn::Result<(LogicalPlan, Vec<NamedExpr>), SqlError> {
        let mut pending_windows = std::mem::take(&mut self.specials.borrow_mut().windows);
        let mut stages: Vec<Vec<(ColumnId, String, WindowExpr)>> = Vec::new();
        let mut lifted: HashMap<ColumnId, Expr> = HashMap::new();
        let visible_len = exprs.len();
        let mut projections = Vec::with_capacity(visible_len);
        let mut qualify_pred = None;
        let input_schema = plan.schema();
        for (idx, item) in exprs
            .into_iter()
            .chain(qualify.map(NamedExpr::unnamed))
            .enumerate()
        {
            let NamedExpr {
                expr,
                name,
                aliased,
                span,
            } = item;
            let result = try_transform_expr_up::<exn::Exn<SqlError>, _>(expr, &mut |node| {
                let Expr::Column { id, .. } = &node else {
                    return Ok(Transformed::no(node));
                };
                if let Some(existing_col) = lifted.get(id) {
                    return Ok(Transformed::yes(existing_col.clone()));
                }
                let Some((_, w)) = pending_windows.remove(id) else {
                    return Ok(Transformed::no(node));
                };
                let stage_idx = stages.iter().position(|stage| {
                    stage[0].2.partition_by == w.partition_by && stage[0].2.order_by == w.order_by
                });
                let column = if let Some((existing_id, existing_name, existing)) = stage_idx
                    .and_then(|i| {
                        stages[i].iter().find(|(_, _, other)| {
                            other.func == w.func
                                && other.args == w.args
                                && other.frame == w.frame
                                && other.filter == w.filter
                                && other.ignore_nulls == w.ignore_nulls
                        })
                    }) {
                    col_with_id(
                        *existing_id,
                        None,
                        existing_name,
                        existing.data_type.clone(),
                    )
                } else {
                    let win_name = loop {
                        let candidate = self.next_unique_col("window");
                        if input_schema.index_of(&candidate).is_none() {
                            break candidate;
                        }
                    };
                    let win_id = next_column_id();
                    let col = col_with_id(win_id, None, &win_name, w.data_type.clone());
                    if let Some(i) = stage_idx {
                        stages[i].push((win_id, win_name, w));
                    } else {
                        stages.push(vec![(win_id, win_name, w)]);
                    }
                    col
                };
                lifted.insert(*id, column.clone());
                Ok(Transformed::yes(column))
            })?;
            if idx < visible_len {
                let is_aliased =
                    aliased || (result.transformed && result.data.output_name() != name);
                projections.push(NamedExpr {
                    expr: result.data,
                    name,
                    aliased: is_aliased,
                    span,
                });
            } else {
                qualify_pred = Some(result.data);
            }
        }
        for stage in stages {
            let mut win_ids = Vec::with_capacity(stage.len());
            let mut win_names = Vec::with_capacity(stage.len());
            let mut window_exprs = Vec::with_capacity(stage.len());
            for (id, name, w) in stage {
                win_ids.push(id);
                win_names.push(name);
                window_exprs.push(w);
            }
            let base_len = plan.schema().len();
            let mut schema =
                WindowExpr::stage_schema(&window_exprs, &win_names, None, &plan.schema())
                    .map_err(SqlError::from)?;
            for (field, win_id) in schema.fields[base_len..].iter_mut().zip(win_ids) {
                field.id = win_id;
            }
            plan = LogicalPlan::Window {
                input: Box::new(plan),
                window_exprs,
                partition_limit: None,
                schema,
            };
        }
        if let Some(predicate) = qualify_pred {
            plan = LogicalPlan::Filter {
                input: Box::new(plan),
                predicate,
            };
        }
        Ok((plan, projections))
    }
}

pub(super) fn build_aggregate_plan(
    mut plan: LogicalPlan,
    grouping: Grouping,
    proj_exprs: Vec<NamedExpr>,
    select: &ast::Select,
    (bound_having, bound_qualify): (Option<Expr>, Option<Expr>),
    visible_len: usize,
    specials: &mut SelectSpecials,
) -> exn::Result<(LogicalPlan, Vec<NamedExpr>, Option<Expr>), SqlError> {
    let mut extracted_aggs: Vec<(ColumnId, Expr)> = Vec::new();
    let mut agg_extracted_windows: HashSet<ColumnId> = HashSet::new();
    let mut rewritten_projs = Vec::with_capacity(proj_exprs.len());
    for pe in proj_exprs {
        rewritten_projs.push(NamedExpr {
            expr: extract_aggregates(
                pe.expr,
                &mut extracted_aggs,
                specials,
                &mut agg_extracted_windows,
            )?,
            ..pe
        });
    }
    let rewritten_having = bound_having
        .map(|h| extract_aggregates(h, &mut extracted_aggs, specials, &mut agg_extracted_windows))
        .transpose()?;
    let rewritten_qualify = bound_qualify
        .map(|q| extract_aggregates(q, &mut extracted_aggs, specials, &mut agg_extracted_windows))
        .transpose()?;

    let aggr_exprs: Vec<Expr> = extracted_aggs.iter().map(|(_, e)| e.clone()).collect();
    let input_schema = plan.schema();
    let (grouping_sets, default_groups, set_id_field) = grouping.plan_sets(&input_schema)?;
    let group_exprs = grouping.exprs.clone();
    let mut group_fields =
        Vec::with_capacity(group_exprs.len() + usize::from(set_id_field.is_some()));
    let mut seen_group_ids = HashSet::new();
    for (idx, g) in group_exprs.iter().enumerate() {
        let mut f = g.to_field(&input_schema).map_err(SqlError::from)?;
        if !grouping_sets.is_empty() && grouping_sets.iter().any(|s| !s.keys.contains(&idx)) {
            f.nullable = true;
        }
        // Preserve the source ColumnId for bare grouped columns (including under
        // ROLLUP/CUBE/GROUPING SETS) so correlated OuterColumn references in SELECT/HAVING
        // resolve to the grouped output by ColumnId.
        let chosen = match g {
            Expr::Column { id, .. } if id.is_bound() && seen_group_ids.insert(*id) => *id,
            _ => {
                let fresh = next_column_id();
                seen_group_ids.insert(fresh);
                fresh
            }
        };
        f.id = chosen;
        group_fields.push(f);
    }
    if let Some(sf) = set_id_field {
        seen_group_ids.insert(sf.column_id());
        group_fields.push(sf);
    }
    let group_ids: Vec<ColumnId> = group_fields.iter().map(Field::column_id).collect();
    let mut agg_fields = Vec::with_capacity(group_fields.len() + extracted_aggs.len());
    agg_fields.extend(group_fields);
    for (agg_id, a) in &extracted_aggs {
        let mut f = a.to_field(&input_schema).map_err(SqlError::from)?;
        f.id = *agg_id;
        agg_fields.push(f);
    }
    let agg_schema = Schema::new(agg_fields);
    let mut resolved_windows: HashSet<ColumnId> = HashSet::new();
    let mut resolve = |expr, clause| -> exn::Result<Expr, SqlError> {
        let resolved = grouping.resolve(expr, &group_ids, specials, &mut resolved_windows)?;
        require_grouped(&resolved, &input_schema, &agg_schema, clause, specials)?;
        Ok(resolved)
    };
    let having = rewritten_having
        .map(|h| resolve(h, "HAVING"))
        .transpose()
        .map_err(|err| SqlError::at_span(err, select.having.as_ref().and_then(|e| e.span)))?;
    let qualify = rewritten_qualify
        .map(|q| resolve(q, "QUALIFY"))
        .transpose()
        .map_err(|err| SqlError::at_span(err, select.qualify.as_ref().and_then(|e| e.span)))?;

    let mut final_projs = Vec::with_capacity(rewritten_projs.len());
    for (idx, rp) in rewritten_projs.into_iter().enumerate() {
        let clause = if idx < visible_len {
            "SELECT"
        } else {
            "ORDER BY"
        };
        let resolved = resolve(rp.expr, clause).map_err(|err| SqlError::at_span(err, rp.span))?;
        let is_aliased = rp.aliased || resolved.output_name() != rp.name;
        final_projs.push(NamedExpr {
            expr: resolved,
            aliased: is_aliased,
            ..rp
        });
    }

    plan = LogicalPlan::Aggregate {
        default_groups,
        input: Box::new(plan),
        group_exprs,
        grouping_sets,
        aggr_exprs,
        schema: agg_schema,
    };

    if let Some(predicate) = having {
        plan = LogicalPlan::Filter {
            input: Box::new(plan),
            predicate,
        };
    }

    Ok((plan, final_projs, qualify))
}

fn matches_wildcard_column(path: &[IdentRef<'_>], column: &ScopeCol) -> bool {
    path.split_last().is_some_and(|(name, qualifier)| {
        name.matches(&column.orig_name)
            && (qualifier.is_empty() || column.matches_qualifier(qualifier))
    })
}

fn collect_excluded_wildcard_cols(opts: &ast::WildcardAdditionalOptions) -> Vec<Vec<IdentRef<'_>>> {
    let mut excluded = Vec::new();
    if let Some(ex) = &opts.opt_exclude {
        let names = match ex {
            ast::ExcludeSelectItem::Single(n) => std::slice::from_ref(n),
            ast::ExcludeSelectItem::Multiple(names) => names.as_slice(),
        };
        excluded.extend(names.iter().map(ident_parts));
    }
    if let Some(ex) = &opts.opt_except {
        excluded.extend(
            std::iter::once(&ex.first_element)
                .chain(&ex.additional_elements)
                .map(|name| vec![IdentRef::from(name)]),
        );
    }
    excluded
}

pub(in crate::binder) fn allocate_cte_id() -> u64 {
    // Independently bound DataFrame plans can be joined in the same query.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

pub(in crate::binder) fn reject_unnest(expr: &Expr, clause: &str) -> exn::Result<(), SqlError> {
    if expr.contains_unnest() {
        exn::bail!(SqlError::invalid_sql(format!(
            "UNNEST is not allowed in {clause}"
        )));
    }
    Ok(())
}

/// A filtering clause keeps a row only where its condition is TRUE.
pub(in crate::binder) fn require_boolean(expr: &Expr, clause: &str) -> exn::Result<(), SqlError> {
    let ty = expr.get_type();
    if !matches!(ty, DataType::Boolean | DataType::Null) {
        exn::bail!(SqlError::type_mismatch(format!(
            "{clause} condition must be BOOLEAN, got {ty}"
        )));
    }
    Ok(())
}

/// After aggregation a clause may read only grouping keys and aggregate results,
/// including through correlated references from nested subqueries.
fn find_ungrouped(
    root: &Expr,
    input: &Schema,
    schema: &Schema,
    specials: &SelectSpecials,
) -> Option<String> {
    let mut ungrouped = None;
    root.any_expr(&mut |e| match e {
        Expr::Column { id, .. } if specials.windows.contains_key(id) => false,
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } if schema
            .resolve_column(*id, qualifier.as_deref(), name)
            .is_none() =>
        {
            ungrouped = Some(name.clone());
            true
        }
        Expr::ScalarSubquery(plan)
        | Expr::Exists { subquery: plan, .. }
        | Expr::InSubquery { subquery: plan, .. } => {
            ungrouped = ungrouped_outer_reference(plan, input, schema);
            ungrouped.is_some()
        }
        _ => false,
    });
    ungrouped
}

fn require_grouped(
    expr: &Expr,
    input: &Schema,
    schema: &Schema,
    clause: &str,
    specials: &SelectSpecials,
) -> exn::Result<(), SqlError> {
    let mut ungrouped = find_ungrouped(expr, input, schema, specials);
    if ungrouped.is_none() && !specials.windows.is_empty() {
        expr.any_expr(&mut |e| {
            if let Expr::Column { id, .. } = e
                && let Some((_, w)) = specials.windows.get(id)
            {
                for we in w.expressions() {
                    if let Some(name) = find_ungrouped(we, input, schema, specials) {
                        ungrouped = Some(name);
                        return true;
                    }
                }
            }
            false
        });
    }
    if let Some(name) = ungrouped {
        exn::bail!(SqlError::invalid_sql(format!(
            "Column \"{name}\" in {clause} must appear in GROUP BY or be used in an aggregate function"
        )));
    }
    Ok(())
}

/// Finds a correlated reference to a pre-aggregation input column that the
/// aggregate does not output. Column ids are unique per bound relation, so the
/// check is independent of how many subquery or LATERAL levels separate them.
#[stacksafe::stacksafe]
fn ungrouped_outer_reference(
    plan: &LogicalPlan,
    input: &Schema,
    grouped: &Schema,
) -> Option<String> {
    // The plan walk visits each operator expression in pre-order. Each root is
    // checked top-down by `expr_ungrouped_outer`, so its descendants are skipped.
    let mut skip = 0usize;
    let mut found = None;
    plan.any_expr(&mut |expr| {
        if skip > 0 {
            skip -= 1;
            return false;
        }
        found = expr_ungrouped_outer(expr, input, grouped);
        expr.any_child(|child| {
            child.any_expr(&mut |_| {
                skip += 1;
                false
            });
            false
        });
        found.is_some()
    });
    found
}

/// An outer column inside a subquery's aggregate is an aggregate argument of the
/// outer query, which dependent-join planning reports on its own; only that
/// aggregate's arguments are exempt, not other uses of the same column.
#[stacksafe::stacksafe]
fn expr_ungrouped_outer(expr: &Expr, input: &Schema, grouped: &Schema) -> Option<String> {
    match expr {
        Expr::Aggregate { .. } => return None,
        Expr::OuterColumn {
            id,
            qualifier,
            name,
            ..
        } if input.index_of_id(*id).is_some()
            && grouped
                .resolve_column(*id, qualifier.as_deref(), name)
                .is_none() =>
        {
            return Some(name.clone());
        }
        Expr::ScalarSubquery(plan)
        | Expr::Exists { subquery: plan, .. }
        | Expr::InSubquery { subquery: plan, .. } => {
            if let Some(name) = ungrouped_outer_reference(plan, input, grouped) {
                return Some(name);
            }
        }
        _ => {}
    }
    let mut found = None;
    expr.any_child(|child| {
        found = expr_ungrouped_outer(child, input, grouped);
        found.is_some()
    });
    found
}

fn extract_aggregates(
    expr: Expr,
    out_aggs: &mut Vec<(ColumnId, Expr)>,
    specials: &mut SelectSpecials,
    extracted_windows: &mut HashSet<ColumnId>,
) -> exn::Result<Expr, SqlError> {
    let res = transform_expr_up_infallible(expr, &mut |node| match node {
        agg @ Expr::Aggregate { .. } => {
            if !agg.any_child(|child| !child.is_deterministic_scalar())
                && let Some((existing_id, existing)) = out_aggs.iter().find(|(_, e)| e == &agg)
            {
                return Transformed::yes(col_with_id(
                    *existing_id,
                    None,
                    existing.output_name(),
                    existing.get_type(),
                ));
            }
            let agg_id = next_column_id();
            let base_name = agg.output_name();
            let dt = agg.get_type();
            out_aggs.push((agg_id, agg));
            Transformed::yes(col_with_id(agg_id, None, base_name, dt))
        }
        Expr::Column { id, .. } if extracted_windows.insert(id) => {
            if let Some((name, mut w)) = specials.windows.remove(&id) {
                for arg in &mut w.args {
                    *arg = extract_aggregates(arg.take(), out_aggs, specials, extracted_windows)
                        .expect("extract_aggregates is infallible");
                }
                for p in &mut w.partition_by {
                    *p = extract_aggregates(p.take(), out_aggs, specials, extracted_windows)
                        .expect("extract_aggregates is infallible");
                }
                for s in &mut w.order_by {
                    s.expr =
                        extract_aggregates(s.expr.take(), out_aggs, specials, extracted_windows)
                            .expect("extract_aggregates is infallible");
                }
                if let Some(f) = &mut w.filter {
                    **f = extract_aggregates(f.take(), out_aggs, specials, extracted_windows)
                        .expect("extract_aggregates is infallible");
                }
                specials.windows.insert(id, (name, w));
            }
            Transformed::no(node)
        }
        other => Transformed::no(other),
    });
    Ok(res.data)
}
