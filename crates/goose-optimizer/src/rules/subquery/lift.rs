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

//! Plan-level subquery lifting entry points, 3VL filter staging, and subquery identity keys.

pub(crate) mod attach;
pub(crate) mod guarded;

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LiteralIdentity;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::WindowExpr;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::map_plan_children;
use goose_ir::properties::LogicalProperties;
use goose_ir::split_conjunction;

use crate::algebra::Scope;
use crate::algebra::expr_is_infallible_folded;
use crate::algebra::expr_with_subqueries_infallible;
use crate::algebra::plan_is_infallible_subquery_mut;
use crate::rules::inline_cte::topo_sort_ctes;
use crate::rules::subquery::Kind;
use crate::rules::subquery::Pulled;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::bind_outer_in;
use crate::rules::subquery::dependent::DependentJoin;
use crate::rules::subquery::dependent::has_deep_binding;
use crate::rules::subquery::guard_tree::not_false_expr;
use crate::rules::subquery::is_subquery;
pub use crate::rules::subquery::lift::guarded::SubqueryGuardPolicy;
pub(crate) use crate::rules::subquery::lift::guarded::collect_shared_scalar_agg_sources;
use crate::rules::subquery::refers_to_left;
use crate::rules::subquery::restore;
use crate::support::bindings::wrap_filter;

// Structural equality omits qualifiers, bound spellings and some literal
// encodings. A lifted expression can use all of them across several scopes.
type FieldIdentity = (ColumnId, Option<String>, String, DataType);

fn mark_cte_safe(scope: &mut Scope, id: u64, schema: Schema) {
    scope.insert(
        id,
        LogicalProperties {
            infallible: true,
            schema: Some(Arc::new(schema)),
            ..LogicalProperties::default()
        },
    );
}

#[stacksafe::stacksafe]
fn collect_outer_cte_refs(plan: &LogicalPlan, scope: &mut Scope) {
    match plan {
        LogicalPlan::CteRef { id, schema } => {
            mark_cte_safe(scope, *id, schema.clone());
        }
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Window { input, .. } => collect_outer_cte_refs(input, scope),
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            ..
        } => {
            collect_outer_cte_refs(left, scope);
            collect_outer_cte_refs(right, scope);
        }
        _ => {}
    }
}

/// Whether an `EXISTS` / `NOT EXISTS` subquery can fail on its own even when the outer probe side
/// is empty (i.e. it contains a fallible expression that does not depend on an outer correlation).
fn exists_needs_empty_outer_guard(subquery: &LogicalPlan, safe_ctes: &mut Scope) -> bool {
    let mut node = subquery;
    while let LogicalPlan::Project { input, .. } | LogicalPlan::Limit { input, .. } = node {
        node = input;
    }
    if let LogicalPlan::Filter { input, predicate } = node
        && predicate.any_expr(&mut |e| matches!(e, Expr::OuterColumn { .. }))
        && plan_is_infallible_subquery_mut(input, safe_ctes)
    {
        return false;
    }
    !plan_is_infallible_subquery_mut(subquery, safe_ctes)
}

#[cfg(feature = "test-utils")]
std::thread_local! {
    pub static TEST_IDENTITY_PLANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub static TEST_IDENTITY_SCHEMAS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub static TEST_IDENTITY_FIELDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Default, PartialEq, Eq, Hash)]
pub struct SubqueryIdentity {
    names: Vec<(Option<String>, String)>,
    schemas: Vec<Vec<FieldIdentity>>,
    literals: Vec<LiteralIdentity>,
}

impl SubqueryIdentity {
    #[cfg(feature = "test-utils")]
    pub fn schema_count(&self) -> usize {
        self.schemas.len()
    }

    #[cfg(feature = "test-utils")]
    pub fn schema_field_count(&self) -> usize {
        self.schemas.iter().map(Vec::len).sum()
    }

    #[cfg(feature = "test-utils")]
    pub fn literal_count(&self) -> usize {
        self.literals.len()
    }

    fn literal(&mut self, value: &ScalarValue) {
        // All other scalar values already compare by physical representation.
        if LiteralIdentity::needs_representation_identity(value) {
            self.literals.push(LiteralIdentity(value.clone()));
        }
    }

    fn fields(&mut self, fields: &[Field]) {
        #[cfg(feature = "test-utils")]
        {
            TEST_IDENTITY_SCHEMAS.set(TEST_IDENTITY_SCHEMAS.get() + 1);
            TEST_IDENTITY_FIELDS.set(TEST_IDENTITY_FIELDS.get() + fields.len());
        }
        self.schemas.push(
            fields
                .iter()
                .map(|f| {
                    (
                        f.id,
                        f.qualifier.clone(),
                        f.name.clone(),
                        f.data_type.clone(),
                    )
                })
                .collect(),
        );
    }

    #[stacksafe::stacksafe]
    fn plan(&mut self, plan: &LogicalPlan) {
        #[cfg(feature = "test-utils")]
        TEST_IDENTITY_PLANS.set(TEST_IDENTITY_PLANS.get() + 1);
        // Inherited fields are already recorded at their defining operator.
        // Values and empty-input grouping defaults live outside the expression walk.
        match plan {
            LogicalPlan::Values { schema, rows }
            | LogicalPlan::Aggregate {
                schema,
                default_groups: rows,
                ..
            } => {
                self.fields(&schema.fields);
                for value in rows.iter().flatten() {
                    self.literal(value);
                }
            }
            LogicalPlan::CteRef { schema, .. }
            | LogicalPlan::Window { schema, .. }
            | LogicalPlan::Project { schema, .. }
            | LogicalPlan::Join { schema, .. }
            | LogicalPlan::Union { schema, .. } => self.fields(&schema.fields),
            LogicalPlan::TableScan(spec) => self.fields(&spec.projected_schema().fields),
            LogicalPlan::Unnest { fields, .. } => self.fields(fields),
            LogicalPlan::WithCtes { .. }
            | LogicalPlan::Filter { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Limit { .. } => {}
        }
        plan.any_direct_expr(&mut |node| self.record(node));
        for child in plan.children() {
            self.plan(child);
        }
    }

    fn record(&mut self, e: &Expr) -> bool {
        match e {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            }
            | Expr::OuterColumn {
                id,
                qualifier,
                name,
                ..
            } if id.is_bound() => {
                self.names.push((qualifier.clone(), name.clone()));
            }
            Expr::Literal(v) => self.literal(v),
            Expr::ScalarSubquery(p)
            | Expr::Exists { subquery: p, .. }
            | Expr::InSubquery { subquery: p, .. } => self.plan(p),
            _ => {}
        }
        false
    }
}

pub fn subquery_key(expr: &Expr) -> (Expr, SubqueryIdentity) {
    let mut identity = SubqueryIdentity::default();
    expr.any_expr(&mut |node| identity.record(node));
    (expr.clone(), identity)
}

impl Rewrite {
    pub(crate) fn lift_filter_conjunct(
        &mut self,
        mut base: LogicalPlan,
        mut expr: Expr,
    ) -> Result<LogicalPlan, IrError> {
        match &mut expr {
            Expr::Exists { subquery, negated } => {
                base = self
                    .attach(base, subquery.take(), Kind::Exists, *negated, None, true)?
                    .0;
            }
            Expr::InSubquery {
                comparison: goose_ir::BinaryOp::Eq,
                expr,
                subquery,
                negated: false,
            } => {
                let probe = self.expr(expr.take(), &mut base)?;
                base = self
                    .attach(base, subquery.take(), Kind::In, false, Some(probe), true)?
                    .0;
            }
            _ => {
                let rewritten = self.expr(expr, &mut base)?;
                base = wrap_filter(base, vec![rewritten]);
            }
        }
        Ok(base)
    }

    fn with_shared_scalar_agg_sources<T>(
        &mut self,
        shared: HashSet<LogicalPlan>,
        f: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let saved = std::mem::replace(&mut self.shared_scalar_agg_sources, shared);
        let result = f(self);
        self.shared_scalar_agg_sources = saved;
        result
    }

    /// Plans a subquery body, whose scalar aggregates have no siblings here.
    pub(crate) fn plan_unshared(&mut self, node: LogicalPlan) -> Result<LogicalPlan, IrError> {
        self.with_shared_scalar_agg_sources(HashSet::new(), |this| this.plan(node))
    }

    pub(crate) fn guard_policy(&self, expr: &Expr) -> SubqueryGuardPolicy {
        SubqueryGuardPolicy::classify(expr, &self.shared_scalar_agg_sources)
    }

    #[stacksafe::stacksafe]
    pub(crate) fn plan(&mut self, mut node: LogicalPlan) -> Result<LogicalPlan, IrError> {
        // Keep CTEs lifted inside a WITH block scoped to that WITH block so they can
        // legally reference its local CTE definitions in topological order.
        if let LogicalPlan::WithCtes { ctes, body } = &mut node {
            let saved = std::mem::take(&mut self.lifted_ctes);
            let saved_safe = self.safe_ctes.clone();
            let result = (|| -> Result<(), IrError> {
                let mut out_ctes = Vec::with_capacity(ctes.len());
                for mut cte in std::mem::take(ctes) {
                    let plan = self.plan(cte.plan)?;
                    let cte_lifted = std::mem::take(&mut self.lifted_ctes);
                    cte.plan = plan;
                    if plan_is_infallible_subquery_mut(&cte.plan, &mut self.safe_ctes) {
                        mark_cte_safe(&mut self.safe_ctes, cte.id, cte.plan.schema());
                    }
                    out_ctes.extend(cte_lifted);
                    out_ctes.push(cte);
                }
                let body_plan = self.plan(body.take())?;
                let body_lifted = std::mem::take(&mut self.lifted_ctes);
                **body = body_plan;
                out_ctes.extend(body_lifted);
                *ctes = topo_sort_ctes(out_ctes);
                Ok(())
            })();
            self.lifted_ctes = saved;
            self.safe_ctes = saved_safe;
            result?;
            return Ok(node);
        }
        if let LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Cross | JoinType::Inner | JoinType::Left),
            ..
        } = &node
            && right.any_expr(&mut |e| matches!(e, Expr::OuterColumn { .. }) || is_subquery(e))
            && has_deep_binding(right, &left.schema_ref())
        {
            node = self.bind_deep_lateral(node)?;
        }
        node = map_plan_children(node, |child| Ok(Transformed::yes(self.plan(child)?)))?.data;
        self.plan_node(node)
    }

    // A query nested in a lateral input reads the left row from more than one scope away.
    // Bind those references before lowering the nested query, which sees only its own parent.
    #[stacksafe::stacksafe]
    fn bind_deep_lateral(&mut self, mut node: LogicalPlan) -> Result<LogicalPlan, IrError> {
        let LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            schema,
        } = &mut node
        else {
            return Err(IrError::invalid_plan("Expected lateral join"));
        };
        let original = schema.clone();
        **left = self.plan(left.take())?;
        self.share_outer(left);
        let left_schema = left.schema();
        let Pulled {
            plan, predicates, ..
        } = DependentJoin::new((**left).clone(), right, self)?.eliminate(right.take(), self)?;
        **right = plan;
        let mut conditions = predicates
            .into_iter()
            .map(|p| bind_outer_in(p, Some(&left_schema)))
            .collect::<Result<Vec<_>, _>>()?;
        conditions.extend(condition.take());
        *condition = combine_conjunction(conditions);
        let mut join_type = kind.schema_join_type();
        if join_type == JoinType::Cross {
            join_type = JoinType::Inner;
        }
        *kind = goose_ir::JoinKind::Regular(join_type);
        *schema = Schema::new(join_type.output_columns(
            left_schema.fields,
            right.schema().fields,
            |f| f.nullable = true,
        ));
        self.changed = true;
        Ok(restore(node, original))
    }

    fn plan_node(&mut self, mut node: LogicalPlan) -> Result<LogicalPlan, IrError> {
        self.reserved
            .extend(node.schema_ref().fields.iter().map(|f| f.name.clone()));
        let result = match &mut node {
            LogicalPlan::Join {
                kind:
                    goose_ir::JoinKind::Regular(
                        JoinType::Inner
                        | JoinType::Left
                        | JoinType::Right
                        | JoinType::Full
                        | JoinType::LeftSemi
                        | JoinType::LeftAnti,
                    ),
                condition,
                ..
            } if condition
                .as_ref()
                .is_some_and(|p| p.any_expr(&mut is_subquery)) =>
            {
                self.lift_join_on(node)?
            }

            LogicalPlan::Join {
                left,
                right,
                kind: goose_ir::JoinKind::Regular(join_type),
                ..
            } if matches!(
                join_type,
                JoinType::Cross | JoinType::Inner | JoinType::Left
            ) && refers_to_left(right, left) =>
            {
                self.lateral(node)?
            }
            LogicalPlan::Filter { input, predicate } if predicate.any_expr(&mut is_subquery) => {
                let original = input.schema();
                let shared = collect_shared_scalar_agg_sources(std::iter::once(&*predicate));
                let mut filter_safe_ctes = self.safe_ctes.clone();
                collect_outer_cte_refs(input, &mut filter_safe_ctes);
                self.with_shared_scalar_agg_sources(shared, |this| {
                    let conjuncts = split_conjunction(predicate.take());
                    if conjuncts.iter().all(|e| {
                        expr_with_subqueries_infallible(e, &original, &mut filter_safe_ctes)
                    }) {
                        let (with, plain): (Vec<_>, _) = conjuncts
                            .into_iter()
                            .partition(|e| e.any_expr(&mut is_subquery));
                        let mut base = wrap_filter(input.take(), plain);
                        for expr in with {
                            base = this.lift_filter_conjunct(base, expr)?;
                        }
                        return Ok(restore(base, original));
                    }

                    if let Some(lifted) = this.try_lift_with_non_cross_guard(
                        input,
                        &conjuncts,
                        &original,
                        &mut filter_safe_ctes,
                    )? {
                        return Ok(lifted);
                    }

                    // Preserve strict 3VL short-circuiting whenever any conjunct can fail:
                    // - Dropping `FALSE` is always sound (`FALSE AND x = FALSE`).
                    // - Dropping `UNKNOWN` (`NULL`) is sound iff `!expr.nullable` OR no later
                    //   conjunct can fail.
                    // - For an infallible nullable plain conjunct before a fallible conjunct,
                    //   filtering `expr IS NOT FALSE` drops `FALSE` rows up front while keeping
                    //   `TRUE` and `UNKNOWN` rows so the later fallible conjunct still fires on
                    //   `UNKNOWN`, and deferring `expr` to the end rejects `UNKNOWN` afterwards.
                    let mut base = input.take();
                    let mut deferred_null_checks = Vec::new();
                    let mut has_leading_filter = false;
                    let mut iter = conjuncts.into_iter();
                    while let Some(expr) = iter.next() {
                        let rest_has_fallible = iter.as_slice().iter().any(|e| {
                            !expr_with_subqueries_infallible(e, &original, &mut filter_safe_ctes)
                        });
                        let cur_schema = base.schema();
                        if !expr.any_expr(&mut is_subquery) {
                            let infallible = expr_is_infallible_folded(&expr, &cur_schema, true);
                            if !rest_has_fallible || (infallible && !expr.nullable(&cur_schema)) {
                                base = wrap_filter(base, vec![expr]);
                                has_leading_filter = true;
                                continue;
                            }
                            let plain_more = iter
                                .as_slice()
                                .iter()
                                .take_while(|e| !e.any_expr(&mut is_subquery))
                                .count();
                            let after_plain_has_fallible =
                                iter.as_slice()[plain_more..].iter().any(|e| {
                                    !expr_with_subqueries_infallible(
                                        e,
                                        &original,
                                        &mut filter_safe_ctes,
                                    )
                                });
                            if plain_more > 0 && !after_plain_has_fallible {
                                let mut run = Vec::with_capacity(1 + plain_more);
                                run.push(expr);
                                for _ in 0..plain_more {
                                    run.push(iter.next().unwrap());
                                }
                                base = wrap_filter(base, vec![combine_conjunction(run).unwrap()]);
                                has_leading_filter = true;
                                continue;
                            }
                            if infallible
                                && !matches!(expr, Expr::Literal(_))
                                && matches!(iter.as_slice().first(), Some(Expr::Exists { .. }))
                            {
                                let not_false = not_false_expr(expr.clone(), &cur_schema);
                                base = wrap_filter(base, vec![not_false]);
                                deferred_null_checks.push(expr);
                                has_leading_filter = true;
                                continue;
                            }
                        } else if !(rest_has_fallible && expr.nullable(&cur_schema)) {
                            let needs_guard = has_leading_filter
                                && match &expr {
                                    Expr::Exists { subquery, .. } => {
                                        exists_needs_empty_outer_guard(
                                            subquery,
                                            &mut filter_safe_ctes,
                                        )
                                    }
                                    _ => !expr_with_subqueries_infallible(
                                        &expr,
                                        &cur_schema,
                                        &mut filter_safe_ctes,
                                    ),
                                };
                            if needs_guard {
                                let guarded =
                                    this.guarded_expr(expr, &mut base, Some(&lit(true)))?;
                                base = wrap_filter(base, vec![guarded]);
                            } else {
                                base = this.lift_filter_conjunct(base, expr)?;
                            }
                            has_leading_filter = true;
                            continue;
                        }
                        // The remaining conjuncts short-circuit as one guarded expression.
                        let mut remaining = vec![expr];
                        remaining.extend(iter);
                        let guard = has_leading_filter.then(|| lit(true));
                        let pred = this.guarded_expr(
                            combine_conjunction(remaining).unwrap(),
                            &mut base,
                            guard.as_ref(),
                        )?;
                        base = wrap_filter(base, vec![pred]);
                        break;
                    }
                    base = wrap_filter(base, deferred_null_checks);
                    Ok(restore(base, original))
                })?
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } if exprs.iter().any(|e| e.any_expr(&mut is_subquery)) => {
                let shared = collect_shared_scalar_agg_sources(exprs.iter());
                let mut base = input.take();
                let out = self.with_shared_scalar_agg_sources(shared, |this| {
                    std::mem::take(exprs)
                        .into_iter()
                        .map(|e| this.expr(e, &mut base))
                        .collect::<Result<_, _>>()
                })?;
                LogicalPlan::Project {
                    input: Box::new(base),
                    exprs: out,
                    schema: std::mem::replace(schema, Schema::empty()),
                }
            }
            LogicalPlan::Unnest {
                mode,
                outer_on,
                input,
                exprs,
                fields,
            } if exprs.iter().any(|e| e.any_expr(&mut is_subquery)) => {
                let mut base = input.take();
                let original = base.schema();
                let mut new_exprs = Vec::with_capacity(exprs.len());
                for expr in std::mem::take(exprs) {
                    new_exprs.push(self.expr(expr, &mut base)?);
                }
                let output = LogicalPlan::Unnest {
                    mode: *mode,
                    outer_on: outer_on.clone(),
                    input: Box::new(base),
                    exprs: new_exprs,
                    fields: fields.clone(),
                };
                // Correlation and scalar-subquery columns are private to the expansion.
                let mut schema = original;
                schema.fields.extend(fields.iter().cloned());
                LogicalPlan::Project {
                    input: Box::new(output),
                    exprs: schema.fields.iter().map(col_ref).collect(),
                    schema,
                }
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                partition_limit,
                schema,
            } if window_exprs
                .iter()
                .flat_map(WindowExpr::expressions)
                .any(|e| e.any_expr(&mut is_subquery)) =>
            {
                let mut base = input.take();
                // Shared partition and order keys must keep the same materialized column
                // across all functions in this stage, including scalar subqueries.
                let mut keys = HashMap::<_, Expr>::new();
                for window in window_exprs.iter_mut() {
                    self.guard_filtered_arguments(
                        &mut window.args,
                        &mut [],
                        &mut window.filter,
                        &mut base,
                    )?;
                    for expr in window.expressions_mut() {
                        if expr.any_expr(&mut is_subquery) {
                            let key = subquery_key(expr);
                            if let Some(rewritten) = keys.get(&key) {
                                *expr = rewritten.clone();
                            } else {
                                *expr = self.expr(expr.take(), &mut base)?;
                                keys.insert(key, expr.clone());
                            }
                        }
                    }
                }
                let original = std::mem::replace(schema, Schema::empty());
                let base_schema = base.schema_ref();
                let orig_win_start = original.len().saturating_sub(window_exprs.len());
                let win_names: Vec<&str> = original.fields[orig_win_start..]
                    .iter()
                    .map(|f| f.name.as_str())
                    .collect();
                let mut schema = WindowExpr::stage_schema(
                    window_exprs,
                    &win_names,
                    *partition_limit,
                    &base_schema,
                )?;
                for (field, orig_f) in schema
                    .fields
                    .get_mut(base_schema.len()..)
                    .ok_or_else(|| IrError::invalid_plan("Invalid window output width"))?
                    .iter_mut()
                    .zip(&original.fields[orig_win_start..])
                {
                    field.id = orig_f.id;
                }
                restore(
                    LogicalPlan::Window {
                        input: Box::new(base),
                        window_exprs: std::mem::take(window_exprs),
                        partition_limit: *partition_limit,
                        schema,
                    },
                    original,
                )
            }
            LogicalPlan::Aggregate {
                default_groups,
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                schema,
            } if group_exprs
                .iter()
                .chain(aggr_exprs.iter())
                .any(|e| e.any_expr(&mut is_subquery)) =>
            {
                let mut base = input.take();
                let group_exprs = std::mem::take(group_exprs)
                    .into_iter()
                    .map(|e| self.expr(e, &mut base))
                    .collect::<Result<Vec<_>, _>>()?;
                let aggr_exprs = std::mem::take(aggr_exprs)
                    .into_iter()
                    .map(|e| self.aggregate_expr(e, &mut base))
                    .collect::<Result<Vec<_>, _>>()?;
                LogicalPlan::Aggregate {
                    default_groups: std::mem::take(default_groups),
                    input: Box::new(base),
                    group_exprs,
                    grouping_sets: std::mem::take(grouping_sets),
                    aggr_exprs,
                    schema: std::mem::replace(schema, Schema::empty()),
                }
            }
            _ => return Ok(node),
        };
        self.changed = true;
        Ok(result)
    }
}
