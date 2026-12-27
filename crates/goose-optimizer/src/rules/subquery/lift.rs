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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::WindowExpr;
use goose_ir::cast;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::map_expr_children;
use goose_ir::map_plan_children;
use goose_ir::next_column_id;
use goose_ir::properties::LogicalProperties;
use goose_ir::split_conjunction;
use goose_ir::unary;

use super::InnerColumns;
use super::Kind;
use super::Pulled;
use super::Rewrite;
use super::bind_outer_in;
use super::conditional;
use super::has_outer;
use super::has_parent_reference;
use super::is_subquery;
use super::project;
use super::restore;
use super::split_correlation_predicates_in;
use crate::algebra::Scope;
use crate::algebra::expr_is_infallible_folded;
use crate::algebra::expr_with_subqueries_infallible;
use crate::algebra::plan_is_infallible_subquery_mut;
use crate::support::bindings::wrap_filter;

// Structural equality omits qualifiers, bound spellings and some literal
// encodings. A lifted expression can use all of them across several scopes.
type FieldIdentity = (ColumnId, Option<String>, String, DataType);

fn total_scalar(expr: &Expr, schema: &Schema) -> bool {
    !expr.any_expr(&mut |node| {
        matches!(node, Expr::OuterColumn { .. } | Expr::Aggregate { .. }) || is_subquery(node)
    }) && crate::support::bindings::total(expr, schema)
}

/// Returns the canonical base scan of an uncorrelated, guaranteed-single-row,
/// infallible scalar aggregate subquery that `MergeSameTableAggregates` can fuse
/// with sibling scalar aggregates over the same scan.
fn fusible_infallible_scalar_agg_source(mut plan: &LogicalPlan) -> Option<LogicalPlan> {
    if has_parent_reference(plan) {
        return None;
    }
    while let LogicalPlan::Project { input, exprs, .. } = plan {
        let schema = input.schema_ref();
        if exprs
            .iter()
            .any(|e| crate::support::bindings::slot(e, &schema).is_none())
        {
            return None;
        }
        plan = input;
    }
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        default_groups,
        ..
    } = plan
    else {
        return None;
    };
    if !group_exprs.is_empty() || !grouping_sets.is_empty() || !default_groups.is_empty() {
        return None;
    }
    let input_schema = input.schema_ref();
    for aggr in aggr_exprs {
        let Expr::Aggregate {
            func,
            args,
            filter: None,
            order_by,
            ..
        } = aggr
        else {
            return None;
        };
        if func.is_extended() || !order_by.is_empty() {
            return None;
        }
        let infallible_agg = match (func, args.as_slice()) {
            (AggFunc::Count, [] | [_]) => true,
            (AggFunc::Avg | AggFunc::Min | AggFunc::Max, [_]) => true,
            (AggFunc::Sum, [arg]) => {
                matches!(arg.get_type(), DataType::Float32 | DataType::Float64)
            }
            _ => false,
        };
        if !infallible_agg {
            return None;
        }
        if !args.iter().all(|arg| total_scalar(arg, &input_schema)) {
            return None;
        }
    }
    let mut source = input.as_ref();
    while let LogicalPlan::Filter { input, predicate } = source {
        if !total_scalar(predicate, &input.schema_ref()) {
            return None;
        }
        source = input;
    }
    let LogicalPlan::TableScan(scan) = source else {
        return None;
    };
    let full_schema = crate::support::bindings::scan_schema(scan);
    if scan.limit.is_none()
        && scan.key_sets.is_empty()
        && scan.filters.iter().all(|f| total_scalar(f, &full_schema))
    {
        crate::support::bindings::canonical(&LogicalPlan::TableScan(TableScanSpec::new(
            &scan.table_name,
            scan.schema.clone(),
        )))
    } else {
        None
    }
}

fn collect_shared_scalar_agg_sources<'a>(
    exprs: impl IntoIterator<Item = &'a Expr>,
) -> HashSet<LogicalPlan> {
    let mut counts = HashMap::<LogicalPlan, usize>::new();
    for expr in exprs {
        expr.any_expr(&mut |node| {
            if let Expr::ScalarSubquery(sub) = node
                && let Some(source) = fusible_infallible_scalar_agg_source(sub)
            {
                *counts.entry(source).or_default() += 1;
            }
            false
        });
    }
    counts
        .into_iter()
        .filter_map(|(source, count)| (count >= 2).then_some(source))
        .collect()
}

fn expr_infallible_in_scope(expr: &Expr, schema: &Schema) -> bool {
    expr_is_infallible_folded(expr, schema, true)
}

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

fn expr_needs_guard(expr: &Expr, shared_sources: &HashSet<LogicalPlan>) -> bool {
    expr.any_expr(&mut |node| match node {
        Expr::ScalarSubquery(sub) => {
            fusible_infallible_scalar_agg_source(sub).is_none_or(|s| !shared_sources.contains(&s))
        }
        Expr::Exists { .. } | Expr::InSubquery { .. } => true,
        _ => false,
    })
}

#[derive(PartialEq, Eq, Hash)]
enum LiteralEncoding {
    Float32(u32),
    Float64(u64),
    Decimal128(i128, u8, i8),
    Variant(Vec<u8>),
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
    literals: Vec<LiteralEncoding>,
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
        self.literals.push(match value {
            ScalarValue::Float32(v) => LiteralEncoding::Float32(v.to_bits()),
            ScalarValue::Float64(v) => LiteralEncoding::Float64(v.to_bits()),
            ScalarValue::Decimal128(v, p, s) => LiteralEncoding::Decimal128(*v, *p, *s),
            ScalarValue::Variant(v) => LiteralEncoding::Variant(v.as_bytes().to_vec()),
            // All other scalar values already compare by physical representation.
            _ => return,
        });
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

// CASE evaluates arms in order. Drop statically unreachable subqueries before
// lifting them would add an unconditional cardinality check to the input.
fn simplify_case(mut node: Expr) -> Result<Transformed<Expr>, IrError> {
    let Expr::Case {
        operand,
        when_then,
        else_expr,
        data_type,
    } = &mut node
    else {
        return Ok(Transformed::no(node));
    };
    let mut changed = false;
    let mut keep = Vec::new();
    for (when, then) in std::mem::take(when_then) {
        let comparison;
        let guard = if let Some(base) = operand.as_deref() {
            comparison = base.clone().eq(when.clone());
            &comparison
        } else {
            &when
        };
        let guard =
            super::super::constant_folding::fold_expr(guard.clone(), &Schema::empty())?.data;
        match guard {
            Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_)) => changed = true,
            Expr::Literal(ScalarValue::Boolean(true)) => {
                *else_expr = Some(Box::new(then));
                changed = true;
                break;
            }
            _ => keep.push((when, then)),
        }
    }
    *when_then = keep;
    if when_then.is_empty() {
        let value = else_expr
            .take()
            .map(|v| *v)
            .unwrap_or_else(|| lit(ScalarValue::Null(data_type.clone())));
        return Ok(Transformed::yes(cast(value, data_type.clone())));
    }
    Ok(Transformed {
        data: node,
        transformed: changed,
    })
}

impl Rewrite {
    pub(super) fn lift_filter_conjunct(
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

    pub(super) fn with_shared_scalar_agg_sources<T>(
        &mut self,
        shared: HashSet<LogicalPlan>,
        f: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let saved = std::mem::replace(&mut self.shared_scalar_agg_sources, shared);
        let result = f(self);
        self.shared_scalar_agg_sources = saved;
        result
    }

    #[stacksafe::stacksafe]
    pub(super) fn plan(&mut self, mut node: LogicalPlan) -> Result<LogicalPlan, IrError> {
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
                *ctes = super::super::inline_cte::topo_sort_ctes(out_ctes);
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
            && super::dependent::has_deep_binding(right, &left.schema_ref())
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
        } = super::dependent::DependentJoin::new((**left).clone(), right, self)?
            .eliminate(right.take(), self)?;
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
            ) && super::refers_to_left(right, left) =>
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
                            if !rest_has_fallible
                                || (expr_infallible_in_scope(&expr, &cur_schema)
                                    && !expr.nullable(&cur_schema))
                            {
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
                            if expr_infallible_in_scope(&expr, &cur_schema)
                                && !matches!(expr, Expr::Literal(_))
                                && matches!(iter.as_slice().first(), Some(Expr::Exists { .. }))
                            {
                                let not_false =
                                    conditional(expr.clone().eq(lit(false)), lit(false), lit(true));
                                base = wrap_filter(base, vec![not_false]);
                                deferred_null_checks.push(expr);
                                has_leading_filter = true;
                                continue;
                            }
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
                        if rest_has_fallible && expr.nullable(&cur_schema) {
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
                        let needs_guard = match &expr {
                            Expr::Exists { subquery, .. } => {
                                has_leading_filter
                                    && exists_needs_empty_outer_guard(
                                        subquery,
                                        &mut filter_safe_ctes,
                                    )
                            }
                            _ => {
                                has_leading_filter
                                    && !expr_with_subqueries_infallible(
                                        &expr,
                                        &cur_schema,
                                        &mut filter_safe_ctes,
                                    )
                            }
                        };
                        if needs_guard {
                            let guarded = this.guarded_expr(expr, &mut base, Some(&lit(true)))?;
                            base = wrap_filter(base, vec![guarded]);
                        } else {
                            base = this.lift_filter_conjunct(base, expr)?;
                        }
                        has_leading_filter = true;
                    }
                    if !deferred_null_checks.is_empty() {
                        base = wrap_filter(base, deferred_null_checks);
                    }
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

    pub(super) fn expr(&mut self, e: Expr, input: &mut LogicalPlan) -> Result<Expr, IrError> {
        self.guarded_expr(e, input, None)
    }

    /// An aggregate reads its arguments only for rows its FILTER keeps, so a
    /// subquery in an argument is evaluated under that condition.
    fn aggregate_expr(&mut self, mut e: Expr, input: &mut LogicalPlan) -> Result<Expr, IrError> {
        let target = &mut e;
        if let Expr::Aggregate {
            args,
            filter,
            order_by,
            ..
        } = target
            && self.guard_filtered_arguments(args, order_by, filter, input)?
        {
            return Ok(e);
        }
        self.expr(e, input)
    }

    /// Lifts subqueries in the arguments of an aggregate or window function with a
    /// FILTER clause so they run only for rows the FILTER keeps. Returns whether
    /// the expression was rewritten.
    fn guard_filtered_arguments(
        &mut self,
        args: &mut [Expr],
        order_by: &mut [goose_ir::SortExpr],
        filter: &mut Option<Box<Expr>>,
        input: &mut LogicalPlan,
    ) -> Result<bool, IrError> {
        let Some(filter) = filter else {
            return Ok(false);
        };
        if !args
            .iter()
            .chain(order_by.iter().map(|key| &key.expr))
            .any(|arg| arg.any_expr(&mut is_subquery))
        {
            return Ok(false);
        }
        let condition = self.expr(filter.take(), input)?;
        let selected = self.guard_slot(input, conditional(condition, lit(true), lit(false)))?;
        for arg in args.iter_mut() {
            *arg = self.guarded_expr(arg.take(), input, Some(&selected))?;
        }
        for key in order_by.iter_mut() {
            key.expr = self.guarded_expr(key.expr.take(), input, Some(&selected))?;
        }
        **filter = selected;
        Ok(true)
    }

    pub(super) fn guard_slot(
        &mut self,
        input: &mut LogicalPlan,
        value: Expr,
    ) -> Result<Expr, IrError> {
        let mut schema = input.schema();
        let mut exprs: Vec<_> = schema.fields.iter().map(col_ref).collect();
        let field = value
            .to_named_field(&schema, self.fresh())?
            .with_id(next_column_id());
        let reference = col_ref(&field);
        schema.fields.push(field);
        exprs.push(value);
        *input = LogicalPlan::Project {
            input: Box::new(input.take()),
            exprs,
            schema,
        };
        Ok(reference)
    }

    #[stacksafe::stacksafe]
    pub(super) fn guarded_expr(
        &mut self,
        e: Expr,
        input: &mut LogicalPlan,
        guard: Option<&Expr>,
    ) -> Result<Expr, IrError> {
        if !e.any_expr(&mut is_subquery) {
            return Ok(e);
        }
        let mut node = simplify_case(e)?.data;
        if let Expr::BinaryExpr {
            left, op, right, ..
        } = &mut node
            && op.is_logical()
            && !expr_with_subqueries_infallible(right, &input.schema_ref(), &mut self.safe_ctes)
            && (expr_needs_guard(right, &self.shared_scalar_agg_sources)
                || (*op == BinaryOp::And && left.nullable(&input.schema_ref())))
        {
            let absorb = *op == BinaryOp::Or;
            let right_has_subquery = expr_needs_guard(right, &self.shared_scalar_agg_sources);
            let mut value = self.guarded_expr(left.take(), input, guard)?;
            if matches!(&value, Expr::Literal(ScalarValue::Boolean(b)) if *b == absorb) {
                return Ok(value);
            }
            // Materialize the left operand once, only on active rows. UNKNOWN
            // still needs the right operand for both AND and OR.
            if let Some(mask) = guard {
                value = conditional(
                    mask.clone(),
                    value,
                    lit(ScalarValue::Null(DataType::Boolean)),
                );
            }
            **left = self.guard_slot(input, value)?;
            let active = conditional(left.as_ref().clone().eq(lit(absorb)), lit(false), lit(true));
            let active = match guard {
                Some(mask) => mask.clone().and(active),
                None => active,
            };
            if !right_has_subquery {
                // Plain fallible RHS after a nullable LHS under AND: keep `FALSE` and outer-mask
                // short-circuiting while ensuring `FilterExec` still evaluates `right` on
                // `UNKNOWN`.
                let rhs = self.guarded_expr(right.take(), input, guard)?;
                let lhs = left.as_ref().clone();
                return Ok(conditional(active, rhs.and(lhs.clone()), lhs));
            }
            let mask = self.guard_slot(input, active)?;
            **right = self.guarded_expr(right.take(), input, Some(&mask))?;
            return Ok(node);
        }
        if let Expr::Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } = &mut node
        {
            // When every subquery in an unguarded CASE is an infallible single-row scalar
            // aggregate sharing a base scan with a sibling subquery, lift directly without
            // guard projects or LeftSemi barriers so MergeSameTableAggregates can fuse them
            // into one scan.
            let can_lift_unguarded = guard.is_none()
                && !operand
                    .as_deref()
                    .is_some_and(|e| expr_needs_guard(e, &self.shared_scalar_agg_sources))
                && !when_then.iter().any(|(w, t)| {
                    expr_needs_guard(w, &self.shared_scalar_agg_sources)
                        || expr_needs_guard(t, &self.shared_scalar_agg_sources)
                })
                && !else_expr
                    .as_deref()
                    .is_some_and(|e| expr_needs_guard(e, &self.shared_scalar_agg_sources));
            if can_lift_unguarded {
                let operand = operand
                    .take()
                    .map(|e| self.guarded_expr(*e, input, None).map(Box::new))
                    .transpose()?;
                let mut arms = Vec::with_capacity(when_then.len());
                for (when, then) in std::mem::take(when_then) {
                    let when = self.guarded_expr(when, input, None)?;
                    let then = self.guarded_expr(then, input, None)?;
                    arms.push((when, then));
                }
                let fallback = else_expr
                    .take()
                    .map(|e| self.guarded_expr(*e, input, None).map(Box::new))
                    .transpose()?;
                return Ok(Expr::Case {
                    operand,
                    when_then: arms,
                    else_expr: fallback,
                    data_type: data_type.clone(),
                });
            }
            // Each mask is always TRUE or FALSE, including a NULL WHEN result.
            // Materializing it once preserves evaluation order across successive joins.
            let base = if let Some(base) = operand.take() {
                let value = self.guarded_expr(*base, input, guard)?;
                let value = match guard {
                    Some(g) => conditional(
                        g.clone(),
                        value.clone(),
                        lit(ScalarValue::Null(value.get_type())),
                    ),
                    None => value,
                };
                Some(self.guard_slot(input, value)?)
            } else {
                None
            };
            let mut remaining = guard.cloned().unwrap_or_else(|| lit(true));
            let mut arms = Vec::new();
            for (when, then) in std::mem::take(when_then) {
                let when = self.guarded_expr(when, input, Some(&remaining))?;
                let condition = match &base {
                    Some(base) => base.clone().eq(when),
                    None => when,
                };
                let matches = conditional(condition, lit(true), lit(false));
                let selected =
                    self.guard_slot(input, conditional(remaining.clone(), matches, lit(false)))?;
                let then = self.guarded_expr(then, input, Some(&selected))?;
                remaining =
                    self.guard_slot(input, remaining.and(unary(UnaryOp::Not, selected.clone())))?;
                arms.push((selected, then));
            }
            let fallback = else_expr
                .take()
                .map(|e| self.guarded_expr(*e, input, Some(&remaining)).map(Box::new))
                .transpose()?;
            return Ok(Expr::Case {
                operand: None,
                when_then: arms,
                else_expr: fallback,
                data_type: data_type.clone(),
            });
        }
        if let Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Coalesce,
            args,
            ..
        } = &mut node
            && args.iter().skip(1).any(|a| a.any_expr(&mut is_subquery))
            && (guard.is_some()
                || args
                    .iter()
                    .skip(1)
                    .any(|a| expr_needs_guard(a, &self.shared_scalar_agg_sources)))
        {
            // COALESCE reads an argument only where every earlier one is NULL.
            let mut remaining = guard.cloned().unwrap_or_else(|| lit(true));
            let last = args.len() - 1;
            for (i, arg) in args.iter_mut().enumerate() {
                let scope = if i == 0 { guard } else { Some(&remaining) };
                let value = self.guarded_expr(arg.take(), input, scope)?;
                if i == last {
                    *arg = value;
                    break;
                }
                let null = lit(ScalarValue::Null(value.get_type()));
                let slot = self.guard_slot(input, conditional(remaining.clone(), value, null))?;
                remaining = self.guard_slot(input, remaining.and(is_null(slot.clone())))?;
                *arg = slot;
            }
            return Ok(node);
        }
        let mut node = map_expr_children(node, |e| {
            self.guarded_expr(e, input, guard).map(Transformed::yes)
        })?
        .data;
        let (inner, kind, negative, probe) = match &mut node {
            Expr::ScalarSubquery(p) => (p.take(), Kind::Scalar, false, None),
            Expr::Exists { subquery, negated } => (subquery.take(), Kind::Exists, *negated, None),
            Expr::InSubquery {
                expr,
                subquery,
                negated,
                comparison,
            } => {
                if *comparison == goose_ir::BinaryOp::Eq {
                    // Mark joins evaluate probe keys before the residual guard.
                    let mut probe = expr.take();
                    if let Some(mask) = guard
                        && !probe.is_infallible()
                    {
                        let null = lit(ScalarValue::Null(probe.get_type()));
                        probe = conditional(mask.clone(), probe, null);
                    }
                    (subquery.take(), Kind::In, *negated, Some(probe))
                } else if !has_parent_reference(subquery) {
                    return self.summarize_quantified(
                        input,
                        expr.take(),
                        subquery.take(),
                        *comparison,
                        *negated,
                        guard,
                    );
                } else {
                    let mut probe = expr.take();
                    if let Some(mask) = guard {
                        let null = lit(ScalarValue::Null(probe.get_type()));
                        probe = conditional(mask.clone(), probe, null);
                    }
                    let probe = self.guard_slot(input, probe)?;
                    let field = probe.to_field(&input.schema())?;
                    let outer = Expr::OuterColumn {
                        id: field.id,
                        qualifier: field.qualifier,
                        name: field.name,
                        data_type: field.data_type,
                        nullable: field.nullable,
                        depth: 1,
                    };
                    let mut right = self.lift_subquery_ctes(subquery.take(), input, guard)?;
                    if let Some(mask) = guard {
                        right = self.guard_evaluation(right, input, mask)?;
                    }
                    let schema = right.schema_ref();
                    let value = col_ref(schema.field(0));
                    let cmp = goose_function::check::type_check_expr(
                        goose_ir::binary(outer, *comparison, value),
                        &schema,
                    )
                    .map_err(|error| IrError::invalid_sql(error.to_string()))?;
                    let cmp_field = cmp
                        .to_named_field(&schema, self.fresh())?
                        .with_id(next_column_id());
                    (
                        LogicalPlan::Project {
                            input: Box::new(right),
                            exprs: vec![cmp],
                            schema: Schema::new(vec![cmp_field]),
                        },
                        Kind::In,
                        *negated,
                        Some(lit(true)),
                    )
                }
            }
            _ => return Ok(node),
        };
        if kind == Kind::Scalar
            && (guard.is_none() || matches!(guard, Some(Expr::Literal(ScalarValue::Boolean(true)))))
            && let Some(value) = self.scalar_window(input, &inner)
        {
            return Ok(value);
        }
        let (join, value) =
            self.attach_selected(input.take(), inner, kind, negative, probe, (false, guard))?;
        *input = join;
        Ok(value)
    }

    pub(super) fn attach(
        &mut self,
        left: LogicalPlan,
        inner: LogicalPlan,
        kind: Kind,
        negative: bool,
        probe: Option<Expr>,
        top: bool,
    ) -> Result<(LogicalPlan, Expr), IrError> {
        self.attach_selected(left, inner, kind, negative, probe, (top, None))
    }

    fn attach_selected(
        &mut self,
        mut left: LogicalPlan,
        inner: LogicalPlan,
        kind: Kind,
        negative: bool,
        probe: Option<Expr>,
        usage: (bool, Option<&Expr>),
    ) -> Result<(LogicalPlan, Expr), IrError> {
        let (top, guard) = usage;
        let mut inner = self.lift_subquery_ctes(inner, &mut left, guard)?;
        // LIMIT and OFFSET observe row counts only. Drop the select list before
        // lifting any nested scalar subqueries or their cardinality checks.
        if kind == Kind::Exists {
            let mut node = &mut inner;
            while let LogicalPlan::Limit { input, .. } = node {
                node = input;
            }
            if let LogicalPlan::Project { input, .. } = node {
                *node = input.take();
            }
        }
        let original = inner.schema();
        let (inner, deep_keys) = if super::dependent::has_deep_binding(&inner, &left.schema()) {
            self.share_outer(&mut left);
            let source = wrap_filter(left.clone(), guard.cloned().into_iter().collect());
            let binding = super::dependent::DependentJoin::new(source, &inner, self)?;
            let lowered = binding.eliminate(inner, self)?;
            (lowered.plan, Some(lowered.predicates))
        } else {
            (inner, None)
        };
        let inner = self.with_shared_scalar_agg_sources(HashSet::new(), |this| this.plan(inner))?;
        let inner = self.lift_subquery_ctes(inner, &mut left, guard)?;
        if kind != Kind::Exists && original.len() != 1 {
            return Err(IrError::invalid_sql(
                "Subquery requires exactly one output column",
            ));
        }
        let out_col = original.fields.first().map(Field::column_id);
        if let (None, Kind::Scalar, LogicalPlan::Project { input, exprs, .. }) =
            (&deep_keys, kind, &inner)
        {
            let [expression] = exprs.as_slice() else {
                return Err(IrError::invalid_plan(
                    "Invalid scalar subquery projection width",
                ));
            };
            if has_outer(expression) || (guard.is_some() && !expression.is_infallible()) {
                return self.attach_scalar_correlated_project(
                    left,
                    input,
                    expression.clone(),
                    original.field(0).data_type.clone(),
                    guard,
                );
            }
        }
        let mut outer = HashSet::new();
        inner.outer_references(1, &mut outer);
        let correlated = !outer.is_empty() || deep_keys.is_some();
        let Pulled {
            mut plan,
            predicates,
            empty,
            valid,
        } = if let Some(predicates) = deep_keys {
            Pulled {
                predicates,
                ..Pulled::plain(inner)
            }
        } else if correlated {
            let outputs = (kind == Kind::Exists).then(Vec::new);
            self.pull_for_outer(&mut left, inner, guard, outputs)?
        } else {
            Pulled::plain(match guard {
                Some(mask) => {
                    let evaluated = self.guard_evaluation(inner, &mut left, mask)?;
                    if kind == Kind::Scalar {
                        self.share_outer(&mut left);
                        let schema = evaluated.schema();
                        LogicalPlan::Join {
                            left: Box::new(evaluated),
                            right: Box::new(wrap_filter(left.clone(), vec![mask.clone()])),
                            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
                            condition: None,
                            schema,
                        }
                    } else {
                        evaluated
                    }
                }
                None => inner,
            })
        };
        if kind == Kind::Exists && !correlated {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                skip: 0,
                fetch: Some(1),
            };
        }
        let inner_schema = plan.schema();
        let mut names = InnerColumns::new(&inner_schema);
        let value_slot = if kind != Kind::Exists {
            Some(
                inner_schema
                    .fields
                    .iter()
                    .position(|f| Some(f.column_id()) == out_col)
                    .ok_or_else(|| IrError::invalid_plan("Missing subquery result column"))?,
            )
        } else {
            None
        };
        // Single joins read the value from slot zero. EXISTS observes only
        // the binding keys and any HAVING guard, even on a wide input.
        let mut required = names.required(predicates.iter().chain(&valid))?;
        required.extend(value_slot);
        let mut right = self.rename_subquery_fields(plan, required, value_slot, &mut names)?;
        let renamed_predicates = predicates
            .into_iter()
            .map(|pred| names.substitute(pred))
            .collect::<Result<Vec<_>, _>>()?;
        let left_schema = left.schema();
        let (mut keys, mut residual) =
            split_correlation_predicates_in(renamed_predicates, &left_schema)?;
        residual.extend(guard.cloned());
        let right_value = value_slot.map(|i| names.replacements[&i].clone());
        let (join_kind, ty, output, mut result) = if let Some(defaults) = empty {
            let (ty, output, result) = self.attach_empty_group_defaults(
                &mut right,
                (kind, probe, value_slot, right_value),
                (&original, &names),
                &defaults,
                valid,
            )?;
            (goose_ir::JoinKind::Regular(ty), ty, output, result)
        } else {
            let ty = match (kind, top, negative) {
                (Kind::Exists, true, false) | (Kind::In, true, false) => JoinType::LeftSemi,
                (Kind::Exists, true, true) => JoinType::LeftAnti,
                (Kind::Exists, ..) => JoinType::LeftMark,
                (Kind::In, ..) => JoinType::LeftMarkIn,
                (Kind::Scalar, ..) => JoinType::Single,
            };
            let join_kind = if ty == JoinType::LeftMarkIn {
                let probe = probe.ok_or_else(|| IrError::invalid_plan("Missing IN probe"))?;
                let right_value =
                    right_value.ok_or_else(|| IrError::invalid_plan("Missing IN value"))?;
                goose_ir::JoinKind::mark_in(probe, right_value)
            } else {
                if let Some(probe) = probe {
                    keys.push((
                        probe,
                        right_value.ok_or_else(|| IrError::invalid_plan("Missing IN value"))?,
                    ));
                }
                goose_ir::JoinKind::Regular(ty)
            };
            if ty.appends_subquery_value() {
                let field = if ty == JoinType::Single {
                    right.schema().field(0).clone().with_nullable(true)
                } else {
                    Field::new(self.fresh(), DataType::Boolean, ty == JoinType::LeftMarkIn)
                        .with_id(next_column_id())
                };
                let value = col_ref(&field);
                (join_kind, ty, vec![field], value)
            } else {
                (join_kind, ty, vec![], lit(true))
            }
        };
        let mut fields = left_schema.fields.into_vec();
        fields.extend(output);
        let mut join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: join_kind,
            condition: goose_ir::join_condition(keys, combine_conjunction(residual)),
            schema: Schema::new(fields),
        };
        if negative && ty != JoinType::LeftAnti {
            result = unary(UnaryOp::Not, result);
        }
        if top && ty == JoinType::Left {
            join = wrap_filter(join, vec![result]);
            result = lit(true);
        }
        Ok((join, result))
    }

    // The projected expression can depend on both scopes. Fetch its inner arguments
    // under the same cardinality check, then evaluate it at the probe row. A
    // separate presence bit distinguishes an empty relation from a single NULL row.
    fn attach_scalar_correlated_project(
        &mut self,
        left: LogicalPlan,
        input: &LogicalPlan,
        expression: Expr,
        out_type: DataType,
        guard: Option<&Expr>,
    ) -> Result<(LogicalPlan, Expr), IrError> {
        let in_schema = input.schema();
        let mut columns = InnerColumns::new(&in_schema);
        let left_schema = left.schema();
        let required: Vec<usize> = columns
            .required(std::slice::from_ref(&expression))?
            .into_iter()
            .collect();
        let mut base = left;
        if input.volatility() == goose_ir::Volatility::Volatile && !required.is_empty() {
            if !has_parent_reference(input) {
                let mut shared = match guard {
                    Some(mask) => self.guard_evaluation(input.clone(), &mut base, mask)?,
                    None => input.clone(),
                };
                self.share_outer(&mut shared);
                for idx in required {
                    let projected = project(shared.clone(), vec![columns.column(idx)?])?;
                    let (plan, value) = self.attach_selected(
                        base,
                        projected,
                        Kind::Scalar,
                        false,
                        None,
                        (false, guard),
                    )?;
                    base = plan;
                    columns.replacements.insert(idx, value);
                }
                let present = project(shared, vec![lit(true)])?;
                let (plan, flag) =
                    self.attach_selected(base, present, Kind::Scalar, false, None, (false, guard))?;
                let expression =
                    bind_outer_in(columns.substitute(expression)?, Some(&left_schema))?;
                return Ok((
                    plan,
                    conditional(flag, expression, lit(ScalarValue::Null(out_type))),
                ));
            }
            let left_id = self.identify_join_rows(&mut base)?;
            let active_base = wrap_filter(base.clone(), guard.cloned().into_iter().collect());
            let active_width = active_base.schema_ref().len();
            let mut sub_exprs = Vec::with_capacity(required.len() + 1);
            for &idx in &required {
                sub_exprs.push(columns.column(idx)?);
            }
            sub_exprs.push(lit(true));
            let sub_proj = project(input.clone(), sub_exprs)?;
            let lat_schema = active_base.schema().merge(&sub_proj.schema());
            let mut lateral_pairs = self.lateral(LogicalPlan::Join {
                left: Box::new(active_base),
                right: Box::new(sub_proj),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: None,
                schema: lat_schema,
            })?;
            self.share_outer(&mut lateral_pairs);
            let lat_out_schema = lateral_pairs.schema();
            let mut attach_slot = |slot_offset: usize| -> Expr {
                let src_field = lat_out_schema.field(active_width + slot_offset);
                let val_field = Field::new(
                    self.fresh(),
                    src_field.data_type.clone(),
                    src_field.nullable,
                )
                .with_id(next_column_id());
                let key_field =
                    Field::new(self.fresh(), DataType::Int64, false).with_id(next_column_id());
                let right_proj = LogicalPlan::Project {
                    input: Box::new(lateral_pairs.clone()),
                    exprs: vec![col_ref(src_field), col_ref(&left_id)],
                    schema: Schema::new(vec![val_field.clone(), key_field.clone()]),
                };
                let out_field = val_field.with_nullable(true);
                let mut join_fields = base.schema().fields.to_vec();
                join_fields.push(out_field.clone());
                base = LogicalPlan::Join {
                    left: Box::new(base.take()),
                    right: Box::new(right_proj),
                    kind: goose_ir::JoinKind::Regular(JoinType::Single),
                    condition: Some(col_ref(&left_id).eq(col_ref(&key_field))),
                    schema: Schema::new(join_fields),
                };
                col_ref(&out_field)
            };
            for (pos, idx) in required.into_iter().enumerate() {
                let value = attach_slot(pos);
                columns.replacements.insert(idx, value);
            }
            let flag = attach_slot(columns.replacements.len());
            let expression = bind_outer_in(columns.substitute(expression)?, Some(&left_schema))?;
            return Ok((
                base,
                conditional(flag, expression, lit(ScalarValue::Null(out_type))),
            ));
        }
        for idx in required {
            let projected = project(input.clone(), vec![columns.column(idx)?])?;
            let (plan, value) =
                self.attach_selected(base, projected, Kind::Scalar, false, None, (false, guard))?;
            base = plan;
            columns.replacements.insert(idx, value);
        }
        let present = project(input.clone(), vec![lit(true)])?;
        let (plan, flag) =
            self.attach_selected(base, present, Kind::Scalar, false, None, (false, guard))?;
        let expression = bind_outer_in(columns.substitute(expression)?, Some(&left_schema))?;
        Ok((
            plan,
            conditional(flag, expression, lit(ScalarValue::Null(out_type))),
        ))
    }

    pub(super) fn rename_subquery_fields(
        &mut self,
        plan: LogicalPlan,
        slots: BTreeSet<usize>,
        value_slot: Option<usize>,
        names: &mut InnerColumns<'_>,
    ) -> Result<LogicalPlan, IrError> {
        let schema = names.source.schema();
        // Keep generated names tied to source positions even when a slot is
        // pruned. Only the scalar result trades positions with the first slot.
        let first = value_slot.unwrap_or(0);
        let position = |i| {
            if i == first {
                0
            } else if i == 0 {
                first
            } else {
                i
            }
        };
        let mut order: Vec<_> = slots.into_iter().map(|i| (position(i), i)).collect();
        order.sort_unstable();
        let mut proj_exprs = Vec::with_capacity(order.len());
        let mut proj_fields = Vec::with_capacity(order.len());
        let mut next = 0;
        for (position, i) in order {
            self.next += position - next;
            next = position + 1;
            let f = schema.field(i);
            let name = self.fresh();
            let id = next_column_id();
            let out_field = Field::new(&name, f.data_type.clone(), f.nullable).with_id(id);
            names.replacements.insert(i, col_ref(&out_field));
            proj_exprs.push(names.column(i)?);
            proj_fields.push(out_field);
        }
        self.next += schema.len() - next;
        if proj_exprs.is_empty() {
            return project(plan, vec![lit(true)]);
        }
        Ok(LogicalPlan::Project {
            input: Box::new(plan),
            exprs: proj_exprs,
            schema: Schema::new(proj_fields),
        })
    }

    fn attach_empty_group_defaults(
        &mut self,
        right: &mut LogicalPlan,
        (kind, probe, value_slot, right_value): (Kind, Option<Expr>, Option<usize>, Option<Expr>),
        (original, names): (&Schema, &InnerColumns<'_>),
        defaults: &[Expr],
        valid: Option<Expr>,
    ) -> Result<(JoinType, Vec<Field>, Expr), IrError> {
        let (marked, present_field) = self.mark_lateral_presence(right.take());
        *right = marked;
        let missing = is_null(col_ref(&present_field));
        let valid = match valid {
            Some(guard) => conditional(
                missing.clone(),
                names.on_empty(guard.clone(), defaults)?,
                names.substitute(guard)?,
            ),
            None => lit(true),
        };
        let result = if kind == Kind::Exists {
            conditional(valid, lit(true), lit(false))
        } else {
            let fallback = value_slot
                .and_then(|i| defaults.get(i))
                .ok_or_else(|| IrError::invalid_plan("Missing empty-group value"))?
                .clone();
            let value = conditional(missing, fallback, right_value.unwrap());
            match probe {
                Some(probe) => conditional(valid, probe.eq(value), lit(false)),
                None => conditional(
                    valid,
                    value,
                    lit(ScalarValue::Null(original.field(0).data_type.clone())),
                ),
            }
        };
        let output = right
            .schema()
            .fields
            .into_iter()
            .map(|f| f.with_nullable(true))
            .collect::<Vec<_>>();
        Ok((JoinType::Left, output, result))
    }
}
