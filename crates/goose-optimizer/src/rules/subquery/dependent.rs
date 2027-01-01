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

//! Single unified correlated-subquery and `LATERAL` unnesting engine (`DependentJoin::push`).
//!
//! Absorbs equi-correlation base/filter simplification and top-level direct predicate lifting
//! directly inside `DependentJoin::push`, lazily materializing the distinct outer binding domain
//! `D` only when an operator structurally or for fallibility soundness requires it.

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_exprs;

use crate::algebra::expr_is_infallible_folded;
use crate::rules::predicate_pushdown::factor_common_conjuncts;
use crate::rules::subquery::InnerColumns;
use crate::rules::subquery::Pulled;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::conditional;
use crate::rules::subquery::correlation_key;
use crate::rules::subquery::decorrelate::global_agg_empty_defaults;
use crate::rules::subquery::decorrelate::having_rejects_empty_group;
use crate::rules::subquery::decorrelate::is_count_like;
use crate::rules::subquery::decorrelate::scalar_project_null_on_empty;
use crate::rules::subquery::decorrelate::scalar_project_passes_count;
use crate::rules::subquery::is_subquery;
use crate::rules::subquery::refers_to_left;
use crate::rules::subquery::restore;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::same_physical_expr;
use crate::support::bindings::substitute_by_id;
use crate::support::bindings::wrap_filter;

/// Contextual contract from enclosing operators controlling when a correlated subtree may
/// skip materializing the distinct outer binding domain `D`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PushContext {
    /// Top of a `Scalar` subquery: missing groups pad naturally with `NULL` on the outer `Left`
    /// join, and bare `COUNT`/`APPROX_COUNT_DISTINCT` maps `NULL -> 0` without `D`.
    ScalarTop,
    /// Top of `EXISTS`, `IN`, or `LATERAL`: allows direct predicate lift on top-level filters /
    /// joins without `D`, while global aggregates still restore empty groups via `D`.
    DirectTop,
    /// Directly beneath a `HAVING` filter proven false/NULL on empty input or a `ScalarTop`
    /// projection proven `NULL` on empty input: global aggregates may skip empty-group recovery.
    EmptyDiscarded,
    /// Inside an operator requiring explicit binding columns and exact per-binding multiplicity.
    Nested,
}

enum DomainSource<'a> {
    Eager(LogicalPlan),
    Lazy {
        outer: &'a mut LogicalPlan,
        guard: Option<&'a Expr>,
        domain_exprs: Vec<Expr>,
        domain: Option<LogicalPlan>,
    },
}

struct Pushed {
    plan: LogicalPlan,
    predicates: Vec<Expr>,
    has_binding_cols: bool,
    unique_on_keys: bool,
    zero_on_empty: bool,
}

pub struct DependentJoin<'a> {
    source: DomainSource<'a>,
    bindings: Vec<(Expr, Field)>,
    bindings_named: bool,
    rebound_nested: bool,
    infallible: bool,
    guarded: bool,
}

fn expr_reads_outer(e: &Expr) -> bool {
    e.any_expr_with_subqueries(&mut |node| matches!(node, Expr::OuterColumn { .. }))
}

// Position of an expression relative to the boundary being eliminated: the scopes crossed on
// the way to it, and how many of those are the right input of a lateral join. A reference in a
// lateral input can count its own edge or, once an enclosing scope is lowered, omit it.
#[derive(Clone, Copy, Default)]
struct Scope {
    crossed: usize,
    lateral: usize,
}

impl Scope {
    fn subquery(self) -> Self {
        Self {
            crossed: self.crossed + 1,
            ..self
        }
    }

    fn lateral(self) -> Self {
        Self {
            crossed: self.crossed + 1,
            lateral: self.lateral + 1,
        }
    }

    fn reaches_boundary(self, depth: usize) -> bool {
        (self.crossed + 1 - self.lateral..=self.crossed + 1).contains(&depth)
    }
}

// Visit every reference that can reach the boundary being eliminated, with its recorded depth.
// Other query levels retain their own bindings, even when two levels use the same column name.
#[stacksafe::stacksafe]
fn visit_references(plan: &LogicalPlan, scope: Scope, visit: &mut dyn FnMut(&Expr, usize)) {
    plan.any_direct_expr(&mut |expr| {
        match expr {
            Expr::OuterColumn { depth, .. } if scope.reaches_boundary(*depth) => {
                visit(expr, *depth);
            }
            Expr::ScalarSubquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. } => {
                visit_references(q, scope.subquery(), visit);
            }
            _ => {}
        }
        false
    });
    if let LogicalPlan::Join { left, right, .. } = plan
        && refers_to_left(right, left)
    {
        visit_references(left, scope, visit);
        visit_references(right, scope.lateral(), visit);
        return;
    }
    for child in plan.children() {
        visit_references(child, scope, visit);
    }
}

// Normalize each reference to a direct child of the boundary.
fn collect_bindings(plan: &LogicalPlan) -> Vec<Expr> {
    let mut out: Vec<Expr> = Vec::new();
    visit_references(plan, Scope::default(), &mut |expr, _| {
        let mut key = expr.clone();
        if let Expr::OuterColumn { depth, .. } = &mut key {
            *depth = 1;
        }
        if !out.iter().any(|e| same_physical_expr(e, &key)) {
            out.push(key);
        }
    });
    out
}

/// Whether `plan` reads `source` from a nested query or lateral input, which single-level
/// unnesting cannot reach without first lowering the deeper boundary, or from an `IN` probe.
pub(crate) fn has_deep_binding(plan: &LogicalPlan, source: &Schema) -> bool {
    let binds =
        |e: &Expr| matches!(e, Expr::OuterColumn { id, .. } if source.index_of_id(*id).is_some());
    let mut deep = false;
    visit_references(plan, Scope::default(), &mut |expr, depth| {
        deep |= depth > 1 && binds(expr);
    });
    deep || plan.any_expr(&mut |expr| {
        matches!(expr, Expr::InSubquery { expr: probe, .. } if probe.any_expr(&mut |e| {
            matches!(e, Expr::OuterColumn { depth: 1, .. }) && binds(e)
        }))
    })
}

type BindingSpec = (Vec<Expr>, Vec<(Expr, Field)>);

fn collect_binding_spec(
    outer_schema: &Schema,
    inner: &LogicalPlan,
) -> Result<BindingSpec, IrError> {
    let mut exprs = Vec::new();
    let mut bindings = Vec::new();
    for reference in collect_bindings(inner) {
        let Expr::OuterColumn { id, .. } = &reference else {
            unreachable!()
        };
        let Some(slot) = outer_schema.index_of_id(*id) else {
            // A LATERAL right input has its own binding at the same depth.
            continue;
        };
        let expr = resolved_col_ref(outer_schema, slot)
            .ok_or_else(|| IrError::invalid_plan("Ambiguous dependent join binding"))?;
        let field = expr.to_field(outer_schema)?.with_id(next_column_id());
        exprs.push(expr);
        bindings.push((reference, field));
    }
    if bindings.is_empty() {
        return Err(IrError::invalid_sql("Unresolved dependent join binding"));
    }
    Ok((exprs, bindings))
}

impl DependentJoin<'static> {
    /// Builds an eager binding-domain eliminator (used by deep lateral lowering, correlated CTE
    /// lifting, and direct unit tests).
    pub(crate) fn new(
        source: LogicalPlan,
        inner: &LogicalPlan,
        rewrite: &mut Rewrite<'_>,
    ) -> Result<Self, IrError> {
        let outer_schema = source.schema();
        let (exprs, mut bindings) = collect_binding_spec(&outer_schema, inner)?;
        for (_, field) in &mut bindings {
            field.name = rewrite.fresh();
        }
        let schema = Schema::new(bindings.iter().map(|(_, f)| f.clone()).collect());
        let domain = LogicalPlan::distinct(LogicalPlan::Project {
            input: Box::new(source),
            exprs,
            schema,
        });
        Ok(Self {
            source: DomainSource::Eager(domain),
            bindings,
            bindings_named: true,
            rebound_nested: false,
            infallible: false,
            guarded: true,
        })
    }

    pub(crate) fn eliminate(
        mut self,
        plan: LogicalPlan,
        rewrite: &mut Rewrite<'_>,
    ) -> Result<Pulled, IrError> {
        let pushed = self.push(plan, PushContext::Nested, rewrite)?;
        Ok(Pulled {
            plan: pushed.plan,
            predicates: pushed.predicates,
            unique_on_keys: false,
            zero_on_empty: false,
        })
    }
}

impl<'a> DependentJoin<'a> {
    /// Unified unnesting entry point shared by correlated subqueries and `LATERAL` joins.
    ///
    /// Pushes correlation top-down through `inner`, absorbing equi-correlation filters and
    /// top-level direct predicate lifts without materializing `D = Distinct(outer)` whenever
    /// structurally and semantically sound.
    pub(crate) fn unnest(
        outer: &'a mut LogicalPlan,
        inner: LogicalPlan,
        guard: Option<&'a Expr>,
        ctx: PushContext,
        rewrite: &mut Rewrite<'_>,
    ) -> Result<Pulled, IrError> {
        let outer_schema = outer.schema();
        let (domain_exprs, bindings) = collect_binding_spec(&outer_schema, &inner)?;
        let infallible = rewrite.plan_is_infallible(&inner);
        let mut engine = Self {
            source: DomainSource::Lazy {
                outer,
                guard,
                domain_exprs,
                domain: None,
            },
            bindings,
            bindings_named: false,
            rebound_nested: false,
            infallible,
            guarded: guard.is_some(),
        };
        let pushed = engine.push(inner, ctx, rewrite)?;
        Ok(Pulled {
            plan: pushed.plan,
            predicates: pushed.predicates,
            unique_on_keys: pushed.unique_on_keys && !engine.has_domain(),
            zero_on_empty: pushed.zero_on_empty && !engine.has_domain(),
        })
    }

    fn ensure_named(&mut self, rewrite: &mut Rewrite<'_>) {
        if !self.bindings_named {
            for (_, field) in &mut self.bindings {
                field.name = rewrite.fresh();
            }
            self.bindings_named = true;
        }
    }

    fn has_domain(&self) -> bool {
        match &self.source {
            DomainSource::Eager(_) => true,
            DomainSource::Lazy { domain, .. } => domain.is_some(),
        }
    }

    fn ensure_domain(&mut self, rewrite: &mut Rewrite<'_>) -> Result<LogicalPlan, IrError> {
        self.ensure_named(rewrite);
        match &mut self.source {
            DomainSource::Eager(domain) => Ok(domain.clone()),
            DomainSource::Lazy {
                outer,
                guard,
                domain_exprs,
                domain,
            } => {
                if let Some(d) = domain {
                    return Ok(d.clone());
                }
                rewrite.share_outer(outer);
                let filtered = wrap_filter((*outer).clone(), guard.cloned().into_iter().collect());
                let schema = Schema::new(self.bindings.iter().map(|(_, f)| f.clone()).collect());
                let built = LogicalPlan::distinct(LogicalPlan::Project {
                    input: Box::new(filtered),
                    exprs: domain_exprs.clone(),
                    schema,
                });
                *domain = Some(built.clone());
                Ok(built)
            }
        }
    }

    fn domain_predicates(&self) -> Vec<Expr> {
        debug_assert!(self.bindings_named);
        self.bindings
            .iter()
            .map(|(outer, field)| {
                binary(outer.clone(), BinaryOp::IsNotDistinctFrom, col_ref(field))
            })
            .collect()
    }

    fn fields(&self) -> impl Iterator<Item = Field> + '_ {
        debug_assert!(self.bindings_named);
        self.bindings.iter().map(|(_, f)| f.clone())
    }

    fn extended(&self, mut schema: Schema) -> Schema {
        schema.fields.extend(self.fields());
        schema
    }

    #[stacksafe::stacksafe]
    fn rebind(
        &mut self,
        expr: Expr,
        scope: Scope,
        rewrite: &mut Rewrite<'_>,
    ) -> Result<Transformed<Expr>, IrError> {
        transform_expr_up(expr, &mut |mut node| match &mut node {
            Expr::OuterColumn { depth, .. } if scope.reaches_boundary(*depth) => {
                let original_depth = *depth;
                *depth = 1;
                let Some(pos) = self
                    .bindings
                    .iter()
                    .position(|(reference, _)| same_physical_expr(reference, &node))
                else {
                    if let Expr::OuterColumn { depth, .. } = &mut node {
                        *depth = original_depth;
                    }
                    return Ok(Transformed::no(node));
                };
                self.ensure_named(rewrite);
                let field = &self.bindings[pos].1;
                if scope.crossed == 0 {
                    return Ok(Transformed::yes(col_ref(field)));
                }
                self.rebound_nested = true;
                Ok(Transformed::yes(Expr::OuterColumn {
                    id: field.id,
                    qualifier: field.qualifier.clone(),
                    name: field.name.clone(),
                    data_type: field.data_type.clone(),
                    nullable: field.nullable,
                    depth: scope.crossed,
                }))
            }
            Expr::ScalarSubquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. } => {
                **q = self.rebind_plan(q.take(), scope.subquery(), rewrite)?;
                Ok(Transformed::yes(node))
            }
            _ => Ok(Transformed::no(node)),
        })
    }

    #[stacksafe::stacksafe]
    fn rebind_plan(
        &mut self,
        mut plan: LogicalPlan,
        scope: Scope,
        rewrite: &mut Rewrite<'_>,
    ) -> Result<LogicalPlan, IrError> {
        if let LogicalPlan::Join { left, right, .. } = &mut plan
            && refers_to_left(right, left)
        {
            **left = self.rebind_plan(left.take(), scope, rewrite)?;
            **right = self.rebind_plan(right.take(), scope.lateral(), rewrite)?;
        } else {
            plan = goose_ir::map_plan_children(plan, |child| {
                self.rebind_plan(child, scope, rewrite)
                    .map(Transformed::yes)
            })?
            .data;
        }
        Ok(transform_plan_exprs(plan, &mut |e| self.rebind(e, scope, rewrite))?.data)
    }

    fn correlates(&self, plan: &LogicalPlan) -> bool {
        collect_bindings(plan).iter().any(|r| {
            self.bindings
                .iter()
                .any(|(binding, _)| same_physical_expr(binding, r))
        })
    }

    // Number the bindings when an operator accepts only plain equality keys. The number
    // identifies a binding with NULL components, which `=` on the components would drop.
    fn numbered(
        &mut self,
        rewrite: &mut Rewrite<'_>,
    ) -> Result<(DependentJoin<'static>, Field), IrError> {
        let mut domain = self.ensure_domain(rewrite)?;
        let number = rewrite.identify_join_rows(&mut domain)?;
        let mut bindings = self.bindings.clone();
        bindings.push((col_ref(&number), number.clone()));
        Ok((
            DependentJoin {
                source: DomainSource::Eager(domain),
                bindings,
                bindings_named: true,
                rebound_nested: false,
                infallible: false,
                guarded: self.guarded,
            },
            number,
        ))
    }

    /// Tries to absorb correlated predicates `corr` directly over an uncorrelated `base` plan
    /// (with local filters `local`) without materializing `D = Distinct(outer)`.
    ///
    /// Handles both:
    /// 1. Top-level direct predicate lift (`ScalarTop` / `DirectTop`), preserving non-equi
    ///    residuals (e.g. TPC-H Q21, Sudoku `NOT EXISTS`, `GroupedMembership` `EXISTS`);
    /// 2. Equi-correlation binding absorption (`outer_col OP inner_expr` covering all bindings),
    ///    projecting each `inner_expr` directly as its binding field so upstream `Aggregate`,
    ///    `Limit`, `Window`, `Project`, and `Join` operators run with zero domain CTEs.
    fn try_absorb_base_filter(
        &mut self,
        base: LogicalPlan,
        corr: &[Expr],
        local: &[Expr],
        ctx: PushContext,
        rewrite: &mut Rewrite<'_>,
    ) -> Result<Option<Pushed>, IrError> {
        if self.has_domain() {
            return Ok(None);
        }
        let allow_direct_lift = matches!(ctx, PushContext::ScalarTop | PushContext::DirectTop)
            && !corr.iter().any(|c| c.any_expr(&mut is_subquery));
        if allow_direct_lift {
            let candidate = wrap_filter(base.clone(), local.to_vec());
            let base_safe = self.infallible || rewrite.plan_is_infallible(&candidate);
            if base_safe {
                let schema = candidate.schema_ref();
                let corr_infallible = self.infallible
                    || corr
                        .iter()
                        .all(|c| expr_is_infallible_folded(c, &schema, true));
                let direct_residual_safe =
                    !self.guarded && !corr.iter().any(|c| correlation_key(c).is_some());
                if corr_infallible || direct_residual_safe {
                    return Ok(Some(Pushed {
                        plan: candidate,
                        predicates: corr.to_vec(),
                        has_binding_cols: false,
                        unique_on_keys: false,
                        zero_on_empty: false,
                    }));
                }
            }
        }

        if !self.infallible {
            return Ok(None);
        }
        let base_schema = base.schema_ref();
        let mut bound_inner: Vec<Option<(BinaryOp, Expr)>> = vec![None; self.bindings.len()];
        let mut extra_local: Vec<Expr> = Vec::new();
        for pred in corr {
            let Some((outer_expr, op, inner_expr)) = correlation_key(pred) else {
                return Ok(None);
            };
            let Some(pos) = self
                .bindings
                .iter()
                .position(|(binding, _)| same_physical_expr(binding, &outer_expr))
            else {
                return Ok(None);
            };
            if !expr_is_infallible_folded(&inner_expr, &base_schema, true) {
                return Ok(None);
            }
            let Ok(inner_dt) = inner_expr.data_type(&base_schema) else {
                return Ok(None);
            };
            if inner_dt != self.bindings[pos].1.data_type {
                return Ok(None);
            }
            if inner_expr.nullable(&base_schema)
                && !self.bindings[pos].1.nullable
                && self.rebound_nested
            {
                return Ok(None);
            }
            match &bound_inner[pos] {
                None => bound_inner[pos] = Some((op, inner_expr)),
                Some((existing_op, existing_expr)) => {
                    if *existing_op != op {
                        return Ok(None);
                    }
                    extra_local.push(binary(inner_expr, op, existing_expr.clone()));
                }
            }
        }
        if bound_inner.iter().any(Option::is_none) {
            return Ok(None);
        }

        self.ensure_named(rewrite);
        for ((_, field), bound) in self.bindings.iter_mut().zip(&bound_inner) {
            let (_, inner_expr) = bound.as_ref().expect("checked all bindings covered");
            field.nullable |= inner_expr.nullable(&base_schema);
        }
        let mut all_local = local.to_vec();
        all_local.extend(extra_local);
        let filtered = wrap_filter(base, all_local);
        let original = filtered.schema();
        let mut exprs: Vec<Expr> = original.fields.iter().map(col_ref).collect();
        let mut predicates = Vec::with_capacity(self.bindings.len());
        for ((outer_expr, field), bound) in self.bindings.iter().zip(bound_inner) {
            let (op, inner_expr) = bound.expect("checked all bindings covered");
            exprs.push(inner_expr);
            predicates.push(binary(outer_expr.clone(), op, col_ref(field)));
        }
        let projected = LogicalPlan::Project {
            input: Box::new(filtered),
            exprs,
            schema: self.extended(original),
        };
        Ok(Some(Pushed {
            plan: projected,
            predicates,
            has_binding_cols: true,
            unique_on_keys: false,
            zero_on_empty: false,
        }))
    }

    // Each operator returns its original visible columns, followed by the binding tuple
    // (unless a top-level direct predicate lift returned `has_binding_cols = false`).
    #[stacksafe::stacksafe]
    fn push(
        &mut self,
        plan: LogicalPlan,
        ctx: PushContext,
        rewrite: &mut Rewrite<'_>,
    ) -> Result<Pushed, IrError> {
        let original = plan.schema();
        if !self.correlates(&plan) {
            let domain = self.ensure_domain(rewrite)?;
            return Ok(Pushed {
                plan: LogicalPlan::Join {
                    left: Box::new(plan),
                    right: Box::new(domain),
                    kind: goose_ir::JoinKind::Regular(JoinType::Cross),
                    condition: None,
                    schema: self.extended(original),
                },
                predicates: self.domain_predicates(),
                has_binding_cols: true,
                unique_on_keys: false,
                zero_on_empty: false,
            });
        }

        // Flatten consecutive `Filter` layers (preserving inner-to-outer order) so stacked
        // correlated filters over an uncorrelated base absorb in one step.
        if let LogicalPlan::Filter { .. } = &plan {
            let mut predicates_rev = Vec::new();
            let mut cur = plan;
            while let LogicalPlan::Filter { input, predicate } = &mut cur {
                predicates_rev.push(predicate.take());
                cur = input.take();
            }
            predicates_rev.reverse();
            let mut conjuncts = Vec::new();
            for p in predicates_rev {
                let factored = factor_common_conjuncts(p)?.data;
                conjuncts.extend(split_conjunction(factored));
            }
            if !self.correlates(&cur) {
                let (corr, local): (Vec<_>, Vec<_>) =
                    conjuncts.iter().cloned().partition(expr_reads_outer);
                if let Some(absorbed) =
                    self.try_absorb_base_filter(cur.clone(), &corr, &local, ctx, rewrite)?
                {
                    return Ok(absorbed);
                }
                let pred = combine_conjunction(conjuncts)
                    .expect("correlated Filter has at least one conjunct");
                let rebound = self.rebind(pred, Scope::default(), rewrite)?.data;
                let child = self.push(cur, PushContext::Nested, rewrite)?;
                return Ok(Pushed {
                    plan: LogicalPlan::Filter {
                        input: Box::new(child.plan),
                        predicate: rebound,
                    },
                    predicates: child.predicates,
                    has_binding_cols: true,
                    unique_on_keys: false,
                    zero_on_empty: false,
                });
            }
            let has_corr_pred = conjuncts.iter().any(expr_reads_outer);
            let combined = combine_conjunction(conjuncts).expect("non-empty Filter stack");
            if !has_corr_pred {
                let filter_safe = self.infallible
                    || expr_is_infallible_folded(&combined, &cur.schema_ref(), true);
                let child_ctx = if filter_safe
                    && matches!(ctx, PushContext::ScalarTop | PushContext::DirectTop)
                {
                    if having_rejects_empty_group(&combined, &cur) {
                        PushContext::EmptyDiscarded
                    } else if global_agg_empty_defaults(&cur).is_some() {
                        PushContext::Nested
                    } else {
                        ctx
                    }
                } else {
                    PushContext::Nested
                };
                let child = self.push(cur, child_ctx, rewrite)?;
                return Ok(Pushed {
                    plan: LogicalPlan::Filter {
                        input: Box::new(child.plan),
                        predicate: combined,
                    },
                    predicates: child.predicates,
                    has_binding_cols: child.has_binding_cols,
                    unique_on_keys: child.unique_on_keys,
                    zero_on_empty: false,
                });
            }
            let rebound = self.rebind(combined, Scope::default(), rewrite)?.data;
            let child = self.push(cur, PushContext::Nested, rewrite)?;
            return Ok(Pushed {
                plan: LogicalPlan::Filter {
                    input: Box::new(child.plan),
                    predicate: rebound,
                },
                predicates: child.predicates,
                has_binding_cols: true,
                unique_on_keys: child.unique_on_keys,
                zero_on_empty: false,
            });
        }

        // Inner/Cross join whose correlation lives solely in its join condition over two
        // uncorrelated inputs is equivalent to a base Filter over that join.
        if let LogicalPlan::Join {
            ref left,
            ref right,
            kind: goose_ir::JoinKind::Regular(jt @ (JoinType::Inner | JoinType::Cross)),
            condition: Some(_),
            ..
        } = plan
            && !self.correlates(left)
            && !self.correlates(right)
        {
            let mut plan = plan;
            let LogicalPlan::Join {
                left,
                right,
                condition,
                schema,
                ..
            } = &mut plan
            else {
                unreachable!()
            };
            let cond = condition.take().expect("matched Some(_)");
            let factored = factor_common_conjuncts(cond)?.data;
            let (corr, local): (Vec<_>, Vec<_>) = split_conjunction(factored)
                .into_iter()
                .partition(expr_reads_outer);
            let local_cond = combine_conjunction(local);
            let base_kind = if jt == JoinType::Cross && local_cond.is_some() {
                JoinType::Inner
            } else {
                jt
            };
            let base_join = LogicalPlan::Join {
                left: Box::new(left.take()),
                right: Box::new(right.take()),
                kind: goose_ir::JoinKind::Regular(base_kind),
                condition: local_cond,
                schema: std::mem::replace(schema, Schema::empty()),
            };
            if let Some(absorbed) =
                self.try_absorb_base_filter(base_join.clone(), &corr, &[], ctx, rewrite)?
            {
                return Ok(absorbed);
            }
            let rebound = self
                .rebind(
                    combine_conjunction(corr).expect("correlated join condition"),
                    Scope::default(),
                    rewrite,
                )?
                .data;
            let child = self.push(base_join, PushContext::Nested, rewrite)?;
            return Ok(Pushed {
                plan: LogicalPlan::Filter {
                    input: Box::new(child.plan),
                    predicate: rebound,
                },
                predicates: child.predicates,
                has_binding_cols: true,
                unique_on_keys: false,
                zero_on_empty: false,
            });
        }

        let reads_binding = plan.any_direct_expr(&mut expr_reads_outer);
        let mut plan = transform_plan_exprs(plan, &mut |expr| {
            self.rebind(expr, Scope::default(), rewrite)
        })?
        .data;
        match &mut plan {
            LogicalPlan::Sort { input, exprs } => {
                let sort_safe = self.infallible
                    || exprs
                        .iter()
                        .all(|s| expr_is_infallible_folded(&s.expr, &input.schema_ref(), true));
                let child_ctx = if !reads_binding
                    && sort_safe
                    && matches!(ctx, PushContext::ScalarTop | PushContext::DirectTop)
                {
                    ctx
                } else {
                    PushContext::Nested
                };
                let child = self.push(input.take(), child_ctx, rewrite)?;
                **input = child.plan;
                return Ok(Pushed {
                    plan,
                    predicates: child.predicates,
                    has_binding_cols: child.has_binding_cols,
                    unique_on_keys: child.unique_on_keys,
                    zero_on_empty: child.zero_on_empty,
                });
            }
            LogicalPlan::Unnest { input, .. } => {
                let child = self.push(input.take(), PushContext::Nested, rewrite)?;
                **input = child.plan;
                let schema = self.extended(original.clone());
                let exprs = original
                    .fields
                    .iter()
                    .map(col_ref)
                    .chain(self.fields().map(|f| col_ref(&f)))
                    .collect();
                return Ok(Pushed {
                    plan: LogicalPlan::Project {
                        input: Box::new(plan),
                        exprs,
                        schema,
                    },
                    predicates: child.predicates,
                    has_binding_cols: true,
                    unique_on_keys: false,
                    zero_on_empty: false,
                });
            }
            LogicalPlan::Limit { input, skip, fetch } => {
                if *fetch == Some(0) || *skip >= i64::MAX as usize {
                    self.ensure_named(rewrite);
                    return Ok(Pushed {
                        plan: LogicalPlan::empty(self.extended(original)),
                        predicates: self.domain_predicates(),
                        has_binding_cols: true,
                        unique_on_keys: false,
                        zero_on_empty: false,
                    });
                }
                if let LogicalPlan::Project { input: child, .. } = input.as_mut()
                    && matches!(**child, LogicalPlan::Sort { .. })
                {
                    **child = LogicalPlan::Limit {
                        input: Box::new(child.take()),
                        skip: *skip,
                        fetch: *fetch,
                    };
                    return self.push(input.take(), ctx, rewrite);
                }
                let (source, order) = if let LogicalPlan::Sort { input, exprs } = input.as_mut() {
                    for key in exprs.iter_mut() {
                        key.expr = self
                            .rebind(key.expr.take(), Scope::default(), rewrite)?
                            .data;
                    }
                    (input.take(), std::mem::take(exprs))
                } else {
                    (input.take(), vec![])
                };
                let child = self.push(source, PushContext::Nested, rewrite)?;
                let ranked = rewrite.rank_limit(
                    child.plan,
                    self.fields().map(|f| col_ref(&f)).collect(),
                    order,
                    *skip,
                    *fetch,
                )?;
                return Ok(Pushed {
                    plan: ranked,
                    predicates: child.predicates,
                    has_binding_cols: true,
                    unique_on_keys: false,
                    zero_on_empty: false,
                });
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let proj_safe = self.infallible
                    || exprs
                        .iter()
                        .all(|e| expr_is_infallible_folded(e, &input.schema_ref(), true));
                let (child_ctx, passes_count) = if !reads_binding && proj_safe {
                    if ctx == PushContext::ScalarTop && global_agg_empty_defaults(input).is_some() {
                        if scalar_project_passes_count(exprs, input) {
                            (PushContext::ScalarTop, true)
                        } else if scalar_project_null_on_empty(exprs, input) {
                            (PushContext::EmptyDiscarded, false)
                        } else {
                            (PushContext::Nested, false)
                        }
                    } else if matches!(ctx, PushContext::ScalarTop | PushContext::DirectTop) {
                        (ctx, false)
                    } else {
                        (PushContext::Nested, false)
                    }
                } else {
                    (PushContext::Nested, false)
                };
                let child = self.push(input.take(), child_ctx, rewrite)?;
                if !child.has_binding_cols {
                    let child_schema = child.plan.schema_ref();
                    let mut rename = InnerColumns::new(&child_schema);
                    let mut fields = std::mem::take(&mut schema.fields);
                    for i in rename.required(&child.predicates)? {
                        let e = rename.column(i)?;
                        let f = e
                            .to_named_field(&child_schema, rewrite.fresh())?
                            .with_id(next_column_id());
                        rename.replacements.insert(i, col_ref(&f));
                        fields.push(f);
                        exprs.push(e);
                    }
                    let predicates = child
                        .predicates
                        .into_iter()
                        .map(|p| rename.substitute(p))
                        .collect::<Result<Vec<_>, _>>()?;
                    *schema = Schema::new(fields.into_vec());
                    **input = child.plan;
                    return Ok(Pushed {
                        plan,
                        predicates,
                        has_binding_cols: false,
                        unique_on_keys: false,
                        zero_on_empty: false,
                    });
                }
                **input = child.plan;
                exprs.extend(self.fields().map(|f| col_ref(&f)));
                *schema = self.extended(original);
                return Ok(Pushed {
                    plan,
                    predicates: child.predicates,
                    has_binding_cols: true,
                    unique_on_keys: child.unique_on_keys,
                    zero_on_empty: passes_count && child.zero_on_empty,
                });
            }
            LogicalPlan::Union { inputs, schema } => {
                // Materialize `D` up front so every branch shares identical `IS NOT DISTINCT FROM`
                // binding semantics.
                let _ = self.ensure_domain(rewrite)?;
                for branch in inputs {
                    *branch = self.push(branch.take(), PushContext::Nested, rewrite)?.plan;
                }
                *schema = self.extended(original);
                return Ok(Pushed {
                    plan,
                    predicates: self.domain_predicates(),
                    has_binding_cols: true,
                    unique_on_keys: false,
                    zero_on_empty: false,
                });
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                schema,
            } => {
                let join_type = kind.schema_join_type();
                let join_safe = !matches!(join_type, JoinType::Single)
                    && (self.infallible
                        || condition.as_ref().is_none_or(|c| {
                            let merged = left.schema_ref().merge(&right.schema_ref());
                            expr_is_infallible_folded(c, &merged, true)
                        }));
                // An uncorrelated input is the same for every binding. Carry the bindings on
                // the other input alone unless this input has unmatched rows to pad per binding.
                let bound_input = if refers_to_left(right, left) {
                    // A lateral input reads the bindings from the left row it is evaluated for.
                    **right =
                        self.rebind_plan(right.take(), Scope::default().lateral(), rewrite)?;
                    Some((true, &mut *left))
                } else if reads_binding {
                    None
                } else if !self.correlates(right)
                    && !matches!(
                        join_type,
                        JoinType::Right | JoinType::Full | JoinType::RightSemi
                    )
                {
                    Some((false, &mut *left))
                } else if !self.correlates(left)
                    && matches!(kind.as_regular(), Some(JoinType::Inner | JoinType::Cross))
                {
                    Some((false, &mut *right))
                } else {
                    None
                };
                if let Some((is_lateral, input)) = bound_input {
                    let child_ctx = if is_lateral || !join_safe {
                        PushContext::Nested
                    } else if matches!(ctx, PushContext::ScalarTop | PushContext::DirectTop) {
                        ctx
                    } else {
                        PushContext::Nested
                    };
                    let child = self.push(input.take(), child_ctx, rewrite)?;
                    **input = child.plan;
                    let mut fields = join_type.output_columns(
                        left.schema().fields,
                        right.schema().fields,
                        |f| f.nullable = true,
                    );
                    if join_type.appends_subquery_value() {
                        fields.extend(original.fields.last().cloned());
                    }
                    *schema = Schema::new(fields);
                    let out_plan = if child.has_binding_cols {
                        restore(plan, self.extended(original))
                    } else {
                        plan
                    };
                    return Ok(Pushed {
                        plan: out_plan,
                        predicates: child.predicates,
                        has_binding_cols: child.has_binding_cols,
                        unique_on_keys: false,
                        zero_on_empty: false,
                    });
                }
                // Two-sided correlated join (or outer join with correlated condition): materialize
                // `D` up front so both sides align on identical binding rows.
                let _ = self.ensure_domain(rewrite)?;
                let right_visible = right.schema();
                let mut numbered = kind.is_asof().then(|| self.numbered(rewrite)).transpose()?;
                let (expanded_left, expanded_right, domain_fields, number) =
                    if let Some((domain, number)) = &mut numbered {
                        let l = domain.push(left.take(), PushContext::Nested, rewrite)?.plan;
                        let r = domain
                            .push(right.take(), PushContext::Nested, rewrite)?
                            .plan;
                        let fields: Vec<Field> = domain.fields().collect();
                        (l, r, fields, Some(number.clone()))
                    } else {
                        let l = self.push(left.take(), PushContext::Nested, rewrite)?.plan;
                        let r = self.push(right.take(), PushContext::Nested, rewrite)?.plan;
                        let fields: Vec<Field> = self.fields().collect();
                        (l, r, fields, None)
                    };
                // Each side owns a separate copy of the binding fields. In a FULL join,
                // an independent right row may be matched for one binding and padded for another.
                let mut right_fields = right_visible.fields;
                let mut right_exprs: Vec<_> = right_fields.iter().map(col_ref).collect();
                let mut aliases = std::collections::HashMap::new();
                // The binding equalities come first so the original condition only
                // evaluates on pairs that belong to the same binding.
                let mut conditions = Vec::new();
                let mut output: Vec<_> = original.fields.iter().map(col_ref).collect();
                for left_key in domain_fields {
                    let mut right_key = left_key.clone().with_id(next_column_id());
                    right_key.name = rewrite.fresh();
                    let l = col_ref(&left_key);
                    let r = col_ref(&right_key);
                    right_exprs.push(l.clone());
                    aliases.insert(left_key.column_id(), r.clone());
                    right_fields.push(right_key);
                    if let Some(number) = &number {
                        if left_key.id == number.id {
                            conditions.push(l.eq(r));
                            continue;
                        }
                    } else {
                        conditions.push(binary(l.clone(), BinaryOp::IsNotDistinctFrom, r.clone()));
                    }
                    output.push(match join_type {
                        JoinType::Full => conditional(is_null(l.clone()), r, l),
                        JoinType::Right | JoinType::RightSemi => r,
                        _ => l,
                    });
                }
                conditions.extend(condition.take());
                match kind {
                    goose_ir::JoinKind::MarkIn(spec) => {
                        spec.right_expr = substitute_by_id(spec.right_expr.take(), &aliases);
                    }
                    goose_ir::JoinKind::Asof(spec) => {
                        spec.right_time = substitute_by_id(spec.right_time.take(), &aliases);
                    }
                    goose_ir::JoinKind::Regular(_) => {}
                }
                let right_schema = Schema::new(right_fields.into_vec());
                **right = LogicalPlan::Project {
                    input: Box::new(expanded_right),
                    exprs: right_exprs,
                    schema: right_schema.clone(),
                };
                **left = expanded_left;
                if let goose_ir::JoinKind::Regular(jt) = kind
                    && *jt == JoinType::Cross
                {
                    *jt = JoinType::Inner;
                }
                *condition = combine_conjunction(conditions);
                let mut fields =
                    join_type.output_columns(left.schema().fields, right_schema.fields, |f| {
                        f.nullable = true
                    });
                if join_type.appends_subquery_value() {
                    fields.push(
                        original
                            .fields
                            .last()
                            .ok_or_else(|| IrError::invalid_plan("Missing subquery join output"))?
                            .clone(),
                    );
                }
                *schema = Schema::new(fields);
                return Ok(Pushed {
                    plan: LogicalPlan::Project {
                        input: Box::new(plan),
                        exprs: output,
                        schema: self.extended(original),
                    },
                    predicates: self.domain_predicates(),
                    has_binding_cols: true,
                    unique_on_keys: false,
                    zero_on_empty: false,
                });
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                schema,
                ..
            } => {
                let child = self.push(input.take(), PushContext::Nested, rewrite)?;
                **input = child.plan;
                for window in window_exprs.iter_mut() {
                    window
                        .partition_by
                        .extend(self.fields().map(|f| col_ref(&f)));
                }
                let mut fields = input.schema().fields.into_vec();
                fields.extend_from_slice(&original.fields[original.len() - window_exprs.len()..]);
                *schema = Schema::new(fields);
                return Ok(Pushed {
                    plan: restore(plan, self.extended(original)),
                    predicates: child.predicates,
                    has_binding_cols: true,
                    unique_on_keys: false,
                    zero_on_empty: false,
                });
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                schema,
                default_groups,
            } => {
                let global = group_exprs.is_empty() && grouping_sets.is_empty();
                let can_skip_empty_restore = global
                    && default_groups.is_empty()
                    && (ctx == PushContext::EmptyDiscarded
                        || (ctx == PushContext::ScalarTop && original.len() == 1));
                let needs_domain_recovery =
                    !default_groups.is_empty() || (global && !can_skip_empty_restore);
                if needs_domain_recovery {
                    // Materialize `D` before recursing so `input` filters under `D` and never
                    // mixes `Eq`-absorbed nullable keys with `IS NOT DISTINCT FROM` recovery.
                    let _ = self.ensure_domain(rewrite)?;
                }
                // Push the binding domain first so `empty_groups` shares the rebound input
                // schema when grouping or aggregate expressions reference outer bindings.
                let child = self.push(input.take(), PushContext::Nested, rewrite)?;
                let mut absorbed_group_exprs: Option<Vec<Expr>> = None;
                let mut child_plan = child.plan;
                if !reads_binding
                    && default_groups.is_empty()
                    && let LogicalPlan::Project {
                        input: base,
                        exprs,
                        schema: proj_schema,
                    } = &mut child_plan
                {
                    let base_schema = base.schema_ref();
                    let base_len = base_schema.len();
                    let added_len = self.bindings.len();
                    let passthrough_ok = exprs.len() == base_len + added_len
                        && proj_schema.len() == exprs.len()
                        && base_schema.fields.iter().enumerate().all(|(i, f)| {
                            proj_schema.fields[i].column_id() == f.column_id()
                                && exprs[i] == col_ref(f)
                        })
                        && self.bindings.iter().enumerate().all(|(j, (_, bf))| {
                            proj_schema.fields[base_len + j].column_id() == bf.column_id()
                        });
                    if passthrough_ok
                        && exprs[base_len..].iter().enumerate().all(|(idx, e)| {
                            !group_exprs.iter().any(|g| same_physical_expr(g, e))
                                && !exprs[base_len..base_len + idx]
                                    .iter()
                                    .any(|prev| same_physical_expr(prev, e))
                        })
                    {
                        absorbed_group_exprs = Some(exprs.split_off(base_len));
                        child_plan = base.take();
                    }
                }
                **input = child_plan;
                // Reuse the engine's empty-input finalization, including repeated empty
                // grouping sets and the distinct set IDs generated by the binder.
                let empty_groups = (!default_groups.is_empty()).then(|| LogicalPlan::Aggregate {
                    default_groups: std::mem::take(default_groups),
                    input: Box::new(LogicalPlan::empty(input.schema())),
                    group_exprs: group_exprs.clone(),
                    grouping_sets: grouping_sets.clone(),
                    aggr_exprs: aggr_exprs.clone(),
                    schema: original.clone(),
                });
                let group_count = group_exprs.len();
                let added_len = self.bindings.len();
                if let Some(binding_exprs) = absorbed_group_exprs {
                    group_exprs.extend(binding_exprs);
                } else {
                    group_exprs.extend(self.fields().map(|f| col_ref(&f)));
                }
                for set in grouping_sets.iter_mut() {
                    set.keys.extend(group_count..group_count + added_len);
                }
                schema
                    .fields
                    .splice(group_count..group_count, self.fields());
                if let Some(empty_groups) = empty_groups {
                    let restored =
                        self.restore_grouping_sets(plan, empty_groups, original, rewrite)?;
                    return Ok(Pushed {
                        plan: restored,
                        predicates: self.domain_predicates(),
                        has_binding_cols: true,
                        unique_on_keys: false,
                        zero_on_empty: false,
                    });
                }
                if global {
                    if can_skip_empty_restore && !self.has_domain() {
                        let zero_on_empty = ctx == PushContext::ScalarTop
                            && aggr_exprs.first().is_some_and(is_count_like);
                        return Ok(Pushed {
                            plan: restore(plan, self.extended(original)),
                            predicates: child.predicates,
                            has_binding_cols: true,
                            unique_on_keys: true,
                            zero_on_empty,
                        });
                    }
                    let counts: Vec<_> = aggr_exprs.iter().map(is_count_like).collect();
                    let restored = self.restore_missing_groups(plan, original, &counts, rewrite)?;
                    return Ok(Pushed {
                        plan: restored,
                        predicates: self.domain_predicates(),
                        has_binding_cols: true,
                        unique_on_keys: false,
                        zero_on_empty: false,
                    });
                }
                return Ok(Pushed {
                    plan: restore(plan, self.extended(original)),
                    predicates: child.predicates,
                    has_binding_cols: true,
                    unique_on_keys: false,
                    zero_on_empty: false,
                });
            }
            LogicalPlan::WithCtes { ctes, body } => {
                if ctes.iter().any(|c| self.correlates(&c.plan)) {
                    return Err(IrError::invalid_sql(
                        "Correlated CTE inside subquery is not supported",
                    ));
                }
                let child = self.push(body.take(), ctx, rewrite)?;
                **body = child.plan;
                return Ok(Pushed {
                    plan,
                    predicates: child.predicates,
                    has_binding_cols: child.has_binding_cols,
                    unique_on_keys: child.unique_on_keys,
                    zero_on_empty: child.zero_on_empty,
                });
            }
            _ => {
                return Err(IrError::invalid_sql(
                    "Unsupported operator in dependent join",
                ));
            }
        }
    }

    fn restore_grouping_sets(
        &mut self,
        plan: LogicalPlan,
        empty_groups: LogicalPlan,
        original: Schema,
        rewrite: &mut Rewrite<'_>,
    ) -> Result<LogicalPlan, IrError> {
        let domain = self.ensure_domain(rewrite)?;
        let schema = self.extended(original);
        let mut actual = restore(plan, schema.clone());
        rewrite.share_outer(&mut actual);
        let mut fields = Vec::new();
        let mut exprs = Vec::new();
        let mut conditions = Vec::new();
        for f in self.fields() {
            let mut right = f.clone().with_id(next_column_id());
            right.name = rewrite.fresh();
            exprs.push(col_ref(&f));
            conditions.push(binary(
                col_ref(&f),
                BinaryOp::IsNotDistinctFrom,
                col_ref(&right),
            ));
            fields.push(right);
        }
        let seen = LogicalPlan::Project {
            input: Box::new(actual.clone()),
            exprs,
            schema: Schema::new(fields),
        };
        let absent = LogicalPlan::Join {
            left: Box::new(domain.clone()),
            right: Box::new(seen),
            condition: combine_conjunction(conditions),
            kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
            schema: domain.schema(),
        };
        let defaults = LogicalPlan::Join {
            left: Box::new(empty_groups),
            right: Box::new(absent),
            condition: None,
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            schema: schema.clone(),
        };
        Ok(LogicalPlan::Union {
            inputs: vec![actual, defaults],
            schema,
        })
    }

    fn restore_missing_groups(
        &mut self,
        plan: LogicalPlan,
        original: Schema,
        counts: &[bool],
        rewrite: &mut Rewrite<'_>,
    ) -> Result<LogicalPlan, IrError> {
        let domain = self.ensure_domain(rewrite)?;
        let mut left_fields = Vec::new();
        let mut left_exprs = Vec::new();
        let mut keys = Vec::new();
        for field in self.fields() {
            let mut fresh = field.clone().with_id(next_column_id());
            fresh.name = rewrite.fresh();
            left_exprs.push(col_ref(&field));
            keys.push(binary(
                col_ref(&field),
                BinaryOp::IsNotDistinctFrom,
                col_ref(&fresh),
            ));
            left_fields.push(fresh);
        }
        let left_schema = Schema::new(left_fields);
        let left = LogicalPlan::Project {
            input: Box::new(domain),
            exprs: left_exprs,
            schema: left_schema.clone(),
        };
        let schema = Schema::new(JoinType::Left.output_columns(
            left_schema.fields.clone(),
            plan.schema().fields,
            |f| f.nullable = true,
        ));
        let joined = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(plan),
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            condition: combine_conjunction(keys),
            schema,
        };
        let mut exprs: Vec<_> = original
            .fields
            .iter()
            .zip(counts)
            .map(|(field, count)| {
                if *count {
                    Expr::ScalarFunction {
                        func: ScalarFunc::Coalesce,
                        args: vec![col_ref(field), lit(0i64)],
                        data_type: DataType::Int64,
                    }
                } else {
                    col_ref(field)
                }
            })
            .collect();
        exprs.extend(left_schema.fields.iter().map(col_ref));
        Ok(LogicalPlan::Project {
            input: Box::new(joined),
            exprs,
            schema: self.extended(original),
        })
    }
}
