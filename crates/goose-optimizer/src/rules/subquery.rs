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

//! Lift predicates across query boundaries before ordinary join and scan optimization.
pub(crate) mod attach;
pub(crate) mod cte;
pub(crate) mod decorrelate;
pub(crate) mod dependent;
pub(crate) mod join_on;
pub(crate) mod lift;
pub(crate) mod quantified;
pub(crate) mod window;

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::resolved_col_ref;
use goose_ir::transform_expr_up;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::support::bindings::map_inner_columns;

pub struct SubqueryDecorrelation;

impl OptimizerRule for SubqueryDecorrelation {
    fn name(&self) -> &'static str {
        "SubqueryDecorrelation"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::SubqueryDecorrelation)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        if !plan.any_expr(&mut |e| matches!(e, Expr::OuterColumn { .. }) || is_subquery(e)) {
            return Ok((plan, false, Some(root_id)));
        }
        let mut rewrite = Rewrite::new(stats, memo);
        reserve_cte_ids(&plan, &mut rewrite.cte_ids);
        let mut result = rewrite.plan(plan)?;
        if !rewrite.lifted_ctes.is_empty() {
            result = crate::rules::inline_cte::wrap_or_merge_ctes(result, rewrite.lifted_ctes);
        }
        // Unsupported correlations must fail during planning, including when the outer input is
        // empty.
        if result.any_expr(&mut |e| matches!(e, Expr::OuterColumn { .. }) || is_subquery(e)) {
            return Err(IrError::invalid_sql(
                "Unsupported subquery or outer reference after decorrelation",
            ));
        }
        let out_id = (!rewrite.changed).then_some(root_id);
        Ok((result, rewrite.changed, out_id))
    }
}

pub(crate) struct Rewrite<'a> {
    pub(crate) next: usize,
    pub(crate) changed: bool,
    pub(crate) reserved: HashSet<String>,
    pub(crate) lifted_ctes: Vec<CteDef>,
    pub(crate) cte_ids: HashSet<u64>,
    pub(crate) safe_ctes: crate::algebra::Scope,
    pub(crate) stats: Option<&'a dyn goose_ir::StatisticsProvider>,
    pub(crate) memo: &'a mut PlanMemo,
}

impl<'a> Rewrite<'a> {
    pub(crate) fn new(
        stats: Option<&'a dyn goose_ir::StatisticsProvider>,
        memo: &'a mut PlanMemo,
    ) -> Self {
        Self {
            next: 0,
            changed: false,
            reserved: HashSet::new(),
            lifted_ctes: Vec::new(),
            cte_ids: HashSet::new(),
            safe_ctes: crate::algebra::Scope::new(),
            stats,
            memo,
        }
    }

    pub(crate) fn plan_is_infallible(&mut self, plan: &LogicalPlan) -> bool {
        let mut ctx =
            crate::algebra::InfallibilityCtx::new(&mut self.safe_ctes, self.stats, self.memo);
        crate::algebra::plan_is_infallible_subquery_mut(plan, &mut ctx)
    }

    pub(crate) fn expr_with_subqueries_infallible(&mut self, expr: &Expr, schema: &Schema) -> bool {
        let mut ctx =
            crate::algebra::InfallibilityCtx::new(&mut self.safe_ctes, self.stats, self.memo);
        crate::algebra::expr_with_subqueries_infallible(expr, schema, &mut ctx)
    }

    pub(crate) fn fresh(&mut self) -> String {
        loop {
            let name = format!("__subquery_{}", self.next);
            self.next += 1;
            if self.reserved.insert(name.clone()) {
                return name;
            }
        }
    }

    pub(crate) fn alloc_cte_id(&mut self) -> u64 {
        let mut id = self.cte_ids.len() as u64;
        while !self.cte_ids.insert(id) {
            id += 1;
        }
        id
    }

    pub(crate) fn share_outer(&mut self, outer: &mut LogicalPlan) {
        if has_parent_reference(outer) {
            return;
        }
        if let LogicalPlan::CteRef { id, .. } = outer
            && self
                .lifted_ctes
                .iter()
                .any(|cte| cte.id == *id && cte.materialized)
        {
            return;
        }
        // Both consumers read the same outer rows, including any non-deterministic outputs.
        let id = self.alloc_cte_id();
        let schema = outer.schema();
        self.lifted_ctes.push(CteDef {
            materialized: true,
            id,
            plan: outer.take(),
        });
        *outer = LogicalPlan::CteRef { id, schema };
    }
}

#[stacksafe::stacksafe]
pub(crate) fn reserve_cte_ids(plan: &LogicalPlan, ids: &mut HashSet<u64>) {
    match plan {
        LogicalPlan::WithCtes { ctes, .. } => ids.extend(ctes.iter().map(|cte| cte.id)),
        LogicalPlan::CteRef { id, .. } => {
            ids.insert(*id);
        }
        _ => {}
    }
    plan.visit_direct_subqueries(&mut |sub| reserve_cte_ids(sub, ids));
    for child in plan.children() {
        reserve_cte_ids(child, ids);
    }
}

/// Returns `true` when `plan` is statically guaranteed to emit at most one row, using known
/// CTE row bounds in `scope` when available.
#[stacksafe::stacksafe]
pub(crate) fn is_at_most_one_row_in_scope(
    plan: &LogicalPlan,
    scope: &crate::algebra::Scope,
) -> bool {
    if crate::algebra::is_guaranteed_single_row(plan) {
        return true;
    }
    match plan {
        LogicalPlan::Values { rows, .. } => rows.len() <= 1,
        LogicalPlan::CteRef { id, .. } => scope
            .get(id)
            .is_some_and(|props| props.max_rows.is_some_and(|m| m <= 1)),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::WithCtes { body: input, .. } => is_at_most_one_row_in_scope(input, scope),
        LogicalPlan::Limit { fetch: Some(n), .. } => *n <= 1,
        _ => false,
    }
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Kind {
    Exists,
    In,
    Scalar,
}

pub(crate) struct Pulled {
    pub(crate) plan: LogicalPlan,
    pub(crate) predicates: Vec<Expr>,
    /// True when `plan` emits at most one row per outer binding key (e.g. an absorbed global
    /// aggregate grouped by outer binding keys), allowing scalar attachment to use `Left` join
    /// directly without `Single`'s duplicate check or `Domain` materialization.
    pub(crate) unique_on_keys: bool,
    /// True when the single scalar output of `plan` is a non-nullable `COUNT` /
    /// `APPROX_COUNT_DISTINCT` over an absorbed global aggregate that defaults to `0i64` on
    /// unmatched outer rows.
    pub(crate) zero_on_empty: bool,
}

pub(crate) fn is_subquery(e: &Expr) -> bool {
    matches!(
        e,
        Expr::Exists { .. } | Expr::InSubquery { .. } | Expr::ScalarSubquery(_)
    )
}

pub(crate) fn has_parent_reference(plan: &LogicalPlan) -> bool {
    let mut refs = HashSet::new();
    plan.outer_references(1, &mut refs);
    !refs.is_empty()
}

// An outer reference in the right subtree may belong to an enclosing SELECT.
// Only the left relation's own columns introduce a lateral join boundary here.
pub(crate) fn refers_to_left(right: &LogicalPlan, left: &LogicalPlan) -> bool {
    let schema = left.schema_ref();
    let mut ids = HashSet::new();
    right.outer_reference_ids(1, &mut ids);
    ids.iter().any(|&id| schema.index_of_id(id).is_some())
}

pub(crate) fn has_outer(e: &Expr) -> bool {
    e.any_expr(&mut |node| matches!(node, Expr::OuterColumn { .. }))
}

pub(crate) fn conditional(condition: Expr, yes: Expr, no: Expr) -> Expr {
    let data_type = yes.get_type();
    Expr::Case {
        operand: None,
        when_then: vec![(condition, yes)],
        else_expr: Some(Box::new(no)),
        data_type,
    }
}

pub(crate) fn project(input: LogicalPlan, exprs: Vec<Expr>) -> Result<LogicalPlan, IrError> {
    let schema = input.schema_ref();
    let mut seen_ids = std::collections::HashSet::with_capacity(exprs.len());
    let fields = exprs
        .iter()
        .map(|e| {
            let mut f = e.to_field(&schema)?;
            if !f.id.is_bound() || !seen_ids.insert(f.id) {
                let fresh = goose_ir::next_column_id();
                seen_ids.insert(fresh);
                f = f.with_id(fresh);
            }
            Ok(f)
        })
        .collect::<Result<_, IrError>>()?;
    Ok(LogicalPlan::Project {
        input: Box::new(input),
        exprs,
        schema: Schema::new(fields),
    })
}

pub(crate) fn restore(plan: LogicalPlan, schema: Schema) -> LogicalPlan {
    if *plan.schema_ref() == schema {
        return plan;
    }
    let exprs = schema.fields.iter().map(col_ref).collect();
    LogicalPlan::Project {
        input: Box::new(plan),
        exprs,
        schema,
    }
}

// A missing ID can resolve by qualifier to one of several same-named fields.
// Keep the original input layout through both projection and substitution.
pub(crate) struct InnerColumns<'a> {
    pub(crate) source: SchemaSlotIndex<'a>,
    pub(crate) replacements: HashMap<usize, Expr>,
}

impl<'a> InnerColumns<'a> {
    pub(crate) fn new(schema: &'a Schema) -> Self {
        Self {
            source: SchemaSlotIndex::new(schema),
            replacements: HashMap::new(),
        }
    }

    pub(crate) fn slot(&self, e: &Expr) -> Option<usize> {
        match e {
            Expr::Column { id, .. } => self.source.first_by_id(*id),
            _ => None,
        }
    }

    pub(crate) fn required<'e>(
        &self,
        exprs: impl IntoIterator<Item = &'e Expr>,
    ) -> Result<BTreeSet<usize>, IrError> {
        let mut slots = BTreeSet::new();
        for expr in exprs {
            if expr.any_expr(&mut |e| {
                if let Some(i) = self.slot(e) {
                    slots.insert(i);
                    false
                } else {
                    matches!(e, Expr::Column { .. })
                }
            }) {
                return Err(IrError::invalid_plan("Missing inner subquery column"));
            }
        }
        Ok(slots)
    }

    pub(crate) fn column(&self, i: usize) -> Result<Expr, IrError> {
        self.source
            .resolved_col_ref(i)
            .ok_or_else(|| IrError::invalid_plan("Ambiguous inner subquery column"))
    }

    pub(crate) fn substitute(&self, expr: Expr) -> Result<Expr, IrError> {
        self.rebind(expr, |i| self.replacements.get(&i).cloned())
    }

    pub(crate) fn rebind(
        &self,
        expr: Expr,
        replacement: impl Fn(usize) -> Option<Expr>,
    ) -> Result<Expr, IrError> {
        map_inner_columns(expr, |column| self.slot(column).and_then(&replacement))
            .ok_or_else(|| IrError::invalid_plan("Missing inner subquery column"))
    }
}

pub(crate) fn bind_outer(expr: Expr) -> Result<Expr, IrError> {
    bind_outer_in(expr, None)
}

pub(crate) fn bind_outer_in(expr: Expr, outer: Option<&Schema>) -> Result<Expr, IrError> {
    Ok(transform_expr_up(expr, &mut |mut e| match &mut e {
        Expr::OuterColumn {
            id,
            qualifier,
            name,
            data_type,
            depth: 1,
            ..
        } => {
            let column = if let Some(schema) = outer {
                schema
                    .index_of_id(*id)
                    .and_then(|i| resolved_col_ref(schema, i))
                    .ok_or_else(|| {
                        IrError::invalid_plan("Missing or ambiguous outer subquery column")
                    })?
            } else {
                col_with_id(
                    *id,
                    qualifier.take(),
                    std::mem::take(name),
                    std::mem::replace(data_type, DataType::Null),
                )
            };
            Ok(Transformed::yes(column))
        }
        Expr::OuterColumn { depth, .. } if *depth > 1 => {
            *depth -= 1;
            Ok(Transformed::yes(e))
        }
        Expr::OuterColumn { .. } => Err(IrError::invalid_sql("Invalid lexical correlation depth")),
        _ => Ok(Transformed::no(e)),
    })?
    .data)
}

/// Orient an equality across a correlation boundary, retaining its NULL semantics.
pub(crate) fn correlation_key(e: &Expr) -> Option<(Expr, BinaryOp, Expr)> {
    let Expr::BinaryExpr {
        left,
        op: op @ (BinaryOp::Eq | BinaryOp::IsNotDistinctFrom),
        right,
        ..
    } = e
    else {
        return None;
    };
    for (outer, inner) in [(left, right), (right, left)] {
        let mut local = HashSet::new();
        outer.referenced_columns(&mut local);
        if local.is_empty() && has_outer(outer) && !has_outer(inner) {
            return Some((*outer.clone(), *op, *inner.clone()));
        }
    }
    None
}

pub(crate) type CorrelationPredicates = (Vec<(Expr, Expr)>, Vec<Expr>);

pub(crate) fn split_correlation_predicates_in(
    predicates: Vec<Expr>,
    schema: &Schema,
) -> Result<CorrelationPredicates, IrError> {
    let mut keys = Vec::new();
    let mut residual = Vec::new();
    for pred in predicates {
        if let Some((outer, BinaryOp::Eq, inner)) = correlation_key(&pred) {
            keys.push((bind_outer_in(outer, Some(schema))?, inner));
        } else {
            residual.push(bind_outer_in(pred, Some(schema))?);
        }
    }
    Ok((keys, residual))
}
