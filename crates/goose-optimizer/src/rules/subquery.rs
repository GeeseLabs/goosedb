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
pub(crate) mod cte;
pub(crate) mod decorrelate;
pub(crate) mod dependent;
pub(crate) mod domain;
pub(crate) mod guard_tree;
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
        _memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        if !plan.any_expr(&mut |e| matches!(e, Expr::OuterColumn { .. }) || is_subquery(e)) {
            return Ok((plan, false, Some(root_id)));
        }
        let mut rewrite = Rewrite::default();
        if let Some(stats) = stats {
            collect_table_rows(&plan, stats, &mut rewrite.table_rows);
        }
        domain::reserve_cte_ids(&plan, &mut rewrite.cte_ids);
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

#[stacksafe::stacksafe]
fn collect_table_rows(
    plan: &LogicalPlan,
    stats: &dyn goose_ir::StatisticsProvider,
    out: &mut HashMap<String, f64>,
) {
    if let LogicalPlan::TableScan(scan) = plan
        && !out.contains_key(&scan.table_name)
        && let Some(rows) = stats
            .table_stats(&scan.table_name)
            .and_then(|t| t.num_rows)
            .map(|n| n.costing_value() as f64)
    {
        out.insert(scan.table_name.clone(), rows);
    }
    plan.visit_direct_subqueries(&mut |sub| collect_table_rows(sub, stats, out));
    for child in plan.children() {
        collect_table_rows(child, stats, out);
    }
}

#[derive(Default)]
pub(crate) struct Rewrite {
    pub(crate) next: usize,
    pub(crate) changed: bool,
    pub(crate) reserved: HashSet<String>,
    pub(crate) lifted_ctes: Vec<CteDef>,
    pub(crate) cte_ids: HashSet<u64>,
    pub(crate) table_rows: HashMap<String, f64>,
    pub(crate) safe_ctes: crate::algebra::Scope,
    pub(crate) domain_source: Option<LogicalPlan>,
    pub(crate) guarded_domain: bool,
    pub(crate) shared_scalar_agg_sources: HashSet<LogicalPlan>,
}

impl Rewrite {
    pub(crate) fn fresh(&mut self) -> String {
        loop {
            let name = format!("__subquery_{}", self.next);
            self.next += 1;
            if self.reserved.insert(name.clone()) {
                return name;
            }
        }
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
    // Empty-group values in plan output order, including hidden binding keys.
    pub(crate) empty: Option<Vec<Expr>>,
    // A scalar aggregate produces one row per domain, even if HAVING rejects it.
    // Keep an existence flag to distinguish a rejected actual group from an absent group.
    pub(crate) valid: Option<Expr>,
}

impl Pulled {
    pub(crate) fn plain(plan: LogicalPlan) -> Self {
        Self {
            plan,
            predicates: vec![],
            empty: None,
            valid: None,
        }
    }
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
    right.outer_reference_ids_in(1, &schema, &mut ids);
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
    let fields = exprs
        .iter()
        .map(|e| {
            let mut f = e.to_field(&schema)?;
            if !f.id.is_bound() {
                f = f.with_id(goose_ir::next_column_id());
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
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => self.source.resolve_column(*id, qualifier.as_deref(), name),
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

    pub(crate) fn on_empty(&self, expr: Expr, defaults: &[Expr]) -> Result<Expr, IrError> {
        self.rebind(expr, |i| defaults.get(i).cloned())
    }

    pub(crate) fn project_defaults(
        &self,
        empty: &mut Option<Vec<Expr>>,
        exprs: &[Expr],
    ) -> Result<(), IrError> {
        if let Some(defaults) = empty {
            *defaults = exprs
                .iter()
                .map(|e| self.on_empty(e.clone(), defaults))
                .collect::<Result<_, _>>()?;
        }
        Ok(())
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
                    .resolve_column(*id, qualifier.as_deref(), name)
                    .and_then(|i| resolved_col_ref(schema, i))
                    .ok_or_else(|| {
                        IrError::invalid_plan("Missing or ambiguous outer subquery column")
                    })?
            } else {
                // Even a bound ID may need qualified fallback on an ID-less input.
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
