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

//! Plan-level subquery lifting, conditional expression masking, and subquery identity keys.

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::BinaryOp;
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

use crate::algebra::Scope;
use crate::algebra::expr_is_infallible_folded;
use crate::algebra::expr_with_subqueries_infallible;
use crate::algebra::plan_is_infallible_subquery_mut;
use crate::rules::constant_folding::fold_expr;
use crate::rules::inline_cte::topo_sort_ctes;
use crate::rules::subquery::Kind;
use crate::rules::subquery::Pulled;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::bind_outer_in;
use crate::rules::subquery::conditional;
use crate::rules::subquery::dependent::DependentJoin;
use crate::rules::subquery::dependent::has_deep_binding;
use crate::rules::subquery::domain::is_at_most_one_row_in_scope;
use crate::rules::subquery::has_parent_reference;
use crate::rules::subquery::is_subquery;
use crate::rules::subquery::refers_to_left;
use crate::rules::subquery::restore;
use crate::support::bindings::wrap_filter;

// Structural equality omits qualifiers, bound spellings and some literal
// encodings. A lifted expression can use all of them across several scopes.
type FieldIdentity = (ColumnId, Option<String>, String, DataType);

fn mark_cte_safe(scope: &mut Scope, id: u64, schema: Schema, max_rows: Option<usize>) {
    scope.insert(
        id,
        LogicalProperties {
            infallible: true,
            max_rows,
            schema: Some(Arc::new(schema)),
            ..LogicalProperties::default()
        },
    );
}

#[stacksafe::stacksafe]
fn collect_outer_cte_refs(plan: &LogicalPlan, scope: &mut Scope) {
    match plan {
        LogicalPlan::CteRef { id, schema } => {
            let max_rows = scope.get(id).and_then(|p| p.max_rows);
            mark_cte_safe(scope, *id, schema.clone(), max_rows);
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

/// `value` on the rows `guard` selects and NULL elsewhere.
fn masked(guard: Option<&Expr>, value: Expr) -> Expr {
    match guard {
        Some(mask) => {
            let null = lit(ScalarValue::Null(value.get_type()));
            conditional(mask.clone(), value, null)
        }
        None => value,
    }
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
        let guard = fold_expr(guard.clone(), &Schema::empty())?.data;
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
                comparison: BinaryOp::Eq,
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

    #[stacksafe::stacksafe]
    fn expr_is_subquery_infallible(&mut self, expr: &Expr, schema: &Schema) -> bool {
        if expr_with_subqueries_infallible(expr, schema, &mut self.safe_ctes) {
            return true;
        }
        match expr {
            Expr::ScalarSubquery(sub) => {
                is_at_most_one_row_in_scope(sub, &self.safe_ctes)
                    && plan_is_infallible_subquery_mut(sub, &mut self.safe_ctes)
            }
            Expr::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                operand
                    .as_deref()
                    .is_none_or(|e| self.expr_is_subquery_infallible(e, schema))
                    && when_then.iter().all(|(w, t)| {
                        self.expr_is_subquery_infallible(w, schema)
                            && self.expr_is_subquery_infallible(t, schema)
                    })
                    && else_expr
                        .as_deref()
                        .is_none_or(|e| self.expr_is_subquery_infallible(e, schema))
            }
            Expr::ScalarFunction { func, args, .. } if goose_function::scalar_is_total(*func) => {
                args.iter()
                    .all(|a| self.expr_is_subquery_infallible(a, schema))
            }
            Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
                self.expr_is_subquery_infallible(inner, schema)
            }
            _ => false,
        }
    }

    fn expr_needs_branch_guard(&mut self, expr: &Expr, schema: &Schema) -> bool {
        expr.any_expr(&mut is_subquery) && !self.expr_is_subquery_infallible(expr, schema)
    }

    pub(crate) fn expr(&mut self, e: Expr, input: &mut LogicalPlan) -> Result<Expr, IrError> {
        self.lift_expr(e, input, None)
    }

    /// An aggregate reads its arguments only for rows its FILTER keeps, so a
    /// subquery in an argument is evaluated under that condition.
    pub(crate) fn aggregate_expr(
        &mut self,
        mut e: Expr,
        input: &mut LogicalPlan,
    ) -> Result<Expr, IrError> {
        if let Expr::Aggregate {
            args,
            filter,
            order_by,
            ..
        } = &mut e
            && self.guard_filtered_arguments(args, order_by, filter, input)?
        {
            return Ok(e);
        }
        self.expr(e, input)
    }

    /// Lifts subqueries in the arguments of an aggregate or window function with a
    /// FILTER clause so they run only for rows the FILTER keeps. Returns whether
    /// the expression was rewritten.
    pub(crate) fn guard_filtered_arguments(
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
            *arg = self.lift_expr(arg.take(), input, Some(&selected))?;
        }
        for key in order_by.iter_mut() {
            key.expr = self.lift_expr(key.expr.take(), input, Some(&selected))?;
        }
        **filter = selected;
        Ok(true)
    }

    pub(crate) fn guard_slot(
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
    fn lift_expr(
        &mut self,
        e: Expr,
        input: &mut LogicalPlan,
        guard: Option<&Expr>,
    ) -> Result<Expr, IrError> {
        if !e.any_expr(&mut is_subquery) {
            return Ok(e);
        }
        let mut node = simplify_case(e)?.data;
        let schema = input.schema();
        if let Expr::BinaryExpr {
            left, op, right, ..
        } = &mut node
            && op.is_logical()
            && self.expr_needs_branch_guard(right, &schema)
        {
            let absorb = *op == BinaryOp::Or;
            let mut value = self.lift_expr(left.take(), input, guard)?;
            if matches!(&value, Expr::Literal(ScalarValue::Boolean(b)) if *b == absorb) {
                return Ok(value);
            }
            // Materialize the left operand once on active rows. UNKNOWN still needs
            // the right operand so `NULL AND FALSE = FALSE` and `NULL OR TRUE = TRUE`.
            value = masked(guard, value);
            **left = self.guard_slot(input, value)?;
            let active = conditional(left.as_ref().clone().eq(lit(absorb)), lit(false), lit(true));
            let active = match guard {
                Some(mask) => mask.clone().and(active),
                None => active,
            };
            let mask = self.guard_slot(input, active)?;
            **right = self.lift_expr(right.take(), input, Some(&mask))?;
            return Ok(node);
        }
        if matches!(node, Expr::Case { .. })
            && self.expr_needs_branch_guard(&node, &schema)
            && let Expr::Case {
                operand,
                when_then,
                else_expr,
                data_type,
            } = &mut node
        {
            let base = if let Some(base) = operand.take() {
                let value = self.lift_expr(*base, input, guard)?;
                Some(self.guard_slot(input, masked(guard, value))?)
            } else {
                None
            };
            let mut remaining = guard.cloned().unwrap_or_else(|| lit(true));
            let mut arms = Vec::new();
            for (when, then) in std::mem::take(when_then) {
                let when = self.lift_expr(when, input, Some(&remaining))?;
                let condition = match &base {
                    Some(base) => base.clone().eq(when),
                    None => when,
                };
                let matches = conditional(condition, lit(true), lit(false));
                let selected =
                    self.guard_slot(input, conditional(remaining.clone(), matches, lit(false)))?;
                let then = self.lift_expr(then, input, Some(&selected))?;
                remaining =
                    self.guard_slot(input, remaining.and(unary(UnaryOp::Not, selected.clone())))?;
                arms.push((selected, then));
            }
            let fallback = else_expr
                .take()
                .map(|e| self.lift_expr(*e, input, Some(&remaining)).map(Box::new))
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
            && args
                .iter()
                .skip(1)
                .any(|a| self.expr_needs_branch_guard(a, &schema))
        {
            // COALESCE reads an argument only where every earlier one is NULL.
            let mut remaining = guard.cloned().unwrap_or_else(|| lit(true));
            let last = args.len() - 1;
            for (i, arg) in args.iter_mut().enumerate() {
                let scope = if i == 0 { guard } else { Some(&remaining) };
                let value = self.lift_expr(arg.take(), input, scope)?;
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
            self.lift_expr(e, input, guard).map(Transformed::yes)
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
                if *comparison == BinaryOp::Eq {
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
                    let probe = self.guard_slot(input, masked(guard, expr.take()))?;
                    let field = probe.to_field(&input.schema())?;
                    let outer = Expr::OuterColumn {
                        id: field.id,
                        qualifier: field.qualifier,
                        name: field.name,
                        data_type: field.data_type,
                        nullable: field.nullable,
                        depth: 1,
                    };
                    let right = self.lift_subquery_ctes(subquery.take(), input, guard)?;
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
            && guard.is_none()
            && let Some(value) = self.scalar_window(input, &inner)
        {
            return Ok(value);
        }
        let (join, value) =
            self.attach_selected(input.take(), inner, kind, negative, probe, (false, guard))?;
        *input = join;
        Ok(value)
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
                    let max_rows =
                        is_at_most_one_row_in_scope(&cte.plan, &self.safe_ctes).then_some(1);
                    if plan_is_infallible_subquery_mut(&cte.plan, &mut self.safe_ctes) {
                        mark_cte_safe(&mut self.safe_ctes, cte.id, cte.plan.schema(), max_rows);
                    } else if max_rows.is_some() {
                        self.safe_ctes.insert(
                            cte.id,
                            LogicalProperties {
                                max_rows,
                                schema: Some(Arc::new(cte.plan.schema())),
                                ..LogicalProperties::default()
                            },
                        );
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
                let saved_safe = self.safe_ctes.clone();
                collect_outer_cte_refs(input, &mut self.safe_ctes);
                let lifted = (|| -> Result<LogicalPlan, IrError> {
                    let conjuncts = split_conjunction(predicate.take());
                    // Deterministic infallible plain conjuncts (including equi-join conditions over
                    // cross-joined inputs) can never fail and only narrow the outer relation before
                    // lifting subqueries, avoiding Cartesian cross joins while letting the 1-row
                    // Domain Gate short-circuit dead fallible subqueries.
                    let (plain, rest): (Vec<_>, Vec<_>) = conjuncts.into_iter().partition(|e| {
                        !e.any_expr(&mut is_subquery)
                            && expr_is_infallible_folded(e, &original, true)
                            && e.is_deterministic_scalar()
                    });
                    let mut base = wrap_filter(input.take(), plain);
                    for expr in rest {
                        base = self.lift_filter_conjunct(base, expr)?;
                    }
                    Ok(restore(base, original))
                })();
                self.safe_ctes = saved_safe;
                lifted?
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } if exprs.iter().any(|e| e.any_expr(&mut is_subquery)) => {
                let saved_safe = self.safe_ctes.clone();
                collect_outer_cte_refs(input, &mut self.safe_ctes);
                let mut base = input.take();
                let out = std::mem::take(exprs)
                    .into_iter()
                    .map(|e| self.expr(e, &mut base))
                    .collect::<Result<_, _>>();
                self.safe_ctes = saved_safe;
                LogicalPlan::Project {
                    input: Box::new(base),
                    exprs: out?,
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
