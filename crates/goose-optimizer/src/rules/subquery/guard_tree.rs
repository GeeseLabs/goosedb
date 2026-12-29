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

use std::collections::BTreeMap;
use std::collections::HashMap;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::count_star;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::transform_expr_up;

use super::Rewrite;
use super::conditional;
use super::has_parent_reference;
use super::is_subquery;
use super::restore;
use crate::algebra::Scope;
use crate::algebra::expr_is_infallible_folded;
use crate::algebra::expr_with_subqueries_infallible;
use crate::algebra::plan_is_infallible_subquery_mut;
use crate::support::bindings::wrap_filter;

type JoinEdge = (usize, Vec<(ColumnId, ColumnId)>);
type JoinAdj = Vec<Vec<JoinEdge>>;

#[stacksafe::stacksafe]
fn estimate_leaf_rows(plan: &LogicalPlan, table_rows: &HashMap<String, f64>) -> f64 {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let base = table_rows
                .get(&scan.table_name)
                .copied()
                .unwrap_or(goose_ir::stats::cardinality::DEFAULT_BASE_ROWS);
            let mut rows = if scan.filters.is_empty() {
                base
            } else {
                (base * 0.1).max(1.0)
            };
            if let Some(lim) = scan.limit {
                rows = rows.min(lim as f64);
            }
            rows
        }
        LogicalPlan::Values { rows, .. } => rows.len() as f64,
        LogicalPlan::Filter { input, .. } => (estimate_leaf_rows(input, table_rows) * 0.1).max(1.0),
        LogicalPlan::Project { input, .. } | LogicalPlan::Sort { input, .. } => {
            estimate_leaf_rows(input, table_rows)
        }
        LogicalPlan::Limit { input, fetch, .. } => {
            let rows = estimate_leaf_rows(input, table_rows);
            fetch.map_or(rows, |f| rows.min(f as f64))
        }
        LogicalPlan::Aggregate {
            input, group_exprs, ..
        } => {
            if group_exprs.is_empty() {
                1.0
            } else {
                (estimate_leaf_rows(input, table_rows) * 0.5).max(1.0)
            }
        }
        LogicalPlan::Join { left, right, .. } => {
            estimate_leaf_rows(left, table_rows).max(estimate_leaf_rows(right, table_rows))
        }
        LogicalPlan::Union { inputs, .. } => inputs
            .iter()
            .map(|p| estimate_leaf_rows(p, table_rows))
            .sum(),
        LogicalPlan::WithCtes { body, .. } => estimate_leaf_rows(body, table_rows),
        _ => goose_ir::stats::cardinality::DEFAULT_BASE_ROWS,
    }
}

fn flatten_cross_leaves(plan: &LogicalPlan, leaves: &mut Vec<LogicalPlan>) {
    if let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
        ..
    } = plan
    {
        flatten_cross_leaves(left, leaves);
        flatten_cross_leaves(right, leaves);
    } else {
        leaves.push(plan.clone());
    }
}

fn referenced_leaves(expr: &Expr, col_to_leaf: &HashMap<ColumnId, usize>) -> Option<Vec<usize>> {
    let mut leaves = Vec::new();
    let mut ok = true;
    expr.any_expr(&mut |node| {
        if let Expr::Column { id, .. } = node {
            match col_to_leaf.get(id) {
                Some(&idx) => {
                    if !leaves.contains(&idx) {
                        leaves.push(idx);
                    }
                }
                None => {
                    ok = false;
                    return true;
                }
            }
        }
        false
    });
    ok.then_some(leaves)
}

pub(super) fn not_false_expr(expr: Expr, schema: &Schema) -> Expr {
    if !expr.nullable(schema) {
        expr
    } else {
        conditional(expr.eq(lit(false)), lit(false), lit(true))
    }
}

fn left_semi(left: LogicalPlan, right: LogicalPlan, keys: Vec<(Expr, Expr)>) -> LogicalPlan {
    let schema = left.schema();
    LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        condition: goose_ir::join_condition(keys, None),
        schema,
    }
}

/// How `try_lift_with_non_cross_guard` can lift a filter's first fallible
/// conjunct.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum UncorrelatedConjunctKind<'a> {
    /// Uncorrelated scalar subqueries in an otherwise infallible expression with
    /// no `AND`/`OR`, `CASE`, `EXISTS` or `IN` around them.
    Scalar,
    /// `probe IN (uncorrelated subquery)` with an infallible, subquery-free probe.
    In {
        probe: &'a Expr,
        subquery: &'a LogicalPlan,
    },
    /// `[NOT] EXISTS (uncorrelated subquery)`.
    Exists {
        subquery: &'a LogicalPlan,
        negated: bool,
    },
}

impl<'a> UncorrelatedConjunctKind<'a> {
    /// `None` when the conjunct needs the general guarded path.
    pub fn classify(expr: &'a Expr, schema: &Schema) -> Option<Self> {
        if let Expr::InSubquery {
            comparison: BinaryOp::Eq,
            expr: probe,
            subquery,
            negated: false,
        } = expr
        {
            let liftable = !probe.any_expr(&mut is_subquery)
                && expr_is_infallible_folded(probe, schema, true)
                && !has_parent_reference(subquery);
            return liftable.then_some(Self::In { probe, subquery });
        }
        if let Expr::Exists { subquery, negated } = expr {
            return (!has_parent_reference(subquery)).then_some(Self::Exists {
                subquery,
                negated: *negated,
            });
        }
        let blocked = expr.any_expr(&mut |node| match node {
            Expr::ScalarSubquery(sub) => has_parent_reference(sub),
            Expr::Exists { .. }
            | Expr::InSubquery { .. }
            | Expr::Case { .. }
            | Expr::OuterColumn { .. } => true,
            Expr::BinaryExpr { op, .. } => op.is_logical(),
            _ => false,
        });
        if blocked {
            return None;
        }
        // Infallible once each scalar subquery is replaced by a typed column.
        let mut fields = schema.fields.clone();
        let replaced = transform_expr_up(expr.clone(), &mut |node| match &node {
            Expr::ScalarSubquery(sub) => {
                let sub_schema = sub.schema();
                let f0 = sub_schema.fields.first().ok_or_else(one_column_error)?;
                let field = Field::new("__scalar_probe", f0.data_type.clone(), true)
                    .with_id(goose_ir::next_column_id());
                fields.push(field.clone());
                Ok(Transformed::yes(col_ref(&field)))
            }
            _ => Ok(Transformed::no(node)),
        })
        .ok()?;
        let saw_scalar = fields.len() > schema.len();
        let dummy_schema = Schema::new(fields.into_vec());
        (saw_scalar && expr_is_infallible_folded(&replaced.data, &dummy_schema, true))
            .then_some(Self::Scalar)
    }
}

fn one_column_error() -> IrError {
    IrError::invalid_sql("Subquery requires exactly one output column")
}

impl Rewrite {
    fn limit_one_true(&mut self, plan: LogicalPlan) -> LogicalPlan {
        let field =
            Field::new(self.fresh(), DataType::Boolean, false).with_id(goose_ir::next_column_id());
        LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(plan),
                exprs: vec![lit(true)],
                schema: Schema::new(vec![field]),
            }),
            skip: 0,
            fetch: Some(1),
        }
    }

    fn project_fresh_cols(
        &mut self,
        plan: LogicalPlan,
        cols: &[Field],
    ) -> (LogicalPlan, Vec<Field>) {
        let mut exprs = Vec::with_capacity(cols.len());
        let mut fields = Vec::with_capacity(cols.len());
        for col in cols {
            let fresh = Field::new(self.fresh(), col.data_type.clone(), col.nullable)
                .with_id(goose_ir::next_column_id());
            exprs.push(col_ref(col));
            fields.push(fresh);
        }
        (
            LogicalPlan::Project {
                input: Box::new(plan),
                exprs,
                schema: Schema::new(fields.clone()),
            },
            fields,
        )
    }

    fn attach_left_mark(
        &mut self,
        left: LogicalPlan,
        right: LogicalPlan,
        keys: Vec<(Expr, Expr)>,
    ) -> (LogicalPlan, Expr) {
        let mark_field =
            Field::new(self.fresh(), DataType::Boolean, false).with_id(goose_ir::next_column_id());
        let mut fields = left.schema().fields.into_vec();
        fields.push(mark_field.clone());
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(JoinType::LeftMark),
            condition: goose_ir::join_condition(keys, None),
            schema: Schema::new(fields),
        };
        (join, col_ref(&mark_field))
    }

    /// Builds a `0..=1` row permission plan (with 1 non-null `Boolean` column `true`)
    /// that is non-empty iff there exists a tuple in the cross product of `input`'s
    /// base leaves where all `leading_plain` predicates evaluate to `NOT FALSE`
    /// (`TRUE` or `UNKNOWN`), using only linear-time semi/mark equi-joins (zero `Cross` joins).
    ///
    /// Returns `Ok(None)` if `input` / `leading_plain` is not an acyclic forest of
    /// 1- or 2-key equi-joins over `>= 2` infallible leaves.
    fn exists_not_false_join_tree(
        &mut self,
        input: &LogicalPlan,
        leading_plain: &[Expr],
        safe_ctes: &mut Scope,
    ) -> Result<Option<LogicalPlan>, IrError> {
        let mut leaves = Vec::new();
        flatten_cross_leaves(input, &mut leaves);
        if leaves.len() < 2 {
            return Ok(None);
        }
        for leaf in &leaves {
            if !plan_is_infallible_subquery_mut(leaf, safe_ctes) {
                return Ok(None);
            }
        }

        let mut col_to_leaf: HashMap<ColumnId, usize> = HashMap::new();
        let mut col_to_field: HashMap<ColumnId, Field> = HashMap::new();
        for (idx, leaf) in leaves.iter().enumerate() {
            for field in &leaf.schema().fields {
                if !field.id.is_bound() || col_to_leaf.insert(field.id, idx).is_some() {
                    return Ok(None);
                }
                col_to_field.insert(field.id, field.clone());
            }
        }

        let mut leaf_preds: Vec<Vec<Expr>> = vec![Vec::new(); leaves.len()];
        let mut edge_map: BTreeMap<(usize, usize), Vec<(ColumnId, ColumnId)>> = BTreeMap::new();
        for pred in leading_plain {
            let Some(touched) = referenced_leaves(pred, &col_to_leaf) else {
                return Ok(None);
            };
            match touched.as_slice() {
                [] => leaf_preds[0].push(pred.clone()),
                [u] => leaf_preds[*u].push(pred.clone()),
                [_, _] => {
                    let Expr::BinaryExpr {
                        left,
                        op: BinaryOp::Eq,
                        right,
                        ..
                    } = pred
                    else {
                        return Ok(None);
                    };
                    let (
                        Expr::Column {
                            id: id_l,
                            data_type: dt_l,
                            ..
                        },
                        Expr::Column {
                            id: id_r,
                            data_type: dt_r,
                            ..
                        },
                    ) = (left.as_ref(), right.as_ref())
                    else {
                        return Ok(None);
                    };
                    if dt_l != dt_r {
                        return Ok(None);
                    }
                    // Two leaves are referenced, so the columns are on different ones.
                    let (u, v) = (col_to_leaf[id_l], col_to_leaf[id_r]);
                    let (edge, pair) = if u < v {
                        ((u, v), (*id_l, *id_r))
                    } else {
                        ((v, u), (*id_r, *id_l))
                    };
                    let entry = edge_map.entry(edge).or_default();
                    if !entry.contains(&pair) {
                        entry.push(pair);
                    }
                    if entry.len() > 2 {
                        return Ok(None);
                    }
                }
                _ => return Ok(None),
            }
        }

        // Build adjacency list, verify each connected component is acyclic (a forest),
        // and root each component at its largest estimated leaf so fact tables stay on
        // the `LIMIT 1` probe spine rather than being materialized into right-side mark CTEs.
        let n = leaves.len();
        let leaf_est: Vec<f64> = leaves
            .iter()
            .enumerate()
            .map(|(i, leaf)| {
                let rows = estimate_leaf_rows(leaf, &self.table_rows);
                if leaf_preds[i].is_empty() {
                    rows
                } else {
                    (rows * 0.1).max(1.0)
                }
            })
            .collect();
        let mut adj: JoinAdj = vec![Vec::new(); n];
        for ((u, v), pairs) in edge_map {
            let rev: Vec<(ColumnId, ColumnId)> = pairs.iter().map(|&(a, b)| (b, a)).collect();
            adj[u].push((v, pairs));
            adj[v].push((u, rev));
        }
        let mut seen = vec![false; n];
        let mut roots = Vec::new();
        let mut children: JoinAdj = vec![Vec::new(); n];
        for start in 0..n {
            if seen[start] {
                continue;
            }
            let mut component = Vec::new();
            let mut stack = vec![(start, usize::MAX)];
            seen[start] = true;
            while let Some((u, parent)) = stack.pop() {
                component.push(u);
                for (v, _) in &adj[u] {
                    if *v == parent {
                        continue;
                    }
                    if seen[*v] {
                        // Cycle detected — fail closed to existing guarded_expr.
                        return Ok(None);
                    }
                    seen[*v] = true;
                    stack.push((*v, u));
                }
            }
            let root = component
                .iter()
                .copied()
                .max_by(|&a, &b| leaf_est[a].total_cmp(&leaf_est[b]).then_with(|| b.cmp(&a)))
                .expect("non-empty connected component");
            roots.push(root);
            let mut orient_stack = vec![(root, usize::MAX)];
            while let Some((u, parent)) = orient_stack.pop() {
                for (v, pairs) in &adj[u] {
                    if *v == parent {
                        continue;
                    }
                    children[u].push((*v, pairs.clone()));
                    orient_stack.push((*v, u));
                }
            }
        }

        // Collect needed join-key columns per leaf and build fresh-ID leaf plans.
        let mut needed_cols: Vec<Vec<ColumnId>> = vec![Vec::new(); n];
        for u in 0..n {
            for (_, pairs) in &adj[u] {
                for &(cid, _) in pairs {
                    if !needed_cols[u].contains(&cid) {
                        needed_cols[u].push(cid);
                    }
                }
            }
        }

        let mut leaf_plans: Vec<Option<LogicalPlan>> = Vec::with_capacity(n);
        let mut fresh_col_map: HashMap<ColumnId, Field> = HashMap::new();
        for (i, leaf) in leaves.into_iter().enumerate() {
            let leaf_schema = leaf.schema();
            let preds = std::mem::take(&mut leaf_preds[i])
                .into_iter()
                .map(|p| not_false_expr(p, &leaf_schema))
                .collect();
            let filtered = wrap_filter(leaf, preds);
            leaf_plans.push(Some(if needed_cols[i].is_empty() {
                self.limit_one_true(filtered)
            } else {
                let cols: Vec<Field> = needed_cols[i]
                    .iter()
                    .map(|cid| col_to_field[cid].clone())
                    .collect();
                let (plan, fresh) = self.project_fresh_cols(filtered, &cols);
                fresh_col_map.extend(needed_cols[i].iter().copied().zip(fresh));
                plan
            }));
        }

        // Bottom-up reduction per connected component.
        let mut comp_guards = Vec::with_capacity(roots.len());
        for root in roots {
            let reduced =
                self.reduce_not_false_node(root, &children, &mut leaf_plans, &fresh_col_map);
            let guard = if needed_cols[root].is_empty() {
                reduced
            } else {
                self.limit_one_true(reduced)
            };
            comp_guards.push(guard);
        }

        Ok(comp_guards
            .into_iter()
            .reduce(|combined, other| left_semi(combined, other, Vec::new())))
    }

    #[stacksafe::stacksafe]
    fn reduce_not_false_node(
        &mut self,
        u: usize,
        children: &[Vec<JoinEdge>],
        leaf_plans: &mut [Option<LogicalPlan>],
        fresh_col_map: &HashMap<ColumnId, Field>,
    ) -> LogicalPlan {
        let mut u_plan = leaf_plans[u].take().expect("node visited once");
        for (v, pairs) in &children[u] {
            let mut child_plan =
                self.reduce_not_false_node(*v, children, leaf_plans, fresh_col_map);
            let keys: Vec<(&Field, &Field)> = pairs
                .iter()
                .map(|(u, c)| (&fresh_col_map[u], &fresh_col_map[c]))
                .collect();
            // Keys that cannot be NULL need no UNKNOWN tracking.
            if keys.iter().all(|(u, c)| !u.nullable && !c.nullable) {
                let (rhs, on) = self.project_keys(child_plan, &keys);
                u_plan = left_semi(u_plan, rhs, on);
                continue;
            }
            self.share_outer(&mut child_plan);
            let u_orig = u_plan.schema();
            let (marked, survive) = match keys.as_slice() {
                [key] => self.mark_one_key(u_plan, &child_plan, *key),
                [first, second] => self.mark_two_keys(u_plan, &child_plan, *first, *second),
                _ => unreachable!("edge_map caps key pairs at 2"),
            };
            let filtered = restore(wrap_filter(marked, vec![survive]), u_orig);
            let non_empty = self.limit_one_true(child_plan);
            u_plan = left_semi(filtered, non_empty, Vec::new());
        }
        u_plan
    }

    /// Projects the right column of each `(left, right)` key under a fresh name
    /// and pairs it with the left column.
    fn project_keys(
        &mut self,
        right: LogicalPlan,
        keys: &[(&Field, &Field)],
    ) -> (LogicalPlan, Vec<(Expr, Expr)>) {
        let cols: Vec<Field> = keys.iter().map(|(_, r)| (*r).clone()).collect();
        let (right, fields) = self.project_fresh_cols(right, &cols);
        let on = keys
            .iter()
            .zip(&fields)
            .map(|((l, _), r)| (col_ref(l), col_ref(r)))
            .collect();
        (right, on)
    }

    fn mark_matches(
        &mut self,
        left: LogicalPlan,
        right: LogicalPlan,
        keys: &[(&Field, &Field)],
    ) -> (LogicalPlan, Expr) {
        let (right, on) = self.project_keys(right, keys);
        self.attach_left_mark(left, right, on)
    }

    fn mark_non_empty(&mut self, left: LogicalPlan, right: LogicalPlan) -> (LogicalPlan, Expr) {
        let exists = self.limit_one_true(right);
        self.attach_left_mark(left, exists, Vec::new())
    }

    /// Marks `left` and returns the predicate keeping rows whose key comparison
    /// with some `child` row is not `FALSE`.
    fn mark_one_key(
        &mut self,
        left: LogicalPlan,
        child: &LogicalPlan,
        (u, c): (&Field, &Field),
    ) -> (LogicalPlan, Expr) {
        let (mut plan, mut survive) = self.mark_matches(left, child.clone(), &[(u, c)]);
        if u.nullable {
            survive = is_null(col_ref(u)).or(survive);
        }
        if c.nullable {
            let null_rows = wrap_filter(child.clone(), vec![is_null(col_ref(c))]);
            let (marked, has_null) = self.mark_non_empty(plan, null_rows);
            plan = marked;
            survive = has_null.or(survive);
        }
        (plan, survive)
    }

    /// [`Self::mark_one_key`] for a conjunction of two key comparisons.
    fn mark_two_keys(
        &mut self,
        left: LogicalPlan,
        child: &LogicalPlan,
        (u1, c1): (&Field, &Field),
        (u2, c2): (&Field, &Field),
    ) -> (LogicalPlan, Expr) {
        let null_rows = |cols: &[&Field]| {
            let preds = cols.iter().map(|c| is_null(col_ref(c))).collect();
            wrap_filter(child.clone(), preds)
        };
        let (p, m_both) = self.mark_matches(left, child.clone(), &[(u1, c1), (u2, c2)]);
        let (p, m_k1_c2n) = self.mark_matches(p, null_rows(&[c2]), &[(u1, c1)]);
        let (p, m_k2_c1n) = self.mark_matches(p, null_rows(&[c1]), &[(u2, c2)]);
        let (p, m_k1_any) = self.mark_matches(p, child.clone(), &[(u1, c1)]);
        let (p, m_k2_any) = self.mark_matches(p, child.clone(), &[(u2, c2)]);
        let (p, m_nn) = self.mark_non_empty(p, null_rows(&[c1, c2]));
        let (p, m_c1n) = self.mark_non_empty(p, null_rows(&[c1]));
        let (p, m_c2n) = self.mark_non_empty(p, null_rows(&[c2]));
        let survive = m_nn
            .or(is_null(col_ref(u1)).and(is_null(col_ref(u2))))
            .or(is_null(col_ref(u1)).and(m_c2n.or(m_k2_any)))
            .or(is_null(col_ref(u2)).and(m_c1n.or(m_k1_any)))
            .or(m_k1_c2n)
            .or(m_k2_c1n)
            .or(m_both);
        (p, survive)
    }

    /// Plans an uncorrelated one-column subquery so that it runs only when
    /// `permission` has a row, and renames its output.
    fn plan_permitted(
        &mut self,
        subquery: LogicalPlan,
        permission: &LogicalPlan,
    ) -> Result<(LogicalPlan, Field), IrError> {
        if subquery.schema().len() != 1 {
            return Err(one_column_error());
        }
        let planned = self.plan_unshared(subquery)?;
        let guarded = self.guard_evaluation_with_permission(planned, permission.clone())?;
        let guarded = left_semi(guarded, permission.clone(), Vec::new());
        let output = guarded.schema().field(0).clone();
        let (projected, mut fields) =
            self.project_fresh_cols(guarded, std::slice::from_ref(&output));
        Ok((projected, fields.remove(0)))
    }

    /// Attempts to lift a `Filter` whose leading conjuncts (possibly empty) are infallible plain
    /// equi-join or single-table predicates followed by one fallible uncorrelated scalar/IN
    /// subquery conjunct (and any remaining infallible conjuncts) without introducing a
    /// multi-table `Cross` join.
    pub(super) fn try_lift_with_non_cross_guard(
        &mut self,
        input: &mut LogicalPlan,
        conjuncts: &[Expr],
        original: &Schema,
        filter_safe_ctes: &mut Scope,
    ) -> Result<Option<LogicalPlan>, IrError> {
        let Some(plain_len) = conjuncts.iter().position(|e| e.any_expr(&mut is_subquery)) else {
            return Ok(None);
        };
        let (leading_plain, rest) = conjuncts.split_at(plain_len);
        if !leading_plain
            .iter()
            .all(|e| expr_is_infallible_folded(e, original, true))
        {
            return Ok(None);
        }
        if rest[1..]
            .iter()
            .any(|e| !expr_with_subqueries_infallible(e, original, filter_safe_ctes))
        {
            return Ok(None);
        }
        let target = &rest[0];
        let Some(kind) = UncorrelatedConjunctKind::classify(target, original) else {
            return Ok(None);
        };

        let mut all_scalars_infallible = matches!(kind, UncorrelatedConjunctKind::Scalar);
        let mut scalar_count = 0usize;
        if all_scalars_infallible {
            target.any_expr(&mut |node| {
                if let Expr::ScalarSubquery(sub) = node {
                    scalar_count += 1;
                    if !plan_is_infallible_subquery_mut(sub, filter_safe_ctes) {
                        all_scalars_infallible = false;
                        return true;
                    }
                }
                false
            });
        }

        if all_scalars_infallible && scalar_count >= 1 {
            // Every scalar subquery in `target` is internally infallible: only >1 row can
            // error. Keep `permission`'s helper CTEs scoped inside `permission` and evaluate
            // each `LIMIT 2` subquery first so the common `COUNT(*) <= 1` path skips the
            // outer join-tree existence check completely.
            let saved_lifted = std::mem::take(&mut self.lifted_ctes);
            let perm_opt =
                self.exists_not_false_join_tree(input, leading_plain, filter_safe_ctes)?;
            let perm_ctes = std::mem::replace(&mut self.lifted_ctes, saved_lifted);
            let Some(mut permission) = perm_opt else {
                return Ok(None);
            };
            if !perm_ctes.is_empty() {
                permission = super::super::inline_cte::wrap_or_merge_ctes(permission, perm_ctes);
            }

            let mut prepared: Vec<(LogicalPlan, LogicalPlan, LogicalPlan)> =
                Vec::with_capacity(scalar_count);
            let mut placeholders: Vec<Field> = Vec::with_capacity(scalar_count);
            let rewritten = transform_expr_up(target.clone(), &mut |mut node| {
                let Expr::ScalarSubquery(sub) = &mut node else {
                    return Ok(Transformed::no(node));
                };
                if sub.schema().len() != 1 {
                    return Err(one_column_error());
                }
                let planned = self.plan_unshared(sub.take())?;
                let mut sub2 = LogicalPlan::Limit {
                    input: Box::new(planned),
                    skip: 0,
                    fetch: Some(2),
                };
                self.share_outer(&mut sub2);
                let cnt_field = Field::new(self.fresh(), DataType::Int64, false)
                    .with_id(goose_ir::next_column_id());
                let cnt_agg = LogicalPlan::Aggregate {
                    input: Box::new(sub2.clone()),
                    group_exprs: vec![],
                    aggr_exprs: vec![count_star()],
                    grouping_sets: vec![],
                    default_groups: vec![],
                    schema: Schema::new(vec![cnt_field.clone()]),
                };
                let ok_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let sub_ok = LogicalPlan::Project {
                    input: Box::new(wrap_filter(
                        cnt_agg.clone(),
                        vec![goose_ir::binary(
                            col_ref(&cnt_field),
                            BinaryOp::LtEq,
                            lit(1_i64),
                        )],
                    )),
                    exprs: vec![lit(true)],
                    schema: Schema::new(vec![ok_field]),
                };
                let multi_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let sub_multi = LogicalPlan::Project {
                    input: Box::new(wrap_filter(
                        cnt_agg,
                        vec![goose_ir::binary(
                            col_ref(&cnt_field),
                            BinaryOp::Gt,
                            lit(1_i64),
                        )],
                    )),
                    exprs: vec![lit(true)],
                    schema: Schema::new(vec![multi_field]),
                };
                let out_orig = sub2.schema().field(0).clone();
                let (sub2_proj, mut sub2_fields) =
                    self.project_fresh_cols(sub2, std::slice::from_ref(&out_orig));
                let out_field = sub2_fields.remove(0).with_nullable(true);
                prepared.push((sub2_proj, sub_ok, sub_multi));
                placeholders.push(out_field.clone());
                Ok(Transformed::yes(col_ref(&out_field)))
            })?
            .data;

            // If multiple infallible scalar subqueries appear in one conjunct, evaluate
            // `permission` at most once (gated by whether ANY subquery returned >1 row) so
            // `permission`'s local `WithCtes` is never duplicated.
            let (shared_perm, mut single_perm) = if prepared.len() > 1 {
                let any_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let any_multi = LogicalPlan::Limit {
                    input: Box::new(LogicalPlan::Union {
                        inputs: prepared.iter().map(|(_, _, m)| m.clone()).collect(),
                        schema: Schema::new(vec![any_field]),
                    }),
                    skip: 0,
                    fetch: Some(1),
                };
                let mut gated = left_semi(permission, any_multi, Vec::new());
                self.share_outer(&mut gated);
                (Some(gated), None)
            } else {
                (None, Some(permission))
            };

            let mut base = wrap_filter(input.take(), leading_plain.to_vec());
            for ((sub2_proj, sub_ok, sub_multi), out_field) in
                prepared.into_iter().zip(placeholders)
            {
                let perm_source = match &shared_perm {
                    Some(shared) => shared.clone(),
                    None => single_perm.take().expect("single permission consumed once"),
                };
                let perm_gated = left_semi(perm_source, sub_multi, Vec::new());
                let perm_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let effective_perm = LogicalPlan::Limit {
                    input: Box::new(LogicalPlan::Union {
                        inputs: vec![sub_ok, perm_gated],
                        schema: Schema::new(vec![perm_field.clone()]),
                    }),
                    skip: 0,
                    fetch: Some(1),
                };
                let single = LogicalPlan::Join {
                    left: Box::new(effective_perm),
                    right: Box::new(sub2_proj),
                    kind: goose_ir::JoinKind::Regular(JoinType::Single),
                    condition: None,
                    schema: Schema::new(vec![perm_field, out_field.clone()]),
                };
                let scalar_row = LogicalPlan::Project {
                    input: Box::new(single),
                    exprs: vec![col_ref(&out_field)],
                    schema: Schema::new(vec![out_field.clone()]),
                };
                let mut merged_fields = base.schema().fields.into_vec();
                merged_fields.push(out_field);
                base = LogicalPlan::Join {
                    left: Box::new(base.take()),
                    right: Box::new(scalar_row),
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                    condition: None,
                    schema: Schema::new(merged_fields),
                };
            }
            base = wrap_filter(base, vec![rewritten]);
            for expr in rest[1..].iter().cloned() {
                base = self.lift_filter_conjunct(base, expr)?;
            }
            self.changed = true;
            return Ok(Some(restore(base, original.clone())));
        }

        let Some(mut permission) =
            self.exists_not_false_join_tree(input, leading_plain, filter_safe_ctes)?
        else {
            return Ok(None);
        };
        self.share_outer(&mut permission);

        let mut base = wrap_filter(input.take(), leading_plain.to_vec());
        match kind {
            UncorrelatedConjunctKind::Scalar => {
                let rewritten = transform_expr_up(target.clone(), &mut |mut node| {
                    let Expr::ScalarSubquery(sub) = &mut node else {
                        return Ok(Transformed::no(node));
                    };
                    let (guarded_proj, rhs_field) = self.plan_permitted(sub.take(), &permission)?;
                    let out_field = rhs_field.with_nullable(true);
                    let perm_orig = permission.schema().field(0).clone();
                    let (perm_proj, perm_fields) = self
                        .project_fresh_cols(permission.clone(), std::slice::from_ref(&perm_orig));
                    let single = LogicalPlan::Join {
                        left: Box::new(perm_proj),
                        right: Box::new(guarded_proj),
                        kind: goose_ir::JoinKind::Regular(JoinType::Single),
                        condition: None,
                        schema: Schema::new(vec![perm_fields[0].clone(), out_field.clone()]),
                    };
                    let scalar_row = LogicalPlan::Project {
                        input: Box::new(single),
                        exprs: vec![col_ref(&out_field)],
                        schema: Schema::new(vec![out_field.clone()]),
                    };
                    let mut merged_fields = base.schema().fields.into_vec();
                    merged_fields.push(out_field.clone());
                    base = LogicalPlan::Join {
                        left: Box::new(base.take()),
                        right: Box::new(scalar_row),
                        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                        condition: None,
                        schema: Schema::new(merged_fields),
                    };
                    Ok(Transformed::yes(col_ref(&out_field)))
                })?
                .data;
                base = wrap_filter(base, vec![rewritten]);
            }
            UncorrelatedConjunctKind::In { probe, subquery } => {
                let (rhs, field) = self.plan_permitted(subquery.clone(), &permission)?;
                base = left_semi(base, rhs, vec![(probe.clone(), col_ref(&field))]);
            }
            UncorrelatedConjunctKind::Exists { subquery, negated } => {
                let planned = self.plan_unshared(subquery.clone())?;
                let guarded = self.guard_evaluation_with_permission(planned, permission.clone())?;
                let rhs = self.limit_one_true(guarded);
                let join_type = if negated {
                    JoinType::LeftAnti
                } else {
                    JoinType::LeftSemi
                };
                let base_schema = base.schema();
                base = LogicalPlan::Join {
                    left: Box::new(base),
                    right: Box::new(rhs),
                    kind: goose_ir::JoinKind::Regular(join_type),
                    condition: None,
                    schema: base_schema,
                };
            }
        }

        for expr in rest[1..].iter().cloned() {
            base = self.lift_filter_conjunct(base, expr)?;
        }
        self.changed = true;
        Ok(Some(restore(base, original.clone())))
    }
}
