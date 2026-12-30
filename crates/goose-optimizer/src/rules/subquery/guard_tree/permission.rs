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

//! Linear-time `NOT FALSE` semi/mark permission join-forest construction over cross-product leaves.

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
use goose_ir::col_ref;
use goose_ir::is_null;
use goose_ir::lit;

use crate::algebra::Scope;
use crate::algebra::plan_is_infallible_subquery_mut;
use crate::rules::inline_cte::wrap_or_merge_ctes;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::conditional;
use crate::rules::subquery::restore;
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

pub(crate) fn flatten_cross_leaves(plan: &LogicalPlan, leaves: &mut Vec<LogicalPlan>) {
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

pub(crate) fn referenced_leaves(
    expr: &Expr,
    col_to_leaf: &HashMap<ColumnId, usize>,
) -> Option<Vec<usize>> {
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

pub(crate) fn not_false_expr(expr: Expr, schema: &Schema) -> Expr {
    if !expr.nullable(schema) {
        expr
    } else {
        conditional(expr.eq(lit(false)), lit(false), lit(true))
    }
}

pub(crate) fn left_semi(
    left: LogicalPlan,
    right: LogicalPlan,
    keys: Vec<(Expr, Expr)>,
) -> LogicalPlan {
    let schema = left.schema();
    LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        condition: goose_ir::join_condition(keys, None),
        schema,
    }
}

pub(crate) fn left_anti(
    left: LogicalPlan,
    right: LogicalPlan,
    keys: Vec<(Expr, Expr)>,
) -> LogicalPlan {
    let schema = left.schema();
    LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
        condition: goose_ir::join_condition(keys, None),
        schema,
    }
}

/// Validates that `leading_plain` over `leaves` forms an acyclic forest of 1- or 2-key
/// equi-joins with unique bound `ColumnId`s.
pub(crate) fn join_forest_is_acyclic(
    leaves: &[LogicalPlan],
    leading_plain: &[Expr],
    col_to_leaf: &HashMap<ColumnId, usize>,
) -> bool {
    let mut edge_map: BTreeMap<(usize, usize), Vec<(ColumnId, ColumnId)>> = BTreeMap::new();
    for pred in leading_plain {
        let Some(touched) = referenced_leaves(pred, col_to_leaf) else {
            return false;
        };
        match touched.as_slice() {
            [] | [_] => {}
            [_, _] => {
                let Expr::BinaryExpr {
                    left,
                    op: BinaryOp::Eq,
                    right,
                    ..
                } = pred
                else {
                    return false;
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
                    return false;
                };
                if dt_l != dt_r {
                    return false;
                }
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
                    return false;
                }
            }
            _ => return false,
        }
    }
    let n = leaves.len();
    let mut adj: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (u, v) in edge_map.keys().copied() {
        adj[u].push(v);
        adj[v].push(u);
    }
    let mut seen = vec![false; n];
    for start in 0..n {
        if seen[start] {
            continue;
        }
        let mut stack = vec![(start, usize::MAX)];
        seen[start] = true;
        while let Some((u, parent)) = stack.pop() {
            for &v in &adj[u] {
                if v == parent {
                    continue;
                }
                if seen[v] {
                    return false;
                }
                seen[v] = true;
                stack.push((v, u));
            }
        }
    }
    true
}

pub(crate) fn one_column_error() -> IrError {
    IrError::invalid_sql("Subquery requires exactly one output column")
}

impl Rewrite {
    pub(crate) fn limit_one_true(&mut self, plan: LogicalPlan) -> LogicalPlan {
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

    pub(crate) fn project_fresh_cols(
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
    /// that is non-empty iff there exists a tuple in the cross product of `leaves`
    /// where all `leading_plain` predicates evaluate to `NOT FALSE` (`TRUE` or `UNKNOWN`),
    /// using only linear-time semi/mark equi-joins (zero `Cross` joins).
    ///
    /// Returns `Ok(None)` if `leaves` / `leading_plain` is not an acyclic forest of
    /// 1- or 2-key equi-joins over `>= 2` leaves.
    pub(crate) fn exists_not_false_join_tree_from_leaves(
        &mut self,
        leaves: &[LogicalPlan],
        leading_plain: &[Expr],
        safe_ctes: &mut Scope,
        verify_infallible: bool,
    ) -> Result<Option<LogicalPlan>, IrError> {
        self.build_not_false_join_forest(leaves, leading_plain, safe_ctes, verify_infallible, None)
    }

    /// Reduces `leaves[target_leaf]` (preserving its full original schema and `ColumnId`s) to the
    /// exact subset of rows participating in at least one `NOT FALSE` tuple across `leaves` under
    /// `leading_plain`, using only linear-time semi/mark equi-joins (zero `Cross` joins).
    pub(crate) fn reduce_not_false_for_target_leaf(
        &mut self,
        target_leaf: usize,
        leaves: &[LogicalPlan],
        leading_plain: &[Expr],
        safe_ctes: &mut Scope,
        verify_infallible: bool,
    ) -> Result<Option<LogicalPlan>, IrError> {
        self.build_not_false_join_forest(
            leaves,
            leading_plain,
            safe_ctes,
            verify_infallible,
            Some(target_leaf),
        )
    }

    fn build_not_false_join_forest(
        &mut self,
        leaves: &[LogicalPlan],
        leading_plain: &[Expr],
        safe_ctes: &mut Scope,
        verify_infallible: bool,
        target_leaf: Option<usize>,
    ) -> Result<Option<LogicalPlan>, IrError> {
        if leaves.len() < 2 || target_leaf.is_some_and(|u| u >= leaves.len()) {
            return Ok(None);
        }
        if verify_infallible {
            for leaf in leaves {
                if !plan_is_infallible_subquery_mut(leaf, safe_ctes) {
                    return Ok(None);
                }
            }
        }
        let target_orig_schema = target_leaf.map(|u| leaves[u].schema());
        let leaves = leaves.to_vec();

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
        // and root each component at its largest estimated leaf (or `target_leaf` when reducing a
        // specific leaf) so fact tables stay on the `LIMIT 1` probe spine rather than being
        // materialized into right-side mark CTEs.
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
            let root = match target_leaf.filter(|t| component.contains(t)) {
                Some(t) => t,
                None => component
                    .iter()
                    .copied()
                    .max_by(|&a, &b| leaf_est[a].total_cmp(&leaf_est[b]).then_with(|| b.cmp(&a)))
                    .expect("non-empty connected component"),
            };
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
            if Some(i) == target_leaf {
                for &cid in &needed_cols[i] {
                    fresh_col_map.insert(cid, col_to_field[&cid].clone());
                }
                leaf_plans.push(Some(filtered));
            } else {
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
        }

        if let Some(target) = target_leaf {
            let mut target_plan = None;
            let mut other_guards = Vec::with_capacity(roots.len().saturating_sub(1));
            for root in roots {
                let reduced =
                    self.reduce_not_false_node(root, &children, &mut leaf_plans, &fresh_col_map);
                if root == target {
                    target_plan = Some(reduced);
                } else {
                    let guard = if needed_cols[root].is_empty() {
                        reduced
                    } else {
                        self.limit_one_true(reduced)
                    };
                    other_guards.push(guard);
                }
            }
            let mut out = target_plan.expect("target leaf visited as component root");
            for guard in other_guards {
                out = left_semi(out, guard, Vec::new());
            }
            return Ok(Some(restore(
                out,
                target_orig_schema.expect("target schema"),
            )));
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

    /// Refines `leaf` under exact 3VL `NOT FALSE` semantics for `probe IN (rhs_cte)`, preserving
    /// `leaf`'s original schema and `ColumnId`s with zero `Cross` joins:
    /// - empty `rhs_cte` -> `FALSE` for all rows (even when `probe IS NULL`),
    /// - non-empty `rhs_cte` -> keeps rows where `probe = rhs`, `probe IS NULL`, or `rhs` contains
    ///   at least one `NULL`.
    pub(crate) fn refine_guard_leaf_in(
        &mut self,
        leaf: LogicalPlan,
        rhs_cte: &LogicalPlan,
        rhs_field: &Field,
        probe: &Expr,
    ) -> Result<LogicalPlan, IrError> {
        let orig_schema = leaf.schema();
        let probe_nullable = probe.nullable(&orig_schema);
        let rhs_nullable = rhs_field.nullable;
        if !probe_nullable && !rhs_nullable {
            let (rhs_proj, mut fresh) =
                self.project_fresh_cols(rhs_cte.clone(), std::slice::from_ref(rhs_field));
            let r_field = fresh.remove(0);
            return Ok(left_semi(
                leaf,
                rhs_proj,
                vec![(probe.clone(), col_ref(&r_field))],
            ));
        }
        let probe_ty = probe.data_type(&orig_schema)?;
        let probe_field =
            Field::new(self.fresh(), probe_ty, probe_nullable).with_id(goose_ir::next_column_id());
        let mut ext_exprs: Vec<Expr> = orig_schema.fields.iter().map(col_ref).collect();
        ext_exprs.push(probe.clone());
        let mut ext_fields = orig_schema.fields.to_vec();
        ext_fields.push(probe_field.clone());
        let ext_leaf = LogicalPlan::Project {
            input: Box::new(leaf),
            exprs: ext_exprs,
            schema: Schema::new(ext_fields),
        };
        let (marked, survive) = self.mark_one_key(ext_leaf, rhs_cte, (&probe_field, rhs_field));
        let filtered = restore(wrap_filter(marked, vec![survive]), orig_schema);
        let non_empty = self.limit_one_true(rhs_cte.clone());
        Ok(left_semi(filtered, non_empty, Vec::new()))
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
    pub(crate) fn plan_permitted(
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

    pub(crate) fn build_scoped_permission_from_leaves(
        &mut self,
        leaves: &[LogicalPlan],
        leading_plain: &[Expr],
        filter_safe_ctes: &mut Scope,
        verify_infallible: bool,
    ) -> Result<Option<LogicalPlan>, IrError> {
        let saved_lifted = std::mem::take(&mut self.lifted_ctes);
        let perm_opt = self.exists_not_false_join_tree_from_leaves(
            leaves,
            leading_plain,
            filter_safe_ctes,
            verify_infallible,
        )?;
        let perm_ctes = std::mem::replace(&mut self.lifted_ctes, saved_lifted);
        Ok(perm_opt.map(|mut permission| {
            if !perm_ctes.is_empty() {
                permission = wrap_or_merge_ctes(permission, perm_ctes);
            }
            permission
        }))
    }
}
