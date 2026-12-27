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
use std::collections::HashSet;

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

fn not_false_expr(expr: Expr, schema: &Schema) -> Expr {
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

/// Checks whether `expr` contains at least one uncorrelated `ScalarSubquery`,
/// has no short-circuiting logical/`CASE` or `EXISTS`/`IN` nodes around them,
/// and is otherwise infallible once each scalar subquery is replaced by a typed column.
fn is_uncorrelated_scalar_conjunct(expr: &Expr, schema: &Schema) -> bool {
    let mut saw_scalar = false;
    let mut blocked = false;
    expr.any_expr(&mut |node| {
        match node {
            Expr::ScalarSubquery(sub) => {
                if has_parent_reference(sub) {
                    blocked = true;
                    return true;
                }
                saw_scalar = true;
            }
            Expr::Exists { .. }
            | Expr::InSubquery { .. }
            | Expr::Case { .. }
            | Expr::OuterColumn { .. } => {
                blocked = true;
                return true;
            }
            Expr::BinaryExpr { op, .. } if op.is_logical() => {
                blocked = true;
                return true;
            }
            _ => {}
        }
        false
    });
    if !saw_scalar || blocked {
        return false;
    }
    let mut dummy_fields = schema.fields.clone();
    let Ok(replaced) = transform_expr_up(expr.clone(), &mut |node| match &node {
        Expr::ScalarSubquery(sub) => {
            let sub_schema = sub.schema();
            let Some(f0) = sub_schema.fields.first() else {
                return Err(IrError::invalid_sql(
                    "Subquery requires exactly one output column",
                ));
            };
            let field = Field::new("__scalar_probe", f0.data_type.clone(), true)
                .with_id(goose_ir::next_column_id());
            dummy_fields.push(field.clone());
            Ok(Transformed::yes(col_ref(&field)))
        }
        _ => Ok(Transformed::no(node)),
    }) else {
        return false;
    };
    let dummy_schema = Schema::new(dummy_fields.into_vec());
    expr_is_infallible_folded(&replaced.data, &dummy_schema, true)
}

fn is_uncorrelated_in_conjunct(expr: &Expr, schema: &Schema) -> bool {
    matches!(
        expr,
        Expr::InSubquery {
            comparison: BinaryOp::Eq,
            expr: probe,
            subquery,
            negated: false,
        } if !probe.any_expr(&mut is_subquery)
            && expr_is_infallible_folded(probe, schema, true)
            && !has_parent_reference(subquery)
    )
}

fn is_uncorrelated_exists_conjunct(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Exists { subquery, .. } if !has_parent_reference(subquery)
    )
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
                    let u = col_to_leaf[id_l];
                    let v = col_to_leaf[id_r];
                    if u == v {
                        return Ok(None);
                    }
                    let entry = if u < v {
                        edge_map.entry((u, v)).or_default()
                    } else {
                        edge_map.entry((v, u)).or_default()
                    };
                    let pair = if u < v {
                        (*id_l, *id_r)
                    } else {
                        (*id_r, *id_l)
                    };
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

        // Build adjacency list and verify the join graph is acyclic (a forest).
        // When `edge_map` is empty (e.g. `leading_plain` is empty or only constrains single
        // leaves), every leaf is its own isolated component reduced to `LIMIT 1`.
        let n = leaves.len();
        let mut adj: JoinAdj = vec![Vec::new(); n];
        for ((u, v), pairs) in edge_map {
            let rev: Vec<(ColumnId, ColumnId)> = pairs.iter().map(|&(a, b)| (b, a)).collect();
            adj[u].push((v, pairs));
            adj[v].push((u, rev));
        }
        let mut visited = vec![false; n];
        let mut roots = Vec::new();
        let mut children: JoinAdj = vec![Vec::new(); n];
        for start in 0..n {
            if visited[start] {
                continue;
            }
            roots.push(start);
            let mut stack = vec![(start, usize::MAX)];
            visited[start] = true;
            while let Some((u, parent)) = stack.pop() {
                for (v, pairs) in &adj[u] {
                    if *v == parent {
                        continue;
                    }
                    if visited[*v] {
                        // Cycle detected — fail closed to existing guarded_expr.
                        return Ok(None);
                    }
                    visited[*v] = true;
                    children[u].push((*v, pairs.clone()));
                    stack.push((*v, u));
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
            let filtered = if leaf_preds[i].is_empty() {
                leaf
            } else {
                let preds = leaf_preds[i]
                    .iter()
                    .cloned()
                    .map(|p| not_false_expr(p, &leaf_schema))
                    .collect();
                wrap_filter(leaf, preds)
            };
            if needed_cols[i].is_empty() {
                leaf_plans.push(Some(self.limit_one_true(filtered)));
            } else {
                let mut exprs = Vec::with_capacity(needed_cols[i].len());
                let mut fields = Vec::with_capacity(needed_cols[i].len());
                for &cid in &needed_cols[i] {
                    let orig = &col_to_field[&cid];
                    let fresh = Field::new(self.fresh(), orig.data_type.clone(), orig.nullable)
                        .with_id(goose_ir::next_column_id());
                    exprs.push(col_ref(orig));
                    fields.push(fresh.clone());
                    fresh_col_map.insert(cid, fresh);
                }
                leaf_plans.push(Some(LogicalPlan::Project {
                    input: Box::new(filtered),
                    exprs,
                    schema: Schema::new(fields),
                }));
            }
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

        let mut iter = comp_guards.into_iter();
        let mut combined = iter.next().expect("leaves >= 2");
        for other in iter {
            combined = left_semi(combined, other, Vec::new());
        }
        Ok(Some(combined))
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
            let u_orig = u_plan.schema();
            match pairs.as_slice() {
                [(u_cid, c_cid)] => {
                    let u_f = &fresh_col_map[u_cid];
                    let c_f = &fresh_col_map[c_cid];
                    if !u_f.nullable && !c_f.nullable {
                        let (rhs, rhs_fields) =
                            self.project_fresh_cols(child_plan, std::slice::from_ref(c_f));
                        u_plan =
                            left_semi(u_plan, rhs, vec![(col_ref(u_f), col_ref(&rhs_fields[0]))]);
                        continue;
                    }
                    self.share_outer(&mut child_plan);
                    let (rhs_eq, rhs_eq_fields) =
                        self.project_fresh_cols(child_plan.clone(), std::slice::from_ref(c_f));
                    let (plan_after_eq, m_eq) = self.attach_left_mark(
                        u_plan,
                        rhs_eq,
                        vec![(col_ref(u_f), col_ref(&rhs_eq_fields[0]))],
                    );
                    let mut survive = m_eq;
                    if u_f.nullable {
                        survive = is_null(col_ref(u_f)).or(survive);
                    }
                    let plan_after_null = if c_f.nullable {
                        let null_rows =
                            wrap_filter(child_plan.clone(), vec![is_null(col_ref(c_f))]);
                        let null_exists = self.limit_one_true(null_rows);
                        let (p, m_null) =
                            self.attach_left_mark(plan_after_eq, null_exists, Vec::new());
                        survive = m_null.or(survive);
                        p
                    } else {
                        plan_after_eq
                    };
                    let filtered = restore(wrap_filter(plan_after_null, vec![survive]), u_orig);
                    let non_empty = self.limit_one_true(child_plan);
                    u_plan = left_semi(filtered, non_empty, Vec::new());
                }
                [(u1_cid, c1_cid), (u2_cid, c2_cid)] => {
                    let u1 = &fresh_col_map[u1_cid];
                    let u2 = &fresh_col_map[u2_cid];
                    let c1 = &fresh_col_map[c1_cid];
                    let c2 = &fresh_col_map[c2_cid];
                    if !u1.nullable && !u2.nullable && !c1.nullable && !c2.nullable {
                        let (rhs, rhs_fields) =
                            self.project_fresh_cols(child_plan, &[c1.clone(), c2.clone()]);
                        u_plan = left_semi(
                            u_plan,
                            rhs,
                            vec![
                                (col_ref(u1), col_ref(&rhs_fields[0])),
                                (col_ref(u2), col_ref(&rhs_fields[1])),
                            ],
                        );
                        continue;
                    }
                    self.share_outer(&mut child_plan);

                    let (rhs_both, f_both) =
                        self.project_fresh_cols(child_plan.clone(), &[c1.clone(), c2.clone()]);
                    let (p, m_both) = self.attach_left_mark(
                        u_plan,
                        rhs_both,
                        vec![
                            (col_ref(u1), col_ref(&f_both[0])),
                            (col_ref(u2), col_ref(&f_both[1])),
                        ],
                    );
                    let (rhs_k1_c2n, f_k1_c2n) = self.project_fresh_cols(
                        wrap_filter(child_plan.clone(), vec![is_null(col_ref(c2))]),
                        std::slice::from_ref(c1),
                    );
                    let (p, m_k1_c2n) = self.attach_left_mark(
                        p,
                        rhs_k1_c2n,
                        vec![(col_ref(u1), col_ref(&f_k1_c2n[0]))],
                    );
                    let (rhs_k2_c1n, f_k2_c1n) = self.project_fresh_cols(
                        wrap_filter(child_plan.clone(), vec![is_null(col_ref(c1))]),
                        std::slice::from_ref(c2),
                    );
                    let (p, m_k2_c1n) = self.attach_left_mark(
                        p,
                        rhs_k2_c1n,
                        vec![(col_ref(u2), col_ref(&f_k2_c1n[0]))],
                    );
                    let (rhs_k1_any, f_k1_any) =
                        self.project_fresh_cols(child_plan.clone(), std::slice::from_ref(c1));
                    let (p, m_k1_any) = self.attach_left_mark(
                        p,
                        rhs_k1_any,
                        vec![(col_ref(u1), col_ref(&f_k1_any[0]))],
                    );
                    let (rhs_k2_any, f_k2_any) =
                        self.project_fresh_cols(child_plan.clone(), std::slice::from_ref(c2));
                    let (p, m_k2_any) = self.attach_left_mark(
                        p,
                        rhs_k2_any,
                        vec![(col_ref(u2), col_ref(&f_k2_any[0]))],
                    );
                    let both_null = self.limit_one_true(wrap_filter(
                        child_plan.clone(),
                        vec![is_null(col_ref(c1)), is_null(col_ref(c2))],
                    ));
                    let (p, m_nn) = self.attach_left_mark(p, both_null, Vec::new());
                    let c1_null = self.limit_one_true(wrap_filter(
                        child_plan.clone(),
                        vec![is_null(col_ref(c1))],
                    ));
                    let (p, m_c1n) = self.attach_left_mark(p, c1_null, Vec::new());
                    let c2_null = self.limit_one_true(wrap_filter(
                        child_plan.clone(),
                        vec![is_null(col_ref(c2))],
                    ));
                    let (p, m_c2n) = self.attach_left_mark(p, c2_null, Vec::new());

                    let survive = m_nn
                        .or(is_null(col_ref(u1)).and(is_null(col_ref(u2))))
                        .or(is_null(col_ref(u1)).and(m_c2n.or(m_k2_any)))
                        .or(is_null(col_ref(u2)).and(m_c1n.or(m_k1_any)))
                        .or(m_k1_c2n)
                        .or(m_k2_c1n)
                        .or(m_both);
                    let filtered = restore(wrap_filter(p, vec![survive]), u_orig);
                    let non_empty = self.limit_one_true(child_plan);
                    u_plan = left_semi(filtered, non_empty, Vec::new());
                }
                _ => unreachable!("edge_map caps key pairs at 2"),
            }
        }
        u_plan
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
        let plain_len = conjuncts
            .iter()
            .take_while(|e| !e.any_expr(&mut is_subquery))
            .count();
        if plain_len >= conjuncts.len() {
            return Ok(None);
        }
        let leading_plain = &conjuncts[..plain_len];
        let rest = &conjuncts[plain_len..];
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
        let scalar_mode = is_uncorrelated_scalar_conjunct(target, original);
        let in_mode = !scalar_mode && is_uncorrelated_in_conjunct(target, original);
        let exists_mode = !scalar_mode && !in_mode && is_uncorrelated_exists_conjunct(target);
        if !scalar_mode && !in_mode && !exists_mode {
            return Ok(None);
        }

        let Some(mut permission) =
            self.exists_not_false_join_tree(input, leading_plain, filter_safe_ctes)?
        else {
            return Ok(None);
        };
        self.share_outer(&mut permission);

        let mut base = if leading_plain.is_empty() {
            input.take()
        } else {
            wrap_filter(input.take(), leading_plain.to_vec())
        };
        if scalar_mode {
            let rewritten = transform_expr_up(target.clone(), &mut |mut node| {
                let Expr::ScalarSubquery(sub) = &mut node else {
                    return Ok(Transformed::no(node));
                };
                let sub_schema = sub.schema();
                if sub_schema.len() != 1 {
                    return Err(IrError::invalid_sql(
                        "Subquery requires exactly one output column",
                    ));
                }
                let planned = self
                    .with_shared_scalar_agg_sources(HashSet::new(), |this| this.plan(sub.take()))?;
                let guarded = self.guard_evaluation_with_permission(planned, permission.clone())?;
                let guarded = left_semi(guarded, permission.clone(), Vec::new());
                let rhs_orig = guarded.schema().field(0).clone();
                let (guarded_proj, rhs_fields) =
                    self.project_fresh_cols(guarded, std::slice::from_ref(&rhs_orig));
                let out_field = rhs_fields[0].clone().with_nullable(true);
                let perm_orig = permission.schema().field(0).clone();
                let (perm_proj, perm_fields) =
                    self.project_fresh_cols(permission.clone(), std::slice::from_ref(&perm_orig));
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
        } else if in_mode {
            let mut target_owned = target.clone();
            let Expr::InSubquery {
                expr: probe,
                subquery,
                ..
            } = &mut target_owned
            else {
                unreachable!("checked in_mode above");
            };
            if subquery.schema().len() != 1 {
                return Err(IrError::invalid_sql(
                    "Subquery requires exactly one output column",
                ));
            }
            let planned = self.with_shared_scalar_agg_sources(HashSet::new(), |this| {
                this.plan(subquery.take())
            })?;
            let guarded = self.guard_evaluation_with_permission(planned, permission.clone())?;
            let guarded = left_semi(guarded, permission.clone(), Vec::new());
            let rhs_orig = guarded.schema().field(0).clone();
            let (guarded_proj, rhs_fields) =
                self.project_fresh_cols(guarded, std::slice::from_ref(&rhs_orig));
            base = left_semi(
                base,
                guarded_proj,
                vec![(probe.take(), col_ref(&rhs_fields[0]))],
            );
        } else {
            let mut target_owned = target.clone();
            let Expr::Exists { subquery, negated } = &mut target_owned else {
                unreachable!("checked exists_mode above");
            };
            let planned = self.with_shared_scalar_agg_sources(HashSet::new(), |this| {
                this.plan(subquery.take())
            })?;
            let guarded = self.guard_evaluation_with_permission(planned, permission.clone())?;
            let limited = LogicalPlan::Limit {
                input: Box::new(guarded),
                skip: 0,
                fetch: Some(1),
            };
            let rhs_field = Field::new(self.fresh(), DataType::Boolean, false)
                .with_id(goose_ir::next_column_id());
            let rhs = LogicalPlan::Project {
                input: Box::new(limited),
                exprs: vec![lit(true)],
                schema: Schema::new(vec![rhs_field]),
            };
            let join_type = if *negated {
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

        for expr in rest[1..].iter().cloned() {
            base = self.lift_filter_conjunct(base, expr)?;
        }
        self.changed = true;
        Ok(Some(restore(base, original.clone())))
    }
}
