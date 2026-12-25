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

//! Remove the multiplicity of an inequality self-join only in a duplicate-insensitive consumer.
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::CteDef;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::is_not_null;
use goose_ir::max;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::min;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::stats::CardinalityEstimate;
use goose_ir::stats::cardinality::estimate_cardinality_with_ctes;
use goose_ir::stats::cardinality::key_ndv_expr_with_ctes;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::SUBTREE_EXISTENTIAL_FALSE;
use crate::SUBTREE_EXISTENTIAL_TRUE;
use crate::support::bindings::ExprKey;
use crate::support::bindings::canonical;
use crate::support::bindings::is_duplicate_insensitive_join_right;
use crate::support::bindings::is_grouping_only_aggregate;
use crate::support::bindings::map_columns;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::slot;

pub struct ExistentialSelfJoin;
fn child_mode(p: &LogicalPlan, insensitive: bool, index: usize) -> bool {
    match p {
        LogicalPlan::Aggregate { group_exprs, .. }
            if is_grouping_only_aggregate(p)
                && group_exprs.iter().all(Expr::is_deterministic_scalar) =>
        {
            true
        }
        LogicalPlan::Project { exprs, .. } => {
            insensitive && exprs.iter().all(Expr::is_deterministic_scalar)
        }
        LogicalPlan::Filter { predicate, .. } => insensitive && predicate.is_deterministic_scalar(),
        LogicalPlan::WithCtes { .. } => insensitive,
        LogicalPlan::Join {
            kind, condition, ..
        } if is_duplicate_insensitive_join_right(kind, condition.as_ref()) => {
            index == 1 || insensitive
        }
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            ..
        } => insensitive,
        _ => false,
    }
}
/// Reduce a column to its expression on a canonical deterministic relation.
fn lineage(p: &LogicalPlan, e: &Expr) -> Option<(LogicalPlan, ExprKey)> {
    match p {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let translated = map_columns(e, |c| Some(exprs.get(slot(c, schema)?)?.clone()))?;
            lineage(input, &translated)
        }
        other => {
            let widened;
            let (plan, schema) = match other {
                LogicalPlan::TableScan(scan) => {
                    let mut scan = scan.clone();
                    scan.projection = None;
                    let schema = scan.projected_schema();
                    widened = LogicalPlan::TableScan(scan);
                    (&widened, schema)
                }
                plan => (plan, plan.schema()),
            };
            let expr = ExprKey::new(e, &schema)?;
            Some((canonical(plan)?, expr))
        }
    }
}

struct SelfJoin {
    keys: Vec<Expr>,
    output_keys: Vec<(usize, Expr)>,
    value: Expr,
    restrictions: Vec<Expr>,
}
fn analyze(join: &LogicalPlan) -> Option<SelfJoin> {
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition,
        ..
    } = join
    else {
        return None;
    };
    let (ls, rs) = (left.schema(), right.schema());
    let (on, Some(filter)) =
        crate::support::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs)
    else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    let joined = ls.merge(&rs);
    let mut keys = vec![];
    let mut output_keys = vec![];
    for (l, r) in &on {
        if lineage(left, l)? != lineage(right, r)? {
            return None;
        }
        let lpos = slot(l, &ls)?;
        let rpos = slot(r, &rs)? + ls.len();
        if !goose_ir::properties::is_substitutable_eq_type(&ls.fields[lpos].data_type) {
            return None;
        }
        let key = resolved_col_ref(&ls, lpos)?;
        if !output_keys.iter().any(|(pos, _)| *pos == lpos) {
            keys.push(key.clone());
        }
        output_keys.extend([(lpos, key.clone()), (rpos, key)]);
    }
    let mut value = None;
    let mut restrictions = vec![];
    for conjunct in split_conjunction(filter.clone()) {
        if let Some(e) = map_columns(&conjunct, |c| {
            let i = slot(c, &joined)?;
            output_keys
                .iter()
                .find(|(pos, _)| *pos == i)
                .map(|(_, e)| e.clone())
        }) {
            if !crate::support::bindings::total(&e, &ls) {
                return None;
            }
            restrictions.push(e);
            continue;
        }
        let Expr::BinaryExpr {
            left: a,
            op: BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::Gt,
            right: b,
            ..
        } = &conjunct
        else {
            return None;
        };
        let (a, b) = (slot(a, &joined)?, slot(b, &joined)?);
        let (l, r) = if a < ls.len() && b >= ls.len() {
            (a, b - ls.len())
        } else if b < ls.len() && a >= ls.len() {
            (b, a - ls.len())
        } else {
            return None;
        };
        let (lv, rv) = (resolved_col_ref(&ls, l)?, resolved_col_ref(&rs, r)?);
        if !goose_ir::properties::is_substitutable_eq_type(&ls.fields[l].data_type)
            || lineage(left, &lv)? != lineage(right, &rv)?
            || value.is_some()
        {
            return None;
        }
        value = Some(lv);
    }
    Some(SelfJoin {
        keys,
        output_keys,
        value: value?,
        restrictions,
    })
}
fn summary(join: &LogicalPlan, expressions: &[Expr], schema: &Schema) -> Option<LogicalPlan> {
    let SelfJoin {
        keys,
        output_keys,
        value,
        mut restrictions,
    } = analyze(join)?;
    let LogicalPlan::Join { left, right, .. } = join else {
        return None;
    };
    let input_schema = left.schema().merge(&right.schema());
    let exprs = expressions
        .iter()
        .map(|e| {
            map_columns(e, |c| {
                let i = slot(c, &input_schema)?;
                output_keys
                    .iter()
                    .find(|(pos, _)| i == *pos)
                    .map(|(_, v)| v.clone())
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let lo = min(value.clone());
    let hi = max(value);
    if keys
        .iter()
        .any(|k| k.output_name() == lo.output_name() || k.output_name() == hi.output_name())
    {
        return None;
    }
    restrictions.extend(keys.iter().cloned().map(is_not_null));
    let input = LogicalPlan::Filter {
        input: left.clone(),
        predicate: combine_conjunction(restrictions)?,
    };
    let aggs = vec![lo.clone(), hi.clone()];
    let lo_id = next_column_id();
    let hi_id = next_column_id();
    let mut fields = keys
        .iter()
        .map(|e| e.to_field(&input.schema()))
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    let lo_field = lo.to_field(&input.schema()).ok()?.with_id(lo_id);
    let hi_field = hi.to_field(&input.schema()).ok()?.with_id(hi_id);
    let lo_ref = col_ref(&lo_field);
    let hi_ref = col_ref(&hi_field);
    fields.push(lo_field);
    fields.push(hi_field);
    let agg = LogicalPlan::Aggregate {
        input: Box::new(input),
        group_exprs: keys,
        grouping_sets: vec![],
        aggr_exprs: aggs,
        default_groups: vec![],
        schema: Schema::new(fields),
    };
    Some(LogicalPlan::Project {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(agg),
            predicate: lo_ref.neq(hi_ref),
        }),
        exprs,
        schema: schema.clone(),
    })
}

fn simplify(p: &LogicalPlan) -> Option<LogicalPlan> {
    match p {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => summary(input, exprs, schema),
        LogicalPlan::Join { schema, .. } => summary(
            p,
            &schema.fields.iter().map(col_ref).collect::<Vec<_>>(),
            schema,
        ),
        _ => None,
    }
}

fn direct(p: &LogicalPlan) -> Option<LogicalPlan> {
    match p {
        LogicalPlan::Join {
            left,
            right,
            condition,
            schema,
            kind: goose_ir::JoinKind::Regular(ty @ (JoinType::LeftSemi | JoinType::LeftAnti)),
        } => {
            let (on, None) = crate::support::bindings::split_join_condition_infallible(
                condition.as_ref(),
                &left.schema_ref(),
                &right.schema_ref(),
            ) else {
                return None;
            };
            let keys = on.iter().map(|(_, e)| e.clone()).collect::<Vec<_>>();
            let fields = keys
                .iter()
                .map(|e| e.to_field(&right.schema()))
                .collect::<Result<Vec<_>, _>>()
                .ok()?;
            let out_schema = Schema::new(fields);
            let compressed = summary(right, &keys, &out_schema)?;
            let new_on = on
                .iter()
                .zip(&out_schema.fields)
                .map(|((l, _), f)| (l.clone(), col_ref(f)))
                .collect();
            Some(LogicalPlan::Join {
                left: left.clone(),
                right: Box::new(compressed),
                condition: goose_ir::join_condition(new_on, None),
                kind: goose_ir::JoinKind::Regular(*ty),
                schema: schema.clone(),
            })
        }
        plan if plan.is_distinct_aggregate() => {
            let input = plan.as_distinct_input().expect("distinct aggregate input");
            let LogicalPlan::Join {
                left,
                right,
                condition,
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                schema,
            } = input
            else {
                return None;
            };
            analyze(input)?;
            // DISTINCT exposes both payloads. Every distinct pair is required;
            // deduplicate each complete tuple before enumerating matching pairs.
            if schema.len() != left.schema().len() + right.schema().len() {
                return None;
            }
            Some(LogicalPlan::Join {
                left: Box::new(LogicalPlan::distinct((**left).clone())),
                right: Box::new(LogicalPlan::distinct((**right).clone())),
                condition: condition.clone(),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                schema: schema.clone(),
            })
        }
        _ => None,
    }
}
/// In a duplicate-insensitive consumer (`DISTINCT`, `INTERSECT`, `EXCEPT`, semi/anti right),
/// if an `InnerJoin(fact, dim)` projects columns exclusively from `dim` and `fact` is much
/// larger than `dim`, deduplicating `fact` on its equijoin keys before the join preserves set
/// semantics (`δ(L ⋈ R) == δ(δ(L) ⋈ R)`) while shrinking both the join probe and downstream
/// set operations by orders of magnitude.
struct DisjointInnerEquiJoin<'a> {
    left: &'a LogicalPlan,
    right: &'a LogicalPlan,
    ls: Schema,
    rs: Schema,
    left_keys: HashSet<ColumnId>,
    right_keys: HashSet<ColumnId>,
    on: Vec<(Expr, Expr)>,
    condition: &'a Option<Expr>,
    schema: &'a Schema,
}

fn match_disjoint_inner_equijoin(plan: &LogicalPlan) -> Option<DisjointInnerEquiJoin<'_>> {
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition,
        schema,
    } = plan
    else {
        return None;
    };
    let ls = left.schema();
    let rs = right.schema();
    let (on, None) =
        crate::support::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs)
    else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    let collect_keys = |s: &Schema| -> HashSet<ColumnId> {
        s.fields
            .iter()
            .map(goose_ir::Field::column_id)
            .filter(|id| id.is_bound())
            .collect()
    };
    let left_keys = collect_keys(&ls);
    let right_keys = collect_keys(&rs);
    if left_keys.len() != ls.len()
        || right_keys.len() != rs.len()
        || !left_keys.is_disjoint(&right_keys)
    {
        return None;
    }
    Some(DisjointInnerEquiJoin {
        left: left.as_ref(),
        right: right.as_ref(),
        ls,
        rs,
        left_keys,
        right_keys,
        on,
        condition,
        schema,
    })
}

impl DisjointInnerEquiJoin<'_> {
    /// Returns `Some(true)` if all referenced columns come exclusively from `right` (so `left` is
    /// unprojected `fact`), `Some(false)` if exclusively from `left`, or `None` if mixed/empty.
    fn unprojected_side_is_left(&self, refs: &HashSet<ColumnId>) -> Option<bool> {
        if refs.is_empty() {
            return None;
        }
        if refs.iter().all(|k| self.right_keys.contains(k)) {
            Some(true)
        } else if refs.iter().all(|k| self.left_keys.contains(k)) {
            Some(false)
        } else {
            None
        }
    }
}

struct ExistentialCtx<'a, 'm> {
    m: &'a HashMap<u64, bool>,
    stats: Option<&'a dyn StatisticsProvider>,
    memo: &'m mut PlanMemo,
    cards: HashMap<u64, CardinalityEstimate>,
    cte_order: Vec<(u64, &'a LogicalPlan, ScopeId)>,
    cte_defs: HashMap<u64, &'a LogicalPlan>,
}

impl<'a> ExistentialCtx<'a, '_> {
    fn ensure_cte_cards(&mut self) {
        if self.cards.len() < self.cte_defs.len() {
            // Estimate enclosing CTEs in lexical definition order so every earlier CTE
            // populates `memo.stats_cache` before any later CTE referencing it.
            for &(cid, def_plan, scope) in &self.cte_order {
                if let std::collections::hash_map::Entry::Vacant(e) = self.cards.entry(cid) {
                    let est = self
                        .memo
                        .row_estimate_with_ctes(def_plan, scope, self.stats, &self.cte_defs)
                        .cardinality();
                    e.insert(est);
                }
            }
        }
    }
}

fn dedup_unprojected_join_side<'a>(
    p: &LogicalPlan,
    ctx: &mut ExistentialCtx<'a, '_>,
) -> Option<LogicalPlan> {
    let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = p
    else {
        return None;
    };
    let eq = match_disjoint_inner_equijoin(input.as_ref())?;
    let mut refs = HashSet::new();
    for e in exprs {
        e.referenced_ids_in(eq.schema, &mut refs);
    }
    let fact_is_left = eq.unprojected_side_is_left(&refs)?;
    let (fact, dim, fact_schema) = if fact_is_left {
        (eq.left, eq.right, &eq.ls)
    } else {
        (eq.right, eq.left, &eq.rs)
    };
    if matches!(fact, LogicalPlan::Aggregate { .. }) {
        return None;
    }
    let mut key_fields = Vec::new();
    let mut seen = HashSet::new();
    for (l, r) in &eq.on {
        let fk = if fact_is_left { l } else { r };
        let Expr::Column { .. } = fk else {
            return None;
        };
        let slot = crate::support::bindings::slot(fk, fact_schema)?;
        let field = fact_schema.field(slot);
        if seen.insert(field.column_id()) {
            key_fields.push(field.clone());
        }
    }
    if key_fields.is_empty() {
        return None;
    }
    ctx.ensure_cte_cards();
    let cte_plan = |id| ctx.cte_defs.get(&id).copied();
    let fact_est = estimate_cardinality_with_ctes(fact, ctx.stats, &ctx.cards, cte_plan).est_rows;
    let dim_est = estimate_cardinality_with_ctes(dim, ctx.stats, &ctx.cards, cte_plan).est_rows;
    let key_width: f64 = key_fields
        .iter()
        .map(|f| f.data_type.nominal_byte_width() as f64)
        .sum::<f64>()
        .max(4.0);
    let out_width: f64 = schema
        .fields
        .iter()
        .map(|f| f.data_type.nominal_byte_width() as f64)
        .sum::<f64>()
        .max(4.0);
    let dedup_est = ctx
        .stats
        .and_then(|stats| {
            key_fields.iter().try_fold(1.0, |product, field| {
                let ndv = key_ndv_expr_with_ctes(fact, &col_ref(field), stats, &ctx.cte_defs)?;
                Some((product * ndv as f64).min(fact_est))
            })
        })
        .unwrap_or_else(|| dim_est.min(fact_est))
        .max(1.0);
    // Compare joining raw fact rows and deduplicating wide output against deduplicating narrow
    // join keys on the fact side first, requiring meaningful reduction above a small-table floor.
    let without_rewrite = fact_est * (16.0 + out_width);
    let with_rewrite = fact_est * key_width + dedup_est * (16.0 + out_width);
    if fact_est < 4_096.0 || fact_est <= dedup_est * 2.0 || with_rewrite >= without_rewrite * 0.75 {
        return None;
    }

    let proj_exprs = key_fields.iter().map(col_ref).collect();
    let proj_schema = Schema::new(key_fields);
    let dedup_fact = LogicalPlan::distinct(LogicalPlan::Project {
        input: Box::new(fact.clone()),
        exprs: proj_exprs,
        schema: proj_schema,
    });
    let (new_left, new_right) = if fact_is_left {
        (dedup_fact, dim.clone())
    } else {
        (dim.clone(), dedup_fact)
    };
    let new_join_schema = new_left.schema().merge(&new_right.schema());
    Some(LogicalPlan::Project {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(new_left),
            right: Box::new(new_right),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: eq.condition.clone(),
            schema: new_join_schema,
        }),
        exprs: exprs.clone(),
        schema: schema.clone(),
    })
}

/// In a duplicate-insensitive grouping (`GROUP BY ...` with no aggregate expressions),
/// an inner equijoin whose columns are referenced strictly from one side (`dim`) is
/// set-equivalent to `LeftSemi(dim, fact)`. Converting it to `LeftSemi` eliminates join
/// multiplicity fanout and lets the physical planner flip small `dim` onto the build side
/// as `RightSemi` (preserving runtime filter pushdown and enabling early probe termination).
fn semi_unprojected_join_side<'a>(
    p: &LogicalPlan,
    ctx: &mut ExistentialCtx<'a, '_>,
) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        default_groups,
        schema,
    } = p
    else {
        return None;
    };
    if group_exprs.is_empty()
        || !grouping_sets.is_empty()
        || !aggr_exprs.is_empty()
        || !default_groups.is_empty()
        || !group_exprs.iter().all(Expr::is_deterministic_scalar)
    {
        return None;
    }

    // Handle both `Aggregate -> Join(Inner)` and `Aggregate -> Project -> Join(Inner)`
    // (the latter appears right after `JoinReorder` before `FinalProjectionPruning`).
    let (project_opt, join_plan) = match input.as_ref() {
        LogicalPlan::Project {
            input: inner,
            exprs,
            schema: proj_schema,
        } => (Some((exprs, proj_schema)), inner.as_ref()),
        other => (None, other),
    };
    let eq = match_disjoint_inner_equijoin(join_plan)?;

    let mut refs = HashSet::new();
    let kept_project_slots = if let Some((proj_exprs, proj_schema)) = project_opt {
        let mut agg_refs = HashSet::new();
        for g in group_exprs {
            g.referenced_ids_in(proj_schema, &mut agg_refs);
        }
        if agg_refs.is_empty() {
            return None;
        }
        let mut kept = Vec::new();
        for (idx, field) in proj_schema.fields.iter().enumerate() {
            if agg_refs.contains(&field.column_id()) {
                if !proj_exprs[idx].is_deterministic_scalar() {
                    return None;
                }
                proj_exprs[idx].referenced_ids_in(eq.schema, &mut refs);
                kept.push(idx);
            } else if !matches!(&proj_exprs[idx], Expr::Column { .. }) {
                // Do not drop an unused projection expression that may fail at runtime.
                return None;
            }
        }
        Some(kept)
    } else {
        for g in group_exprs {
            g.referenced_ids_in(eq.schema, &mut refs);
        }
        None
    };
    let fact_is_left = eq.unprojected_side_is_left(&refs)?;
    let (dim, fact) = if fact_is_left {
        (eq.right, eq.left)
    } else {
        (eq.left, eq.right)
    };
    // Avoid pulling a small selective `fact` out of a multi-table join component before
    // `JoinReorder` can consider joining it early with `dim`.
    if matches!(dim, LogicalPlan::Join { .. }) {
        ctx.ensure_cte_cards();
        let cte_plan = |id| ctx.cte_defs.get(&id).copied();
        let fact_est =
            estimate_cardinality_with_ctes(fact, ctx.stats, &ctx.cards, cte_plan).est_rows;
        let dim_est = estimate_cardinality_with_ctes(dim, ctx.stats, &ctx.cards, cte_plan).est_rows;
        if fact_est < dim_est {
            return None;
        }
    }

    let (new_left, new_right, semi_on) = if fact_is_left {
        (
            eq.right.clone(),
            eq.left.clone(),
            eq.on.iter().map(|(l, r)| (r.clone(), l.clone())).collect(),
        )
    } else {
        (eq.left.clone(), eq.right.clone(), eq.on)
    };
    let dim_schema = new_left.schema();
    let semi_join = LogicalPlan::Join {
        left: Box::new(new_left),
        right: Box::new(new_right),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        condition: goose_ir::join_condition(semi_on, None),
        schema: dim_schema,
    };
    let agg_input =
        if let (Some((proj_exprs, proj_schema)), Some(kept)) = (project_opt, kept_project_slots) {
            LogicalPlan::Project {
                input: Box::new(semi_join),
                exprs: kept.iter().map(|&i| proj_exprs[i].clone()).collect(),
                schema: Schema::new(kept.iter().map(|&i| proj_schema.field(i).clone()).collect()),
            }
        } else {
            semi_join
        };
    Some(LogicalPlan::Aggregate {
        input: Box::new(agg_input),
        group_exprs: group_exprs.clone(),
        grouping_sets: vec![],
        aggr_exprs: aggr_exprs.clone(),
        default_groups: default_groups.clone(),
        schema: schema.clone(),
    })
}

impl OptimizerRule for ExistentialSelfJoin {
    fn name(&self) -> &'static str {
        "ExistentialSelfJoin"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::ExistentialSelfJoin)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        stats: Option<&dyn StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        fn collect(p: &LogicalPlan, mode: bool, m: &mut HashMap<u64, bool>) {
            match p {
                LogicalPlan::CteRef { id, .. } => {
                    *m.entry(*id).or_insert(true) &= mode;
                }
                LogicalPlan::WithCtes { ctes, body } => {
                    collect(body, mode, m);
                    for cte in ctes.iter().rev() {
                        let cte_mode = m.get(&cte.id).copied().unwrap_or(false);
                        collect(&cte.plan, cte_mode, m);
                    }
                }
                _ => {
                    let mut i = 0usize;
                    let Ok(()) = p.try_for_each_child(|c| {
                        collect(c, child_mode(p, mode, i), m);
                        i += 1;
                        Ok::<_, std::convert::Infallible>(())
                    });
                }
            }
        }
        #[stacksafe::stacksafe]
        fn walk<'a>(
            ctx: &mut ExistentialCtx<'a, '_>,
            p: &'a LogicalPlan,
            orig_id: PlanId,
            scope: ScopeId,
            mode: bool,
        ) -> Result<Option<LogicalPlan>, goose_ir::IrError> {
            let features = ctx.memo.features_of(orig_id);
            if !features
                .intersects(PlanFeatures::HAS_JOIN.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
            {
                return Ok(None);
            }
            let tag = if mode {
                SUBTREE_EXISTENTIAL_TRUE
            } else {
                SUBTREE_EXISTENTIAL_FALSE
            };
            if ctx.memo.is_stats_subtree_fixed(orig_id, scope, tag) {
                ctx.memo.record_subtree_skip();
                return Ok(None);
            }
            if let Some(q) = direct(p) {
                return Ok(Some(q));
            }
            if matches!(p, LogicalPlan::Aggregate { .. })
                && let Some(q) = semi_unprojected_join_side(p, ctx)
            {
                return Ok(Some(q));
            }
            if mode {
                if let Some(q) = simplify(p) {
                    return Ok(Some(q));
                }
                if matches!(p, LogicalPlan::Project { .. })
                    && let Some(q) = dedup_unprojected_join_side(p, ctx)
                {
                    return Ok(Some(q));
                }
            }
            if let LogicalPlan::WithCtes { ctes, body } = p {
                let orig_children: Vec<PlanId> = ctx.memo.child_ids_of(orig_id).to_vec();
                let saved_cards = ctx.cards.clone();
                let saved_order = ctx.cte_order.clone();
                let saved_defs = ctx.cte_defs.clone();
                let mut changed = false;
                let mut new_cte_plans: Vec<Option<LogicalPlan>> = Vec::with_capacity(ctes.len());
                let mut cur_scope = scope;
                let result = (|| -> Result<Option<LogicalPlan>, goose_ir::IrError> {
                    for (idx, cte) in ctes.iter().enumerate() {
                        let cte_mode = ctx.m.get(&cte.id).copied().unwrap_or(false);
                        let def_scope = ctx.memo.mask_scope(cur_scope, cte.id);
                        let def_id = orig_children[idx];
                        let next_opt = walk(ctx, &cte.plan, def_id, def_scope, cte_mode)?;
                        let final_def_id = if let Some(ref next) = next_opt {
                            changed = true;
                            let nid = ctx.memo.intern(next);
                            // Ensure earlier CTEs are in `memo.stats_cache` in lexical order before
                            // estimating `next`.
                            ctx.ensure_cte_cards();
                            let est = ctx
                                .memo
                                .row_estimate_with_ctes(next, def_scope, ctx.stats, &ctx.cte_defs)
                                .cardinality();
                            ctx.cards.insert(cte.id, est);
                            nid
                        } else {
                            ctx.cards.remove(&cte.id);
                            def_id
                        };
                        ctx.cte_order.retain(|&(id, _, _)| id != cte.id);
                        ctx.cte_order.push((cte.id, &cte.plan, def_scope));
                        ctx.cte_defs.insert(cte.id, &cte.plan);
                        cur_scope =
                            ctx.memo
                                .extend_scope(cur_scope, cte.id, final_def_id, def_scope);
                        new_cte_plans.push(next_opt);
                    }
                    let body_id = orig_children[ctes.len()];
                    let next_body = walk(ctx, body, body_id, cur_scope, mode)?;
                    changed |= next_body.is_some();
                    if !changed {
                        ctx.memo.mark_stats_subtree_fixed(orig_id, scope, tag);
                        return Ok(None);
                    }
                    let new_ctes = ctes
                        .iter()
                        .zip(new_cte_plans)
                        .map(|(cte, next)| CteDef {
                            materialized: cte.materialized,
                            id: cte.id,
                            plan: next.unwrap_or_else(|| cte.plan.clone()),
                        })
                        .collect();
                    Ok(Some(LogicalPlan::WithCtes {
                        ctes: new_ctes,
                        body: Box::new(next_body.unwrap_or_else(|| (**body).clone())),
                    }))
                })();
                ctx.cards = saved_cards;
                ctx.cte_order = saved_order;
                ctx.cte_defs = saved_defs;
                return result;
            }
            let mut child_buf = [orig_id; 2];
            let mut child_vec: Vec<PlanId> = Vec::new();
            let orig_slice = ctx.memo.child_ids_of(orig_id);
            let num_children = orig_slice.len();
            if num_children <= 2 {
                child_buf[..num_children].copy_from_slice(orig_slice);
            } else {
                child_vec.extend_from_slice(orig_slice);
            }
            let orig_ids: &[PlanId] = if num_children <= 2 {
                &child_buf[..num_children]
            } else {
                &child_vec
            };
            let mut repl_buf: [Option<LogicalPlan>; 2] = [None, None];
            let mut repl_vec: Vec<Option<LogicalPlan>> = Vec::new();
            let mut changed = false;
            let mut idx = 0usize;
            p.try_for_each_child(|c| {
                let next = walk(ctx, c, orig_ids[idx], scope, child_mode(p, mode, idx))?;
                changed |= next.is_some();
                if num_children <= 2 {
                    repl_buf[idx] = next;
                } else {
                    repl_vec.push(next);
                }
                idx += 1;
                Ok::<_, goose_ir::IrError>(())
            })?;
            if changed {
                let mut built = Vec::with_capacity(num_children);
                let mut i = 0usize;
                let Ok(()) = p.try_for_each_child(|c| {
                    let r = if num_children <= 2 {
                        repl_buf[i].take()
                    } else {
                        repl_vec[i].take()
                    };
                    built.push(r.unwrap_or_else(|| c.clone()));
                    i += 1;
                    Ok::<_, std::convert::Infallible>(())
                });
                Ok(Some(p.with_new_children(built)?))
            } else {
                ctx.memo.mark_stats_subtree_fixed(orig_id, scope, tag);
                Ok(None)
            }
        }
        let mut m = HashMap::new();
        if memo
            .features_of(root_id)
            .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
        {
            collect(&plan, false, &mut m);
        }
        let mut ctx = ExistentialCtx {
            m: &m,
            stats,
            memo,
            cards: HashMap::new(),
            cte_order: Vec::new(),
            cte_defs: HashMap::new(),
        };
        Ok(
            match walk(&mut ctx, &plan, root_id, ScopeId::EMPTY, false)? {
                Some(next) => (next, true, None),
                None => (plan, false, Some(root_id)),
            },
        )
    }
}
