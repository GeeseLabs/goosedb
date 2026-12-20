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

//! Scalar aggregate branches over the same scan each contribute exactly one row.
//! Share the scan while preserving the three-valued selection on each argument.
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up_opt;
use goose_ir::transform_plan_down_infallible;

use super::bindings::ExprKey;
use super::bindings::resolved_col_ref;
use super::bindings::same_in_schema;
use super::bindings::slot;
use crate::OptimizerRule;

pub struct MergeSameTableAggregates;
impl OptimizerRule for MergeSameTableAggregates {
    fn name(&self) -> &'static str {
        "MergeSameTableAggregates"
    }
    fn optimize(&self, p: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        let r = transform_plan_down_infallible(p, &mut |p| match fuse(&p) {
            Some(plan) => Transformed::yes(plan),
            None => Transformed::no(p),
        });
        Ok((r.data, r.transformed))
    }
    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        #[stacksafe::stacksafe]
        fn walk(
            plan: LogicalPlan,
            id: PlanId,
            memo: &mut PlanMemo,
        ) -> (LogicalPlan, bool, Option<PlanId>) {
            let features = memo.features_of(id);
            if !features.contains(PlanFeatures::HAS_AGGREGATE)
                || !features.contains(PlanFeatures::HAS_JOIN)
                || memo.is_subtree_fixed(id, ScopeId::EMPTY, crate::SUBTREE_FUSE_AGGREGATES)
            {
                return (plan, false, Some(id));
            }
            if let Some(fused) = fuse(&plan) {
                let mut cur = fused;
                let cur_id = memo.intern(&cur);
                let (next, _, next_id) = walk_children(cur, cur_id, memo);
                cur = next;
                return (cur, true, next_id);
            }
            let (out, changed, out_id) = walk_children(plan, id, memo);
            if !changed {
                memo.mark_subtree_fixed(id, ScopeId::EMPTY, crate::SUBTREE_FUSE_AGGREGATES);
            }
            (out, changed, out_id)
        }
        #[stacksafe::stacksafe]
        fn walk_children(
            mut plan: LogicalPlan,
            id: PlanId,
            memo: &mut PlanMemo,
        ) -> (LogicalPlan, bool, Option<PlanId>) {
            let cids: Vec<PlanId> = memo.child_ids_of(id).to_vec();
            let mut changed = false;
            let mut new_cids: Vec<PlanId> = Vec::with_capacity(cids.len());
            let mut idx = 0usize;
            let Ok(()) = plan.try_for_each_child_mut(|child| {
                let cid = cids[idx];
                idx += 1;
                let (next, c_changed, next_cid) = walk(child.take(), cid, memo);
                changed |= c_changed;
                let resolved_cid = next_cid.unwrap_or_else(|| memo.intern(&next));
                *child = next;
                new_cids.push(resolved_cid);
                Ok::<_, std::convert::Infallible>(())
            });
            let out_id = if changed {
                Some(memo.intern_with_children(&plan, &new_cids))
            } else {
                Some(id)
            };
            (plan, changed, out_id)
        }
        let (out, changed, out_id) = walk(plan, root_id, memo);
        Ok((out, changed, out_id))
    }
}
struct Branch {
    source: LogicalPlan,
    predicate: Option<Expr>,
    arguments: Vec<(AggFunc, bool, Expr)>,
}
fn plain(e: &Expr, schema: &Schema) -> Option<Expr> {
    transform_expr_up_opt(e.clone(), &mut |e| match e {
        Expr::Column { .. } => {
            let i = slot(&e, schema)?;
            Some(Transformed::yes(resolved_col_ref(schema, i)?))
        }
        Expr::OuterColumn { .. }
        | Expr::Exists { .. }
        | Expr::ScalarSubquery(_)
        | Expr::InSubquery { .. }
        | Expr::Aggregate { .. } => None,
        _ => Some(Transformed::no(e)),
    })
    .map(|v| v.data)
}
fn branch(mut p: &LogicalPlan) -> Option<Branch> {
    let mut probe = p;
    while let LogicalPlan::Project { input, .. } = probe {
        probe = input;
    }
    if !matches!(
        probe,
        LogicalPlan::Aggregate {
            group_exprs,
            grouping_sets,
            default_groups,
            ..
        } if group_exprs.is_empty() && grouping_sets.is_empty() && default_groups.is_empty()
    ) {
        return None;
    }
    let mut outputs: Vec<usize> = (0..p.schema_ref().len()).collect();
    while let LogicalPlan::Project { input, exprs, .. } = p {
        let schema = input.schema();
        outputs = outputs
            .iter()
            .map(|&i| slot(exprs.get(i)?, &schema))
            .collect::<Option<_>>()?;
        p = input;
    }
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        default_groups,
        ..
    } = p
    else {
        return None;
    };
    if !group_exprs.is_empty() || !grouping_sets.is_empty() || !default_groups.is_empty() {
        return None;
    }
    let mut source = input.as_ref();
    let mut predicates = Vec::new();
    while let LogicalPlan::Filter { input, predicate } = source {
        predicates.push(plain(predicate, &input.schema())?);
        source = input;
    }
    let source = match source {
        LogicalPlan::TableScan(scan) if scan.limit.is_none() => {
            for e in &scan.filters {
                predicates.push(plain(e, &scan.schema)?);
            }
            LogicalPlan::TableScan(TableScanSpec::new(&scan.table_name, scan.schema.clone()))
        }
        other => other.clone(),
    };
    let schema = source.schema();
    let mut all = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for p in predicates.into_iter().rev() {
        if !super::bindings::total(&p, &schema) {
            return None;
        }
        if seen.insert(ExprKey::new(&p, &schema)?) {
            all.push(p);
        }
    }
    let predicate = combine_conjunction(all);
    let arguments = outputs
        .into_iter()
        .map(|i| {
            let Expr::Aggregate {
                func,
                args,
                distinct,
                filter: None,
                ..
            } = aggr_exprs.get(i)?
            else {
                return None;
            };
            if func.is_extended() {
                return None;
            }
            let value = match args.as_slice() {
                [] if *func == AggFunc::Count && !distinct => lit(1i64),
                [e] => plain(e, &input.schema())?,
                _ => return None,
            };
            Some((*func, *distinct, value))
        })
        .collect::<Option<_>>()?;
    Some(Branch {
        source,
        predicate,
        arguments,
    })
}
fn fuse(plan: &LogicalPlan) -> Option<LogicalPlan> {
    use std::collections::HashMap;
    use std::collections::HashSet;

    use super::bindings::canonical;
    use super::bindings::map_columns;
    fn scalar(p: &LogicalPlan) -> bool {
        match p {
            LogicalPlan::Aggregate {
                group_exprs,
                grouping_sets,
                default_groups,
                ..
            } => group_exprs.is_empty() && grouping_sets.is_empty() && default_groups.is_empty(),
            LogicalPlan::Project { input, .. } => scalar(input),
            LogicalPlan::Join {
                left,
                right,
                kind:
                    goose_ir::JoinKind::Regular(JoinType::Cross | JoinType::Single | JoinType::Inner),
                condition: None,
                ..
            } => scalar(left) && scalar(right),
            _ => false,
        }
    }
    fn collect<'a>(p: &'a LogicalPlan, leaves: &mut Vec<&'a LogicalPlan>) {
        if let LogicalPlan::Join {
            left,
            right,
            condition: None,
            kind: goose_ir::JoinKind::Regular(join_type),
            ..
        } = p
            && (matches!(join_type, JoinType::Cross | JoinType::Inner)
                || (*join_type == JoinType::Single && scalar(right)))
        {
            collect(left, leaves);
            collect(right, leaves);
            return;
        }
        leaves.push(p);
    }
    if !matches!(plan, LogicalPlan::Join { .. }) {
        return None;
    }
    let mut leaves = Vec::new();
    collect(plan, &mut leaves);
    if leaves.len() < 2 {
        return None;
    }
    let mut groups = HashMap::<LogicalPlan, Vec<(usize, Branch)>>::new();
    for (i, leaf) in leaves.iter().enumerate() {
        if let Some(b) = branch(leaf) {
            let Some(key) = canonical(&b.source) else {
                continue;
            };
            groups.entry(key).or_default().push((i, b));
        }
    }
    if !groups.values().any(|v| v.len() > 1) {
        return None;
    }
    let schema = plan.schema();
    let mut used = HashSet::new();
    if schema.fields.iter().any(|f| !used.insert(&f.name)) {
        return None;
    }
    let mut replacements = HashMap::new();
    let mut consumed = HashSet::new();
    // Use the join's bound output labels; SQL may rename colliding leaf names.
    let mut offset = 0;
    let mut labels = Vec::with_capacity(leaves.len());
    for leaf in &leaves {
        let s = leaf.schema();
        let fields = schema.fields.get(offset..offset + s.len())?;
        if s.fields
            .iter()
            .zip(fields)
            .any(|(a, b)| a.data_type != b.data_type)
        {
            return None;
        }
        offset += s.len();
        labels.push(Schema::new(fields.to_vec()));
    }
    if offset != schema.len() {
        return None;
    }
    for group in groups.into_values().filter(|v| v.len() > 1) {
        let first = group[0].0;
        let source = group[0].1.source.clone();
        let target = source.schema();
        let mut fields = vec![];
        let mut branches = vec![];
        for (i, mut branch) in group {
            let schema = branch.source.schema();
            let translate = |v: &Expr| {
                map_columns(v, |e| {
                    let i = slot(e, &schema)?;
                    let mapped = col_ref(target.fields.get(i)?);
                    (slot(&mapped, &target) == Some(i)).then_some(mapped)
                })
            };
            if let Some(e) = &branch.predicate {
                branch.predicate = Some(translate(e)?);
            }
            for (_, _, e) in &mut branch.arguments {
                *e = translate(e)?;
            }
            branches.push(branch);
            fields.extend(labels[i].fields.iter().cloned());
            consumed.insert(i);
        }
        replacements.insert(first, fused(source, branches, fields)?);
    }
    let mut nodes = Vec::new();
    for (i, p) in leaves.into_iter().enumerate() {
        if let Some(merged) = replacements.remove(&i) {
            nodes.push(merged);
        } else if !consumed.contains(&i) {
            let before = p.schema();
            if before == labels[i] {
                nodes.push(p.clone());
                continue;
            }
            let exprs = before
                .fields
                .iter()
                .zip(&labels[i].fields)
                .enumerate()
                .map(|(i, (src, _dst))| {
                    let e = col_ref(src);
                    (slot(&e, &before) == Some(i)).then_some(e)
                })
                .collect::<Option<Vec<_>>>()?;
            nodes.push(LogicalPlan::Project {
                input: Box::new(p.clone()),
                exprs,
                schema: labels[i].clone(),
            });
        }
    }
    let mut nodes = nodes.into_iter();
    let first = nodes.next()?;
    let joined = nodes.fold(first, |left, right| LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left),
        right: Box::new(right),
        condition: None,
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
    });
    Some(if joined.schema() == schema {
        joined
    } else {
        let exprs = schema.fields.iter().map(col_ref).collect();
        LogicalPlan::Project {
            input: Box::new(joined),
            exprs,
            schema,
        }
    })
}
fn fused(
    mut scan: LogicalPlan,
    mut leaves: Vec<Branch>,
    fields: Vec<Field>,
) -> Option<LogicalPlan> {
    // Factor conjuncts shared by every branch into the outer Filter so PredicatePushdown
    // can push join keys and shared dimension filters directly instead of burying them in
    // an N-way disjunction. Under SQL 3VL, every row surviving Filter(C AND ...) satisfies
    // C = TRUE, so each branch's CASE WHEN only needs its residual conjuncts D_i.
    let scan_schema = scan.schema();
    let contains =
        |terms: &[Expr], pred: &Expr| terms.iter().any(|e| same_in_schema(e, pred, &scan_schema));
    let mut common = Vec::new();
    if leaves.iter().all(|b| b.predicate.is_some()) {
        let split: Vec<Vec<Expr>> = leaves
            .iter()
            .map(|b| {
                let mut unique = Vec::new();
                if let Some(p) = &b.predicate {
                    for c in split_conjunction(p.clone()) {
                        if !contains(&unique, &c) {
                            unique.push(c);
                        }
                    }
                }
                unique
            })
            .collect();
        for c in &split[0] {
            if split[1..].iter().all(|other| contains(other, c)) {
                common.push(c.clone());
            }
        }
        if !common.is_empty() {
            for (b, cs) in leaves.iter_mut().zip(split) {
                let diff = cs.into_iter().filter(|c| !contains(&common, c)).collect();
                b.predicate = combine_conjunction(diff);
            }
        }
    }
    let mut predicates = Vec::new();
    for pred in leaves.iter().filter_map(|b| b.predicate.as_ref()) {
        if !contains(&predicates, pred) {
            predicates.push(pred.clone());
        }
    }
    let mut outer_conjuncts = common;
    if leaves.iter().all(|b| b.predicate.is_some()) {
        let disjunction = predicates.iter().cloned().reduce(Expr::or)?;
        outer_conjuncts.push(disjunction);
    }
    if let Some(predicate) = combine_conjunction(outer_conjuncts) {
        scan = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate,
        };
    }
    let mut masks = Vec::new();
    for predicate in &predicates {
        let mut values = std::collections::HashSet::new();
        for branch in leaves.iter().filter(|b| {
            b.predicate
                .as_ref()
                .is_some_and(|p| same_in_schema(p, predicate, &scan_schema))
        }) {
            for (_, _, value) in &branch.arguments {
                values.insert(ExprKey::new(value, &scan_schema)?);
            }
        }
        if values.len() > 1 {
            masks.push(predicate.clone());
        }
    }
    let mut mask_refs = Vec::new();
    if !masks.is_empty() {
        let mut exprs = (0..scan_schema.len())
            .map(|i| resolved_col_ref(&scan_schema, i))
            .collect::<Option<Vec<_>>>()?;
        let mut fields = scan_schema.fields.clone();
        for (i, pred) in masks.iter().enumerate() {
            let name = format!("__fused_pred_{i}");
            if scan_schema.index_of(&name).is_some() {
                return None;
            }
            let mask_id = next_column_id();
            let mask = Expr::Case {
                operand: None,
                when_then: vec![(pred.clone(), lit(true))],
                else_expr: None,
                data_type: DataType::Boolean,
            };
            let field = mask
                .to_named_field(&scan_schema, &name)
                .ok()?
                .with_id(mask_id);
            mask_refs.push(col_ref(&field));
            fields.push(field);
            exprs.push(mask);
        }
        scan = LogicalPlan::Project {
            input: Box::new(scan),
            exprs,
            schema: Schema::new(fields),
        };
    }
    let argument_schema = scan.schema();
    let mut arguments = Vec::new();
    let mut positions = std::collections::HashMap::new();
    let mut arg_ids = Vec::new();
    let mut aggs = Vec::new();
    for b in leaves {
        for (func, distinct, value) in b.arguments {
            let e = if let Some(p) = &b.predicate {
                let pred = masks
                    .iter()
                    .position(|m| same_in_schema(m, p, &scan_schema))
                    .map_or_else(|| p.clone(), |i| mask_refs[i].clone());
                let dt = value.get_type();
                Expr::Case {
                    operand: None,
                    when_then: vec![(pred, value)],
                    else_expr: None,
                    data_type: dt,
                }
            } else {
                value
            };
            let i = *positions
                .entry(ExprKey::new(&e, &argument_schema)?)
                .or_insert_with(|| {
                    arguments.push(e);
                    arg_ids.push(next_column_id());
                    arguments.len() - 1
                });
            let arg_dt = arguments[i].get_type();
            let out_dt = fields.get(aggs.len())?.data_type.clone();
            aggs.push(Expr::Aggregate {
                order_by: Vec::new(),
                func,
                args: vec![col_with_id(
                    arg_ids[i],
                    None,
                    format!("__fused_arg_{i}"),
                    arg_dt,
                )],
                distinct,
                ignore_nulls: false,
                limit: None,
                filter: None,
                data_type: out_dt,
            });
        }
    }
    if aggs.len() != fields.len() {
        return None;
    }
    let arg_fields = arguments
        .iter()
        .enumerate()
        .zip(&arg_ids)
        .map(|((i, e), &id)| {
            Ok::<_, IrError>(
                e.to_named_field(&scan.schema(), format!("__fused_arg_{i}"))?
                    .with_id(id),
            )
        })
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    let projection = LogicalPlan::Project {
        input: Box::new(scan),
        exprs: arguments,
        schema: Schema::new(arg_fields),
    };
    let aggregate = LogicalPlan::Aggregate {
        input: Box::new(projection),
        default_groups: vec![],
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: aggs,
        schema: Schema::new(fields),
    };
    Some(aggregate)
}
