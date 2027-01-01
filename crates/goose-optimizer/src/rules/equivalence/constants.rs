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

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::combine_conjunction;
use goose_ir::domain::ProvenDomain;
use goose_ir::lit;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::expression_constant;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::split_conjunction_ref;

use crate::rules::equivalence::classes::key_constraints;
use crate::rules::equivalence::classes::rename_constraint;
use crate::rules::equivalence::classes::transfer_directed_bound;
use crate::rules::equivalence::implied;
use crate::rules::equivalence::resolved_slot;
use crate::rules::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;
use crate::support::bindings::ExprKey;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::slot;
use crate::support::bindings::substitute_columns;

pub(crate) fn drop_redundant_const_join_keys(
    plan: &mut LogicalPlan,
    ls: &Schema,
    rs: &Schema,
    lc: &HashMap<usize, ScalarValue>,
    rc: &HashMap<usize, ScalarValue>,
) -> bool {
    let LogicalPlan::Join {
        kind: goose_ir::JoinKind::Regular(join_type),
        condition,
        ..
    } = plan
    else {
        return false;
    };
    if !matches!(
        join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::LeftSemi
            | JoinType::LeftAnti
    ) || condition.is_none()
        || (lc.is_empty() && rc.is_empty())
    {
        return false;
    }
    let (on, residual) =
        crate::support::bindings::split_join_condition_infallible(condition.as_ref(), ls, rs);
    if on.len() < 2 {
        return false;
    }
    let orig_len = on.len();
    let mut kept = Vec::with_capacity(orig_len);
    let mut dropped = false;
    for (idx, pair) in on.into_iter().enumerate() {
        let remaining = orig_len - idx - 1;
        let same_const = matches!(
            (
                expression_constant(&pair.0, ls, lc),
                expression_constant(&pair.1, rs, rc),
            ),
            (Some(lv), Some(rv)) if lv == rv && lv.data_type() == rv.data_type()
        );
        if same_const && kept.len() + remaining >= 1 {
            dropped = true;
        } else {
            kept.push(pair);
        }
    }
    if dropped {
        *condition = goose_ir::join_condition(kept, residual);
    }
    dropped
}

pub(crate) struct ConstRewriteCustom {
    pub(crate) plan: LogicalPlan,
    pub(crate) props: Arc<LogicalProperties>,
    pub(crate) schema: Arc<Schema>,
}

#[derive(Default)]
pub(crate) struct ChildOutputs {
    pub(crate) props: Vec<Arc<LogicalProperties>>,
    pub(crate) schemas: Vec<Arc<Schema>>,
}

pub(crate) fn apply_constant_rewrites(
    plan: &mut LogicalPlan,
    children: &mut ChildOutputs,
) -> Result<(bool, Option<ConstRewriteCustom>), goose_ir::IrError> {
    let ChildOutputs {
        props: child_props,
        schemas: child_schemas,
    } = children;
    match plan {
        LogicalPlan::Project { exprs, schema, .. } => {
            let in_consts = &child_props[0].constants;
            if in_consts.is_empty() {
                return Ok((false, None));
            }
            let in_schema = child_schemas[0].as_ref();
            let mut changed = false;
            for (expr, field) in exprs.iter_mut().zip(&schema.fields) {
                let orig = expr.take();
                let res = substitute_columns(orig.clone(), |column| {
                    let i = slot(column, in_schema)?;
                    let val = in_consts.get(&i)?;
                    let ty = &in_schema.field(i).data_type;
                    (is_substitutable_eq_type(ty) && val.data_type() == *ty)
                        .then(|| lit(val.clone()))
                });
                // Skip substitutions that alter the expression's or any subexpression's
                // derived return type (e.g. replacing a dynamic unit column in
                // DATE_ADD(unit, n, d) or scale column in ROUND(decimal, n) with a literal).
                if res.transformed
                    && res.data.data_type(in_schema).ok().as_ref() == Some(&field.data_type)
                    && (crate::verify::expr_preserves_derived_types(&res.data)
                        || !crate::verify::expr_preserves_derived_types(&orig))
                {
                    changed = true;
                    *expr = res.data;
                } else {
                    *expr = orig;
                }
            }
            Ok((changed, None))
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
        } if default_groups.is_empty() && grouping_sets.is_empty() && group_exprs.len() >= 2 => {
            let in_consts = &child_props[0].constants;
            let in_schema = child_schemas[0].as_ref();
            let mut const_slots: Vec<Option<ScalarValue>> = Vec::with_capacity(group_exprs.len());
            let mut const_count = 0usize;
            for (i, g) in group_exprs.iter().enumerate() {
                let c = expression_constant(g, in_schema, in_consts)
                    .cloned()
                    .filter(|v| v.data_type() == schema.field(i).data_type);
                if c.is_some() {
                    const_count += 1;
                }
                const_slots.push(c);
            }
            if const_count > 0
                && const_count < group_exprs.len()
                && let Some(mut proj_exprs) = (0..schema.len())
                    .map(|i| resolved_col_ref(schema, i))
                    .collect::<Option<Vec<_>>>()
            {
                let orig_schema = schema.clone();
                let mut kept_groups = Vec::with_capacity(group_exprs.len() - const_count);
                let mut kept_fields = Vec::with_capacity(orig_schema.len() - const_count);
                let old_groups = std::mem::take(group_exprs);
                for (i, (g, c)) in old_groups.into_iter().zip(const_slots).enumerate() {
                    let orig_f = orig_schema.field(i);
                    if let Some(val) = c {
                        let e = lit(val);
                        proj_exprs[i] = e;
                    } else {
                        kept_groups.push(g);
                        kept_fields.push(orig_f.clone());
                    }
                }
                kept_fields
                    .extend_from_slice(&orig_schema.fields[kept_groups.len() + const_count..]);
                let agg = LogicalPlan::Aggregate {
                    input: Box::new(input.take()),
                    group_exprs: kept_groups,
                    grouping_sets: vec![],
                    aggr_exprs: std::mem::take(aggr_exprs),
                    default_groups: vec![],
                    schema: Schema::new(kept_fields),
                };
                let agg_props = Arc::new(LogicalProperties::from_shared(
                    &agg,
                    &std::mem::take(child_props),
                ));
                let proj = LogicalPlan::Project {
                    input: Box::new(agg),
                    exprs: proj_exprs,
                    schema: orig_schema,
                };
                let proj_props = Arc::new(LogicalProperties::from_shared(&proj, &[agg_props]));
                let proj_schema = proj_props.schema.clone().expect("derived schema");
                Ok((
                    true,
                    Some(ConstRewriteCustom {
                        plan: proj,
                        props: proj_props,
                        schema: proj_schema,
                    }),
                ))
            } else {
                Ok((false, None))
            }
        }
        _ => Ok((false, None)),
    }
}

pub(crate) fn propagate_key_bounds(
    (source, source_props): (&LogicalPlan, &LogicalProperties),
    (target, target_props): (&mut LogicalPlan, &mut Arc<LogicalProperties>),
    condition: Option<&Expr>,
    asof_edge: Option<(&Expr, &Expr, BinaryOp)>,
    reverse: bool,
) -> Result<bool, goose_ir::IrError> {
    if condition.is_some_and(|c| !c.is_deterministic_scalar()) {
        return Ok(false);
    }
    let mut pending = Vec::new();
    let mut seen = HashSet::new();
    let mut keys = HashSet::new();
    // Charge candidates before checking the destination so the same prefix
    // is considered on every pass, even after the first batch was installed.
    let mut budget = MAX_SUBSTITUTED_PREDICATE_NODES;
    let (src_schema, dst_schema) = (source.schema(), target.schema());
    let (l, r) = if reverse {
        (&dst_schema, &src_schema)
    } else {
        (&src_schema, &dst_schema)
    };
    let (on, residual) = crate::support::bindings::split_join_condition_infallible(condition, l, r);
    // Collect `(src_slot, dst_slot, edge_op)` where `edge_op` relates `dst <edge_op> src`.
    let mut edges: Vec<(usize, usize, BinaryOp)> = Vec::with_capacity(on.len() + 2);
    for (a, b) in &on {
        let (from, to) = if reverse { (b, a) } else { (a, b) };
        if let (Some(li), Some(ri)) = (
            resolved_slot(from, &src_schema),
            resolved_slot(to, &dst_schema),
        ) {
            edges.push((li, ri, BinaryOp::Eq));
        }
    }
    if let Some(res) = &residual {
        for term in split_conjunction_ref(res) {
            if let Expr::BinaryExpr {
                left,
                op: op @ (BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq),
                right,
                ..
            } = term
            {
                if let (Some(li), Some(ri)) = (
                    resolved_slot(left, &src_schema),
                    resolved_slot(right, &dst_schema),
                ) {
                    if let Some(flipped) = op.flip_comparison() {
                        edges.push((li, ri, flipped));
                    }
                } else if let (Some(ri), Some(li)) = (
                    resolved_slot(left, &dst_schema),
                    resolved_slot(right, &src_schema),
                ) {
                    edges.push((li, ri, *op));
                }
            }
        }
    }
    if let Some((left_time, right_time, op)) = asof_edge
        && !reverse
        && let (Some(li), Some(ri)) = (
            resolved_slot(left_time, &src_schema),
            resolved_slot(right_time, &dst_schema),
        )
        && let Some(flipped) = op.flip_comparison()
    {
        edges.push((li, ri, flipped));
    }
    'keys: for (li, ri, edge_op) in edges {
        let (lf, rf) = (src_schema.field(li), dst_schema.field(ri));
        if lf.data_type != rf.data_type
            || (!is_substitutable_eq_type(&lf.data_type)
                && !(edge_op == BinaryOp::Eq && lf.data_type == DataType::Variant))
        {
            continue;
        }
        if edge_op != BinaryOp::Eq && matches!(lf.data_type, DataType::Boolean | DataType::Null) {
            continue;
        }
        if !keys.insert((li, ri, edge_op)) {
            continue;
        }
        if keys.len() > MAX_SUBSTITUTED_PREDICATE_NODES {
            break;
        }
        let preds = key_constraints(&src_schema, source_props, li);
        let Some(column) = resolved_col_ref(&dst_schema, ri) else {
            continue;
        };
        for predicate in preds {
            let mut cost = usize::from(budget < MAX_SUBSTITUTED_PREDICATE_NODES);
            if predicate.any_expr(&mut |_| {
                cost += 1;
                cost > budget
            }) {
                break 'keys;
            }
            budget -= cost;
            let bound = if edge_op == BinaryOp::Eq {
                rename_constraint(predicate, &column)
            } else {
                let Some(transferred) =
                    transfer_directed_bound(&predicate, edge_op, &lf.data_type, column.clone())
                else {
                    continue;
                };
                transferred
            };
            if !goose_function::expr_is_infallible(&bound, Some(&dst_schema))
                || !ExprKey::new(&bound, &dst_schema).is_some_and(|key| seen.insert(key))
            {
                continue;
            }
            let needed = match ProvenDomain::from_predicate(&bound, &dst_schema) {
                Some((_, d)) => !target_props.slot_within(ri, &d),
                None => rf.data_type == DataType::Variant,
            };
            if needed && !implied(target_props, &bound, &dst_schema) {
                pending.push(bound);
            }
        }
    }
    let Some(bounds) = combine_conjunction(pending) else {
        return Ok(false);
    };
    if !crate::rules::predicate_pushdown::push_implied(target, bounds.clone())? {
        return Ok(false);
    }
    if target.is_empty_values() {
        *target_props = Arc::new(LogicalProperties::from_children(target, vec![]));
    } else {
        let target_props = Arc::make_mut(target_props);
        target_props.min_rows = 0;
        target_props.apply_filter_predicate(&bounds, &dst_schema);
        target_props.infallible &= bounds.is_infallible();
    }
    Ok(true)
}
