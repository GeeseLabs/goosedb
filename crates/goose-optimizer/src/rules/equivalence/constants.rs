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

use crate::algebra::join_exprs_safe;
use crate::rules::equivalence::DirectConsts;
use crate::rules::equivalence::bound;
use crate::rules::equivalence::classes::bare_resolves;
use crate::rules::equivalence::classes::key_constraints;
use crate::rules::equivalence::classes::rename_constraint;
use crate::rules::equivalence::classes::transfer_directed_bound;
use crate::rules::equivalence::compact;
use crate::rules::equivalence::implied;
use crate::rules::equivalence::resolved_slot;
#[cfg(feature = "test-utils")]
use crate::rules::equivalence::test_counters::TEST_DIRECT_CONST_INTERVALS;
#[cfg(feature = "test-utils")]
use crate::rules::equivalence::test_counters::TEST_UNION_BRANCH_CHECKS;
use crate::rules::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;
use crate::support::bindings::ExprKey;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::slot;
use crate::support::bindings::substitute_columns;

impl DirectConsts {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, slot: usize) -> Option<&ScalarValue> {
        self.entries.get(&(slot as isize - self.shift))
    }

    fn insert(&mut self, slot: usize, val: ScalarValue) {
        self.entries.insert(slot as isize - self.shift, val);
    }

    fn shift_by(&mut self, delta: usize) {
        self.shift += delta as isize;
    }

    fn merge_join(mut l: Self, mut r: Self, lw: usize) -> Self {
        r.shift_by(lw);
        if l.entries.len() < r.entries.len() {
            std::mem::swap(&mut l, &mut r);
        }
        let diff = r.shift - l.shift;
        for (k, v) in r.entries {
            l.entries.insert(k + diff, v);
        }
        l
    }
}

pub(crate) fn derive_direct_consts(
    plan: &LogicalPlan,
    mut children: Vec<DirectConsts>,
) -> DirectConsts {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            // Only singletons escape this pass. Keep small gaps for narrow
            // ranges, then widen so a later equality can still prove a value.
            let mut out = children.pop().unwrap_or_default();
            let schema = input.schema_ref();
            let mut domains = HashMap::<usize, ProvenDomain>::new();
            for c in split_conjunction_ref(predicate) {
                if let Some(bound_c) = bound(c, &schema)
                    && let Some((slot, d)) = ProvenDomain::from_predicate(&bound_c, &schema)
                {
                    let d = compact(d);
                    domains
                        .entry(slot)
                        .and_modify(|old| {
                            #[cfg(feature = "test-utils")]
                            TEST_DIRECT_CONST_INTERVALS.with(|c| {
                                c.set(c.get() + old.ranges().len() + d.ranges().len());
                            });
                            *old = compact(old.intersect(&d));
                        })
                        .or_insert(d);
                }
            }
            for (slot, d) in domains {
                let dt = &schema.field(slot).data_type;
                if is_substitutable_eq_type(dt)
                    && let Some(val) = d.singleton_literal()
                    && !val.is_null()
                    && val.data_type() == *dt
                {
                    out.insert(slot, val);
                }
            }
            out
        }
        LogicalPlan::WithCtes { .. } => children.pop().unwrap_or_default(),
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        }
        | LogicalPlan::Aggregate {
            input,
            group_exprs: exprs,
            schema,
            ..
        } => {
            if matches!(
                plan,
                LogicalPlan::Aggregate {
                    default_groups,
                    grouping_sets,
                    ..
                } if !default_groups.is_empty() || !grouping_sets.is_empty()
            ) {
                return DirectConsts::new();
            }
            let child = children.pop().unwrap_or_default();
            let in_schema = input.schema_ref();
            let mut out = DirectConsts::new();
            for (i, expr) in exprs.iter().enumerate() {
                let Some(target) = schema.fields.get(i) else {
                    continue;
                };
                if !is_substitutable_eq_type(&target.data_type) {
                    continue;
                }
                match expr {
                    Expr::Literal(val) if !val.is_null() && val.data_type() == target.data_type => {
                        out.insert(i, val.clone());
                    }
                    other => {
                        if let Some(src) = resolved_slot(other, &in_schema)
                            && let Some(val) = child.get(src)
                            && val.data_type() == target.data_type
                        {
                            out.insert(i, val.clone());
                        }
                    }
                }
            }
            out
        }
        LogicalPlan::Join {
            left,
            kind: goose_ir::JoinKind::Regular(join_type),
            ..
        } => {
            let mut kids = children.into_iter();
            let l = kids.next().unwrap_or_default();
            let mut r = kids.next().unwrap_or_default();
            let lw = left.schema_ref().len();
            // Match `constraints()` join-kind restrictions (Cross is excluded).
            match join_type {
                JoinType::Inner => DirectConsts::merge_join(l, r, lw),
                JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => l,
                JoinType::Right => {
                    r.shift_by(lw);
                    r
                }
                _ => DirectConsts::new(),
            }
        }
        _ => DirectConsts::new(),
    }
}

pub(crate) fn derive_direct_if_needed(
    plan: &LogicalPlan,
    children: Vec<DirectConsts>,
    allow_ineq: bool,
) -> DirectConsts {
    if allow_ineq {
        DirectConsts::new()
    } else {
        derive_direct_consts(plan, children)
    }
}

pub(crate) fn derive_post_rewrite_direct(
    rewritten: &LogicalPlan,
    transformed: bool,
    child_directs: Vec<DirectConsts>,
    allow_ineq: bool,
) -> DirectConsts {
    if allow_ineq {
        return DirectConsts::new();
    }
    if transformed {
        if let LogicalPlan::Filter { input, .. } = rewritten {
            let base = derive_direct_consts(input, child_directs);
            derive_direct_consts(rewritten, vec![base])
        } else {
            DirectConsts::new()
        }
    } else {
        derive_direct_consts(rewritten, child_directs)
    }
}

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
    pub(crate) safe: bool,
    pub(crate) props: Arc<LogicalProperties>,
    pub(crate) schema: Arc<Schema>,
    pub(crate) direct_consts: DirectConsts,
}

#[derive(Default)]
pub(crate) struct ChildOutputs {
    pub(crate) props: Vec<Arc<LogicalProperties>>,
    pub(crate) schemas: Vec<Arc<Schema>>,
    pub(crate) safes: Vec<bool>,
    pub(crate) directs: Vec<DirectConsts>,
}

pub(crate) fn apply_constant_rewrites(
    plan: &mut LogicalPlan,
    allow_ineq: bool,
    orig_safe: bool,
    children: &mut ChildOutputs,
) -> Result<(bool, Option<ConstRewriteCustom>), goose_ir::IrError> {
    let ChildOutputs {
        props: child_props,
        schemas: child_schemas,
        safes: child_safes,
        directs: child_directs,
    } = children;
    match plan {
        // Even an empty branch can prevent a filter from entering a fallible
        // sibling. Check all branches before changing the set of inputs.
        LogicalPlan::Union { inputs, schema }
            if allow_ineq
                && child_props
                    .iter()
                    .zip(child_safes.iter())
                    .all(|(prop, safe)| {
                        #[cfg(feature = "test-utils")]
                        TEST_UNION_BRANCH_CHECKS.with(|c| c.set(c.get() + 1));
                        prop.infallible || *safe
                    }) =>
        {
            if !child_props.iter().any(|p| p.is_contradictory()) {
                return Ok((false, None));
            }
            let mut kept_inputs = Vec::with_capacity(inputs.len());
            let mut kept_props = Vec::with_capacity(inputs.len());
            let mut kept_safes = Vec::with_capacity(inputs.len());
            let mut kept_directs = Vec::with_capacity(inputs.len());
            for (((branch, prop), &csafe), cdir) in std::mem::take(inputs)
                .into_iter()
                .zip(std::mem::take(child_props))
                .zip(child_safes.iter())
                .zip(std::mem::take(child_directs))
            {
                if !prop.is_contradictory() {
                    kept_inputs.push(branch);
                    kept_props.push(prop);
                    kept_safes.push(csafe);
                    kept_directs.push(cdir);
                }
            }
            if kept_inputs.is_empty() {
                let empty = LogicalPlan::empty(schema.clone());
                let props = Arc::new(LogicalProperties::from_children(&empty, vec![]));
                let out_schema = props.schema.clone().expect("derived schema");
                return Ok((
                    true,
                    Some(ConstRewriteCustom {
                        plan: empty,
                        safe: true,
                        props,
                        schema: out_schema,
                        direct_consts: DirectConsts::new(),
                    }),
                ));
            }
            if kept_inputs.len() == 1 {
                // A one-input union still supplies the output column identities.
                let only_schema_ref = kept_inputs[0].schema_ref();
                let unwrapped = *only_schema_ref == *schema
                    && only_schema_ref
                        .fields
                        .iter()
                        .zip(&schema.fields)
                        .all(|(a, b)| a.qualifier == b.qualifier);
                drop(only_schema_ref);
                if unwrapped {
                    let only_branch = kept_inputs.pop().unwrap();
                    let only_prop = kept_props.pop().unwrap();
                    let only_schema = only_prop.schema.clone().expect("derived schema");
                    return Ok((
                        true,
                        Some(ConstRewriteCustom {
                            plan: only_branch,
                            safe: kept_safes[0],
                            props: only_prop,
                            schema: only_schema,
                            direct_consts: kept_directs.pop().unwrap(),
                        }),
                    ));
                }
            }
            *inputs = kept_inputs;
            let union_plan = std::mem::replace(plan, LogicalPlan::empty(Schema::empty()));
            let props = Arc::new(LogicalProperties::from_shared(&union_plan, &kept_props));
            let out_schema = props.schema.clone().expect("derived schema");
            Ok((
                true,
                Some(ConstRewriteCustom {
                    plan: union_plan,
                    safe: kept_safes.iter().all(|&s| s),
                    props,
                    schema: out_schema,
                    direct_consts: DirectConsts::new(),
                }),
            ))
        }
        LogicalPlan::Project { exprs, schema, .. } => {
            let in_consts = &child_props[0].constants;
            if in_consts.is_empty() {
                return Ok((false, None));
            }
            let in_direct = &child_directs[0];
            let in_schema = child_schemas[0].as_ref();
            let mut changed = false;
            for (expr, field) in exprs.iter_mut().zip(&schema.fields) {
                let orig = expr.take();
                let res = substitute_columns(orig.clone(), |column| {
                    let i = slot(column, in_schema)?;
                    let val = in_consts.get(&i)?;
                    let ty = &in_schema.field(i).data_type;
                    ((allow_ineq || in_direct.get(i) == Some(val))
                        && is_substitutable_eq_type(ty)
                        && val.data_type() == *ty)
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
            let in_direct = &child_directs[0];
            let in_schema = child_schemas[0].as_ref();
            let mut const_slots: Vec<Option<ScalarValue>> = Vec::with_capacity(group_exprs.len());
            let mut const_count = 0usize;
            for (i, g) in group_exprs.iter().enumerate() {
                let c = expression_constant(g, in_schema, in_consts)
                    .cloned()
                    .filter(|v| {
                        v.data_type() == schema.field(i).data_type
                            && (allow_ineq
                                || matches!(g, Expr::Literal(lv) if lv == v)
                                || resolved_slot(g, in_schema)
                                    .is_some_and(|s| in_direct.get(s) == Some(v)))
                    });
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
                let agg_direct =
                    derive_direct_if_needed(&agg, std::mem::take(child_directs), allow_ineq);
                let proj = LogicalPlan::Project {
                    input: Box::new(agg),
                    exprs: proj_exprs,
                    schema: orig_schema,
                };
                let proj_props = Arc::new(LogicalProperties::from_shared(&proj, &[agg_props]));
                let proj_schema = proj_props.schema.clone().expect("derived schema");
                let proj_direct = derive_direct_if_needed(&proj, vec![agg_direct], allow_ineq);
                Ok((
                    true,
                    Some(ConstRewriteCustom {
                        plan: proj,
                        safe: orig_safe,
                        props: proj_props,
                        schema: proj_schema,
                        direct_consts: proj_direct,
                    }),
                ))
            } else {
                Ok((false, None))
            }
        }
        _ => Ok((false, None)),
    }
}

#[derive(Clone, Copy)]
pub(crate) struct KeyBoundFlags {
    pub(crate) reverse: bool,
    pub(crate) allow_ineq: bool,
    pub(crate) target_infallible: bool,
}

pub(crate) fn propagate_key_bounds(
    (source, source_props): (&LogicalPlan, &LogicalProperties),
    (target, target_props): (&mut LogicalPlan, &mut Arc<LogicalProperties>),
    condition: Option<&Expr>,
    asof_edge: Option<(&Expr, &Expr, BinaryOp)>,
    flags: KeyBoundFlags,
) -> Result<bool, goose_ir::IrError> {
    let KeyBoundFlags {
        reverse,
        allow_ineq,
        target_infallible,
    } = flags;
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
    if !join_exprs_safe(l, r, condition) {
        return Ok(false);
    }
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
    if allow_ineq && target_infallible {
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
        if !target_infallible
            && (!bare_resolves(&src_schema, li) || !bare_resolves(&dst_schema, ri))
        {
            continue;
        }
        if !keys.insert((li, ri, edge_op)) {
            continue;
        }
        if keys.len() > MAX_SUBSTITUTED_PREDICATE_NODES {
            break;
        }
        let preds = key_constraints(source, source_props, li, target_infallible);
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
