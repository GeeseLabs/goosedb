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
use std::rc::Rc;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::combine_conjunction;
use goose_ir::domain::ProvenDomain;
use goose_ir::lit;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::expression_constant;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up;

use super::DirectConsts;
use super::Enforced;
use super::ScopeLayer;
use super::bound;
use super::classes::VariantFacts;
use super::classes::bare_resolves;
use super::classes::key_constraints;
use super::classes::rename_constraint;
use super::classes::transfer_directed_bound;
use super::compact;
use super::enforced::EnforcedFacts;
use super::enforced::derive_enforced_state;
use super::enforced::enforced;
use super::resolved_slot;
#[cfg(feature = "test-utils")]
use super::test_counters::TEST_DIRECT_CONST_INTERVALS;
#[cfg(feature = "test-utils")]
use super::test_counters::TEST_UNION_BRANCH_CHECKS;
use crate::algebra::Scope;
use crate::algebra::join_exprs_safe;
use crate::rules::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;
use crate::support::bindings::ExprKey;
use crate::support::bindings::resolved_col_ref;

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
            for c in split_conjunction(predicate.clone()) {
                if let Some(bound_c) = bound(&c, &schema)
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

pub(super) fn derive_direct_if_needed(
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

pub(super) fn derive_post_rewrite_direct(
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

pub(super) fn drop_redundant_const_join_keys(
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

pub(super) struct ConstRewriteCustom {
    pub(super) plan: LogicalPlan,
    pub(super) safe: bool,
    pub(super) props: LogicalProperties,
    pub(super) schema: Arc<Schema>,
    pub(super) enforced: EnforcedFacts,
    pub(super) direct_consts: DirectConsts,
    pub(super) variant_facts: VariantFacts,
    pub(super) cte_scope: Option<Rc<ScopeLayer>>,
}

#[derive(Default)]
pub(super) struct ChildOutputs {
    pub(super) props: Vec<LogicalProperties>,
    pub(super) schemas: Vec<Arc<Schema>>,
    pub(super) safes: Vec<bool>,
    pub(super) enforced: Vec<EnforcedFacts>,
    pub(super) directs: Vec<DirectConsts>,
    pub(super) variants: Vec<VariantFacts>,
    pub(super) scopes: Vec<Option<Rc<ScopeLayer>>>,
}

pub(super) fn apply_constant_rewrites(
    plan: &mut LogicalPlan,
    allow_ineq: bool,
    orig_safe: bool,
    children: &mut ChildOutputs,
    forwarded_scope: Option<Rc<ScopeLayer>>,
) -> Result<(bool, Option<ConstRewriteCustom>), goose_ir::IrError> {
    let ChildOutputs {
        props: child_props,
        schemas: child_schemas,
        safes: child_safes,
        enforced: child_enforced,
        directs: child_directs,
        variants: child_variants,
        scopes: child_scopes,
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
            let orig_len = inputs.len();
            let mut kept_inputs = Vec::with_capacity(orig_len);
            let mut kept_props = Vec::with_capacity(orig_len);
            let mut kept_schemas = Vec::with_capacity(orig_len);
            let mut kept_safes = Vec::with_capacity(orig_len);
            let mut kept_enforced = Vec::with_capacity(orig_len);
            let mut kept_directs = Vec::with_capacity(orig_len);
            let mut kept_variants = Vec::with_capacity(orig_len);
            let mut kept_scopes = Vec::with_capacity(orig_len);
            for (((((((branch, prop), cschema), csafe), cenf), cdir), cvar), cscope) in
                std::mem::take(inputs)
                    .into_iter()
                    .zip(std::mem::take(child_props))
                    .zip(child_schemas.iter().cloned())
                    .zip(child_safes.iter().copied())
                    .zip(std::mem::take(child_enforced))
                    .zip(std::mem::take(child_directs))
                    .zip(std::mem::take(child_variants))
                    .zip(std::mem::take(child_scopes))
            {
                if !prop.is_contradictory() {
                    kept_inputs.push(branch);
                    kept_props.push(prop);
                    kept_schemas.push(cschema);
                    kept_safes.push(csafe);
                    kept_enforced.push(cenf);
                    kept_directs.push(cdir);
                    kept_variants.push(cvar);
                    kept_scopes.push(cscope);
                }
            }
            if kept_inputs.len() == orig_len {
                *inputs = kept_inputs;
                *child_props = kept_props;
                *child_enforced = kept_enforced;
                *child_directs = kept_directs;
                *child_variants = kept_variants;
                *child_scopes = kept_scopes;
                return Ok((false, None));
            }
            if kept_inputs.is_empty() {
                let empty = LogicalPlan::empty(schema.clone());
                let props = LogicalProperties::from_children(&empty, vec![]);
                let out_schema = props.schema.clone().expect("derived schema");
                return Ok((
                    true,
                    Some(ConstRewriteCustom {
                        plan: empty,
                        safe: true,
                        props,
                        schema: out_schema,
                        enforced: EnforcedFacts::default(),
                        direct_consts: DirectConsts::new(),
                        variant_facts: VariantFacts::default(),
                        cte_scope: None,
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
                    let only_schema = kept_schemas.pop().unwrap();
                    return Ok((
                        true,
                        Some(ConstRewriteCustom {
                            plan: only_branch,
                            safe: kept_safes[0],
                            props: only_prop,
                            schema: only_schema,
                            enforced: kept_enforced.pop().unwrap(),
                            direct_consts: kept_directs.pop().unwrap(),
                            variant_facts: kept_variants.pop().unwrap(),
                            cte_scope: kept_scopes.pop().unwrap(),
                        }),
                    ));
                }
            }
            *inputs = kept_inputs;
            let union_plan = std::mem::replace(plan, LogicalPlan::empty(Schema::empty()));
            let props = LogicalProperties::from_children(&union_plan, kept_props);
            let out_schema = props.schema.clone().expect("derived schema");
            let enforced = derive_enforced_state(
                &union_plan,
                kept_enforced,
                &kept_schemas,
                &out_schema,
                false,
            );
            Ok((
                true,
                Some(ConstRewriteCustom {
                    plan: union_plan,
                    safe: kept_safes.iter().all(|&s| s),
                    props,
                    schema: out_schema,
                    enforced,
                    direct_consts: DirectConsts::new(),
                    variant_facts: VariantFacts::default(),
                    cte_scope: None,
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
                let res = transform_expr_up(orig.clone(), &mut |e| {
                    if let Expr::Column { .. } = &e
                        && let Some(slot) = crate::support::bindings::slot(&e, in_schema)
                        && let Some(val) = in_consts.get(&slot)
                        && (allow_ineq || in_direct.get(slot) == Some(val))
                    {
                        let in_f = in_schema.field(slot);
                        if is_substitutable_eq_type(&in_f.data_type)
                            && val.data_type() == in_f.data_type
                        {
                            return Ok(Transformed::yes(lit(val.clone())));
                        }
                    }
                    Ok(Transformed::no(e))
                })?;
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
                let agg_props = LogicalProperties::from_children(&agg, std::mem::take(child_props));
                let agg_schema = agg_props.schema.clone().expect("derived schema");
                let agg_enforced = derive_enforced_state(
                    &agg,
                    std::mem::take(child_enforced),
                    child_schemas,
                    &agg_schema,
                    false,
                );
                let agg_direct =
                    derive_direct_if_needed(&agg, std::mem::take(child_directs), allow_ineq);
                let proj = LogicalPlan::Project {
                    input: Box::new(agg),
                    exprs: proj_exprs,
                    schema: orig_schema,
                };
                let proj_props = LogicalProperties::from_children(&proj, vec![agg_props]);
                let proj_schema = proj_props.schema.clone().expect("derived schema");
                let proj_enforced = derive_enforced_state(
                    &proj,
                    vec![agg_enforced],
                    &[agg_schema],
                    &proj_schema,
                    false,
                );
                let proj_direct = derive_direct_if_needed(&proj, vec![agg_direct], allow_ineq);
                Ok((
                    true,
                    Some(ConstRewriteCustom {
                        plan: proj,
                        safe: orig_safe,
                        props: proj_props,
                        schema: proj_schema,
                        enforced: proj_enforced,
                        direct_consts: proj_direct,
                        variant_facts: VariantFacts::default(),
                        cte_scope: forwarded_scope,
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
pub(super) struct KeyBoundFlags {
    pub(super) reverse: bool,
    pub(super) allow_ineq: bool,
    pub(super) target_infallible: bool,
}

pub(super) fn propagate_key_bounds(
    (source, source_props): (&LogicalPlan, &LogicalProperties),
    (target, target_props): (&mut LogicalPlan, &mut LogicalProperties),
    condition: Option<&Expr>,
    asof_edge: Option<(&Expr, &Expr, BinaryOp)>,
    flags: KeyBoundFlags,
    scope: &mut Scope,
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
        if let Some(res) = residual {
            for term in split_conjunction(res) {
                if let Expr::BinaryExpr {
                    left,
                    op: op @ (BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq),
                    right,
                    ..
                } = &term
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
            let implied = if edge_op == BinaryOp::Eq {
                rename_constraint(predicate, &column)
            } else {
                let Some(transferred) =
                    transfer_directed_bound(&predicate, edge_op, &lf.data_type, column.clone())
                else {
                    continue;
                };
                transferred
            };
            if !goose_function::expr_is_infallible(&implied, Some(&dst_schema))
                || !ExprKey::new(&implied, &dst_schema).is_some_and(|key| seen.insert(key))
            {
                continue;
            }
            let should_push =
                if let Some((_, d)) = ProvenDomain::from_predicate(&implied, &dst_schema) {
                    !target_props
                        .domain(ri)
                        .is_some_and(|old| old.is_subset_of(&d))
                } else {
                    rf.data_type == DataType::Variant
                };
            if should_push && enforced(target, &implied, scope) == Enforced::No {
                pending.push(implied);
            }
        }
    }
    let Some(implied) = combine_conjunction(pending) else {
        return Ok(false);
    };
    if !crate::rules::predicate_pushdown::push_implied(target, implied.clone())? {
        return Ok(false);
    }
    if target.is_empty_values() {
        *target_props = LogicalProperties::from_children(target, vec![]);
    } else {
        target_props.min_rows = 0;
        target_props.apply_filter_predicate(&implied, &dst_schema);
        target_props.infallible &= implied.is_infallible();
    }
    Ok(true)
}
