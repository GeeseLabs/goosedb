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

use goose_function::expr_is_infallible;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::Volatility;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_ir::domain::ProvenDomain;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::expr_proven_numeric_bound;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::properties::sum_bound;
use goose_ir::split_conjunction;
use goose_ir::variant::VariantRef;

use crate::rules::predicate_pushdown::JoinColumns;
use crate::rules::predicate_pushdown::PartitionKeys;
use crate::rules::predicate_pushdown::factor::factor_predicate;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_MAPPED_PARTS;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_PARTITION_KEY_NODES;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_PARTITION_PROBES;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_SUBSTITUTED_BYTES;
use crate::support::bindings::ExprKey;
use crate::support::bindings::column_id;
use crate::support::bindings::expr_has_subquery_or_outer;
use crate::support::bindings::map_columns;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::slot;
use crate::support::disjunction::fold_equalities;
use crate::support::offset;

pub(crate) fn normalize_predicate(
    predicate: Expr,
    schema: &Schema,
) -> Result<Transformed<Expr>, IrError> {
    let folded = crate::rules::constant_folding::fold_expr(predicate, schema)?;
    let has_or = folded.data.any_expr(&mut |e| {
        matches!(
            e,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        )
    });
    if !has_or {
        return Ok(folded);
    }
    let equalities = fold_equalities(folded.data, schema);
    let mut norm = factor_predicate(equalities.data, Some(schema));
    norm.transformed |= equalities.transformed || folded.transformed;
    Ok(norm)
}

pub(crate) fn build_pushdown_map<'a>(
    schema: &Schema,
    exprs: &'a [Expr],
    input: &Schema,
) -> Vec<Option<&'a Expr>> {
    let mut slots = vec![None; schema.len()];
    for (target, expr) in slots.iter_mut().zip(exprs) {
        // Substitution evaluates the projected value again for surviving rows.
        if matches!(expr, Expr::Column { .. })
            || (expr.is_deterministic_scalar() && expr_is_infallible(expr, Some(input)))
        {
            *target = Some(expr);
        }
    }
    slots
}

pub(crate) const MAX_SUBSTITUTED_PREDICATE_NODES: usize = 256;

pub(crate) const MAX_PROJECTED_PREDICATE_BYTES: usize = 2 * 1024 * 1024;

fn node_bytes(e: &Expr) -> usize {
    let payload = match e {
        Expr::Literal(ScalarValue::Utf8(s)) => s.len(),
        Expr::Literal(ScalarValue::Binary(b)) => b.len(),
        Expr::Literal(ScalarValue::Variant(v)) => v.as_bytes().len(),
        Expr::Column {
            name, qualifier, ..
        }
        | Expr::OuterColumn {
            name, qualifier, ..
        } => name.len() + qualifier.as_ref().map_or(0, String::len),
        _ => 0,
    };
    size_of::<Expr>() + payload
}

pub(crate) fn predicate_bytes(predicate: &Expr) -> usize {
    let mut bytes = 0usize;
    predicate.any_expr(&mut |e| {
        bytes = bytes.saturating_add(node_bytes(e));
        bytes > MAX_PROJECTED_PREDICATE_BYTES
    });
    bytes
}

type ExprReplacement<'a, 'b> = dyn Fn(&Expr) -> Option<&'a Expr> + 'b;

/// Charges AST node complexity and serialized byte size for `e`.
/// Plain literal elements inside `Expr::InList` compile to an O(1) hash set (`CompiledInSet`),
/// so they contribute O(1) node complexity (just the `InList` node + `expr`) while still
/// charging their full byte payload against `max_bytes`.
#[stacksafe::stacksafe]
fn charge_expr<'a, 'b>(
    e: &Expr,
    replacement: Option<&'b ExprReplacement<'a, 'b>>,
    nodes: &mut usize,
    bytes: &mut usize,
    max_nodes: usize,
    max_bytes: usize,
) -> bool {
    if let Some(replace) = replacement
        && matches!(e, Expr::Column { .. })
    {
        let Some(expr) = replace(e) else {
            return true;
        };
        return charge_expr(expr, None, nodes, bytes, max_nodes, max_bytes);
    }
    *nodes += 1;
    *bytes = bytes.saturating_add(node_bytes(e));
    if *nodes > max_nodes || *bytes > max_bytes {
        return true;
    }
    if let Expr::InList { expr, list, .. } = e {
        if charge_expr(expr, replacement, nodes, bytes, max_nodes, max_bytes) {
            return true;
        }
        for item in list {
            if matches!(item, Expr::Literal(_)) {
                *bytes = bytes.saturating_add(node_bytes(item));
                if *bytes > max_bytes {
                    return true;
                }
            } else if charge_expr(item, replacement, nodes, bytes, max_nodes, max_bytes) {
                return true;
            }
        }
        return false;
    }
    e.any_child(|child| charge_expr(child, replacement, nodes, bytes, max_nodes, max_bytes))
}

// Charge each occurrence of a replacement before cloning any of them. Missing
// bindings leave both budgets intact so an affine inverse can still be tried.
fn map_with_budget<'a>(
    predicate: &Expr,
    replacement: impl Fn(&Expr) -> Option<&'a Expr>,
    budget: &mut usize,
    max_bytes: &mut usize,
) -> Option<Expr> {
    let mut nodes = usize::from(*budget < MAX_SUBSTITUTED_PREDICATE_NODES);
    let mut bytes = nodes * size_of::<Expr>();
    let stopped = charge_expr(
        predicate,
        Some(&replacement),
        &mut nodes,
        &mut bytes,
        *budget,
        *max_bytes,
    );
    if bytes > *max_bytes {
        *max_bytes = 0;
        return None;
    }
    if stopped {
        return None;
    }
    #[cfg(feature = "test-utils")]
    TEST_SUBSTITUTED_BYTES.set(TEST_SUBSTITUTED_BYTES.get() + bytes);
    let mapped = map_columns(predicate, |e| replacement(e).cloned())?;
    *budget -= nodes;
    *max_bytes -= bytes;
    Some(mapped)
}

#[stacksafe::stacksafe]
pub(crate) fn existing_filter_nodes(mut plan: &LogicalPlan) -> usize {
    let mut total = 0usize;
    loop {
        match plan {
            LogicalPlan::Project { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Window { input, .. }
            | LogicalPlan::Unnest { input, .. }
            | LogicalPlan::WithCtes { body: input, .. } => plan = input,
            LogicalPlan::Aggregate {
                input,
                default_groups,
                group_exprs,
                ..
            } if default_groups.is_empty() && !group_exprs.is_empty() => plan = input,
            LogicalPlan::Filter { input, predicate } => {
                if total > 0 {
                    total += 1;
                }
                let mut bytes = 0usize;
                charge_expr(
                    predicate,
                    None,
                    &mut total,
                    &mut bytes,
                    MAX_SUBSTITUTED_PREDICATE_NODES,
                    usize::MAX,
                );
                if total >= MAX_SUBSTITUTED_PREDICATE_NODES {
                    return MAX_SUBSTITUTED_PREDICATE_NODES;
                }
                plan = input;
            }
            LogicalPlan::Union { inputs, .. } => {
                let branch_max = inputs.iter().map(existing_filter_nodes).max().unwrap_or(0);
                if total > 0 && branch_max > 0 {
                    total += 1;
                }
                return total
                    .saturating_add(branch_max)
                    .min(MAX_SUBSTITUTED_PREDICATE_NODES);
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                ..
            } => {
                if !kind.is_asof()
                    && let Some(cond) = condition
                {
                    if total > 0 {
                        total += 1;
                    }
                    let mut bytes = 0usize;
                    charge_expr(
                        cond,
                        None,
                        &mut total,
                        &mut bytes,
                        MAX_SUBSTITUTED_PREDICATE_NODES,
                        usize::MAX,
                    );
                    if total >= MAX_SUBSTITUTED_PREDICATE_NODES {
                        return MAX_SUBSTITUTED_PREDICATE_NODES;
                    }
                }
                let branch_max = existing_filter_nodes(left).max(existing_filter_nodes(right));
                if total > 0 && branch_max > 0 {
                    total += 1;
                }
                return total
                    .saturating_add(branch_max)
                    .min(MAX_SUBSTITUTED_PREDICATE_NODES);
            }
            _ => return total,
        }
    }
}

/// Returns whether every field's `ColumnId` (or name when unbound) resolves back
/// to its own slot in O(W) time, including mixed-identity collisions (`x#17`
/// followed by ID-less `x`).
pub(crate) fn schema_has_unique_legacy_keys(schema: &Schema) -> bool {
    let mut seen_ids = HashSet::with_capacity(schema.len());
    let mut seen_names = HashSet::with_capacity(schema.len());
    for field in &schema.fields {
        if field.id.is_bound() {
            if !seen_ids.insert(field.id) {
                return false;
            }
        } else if seen_names.contains(field.name.as_str()) {
            return false;
        }
        seen_names.insert(field.name.as_str());
    }
    true
}

/// Returns slot indices whose `ColumnId` collides with another field (duplicate
/// `ColumnId`, or an unbound field shadowed by an earlier field of the same name),
/// in O(W) time.
pub(crate) fn schema_legacy_key_collisions(schema: &Schema) -> HashSet<usize> {
    let mut first_key: HashMap<ColumnId, usize> = HashMap::with_capacity(schema.len());
    let mut seen_names: HashSet<&str> = HashSet::with_capacity(schema.len());
    let mut collisions = HashSet::new();
    for (i, field) in schema.fields.iter().enumerate() {
        let id = field.column_id();
        if id.is_bound() {
            if let Some(&prev) = first_key.get(&id) {
                collisions.insert(prev);
                collisions.insert(i);
            } else {
                first_key.insert(id, i);
            }
        } else if seen_names.contains(field.name.as_str()) {
            collisions.insert(i);
        }
        seen_names.insert(field.name.as_str());
    }
    collisions
}

pub(crate) fn conjuncts_need_new_key_proof<E: std::borrow::Borrow<Expr>>(
    conjuncts: &[E],
    schema: &Schema,
    collisions: &HashSet<usize>,
) -> bool {
    conjuncts.iter().any(|c| {
        c.borrow().any_expr(&mut |e| {
            matches!(e, Expr::Column { .. })
                && slot(e, schema).is_some_and(|i| {
                    let fid = schema.field(i).column_id();
                    !fid.is_bound() || column_id(e) != Some(fid) || collisions.contains(&i)
                })
        })
    })
}

pub(crate) fn legacy_key_sets<'a>(
    cache: &'a mut Option<(HashSet<ColumnId>, HashSet<ColumnId>)>,
    columns: &JoinColumns,
) -> &'a (HashSet<ColumnId>, HashSet<ColumnId>) {
    cache.get_or_insert_with(|| {
        (
            columns
                .left_schema
                .fields
                .iter()
                .map(goose_ir::Field::column_id)
                .filter(|id| id.is_bound())
                .collect(),
            columns
                .right_schema
                .fields
                .iter()
                .map(goose_ir::Field::column_id)
                .filter(|id| id.is_bound())
                .collect(),
        )
    })
}

pub(crate) struct MappedConjunctOptions<'a> {
    pub(crate) coarse: Option<&'a [bool]>,
    pub(crate) exact_keys_only: bool,
    pub(crate) existing_nodes: usize,
}

/// Grouping and expansion require an infallible predicate with at least one
/// input column. Coarse grouping slots also require value equality.
pub(crate) fn split_mapped_conjuncts(
    conjuncts: &[&Expr],
    schema: &Schema,
    child: &LogicalPlan,
    slots: &[Option<&Expr>],
    options: MappedConjunctOptions<'_>,
    mut inverse: impl FnMut(&Expr) -> Option<Expr>,
) -> (Vec<Expr>, Vec<Expr>) {
    let MappedConjunctOptions {
        coarse,
        exact_keys_only,
        existing_nodes,
    } = options;
    let input_schema = child.schema_ref();
    let mut budget = MAX_SUBSTITUTED_PREDICATE_NODES.saturating_sub(existing_nodes);
    let mut bytes = MAX_PROJECTED_PREDICATE_BYTES;
    let output = SchemaSlotIndex::new(schema);
    let replacement = |e: &Expr| {
        let i = output.unique_slot(e)?;
        if exact_keys_only && column_id(e) != Some(schema.field(i).column_id()) {
            return None;
        }
        *slots.get(i)?
    };
    let (push, keep) = split_ordered(conjuncts, schema, |c| {
        if budget == 0 {
            return None;
        }
        if let Some(coarse) = coarse {
            let mut referenced = false;
            let sensitive = c.any_expr(&mut |e| {
                let Some(i) = output.unique_slot(e) else {
                    return false;
                };
                referenced = true;
                coarse.get(i).copied().unwrap_or(false)
            });
            if !referenced
                || !expr_is_infallible(c, Some(schema))
                || (sensitive && !respects_value_equality(c, schema))
            {
                return None;
            }
        }
        let substituted_literal = std::cell::Cell::new(false);
        let tracked_replacement = |e: &Expr| {
            let r = replacement(e)?;
            if crate::verify::is_literal_expr(r) {
                substituted_literal.set(true);
            }
            Some(r)
        };
        if let Some(mapped) = map_with_budget(c, tracked_replacement, &mut budget, &mut bytes)
            && (!substituted_literal.get()
                || crate::verify::expr_preserves_derived_types(&mapped)
                || !crate::verify::expr_preserves_derived_types(c))
        {
            return Some(mapped);
        }
        if budget > 0
            && bytes > 0
            && let Some(inv) = inverse(c)
        {
            let mut nodes = usize::from(budget < MAX_SUBSTITUTED_PREDICATE_NODES);
            let mut cost = 0usize;
            if !charge_expr(&inv, None, &mut nodes, &mut cost, budget, bytes) {
                budget -= nodes;
                bytes -= cost;
                return Some(inv);
            }
        }
        None
    });
    let input = std::cell::LazyCell::new(|| SchemaSlotIndex::new(&input_schema));
    let mut seen = HashSet::with_capacity(push.len());
    let mut deduped = Vec::with_capacity(push.len());
    for expr in push {
        for part in split_conjunction(expr) {
            #[cfg(feature = "test-utils")]
            TEST_MAPPED_PARTS.with(|c| c.set(c.get() + 1));
            if !expr_is_infallible(&part, Some(&input_schema))
                || ExprKey::with_index(&part, &input).is_none_or(|key| seen.insert(key))
            {
                deduped.push(part);
            }
        }
    }
    (deduped, keep)
}

pub(crate) fn branch_column(e: &Expr, schema: &Schema, branch: &Schema) -> Option<Expr> {
    let i = slot(e, schema)?;
    let field = branch.fields.get(i)?;
    if field.data_type != schema.field(i).data_type {
        return None;
    }
    resolved_col_ref(branch, i)
}

/// Whether `e` gives one result for all values that compare equal, such as -0.0
/// and 0.0. Comparisons qualify; casts and arithmetic like `1 / x` do not.
pub(crate) fn respects_value_equality(e: &Expr, schema: &Schema) -> bool {
    let safe = |e: &Expr| respects_value_equality(e, schema);
    match e {
        Expr::Column { .. } | Expr::Literal(_) => true,
        Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        } => safe(expr),
        // Equal numbers convert to equal numbers; text renders -0.0 and 0.0 apart.
        Expr::Cast { expr, data_type } | Expr::TryCast { expr, data_type }
            if data_type.is_numeric() && expr.data_type(schema).is_ok_and(|ty| ty.is_numeric()) =>
        {
            safe(expr)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_distinct_comparison() || op.is_logical() => {
            safe(left) && safe(right)
        }
        Expr::Between {
            expr, low, high, ..
        } => [expr, low, high].into_iter().all(|e| safe(e)),
        Expr::InList { expr, list, .. } => safe(expr) && list.iter().all(safe),
        _ => false,
    }
}

/// A searched CASE only evaluates a division on rows satisfying its guard.
/// The guard must exclude zero for the very slot used as the divisor.
fn guarded_division(guard: &Expr, result: &Expr, schema: &Schema) -> bool {
    let Expr::BinaryExpr {
        left,
        op: BinaryOp::Div,
        right,
        data_type: DataType::Float64,
    } = result
    else {
        return false;
    };
    expr_is_infallible(left, Some(schema))
        && left.data_type(schema).is_ok_and(|ty| ty.is_numeric())
        && ProvenDomain::from_predicate(guard, schema).is_some_and(|(i, domain)| {
            slot(right, schema) == Some(i)
                && matches!(domain.to_numeric_bound(),
                    Some(goose_ir::properties::NumericBound::Integer(lo, hi)) if lo > 0 || hi < 0)
        })
}

/// Stack-safe totality check for filter ordering, including guarded division.
#[stacksafe::stacksafe]
pub(crate) fn expr_is_total_for_filter(expr: &Expr, schema: &Schema) -> bool {
    let untyped_null = |e: &Expr| matches!(e, Expr::Literal(ScalarValue::Null(DataType::Null)));
    let expr_ty = |e: &Expr| {
        let t = e.get_type();
        if t == DataType::Null || matches!(e, Expr::Column { .. }) {
            e.data_type(schema).unwrap_or(DataType::Null)
        } else {
            t
        }
    };
    match expr {
        Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        } => expr_is_total_for_filter(expr, schema),
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_logical() => {
            let (a, b) = (expr_ty(left), expr_ty(right));
            (a == DataType::Boolean || untyped_null(left))
                && (b == DataType::Boolean || untyped_null(right))
                && expr_is_total_for_filter(left, schema)
                && expr_is_total_for_filter(right, schema)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_distinct_comparison() => {
            let (a, b) = (expr_ty(left), expr_ty(right));
            (a == b
                || (a.is_numeric() && b.is_numeric())
                || untyped_null(left)
                || untyped_null(right))
                && expr_is_total_for_filter(left, schema)
                && expr_is_total_for_filter(right, schema)
        }
        Expr::Case {
            operand,
            when_then,
            else_expr: Some(else_expr),
            data_type,
        } if operand
            .as_deref()
            .is_none_or(|t| expr_is_infallible(t, Some(schema)))
            && when_then.iter().all(|(w, t)| {
                expr_is_infallible(w, Some(schema))
                    && (expr_is_infallible(t, Some(schema))
                        || (operand.is_none()
                            && *data_type == DataType::Float64
                            && guarded_division(w, t, schema)))
            }) =>
        {
            if expr_is_infallible(else_expr, Some(schema)) {
                return true;
            }
            let is_zero = |e: &Expr| {
                matches!(
                    e,
                    Expr::Literal(v)
                        if v.as_integer() == Some(0)
                            || matches!(v, ScalarValue::Float32(0.0) | ScalarValue::Float64(0.0))
                )
            };
            let Expr::BinaryExpr {
                left,
                op: BinaryOp::Div,
                right,
                ..
            } = &**else_expr
            else {
                return false;
            };
            if !expr_is_infallible(left, Some(schema))
                || !left.data_type(schema).is_ok_and(|dt| dt.is_float())
                || !right.data_type(schema).is_ok_and(|dt| dt.is_float())
            {
                return false;
            }
            let Some(denom) = ExprKey::new(right, schema) else {
                return false;
            };
            let matches_denom = |e: &Expr| ExprKey::new(e, schema).as_ref() == Some(&denom);
            if let Some(target) = operand.as_deref() {
                matches_denom(target) && when_then.iter().any(|(w, _)| is_zero(w))
            } else {
                when_then.iter().any(|(w, _)| {
                    matches!(
                        w,
                        Expr::BinaryExpr {
                            left: wl,
                            op: BinaryOp::Eq,
                            right: wr,
                            ..
                        } if (matches_denom(wl) && is_zero(wr))
                            || (matches_denom(wr) && is_zero(wl))
                    )
                })
            }
        }
        _ => expr_is_infallible(expr, Some(schema)),
    }
}

/// Splits conjuncts into those `movable` below a node and those kept above it. AND
/// evaluates a conjunct only where every earlier one is not FALSE, so a conjunct that
/// can fail moves only while no earlier conjunct stays behind. Subqueries and outer
/// references always stay above.
pub(crate) fn split_ordered(
    conjuncts: &[&Expr],
    schema: &goose_ir::Schema,
    mut map_movable: impl FnMut(&Expr) -> Option<Expr>,
) -> (Vec<Expr>, Vec<Expr>) {
    let mut push = Vec::new();
    let mut keep_refs: Vec<&Expr> = Vec::new();
    let mut saw_fallible_keep = false;
    for &c in conjuncts {
        if !saw_fallible_keep
            && !expr_has_subquery_or_outer(c)
            && (keep_refs.is_empty() || goose_function::expr_is_infallible(c, Some(schema)))
            && let Some(moved) = map_movable(c)
        {
            push.push(moved);
        } else {
            saw_fallible_keep |= !expr_is_total_for_filter(c, schema);
            keep_refs.push(c);
        }
    }
    let keep = if push.is_empty() {
        Vec::new()
    } else {
        keep_refs.into_iter().cloned().collect()
    };
    (push, keep)
}

pub(crate) fn rejected_constants<'a, E: std::borrow::Borrow<Expr>>(
    conjuncts: &'a [E],
    schema: &'a Schema,
) -> impl Fn(usize, &ScalarValue) -> bool + 'a {
    let domains: Vec<_> = conjuncts
        .iter()
        .filter_map(|c| ProvenDomain::from_predicate(c.borrow(), schema))
        .collect();
    move |i, v| {
        domains.iter().any(|(slot, d)| {
            if *slot != i {
                return false;
            }
            let expected = &schema.field(i).data_type;
            if v.data_type() != *expected {
                return false;
            }
            if v.is_null() {
                return !d.may_be_null();
            }
            if matches!(v, ScalarValue::Float32(x) if x.is_nan())
                || matches!(v, ScalarValue::Float64(x) if x.is_nan())
            {
                return !d.may_be_nan();
            }
            let Some(point) = goose_ir::domain::ValueRange::point(v.clone())
                .and_then(|r| {
                    goose_ir::domain::ValueDomain::try_from_parts(
                        v.data_type(),
                        vec![r],
                        false,
                        false,
                    )
                    .ok()
                })
                .map(ProvenDomain::new)
            else {
                return false;
            };
            point.intersect(d).is_empty()
        })
    }
}

pub(crate) fn unnest_arg_is_safe_array(expr: &Expr, schema: &Schema) -> bool {
    let safe_literal = |v: &ScalarValue| {
        v.is_null()
            || matches!(v, ScalarValue::Variant(val)
            if matches!(val.as_ref(), VariantRef::JsonNull | VariantRef::Array(_)))
    };
    match expr {
        Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::MakeArray,
            args,
            ..
        } => {
            args.len() <= 1024
                && args.iter().all(|a| {
                    expr_is_infallible(a, Some(schema))
                        && a.data_type(schema).is_ok_and(|dt| {
                            !matches!(dt, DataType::Utf8 | DataType::Binary | DataType::Variant)
                        })
                })
        }
        Expr::Literal(v) => safe_literal(v),
        inner => crate::rules::constant_folding::fold_expr(inner.clone(), schema)
            .is_ok_and(|folded| matches!(&folded.data, Expr::Literal(v) if safe_literal(v))),
    }
}

pub(crate) fn window_exprs_are_infallible(windows: &[WindowExpr], schema: &Schema) -> bool {
    windows.iter().all(|w| {
        matches!(
            w.func,
            WindowFunc::RowNumber
                | WindowFunc::Rank
                | WindowFunc::DenseRank
                | WindowFunc::Count
                | WindowFunc::Min
                | WindowFunc::Max
                | WindowFunc::FirstValue
                | WindowFunc::LastValue
        ) && w
            .partition_by
            .iter()
            .chain(&w.args)
            .chain(w.order_by.iter().map(|s| &s.expr))
            .chain(w.filter.as_deref())
            .all(|e| {
                // Every signed microsecond timestamp fits in an i32 count of days.
                expr_is_infallible(e, Some(schema))
                    || matches!(e,
                        Expr::Cast {expr, data_type: DataType::Date32}
                        if expr.data_type(schema).ok() == Some(DataType::TimestampMicros)
                        && expr_is_infallible(expr, Some(schema)))
            })
    })
}

pub(crate) fn aggr_exprs_safe_for_pushdown(
    exprs: &[Expr],
    input: &LogicalPlan,
    schema: &Schema,
    output: &Schema,
    group_len: usize,
) -> bool {
    let mut max_rows = None;
    exprs.iter().enumerate().all(|(i, e)| {
        let Expr::Aggregate {
            func,
            args,
            filter,
            order_by,
            ..
        } = e
        else {
            return false;
        };
        if !args
            .iter()
            .chain(filter.as_deref())
            .chain(order_by.iter().map(|s| &s.expr))
            .all(|e| expr_is_infallible(e, Some(schema)))
        {
            return false;
        }
        match func {
            AggFunc::Count
            | AggFunc::Min
            | AggFunc::Max
            | AggFunc::AnyValue
            | AggFunc::BoolAnd
            | AggFunc::BoolOr
            | AggFunc::ArgMin
            | AggFunc::ArgMax => true,
            AggFunc::Sum | AggFunc::Avg => {
                let (Some(arg), Some(out)) = (
                    args.first().and_then(|a| a.data_type(schema).ok()),
                    output.fields.get(group_len + i),
                ) else {
                    return false;
                };
                arg.is_float()
                    || out.data_type.is_float()
                    || max_rows
                        .get_or_insert_with(|| LogicalProperties::derive(input).max_rows)
                        .is_some_and(|rows| sum_bound(&arg, &out.data_type, rows as u64).is_some())
            }
            _ => false,
        }
    })
}

/// Returns whether `expr` has non-volatile evaluation semantics.
pub(crate) fn expr_is_non_volatile(expr: &Expr) -> bool {
    expr.intrinsic_properties().volatility != Volatility::Volatile
}

/// Returns whether every expression in a `Project` is non-volatile so a filter
/// above it cannot alter how many times volatile calls execute.
pub(crate) fn project_exprs_non_volatile(exprs: &[Expr]) -> bool {
    exprs.iter().all(expr_is_non_volatile)
}

fn project_exprs_infallible(
    exprs: &[Expr],
    schema: &Schema,
    props: Option<&LogicalProperties>,
) -> bool {
    exprs.iter().all(|e| {
        expr_is_infallible(e, Some(schema))
            || props.is_some_and(|p| {
                expr_proven_numeric_bound(e, schema, p, false).is_some()
                    || offset::date_offset(e, schema, p).is_some()
            })
    })
}

pub(crate) fn project_siblings_infallible(
    exprs: &[Expr],
    schema: &Schema,
    props: &LogicalProperties,
) -> bool {
    project_exprs_infallible(exprs, schema, Some(props))
}

/// Single SSOT predicate for whether all sibling expressions of a `Project` may
/// be skipped when a filter crosses the projection: every expression must be
/// both infallible and non-volatile.
pub(crate) fn project_siblings_crossable(
    exprs: &[Expr],
    schema: &Schema,
    props: Option<&LogicalProperties>,
) -> bool {
    project_exprs_non_volatile(exprs) && project_exprs_infallible(exprs, schema, props)
}

impl PartitionKeys {
    pub fn new(keys: &[Expr], schema: &Schema) -> Self {
        let mut result = Self::default();
        for raw in keys {
            let e = raw;
            if let Some(key) = column_id(e) {
                if let Some(i) = slot(e, schema) {
                    let legacy = result.columns.entry(i).or_default();
                    if matches!(raw, Expr::Column { .. }) {
                        legacy.insert(key);
                    }
                }
            } else if let Some(key) = ExprKey::new(e, schema) {
                let mut nodes = 0;
                e.any_expr(&mut |_| {
                    nodes += 1;
                    false
                });
                result.shapes.insert((std::mem::discriminant(e), nodes));
                result.expressions.insert(key);
            }
        }
        result
    }
}

/// Store subtree sizes in the same preorder used by the top-down replacement
/// walk. Replacing a partition expression skips its entire subtree.
#[stacksafe::stacksafe]
fn subtree_sizes(e: &Expr, sizes: &mut Vec<usize>) {
    let start = sizes.len();
    sizes.push(0);
    e.any_child(|child| {
        subtree_sizes(child, sizes);
        false
    });
    sizes[start] = sizes.len() - start;
}

pub(crate) fn partition_filter(
    c: &Expr,
    schema: &Schema,
    child_schema: &Schema,
    partitions: &[PartitionKeys],
    mut child_infallible: impl FnMut() -> bool,
) -> bool {
    if partitions.is_empty() || expr_has_subquery_or_outer(c) {
        return false;
    }
    // Every column referenced by `c` must resolve unambiguously to a window input slot
    // (never to a window output column that shares an input column's display name).
    let child_len = child_schema.len();
    let mut only_input_cols = true;
    c.any_expr(&mut |node| {
        if matches!(node, Expr::Column { .. }) {
            let ok = crate::support::bindings::slot(node, schema).is_some_and(|i| {
                i < child_len && crate::support::bindings::slot(node, child_schema) == Some(i)
            });
            if !ok {
                only_input_cols = false;
                return true;
            }
        }
        false
    });
    if !only_input_cols {
        return false;
    }
    // Treat a complete partition expression as one typed input. No other column may remain.
    let mut placeholders = Schema::empty();
    let mut covered = true;
    let mut coarse = false;
    let mut needs_proof = false;
    let mut sizes = Vec::new();
    if partitions.iter().all(|keys| !keys.expressions.is_empty()) {
        subtree_sizes(c, &mut sizes);
    }
    let mut cursor = 0;
    let check = goose_ir::transform_expr_down_infallible(c.clone(), &mut |e| {
        let size = sizes.get(cursor).copied().unwrap_or(1);
        cursor += 1;
        #[cfg(feature = "test-utils")]
        TEST_PARTITION_PROBES.set(TEST_PARTITION_PROBES.get() + 1);
        let matched = if let Some(key) = column_id(&e) {
            slot(&e, child_schema).is_some_and(|i| {
                partitions.iter().all(|keys| {
                    keys.columns.get(&i).is_some_and(|legacy| {
                        needs_proof |= !legacy.contains(&key);
                        true
                    })
                })
            })
        } else if !sizes.is_empty() && !matches!(&e, Expr::Literal(_)) {
            let nodes = size;
            let shape = (std::mem::discriminant(&e), nodes);
            partitions.iter().all(|keys| keys.shapes.contains(&shape)) && {
                #[cfg(feature = "test-utils")]
                TEST_PARTITION_KEY_NODES.set(TEST_PARTITION_KEY_NODES.get() + nodes);
                ExprKey::new(&e, child_schema).is_some_and(|key| {
                    partitions
                        .iter()
                        .all(|keys| keys.expressions.contains(&key))
                })
            }
        } else {
            false
        };
        if matched {
            let Ok(dt) = e.data_type(child_schema) else {
                covered = false;
                return Transformed::no(e);
            };
            cursor += size - 1;
            needs_proof |= !matches!(e, Expr::Column { .. });
            coarse |= !is_substitutable_eq_type(&dt);
            let field = goose_ir::Field::new(placeholders.len().to_string(), dt, true);
            let key = col_ref(&field);
            placeholders.fields.push(field);
            return Transformed::yes(key);
        }
        covered &= !matches!(e, Expr::Column { .. });
        Transformed::no(e)
    })
    .data;
    covered
        && !placeholders.is_empty()
        && (!needs_proof || child_infallible())
        && expr_is_infallible(&check, Some(&placeholders))
        && (!coarse || respects_value_equality(&check, &placeholders))
}
