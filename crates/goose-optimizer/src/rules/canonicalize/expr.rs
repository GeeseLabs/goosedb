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

use std::cell::OnceCell;
use std::cmp::Ordering;
use std::collections::HashSet;

use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::binary;
use goose_ir::lit;
use goose_ir::properties::NumericBound;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::expr_numeric_bound;

use crate::rules::predicate_pushdown;
use crate::support::bindings::ExprKey;
use crate::support::bindings::is_small_literal;
use crate::support::bindings::same_physical_expr;
use crate::support::bindings::slot;
use crate::support::bindings::total;
use crate::support::disjunction;

#[derive(Clone, Copy)]
pub(crate) enum SlotIndexRef<'a, 'b, 'c> {
    Eager(&'b SchemaSlotIndex<'c>),
    Lazy(&'b OnceCell<SchemaSlotIndex<'a>>),
}

#[cfg(feature = "test-utils")]
pub(crate) fn canonicalize_expr(
    expr: Expr,
    schema: &Schema,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> Result<Transformed<Expr>, IrError> {
    let index_cell = OnceCell::new();
    canonicalize_expr_with_lazy_index(expr, schema, &index_cell, col_bounds)
}

pub(crate) fn canonicalize_expr_with_index(
    expr: Expr,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> Result<Transformed<Expr>, IrError> {
    canonicalize_expr_with_ref(expr, schema, SlotIndexRef::Eager(index), col_bounds)
}

pub(crate) fn canonicalize_expr_with_lazy_index<'a>(
    expr: Expr,
    schema: &'a Schema,
    index_cell: &OnceCell<SchemaSlotIndex<'a>>,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> Result<Transformed<Expr>, IrError> {
    canonicalize_expr_with_ref(expr, schema, SlotIndexRef::Lazy(index_cell), col_bounds)
}

fn canonicalize_expr_with_ref<'a, 'b, 'c>(
    expr: Expr,
    schema: &'a Schema,
    index_ref: SlotIndexRef<'a, 'b, 'c>,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> Result<Transformed<Expr>, IrError> {
    let mut changed = false;
    let mut cur = expr;

    for _ in 0..4 {
        let pass = canonicalize_expr_walk(cur, schema, index_ref, col_bounds)?;
        cur = pass.data;
        changed |= pass.transformed;

        if !contains_or(&cur) {
            break;
        }
        let folded = disjunction::fold_equalities(cur, schema);
        let factored = predicate_pushdown::factor_predicate(folded.data, Some(schema));
        let post_changed = folded.transformed || factored.transformed;
        cur = factored.data;
        changed |= post_changed;
        if !post_changed {
            break;
        }
    }

    Ok(Transformed {
        data: cur,
        transformed: changed,
    })
}

fn contains_or(expr: &Expr) -> bool {
    expr.any_expr(&mut |e| {
        matches!(
            e,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        )
    })
}

#[stacksafe::stacksafe]
fn canonicalize_expr_walk<'a, 'b, 'c>(
    expr: Expr,
    schema: &'a Schema,
    index_ref: SlotIndexRef<'a, 'b, 'c>,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> Result<Transformed<Expr>, IrError> {
    if matches!(&expr, Expr::Column { .. } | Expr::Literal(_)) {
        return Ok(Transformed::no(expr));
    }
    // Handle an entire AND / OR chain in one flat O(K log K) pass rather than
    // re-flattening and re-sorting at every internal spine node.
    if let Expr::BinaryExpr {
        op: logical_op @ (BinaryOp::And | BinaryOp::Or),
        ..
    } = &expr
    {
        let logical_op = *logical_op;
        let was_left_assoc = is_left_associative_chain(&expr, logical_op);
        let mut raw_terms = Vec::new();
        flatten_logical_op(expr, logical_op, &mut raw_terms);
        let mut terms = Vec::with_capacity(raw_terms.len());
        let mut child_changed = false;
        for term in raw_terms {
            let res = canonicalize_expr_walk(term, schema, index_ref, col_bounds)?;
            child_changed |= res.transformed;
            flatten_logical_op(res.data, logical_op, &mut terms);
        }
        let list_changed = canonicalize_conjunct_list_lazy(&mut terms, schema, index_ref);
        let rebuilt = terms
            .into_iter()
            .reduce(|acc, rhs| binary(acc, logical_op, rhs))
            .expect("logical chain is non-empty");
        return Ok(Transformed {
            data: rebuilt,
            transformed: !was_left_assoc || child_changed || list_changed,
        });
    }

    let mapped = goose_ir::try_map_expr_children(expr, |child| {
        canonicalize_expr_walk(child, schema, index_ref, col_bounds)
    })?;
    let mut node = mapped.data;
    let mut node_changed = mapped.transformed;

    match &mut node {
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            if normalize_binary_orientation(left, op, right, schema, index_ref) {
                node_changed = true;
            }
            if matches!(*op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul)
                && let Some(folded) =
                    fold_bounded_linear_arith(left, *op, right, data_type, schema, col_bounds)
            {
                return Ok(Transformed::yes(folded));
            }
        }
        Expr::InList {
            expr: target,
            list,
            negated,
        } => {
            if let Some(replacement) = canonicalize_in_list(target, list, *negated, schema) {
                return Ok(Transformed::yes(replacement));
            }
            if normalize_literal_in_list(list) {
                node_changed = true;
            }
            if let Some(replacement) = canonicalize_in_list(target, list, *negated, schema) {
                return Ok(Transformed::yes(replacement));
            }
        }
        Expr::Between {
            expr: target,
            low,
            high,
            negated,
        } => {
            if let Some(replacement) = canonicalize_between(target, low, high, *negated, schema) {
                return Ok(Transformed::yes(replacement));
            }
        }
        _ => {}
    }

    Ok(Transformed {
        data: node,
        transformed: node_changed,
    })
}

fn flip_comparison(op: BinaryOp) -> Option<BinaryOp> {
    op.flip_comparison().or(match op {
        BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => Some(op),
        _ => None,
    })
}

fn is_same_numeric_type(left: &Expr, right: &Expr, schema: &Schema) -> bool {
    match (left.data_type(schema), right.data_type(schema)) {
        (Ok(l), Ok(r)) => l == r && l.is_numeric(),
        _ => false,
    }
}

fn normalize_binary_orientation<'a, 'b, 'c>(
    left: &mut Box<Expr>,
    op: &mut BinaryOp,
    right: &mut Box<Expr>,
    schema: &'a Schema,
    index_ref: SlotIndexRef<'a, 'b, 'c>,
) -> bool {
    if let Some(flipped) = flip_comparison(*op) {
        if matches!(left.as_ref(), Expr::Literal(_)) && !matches!(right.as_ref(), Expr::Literal(_))
        {
            std::mem::swap(left, right);
            *op = flipped;
            return true;
        }
        return false;
    }
    if matches!(*op, BinaryOp::Add | BinaryOp::Mul) && is_same_numeric_type(left, right, schema) {
        // Putting a literal on the right never changes evaluation errors because a
        // literal cannot fail; swapping two non-literals requires both to be safe.
        if matches!(left.as_ref(), Expr::Literal(_)) && !matches!(right.as_ref(), Expr::Literal(_))
        {
            std::mem::swap(left, right);
            return true;
        }
        if !matches!(left.as_ref(), Expr::Literal(_))
            && !matches!(right.as_ref(), Expr::Literal(_))
            && is_reorder_safe(left, schema)
            && is_reorder_safe(right, schema)
            && cmp_expr_lazy(left, right, schema, index_ref) == Ordering::Greater
        {
            std::mem::swap(left, right);
            return true;
        }
    }
    false
}

/// Exact integer value extracted from a non-null integer literal matching `dt`.
fn scalar_to_i128(val: &ScalarValue, dt: &DataType) -> Option<i128> {
    (val.data_type() == *dt).then(|| val.as_integer()).flatten()
}

fn i128_to_scalar(dt: &DataType, value: i128) -> Option<ScalarValue> {
    ScalarValue::from_integer(value, dt).ok()
}

fn exact_int_type(expr: &Expr, schema: &Schema) -> Option<DataType> {
    let dt = expr.data_type(schema).ok()?;
    dt.is_integer().then_some(dt)
}

fn make_typed_binary(left: Expr, op: BinaryOp, right: Expr, data_type: DataType) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
        data_type,
    }
}

fn fold_bounded_linear_arith(
    left: &mut Expr,
    op: BinaryOp,
    right: &Expr,
    data_type: &DataType,
    schema: &Schema,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> Option<Expr> {
    let Expr::Literal(rhs_val) = right else {
        return None;
    };
    // Leave literal arithmetic to ConstantFolding, which verifies the
    // enclosing signature before exposing a literal argument.
    if crate::verify::is_literal_expr(left) {
        return None;
    }
    let dt = exact_int_type(left, schema)?;
    if *data_type != DataType::Null && *data_type != dt {
        return None;
    }
    let c2 = scalar_to_i128(rhs_val, &dt)?;
    let out_ty = data_type.clone();

    // Exact integer identities (never applied to floats, preserving -0.0 / NaN).
    match (op, c2) {
        (BinaryOp::Add | BinaryOp::Sub, 0) | (BinaryOp::Mul, 1) => {
            return Some(left.take());
        }
        _ => {}
    }

    let inner_bounded = inner_arith_bounded(left, schema, col_bounds);
    let Expr::BinaryExpr {
        left: inner_left,
        op: inner_op,
        right: inner_right,
        data_type: inner_ty,
    } = left
    else {
        return None;
    };
    let inner_op = *inner_op;
    let Expr::Literal(lhs_val) = inner_right.as_ref() else {
        return None;
    };
    if crate::verify::is_literal_expr(inner_left)
        || exact_int_type(inner_left, schema).as_ref() != Some(&dt)
    {
        return None;
    }
    if *inner_ty != DataType::Null && *inner_ty != dt {
        return None;
    }
    let c1 = scalar_to_i128(lhs_val, &dt)?;

    match (inner_op, op) {
        (BinaryOp::Add | BinaryOp::Sub, BinaryOp::Add | BinaryOp::Sub) => {
            let d1 = if inner_op == BinaryOp::Add { c1 } else { -c1 };
            let d2 = if op == BinaryOp::Add { c2 } else { -c2 };
            let same_sign = (d1 >= 0 && d2 >= 0) || (d1 <= 0 && d2 <= 0);
            if !same_sign && !inner_bounded {
                return None;
            }
            let combined = d1.checked_add(d2)?;
            if combined == 0 {
                // Only reachable for opposite signs (guarded by inner_bounded above),
                // or d1 == 0 && d2 == 0. Preserves NULL (NULL + 0 == NULL).
                return Some(inner_left.take());
            }
            if combined > 0 {
                let lit_val = i128_to_scalar(&dt, combined)?;
                return Some(make_typed_binary(
                    inner_left.take(),
                    BinaryOp::Add,
                    Expr::Literal(lit_val),
                    out_ty,
                ));
            }
            // Prefer `x - |combined|` when inner was Sub or dt is unsigned; otherwise
            // `x + combined` if representable.
            if (inner_op == BinaryOp::Sub || !dt.is_signed_integer())
                && let Some(pos) = combined.checked_neg().and_then(|v| i128_to_scalar(&dt, v))
            {
                return Some(make_typed_binary(
                    inner_left.take(),
                    BinaryOp::Sub,
                    Expr::Literal(pos),
                    out_ty,
                ));
            }
            if let Some(neg) = i128_to_scalar(&dt, combined) {
                return Some(make_typed_binary(
                    inner_left.take(),
                    BinaryOp::Add,
                    Expr::Literal(neg),
                    out_ty,
                ));
            }
            if let Some(pos) = combined.checked_neg().and_then(|v| i128_to_scalar(&dt, v)) {
                return Some(make_typed_binary(
                    inner_left.take(),
                    BinaryOp::Sub,
                    Expr::Literal(pos),
                    out_ty,
                ));
            }
            None
        }
        (BinaryOp::Mul, BinaryOp::Mul) => {
            // Never fold x * 0 (NULL * 0 is NULL, and a prior overflow on x * c1
            // must not be erased unless inner multiplication is proven bounded).
            if c1 == 0 || c2 == 0 {
                return None;
            }
            let both_pos = c1 > 0 && c2 > 0;
            if !both_pos && !inner_bounded {
                return None;
            }
            let prod = c1.checked_mul(c2)?;
            if prod == 1 {
                return Some(inner_left.take());
            }
            let lit_val = i128_to_scalar(&dt, prod)?;
            Some(make_typed_binary(
                inner_left.take(),
                BinaryOp::Mul,
                Expr::Literal(lit_val),
                out_ty,
            ))
        }
        _ => None,
    }
}

fn inner_arith_bounded(
    inner: &Expr,
    schema: &Schema,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> bool {
    let lookup = |s: usize| col_bounds.and_then(|f| f(s));
    matches!(
        expr_numeric_bound(inner, schema, false, &lookup),
        Some(NumericBound::Integer(..))
    )
}

#[stacksafe::stacksafe]
fn flatten_logical_op(mut expr: Expr, op: BinaryOp, out: &mut Vec<Expr>) {
    if let Expr::BinaryExpr {
        left,
        op: inner_op,
        right,
        ..
    } = &mut expr
        && *inner_op == op
    {
        let l = left.take();
        let r = right.take();
        flatten_logical_op(l, op, out);
        flatten_logical_op(r, op, out);
    } else {
        out.push(expr);
    }
}

fn is_left_associative_chain(expr: &Expr, op: BinaryOp) -> bool {
    match expr {
        Expr::BinaryExpr {
            left,
            op: inner_op,
            right,
            ..
        } if *inner_op == op => {
            !matches!(right.as_ref(), Expr::BinaryExpr { op: rop, .. } if *rop == op)
                && is_left_associative_chain(left, op)
        }
        _ => true,
    }
}

fn columns_match_schema_canonically(expr: &Expr, schema: &Schema) -> bool {
    !expr.any_expr(&mut |e| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = e
        {
            if !id.is_bound() {
                return true;
            }
            let Some(i) = schema.index_of_id(*id) else {
                return true;
            };
            let f = schema.field(i);
            f.name != *name || f.qualifier != *qualifier
        } else {
            false
        }
    })
}

pub(crate) fn canonicalize_conjunct_list_lazy<'a, 'b, 'c>(
    terms: &mut Vec<Expr>,
    schema: &'a Schema,
    index_ref: SlotIndexRef<'a, 'b, 'c>,
) -> bool {
    if terms.len() <= 1 {
        return false;
    }
    // Zero-alloc fast path: if every term is reorder-safe, strictly increasing in canonical
    // order, and uses canonical column identities (so equal positional `ExprKey` implies
    // `Ordering::Equal`), the list is already sorted and duplicate-free.
    let all_safe_strictly_sorted = terms.iter().all(|t| is_reorder_safe(t, schema))
        && terms
            .windows(2)
            .all(|w| cmp_expr_lazy(&w[0], &w[1], schema, index_ref) == Ordering::Less)
        && terms
            .iter()
            .all(|t| columns_match_schema_canonically(t, schema));
    if all_safe_strictly_sorted {
        return false;
    }
    match index_ref {
        SlotIndexRef::Eager(index) => canonicalize_conjunct_list(terms, schema, index),
        SlotIndexRef::Lazy(cell) => {
            let index = cell.get_or_init(|| SchemaSlotIndex::new(schema));
            canonicalize_conjunct_list(terms, schema, index)
        }
    }
}

fn canonicalize_conjunct_list(
    terms: &mut Vec<Expr>,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
) -> bool {
    if terms.len() <= 1 {
        return false;
    }
    let original = terms.clone();
    let mut out: Vec<Expr> = Vec::with_capacity(terms.len());
    let mut seen_keys: HashSet<ExprKey> = HashSet::new();
    let mut seen_fallback: Vec<Expr> = Vec::new();
    let mut run: Vec<Expr> = Vec::new();

    let flush_run = |run: &mut Vec<Expr>,
                     seen_keys: &mut HashSet<ExprKey>,
                     seen_fallback: &mut Vec<Expr>,
                     out: &mut Vec<Expr>| {
        if run.is_empty() {
            return;
        }
        run.sort_by(|a, b| cmp_expr_with_index(a, b, index));
        for item in run.drain(..) {
            if let Some(key) = ExprKey::with_index(&item, index) {
                if !seen_keys.insert(key) {
                    continue;
                }
            } else if seen_fallback
                .iter()
                .any(|prev| same_physical_expr(prev, &item))
            {
                continue;
            } else {
                seen_fallback.push(item.clone());
            }
            out.push(item);
        }
    };

    for item in terms.drain(..) {
        if is_reorder_safe(&item, schema) {
            run.push(item);
        } else {
            flush_run(&mut run, &mut seen_keys, &mut seen_fallback, &mut out);
            out.push(item);
        }
    }
    flush_run(&mut run, &mut seen_keys, &mut seen_fallback, &mut out);
    *terms = out;
    terms.len() != original.len()
        || terms
            .iter()
            .zip(&original)
            .any(|(a, b)| !same_physical_expr(a, b))
}

pub(crate) fn compatible_cmp_types(a: &DataType, b: &DataType) -> bool {
    a == b || (a.is_numeric() && b.is_numeric())
}

fn normalize_literal_in_list(list: &mut Vec<Expr>) -> bool {
    if list.is_empty() || !list.iter().all(|e| matches!(e, Expr::Literal(_))) {
        return false;
    }
    // Zero-alloc fast path: already strictly ordered non-null literals with at most one
    // trailing NULL literal.
    let mut seen_null = false;
    let mut prev_non_null: Option<&ScalarValue> = None;
    let mut already_normalized = true;
    for item in list.iter() {
        let Expr::Literal(val) = item else {
            unreachable!()
        };
        if val.is_null() {
            if seen_null {
                already_normalized = false;
                break;
            }
            seen_null = true;
        } else {
            if seen_null {
                already_normalized = false;
                break;
            }
            if let Some(prev) = prev_non_null {
                let ord = cmp_scalar_exact(prev, val);
                if ord == Ordering::Greater || (prev.data_type() == val.data_type() && prev == val)
                {
                    already_normalized = false;
                    break;
                }
            }
            prev_non_null = Some(val);
        }
    }
    if already_normalized {
        return false;
    }
    let original = list.clone();
    let mut non_nulls: Vec<ScalarValue> = Vec::with_capacity(list.len());
    let mut first_null: Option<ScalarValue> = None;
    for mut item in list.drain(..) {
        let Expr::Literal(val) = &mut item else {
            unreachable!()
        };
        let val = std::mem::replace(val, ScalarValue::Null(DataType::Null));
        if val.is_null() {
            if first_null.is_none() {
                first_null = Some(val);
            }
        } else {
            non_nulls.push(val);
        }
    }
    non_nulls.sort_by(cmp_scalar_exact);
    let mut deduped: Vec<ScalarValue> = Vec::with_capacity(non_nulls.len());
    for val in non_nulls {
        if deduped
            .last()
            .is_some_and(|prev| prev.data_type() == val.data_type() && *prev == val)
        {
            continue;
        }
        deduped.push(val);
    }
    for val in deduped {
        list.push(Expr::Literal(val));
    }
    if let Some(null_val) = first_null {
        list.push(Expr::Literal(null_val));
    }
    list.len() != original.len()
        || list
            .iter()
            .zip(&original)
            .any(|(a, b)| !same_physical_expr(a, b))
}

fn canonicalize_in_list(
    target: &mut Expr,
    list: &[Expr],
    negated: bool,
    schema: &Schema,
) -> Option<Expr> {
    if list.is_empty() {
        return total(target, schema).then(|| lit(negated));
    }
    if list
        .iter()
        .all(|item| matches!(item, Expr::Literal(v) if v.is_null()))
    {
        return total(target, schema).then(|| Expr::Literal(ScalarValue::Null(DataType::Boolean)));
    }
    if let [Expr::Literal(v)] = list
        && !v.is_null()
        && let Ok(target_ty) = target.data_type(schema)
        && compatible_cmp_types(&target_ty, &v.data_type())
    {
        let op = if negated {
            BinaryOp::NotEq
        } else {
            BinaryOp::Eq
        };
        return Some(binary(target.take(), op, Expr::Literal(v.clone())));
    }
    None
}

fn expr_definitely_not_null(expr: &Expr, schema: &Schema) -> bool {
    match expr {
        Expr::Literal(v) => !v.is_null(),
        Expr::Column { .. } => slot(expr, schema).is_some_and(|i| !schema.field(i).nullable),
        _ => false,
    }
}

fn canonicalize_between(
    target: &mut Expr,
    low: &Expr,
    high: &Expr,
    negated: bool,
    schema: &Schema,
) -> Option<Expr> {
    if let (Expr::Literal(tv), Expr::Literal(lo), Expr::Literal(hi)) = (target as &Expr, low, high)
        && is_small_literal(tv)
        && is_small_literal(lo)
        && is_small_literal(hi)
    {
        let node = Expr::Between {
            expr: Box::new(Expr::Literal(tv.clone())),
            low: Box::new(Expr::Literal(lo.clone())),
            high: Box::new(Expr::Literal(hi.clone())),
            negated,
        };
        if let Some(val) = FuncRegistry::get()
            .eval_constant_expr(&node)
            .filter(is_small_literal)
        {
            return Some(Expr::Literal(val));
        }
    }
    let (Expr::Literal(lo), Expr::Literal(hi)) = (low, high) else {
        return None;
    };
    if lo.is_null() || hi.is_null() {
        return None;
    }
    let target_ty = target.data_type(schema).ok()?;
    if !compatible_cmp_types(&target_ty, &lo.data_type())
        || !compatible_cmp_types(&target_ty, &hi.data_type())
    {
        return None;
    }
    if same_physical_expr(low, high) {
        let op = if negated {
            BinaryOp::NotEq
        } else {
            BinaryOp::Eq
        };
        return Some(binary(target.take(), op, low.clone()));
    }
    if lo.data_type() == hi.data_type()
        && lo > hi
        && total(target, schema)
        && expr_definitely_not_null(target, schema)
    {
        return Some(lit(negated));
    }
    None
}

/// Whether `expr` can safely be reordered or deduplicated within an associative/
/// commutative chain without changing short-circuit error, volatility, or subquery semantics.
pub(crate) fn is_reorder_safe(expr: &Expr, schema: &Schema) -> bool {
    goose_function::expr_properties(expr, Some(schema)).can_reorder()
}

fn cmp_scalar_exact(a: &ScalarValue, b: &ScalarValue) -> Ordering {
    a.cmp(b).then_with(|| match (a, b) {
        (ScalarValue::Float32(x), ScalarValue::Float32(y)) => x.to_bits().cmp(&y.to_bits()),
        (ScalarValue::Float64(x), ScalarValue::Float64(y)) => x.to_bits().cmp(&y.to_bits()),
        (ScalarValue::Decimal128(va, pa, sa), ScalarValue::Decimal128(vb, pb, sb)) => {
            (pa, sa, va).cmp(&(pb, sb, vb))
        }
        _ => Ordering::Equal,
    })
}

fn expr_kind_rank(e: &Expr) -> u8 {
    match e {
        Expr::Column { .. } => 0,
        Expr::OuterColumn { .. } => 1,
        Expr::BinaryExpr { .. } => 2,
        Expr::UnaryExpr { .. } => 3,
        Expr::IsNull(_) => 4,
        Expr::IsNotNull(_) => 5,
        Expr::Between { .. } => 6,
        Expr::InList { .. } => 7,
        Expr::Cast { .. } => 8,
        Expr::TryCast { .. } => 9,
        Expr::Try(_) => 10,
        Expr::Case { .. } => 11,
        Expr::ScalarFunction { .. } => 12,
        Expr::Aggregate { .. } => 13,
        Expr::ScalarSubquery(_) => 14,
        Expr::Exists { .. } => 15,
        Expr::InSubquery { .. } => 16,
        Expr::Literal(_) => 17,
        Expr::ExternalScalar { .. } => 18,
    }
}

fn cmp_expr_slices_by(
    a: &[Expr],
    b: &[Expr],
    slot_of: &impl Fn(&Expr) -> Option<usize>,
) -> Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        let ord = cmp_expr_by(x, y, slot_of);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

fn cmp_opt_expr_by(
    a: Option<&Expr>,
    b: Option<&Expr>,
    slot_of: &impl Fn(&Expr) -> Option<usize>,
) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(x), Some(y)) => cmp_expr_by(x, y, slot_of),
    }
}

/// Total, deterministic structural ordering on expressions against `schema`,
/// completely independent of process-global `ColumnId` allocation.
#[cfg(feature = "test-utils")]
pub(crate) fn cmp_expr_canonical(a: &Expr, b: &Expr, schema: &Schema) -> Ordering {
    let index = SchemaSlotIndex::new(schema);
    cmp_expr_with_index(a, b, &index)
}

fn cmp_expr_lazy<'a, 'b, 'c>(
    a: &Expr,
    b: &Expr,
    schema: &'a Schema,
    index_ref: SlotIndexRef<'a, 'b, 'c>,
) -> Ordering {
    match index_ref {
        SlotIndexRef::Eager(index) => cmp_expr_by(a, b, &|e| index.unique_slot(e)),
        SlotIndexRef::Lazy(cell) => cmp_expr_by(a, b, &|e| {
            cell.get_or_init(|| SchemaSlotIndex::new(schema))
                .unique_slot(e)
        }),
    }
}

pub(crate) fn cmp_expr_with_index(a: &Expr, b: &Expr, index: &SchemaSlotIndex<'_>) -> Ordering {
    cmp_expr_by(a, b, &|e| index.unique_slot(e))
}

#[stacksafe::stacksafe]
fn cmp_expr_by(a: &Expr, b: &Expr, slot_of: &impl Fn(&Expr) -> Option<usize>) -> Ordering {
    let ord = expr_kind_rank(a).cmp(&expr_kind_rank(b));
    if ord != Ordering::Equal {
        return ord;
    }
    match (a, b) {
        (
            Expr::Column {
                qualifier: qa,
                name: na,
                data_type: ta,
                ..
            },
            Expr::Column {
                qualifier: qb,
                name: nb,
                data_type: tb,
                ..
            },
        ) => {
            // Order by column identity `(name, qualifier, data_type)` before schema slot
            // so canonical expression order stays invariant across `JoinReorder` input swaps
            // and `ProjectionPruning` column drops, using slot only to break ties.
            na.cmp(nb)
                .then_with(|| qa.cmp(qb))
                .then_with(|| ta.cmp(tb))
                .then_with(|| slot_of(a).cmp(&slot_of(b)))
        }
        (
            Expr::OuterColumn {
                depth: da,
                qualifier: qa,
                name: na,
                data_type: ta,
                nullable: nla,
                ..
            },
            Expr::OuterColumn {
                depth: db,
                qualifier: qb,
                name: nb,
                data_type: tb,
                nullable: nlb,
                ..
            },
        ) => (da, na, qa, ta, nla).cmp(&(db, nb, qb, tb, nlb)),
        (Expr::Literal(va), Expr::Literal(vb)) => cmp_scalar_exact(va, vb),
        (
            Expr::BinaryExpr {
                left: la,
                op: oa,
                right: ra,
                data_type: ta,
            },
            Expr::BinaryExpr {
                left: lb,
                op: ob,
                right: rb,
                data_type: tb,
            },
        ) => cmp_expr_by(la, lb, slot_of)
            .then_with(|| binary_op_rank(*oa).cmp(&binary_op_rank(*ob)))
            .then_with(|| cmp_expr_by(ra, rb, slot_of))
            .then_with(|| ta.cmp(tb)),
        (
            Expr::UnaryExpr {
                op: oa,
                expr: ea,
                data_type: ta,
            },
            Expr::UnaryExpr {
                op: ob,
                expr: eb,
                data_type: tb,
            },
        ) => unary_op_rank(*oa)
            .cmp(&unary_op_rank(*ob))
            .then_with(|| cmp_expr_by(ea, eb, slot_of))
            .then_with(|| ta.cmp(tb)),
        (Expr::IsNull(ea), Expr::IsNull(eb))
        | (Expr::IsNotNull(ea), Expr::IsNotNull(eb))
        | (Expr::Try(ea), Expr::Try(eb)) => cmp_expr_by(ea, eb, slot_of),
        (
            Expr::Between {
                expr: ea,
                low: la,
                high: ha,
                negated: na,
            },
            Expr::Between {
                expr: eb,
                low: lb,
                high: hb,
                negated: nb,
            },
        ) => na
            .cmp(nb)
            .then_with(|| cmp_expr_by(ea, eb, slot_of))
            .then_with(|| cmp_expr_by(la, lb, slot_of))
            .then_with(|| cmp_expr_by(ha, hb, slot_of)),
        (
            Expr::InList {
                expr: ea,
                list: la,
                negated: na,
            },
            Expr::InList {
                expr: eb,
                list: lb,
                negated: nb,
            },
        ) => na
            .cmp(nb)
            .then_with(|| cmp_expr_by(ea, eb, slot_of))
            .then_with(|| cmp_expr_slices_by(la, lb, slot_of)),
        (
            Expr::Cast {
                expr: ea,
                data_type: ta,
            },
            Expr::Cast {
                expr: eb,
                data_type: tb,
            },
        )
        | (
            Expr::TryCast {
                expr: ea,
                data_type: ta,
            },
            Expr::TryCast {
                expr: eb,
                data_type: tb,
            },
        ) => ta.cmp(tb).then_with(|| cmp_expr_by(ea, eb, slot_of)),
        (
            Expr::Case {
                operand: oa,
                when_then: wa,
                else_expr: ea,
                data_type: ta,
            },
            Expr::Case {
                operand: ob,
                when_then: wb,
                else_expr: eb,
                data_type: tb,
            },
        ) => ta
            .cmp(tb)
            .then_with(|| cmp_opt_expr_by(oa.as_deref(), ob.as_deref(), slot_of))
            .then_with(|| {
                for ((w1, t1), (w2, t2)) in wa.iter().zip(wb.iter()) {
                    let ord =
                        cmp_expr_by(w1, w2, slot_of).then_with(|| cmp_expr_by(t1, t2, slot_of));
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                wa.len().cmp(&wb.len())
            })
            .then_with(|| cmp_opt_expr_by(ea.as_deref(), eb.as_deref(), slot_of)),
        (Expr::ExternalScalar { udf: a, args: aa }, Expr::ExternalScalar { udf: b, args: ab }) => {
            a.cmp(b).then_with(|| cmp_expr_slices_by(aa, ab, slot_of))
        }
        (
            Expr::ScalarFunction {
                func: fa,
                args: aa,
                data_type: ta,
            },
            Expr::ScalarFunction {
                func: fb,
                args: ab,
                data_type: tb,
            },
        ) => fa
            .name()
            .cmp(fb.name())
            .then_with(|| ta.cmp(tb))
            .then_with(|| cmp_expr_slices_by(aa, ab, slot_of)),
        _ => a.to_string().cmp(&b.to_string()),
    }
}

fn binary_op_rank(op: BinaryOp) -> u8 {
    match op {
        // Order equality first, then lower bounds before upper bounds so intervals
        // stay in natural `(x >= lo) AND (x <= hi)` form, then arithmetic, logical, bitwise.
        BinaryOp::Eq => 0,
        BinaryOp::NotEq => 1,
        BinaryOp::IsNotDistinctFrom => 2,
        BinaryOp::IsDistinctFrom => 3,
        BinaryOp::GtEq => 4,
        BinaryOp::Gt => 5,
        BinaryOp::LtEq => 6,
        BinaryOp::Lt => 7,
        BinaryOp::Add => 8,
        BinaryOp::Sub => 9,
        BinaryOp::Mul => 10,
        BinaryOp::Div => 11,
        BinaryOp::IntDiv => 12,
        BinaryOp::Mod => 13,
        BinaryOp::And => 14,
        BinaryOp::Or => 15,
        BinaryOp::BitAnd => 16,
        BinaryOp::BitOr => 17,
        BinaryOp::BitXor => 18,
        BinaryOp::ShiftLeft => 19,
        BinaryOp::ShiftRight => 20,
    }
}

fn unary_op_rank(op: UnaryOp) -> u8 {
    match op {
        UnaryOp::Not => 0,
        UnaryOp::Neg => 1,
        UnaryOp::BitNot => 2,
    }
}

/// Checks whether a single scalar expression satisfies every context-free
/// canonical-form invariant enforced by [`Canonicalize`], returning a diagnostic
/// reason on the first violation.
pub(crate) fn check_expr_canonical(
    expr: &Expr,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
) -> Option<String> {
    if let Some(reason) = check_expr_canonical_node(expr, schema, index, None) {
        return Some(reason);
    }
    if contains_or(expr) {
        if disjunction::fold_equalities(expr.clone(), schema).transformed {
            return Some(format!("unfolded OR equality chain in expression: {expr}"));
        }
        if predicate_pushdown::factor_predicate(expr.clone(), Some(schema)).transformed {
            return Some(format!("unfactored common conjunct in disjunction: {expr}"));
        }
    }
    None
}

#[stacksafe::stacksafe]
fn check_expr_canonical_node(
    expr: &Expr,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
    parent_logical_op: Option<BinaryOp>,
) -> Option<String> {
    match expr {
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            if flip_comparison(*op).is_some()
                && matches!(left.as_ref(), Expr::Literal(_))
                && !matches!(right.as_ref(), Expr::Literal(_))
            {
                return Some(format!(
                    "literal on LHS of comparison `{op}` (expected constant on RHS): {expr}"
                ));
            }
            if matches!(*op, BinaryOp::Add | BinaryOp::Mul)
                && is_same_numeric_type(left, right, schema)
            {
                if matches!(left.as_ref(), Expr::Literal(_))
                    && !matches!(right.as_ref(), Expr::Literal(_))
                {
                    return Some(format!(
                        "literal on LHS of commutative `{op}` (expected constant on RHS): {expr}"
                    ));
                }
                if !matches!(left.as_ref(), Expr::Literal(_))
                    && !matches!(right.as_ref(), Expr::Literal(_))
                    && is_reorder_safe(left, schema)
                    && is_reorder_safe(right, schema)
                    && cmp_expr_with_index(left, right, index) == Ordering::Greater
                {
                    return Some(format!("out-of-order commutative `{op}` operands: {expr}"));
                }
            }
            if matches!(*op, BinaryOp::And | BinaryOp::Or) {
                if matches!(right.as_ref(), Expr::BinaryExpr { op: rop, .. } if *rop == *op) {
                    return Some(format!(
                        "right-nested `{op}` chain (expected left-associative form): {expr}"
                    ));
                }
                if parent_logical_op != Some(*op) {
                    let mut terms = Vec::new();
                    flatten_logical_op(expr.clone(), *op, &mut terms);
                    let mut normalized = terms.clone();
                    if canonicalize_conjunct_list(&mut normalized, schema, index) {
                        return Some(format!(
                            "non-canonical `{op}` operand ordering or duplicate infallible term: {expr}"
                        ));
                    }
                }
                return check_expr_canonical_node(left, schema, index, Some(*op))
                    .or_else(|| check_expr_canonical_node(right, schema, index, None));
            }
            if matches!(*op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) {
                let mut left_clone = (**left).clone();
                if fold_bounded_linear_arith(&mut left_clone, *op, right, data_type, schema, None)
                    .is_some()
                {
                    return Some(format!(
                        "unfolded exact-integer identity or same-sign linear arithmetic: {expr}"
                    ));
                }
            }
            check_expr_canonical_node(left, schema, index, None)
                .or_else(|| check_expr_canonical_node(right, schema, index, None))
        }
        Expr::InList {
            expr: target,
            list,
            negated,
        } => {
            let mut target_clone = (**target).clone();
            if canonicalize_in_list(&mut target_clone, list, *negated, schema).is_some() {
                return Some(format!("non-canonical IN list (reducible): {expr}"));
            }
            let mut list_clone = list.clone();
            if normalize_literal_in_list(&mut list_clone) {
                return Some(format!("unsorted or duplicate literal IN list: {expr}"));
            }
            check_expr_canonical_node(target, schema, index, None).or_else(|| {
                list.iter()
                    .find_map(|item| check_expr_canonical_node(item, schema, index, None))
            })
        }
        Expr::Between {
            expr: target,
            low,
            high,
            negated,
        } => {
            let mut target_clone = (**target).clone();
            if canonicalize_between(&mut target_clone, low, high, *negated, schema).is_some() {
                return Some(format!("non-canonical BETWEEN (reducible): {expr}"));
            }
            check_expr_canonical_node(target, schema, index, None)
                .or_else(|| check_expr_canonical_node(low, schema, index, None))
                .or_else(|| check_expr_canonical_node(high, schema, index, None))
        }
        Expr::UnaryExpr { expr: inner, .. }
        | Expr::Cast { expr: inner, .. }
        | Expr::TryCast { expr: inner, .. }
        | Expr::Try(inner)
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::InSubquery { expr: inner, .. } => {
            check_expr_canonical_node(inner, schema, index, None)
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => operand
            .as_deref()
            .and_then(|op| check_expr_canonical_node(op, schema, index, None))
            .or_else(|| {
                when_then.iter().find_map(|(w, t)| {
                    check_expr_canonical_node(w, schema, index, None)
                        .or_else(|| check_expr_canonical_node(t, schema, index, None))
                })
            })
            .or_else(|| {
                else_expr
                    .as_deref()
                    .and_then(|e| check_expr_canonical_node(e, schema, index, None))
            }),
        Expr::ExternalScalar { args, .. } | Expr::ScalarFunction { args, .. } => args
            .iter()
            .find_map(|arg| check_expr_canonical_node(arg, schema, index, None)),
        Expr::Aggregate {
            args,
            filter,
            order_by,
            ..
        } => args
            .iter()
            .find_map(|arg| check_expr_canonical_node(arg, schema, index, None))
            .or_else(|| {
                filter
                    .as_deref()
                    .and_then(|f| check_expr_canonical_node(f, schema, index, None))
            })
            .or_else(|| {
                order_by
                    .iter()
                    .find_map(|s| check_expr_canonical_node(&s.expr, schema, index, None))
            }),
        Expr::Column { .. }
        | Expr::OuterColumn { .. }
        | Expr::Literal(_)
        | Expr::ScalarSubquery(_)
        | Expr::Exists { .. } => None,
    }
}
