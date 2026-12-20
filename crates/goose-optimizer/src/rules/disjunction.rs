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
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::split_conjunction;
use goose_ir::stats::disjunction_arms;
pub(crate) use goose_ir::stats::scan_bounds;

use super::bindings::ExprKey;
use super::bindings::column_id;
use super::bindings::slot;
use super::bindings::total;

#[cfg(feature = "test-utils")]
std::thread_local! {
    pub static TEST_FOLD_EXPR_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub static TEST_EQUALITY_KEYS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn side_predicate_by(
    expr: &Expr,
    schema: &Schema,
    mut on_side: impl FnMut(&Expr) -> bool,
) -> Option<Expr> {
    let branches = disjunction_arms(expr);
    let mut projected = Vec::new();
    let mut seen = HashSet::new();
    for arm in branches {
        let conjuncts = split_conjunction(arm.clone())
            .into_iter()
            .filter(|c| total(c, schema) && on_side(c))
            .collect();
        let projection = combine_conjunction(conjuncts)?;
        if seen.insert(ExprKey::new(&projection, schema)?) {
            projected.push(projection);
        }
    }
    projected.into_iter().reduce(Expr::or)
}

/// Projects single-column restrictions present in every arm of `expr` in one pass,
/// stopping if total scanned conjuncts exceed `max_work`.
pub(super) fn column_side_predicates(
    expr: &Expr,
    schema: &Schema,
    use_types: bool,
    max_work: usize,
) -> Vec<Expr> {
    let branches = disjunction_arms(expr);
    if branches.is_empty() {
        return Vec::new();
    }
    let mut work = 0usize;
    let mut candidates: BTreeMap<usize, Vec<Expr>> = BTreeMap::new();
    for (arm_idx, arm) in branches.into_iter().enumerate() {
        let conjuncts = split_conjunction(arm.clone());
        work += conjuncts.len();
        if work > max_work {
            return Vec::new();
        }
        let mut per_key: BTreeMap<usize, Vec<Expr>> = BTreeMap::new();
        for c in conjuncts {
            let Some(key) = super::bindings::single_slot(&c, |e| slot(e, schema)) else {
                continue;
            };
            if arm_idx > 0 && !candidates.contains_key(&key) {
                continue;
            }
            if goose_function::expr_is_infallible(&c, use_types.then_some(schema)) {
                per_key.entry(key).or_default().push(c);
            }
        }
        if arm_idx == 0 {
            for (key, list) in per_key {
                if let Some(proj) = combine_conjunction(list) {
                    candidates.insert(key, vec![proj]);
                }
            }
        } else {
            candidates.retain(|key, arms| {
                let Some(proj) = per_key.remove(key).and_then(combine_conjunction) else {
                    return false;
                };
                if !arms
                    .iter()
                    .any(|p| super::bindings::same_in_schema(p, &proj, schema))
                {
                    arms.push(proj);
                }
                true
            });
        }
        if candidates.is_empty() {
            return Vec::new();
        }
    }
    candidates
        .into_values()
        .filter_map(|arms| arms.into_iter().reduce(Expr::or))
        .collect()
}

fn equality_terms<'a>(arm: &'a Expr, schema: &Schema) -> Option<(&'a Expr, &'a [Expr])> {
    let (key, values) = match arm {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } => match (left.as_ref(), right.as_ref()) {
            (key @ Expr::Column { .. }, value @ Expr::Literal(_))
            | (value @ Expr::Literal(_), key @ Expr::Column { .. }) => {
                (key, std::slice::from_ref(value))
            }
            _ => return None,
        },
        Expr::InList {
            expr,
            list,
            negated: false,
        } if !list.is_empty() && matches!(expr.as_ref(), Expr::Column { .. }) => {
            (expr.as_ref(), list.as_slice())
        }
        _ => return None,
    };
    let target = key.data_type(schema).ok()?;
    let compatible = values.iter().all(|item| {
        let Expr::Literal(v) = item else { return false };
        let ty = v.data_type();
        v.is_null()
            || ty == target
            || (ty.is_integer() && target.is_integer())
            || (matches!(ty, DataType::Decimal(..)) && matches!(target, DataType::Decimal(..)))
    });
    compatible.then_some((key, values))
}

pub fn fold_equalities(expr: Expr, schema: &Schema) -> Transformed<Expr> {
    if !expr.any_expr(&mut |e| {
        matches!(
            e,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        )
    }) {
        return Transformed::no(expr);
    }
    #[stacksafe::stacksafe]
    fn visit(expr: Expr, schema: &Schema, parent_or: bool) -> (Transformed<Expr>, bool) {
        let is_or = matches!(
            expr,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        );
        let mut children_total = true;
        let mut leaves = true;
        let mut result = goose_ir::map_expr_children_infallible(expr, |child| {
            let (child, safe) = visit(child, schema, is_or);
            children_total &= safe;
            leaves &= matches!(child.data, Expr::Column { .. } | Expr::Literal(_));
            child
        });
        #[cfg(feature = "test-utils")]
        TEST_FOLD_EXPR_NODES.set(TEST_FOLD_EXPR_NODES.get() + 1);
        let safe = children_total
            && match &result.data {
                Expr::Column { .. }
                | Expr::Literal(_)
                | Expr::IsNull(_)
                | Expr::IsNotNull(_)
                | Expr::TryCast { .. }
                | Expr::Try(_) => true,
                Expr::BinaryExpr {
                    left, op, right, ..
                } if op.is_logical() => {
                    let boolean = |e: &Expr| {
                        matches!(
                            e,
                            Expr::Literal(goose_ir::ScalarValue::Null(DataType::Null))
                        ) || if matches!(e, Expr::Column { .. }) {
                            matches!(e.data_type(schema), Ok(DataType::Boolean))
                        } else {
                            e.get_type() == DataType::Boolean
                        }
                    };
                    boolean(left) && boolean(right)
                }
                _ if leaves => total(&result.data, schema),
                _ => operator_total(&mut result.data, schema),
            };
        if is_or
            && !parent_or
            && safe
            && let Some(folded) = fold_chain(&mut result.data, schema)
        {
            return (Transformed::yes(folded), true);
        }
        (result, safe)
    }
    visit(expr, schema, false).0
}

// The children have already been proved total. Check only the operator with
// typed inputs, preserving actual literals for value-dependent proofs (e.g.
// division by a nonzero constant). Never revisit a nested disjunction.
fn operator_total(expr: &mut Expr, schema: &Schema) -> bool {
    let mut inputs = Vec::new();
    let mut known = true;
    let shallow = goose_ir::map_expr_children_infallible(expr.take(), |child| {
        if matches!(child, Expr::Literal(_)) {
            return Transformed::no(child);
        }
        let ty = if matches!(child, Expr::Column { .. }) {
            child.data_type(schema).unwrap_or(DataType::Null)
        } else {
            child.get_type()
        };
        known &= ty != DataType::Null;
        inputs.push(child);
        Transformed::no(goose_ir::col_typed(None, "", ty))
    })
    .data;
    let safe = known && goose_function::expr_is_infallible(&shallow, None);
    let mut inputs = inputs.into_iter();
    *expr = goose_ir::map_expr_children_infallible(shallow, |child| {
        Transformed::no(if matches!(child, Expr::Literal(_)) {
            child
        } else {
            inputs.next().expect("one input per typed column")
        })
    })
    .data;
    safe
}

fn int_scalar_to_i128(v: &ScalarValue) -> Option<i128> {
    match v {
        ScalarValue::Int8(x) => Some(i128::from(*x)),
        ScalarValue::Int16(x) => Some(i128::from(*x)),
        ScalarValue::Int32(x) => Some(i128::from(*x)),
        ScalarValue::Int64(x) => Some(i128::from(*x)),
        ScalarValue::UInt8(x) => Some(i128::from(*x)),
        ScalarValue::UInt16(x) => Some(i128::from(*x)),
        ScalarValue::UInt32(x) => Some(i128::from(*x)),
        ScalarValue::UInt64(x) => Some(i128::from(*x)),
        _ => None,
    }
}

fn i128_to_int_scalar(v: i128, dt: &DataType) -> Option<ScalarValue> {
    Some(match dt {
        DataType::Int8 => ScalarValue::Int8(i8::try_from(v).ok()?),
        DataType::Int16 => ScalarValue::Int16(i16::try_from(v).ok()?),
        DataType::Int32 => ScalarValue::Int32(i32::try_from(v).ok()?),
        DataType::Int64 => ScalarValue::Int64(i64::try_from(v).ok()?),
        DataType::UInt8 => ScalarValue::UInt8(u8::try_from(v).ok()?),
        DataType::UInt16 => ScalarValue::UInt16(u16::try_from(v).ok()?),
        DataType::UInt32 => ScalarValue::UInt32(u32::try_from(v).ok()?),
        DataType::UInt64 => ScalarValue::UInt64(u64::try_from(v).ok()?),
        _ => return None,
    })
}

/// Extracts a non-empty closed integer interval `[lo, hi]` over a single integer column
/// from `BETWEEN` or a conjunction of integer comparisons (`>=`, `>`, `<=`, `<`, `=`).
fn integer_interval_term<'a>(
    arm: &'a Expr,
    schema: &Schema,
) -> Option<(&'a Expr, DataType, i128, i128)> {
    if let Expr::Between {
        expr,
        negated: false,
        low,
        high,
    } = arm
        && matches!(expr.as_ref(), Expr::Column { .. })
        && let (Expr::Literal(lo_v), Expr::Literal(hi_v)) = (low.as_ref(), high.as_ref())
    {
        let dt = expr.data_type(schema).ok()?;
        if !dt.is_integer() {
            return None;
        }
        let lo = int_scalar_to_i128(lo_v)?;
        let hi = int_scalar_to_i128(hi_v)?;
        if lo <= hi
            && i128_to_int_scalar(lo, &dt).is_some()
            && i128_to_int_scalar(hi, &dt).is_some()
        {
            return Some((expr.as_ref(), dt, lo, hi));
        }
        return None;
    }

    fn collect_and<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
        if let Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } = expr
        {
            collect_and(left, out);
            collect_and(right, out);
        } else {
            out.push(expr);
        }
    }
    let mut parts = Vec::new();
    collect_and(arm, &mut parts);
    let mut key: Option<(&'a Expr, usize, goose_ir::ColumnId, DataType)> = None;
    let mut lo: Option<i128> = None;
    let mut hi: Option<i128> = None;
    for part in parts {
        let Expr::BinaryExpr {
            left, op, right, ..
        } = part
        else {
            return None;
        };
        let (col_expr, norm_op, val) = match (left.as_ref(), right.as_ref()) {
            (c @ Expr::Column { .. }, Expr::Literal(v)) => (c, *op, int_scalar_to_i128(v)?),
            (Expr::Literal(v), c @ Expr::Column { .. }) => {
                (c, op.flip_comparison()?, int_scalar_to_i128(v)?)
            }
            _ => return None,
        };
        let col_slot = slot(col_expr, schema)?;
        let col_id = column_id(col_expr)?;
        match &key {
            None => {
                let dt = col_expr.data_type(schema).ok()?;
                if !dt.is_integer() {
                    return None;
                }
                key = Some((col_expr, col_slot, col_id, dt));
            }
            Some((_, s, id, _)) if *s == col_slot && *id == col_id => {}
            Some(_) => return None,
        }
        match norm_op {
            BinaryOp::GtEq => lo = Some(lo.map_or(val, |cur| cur.max(val))),
            BinaryOp::Gt => {
                let adj = val.checked_add(1)?;
                lo = Some(lo.map_or(adj, |cur| cur.max(adj)));
            }
            BinaryOp::LtEq => hi = Some(hi.map_or(val, |cur| cur.min(val))),
            BinaryOp::Lt => {
                let adj = val.checked_sub(1)?;
                hi = Some(hi.map_or(adj, |cur| cur.min(adj)));
            }
            BinaryOp::Eq => {
                lo = Some(lo.map_or(val, |cur| cur.max(val)));
                hi = Some(hi.map_or(val, |cur| cur.min(val)));
            }
            _ => return None,
        }
    }
    let (col_expr, _, _, dt) = key?;
    let (lo, hi) = (lo?, hi?);
    if lo <= hi && i128_to_int_scalar(lo, &dt).is_some() && i128_to_int_scalar(hi, &dt).is_some() {
        Some((col_expr, dt, lo, hi))
    } else {
        None
    }
}

fn fold_integer_intervals(arms: &mut [&mut Expr], schema: &Schema) -> Option<Expr> {
    type IntervalGroup = (usize, Expr, DataType, Vec<(i128, i128)>, Vec<usize>);
    let mut groups: HashMap<(usize, goose_ir::ColumnId), IntervalGroup> = HashMap::new();
    for (position, arm) in arms.iter().enumerate() {
        if let Some((key, dt, lo, hi)) = integer_interval_term(arm, schema) {
            let group_key = (slot(key, schema)?, column_id(key)?);
            let entry = groups
                .entry(group_key)
                .or_insert_with(|| (position, key.clone(), dt, Vec::new(), Vec::new()));
            entry.3.push((lo, hi));
            entry.4.push(position);
        }
    }
    let mut replacements: HashMap<usize, Expr> = HashMap::new();
    let mut consumed = HashSet::new();
    for (first_pos, key, dt, mut intervals, positions) in groups.into_values() {
        if intervals.len() < 2 || !intervals.iter().any(|(lo, hi)| lo < hi) {
            continue;
        }
        intervals.sort_unstable();
        let mut merged: Vec<(i128, i128)> = Vec::with_capacity(intervals.len());
        for (lo, hi) in intervals {
            if let Some((_, cur_hi)) = merged.last_mut()
                && *cur_hi < i128::MAX
                && lo <= *cur_hi + 1
            {
                *cur_hi = (*cur_hi).max(hi);
            } else {
                merged.push((lo, hi));
            }
        }
        if merged.len() >= positions.len() {
            continue;
        }
        let mut rebuilt = Vec::with_capacity(merged.len());
        for (lo, hi) in merged {
            let lo_lit = lit(i128_to_int_scalar(lo, &dt)?);
            let candidate = if lo == hi {
                key.clone().eq(lo_lit)
            } else {
                let hi_lit = lit(i128_to_int_scalar(hi, &dt)?);
                Expr::Between {
                    expr: Box::new(key.clone()),
                    negated: false,
                    low: Box::new(lo_lit),
                    high: Box::new(hi_lit),
                }
            };
            goose_function::type_check_expr(candidate.clone(), schema).ok()?;
            rebuilt.push(candidate);
        }
        let combined = rebuilt.into_iter().reduce(Expr::or)?;
        replacements.insert(first_pos, combined);
        for pos in positions.into_iter().skip(1) {
            consumed.insert(pos);
        }
    }
    if replacements.is_empty() {
        return None;
    }
    (0..arms.len())
        .filter(|i| !consumed.contains(i))
        .map(|i| replacements.remove(&i).unwrap_or_else(|| arms[i].take()))
        .reduce(Expr::or)
}

pub fn fold_chain(expr: &mut Expr, schema: &Schema) -> Option<Expr> {
    // Borrow each arm until every candidate passes type checking. On success
    // move the untouched arms, which may own arbitrarily deep subtrees.
    #[stacksafe::stacksafe]
    fn collect<'a>(expr: &'a mut Expr, arms: &mut Vec<&'a mut Expr>) {
        if let Expr::BinaryExpr {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } = expr
        {
            collect(left, arms);
            collect(right, arms);
        } else {
            arms.push(expr);
        }
    }
    let mut arms = Vec::new();
    collect(expr, &mut arms);
    #[cfg(feature = "test-utils")]
    TEST_FOLD_EXPR_NODES.set(TEST_FOLD_EXPR_NODES.get() + 2 * arms.len() - 1);
    if let Some(folded) = fold_integer_intervals(&mut arms, schema) {
        return Some(folded);
    }
    let mut first = HashMap::new();
    let mut lists = HashMap::new();
    let mut output = Vec::with_capacity(arms.len());
    for (position, arm) in arms.iter().enumerate() {
        if let Some((key, values)) = equality_terms(arm, schema) {
            #[cfg(feature = "test-utils")]
            TEST_EQUALITY_KEYS.with(|c| c.set(c.get() + 1));
            // Matching by slot alone could replace a missing ID with a bare
            // name and make the folded predicate eligible for pushdown.
            let (i, initial) = *first
                .entry((slot(key, schema)?, column_id(key)?))
                .or_insert((position, values));
            if i != position {
                let (_, list) = lists
                    .entry(i)
                    .or_insert_with(|| (key, initial.iter().collect::<Vec<_>>()));
                list.extend(values);
                continue;
            }
        }
        output.push(position);
    }
    if lists.is_empty() {
        return None;
    }
    // Individual comparisons can be exact even when the combined IN
    // would require more than 38 decimal digits. Keep all arms on failure.
    let mut replacements = HashMap::new();
    for (i, (key, list)) in lists {
        let mut seen = HashSet::new();
        let list = list
            .into_iter()
            .filter(|v| seen.insert(*v))
            .cloned()
            .collect();
        let candidate = Expr::InList {
            expr: Box::new(key.clone()),
            list,
            negated: false,
        };
        goose_function::type_check_expr(candidate.clone(), schema).ok()?;
        replacements.insert(i, candidate);
    }
    output
        .into_iter()
        .map(|i| replacements.remove(&i).unwrap_or_else(|| arms[i].take()))
        .reduce(Expr::or)
}
