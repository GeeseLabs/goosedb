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

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::split_conjunction;
use goose_ir::split_conjunction_ref;
use goose_ir::stats::disjunction_arms;
pub(crate) use goose_ir::stats::scan_bounds;

use crate::support::bindings::ExprKey;
use crate::support::bindings::column_id;
use crate::support::bindings::for_each_conjunct_ref;
use crate::support::bindings::same_in_schema;
use crate::support::bindings::single_slot;
use crate::support::bindings::slot;
use crate::support::bindings::total;

pub(crate) fn side_predicate_by(
    expr: &Expr,
    schema: &Schema,
    mut on_side: impl FnMut(&Expr) -> bool,
) -> Option<Expr> {
    let branches = disjunction_arms(expr);
    let mut projected = Vec::new();
    let mut seen = HashSet::new();
    for arm in branches {
        let conjuncts = split_conjunction_ref(arm)
            .into_iter()
            .filter(|c| total(c, schema) && on_side(c))
            .cloned()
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
pub(crate) fn column_side_predicates(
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
        let conjuncts = split_conjunction_ref(arm);
        work += conjuncts.len();
        if work > max_work {
            return Vec::new();
        }
        let mut per_key: BTreeMap<usize, Vec<Expr>> = BTreeMap::new();
        for c in conjuncts {
            let Some(key) = single_slot(c, |e| slot(e, schema)) else {
                continue;
            };
            if arm_idx > 0 && !candidates.contains_key(&key) {
                continue;
            }
            if goose_function::expr_is_infallible(c, use_types.then_some(schema)) {
                per_key.entry(key).or_default().push(c.clone());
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
                if !arms.iter().any(|p| same_in_schema(p, &proj, schema)) {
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
        let lo = lo_v.as_integer()?;
        let hi = hi_v.as_integer()?;
        if lo <= hi
            && ScalarValue::from_integer(lo, &dt).is_ok()
            && ScalarValue::from_integer(hi, &dt).is_ok()
        {
            return Some((expr.as_ref(), dt, lo, hi));
        }
        return None;
    }

    let mut parts = Vec::new();
    for_each_conjunct_ref(arm, &mut |part| parts.push(part));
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
            (c @ Expr::Column { .. }, Expr::Literal(v)) => (c, *op, v.as_integer()?),
            (Expr::Literal(v), c @ Expr::Column { .. }) => {
                (c, op.flip_comparison()?, v.as_integer()?)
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
    if lo <= hi
        && ScalarValue::from_integer(lo, &dt).is_ok()
        && ScalarValue::from_integer(hi, &dt).is_ok()
    {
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
            let lo_lit = lit(ScalarValue::from_integer(lo, &dt).ok()?);
            let candidate = if lo == hi {
                key.clone().eq(lo_lit)
            } else {
                let hi_lit = lit(ScalarValue::from_integer(hi, &dt).ok()?);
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
    if let Some(folded) = fold_integer_intervals(&mut arms, schema) {
        return Some(folded);
    }
    let mut first = HashMap::new();
    let mut lists = HashMap::new();
    let mut output = Vec::with_capacity(arms.len());
    for (position, arm) in arms.iter().enumerate() {
        if let Some((key, values)) = equality_terms(arm, schema) {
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

/// Extract common conjuncts so a join key present in every OR arm can become a hash key.
/// SQL AND/OR distribution also holds for UNKNOWN.
///
/// AND evaluates its right operand only where the left is not FALSE, so hoisting a
/// conjunct ahead of the others can evaluate it on rows an arm had already rejected.
/// Even a total conjunct can suppress an earlier error in either arm.
/// A fallible conjunct needs its guards. The hoisted prefix keeps the left arm's
/// order, so `(a <> 0 AND 1 / a > 1) OR (a > 0 AND 1 / a > 1)` stays unchanged.
pub(crate) fn factor_common_conjuncts(expr: Expr) -> Result<Transformed<Expr>, IrError> {
    Ok(factor_predicate(expr, None))
}

#[derive(Clone, Copy, Default)]
struct FactorSummary {
    total: bool,
    key: Option<u32>,
    conjunction: Option<usize>,
    nodes: usize,
}

type FactorTerm = (Expr, FactorSummary);

/// Only leaves own an expression. Every other key stores local metadata and
/// the interned IDs of its immediate children in IR traversal order.
#[derive(Hash, PartialEq, Eq)]
enum InternKey {
    Leaf(ExprKey),
    Column(usize, ColumnId),
    Binary(BinaryOp, DataType, u32, u32),
    Unary(goose_ir::UnaryOp, DataType, u32),
    Cast(DataType, u32),
    TryCast(DataType, u32),
    Try(u32),
    IsNull(u32),
    IsNotNull(u32),
    Between(bool, u32, u32, u32),
    InList(bool, Vec<u32>),
    Case(DataType, bool, bool, Vec<u32>),
    Scalar(goose_ir::ScalarFunc, DataType, Vec<u32>),
    Aggregate(AggFunc, DataType, bool, bool, Vec<(bool, bool)>, Vec<u32>),
}

#[derive(Default)]
struct Factoring<'a> {
    schema: Option<&'a Schema>,
    index: Option<SchemaSlotIndex<'a>>,
    keys: HashMap<InternKey, u32>,
    conjunctions: Vec<[FactorSummary; 2]>,
    remaining: usize,
    changed: bool,
}

pub(crate) fn factor_predicate(expr: Expr, schema: Option<&Schema>) -> Transformed<Expr> {
    let mut nodes = 0usize;
    let mut has_or = false;
    expr.any_expr(&mut |e| {
        nodes += 1;
        has_or |= matches!(
            e,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        );
        false
    });
    if !has_or {
        return Transformed::no(expr);
    }
    let mut state = Factoring {
        schema,
        index: schema.map(SchemaSlotIndex::new),
        // Limit repeated totality checks and re-splitting rewritten conjunctions
        // to a constant number of full-tree passes across the entire predicate.
        remaining: nodes.saturating_mul(8),
        ..Default::default()
    };
    let (data, _) = state.visit(expr);
    Transformed {
        data,
        transformed: state.changed,
    }
}

impl Factoring<'_> {
    fn intern(&mut self, key: InternKey) -> Option<u32> {
        let id = u32::try_from(self.keys.len()).ok()?;
        Some(*self.keys.entry(key).or_insert(id))
    }

    fn key(&mut self, expr: &Expr, ids: Vec<u32>) -> Option<u32> {
        let key = match expr {
            // A positional match must also preserve the key which authorized
            // pushdown through a fallible operator.
            Expr::Column { .. } if let Some(index) = &self.index => {
                InternKey::Column(index.unique_slot(expr)?, column_id(expr)?)
            }
            Expr::OuterColumn { .. } if self.index.is_some() => return None,
            Expr::Column { .. } | Expr::OuterColumn { .. } | Expr::Literal(_) => {
                InternKey::Leaf(ExprKey::unbound(expr)?)
            }
            Expr::BinaryExpr { op, data_type, .. } => {
                InternKey::Binary(*op, data_type.clone(), ids[0], ids[1])
            }
            Expr::UnaryExpr { op, data_type, .. } => {
                InternKey::Unary(*op, data_type.clone(), ids[0])
            }
            Expr::Cast { data_type, .. } => InternKey::Cast(data_type.clone(), ids[0]),
            Expr::TryCast { data_type, .. } => InternKey::TryCast(data_type.clone(), ids[0]),
            Expr::Try(_) => InternKey::Try(ids[0]),
            Expr::IsNull(_) => InternKey::IsNull(ids[0]),
            Expr::IsNotNull(_) => InternKey::IsNotNull(ids[0]),
            Expr::Between { negated, .. } => InternKey::Between(*negated, ids[0], ids[1], ids[2]),
            Expr::InList { negated, .. } => InternKey::InList(*negated, ids),
            Expr::Case {
                operand,
                else_expr,
                data_type,
                ..
            } => InternKey::Case(
                data_type.clone(),
                operand.is_some(),
                else_expr.is_some(),
                ids,
            ),
            Expr::ScalarFunction {
                func, data_type, ..
            } => {
                if !func.is_deterministic() {
                    return None;
                }
                InternKey::Scalar(*func, data_type.clone(), ids)
            }
            Expr::Aggregate {
                func,
                data_type,
                distinct,
                filter,
                order_by,
                ..
            } => InternKey::Aggregate(
                *func,
                data_type.clone(),
                *distinct,
                filter.is_some(),
                order_by.iter().map(|s| (s.asc, s.nulls_first)).collect(),
                ids,
            ),
            // Never clone opaque plans or use their SQL equality as physical identity.
            Expr::ScalarSubquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => return None,
        };
        self.intern(key)
    }

    fn spend(&mut self, nodes: usize) -> bool {
        if nodes > self.remaining {
            return false;
        }
        self.remaining -= nodes;
        true
    }

    fn logical(&mut self, expr: &Expr, l: FactorSummary, r: FactorSummary) -> FactorSummary {
        let Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } = expr
        else {
            unreachable!()
        };
        // Logical operands must be typed booleans or untyped NULL literals.
        let boolean = |e: &Expr| {
            e.get_type() == DataType::Boolean
                || matches!(e, Expr::Literal(ScalarValue::Null(DataType::Null)))
        };
        let total = l.total && r.total && boolean(left) && boolean(right);
        let key = l
            .key
            .zip(r.key)
            .and_then(|(a, b)| self.intern(InternKey::Binary(*op, data_type.clone(), a, b)));
        let conjunction = (*op == BinaryOp::And).then(|| {
            self.conjunctions.push([l, r]);
            self.conjunctions.len() - 1
        });
        FactorSummary {
            total,
            key,
            conjunction,
            nodes: 1 + l.nodes + r.nodes,
        }
    }

    #[stacksafe::stacksafe]
    fn visit(&mut self, mut expr: Expr) -> FactorTerm {
        if let Expr::BinaryExpr {
            left, op, right, ..
        } = &mut expr
            && op.is_logical()
        {
            let (a, l) = self.visit(left.take());
            let (b, r) = self.visit(right.take());
            **left = a;
            **right = b;
            if *op == BinaryOp::Or {
                if let Some(schema) = self.schema
                    && let Some(merged) = goose_ir::stats::merge_closed_ranges(left, right, schema)
                {
                    self.changed = true;
                    return self.visit(merged);
                }
                if let Some(factored) = self.factor(&mut expr, l, r) {
                    self.changed = true;
                    return factored;
                }
            }
            let summary = self.logical(&expr, l, r);
            return (expr, summary);
        }
        let mut ids = Some(Vec::new());
        let mut children_total = true;
        let mut nodes = 1;
        let expr = goose_ir::map_expr_children_infallible(expr, |child| {
            let (child, summary) = self.visit(child);
            children_total &= summary.total;
            nodes += summary.nodes;
            if let Some(key) = summary.key {
                if let Some(ids) = &mut ids {
                    ids.push(key);
                }
            } else {
                ids = None;
            }
            Transformed::no(child)
        })
        .data;
        let key = ids.and_then(|ids| self.key(&expr, ids));
        // Reuse child proofs for transparent wrappers. The general totality
        // oracle may inspect arbitrarily deep operands, so charge the entire
        // subtree before calling it. An unproven operand retains its guards.
        let total = match &expr {
            Expr::Column { .. } | Expr::OuterColumn { .. } | Expr::Literal(_) => true,
            Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::TryCast { .. }
            | Expr::UnaryExpr {
                op: goose_ir::UnaryOp::Not | goose_ir::UnaryOp::BitNot,
                ..
            } => children_total,
            Expr::Try(_) => key.is_some(),
            _ => {
                children_total
                    && self.spend(nodes)
                    && expr.is_infallible_with(None, true, &goose_function::scalar_is_total, None)
            }
        };
        (
            expr,
            FactorSummary {
                total,
                key,
                nodes,
                conjunction: None,
            },
        )
    }

    // Split only the summaries until we know the rewrite will succeed.
    fn conjuncts(&mut self, root: FactorSummary) -> Option<Vec<FactorSummary>> {
        let mut pending = vec![root];
        let mut keys = Vec::new();
        while let Some(term) = pending.pop() {
            if !self.spend(1) {
                return None;
            }
            if let Some(i) = term.conjunction {
                let [l, r] = self.conjunctions[i];
                pending.extend([r, l]);
            } else {
                keys.push(term);
            }
        }
        Some(keys)
    }

    fn combine(&mut self, (a, l): FactorTerm, op: BinaryOp, (b, r): FactorTerm) -> FactorTerm {
        let expr = goose_ir::binary(a, op, b);
        let summary = self.logical(&expr, l, r);
        (expr, summary)
    }

    fn factor(
        &mut self,
        expr: &mut Expr,
        l: FactorSummary,
        r: FactorSummary,
    ) -> Option<FactorTerm> {
        let Expr::BinaryExpr { left, right, .. } = expr else {
            unreachable!()
        };
        if l.conjunction.is_none() && r.conjunction.is_none() {
            return (l.key.is_some() && l.key == r.key && l.total == r.total)
                .then(|| (right.take(), r));
        }
        let lhs = self.conjuncts(l)?;
        let rhs = self.conjuncts(r)?;
        let matches = common_conjuncts(&lhs, &rhs)?;
        let mut right: Vec<_> = split_conjunction(right.take())
            .into_iter()
            .zip(rhs)
            .map(Some)
            .collect();
        let mut shared = Vec::new();
        let mut rest = Vec::new();
        for (term, matched) in split_conjunction(left.take())
            .into_iter()
            .zip(lhs)
            .zip(matches)
        {
            if let Some(i) = matched {
                shared.push(right[i].take().expect("each match is used once"));
            } else {
                rest.push(term);
            }
        }
        let mut and = |a, b| self.combine(a, BinaryOp::And, b);
        if let (Some(l), Some(r)) = (
            rest.into_iter().reduce(&mut and),
            right.into_iter().flatten().reduce(&mut and),
        ) {
            shared.push(self.combine(l, BinaryOp::Or, r));
        }
        shared
            .into_iter()
            .reduce(|a, b| self.combine(a, BinaryOp::And, b))
    }
}

fn common_conjuncts(
    left_keys: &[FactorSummary],
    right_keys: &[FactorSummary],
) -> Option<Vec<Option<usize>>> {
    // Pop duplicate matches in their original order without shifting the tail.
    let mut positions = HashMap::<_, Vec<usize>>::new();
    for (i, &FactorSummary { total, key, .. }) in right_keys.iter().enumerate().rev() {
        if let Some(key) = key {
            positions.entry((total, key)).or_default().push(i);
        }
    }
    let mut barriers = right_keys
        .iter()
        .enumerate()
        .filter_map(|(i, term)| (!term.total).then_some(i))
        .peekable();
    let mut last_left = HashMap::new();
    if barriers.peek().is_some() {
        for (i, term) in left_keys.iter().enumerate() {
            if let Some(key) = term.key {
                last_left.insert(key, i);
            }
        }
    }
    let mut taken = vec![false; right_keys.len()];
    let mut checked = 0;
    let mut matches = Vec::with_capacity(left_keys.len());
    for (k, term) in left_keys.iter().enumerate() {
        let matched = term
            .key
            .and_then(|key| positions.get_mut(&(term.total, key))?.pop());
        // Every fallible conjunct must be shared. Until the next one on the
        // right, leaving a left term behind would move it past that guard.
        if let Some(&limit) = barriers.peek() {
            if matched.is_none_or(|i| i > limit) {
                return None;
            }
            if matched == Some(limit) {
                // Earlier right-hand terms must already be shared or occur
                // later on the left. Each disjoint prefix is checked once.
                if (checked..limit).any(|i| {
                    !taken[i]
                        && right_keys[i]
                            .key
                            .as_ref()
                            .and_then(|key| last_left.get(key))
                            .is_none_or(|&j| j <= k)
                }) {
                    return None;
                }
                checked = limit + 1;
                barriers.next();
            }
        }
        if let Some(i) = matched {
            taken[i] = true;
        } else if !term.total {
            return None;
        }
        matches.push(matched);
    }
    (matches.iter().any(Option::is_some) && barriers.next().is_none()).then_some(matches)
}
