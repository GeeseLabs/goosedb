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

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::split_conjunction;

use crate::rules::predicate_pushdown::safety::conjuncts_need_new_key_proof;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_FACTOR_EXPR_NODES;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_FACTOR_KEYS;
use crate::support::bindings::ExprKey;
use crate::support::bindings::column_id;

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
    #[cfg(feature = "test-utils")]
    TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + nodes);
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
                #[cfg(feature = "test-utils")]
                TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 3);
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
                if !expr.intrinsic_properties().can_cse() {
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
            Expr::ExternalScalar { .. }
            | Expr::ScalarSubquery(_)
            | Expr::Exists { .. }
            | Expr::InSubquery { .. } => return None,
        };
        self.intern(key)
    }

    fn spend(&mut self, nodes: usize) -> bool {
        if nodes > self.remaining {
            return false;
        }
        self.remaining -= nodes;
        #[cfg(feature = "test-utils")]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + nodes);
        true
    }

    fn logical(&mut self, expr: &Expr, l: FactorSummary, r: FactorSummary) -> FactorSummary {
        #[cfg(feature = "test-utils")]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 1);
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
        #[cfg(feature = "test-utils")]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 1);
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
                    // A merged range uses the field's key for both endpoints.
                    && !conjuncts_need_new_key_proof(std::slice::from_ref(&expr), schema, &HashSet::new())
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
        #[cfg(feature = "test-utils")]
        TEST_FACTOR_KEYS.set(TEST_FACTOR_KEYS.get() + keys.len());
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
            #[cfg(feature = "test-utils")]
            TEST_FACTOR_KEYS.set(TEST_FACTOR_KEYS.get() + 2);
            return (l.key.is_some() && l.key == r.key && l.total == r.total)
                .then(|| (right.take(), r));
        }
        let lhs = self.conjuncts(l)?;
        let rhs = self.conjuncts(r)?;
        let matches = common_conjuncts(&lhs, &rhs)?;
        #[cfg(feature = "test-utils")]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 2 * (lhs.len() + rhs.len()) - 2);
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
