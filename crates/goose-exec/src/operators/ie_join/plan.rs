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

//! Inequality join predicate extraction and IEJoin plan classification.

use std::cmp::Ordering;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::SortExpr;

/// Comparison operator for a normalized cross-side inequality `left_expr <op> right_expr`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InequalityOp {
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl InequalityOp {
    #[inline]
    pub fn flip(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
        }
    }

    /// Sort direction for primary inequality `L1 op1 R1` so that as `L1` advances in sorted
    /// order, the set of eligible right rows `R1` is a monotonically growing prefix `0..r_ptr`.
    /// - `L1 > R1` / `L1 >= R1`: sort ASC (`R1 < L1` / `R1 <= L1` grows as `L1` rises).
    /// - `L1 < R1` / `L1 <= R1`: sort DESC (`R1 > L1` / `R1 >= L1` grows as `L1` falls).
    #[inline]
    pub fn primary_sort_asc(self) -> bool {
        matches!(self, Self::Gt | Self::GtEq)
    }

    /// Returns true if `cmp(left_val, right_val) == ord` satisfies `left_val <self> right_val`.
    #[inline]
    pub fn matches(self, ord: Ordering) -> bool {
        match self {
            Self::Lt => ord.is_lt(),
            Self::LtEq => ord.is_le(),
            Self::Gt => ord.is_gt(),
            Self::GtEq => ord.is_ge(),
        }
    }
}

/// One extracted cross-side inequality predicate `left_expr <op> right_expr`.
#[derive(Debug, Clone)]
pub struct IePredicate {
    pub left_expr: Expr,
    pub right_expr: Expr,
    pub op: InequalityOp,
}

/// Extracted `IEJoin` plan metadata for an eligible `PhysicalPlan::HashJoin`.
#[derive(Debug, Clone)]
pub struct IeJoinPlan {
    pub equi_left: Vec<Expr>,
    pub equi_right: Vec<Expr>,
    pub inequalities: Vec<IePredicate>,
    pub residual: Option<Expr>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExprSide {
    None,
    Left,
    Right,
    Mixed,
}

fn classify_expr_side(expr: &Expr, left_schema: &Schema, right_schema: &Schema) -> ExprSide {
    if !expr.is_deterministic_scalar() {
        return ExprSide::Mixed;
    }
    let mut has_left = false;
    let mut has_right = false;
    let mut ambiguous = false;
    expr.any_expr(&mut |node| {
        match node {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => {
                let in_left = left_schema
                    .resolve_column(*id, qualifier.as_deref(), name)
                    .is_some();
                let in_right = right_schema
                    .resolve_column(*id, qualifier.as_deref(), name)
                    .is_some();
                match (in_left, in_right) {
                    (true, false) => has_left = true,
                    (false, true) => has_right = true,
                    _ => ambiguous = true,
                }
            }
            Expr::OuterColumn { .. }
            | Expr::ScalarSubquery(_)
            | Expr::InSubquery { .. }
            | Expr::Exists { .. } => ambiguous = true,
            _ => {}
        }
        ambiguous
    });
    if ambiguous {
        return ExprSide::Mixed;
    }
    match (has_left, has_right) {
        (false, false) => {
            if goose_function::expr_properties(expr, None).can_speculate() {
                ExprSide::None
            } else {
                ExprSide::Mixed
            }
        }
        (true, false) => {
            if goose_function::expr_properties(expr, Some(left_schema)).can_speculate() {
                ExprSide::Left
            } else {
                ExprSide::Mixed
            }
        }
        (false, true) => {
            if goose_function::expr_properties(expr, Some(right_schema)).can_speculate() {
                ExprSide::Right
            } else {
                ExprSide::Mixed
            }
        }
        (true, true) => ExprSide::Mixed,
    }
}

fn is_supported_ie_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::TimestampMicros
            | DataType::Decimal(..)
            | DataType::Utf8
            | DataType::Binary
    )
}

fn split_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::BinaryExpr {
        left,
        op: BinaryOp::And,
        right,
        ..
    } = expr
    {
        split_conjuncts(left, out);
        split_conjuncts(right, out);
    } else {
        out.push(expr);
    }
}

fn try_extract_binary_ineq(
    lhs: &Expr,
    op: InequalityOp,
    rhs: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
) -> Option<IePredicate> {
    let l_dt = lhs.get_type();
    let r_dt = rhs.get_type();
    if l_dt != r_dt || !is_supported_ie_type(&l_dt) {
        return None;
    }
    let ls = classify_expr_side(lhs, left_schema, right_schema);
    let rs = classify_expr_side(rhs, left_schema, right_schema);
    match (ls, rs) {
        (ExprSide::Left, ExprSide::Right) => Some(IePredicate {
            left_expr: lhs.clone(),
            right_expr: rhs.clone(),
            op,
        }),
        (ExprSide::Right, ExprSide::Left) => Some(IePredicate {
            left_expr: rhs.clone(),
            right_expr: lhs.clone(),
            op: op.flip(),
        }),
        _ => None,
    }
}

impl IeJoinPlan {
    /// Inspects a join's equi-keys and filter predicate to decide whether `IEJoin` applies.
    ///
    /// Activates for `Inner | Left | LeftSemi | LeftAnti` joins when:
    /// - `on.is_empty()` and at least 1 cross-side inequality is present (eliminating `O(N*M)`
    ///   nested-loop scans), OR
    /// - `!on.is_empty()` and at least 2 cross-side inequalities are present (equi-partitioned
    ///   interval overlap / range joins).
    pub fn try_extract(
        left_schema: &Schema,
        right_schema: &Schema,
        join_type: JoinType,
        on: &[(Expr, Expr)],
        null_equals_null: &[bool],
        filter: Option<&Expr>,
    ) -> Option<Self> {
        if !matches!(
            join_type,
            JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
        ) {
            return None;
        }
        if null_equals_null.iter().any(|&v| v) {
            return None;
        }
        for (l, r) in on {
            let l_dt = l.get_type();
            if l_dt != r.get_type() || !is_supported_ie_type(&l_dt) {
                return None;
            }
            if !goose_function::expr_properties(l, Some(left_schema)).can_speculate()
                || !goose_function::expr_properties(r, Some(right_schema)).can_speculate()
            {
                return None;
            }
        }
        let filter = filter?;
        let (inequalities, residuals) = Self::predicates(left_schema, right_schema, filter);
        let eligible = if on.is_empty() {
            !inequalities.is_empty()
        } else {
            inequalities.len() >= 2
        };
        if !eligible {
            return None;
        }
        let (equi_left, equi_right): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
        Some(Self {
            equi_left,
            equi_right,
            inequalities,
            residual: goose_ir::combine_conjunction(residuals),
        })
    }

    pub(crate) fn predicates(
        left_schema: &Schema,
        right_schema: &Schema,
        filter: &Expr,
    ) -> (Vec<IePredicate>, Vec<Expr>) {
        let mut conjuncts = Vec::new();
        split_conjuncts(filter, &mut conjuncts);

        let joined_schema = left_schema.merge(right_schema);
        let mut inequalities = Vec::new();
        let mut residuals = Vec::new();
        let mut stop_extract = false;
        for c in conjuncts {
            if stop_extract {
                residuals.push(c.clone());
                continue;
            }
            match c {
                Expr::BinaryExpr {
                    left, op, right, ..
                } => {
                    let ie_op = match op {
                        BinaryOp::Lt => Some(InequalityOp::Lt),
                        BinaryOp::LtEq => Some(InequalityOp::LtEq),
                        BinaryOp::Gt => Some(InequalityOp::Gt),
                        BinaryOp::GtEq => Some(InequalityOp::GtEq),
                        _ => None,
                    };
                    if let Some(ie_op) = ie_op
                        && let Some(pred) =
                            try_extract_binary_ineq(left, ie_op, right, left_schema, right_schema)
                    {
                        inequalities.push(pred);
                        continue;
                    }
                    stop_extract |=
                        !goose_function::expr_properties(c, Some(&joined_schema)).can_speculate();
                    residuals.push(c.clone());
                }
                Expr::Between {
                    expr,
                    negated: false,
                    low,
                    high,
                } => {
                    let p1 = try_extract_binary_ineq(
                        expr,
                        InequalityOp::GtEq,
                        low,
                        left_schema,
                        right_schema,
                    );
                    let p2 = try_extract_binary_ineq(
                        expr,
                        InequalityOp::LtEq,
                        high,
                        left_schema,
                        right_schema,
                    );
                    match (p1, p2) {
                        (Some(a), Some(b)) => {
                            inequalities.push(a);
                            inequalities.push(b);
                        }
                        (Some(a), None) => {
                            inequalities.push(a);
                            let rem = Expr::BinaryExpr {
                                left: expr.clone(),
                                op: BinaryOp::LtEq,
                                right: high.clone(),
                                data_type: DataType::Boolean,
                            };
                            stop_extract |=
                                !goose_function::expr_properties(&rem, Some(&joined_schema))
                                    .can_speculate();
                            residuals.push(rem);
                        }
                        (None, Some(b)) => {
                            let rem = Expr::BinaryExpr {
                                left: expr.clone(),
                                op: BinaryOp::GtEq,
                                right: low.clone(),
                                data_type: DataType::Boolean,
                            };
                            if goose_function::expr_properties(&rem, Some(&joined_schema))
                                .can_speculate()
                            {
                                inequalities.push(b);
                            } else {
                                stop_extract = true;
                                residuals.push(c.clone());
                                continue;
                            }
                            residuals.push(rem);
                        }
                        (None, None) => {
                            stop_extract |=
                                !goose_function::expr_properties(c, Some(&joined_schema))
                                    .can_speculate();
                            residuals.push(c.clone());
                        }
                    }
                }
                _ => {
                    stop_extract |=
                        !goose_function::expr_properties(c, Some(&joined_schema)).can_speculate();
                    residuals.push(c.clone());
                }
            }
        }

        (inequalities, residuals)
    }

    /// Sort order required on the left input: `(equi_left ASC NULLS LAST, ineq[0].left dir1 NULLS
    /// LAST)`.
    pub fn left_sort_order(&self) -> Vec<SortExpr> {
        let mut out: Vec<SortExpr> = self
            .equi_left
            .iter()
            .cloned()
            .map(|e| SortExpr::new(e, true, false))
            .collect();
        out.push(SortExpr::new(
            self.inequalities[0].left_expr.clone(),
            self.inequalities[0].op.primary_sort_asc(),
            false,
        ));
        out
    }

    /// Sort order required on the right input: `(equi_right ASC NULLS LAST, ineq[0].right dir1
    /// NULLS LAST)`.
    pub fn right_sort_order(&self) -> Vec<SortExpr> {
        let mut out: Vec<SortExpr> = self
            .equi_right
            .iter()
            .cloned()
            .map(|e| SortExpr::new(e, true, false))
            .collect();
        out.push(SortExpr::new(
            self.inequalities[0].right_expr.clone(),
            self.inequalities[0].op.primary_sort_asc(),
            false,
        ));
        out
    }
}

// =============================================================================
// 3-Level 64-ary Hierarchical Bitset (`BitTree`)
// =============================================================================
