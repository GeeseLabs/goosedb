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

use std::collections::HashSet;

use goose_types::ColumnId;
use goose_types::Schema;

use crate::expr::Expr;

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum JoinType {
    /// Append an EXISTS result to each probe row.
    LeftMark,
    /// Last key pair is the membership comparison. Other keys restrict the correlated domain.
    LeftMarkIn,
    /// Append the first build column, requiring at most one qualifying build row per probe.
    Single,
    Full,
    Inner,
    Left,
    Right,
    Cross,
    LeftSemi,
    LeftAnti,
    /// Emit each right row that has at least one matching left row, once.
    /// The physical planner chooses it so a small preserved side is the hash build.
    RightSemi,
}

impl JoinType {
    /// Form the input-derived part of a join's output, preserving left-to-right
    /// order and applying null extension. Mark and scalar joins append their
    /// computed result to these columns separately.
    pub fn output_columns<T>(
        self,
        left: impl Into<Vec<T>>,
        right: impl IntoIterator<Item = T>,
        make_nullable: impl Fn(&mut T),
    ) -> Vec<T> {
        let mut left = left.into();
        match self {
            Self::LeftSemi | Self::LeftAnti | Self::LeftMark | Self::LeftMarkIn | Self::Single => {
                return left;
            }
            Self::RightSemi => return right.into_iter().collect(),
            Self::Right | Self::Full => left.iter_mut().for_each(&make_nullable),
            Self::Left | Self::Inner | Self::Cross => {}
        }
        let start = left.len();
        left.extend(right);
        if matches!(self, Self::Left | Self::Full) {
            left[start..].iter_mut().for_each(make_nullable);
        }
        left
    }

    /// Columns consumed from each input, including join predicates and scalar subquery payloads.
    pub fn input_columns(
        self,
        (ls, rs): (&Schema, &Schema),
        on: &[(Expr, Expr)],
        filter: Option<&Expr>,
        times: Option<(&Expr, &Expr)>,
        required: &HashSet<ColumnId>,
    ) -> (HashSet<ColumnId>, HashSet<ColumnId>) {
        let mut join_req = required.clone();
        if self == JoinType::Single {
            let id = rs.field(0).column_id();
            if id.is_bound() {
                join_req.insert(id);
            }
        }
        for (l, r) in on.iter().map(|(l, r)| (l, r)).chain(times) {
            l.referenced_ids_in(ls, &mut join_req);
            r.referenced_ids_in(rs, &mut join_req);
        }
        if let Some(f) = filter {
            f.referenced_ids_in(&ls.merge(rs), &mut join_req);
        }
        let available = |schema: &Schema| {
            schema
                .fields
                .iter()
                .map(|f| f.column_id())
                .filter(|id| id.is_bound() && join_req.contains(id))
                .collect()
        };
        (available(ls), available(rs))
    }

    pub fn appends_subquery_value(self) -> bool {
        matches!(self, Self::LeftMark | Self::LeftMarkIn | Self::Single)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct SortExpr {
    pub expr: Expr,
    pub asc: bool,
    pub nulls_first: bool,
}

impl SortExpr {
    pub fn new(expr: Expr, asc: bool, nulls_first: bool) -> Self {
        Self {
            expr,
            asc,
            nulls_first,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum Partitioning {
    Single,
    RoundRobin(usize),
    Hash(Vec<Expr>, usize),
    Broadcast,
}

/// Whether an as-of join retains rows with no qualifying match.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum AsofJoinType {
    Inner,
    Left,
}

impl From<AsofJoinType> for JoinType {
    fn from(kind: AsofJoinType) -> Self {
        match kind {
            AsofJoinType::Inner => Self::Inner,
            AsofJoinType::Left => Self::Left,
        }
    }
}

/// The comparison between left and right times in an as-of join.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum AsofMatchOp {
    GtEq,
    Gt,
    LtEq,
    Lt,
}

impl AsofMatchOp {
    /// Backward joins match the greatest qualifying right time.
    pub fn is_backward(self) -> bool {
        matches!(self, Self::Gt | Self::GtEq)
    }

    pub fn matches(self, ordering: std::cmp::Ordering) -> bool {
        match self {
            Self::GtEq => ordering.is_ge(),
            Self::Gt => ordering.is_gt(),
            Self::LtEq => ordering.is_le(),
            Self::Lt => ordering.is_lt(),
        }
    }

    pub fn reverse(self) -> Self {
        match self {
            Self::GtEq => Self::LtEq,
            Self::Gt => Self::Lt,
            Self::LtEq => Self::GtEq,
            Self::Lt => Self::Gt,
        }
    }
}

/// Timestamp matching clause for an as-of join.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AsofJoinSpec {
    pub join_type: AsofJoinType,
    pub left_time: Expr,
    pub right_time: Expr,
    pub match_op: AsofMatchOp,
}

/// 3-valued `IN` membership equality `(left_expr = right_expr)` for a mark join.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MarkInSpec {
    pub left_expr: Expr,
    pub right_expr: Expr,
}

/// Logical join semantics: standard relational join, as-of timestamp join, or
/// 3-valued `IN` membership mark join.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum JoinKind {
    /// Standard relational join (`Inner`, `Left`, `Right`, `Full`, `Cross`,
    /// `Semi`/`Anti`/`LeftMark`/`Single`).
    Regular(JoinType),
    /// As-of join matching the single nearest qualifying right timestamp per left row.
    Asof(Box<AsofJoinSpec>),
    /// 3-valued `IN` membership mark join: `LogicalPlan::Join.condition` holds the 2-valued
    /// correlation/domain predicate while `MarkInSpec` holds the 3-valued membership equality.
    MarkIn(Box<MarkInSpec>),
}

impl From<JoinType> for JoinKind {
    fn from(join_type: JoinType) -> Self {
        Self::Regular(join_type)
    }
}

impl JoinKind {
    pub fn asof(
        join_type: AsofJoinType,
        left_time: Expr,
        right_time: Expr,
        match_op: AsofMatchOp,
    ) -> Self {
        Self::Asof(Box::new(AsofJoinSpec {
            join_type,
            left_time,
            right_time,
            match_op,
        }))
    }

    pub fn mark_in(left_expr: Expr, right_expr: Expr) -> Self {
        Self::MarkIn(Box::new(MarkInSpec {
            left_expr,
            right_expr,
        }))
    }

    pub fn as_regular(&self) -> Option<JoinType> {
        match self {
            Self::Regular(join_type) => Some(*join_type),
            Self::Asof(_) | Self::MarkIn(_) => None,
        }
    }

    pub fn as_asof(&self) -> Option<&AsofJoinSpec> {
        match self {
            Self::Asof(spec) => Some(spec),
            Self::Regular(_) | Self::MarkIn(_) => None,
        }
    }

    pub fn as_mark_in(&self) -> Option<&MarkInSpec> {
        match self {
            Self::MarkIn(spec) => Some(spec),
            Self::Regular(_) | Self::Asof(_) => None,
        }
    }

    pub fn is_asof(&self) -> bool {
        matches!(self, Self::Asof(_))
    }

    pub fn is_mark_in(&self) -> bool {
        matches!(self, Self::MarkIn(_))
    }

    /// Relational join type for non-asof joins (`Regular` or `MarkIn` -> `LeftMarkIn`).
    pub fn non_asof_join_type(&self) -> Option<JoinType> {
        match self {
            Self::Regular(join_type) => Some(*join_type),
            Self::MarkIn(_) => Some(JoinType::LeftMarkIn),
            Self::Asof(_) => None,
        }
    }

    /// Relational join type governing output column layout and null-padding.
    pub fn schema_join_type(&self) -> JoinType {
        match self {
            Self::Regular(join_type) => *join_type,
            Self::Asof(spec) => spec.join_type.into(),
            Self::MarkIn(_) => JoinType::LeftMarkIn,
        }
    }

    pub fn input_columns(
        &self,
        schemas: (&Schema, &Schema),
        condition: Option<&Expr>,
        required: &HashSet<ColumnId>,
    ) -> (HashSet<ColumnId>, HashSet<ColumnId>) {
        match self {
            Self::Regular(join_type) => {
                join_type.input_columns(schemas, &[], condition, None, required)
            }
            Self::Asof(spec) => JoinType::Inner.input_columns(
                schemas,
                &[],
                condition,
                Some((&spec.left_time, &spec.right_time)),
                required,
            ),
            Self::MarkIn(spec) => JoinType::LeftMarkIn.input_columns(
                schemas,
                &[],
                condition,
                Some((&spec.left_expr, &spec.right_expr)),
                required,
            ),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExprJoinSide {
    Left,
    Right,
    Both,
    Neither,
    Unresolved,
}

fn expr_join_side(
    expr: &Expr,
    left_index: &crate::properties::SchemaSlotIndex<'_>,
    right_index: &crate::properties::SchemaSlotIndex<'_>,
) -> ExprJoinSide {
    let mut saw_left = false;
    let mut saw_right = false;
    let mut unresolved = false;
    expr.any_expr(&mut |node| {
        match node {
            Expr::Column { .. } => {
                let in_left = left_index.unique_slot(node).is_some();
                let in_right = right_index.unique_slot(node).is_some();
                match (in_left, in_right) {
                    (true, false) => saw_left = true,
                    (false, true) => saw_right = true,
                    (true, true) => {
                        saw_left = true;
                        saw_right = true;
                    }
                    (false, false) => unresolved = true,
                }
            }
            Expr::OuterColumn { .. }
            | Expr::ScalarSubquery(_)
            | Expr::Exists { .. }
            | Expr::InSubquery { .. } => {
                unresolved = true;
            }
            _ => {}
        }
        unresolved
    });
    if unresolved {
        return ExprJoinSide::Unresolved;
    }
    match (saw_left, saw_right) {
        (true, false) => ExprJoinSide::Left,
        (false, true) => ExprJoinSide::Right,
        (true, true) => ExprJoinSide::Both,
        (false, false) => ExprJoinSide::Neither,
    }
}

/// Combine explicit equi-join pairs and an optional residual predicate into one
/// boolean join condition, placing equi-join equalities before residuals.
pub fn join_condition(on: Vec<(Expr, Expr)>, filter: Option<Expr>) -> Option<Expr> {
    let mut parts = Vec::with_capacity(on.len() + usize::from(filter.is_some()));
    for (l, r) in on {
        parts.push(l.eq(r));
    }
    if let Some(f) = filter {
        parts.extend(crate::split_conjunction(f));
    }
    crate::combine_conjunction(parts)
}

/// Partition a join condition into extractable equi-join key pairs `(left, right)`
/// and any remaining residual predicate, preserving evaluation order around
/// conjuncts where `is_safe` returns `false`.
pub fn split_join_condition_with(
    condition: Option<&Expr>,
    left_schema: &Schema,
    right_schema: &Schema,
    mut is_safe: impl FnMut(&Expr) -> bool,
) -> (Vec<(Expr, Expr)>, Option<Expr>) {
    let Some(cond) = condition else {
        return (Vec::new(), None);
    };
    let left_index = crate::properties::SchemaSlotIndex::new(left_schema);
    let right_index = crate::properties::SchemaSlotIndex::new(right_schema);
    let mut on = Vec::new();
    let mut residuals = Vec::new();
    let mut can_extract = true;
    for conjunct in crate::split_conjunction_ref(cond) {
        can_extract &= is_safe(conjunct);
        if can_extract
            && let Expr::BinaryExpr {
                left,
                op: crate::BinaryOp::Eq,
                right,
                ..
            } = conjunct
        {
            match (
                expr_join_side(left, &left_index, &right_index),
                expr_join_side(right, &left_index, &right_index),
            ) {
                (ExprJoinSide::Left, ExprJoinSide::Right) => {
                    on.push(((**left).clone(), (**right).clone()));
                    continue;
                }
                (ExprJoinSide::Right, ExprJoinSide::Left) => {
                    on.push(((**right).clone(), (**left).clone()));
                    continue;
                }
                _ => {}
            }
        }
        residuals.push(conjunct.clone());
    }
    (on, crate::combine_conjunction(residuals))
}

/// Partition a join condition using [`Expr::is_infallible`] as the prefix-safety guard.
pub fn split_join_condition(
    condition: Option<&Expr>,
    left_schema: &Schema,
    right_schema: &Schema,
) -> (Vec<(Expr, Expr)>, Option<Expr>) {
    split_join_condition_with(condition, left_schema, right_schema, Expr::is_infallible)
}
