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

//! Lightweight structural subtree interner (`PlanId`) and scoped analysis memo (`PlanMemo`).
//!
//! Design invariants:
//! - **Physical bit-exact identity**: float literals (`-0.0` vs `+0.0`, `NaN` payloads),
//!   `Decimal128(v, p, s)`, `Variant` bytes, column `(id, qualifier, name, data_type)`, and field
//!   qualifiers are hashed and compared physically so semantically distinct encodings never collide
//!   into the same [`PlanId`].
//! - **Strict provenance separation**: proven [`LogicalProperties`] (which may authorize
//!   row-changing rewrites) and heuristic [`RowEstimate`] statistics (which read an optional
//!   [`StatisticsProvider`]) are stored in separate memo tables indexed by `(PlanId, ScopeId)`.
//! - **Single-optimization lifetime**: a [`PlanMemo`] is instantiated per optimization call and
//!   dropped on return, preventing cross-query state leaks.

use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::BuildHasherDefault;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use stacksafe::stacksafe;

use crate::Expr;
use crate::Field;
use crate::GroupingSet;
use crate::IrError;
use crate::JoinKind;
use crate::LogicalPlan;
use crate::RangeOffset;
use crate::ScalarValue;
use crate::Schema;
use crate::SortExpr;
use crate::StatisticsProvider;
use crate::TableScanSpec;
use crate::Transformed;
use crate::WindowExpr;
use crate::WindowFrame;
use crate::WindowFrameBound;
use crate::properties::LogicalProperties;
use crate::stats::RowEstimate;
use crate::stats::cardinality::CteEstimates;
use crate::stats::cardinality::estimate_node_with;

/// Interned structural identifier for a [`LogicalPlan`] subtree within one [`PlanMemo`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PlanId(u32);

impl PlanId {
    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

/// Persistent interned identifier for a lexical `WithCtes` binding scope.
///
/// [`ScopeId::EMPTY`] represents the empty CTE scope. Extending a scope allocates at most
/// one compact trie node without cloning a `HashMap`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ScopeId(u32);

impl ScopeId {
    pub const EMPTY: Self = Self(0);

    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

/// Deterministic hit/miss counters exposed for verification and benchmarking.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoStats {
    pub intern_hits: usize,
    pub intern_misses: usize,
    pub prop_hits: usize,
    pub prop_misses: usize,
    pub stat_hits: usize,
    pub stat_misses: usize,
    pub rule_fixpoint_skips: usize,
    pub subtree_skips: usize,
}

/// Fast deterministic 64-bit hasher for local per-query interning and slot indexing.
#[derive(Default)]
pub struct FastHasher(u64);

pub type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<FastHasher>>;
pub type FastSet<T> = HashSet<T, BuildHasherDefault<FastHasher>>;

/// Compact bottom-up operator feature bitmask cached per interned [`PlanId`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PlanFeatures(u32);

impl PlanFeatures {
    pub const EMPTY: Self = Self(0);
    pub const HAS_CTE: Self = Self(1 << 0);
    pub const HAS_SUBQUERY_OR_OUTER: Self = Self(1 << 1);
    pub const HAS_WINDOW: Self = Self(1 << 2);
    pub const HAS_JOIN: Self = Self(1 << 3);
    pub const HAS_NON_INNER_JOIN: Self = Self(1 << 4);
    pub const HAS_CROSS_JOIN: Self = Self(1 << 5);
    pub const HAS_AGGREGATE: Self = Self(1 << 6);
    pub const HAS_FILTER: Self = Self(1 << 7);
    pub const HAS_LIMIT: Self = Self(1 << 8);
    pub const HAS_SORT: Self = Self(1 << 9);
    pub const HAS_UNION: Self = Self(1 << 10);
    pub const HAS_PROJECT: Self = Self(1 << 11);
    pub const HAS_EMPTY_VALUES: Self = Self(1 << 12);
    pub const HAS_JOIN_CONDITION: Self = Self(1 << 13);
    pub const HAS_TABLE_SCAN_FILTER: Self = Self(1 << 14);
    pub const HAS_UNNEST: Self = Self(1 << 15);
    pub const HAS_INNER_OR_CROSS_JOIN: Self = Self(1 << 16);

    #[inline]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    #[inline]
    pub const fn intersects(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }

    fn compute_shallow(plan: &LogicalPlan) -> Self {
        let mut bits = 0u32;
        let check_subquery = |e: &Expr| {
            e.any_expr(&mut |node| {
                matches!(
                    node,
                    Expr::ScalarSubquery(_)
                        | Expr::Exists { .. }
                        | Expr::InSubquery { .. }
                        | Expr::OuterColumn { .. }
                )
            })
        };
        match plan {
            LogicalPlan::TableScan(spec) => {
                if !spec.filters.is_empty() {
                    bits |= Self::HAS_TABLE_SCAN_FILTER.0;
                    if spec.filters.iter().any(check_subquery) {
                        bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                    }
                }
            }
            LogicalPlan::Filter { predicate, .. } => {
                bits |= Self::HAS_FILTER.0;
                if check_subquery(predicate) {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
            LogicalPlan::Project { exprs, .. } => {
                bits |= Self::HAS_PROJECT.0;
                if exprs.iter().any(check_subquery) {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
            LogicalPlan::Aggregate {
                group_exprs,
                aggr_exprs,
                ..
            } => {
                bits |= Self::HAS_AGGREGATE.0;
                if group_exprs.iter().any(check_subquery) || aggr_exprs.iter().any(check_subquery) {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
            LogicalPlan::Join {
                kind, condition, ..
            } => {
                bits |= Self::HAS_JOIN.0;
                match kind {
                    JoinKind::Regular(crate::JoinType::Inner) => {
                        bits |= Self::HAS_INNER_OR_CROSS_JOIN.0;
                    }
                    JoinKind::Regular(crate::JoinType::Cross) => {
                        bits |= Self::HAS_CROSS_JOIN.0 | Self::HAS_INNER_OR_CROSS_JOIN.0;
                    }
                    JoinKind::Regular(_) => {
                        bits |= Self::HAS_NON_INNER_JOIN.0;
                    }
                    JoinKind::Asof(spec) => {
                        bits |= Self::HAS_NON_INNER_JOIN.0;
                        if check_subquery(&spec.left_time) || check_subquery(&spec.right_time) {
                            bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                        }
                    }
                    JoinKind::MarkIn(spec) => {
                        bits |= Self::HAS_NON_INNER_JOIN.0;
                        if check_subquery(&spec.left_expr) || check_subquery(&spec.right_expr) {
                            bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                        }
                    }
                }
                if let Some(cond) = condition {
                    bits |= Self::HAS_JOIN_CONDITION.0;
                    if check_subquery(cond) {
                        bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                    }
                }
            }
            LogicalPlan::Sort { exprs, .. } => {
                bits |= Self::HAS_SORT.0;
                if exprs.iter().any(|s| check_subquery(&s.expr)) {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
            LogicalPlan::Limit { .. } => {
                bits |= Self::HAS_LIMIT.0;
            }
            LogicalPlan::Window { window_exprs, .. } => {
                bits |= Self::HAS_WINDOW.0;
                if window_exprs
                    .iter()
                    .any(|w| w.expressions().any(check_subquery))
                {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
            LogicalPlan::Union { .. } => {
                bits |= Self::HAS_UNION.0;
            }
            LogicalPlan::Values { rows, .. } => {
                if rows.is_empty() {
                    bits |= Self::HAS_EMPTY_VALUES.0;
                }
            }
            LogicalPlan::WithCtes { .. } | LogicalPlan::CteRef { .. } => {
                bits |= Self::HAS_CTE.0;
            }
            LogicalPlan::Unnest {
                exprs, outer_on, ..
            } => {
                bits |= Self::HAS_UNNEST.0;
                if exprs.iter().any(check_subquery) || outer_on.as_ref().is_some_and(check_subquery)
                {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
        }
        Self(bits)
    }
}

impl FastHasher {
    const K: u64 = 0x517c_c1b7_2722_0a95;

    #[inline]
    fn mix(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(Self::K);
    }
}

impl Hasher for FastHasher {
    #[inline]
    fn finish(&self) -> u64 {
        let mut x = self.0;
        x ^= x >> 33;
        x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
        x ^= x >> 33;
        x
    }

    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while bytes.len() >= 8 {
            let chunk = u64::from_ne_bytes(bytes[..8].try_into().unwrap());
            self.mix(chunk);
            bytes = &bytes[8..];
        }
        if bytes.len() >= 4 {
            let chunk = u32::from_ne_bytes(bytes[..4].try_into().unwrap());
            self.mix(u64::from(chunk));
            bytes = &bytes[4..];
        }
        for &b in bytes {
            self.mix(u64::from(b));
        }
    }

    #[inline]
    fn write_u8(&mut self, i: u8) {
        self.mix(u64::from(i));
    }

    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.mix(u64::from(i));
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.mix(i);
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.mix(i as u64);
    }
}

// ---------------------------------------------------------------------------
// Physical bit-exact hashing and equality (aligned with `same_physical_expr`)
// ---------------------------------------------------------------------------

pub fn physical_scalar_eq(a: &ScalarValue, b: &ScalarValue) -> bool {
    use ScalarValue::*;
    match (a, b) {
        (Boolean(x), Boolean(y)) => x == y,
        (Int8(x), Int8(y)) => x == y,
        (Int16(x), Int16(y)) => x == y,
        (Int32(x), Int32(y)) => x == y,
        (Int64(x), Int64(y)) => x == y,
        (UInt8(x), UInt8(y)) => x == y,
        (UInt16(x), UInt16(y)) => x == y,
        (UInt32(x), UInt32(y)) => x == y,
        (UInt64(x), UInt64(y)) => x == y,
        (Float32(x), Float32(y)) => x.to_bits() == y.to_bits(),
        (Float64(x), Float64(y)) => x.to_bits() == y.to_bits(),
        (Decimal128(v, p, s), Decimal128(w, q, t)) => (v, p, s) == (w, q, t),
        (Utf8(x), Utf8(y)) => x == y,
        (Binary(x), Binary(y)) => x == y,
        (Date32(x), Date32(y)) => x == y,
        (TimestampMicros(x), TimestampMicros(y)) => x == y,
        (Variant(x), Variant(y)) => x.as_bytes() == y.as_bytes(),
        (Null(x), Null(y)) => x == y,
        _ => false,
    }
}

fn physical_scalar_hash<H: Hasher>(v: &ScalarValue, state: &mut H) {
    use ScalarValue::*;
    std::mem::discriminant(v).hash(state);
    match v {
        Boolean(x) => x.hash(state),
        Int8(x) => x.hash(state),
        Int16(x) => x.hash(state),
        Int32(x) => x.hash(state),
        Int64(x) => x.hash(state),
        UInt8(x) => x.hash(state),
        UInt16(x) => x.hash(state),
        UInt32(x) => x.hash(state),
        UInt64(x) => x.hash(state),
        Float32(x) => x.to_bits().hash(state),
        Float64(x) => x.to_bits().hash(state),
        Decimal128(v, p, s) => {
            v.hash(state);
            p.hash(state);
            s.hash(state);
        }
        Utf8(x) => x.hash(state),
        Binary(x) => x.hash(state),
        Date32(x) => x.hash(state),
        TimestampMicros(x) => x.hash(state),
        Variant(x) => x.as_bytes().hash(state),
        Null(dt) => dt.hash(state),
        _ => v.hash(state),
    }
}

fn physical_field_eq(a: &Field, b: &Field) -> bool {
    a.id == b.id
        && a.nullable == b.nullable
        && a.name == b.name
        && a.qualifier == b.qualifier
        && a.data_type == b.data_type
}

#[inline]
fn physical_field_hash<H: Hasher>(f: &Field, state: &mut H) {
    if let Some(id) = f.id
        && id.is_bound()
    {
        let packed = (u64::from(id.0) << 32)
            | ((u64::from(f.nullable)) << 31)
            | ((f.name.len() as u64 & 0x7fff) << 16)
            | (f.qualifier.as_ref().map_or(0u64, |q| (q.len() as u64) + 1) & 0xffff);
        state.write_u64(packed);
        std::mem::discriminant(&f.data_type).hash(state);
    } else {
        f.id.hash(state);
        f.qualifier.hash(state);
        f.name.hash(state);
        f.data_type.hash(state);
        f.nullable.hash(state);
    }
}

fn physical_schema_eq(a: &Schema, b: &Schema) -> bool {
    a.fields.len() == b.fields.len()
        && a.fields
            .iter()
            .zip(&b.fields)
            .all(|(x, y)| physical_field_eq(x, y))
}

fn physical_schema_hash<H: Hasher>(s: &Schema, state: &mut H) {
    s.fields.len().hash(state);
    for f in &s.fields {
        physical_field_hash(f, state);
    }
}

fn physical_range_offset_eq(a: RangeOffset, b: RangeOffset) -> bool {
    match (a, b) {
        (RangeOffset::Exact(n1, s1), RangeOffset::Exact(n2, s2)) => (n1, s1) == (n2, s2),
        (RangeOffset::Float(f1), RangeOffset::Float(f2)) => f1.0.to_bits() == f2.0.to_bits(),
        (
            RangeOffset::Interval {
                months: m1,
                micros: u1,
            },
            RangeOffset::Interval {
                months: m2,
                micros: u2,
            },
        ) => (m1, u1) == (m2, u2),
        _ => false,
    }
}

fn physical_range_offset_hash<H: Hasher>(r: RangeOffset, state: &mut H) {
    std::mem::discriminant(&r).hash(state);
    match r {
        RangeOffset::Exact(n, s) => {
            n.hash(state);
            s.hash(state);
        }
        RangeOffset::Float(f) => f.0.to_bits().hash(state),
        RangeOffset::Interval { months, micros } => {
            months.hash(state);
            micros.hash(state);
        }
    }
}

fn physical_frame_bound_eq(a: WindowFrameBound, b: WindowFrameBound) -> bool {
    use WindowFrameBound::*;
    match (a, b) {
        (UnboundedPreceding, UnboundedPreceding)
        | (CurrentRow, CurrentRow)
        | (UnboundedFollowing, UnboundedFollowing) => true,
        (Preceding(x), Preceding(y)) | (Following(x), Following(y)) => x == y,
        (RangePreceding(x), RangePreceding(y)) | (RangeFollowing(x), RangeFollowing(y)) => {
            physical_range_offset_eq(x, y)
        }
        _ => false,
    }
}

fn physical_frame_bound_hash<H: Hasher>(b: WindowFrameBound, state: &mut H) {
    use WindowFrameBound::*;
    std::mem::discriminant(&b).hash(state);
    match b {
        UnboundedPreceding | CurrentRow | UnboundedFollowing => {}
        Preceding(n) | Following(n) => n.hash(state),
        RangePreceding(r) | RangeFollowing(r) => physical_range_offset_hash(r, state),
    }
}

fn physical_window_frame_eq(a: &WindowFrame, b: &WindowFrame) -> bool {
    a.units == b.units
        && physical_frame_bound_eq(a.start, b.start)
        && physical_frame_bound_eq(a.end, b.end)
}

fn physical_window_frame_hash<H: Hasher>(f: &WindowFrame, state: &mut H) {
    f.units.hash(state);
    physical_frame_bound_hash(f.start, state);
    physical_frame_bound_hash(f.end, state);
}

fn physical_sort_expr_eq(a: &SortExpr, b: &SortExpr) -> bool {
    a.asc == b.asc && a.nulls_first == b.nulls_first && physical_expr_eq(&a.expr, &b.expr)
}

fn physical_sort_expr_hash<H: Hasher>(s: &SortExpr, state: &mut H) {
    s.asc.hash(state);
    s.nulls_first.hash(state);
    physical_expr_hash(&s.expr, state);
}

fn physical_window_expr_eq(a: &WindowExpr, b: &WindowExpr) -> bool {
    a.func == b.func
        && a.ignore_nulls == b.ignore_nulls
        && a.data_type == b.data_type
        && match (&a.frame, &b.frame) {
            (Some(fa), Some(fb)) => physical_window_frame_eq(fa, fb),
            (None, None) => true,
            _ => false,
        }
        && a.args.len() == b.args.len()
        && a.args
            .iter()
            .zip(&b.args)
            .all(|(x, y)| physical_expr_eq(x, y))
        && a.partition_by.len() == b.partition_by.len()
        && a.partition_by
            .iter()
            .zip(&b.partition_by)
            .all(|(x, y)| physical_expr_eq(x, y))
        && a.order_by.len() == b.order_by.len()
        && a.order_by
            .iter()
            .zip(&b.order_by)
            .all(|(x, y)| physical_sort_expr_eq(x, y))
        && match (&a.filter, &b.filter) {
            (Some(fa), Some(fb)) => physical_expr_eq(fa, fb),
            (None, None) => true,
            _ => false,
        }
}

fn physical_window_expr_hash<H: Hasher>(w: &WindowExpr, state: &mut H) {
    w.func.hash(state);
    w.ignore_nulls.hash(state);
    w.data_type.hash(state);
    if let Some(frame) = &w.frame {
        1u8.hash(state);
        physical_window_frame_hash(frame, state);
    } else {
        0u8.hash(state);
    }
    w.args.len().hash(state);
    for e in &w.args {
        physical_expr_hash(e, state);
    }
    w.partition_by.len().hash(state);
    for e in &w.partition_by {
        physical_expr_hash(e, state);
    }
    w.order_by.len().hash(state);
    for s in &w.order_by {
        physical_sort_expr_hash(s, state);
    }
    if let Some(f) = &w.filter {
        1u8.hash(state);
        physical_expr_hash(f, state);
    } else {
        0u8.hash(state);
    }
}

#[stacksafe]
pub fn physical_expr_eq(a: &Expr, b: &Expr) -> bool {
    use Expr::*;
    match (a, b) {
        (
            Column {
                id: ia,
                qualifier: qa,
                name: na,
                data_type: ta,
            },
            Column {
                id: ib,
                qualifier: qb,
                name: nb,
                data_type: tb,
            },
        ) => ia == ib && qa == qb && na == nb && ta == tb,
        (
            OuterColumn {
                id: ia,
                qualifier: qa,
                name: na,
                data_type: ta,
                nullable: nla,
                depth: da,
            },
            OuterColumn {
                id: ib,
                qualifier: qb,
                name: nb,
                data_type: tb,
                nullable: nlb,
                depth: db,
            },
        ) => ia == ib && qa == qb && na == nb && ta == tb && nla == nlb && da == db,
        (Literal(x), Literal(y)) => physical_scalar_eq(x, y),
        (
            BinaryExpr {
                left: la,
                op: oa,
                right: ra,
                data_type: ta,
            },
            BinaryExpr {
                left: lb,
                op: ob,
                right: rb,
                data_type: tb,
            },
        ) => oa == ob && ta == tb && physical_expr_eq(la, lb) && physical_expr_eq(ra, rb),
        (
            UnaryExpr {
                op: oa,
                expr: ea,
                data_type: ta,
            },
            UnaryExpr {
                op: ob,
                expr: eb,
                data_type: tb,
            },
        ) => oa == ob && ta == tb && physical_expr_eq(ea, eb),
        (
            Cast {
                expr: ea,
                data_type: ta,
            },
            Cast {
                expr: eb,
                data_type: tb,
            },
        )
        | (
            TryCast {
                expr: ea,
                data_type: ta,
            },
            TryCast {
                expr: eb,
                data_type: tb,
            },
        ) => ta == tb && physical_expr_eq(ea, eb),
        (Try(ea), Try(eb)) | (IsNull(ea), IsNull(eb)) | (IsNotNull(ea), IsNotNull(eb)) => {
            physical_expr_eq(ea, eb)
        }
        (
            Aggregate {
                func: fa,
                args: aa,
                order_by: oa,
                distinct: da,
                ignore_nulls: ia,
                limit: la,
                filter: fla,
                data_type: ta,
            },
            Aggregate {
                func: fb,
                args: ab,
                order_by: ob,
                distinct: db,
                ignore_nulls: ib,
                limit: lb,
                filter: flb,
                data_type: tb,
            },
        ) => {
            fa == fb
                && da == db
                && ia == ib
                && la == lb
                && ta == tb
                && aa.len() == ab.len()
                && aa.iter().zip(ab).all(|(x, y)| physical_expr_eq(x, y))
                && oa.len() == ob.len()
                && oa.iter().zip(ob).all(|(x, y)| physical_sort_expr_eq(x, y))
                && match (fla, flb) {
                    (Some(x), Some(y)) => physical_expr_eq(x, y),
                    (None, None) => true,
                    _ => false,
                }
        }
        (
            ScalarFunction {
                func: fa,
                args: aa,
                data_type: ta,
            },
            ScalarFunction {
                func: fb,
                args: ab,
                data_type: tb,
            },
        ) => {
            fa == fb
                && ta == tb
                && aa.len() == ab.len()
                && aa.iter().zip(ab).all(|(x, y)| physical_expr_eq(x, y))
        }
        (
            Case {
                operand: oa,
                when_then: wta,
                else_expr: ea,
                data_type: ta,
            },
            Case {
                operand: ob,
                when_then: wtb,
                else_expr: eb,
                data_type: tb,
            },
        ) => {
            ta == tb
                && match (oa, ob) {
                    (Some(x), Some(y)) => physical_expr_eq(x, y),
                    (None, None) => true,
                    _ => false,
                }
                && wta.len() == wtb.len()
                && wta.iter().zip(wtb).all(|((w1, t1), (w2, t2))| {
                    physical_expr_eq(w1, w2) && physical_expr_eq(t1, t2)
                })
                && match (ea, eb) {
                    (Some(x), Some(y)) => physical_expr_eq(x, y),
                    (None, None) => true,
                    _ => false,
                }
        }
        (
            Between {
                expr: ea,
                negated: na,
                low: la,
                high: ha,
            },
            Between {
                expr: eb,
                negated: nb,
                low: lb,
                high: hb,
            },
        ) => {
            na == nb
                && physical_expr_eq(ea, eb)
                && physical_expr_eq(la, lb)
                && physical_expr_eq(ha, hb)
        }
        (
            InList {
                expr: ea,
                list: la,
                negated: na,
            },
            InList {
                expr: eb,
                list: lb,
                negated: nb,
            },
        ) => {
            na == nb
                && physical_expr_eq(ea, eb)
                && la.len() == lb.len()
                && la.iter().zip(lb).all(|(x, y)| physical_expr_eq(x, y))
        }
        (ScalarSubquery(pa), ScalarSubquery(pb)) => physical_plan_eq_deep(pa, pb),
        (
            Exists {
                subquery: pa,
                negated: na,
            },
            Exists {
                subquery: pb,
                negated: nb,
            },
        ) => na == nb && physical_plan_eq_deep(pa, pb),
        (
            InSubquery {
                comparison: ca,
                expr: ea,
                subquery: pa,
                negated: na,
            },
            InSubquery {
                comparison: cb,
                expr: eb,
                subquery: pb,
                negated: nb,
            },
        ) => ca == cb && na == nb && physical_expr_eq(ea, eb) && physical_plan_eq_deep(pa, pb),
        _ => false,
    }
}

#[stacksafe]
pub fn physical_expr_hash<H: Hasher>(e: &Expr, state: &mut H) {
    use Expr::*;
    std::mem::discriminant(e).hash(state);
    match e {
        Column {
            id,
            qualifier,
            name,
            data_type,
        } => {
            if id.is_bound() {
                let packed = (u64::from(id.0) << 32)
                    | ((name.len() as u64 & 0xffff) << 16)
                    | (qualifier.as_ref().map_or(0u64, |q| (q.len() as u64) + 1) & 0xffff);
                state.write_u64(packed);
                std::mem::discriminant(data_type).hash(state);
            } else {
                id.hash(state);
                qualifier.hash(state);
                name.hash(state);
                data_type.hash(state);
            }
        }
        OuterColumn {
            id,
            qualifier,
            name,
            data_type,
            nullable,
            depth,
        } => {
            id.hash(state);
            qualifier.hash(state);
            name.hash(state);
            data_type.hash(state);
            nullable.hash(state);
            depth.hash(state);
        }
        Literal(v) => physical_scalar_hash(v, state),
        BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            op.hash(state);
            data_type.hash(state);
            physical_expr_hash(left, state);
            physical_expr_hash(right, state);
        }
        UnaryExpr {
            op,
            expr,
            data_type,
        } => {
            op.hash(state);
            data_type.hash(state);
            physical_expr_hash(expr, state);
        }
        Cast { expr, data_type } | TryCast { expr, data_type } => {
            data_type.hash(state);
            physical_expr_hash(expr, state);
        }
        Try(expr) | IsNull(expr) | IsNotNull(expr) => physical_expr_hash(expr, state),
        Aggregate {
            func,
            args,
            order_by,
            distinct,
            ignore_nulls,
            limit,
            filter,
            data_type,
        } => {
            func.hash(state);
            distinct.hash(state);
            ignore_nulls.hash(state);
            limit.hash(state);
            data_type.hash(state);
            args.len().hash(state);
            for a in args {
                physical_expr_hash(a, state);
            }
            order_by.len().hash(state);
            for s in order_by {
                physical_sort_expr_hash(s, state);
            }
            if let Some(f) = filter {
                1u8.hash(state);
                physical_expr_hash(f, state);
            } else {
                0u8.hash(state);
            }
        }
        ScalarFunction {
            func,
            args,
            data_type,
        } => {
            func.hash(state);
            data_type.hash(state);
            args.len().hash(state);
            for a in args {
                physical_expr_hash(a, state);
            }
        }
        Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } => {
            data_type.hash(state);
            if let Some(op) = operand {
                1u8.hash(state);
                physical_expr_hash(op, state);
            } else {
                0u8.hash(state);
            }
            when_then.len().hash(state);
            for (w, t) in when_then {
                physical_expr_hash(w, state);
                physical_expr_hash(t, state);
            }
            if let Some(el) = else_expr {
                1u8.hash(state);
                physical_expr_hash(el, state);
            } else {
                0u8.hash(state);
            }
        }
        Between {
            expr,
            negated,
            low,
            high,
        } => {
            negated.hash(state);
            physical_expr_hash(expr, state);
            physical_expr_hash(low, state);
            physical_expr_hash(high, state);
        }
        InList {
            expr,
            list,
            negated,
        } => {
            negated.hash(state);
            physical_expr_hash(expr, state);
            list.len().hash(state);
            for item in list {
                physical_expr_hash(item, state);
            }
        }
        ScalarSubquery(sub) => physical_plan_hash_deep(sub, state),
        Exists { subquery, negated } => {
            negated.hash(state);
            physical_plan_hash_deep(subquery, state);
        }
        InSubquery {
            comparison,
            expr,
            subquery,
            negated,
        } => {
            comparison.hash(state);
            negated.hash(state);
            physical_expr_hash(expr, state);
            physical_plan_hash_deep(subquery, state);
        }
    }
}

fn physical_join_kind_eq(a: &JoinKind, b: &JoinKind) -> bool {
    match (a, b) {
        (JoinKind::Regular(x), JoinKind::Regular(y)) => x == y,
        (JoinKind::Asof(x), JoinKind::Asof(y)) => {
            x.join_type == y.join_type
                && x.match_op == y.match_op
                && physical_expr_eq(&x.left_time, &y.left_time)
                && physical_expr_eq(&x.right_time, &y.right_time)
        }
        (JoinKind::MarkIn(x), JoinKind::MarkIn(y)) => {
            physical_expr_eq(&x.left_expr, &y.left_expr)
                && physical_expr_eq(&x.right_expr, &y.right_expr)
        }
        _ => false,
    }
}

fn physical_join_kind_hash<H: Hasher>(k: &JoinKind, state: &mut H) {
    std::mem::discriminant(k).hash(state);
    match k {
        JoinKind::Regular(jt) => jt.hash(state),
        JoinKind::Asof(spec) => {
            spec.join_type.hash(state);
            spec.match_op.hash(state);
            physical_expr_hash(&spec.left_time, state);
            physical_expr_hash(&spec.right_time, state);
        }
        JoinKind::MarkIn(spec) => {
            physical_expr_hash(&spec.left_expr, state);
            physical_expr_hash(&spec.right_expr, state);
        }
    }
}

fn physical_scan_eq(a: &TableScanSpec, b: &TableScanSpec) -> bool {
    a.table_name == b.table_name
        && a.projection == b.projection
        && a.limit == b.limit
        && a.key_sets == b.key_sets
        && physical_schema_eq(&a.schema, &b.schema)
        && a.filters.len() == b.filters.len()
        && a.filters
            .iter()
            .zip(&b.filters)
            .all(|(x, y)| physical_expr_eq(x, y))
}

fn physical_scan_hash<H: Hasher>(s: &TableScanSpec, state: &mut H) {
    s.table_name.hash(state);
    s.projection.hash(state);
    s.limit.hash(state);
    s.key_sets.hash(state);
    physical_schema_hash(&s.schema, state);
    s.filters.len().hash(state);
    for f in &s.filters {
        physical_expr_hash(f, state);
    }
}

fn physical_rows_eq(a: &[Vec<ScalarValue>], b: &[Vec<ScalarValue>]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(ra, rb)| {
            ra.len() == rb.len() && ra.iter().zip(rb).all(|(x, y)| physical_scalar_eq(x, y))
        })
}

fn physical_rows_hash<H: Hasher>(rows: &[Vec<ScalarValue>], state: &mut H) {
    rows.len().hash(state);
    for row in rows {
        row.len().hash(state);
        for val in row {
            physical_scalar_hash(val, state);
        }
    }
}

#[stacksafe]
fn physical_plan_eq_deep(a: &LogicalPlan, b: &LogicalPlan) -> bool {
    use LogicalPlan::*;
    match (a, b) {
        (TableScan(sa), TableScan(sb)) => physical_scan_eq(sa, sb),
        (
            Values {
                schema: sa,
                rows: ra,
            },
            Values {
                schema: sb,
                rows: rb,
            },
        ) => physical_schema_eq(sa, sb) && physical_rows_eq(ra, rb),
        (CteRef { id: ia, schema: sa }, CteRef { id: ib, schema: sb }) => {
            ia == ib && physical_schema_eq(sa, sb)
        }
        (
            WithCtes {
                ctes: ca,
                body: body_a,
            },
            WithCtes {
                ctes: cb,
                body: body_b,
            },
        ) => {
            ca.len() == cb.len()
                && ca.iter().zip(cb).all(|(x, y)| {
                    x.id == y.id
                        && x.materialized == y.materialized
                        && physical_plan_eq_deep(&x.plan, &y.plan)
                })
                && physical_plan_eq_deep(body_a, body_b)
        }
        (
            Filter {
                input: ia,
                predicate: pa,
            },
            Filter {
                input: ib,
                predicate: pb,
            },
        ) => physical_expr_eq(pa, pb) && physical_plan_eq_deep(ia, ib),
        (
            Project {
                input: ia,
                exprs: ea,
                schema: sa,
            },
            Project {
                input: ib,
                exprs: eb,
                schema: sb,
            },
        ) => {
            physical_schema_eq(sa, sb)
                && ea.len() == eb.len()
                && ea.iter().zip(eb).all(|(x, y)| physical_expr_eq(x, y))
                && physical_plan_eq_deep(ia, ib)
        }
        (
            Aggregate {
                default_groups: da,
                input: ia,
                group_exprs: ga,
                grouping_sets: gsa,
                aggr_exprs: aa,
                schema: sa,
            },
            Aggregate {
                default_groups: db,
                input: ib,
                group_exprs: gb,
                grouping_sets: gsb,
                aggr_exprs: ab,
                schema: sb,
            },
        ) => {
            gsa == gsb
                && physical_schema_eq(sa, sb)
                && physical_rows_eq(da, db)
                && ga.len() == gb.len()
                && ga.iter().zip(gb).all(|(x, y)| physical_expr_eq(x, y))
                && aa.len() == ab.len()
                && aa.iter().zip(ab).all(|(x, y)| physical_expr_eq(x, y))
                && physical_plan_eq_deep(ia, ib)
        }
        (
            Join {
                left: la,
                right: ra,
                kind: ka,
                condition: ca,
                schema: sa,
            },
            Join {
                left: lb,
                right: rb,
                kind: kb,
                condition: cb,
                schema: sb,
            },
        ) => {
            physical_join_kind_eq(ka, kb)
                && physical_schema_eq(sa, sb)
                && match (ca, cb) {
                    (Some(x), Some(y)) => physical_expr_eq(x, y),
                    (None, None) => true,
                    _ => false,
                }
                && physical_plan_eq_deep(la, lb)
                && physical_plan_eq_deep(ra, rb)
        }
        (
            Sort {
                input: ia,
                exprs: ea,
            },
            Sort {
                input: ib,
                exprs: eb,
            },
        ) => {
            ea.len() == eb.len()
                && ea.iter().zip(eb).all(|(x, y)| physical_sort_expr_eq(x, y))
                && physical_plan_eq_deep(ia, ib)
        }
        (
            Limit {
                input: ia,
                skip: sa,
                fetch: fa,
            },
            Limit {
                input: ib,
                skip: sb,
                fetch: fb,
            },
        ) => sa == sb && fa == fb && physical_plan_eq_deep(ia, ib),
        (
            Union {
                inputs: ia,
                schema: sa,
            },
            Union {
                inputs: ib,
                schema: sb,
            },
        ) => {
            physical_schema_eq(sa, sb)
                && ia.len() == ib.len()
                && ia.iter().zip(ib).all(|(x, y)| physical_plan_eq_deep(x, y))
        }
        (
            Window {
                input: ia,
                window_exprs: wa,
                partition_limit: pla,
                schema: sa,
            },
            Window {
                input: ib,
                window_exprs: wb,
                partition_limit: plb,
                schema: sb,
            },
        ) => {
            pla == plb
                && physical_schema_eq(sa, sb)
                && wa.len() == wb.len()
                && wa
                    .iter()
                    .zip(wb)
                    .all(|(x, y)| physical_window_expr_eq(x, y))
                && physical_plan_eq_deep(ia, ib)
        }
        (
            Unnest {
                outer_on: oa,
                input: ia,
                exprs: ea,
                fields: fa,
            },
            Unnest {
                outer_on: ob,
                input: ib,
                exprs: eb,
                fields: fb,
            },
        ) => {
            fa.len() == fb.len()
                && fa.iter().zip(fb).all(|(x, y)| physical_field_eq(x, y))
                && match (oa, ob) {
                    (Some(x), Some(y)) => physical_expr_eq(x, y),
                    (None, None) => true,
                    _ => false,
                }
                && ea.len() == eb.len()
                && ea.iter().zip(eb).all(|(x, y)| physical_expr_eq(x, y))
                && physical_plan_eq_deep(ia, ib)
        }
        _ => false,
    }
}

#[stacksafe]
fn physical_plan_hash_deep<H: Hasher>(plan: &LogicalPlan, state: &mut H) {
    hash_shallow_op(plan, state);
    let Ok(()) = plan.try_for_each_child(|child| {
        physical_plan_hash_deep(child, state);
        Ok::<_, std::convert::Infallible>(())
    });
}

fn hash_shallow_op<H: Hasher>(plan: &LogicalPlan, state: &mut H) {
    use LogicalPlan::*;
    std::mem::discriminant(plan).hash(state);
    match plan {
        TableScan(spec) => physical_scan_hash(spec, state),
        Values { schema, rows } => {
            physical_schema_hash(schema, state);
            physical_rows_hash(rows, state);
        }
        CteRef { id, schema } => {
            id.hash(state);
            physical_schema_hash(schema, state);
        }
        WithCtes { ctes, .. } => {
            ctes.len().hash(state);
            for cte in ctes {
                cte.id.hash(state);
                cte.materialized.hash(state);
            }
        }
        Filter { predicate, .. } => physical_expr_hash(predicate, state),
        Project { exprs, schema, .. } => {
            physical_schema_hash(schema, state);
            exprs.len().hash(state);
            for e in exprs {
                physical_expr_hash(e, state);
            }
        }
        Aggregate {
            default_groups,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            schema,
            ..
        } => {
            physical_schema_hash(schema, state);
            grouping_sets.hash(state);
            physical_rows_hash(default_groups, state);
            group_exprs.len().hash(state);
            for e in group_exprs {
                physical_expr_hash(e, state);
            }
            aggr_exprs.len().hash(state);
            for e in aggr_exprs {
                physical_expr_hash(e, state);
            }
        }
        Join {
            kind,
            condition,
            schema,
            ..
        } => {
            physical_join_kind_hash(kind, state);
            physical_schema_hash(schema, state);
            if let Some(c) = condition {
                1u8.hash(state);
                physical_expr_hash(c, state);
            } else {
                0u8.hash(state);
            }
        }
        Sort { exprs, .. } => {
            exprs.len().hash(state);
            for s in exprs {
                physical_sort_expr_hash(s, state);
            }
        }
        Limit { skip, fetch, .. } => {
            skip.hash(state);
            fetch.hash(state);
        }
        Union { schema, .. } => physical_schema_hash(schema, state),
        Window {
            window_exprs,
            partition_limit,
            schema,
            ..
        } => {
            partition_limit.hash(state);
            physical_schema_hash(schema, state);
            window_exprs.len().hash(state);
            for w in window_exprs {
                physical_window_expr_hash(w, state);
            }
        }
        Unnest {
            outer_on,
            exprs,
            fields,
            ..
        } => {
            if let Some(on) = outer_on {
                1u8.hash(state);
                physical_expr_hash(on, state);
            } else {
                0u8.hash(state);
            }
            fields.len().hash(state);
            for f in fields {
                physical_field_hash(f, state);
            }
            exprs.len().hash(state);
            for e in exprs {
                physical_expr_hash(e, state);
            }
        }
    }
}

struct TableScanSnapshot {
    table_name: String,
    schema: Arc<Schema>,
    projection: Option<Vec<usize>>,
    filters: Vec<Expr>,
    limit: Option<usize>,
    key_sets: Vec<crate::ScanKeySet>,
}

impl TableScanSnapshot {
    fn matches_spec(&self, b: &TableScanSpec) -> bool {
        self.table_name == b.table_name
            && self.projection == b.projection
            && self.limit == b.limit
            && self.key_sets == b.key_sets
            && physical_schema_eq(&self.schema, &b.schema)
            && self.filters.len() == b.filters.len()
            && self
                .filters
                .iter()
                .zip(&b.filters)
                .all(|(x, y)| physical_expr_eq(x, y))
    }
}

/// Shallow operator snapshot storing ONLY the node's own metadata (never child subtrees).
/// Allocated strictly on intern miss so cache hits perform zero heap allocations.
enum PlanOpSnapshot {
    TableScan(TableScanSnapshot),
    Values {
        rows: Vec<Vec<ScalarValue>>,
    },
    CteRef {
        id: u64,
    },
    WithCtes {
        cte_meta: Vec<(u64, bool)>,
    },
    Filter {
        predicate: Expr,
    },
    Project {
        exprs: Vec<Expr>,
    },
    Aggregate {
        default_groups: Vec<Vec<ScalarValue>>,
        group_exprs: Vec<Expr>,
        grouping_sets: Vec<GroupingSet>,
        aggr_exprs: Vec<Expr>,
    },
    Join {
        kind: JoinKind,
        condition: Option<Expr>,
    },
    Sort {
        exprs: Vec<SortExpr>,
    },
    Limit {
        skip: usize,
        fetch: Option<usize>,
    },
    Union,
    Window {
        window_exprs: Vec<WindowExpr>,
        partition_limit: Option<usize>,
    },
    Unnest {
        outer_on: Option<Expr>,
        exprs: Vec<Expr>,
        fields: Vec<Field>,
    },
}

impl PlanOpSnapshot {
    fn from_plan(plan: &LogicalPlan, base_schema: Option<Arc<Schema>>) -> Self {
        use LogicalPlan::*;
        match plan {
            TableScan(spec) => Self::TableScan(TableScanSnapshot {
                table_name: spec.table_name.clone(),
                schema: base_schema.unwrap_or_else(|| Arc::new(spec.schema.clone())),
                projection: spec.projection.clone(),
                filters: spec.filters.clone(),
                limit: spec.limit,
                key_sets: spec.key_sets.clone(),
            }),
            Values { rows, .. } => Self::Values { rows: rows.clone() },
            CteRef { id, .. } => Self::CteRef { id: *id },
            WithCtes { ctes, .. } => Self::WithCtes {
                cte_meta: ctes.iter().map(|c| (c.id, c.materialized)).collect(),
            },
            Filter { predicate, .. } => Self::Filter {
                predicate: predicate.clone(),
            },
            Project { exprs, .. } => Self::Project {
                exprs: exprs.clone(),
            },
            Aggregate {
                default_groups,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                ..
            } => Self::Aggregate {
                default_groups: default_groups.clone(),
                group_exprs: group_exprs.clone(),
                grouping_sets: grouping_sets.clone(),
                aggr_exprs: aggr_exprs.clone(),
            },
            Join {
                kind, condition, ..
            } => Self::Join {
                kind: kind.clone(),
                condition: condition.clone(),
            },
            Sort { exprs, .. } => Self::Sort {
                exprs: exprs.clone(),
            },
            Limit { skip, fetch, .. } => Self::Limit {
                skip: *skip,
                fetch: *fetch,
            },
            Union { .. } => Self::Union,
            Window {
                window_exprs,
                partition_limit,
                ..
            } => Self::Window {
                window_exprs: window_exprs.clone(),
                partition_limit: *partition_limit,
            },
            Unnest {
                outer_on,
                exprs,
                fields,
                ..
            } => Self::Unnest {
                outer_on: outer_on.clone(),
                exprs: exprs.clone(),
                fields: fields.clone(),
            },
        }
    }

    fn matches_physical(&self, entry_schema: &Schema, plan: &LogicalPlan) -> bool {
        use LogicalPlan as P;
        match (self, plan) {
            (Self::TableScan(a), P::TableScan(b)) => a.matches_spec(b),
            (
                Self::Values { rows: ra },
                P::Values {
                    schema: sb,
                    rows: rb,
                },
            ) => physical_schema_eq(entry_schema, sb) && physical_rows_eq(ra, rb),
            (Self::CteRef { id: ia }, P::CteRef { id: ib, schema: sb }) => {
                ia == ib && physical_schema_eq(entry_schema, sb)
            }
            (Self::WithCtes { cte_meta }, P::WithCtes { ctes, .. }) => {
                cte_meta.len() == ctes.len()
                    && cte_meta
                        .iter()
                        .zip(ctes)
                        .all(|(&(id, mat), c)| id == c.id && mat == c.materialized)
            }
            (Self::Filter { predicate: a }, P::Filter { predicate: b, .. }) => {
                physical_expr_eq(a, b)
            }
            (
                Self::Project { exprs: ea },
                P::Project {
                    exprs: eb,
                    schema: sb,
                    ..
                },
            ) => {
                physical_schema_eq(entry_schema, sb)
                    && ea.len() == eb.len()
                    && ea.iter().zip(eb).all(|(x, y)| physical_expr_eq(x, y))
            }
            (
                Self::Aggregate {
                    default_groups: da,
                    group_exprs: ga,
                    grouping_sets: gsa,
                    aggr_exprs: aa,
                },
                P::Aggregate {
                    default_groups: db,
                    group_exprs: gb,
                    grouping_sets: gsb,
                    aggr_exprs: ab,
                    schema: sb,
                    ..
                },
            ) => {
                gsa == gsb
                    && physical_schema_eq(entry_schema, sb)
                    && physical_rows_eq(da, db)
                    && ga.len() == gb.len()
                    && ga.iter().zip(gb).all(|(x, y)| physical_expr_eq(x, y))
                    && aa.len() == ab.len()
                    && aa.iter().zip(ab).all(|(x, y)| physical_expr_eq(x, y))
            }
            (
                Self::Join {
                    kind: ka,
                    condition: ca,
                },
                P::Join {
                    kind: kb,
                    condition: cb,
                    schema: sb,
                    ..
                },
            ) => {
                physical_join_kind_eq(ka, kb)
                    && physical_schema_eq(entry_schema, sb)
                    && match (ca, cb) {
                        (Some(x), Some(y)) => physical_expr_eq(x, y),
                        (None, None) => true,
                        _ => false,
                    }
            }
            (Self::Sort { exprs: ea }, P::Sort { exprs: eb, .. }) => {
                ea.len() == eb.len() && ea.iter().zip(eb).all(|(x, y)| physical_sort_expr_eq(x, y))
            }
            (
                Self::Limit {
                    skip: sa,
                    fetch: fa,
                },
                P::Limit {
                    skip: sb,
                    fetch: fb,
                    ..
                },
            ) => sa == sb && fa == fb,
            (Self::Union, P::Union { schema: sb, .. }) => physical_schema_eq(entry_schema, sb),
            (
                Self::Window {
                    window_exprs: wa,
                    partition_limit: pla,
                },
                P::Window {
                    window_exprs: wb,
                    partition_limit: plb,
                    schema: sb,
                    ..
                },
            ) => {
                pla == plb
                    && physical_schema_eq(entry_schema, sb)
                    && wa.len() == wb.len()
                    && wa
                        .iter()
                        .zip(wb)
                        .all(|(x, y)| physical_window_expr_eq(x, y))
            }
            (
                Self::Unnest {
                    outer_on: oa,
                    exprs: ea,
                    fields: fa,
                },
                P::Unnest {
                    outer_on: ob,
                    exprs: eb,
                    fields: fb,
                    ..
                },
            ) => {
                fa.len() == fb.len()
                    && fa.iter().zip(fb).all(|(x, y)| physical_field_eq(x, y))
                    && match (oa, ob) {
                        (Some(x), Some(y)) => physical_expr_eq(x, y),
                        (None, None) => true,
                        _ => false,
                    }
                    && ea.len() == eb.len()
                    && ea.iter().zip(eb).all(|(x, y)| physical_expr_eq(x, y))
            }
            _ => false,
        }
    }
}

#[derive(Clone)]
enum SmallChildren {
    Zero,
    One(PlanId),
    Two([PlanId; 2]),
    Many(Vec<PlanId>),
}

impl SmallChildren {
    fn from_slice(ids: &[PlanId]) -> Self {
        match ids {
            [] => Self::Zero,
            [a] => Self::One(*a),
            [a, b] => Self::Two([*a, *b]),
            many => Self::Many(many.to_vec()),
        }
    }

    #[inline]
    fn as_slice(&self) -> &[PlanId] {
        match self {
            Self::Zero => &[],
            Self::One(a) => std::slice::from_ref(a),
            Self::Two(pair) => pair.as_slice(),
            Self::Many(v) => v.as_slice(),
        }
    }
}

enum BucketEntry {
    Single(PlanId),
    Many(Vec<PlanId>),
}

impl BucketEntry {
    #[inline]
    fn as_slice(&self) -> &[PlanId] {
        match self {
            Self::Single(id) => std::slice::from_ref(id),
            Self::Many(v) => v.as_slice(),
        }
    }

    fn push(&mut self, id: PlanId) {
        match self {
            Self::Single(first) => {
                let first = *first;
                *self = Self::Many(vec![first, id]);
            }
            Self::Many(v) => v.push(id),
        }
    }
}

struct InternEntry {
    op: PlanOpSnapshot,
    children: SmallChildren,
    schema: Arc<Schema>,
    features: PlanFeatures,
}

type ScopeBinding = Option<(PlanId, ScopeId)>;
type ScopeEdgeKey = (ScopeId, u64, ScopeBinding);

struct ScopeNode {
    parent: ScopeId,
    cte_id: u64,
    /// `None` masks an outer binding for `cte_id` (shadowing / recursive self-reference).
    binding: ScopeBinding,
}

/// Borrowed lexical stack of enclosing CTE definitions enabling true lazy property derivation
/// across `CteRef` boundaries without eagerly deriving properties for unused CTE definitions.
#[derive(Default)]
pub struct CteEnv<'a> {
    parent: Option<&'a CteEnv<'a>>,
    defs: Vec<(u64, PlanId, ScopeId, &'a LogicalPlan)>,
}

impl<'a> CteEnv<'a> {
    pub const fn empty() -> Self {
        Self {
            parent: None,
            defs: Vec::new(),
        }
    }

    pub fn push_defs(
        parent: &'a CteEnv<'a>,
        defs: Vec<(u64, PlanId, ScopeId, &'a LogicalPlan)>,
    ) -> Self {
        Self {
            parent: Some(parent),
            defs,
        }
    }

    pub fn resolve(
        &self,
        plan_id: PlanId,
        scope: ScopeId,
    ) -> Option<(&'a LogicalPlan, &CteEnv<'a>)> {
        for &(_, pid, sid, plan) in self.defs.iter().rev() {
            if pid == plan_id && sid == scope {
                return Some((plan, self));
            }
        }
        self.parent?.resolve(plan_id, scope)
    }
}

/// Per-optimization subtree interner and scoped property / statistics memo.
pub struct PlanMemo {
    entries: Vec<InternEntry>,
    buckets: FastMap<u64, BucketEntry>,
    base_schemas: FastMap<u64, Vec<Arc<Schema>>>,
    scopes: Vec<ScopeNode>,
    scope_edges: FastMap<ScopeEdgeKey, ScopeId>,
    /// Proven logical properties keyed by `(PlanId, ScopeId)` — never reads `StatisticsProvider`.
    props: FastMap<(PlanId, ScopeId), Arc<LogicalProperties>>,
    /// Heuristic cardinality estimates keyed by `(PlanId, ScopeId)` — strictly separated from
    /// `props`.
    stats_cache: FastMap<(PlanId, ScopeId), RowEstimate>,
    /// Rules proven to be a no-op (`changed == false`) on a root `PlanId` in this optimization
    /// pass.
    fixed_rules: FastSet<(PlanId, u16)>,
    /// Context-local bottom-up subtrees proven fixed for a given pure pass tag (`u8`).
    fixed_subtrees: FastSet<(PlanId, ScopeId, u8)>,
    /// Subtrees proven fixed for a statistics-dependent pass tag (`u8`), cleared when statistics
    /// or topology change.
    stats_fixed_subtrees: FastSet<(PlanId, ScopeId, u8)>,
    /// Cached per-subtree boolean facts (e.g. semantic/structural infallibility) keyed by
    /// `(PlanId, ScopeId, fact_tag)`.
    bool_facts: FastMap<(PlanId, ScopeId, u8), bool>,
    counters: MemoStats,
}

impl Default for PlanMemo {
    fn default() -> Self {
        Self::new()
    }
}

impl PlanMemo {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            buckets: FastMap::default(),
            base_schemas: FastMap::default(),
            scopes: vec![ScopeNode {
                parent: ScopeId::EMPTY,
                cte_id: 0,
                binding: None,
            }],
            scope_edges: FastMap::default(),
            props: FastMap::default(),
            stats_cache: FastMap::default(),
            fixed_rules: FastSet::default(),
            fixed_subtrees: FastSet::default(),
            stats_fixed_subtrees: FastSet::default(),
            bool_facts: FastMap::default(),
            counters: MemoStats::default(),
        }
    }

    pub fn stats(&self) -> MemoStats {
        self.counters
    }

    pub fn interned_node_count(&self) -> usize {
        self.entries.len()
    }

    /// Mask any outer binding for `cte_id` while evaluating its own definition (prevents
    /// shadowed outer CTEs from leaking into an inner redefinition or recursive reference).
    pub fn mask_scope(&mut self, parent: ScopeId, cte_id: u64) -> ScopeId {
        if self.resolve_cte(parent, cte_id).is_none() {
            return parent;
        }
        let key = (parent, cte_id, None);
        if let Some(&existing) = self.scope_edges.get(&key) {
            return existing;
        }
        let id = ScopeId(self.scopes.len() as u32);
        self.scopes.push(ScopeNode {
            parent,
            cte_id,
            binding: None,
        });
        self.scope_edges.insert(key, id);
        id
    }

    /// Extend a persistent lexical CTE scope with one definition in O(1).
    pub fn extend_scope(
        &mut self,
        parent: ScopeId,
        cte_id: u64,
        def_plan: PlanId,
        def_scope: ScopeId,
    ) -> ScopeId {
        let binding = Some((def_plan, def_scope));
        let key = (parent, cte_id, binding);
        if let Some(&existing) = self.scope_edges.get(&key) {
            return existing;
        }
        let id = ScopeId(self.scopes.len() as u32);
        self.scopes.push(ScopeNode {
            parent,
            cte_id,
            binding,
        });
        self.scope_edges.insert(key, id);
        id
    }

    /// Resolve a `CteRef` id inside a persistent scope chain.
    pub fn resolve_cte(&self, mut scope: ScopeId, cte_id: u64) -> Option<(PlanId, ScopeId)> {
        while scope != ScopeId::EMPTY {
            let node = &self.scopes[scope.0 as usize];
            if node.cte_id == cte_id {
                return node.binding;
            }
            scope = node.parent;
        }
        None
    }

    /// Intern `plan` bottom-up, returning its canonical physical [`PlanId`].
    #[stacksafe]
    pub fn intern(&mut self, plan: &LogicalPlan) -> PlanId {
        let mut child_buf = [PlanId(0); 2];
        let mut child_vec: Vec<PlanId> = Vec::new();
        let mut count = 0usize;
        let Ok(()) = plan.try_for_each_child(|child| {
            let cid = self.intern(child);
            if count < 2 {
                child_buf[count] = cid;
            } else {
                if count == 2 {
                    child_vec.extend_from_slice(&child_buf);
                }
                child_vec.push(cid);
            }
            count += 1;
            Ok::<_, std::convert::Infallible>(())
        });
        let children: &[PlanId] = if count <= 2 {
            &child_buf[..count]
        } else {
            &child_vec
        };
        self.intern_with_children(plan, children)
    }

    /// Intern every node of `plan` bottom-up once and populate a borrow-scoped pointer map
    /// (`*const LogicalPlan -> PlanId`). Callers must drop `ptrs` before moving or freeing nodes.
    #[stacksafe]
    fn intern_tree_ptrs(
        &mut self,
        plan: &LogicalPlan,
        ptrs: &mut FastMap<usize, PlanId>,
    ) -> PlanId {
        let ptr = std::ptr::from_ref(plan) as usize;
        if let Some(&id) = ptrs.get(&ptr) {
            return id;
        }
        let mut child_buf = [PlanId(0); 2];
        let mut child_vec: Vec<PlanId> = Vec::new();
        let mut count = 0usize;
        let Ok(()) = plan.try_for_each_child(|child| {
            let cid = self.intern_tree_ptrs(child, ptrs);
            if count < 2 {
                child_buf[count] = cid;
            } else {
                if count == 2 {
                    child_vec.extend_from_slice(&child_buf);
                }
                child_vec.push(cid);
            }
            count += 1;
            Ok::<_, std::convert::Infallible>(())
        });
        let children: &[PlanId] = if count <= 2 {
            &child_buf[..count]
        } else {
            &child_vec
        };
        let id = self.intern_with_children(plan, children);
        ptrs.insert(ptr, id);
        id
    }

    /// Intern a single node given its already-interned child [`PlanId`]s.
    /// Zero heap allocations on cache hit.
    pub fn intern_with_children(&mut self, plan: &LogicalPlan, child_ids: &[PlanId]) -> PlanId {
        let mut hasher = FastHasher::default();
        hash_shallow_op(plan, &mut hasher);
        child_ids.len().hash(&mut hasher);
        for &cid in child_ids {
            cid.0.hash(&mut hasher);
        }
        let hash = hasher.finish();
        if let Some(bucket) = self.buckets.get(&hash) {
            for &id in bucket.as_slice() {
                let entry = &self.entries[id.0 as usize];
                if entry.children.as_slice() == child_ids
                    && entry.op.matches_physical(&entry.schema, plan)
                {
                    self.counters.intern_hits += 1;
                    return id;
                }
            }
        }
        self.counters.intern_misses += 1;
        let base_schema = match plan {
            LogicalPlan::TableScan(spec) => Some(self.intern_base_schema(&spec.schema)),
            _ => None,
        };
        let schema = self.derive_schema_from_children(plan, child_ids, base_schema.as_ref());
        let mut features = PlanFeatures::compute_shallow(plan);
        for &cid in child_ids {
            features = features.union(self.entries[cid.0 as usize].features);
        }
        let id = PlanId(self.entries.len() as u32);
        self.entries.push(InternEntry {
            op: PlanOpSnapshot::from_plan(plan, base_schema),
            children: SmallChildren::from_slice(child_ids),
            schema,
            features,
        });
        self.buckets
            .entry(hash)
            .and_modify(|b| b.push(id))
            .or_insert(BucketEntry::Single(id));
        id
    }

    /// Return the precomputed operator feature bitmask for an interned [`PlanId`] in O(1).
    #[inline]
    pub fn features_of(&self, id: PlanId) -> PlanFeatures {
        self.entries[id.0 as usize].features
    }

    /// Return the interned child [`PlanId`] slice for an interned [`PlanId`] in O(1).
    #[inline]
    pub fn child_ids_of(&self, id: PlanId) -> &[PlanId] {
        self.entries[id.0 as usize].children.as_slice()
    }

    fn intern_base_schema(&mut self, schema: &Schema) -> Arc<Schema> {
        let mut hasher = FastHasher::default();
        physical_schema_hash(schema, &mut hasher);
        let hash = hasher.finish();
        if let Some(list) = self.base_schemas.get(&hash) {
            for existing in list {
                if physical_schema_eq(existing, schema) {
                    return Arc::clone(existing);
                }
            }
        }
        let arc = Arc::new(schema.clone());
        self.base_schemas
            .entry(hash)
            .or_default()
            .push(Arc::clone(&arc));
        arc
    }

    fn derive_schema_from_children(
        &self,
        plan: &LogicalPlan,
        child_ids: &[PlanId],
        base_schema: Option<&Arc<Schema>>,
    ) -> Arc<Schema> {
        match plan {
            LogicalPlan::Filter { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Limit { .. }
            | LogicalPlan::WithCtes { .. } => child_ids
                .last()
                .map(|&id| Arc::clone(&self.entries[id.0 as usize].schema))
                .unwrap_or_else(|| Arc::new(plan.schema())),
            LogicalPlan::Unnest { fields, .. } => {
                if let Some(&cid) = child_ids.first() {
                    let mut schema = (*self.entries[cid.0 as usize].schema).clone();
                    schema.fields.extend(fields.iter().cloned());
                    Arc::new(schema)
                } else {
                    Arc::new(plan.schema())
                }
            }
            LogicalPlan::TableScan(spec) => {
                if spec.projection.is_none()
                    && let Some(base) = base_schema
                {
                    Arc::clone(base)
                } else {
                    Arc::new(spec.projected_schema())
                }
            }
            LogicalPlan::Project { schema, .. } | LogicalPlan::Union { schema, .. } => {
                if let Some(&cid) = child_ids.first()
                    && physical_schema_eq(schema, &self.entries[cid.0 as usize].schema)
                {
                    Arc::clone(&self.entries[cid.0 as usize].schema)
                } else {
                    Arc::new(schema.clone())
                }
            }
            LogicalPlan::Join { kind, schema, .. } => {
                if matches!(
                    kind,
                    JoinKind::Regular(crate::JoinType::LeftSemi | crate::JoinType::LeftAnti)
                ) && let Some(&cid) = child_ids.first()
                    && physical_schema_eq(schema, &self.entries[cid.0 as usize].schema)
                {
                    Arc::clone(&self.entries[cid.0 as usize].schema)
                } else {
                    Arc::new(schema.clone())
                }
            }
            LogicalPlan::CteRef { schema, .. }
            | LogicalPlan::Window { schema, .. }
            | LogicalPlan::Aggregate { schema, .. }
            | LogicalPlan::Values { schema, .. } => Arc::new(schema.clone()),
        }
    }

    /// Return the cached derived output [`Schema`] for an interned [`PlanId`] in O(1).
    pub fn schema_of(&self, id: PlanId) -> Arc<Schema> {
        Arc::clone(&self.entries[id.0 as usize].schema)
    }

    /// Intern `plan` and return its cached derived output [`Schema`].
    pub fn schema(&mut self, plan: &LogicalPlan) -> Arc<Schema> {
        let id = self.intern(plan);
        self.schema_of(id)
    }

    /// Return proven [`LogicalProperties`] for `plan` under `scope` (never reads statistics).
    pub fn properties(&mut self, plan: &LogicalPlan, scope: ScopeId) -> Arc<LogicalProperties> {
        let id = self.intern(plan);
        self.properties_for_id(plan, id, scope)
    }

    /// Return proven [`LogicalProperties`] for an already-interned `(plan, id)` under `scope`.
    #[stacksafe]
    pub fn properties_for_id(
        &mut self,
        plan: &LogicalPlan,
        id: PlanId,
        scope: ScopeId,
    ) -> Arc<LogicalProperties> {
        self.properties_with_env(plan, id, scope, &CteEnv::empty())
    }

    /// Populate cached [`LogicalProperties`] for `(id, scope)` if not already cached.
    pub fn cache_properties_if_absent(
        &mut self,
        id: PlanId,
        scope: ScopeId,
        props: &LogicalProperties,
    ) {
        self.props
            .entry((id, scope))
            .or_insert_with(|| Arc::new(props.clone()));
    }

    /// Return cached [`LogicalProperties`] for `(id, scope)` if already derived, without
    /// triggering recursive derivation on a miss.
    pub fn cached_properties(
        &mut self,
        id: PlanId,
        scope: ScopeId,
    ) -> Option<Arc<LogicalProperties>> {
        if let Some(cached) = self.props.get(&(id, scope)) {
            self.counters.prop_hits += 1;
            return Some(Arc::clone(cached));
        }
        None
    }

    /// Return proven [`LogicalProperties`] for an already-interned `(plan, id)` under `scope`,
    /// lazily deriving any uncached enclosing CTE definition via `env` on demand.
    #[stacksafe]
    pub fn properties_with_env(
        &mut self,
        plan: &LogicalPlan,
        id: PlanId,
        scope: ScopeId,
        env: &CteEnv<'_>,
    ) -> Arc<LogicalProperties> {
        if let Some(cached) = self.props.get(&(id, scope)) {
            self.counters.prop_hits += 1;
            return Arc::clone(cached);
        }
        self.counters.prop_misses += 1;
        let derived = match plan {
            LogicalPlan::CteRef { id: cte_id, schema } => {
                if let Some((def_plan_id, def_scope)) = self.resolve_cte(scope, *cte_id) {
                    if let Some(producer) = self.props.get(&(def_plan_id, def_scope)) {
                        Arc::new(producer.for_cte_consumer(schema))
                    } else if let Some((def_plan, def_env)) = env.resolve(def_plan_id, def_scope) {
                        let producer =
                            self.properties_with_env(def_plan, def_plan_id, def_scope, def_env);
                        Arc::new(producer.for_cte_consumer(schema))
                    } else {
                        Arc::new(LogicalProperties::default().for_cte_consumer(schema))
                    }
                } else {
                    Arc::new(LogicalProperties::default().for_cte_consumer(schema))
                }
            }
            LogicalPlan::WithCtes { ctes, body } => {
                let child_ids = self.entries[id.0 as usize].children.clone();
                let child_slice = child_ids.as_slice();
                let mut cur_scope = scope;
                let mut safe = true;
                for (cte, &def_id) in ctes.iter().zip(child_slice) {
                    let def_scope = self.mask_scope(cur_scope, cte.id);
                    let def_props = self.properties_with_env(&cte.plan, def_id, def_scope, env);
                    safe &= def_props.infallible;
                    cur_scope = self.extend_scope(cur_scope, cte.id, def_id, def_scope);
                }
                let body_id = *child_slice.last().expect("WithCtes body child");
                let body_props = self.properties_with_env(body, body_id, cur_scope, env);
                if body_props.infallible == (body_props.infallible && safe) {
                    body_props
                } else {
                    let mut adjusted = (*body_props).clone();
                    adjusted.infallible &= safe;
                    Arc::new(adjusted)
                }
            }
            _ => {
                let child_ids = self.entries[id.0 as usize].children.clone();
                let child_slice = child_ids.as_slice();
                let mut child_props = Vec::with_capacity(child_slice.len());
                let mut child_schemas = Vec::with_capacity(child_slice.len());
                let mut idx = 0usize;
                let Ok(()) = plan.try_for_each_child(|child| {
                    let cid = child_slice[idx];
                    idx += 1;
                    let cp = self.properties_with_env(child, cid, scope, env);
                    child_schemas.push(self.schema_of(cid));
                    child_props.push((*cp).clone());
                    Ok::<_, std::convert::Infallible>(())
                });
                let schema_refs: Vec<&Schema> = child_schemas.iter().map(Arc::as_ref).collect();
                let out_schema = self.schema_of(id);
                Arc::new(LogicalProperties::from_children_with_output_schema(
                    plan,
                    child_props,
                    &schema_refs,
                    out_schema,
                ))
            }
        };
        self.props.insert((id, scope), Arc::clone(&derived));
        derived
    }

    /// Return heuristic [`RowEstimate`] for `plan` under `scope`, cached in a dedicated table
    /// strictly separate from proven [`LogicalProperties`].
    pub fn row_estimate(
        &mut self,
        plan: &LogicalPlan,
        scope: ScopeId,
        stats: Option<&dyn StatisticsProvider>,
    ) -> RowEstimate {
        self.row_estimate_with_ctes(plan, scope, stats, &HashMap::new())
    }

    /// Return heuristic [`RowEstimate`] with caller-provided enclosing CTE plan references.
    #[stacksafe]
    pub fn row_estimate_with_ctes<'a>(
        &mut self,
        plan: &'a LogicalPlan,
        scope: ScopeId,
        stats: Option<&dyn StatisticsProvider>,
        cte_plans: &HashMap<u64, &'a LogicalPlan>,
    ) -> RowEstimate {
        let mut ptrs = FastMap::default();
        let root_id = self.intern_tree_ptrs(plan, &mut ptrs);
        let mut ctes: CteEstimates<'a> = HashMap::new();
        if scope != ScopeId::EMPTY {
            let mut seen = FastSet::default();
            let mut cur = scope;
            while cur != ScopeId::EMPTY {
                let node = &self.scopes[cur.0 as usize];
                if seen.insert(node.cte_id)
                    && let Some((def_plan, def_scope)) = node.binding
                    && let Some(&est) = self.stats_cache.get(&(def_plan, def_scope))
                {
                    ctes.insert(node.cte_id, (est, cte_plans.get(&node.cte_id).copied()));
                }
                cur = node.parent;
            }
        }
        self.row_estimate_inner(plan, root_id, scope, stats, &ctes, &ptrs)
    }

    #[stacksafe]
    fn row_estimate_inner<'a>(
        &mut self,
        plan: &'a LogicalPlan,
        id: PlanId,
        scope: ScopeId,
        stats: Option<&dyn StatisticsProvider>,
        ctes: &CteEstimates<'a>,
        ptrs: &FastMap<usize, PlanId>,
    ) -> RowEstimate {
        if let Some(&cached) = self.stats_cache.get(&(id, scope)) {
            self.counters.stat_hits += 1;
            return cached;
        }
        self.counters.stat_misses += 1;
        let est = if let LogicalPlan::WithCtes { ctes: defs, body } = plan {
            let child_ids = self.entries[id.0 as usize].children.clone();
            let child_slice = child_ids.as_slice();
            let mut scoped = ctes.clone();
            let mut cur_scope = scope;
            for (def, &def_id) in defs.iter().zip(child_slice) {
                let def_scope = self.mask_scope(cur_scope, def.id);
                scoped.remove(&def.id);
                let def_est =
                    self.row_estimate_inner(&def.plan, def_id, def_scope, stats, &scoped, ptrs);
                scoped.insert(def.id, (def_est, Some(&def.plan)));
                cur_scope = self.extend_scope(cur_scope, def.id, def_id, def_scope);
            }
            let body_id = *child_slice.last().expect("WithCtes body child");
            self.row_estimate_inner(body, body_id, cur_scope, stats, &scoped, ptrs)
        } else {
            estimate_node_with(plan, stats, ctes, &mut |child, child_ctes| {
                let cid = ptrs
                    .get(&(std::ptr::from_ref(child) as usize))
                    .copied()
                    .unwrap_or_else(|| self.intern(child));
                self.row_estimate_inner(child, cid, scope, stats, child_ctes, ptrs)
            })
        };
        self.stats_cache.insert((id, scope), est);
        est
    }

    #[inline]
    pub fn is_rule_fixed(&self, id: PlanId, rule_key: u16) -> bool {
        self.fixed_rules.contains(&(id, rule_key))
    }

    #[inline]
    pub fn mark_rule_fixed(&mut self, id: PlanId, rule_key: u16) {
        self.fixed_rules.insert((id, rule_key));
    }

    #[inline]
    pub fn record_rule_fixpoint_skip(&mut self) {
        self.counters.rule_fixpoint_skips += 1;
    }

    #[inline]
    pub fn is_subtree_fixed(&self, id: PlanId, scope: ScopeId, pass_tag: u8) -> bool {
        self.fixed_subtrees.contains(&(id, scope, pass_tag))
    }

    #[inline]
    pub fn mark_subtree_fixed(&mut self, id: PlanId, scope: ScopeId, pass_tag: u8) {
        self.fixed_subtrees.insert((id, scope, pass_tag));
    }

    #[inline]
    pub fn is_stats_subtree_fixed(&self, id: PlanId, scope: ScopeId, pass_tag: u8) -> bool {
        self.stats_fixed_subtrees.contains(&(id, scope, pass_tag))
    }

    #[inline]
    pub fn mark_stats_subtree_fixed(&mut self, id: PlanId, scope: ScopeId, pass_tag: u8) {
        self.stats_fixed_subtrees.insert((id, scope, pass_tag));
    }

    #[inline]
    fn is_subtree_fixed_kind(
        &self,
        id: PlanId,
        scope: ScopeId,
        pass_tag: u8,
        stats_dep: bool,
    ) -> bool {
        if stats_dep {
            self.is_stats_subtree_fixed(id, scope, pass_tag)
        } else {
            self.is_subtree_fixed(id, scope, pass_tag)
        }
    }

    #[inline]
    fn mark_subtree_fixed_kind(
        &mut self,
        id: PlanId,
        scope: ScopeId,
        pass_tag: u8,
        stats_dep: bool,
    ) {
        if stats_dep {
            self.mark_stats_subtree_fixed(id, scope, pass_tag);
        } else {
            self.mark_subtree_fixed(id, scope, pass_tag);
        }
    }

    #[inline]
    pub fn get_bool_fact(&self, id: PlanId, scope: ScopeId, tag: u8) -> Option<bool> {
        self.bool_facts.get(&(id, scope, tag)).copied()
    }

    #[inline]
    pub fn set_bool_fact(&mut self, id: PlanId, scope: ScopeId, tag: u8, val: bool) {
        self.bool_facts.insert((id, scope, tag), val);
    }

    #[inline]
    pub fn record_subtree_skip(&mut self) {
        self.counters.subtree_skips += 1;
    }

    /// Drop statistics-dependent caches while preserving structural interning, schemas,
    /// and proven [`LogicalProperties`] (e.g. across pre-routing -> finalize boundaries).
    pub fn clear_stats_and_rule_fixpoints(&mut self) {
        self.stats_cache.clear();
        self.fixed_rules.clear();
        self.stats_fixed_subtrees.clear();
    }

    /// Context-free bottom-up plan rewrite backed by [`PlanMemo`] without deriving
    /// [`LogicalProperties`] (only cached child [`Schema`]s are provided).
    pub fn rewrite_bottom_up<F>(
        &mut self,
        mut plan: LogicalPlan,
        pass_tag: u8,
        rewrite: &mut F,
    ) -> Result<(Transformed<LogicalPlan>, PlanId), IrError>
    where
        F: FnMut(
            LogicalPlan,
            &[Arc<Schema>],
            &mut PlanMemo,
        ) -> Result<Transformed<LogicalPlan>, IrError>,
    {
        let root_id = self.intern(&plan);
        let (changed, out_id, _) =
            self.rewrite_bottom_up_mut(&mut plan, root_id, pass_tag, rewrite)?;
        Ok((
            Transformed {
                data: plan,
                transformed: changed,
            },
            out_id,
        ))
    }

    #[stacksafe]
    fn rewrite_bottom_up_mut<F>(
        &mut self,
        node: &mut LogicalPlan,
        orig_id: PlanId,
        pass_tag: u8,
        rewrite: &mut F,
    ) -> Result<(bool, PlanId, bool), IrError>
    where
        F: FnMut(
            LogicalPlan,
            &[Arc<Schema>],
            &mut PlanMemo,
        ) -> Result<Transformed<LogicalPlan>, IrError>,
    {
        if self.is_subtree_fixed(orig_id, ScopeId::EMPTY, pass_tag) {
            self.record_subtree_skip();
            return Ok((false, orig_id, true));
        }

        let orig_children = self.entries[orig_id.0 as usize].children.clone();
        let orig_slice = orig_children.as_slice();
        let mut any_child_changed = false;
        let mut all_children_fixed = true;
        let mut child_buf = [PlanId(0); 2];
        let mut child_vec: Vec<PlanId> = Vec::new();
        let mut child_schemas: Vec<Arc<Schema>> = Vec::with_capacity(orig_slice.len());
        let mut idx = 0usize;
        node.try_for_each_child_mut(|child| {
            let c_orig = orig_slice[idx];
            let (c_changed, c_id, c_fixed) =
                self.rewrite_bottom_up_mut(child, c_orig, pass_tag, rewrite)?;
            any_child_changed |= c_changed;
            all_children_fixed &= c_fixed;
            child_schemas.push(self.schema_of(c_id));
            if idx < 2 {
                child_buf[idx] = c_id;
            } else {
                if idx == 2 {
                    child_vec.extend_from_slice(&child_buf);
                }
                child_vec.push(c_id);
            }
            idx += 1;
            Ok::<_, IrError>(())
        })?;
        let child_ids: &[PlanId] = if idx <= 2 {
            &child_buf[..idx]
        } else {
            &child_vec
        };

        let pre_id = if any_child_changed {
            self.intern_with_children(node, child_ids)
        } else {
            orig_id
        };
        if any_child_changed && self.is_subtree_fixed(pre_id, ScopeId::EMPTY, pass_tag) {
            self.record_subtree_skip();
            return Ok((true, pre_id, true));
        }

        let taken = node.take();
        let res = rewrite(taken, &child_schemas, self)?;
        *node = res.data;
        if !res.transformed {
            if all_children_fixed {
                self.mark_subtree_fixed(pre_id, ScopeId::EMPTY, pass_tag);
            }
            Ok((any_child_changed, pre_id, all_children_fixed))
        } else {
            let out_id = self.intern(node);
            let out_fixed = self.is_subtree_fixed(out_id, ScopeId::EMPTY, pass_tag);
            Ok((true, out_id, out_fixed))
        }
    }

    /// Scoped bottom-up plan rewrite with optional O(1) subtree feature pruning and optional
    /// caller-supplied output [`PlanId`] to avoid re-interning unchanged child subtrees on rewrite.
    ///
    /// When `required_features` is non-empty, any subtree whose cached [`PlanFeatures`] does not
    /// intersect `required_features` is skipped immediately in O(1).
    pub fn rewrite_lazy_with_id_opt<F>(
        &mut self,
        mut plan: LogicalPlan,
        root_id: PlanId,
        scope: ScopeId,
        pass_tag: Option<(u8, bool)>,
        required_features: PlanFeatures,
        rewrite: &mut F,
    ) -> Result<(Transformed<LogicalPlan>, PlanId), IrError>
    where
        F: FnMut(
            LogicalPlan,
            PlanId,
            &[PlanId],
            &mut PlanMemo,
            ScopeId,
            &CteEnv<'_>,
        ) -> Result<(Transformed<LogicalPlan>, Option<PlanId>), IrError>,
    {
        let empty_env = CteEnv::empty();
        let (changed, out_id, _) = self.rewrite_lazy_mut(
            &mut plan,
            root_id,
            scope,
            &empty_env,
            pass_tag,
            required_features,
            rewrite,
        )?;
        Ok((
            Transformed {
                data: plan,
                transformed: changed,
            },
            out_id,
        ))
    }

    #[stacksafe]
    #[expect(
        clippy::too_many_arguments,
        reason = "Internal recursive memo driver threads PlanId, ScopeId, CteEnv, pass tag, and feature mask"
    )]
    fn rewrite_lazy_mut<F>(
        &mut self,
        node: &mut LogicalPlan,
        orig_id: PlanId,
        scope: ScopeId,
        env: &CteEnv<'_>,
        pass_tag: Option<(u8, bool)>,
        required_features: PlanFeatures,
        rewrite: &mut F,
    ) -> Result<(bool, PlanId, bool), IrError>
    where
        F: FnMut(
            LogicalPlan,
            PlanId,
            &[PlanId],
            &mut PlanMemo,
            ScopeId,
            &CteEnv<'_>,
        ) -> Result<(Transformed<LogicalPlan>, Option<PlanId>), IrError>,
    {
        if !required_features.is_empty()
            && !self.entries[orig_id.0 as usize]
                .features
                .intersects(required_features)
        {
            return Ok((false, orig_id, true));
        }
        if let Some((tag, stats_dep)) = pass_tag
            && self.is_subtree_fixed_kind(orig_id, scope, tag, stats_dep)
        {
            self.record_subtree_skip();
            return Ok((false, orig_id, true));
        }

        let orig_children = self.entries[orig_id.0 as usize].children.clone();
        let orig_slice = orig_children.as_slice();
        let mut any_child_changed = false;
        let mut all_children_fixed = true;
        let mut child_buf = [PlanId(0); 2];
        let mut child_vec: Vec<PlanId> = Vec::new();
        let mut idx = 0usize;
        if let LogicalPlan::WithCtes { ctes, body } = node {
            let mut cur_scope = scope;
            child_vec.reserve(ctes.len() + 1);
            let mut def_meta: Vec<(u64, PlanId, ScopeId)> = Vec::with_capacity(ctes.len());
            for (i, &c_orig) in orig_slice.iter().enumerate().take(ctes.len()) {
                let (prev, rest) = ctes.split_at_mut(i);
                let cte = &mut rest[0];
                let def_scope = self.mask_scope(cur_scope, cte.id);
                let (c_changed, c_id, c_fixed) = if prev.is_empty() {
                    self.rewrite_lazy_mut(
                        &mut cte.plan,
                        c_orig,
                        def_scope,
                        env,
                        pass_tag,
                        required_features,
                        rewrite,
                    )?
                } else {
                    let prev_defs: Vec<_> = prev
                        .iter()
                        .zip(&def_meta)
                        .map(|(d, &(id, pid, sid))| (id, pid, sid, &d.plan))
                        .collect();
                    let child_env = CteEnv::push_defs(env, prev_defs);
                    self.rewrite_lazy_mut(
                        &mut cte.plan,
                        c_orig,
                        def_scope,
                        &child_env,
                        pass_tag,
                        required_features,
                        rewrite,
                    )?
                };
                any_child_changed |= c_changed;
                all_children_fixed &= c_fixed;
                cur_scope = self.extend_scope(cur_scope, cte.id, c_id, def_scope);
                def_meta.push((cte.id, c_id, def_scope));
                child_vec.push(c_id);
            }
            let all_defs: Vec<_> = ctes
                .iter()
                .zip(&def_meta)
                .map(|(d, &(id, pid, sid))| (id, pid, sid, &d.plan))
                .collect();
            let body_env = CteEnv::push_defs(env, all_defs);
            let b_orig = orig_slice[ctes.len()];
            let (b_changed, b_id, b_fixed) = self.rewrite_lazy_mut(
                body.as_mut(),
                b_orig,
                cur_scope,
                &body_env,
                pass_tag,
                required_features,
                rewrite,
            )?;
            any_child_changed |= b_changed;
            all_children_fixed &= b_fixed;
            child_vec.push(b_id);
            idx = child_vec.len();
        } else {
            node.try_for_each_child_mut(|child| {
                let c_orig = orig_slice[idx];
                let (c_changed, c_id, c_fixed) = self.rewrite_lazy_mut(
                    child,
                    c_orig,
                    scope,
                    env,
                    pass_tag,
                    required_features,
                    rewrite,
                )?;
                any_child_changed |= c_changed;
                all_children_fixed &= c_fixed;
                if idx < 2 {
                    child_buf[idx] = c_id;
                } else {
                    if idx == 2 {
                        child_vec.extend_from_slice(&child_buf);
                    }
                    child_vec.push(c_id);
                }
                idx += 1;
                Ok::<_, IrError>(())
            })?;
        }
        let child_ids: &[PlanId] = if !child_vec.is_empty() {
            &child_vec
        } else {
            &child_buf[..idx]
        };

        let pre_id = if any_child_changed {
            self.intern_with_children(node, child_ids)
        } else {
            orig_id
        };
        if any_child_changed
            && let Some((tag, stats_dep)) = pass_tag
            && self.is_subtree_fixed_kind(pre_id, scope, tag, stats_dep)
        {
            self.record_subtree_skip();
            return Ok((true, pre_id, true));
        }

        let taken = node.take();
        let (res, known_id) = rewrite(taken, pre_id, child_ids, self, scope, env)?;
        *node = res.data;
        if !res.transformed {
            if all_children_fixed && let Some((tag, stats_dep)) = pass_tag {
                self.mark_subtree_fixed_kind(pre_id, scope, tag, stats_dep);
            }
            Ok((any_child_changed, pre_id, all_children_fixed))
        } else {
            let out_id = known_id.unwrap_or_else(|| self.intern(node));
            let out_fixed = pass_tag.is_some_and(|(tag, stats_dep)| {
                self.is_subtree_fixed_kind(out_id, scope, tag, stats_dep)
            });
            Ok((true, out_id, out_fixed))
        }
    }

    /// Bottom-up property-guided plan rewrite backed by [`PlanMemo`].
    ///
    /// When `pass_tag` is `Some(tag)`, any subtree `(PlanId, ScopeId)` already proven fixed
    /// for `tag` is skipped in O(1) without descending into its children or re-deriving
    /// [`LogicalProperties`].
    pub fn rewrite_with_properties<F>(
        &mut self,
        mut plan: LogicalPlan,
        scope: ScopeId,
        pass_tag: Option<u8>,
        rewrite: &mut F,
    ) -> Result<(Transformed<LogicalPlan>, PlanId, Arc<LogicalProperties>), IrError>
    where
        F: FnMut(
            LogicalPlan,
            &[Arc<LogicalProperties>],
            &mut PlanMemo,
            ScopeId,
        ) -> Result<Transformed<LogicalPlan>, IrError>,
    {
        let mut ptrs = FastMap::default();
        let root_id = self.intern_tree_ptrs(&plan, &mut ptrs);
        let (changed, out_id, out_props, _) =
            self.rewrite_with_properties_mut(&mut plan, root_id, scope, pass_tag, &ptrs, rewrite)?;
        Ok((
            Transformed {
                data: plan,
                transformed: changed,
            },
            out_id,
            out_props,
        ))
    }

    #[stacksafe]
    fn rewrite_with_properties_mut<F>(
        &mut self,
        node: &mut LogicalPlan,
        orig_id: PlanId,
        scope: ScopeId,
        pass_tag: Option<u8>,
        ptrs: &FastMap<usize, PlanId>,
        rewrite: &mut F,
    ) -> Result<(bool, PlanId, Arc<LogicalProperties>, bool), IrError>
    where
        F: FnMut(
            LogicalPlan,
            &[Arc<LogicalProperties>],
            &mut PlanMemo,
            ScopeId,
        ) -> Result<Transformed<LogicalPlan>, IrError>,
    {
        if let Some(tag) = pass_tag
            && self.is_subtree_fixed(orig_id, scope, tag)
        {
            self.record_subtree_skip();
            let props = self.properties_for_id(node, orig_id, scope);
            return Ok((false, orig_id, props, true));
        }

        let mut any_child_changed = false;
        let mut all_children_fixed = true;
        let mut child_ids = Vec::new();
        let mut child_props = Vec::new();
        if let LogicalPlan::WithCtes { ctes, body } = node {
            let mut cur_scope = scope;
            child_ids.reserve(ctes.len() + 1);
            child_props.reserve(ctes.len() + 1);
            for cte in ctes.iter_mut() {
                let def_scope = self.mask_scope(cur_scope, cte.id);
                let cptr = std::ptr::from_ref(&cte.plan) as usize;
                let c_orig = ptrs
                    .get(&cptr)
                    .copied()
                    .unwrap_or_else(|| self.intern(&cte.plan));
                let (c_changed, c_id, c_props, c_fixed) = self.rewrite_with_properties_mut(
                    &mut cte.plan,
                    c_orig,
                    def_scope,
                    pass_tag,
                    ptrs,
                    rewrite,
                )?;
                any_child_changed |= c_changed;
                all_children_fixed &= c_fixed;
                cur_scope = self.extend_scope(cur_scope, cte.id, c_id, def_scope);
                child_ids.push(c_id);
                child_props.push(c_props);
            }
            let bptr = std::ptr::from_ref(body.as_ref()) as usize;
            let b_orig = ptrs
                .get(&bptr)
                .copied()
                .unwrap_or_else(|| self.intern(body.as_ref()));
            let (b_changed, b_id, b_props, b_fixed) = self.rewrite_with_properties_mut(
                body.as_mut(),
                b_orig,
                cur_scope,
                pass_tag,
                ptrs,
                rewrite,
            )?;
            any_child_changed |= b_changed;
            all_children_fixed &= b_fixed;
            child_ids.push(b_id);
            child_props.push(b_props);
        } else {
            node.try_for_each_child_mut(|child| {
                let cptr = std::ptr::from_ref(child) as usize;
                let c_orig = ptrs
                    .get(&cptr)
                    .copied()
                    .unwrap_or_else(|| self.intern(child));
                let (c_changed, c_id, c_props, c_fixed) = self
                    .rewrite_with_properties_mut(child, c_orig, scope, pass_tag, ptrs, rewrite)?;
                any_child_changed |= c_changed;
                all_children_fixed &= c_fixed;
                child_ids.push(c_id);
                child_props.push(c_props);
                Ok::<_, IrError>(())
            })?;
        }

        let pre_id = if any_child_changed {
            self.intern_with_children(node, &child_ids)
        } else {
            orig_id
        };
        if any_child_changed
            && let Some(tag) = pass_tag
            && self.is_subtree_fixed(pre_id, scope, tag)
        {
            self.record_subtree_skip();
            let props = self.properties_for_id(node, pre_id, scope);
            return Ok((true, pre_id, props, true));
        }

        let taken = node.take();
        let res = rewrite(taken, &child_props, self, scope)?;
        *node = res.data;
        if !res.transformed {
            if all_children_fixed && let Some(tag) = pass_tag {
                self.mark_subtree_fixed(pre_id, scope, tag);
            }
            let props = self.properties_for_id(node, pre_id, scope);
            Ok((any_child_changed, pre_id, props, all_children_fixed))
        } else {
            let out_id = self.intern(node);
            let props = self.properties_for_id(node, out_id, scope);
            let out_fixed = pass_tag.is_some_and(|tag| self.is_subtree_fixed(out_id, scope, tag));
            Ok((true, out_id, props, out_fixed))
        }
    }
}
