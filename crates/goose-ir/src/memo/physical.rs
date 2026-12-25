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

//! Physical bit-exact hashing and equality for structural plan interning.

use std::hash::Hash;
use std::hash::Hasher;

use stacksafe::stacksafe;

use crate::Expr;
use crate::Field;
use crate::FrameBound;
use crate::JoinKind;
use crate::LogicalPlan;
use crate::RangeOffset;
use crate::ScalarValue;
use crate::Schema;
use crate::SortExpr;
use crate::TableScanSpec;
use crate::WindowExpr;
use crate::WindowFrame;

pub(super) fn physical_scalar_eq(a: &ScalarValue, b: &ScalarValue) -> bool {
    match (a, b) {
        (ScalarValue::Boolean(x), ScalarValue::Boolean(y)) => x == y,
        (ScalarValue::Int8(x), ScalarValue::Int8(y)) => x == y,
        (ScalarValue::Int16(x), ScalarValue::Int16(y)) => x == y,
        (ScalarValue::Int32(x), ScalarValue::Int32(y)) => x == y,
        (ScalarValue::Int64(x), ScalarValue::Int64(y)) => x == y,
        (ScalarValue::UInt8(x), ScalarValue::UInt8(y)) => x == y,
        (ScalarValue::UInt16(x), ScalarValue::UInt16(y)) => x == y,
        (ScalarValue::UInt32(x), ScalarValue::UInt32(y)) => x == y,
        (ScalarValue::UInt64(x), ScalarValue::UInt64(y)) => x == y,
        (ScalarValue::Float32(x), ScalarValue::Float32(y)) => x.to_bits() == y.to_bits(),
        (ScalarValue::Float64(x), ScalarValue::Float64(y)) => x.to_bits() == y.to_bits(),
        (ScalarValue::Decimal128(v, p, s), ScalarValue::Decimal128(w, q, t)) => {
            (v, p, s) == (w, q, t)
        }
        (ScalarValue::Utf8(x), ScalarValue::Utf8(y)) => x == y,
        (ScalarValue::Binary(x), ScalarValue::Binary(y)) => x == y,
        (ScalarValue::Date32(x), ScalarValue::Date32(y)) => x == y,
        (ScalarValue::TimestampMicros(x), ScalarValue::TimestampMicros(y)) => x == y,
        (ScalarValue::Variant(x), ScalarValue::Variant(y)) => x.as_bytes() == y.as_bytes(),
        (ScalarValue::Null(x), ScalarValue::Null(y)) => x == y,
        _ => false,
    }
}

fn physical_scalar_hash<H: Hasher>(v: &ScalarValue, state: &mut H) {
    std::mem::discriminant(v).hash(state);
    match v {
        ScalarValue::Boolean(x) => x.hash(state),
        ScalarValue::Int8(x) => x.hash(state),
        ScalarValue::Int16(x) => x.hash(state),
        ScalarValue::Int32(x) => x.hash(state),
        ScalarValue::Int64(x) => x.hash(state),
        ScalarValue::UInt8(x) => x.hash(state),
        ScalarValue::UInt16(x) => x.hash(state),
        ScalarValue::UInt32(x) => x.hash(state),
        ScalarValue::UInt64(x) => x.hash(state),
        ScalarValue::Float32(x) => x.to_bits().hash(state),
        ScalarValue::Float64(x) => x.to_bits().hash(state),
        ScalarValue::Decimal128(v, p, s) => {
            v.hash(state);
            p.hash(state);
            s.hash(state);
        }
        ScalarValue::Utf8(x) => x.hash(state),
        ScalarValue::Binary(x) => x.hash(state),
        ScalarValue::Date32(x) => x.hash(state),
        ScalarValue::TimestampMicros(x) => x.hash(state),
        ScalarValue::Variant(x) => x.as_bytes().hash(state),
        ScalarValue::Null(dt) => dt.hash(state),
        _ => v.hash(state),
    }
}

pub(super) fn physical_field_eq(a: &Field, b: &Field) -> bool {
    a.id == b.id
        && a.nullable == b.nullable
        && a.name == b.name
        && a.qualifier == b.qualifier
        && a.data_type == b.data_type
}

#[inline]
fn physical_field_hash<H: Hasher>(f: &Field, state: &mut H) {
    if f.id.is_bound() {
        let packed = (u64::from(f.id.0) << 32)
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

pub(super) fn physical_schema_eq(a: &Schema, b: &Schema) -> bool {
    a.fields.len() == b.fields.len()
        && a.fields
            .iter()
            .zip(&b.fields)
            .all(|(x, y)| physical_field_eq(x, y))
}

pub(super) fn physical_schema_hash<H: Hasher>(s: &Schema, state: &mut H) {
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

fn physical_range_bound_eq(a: FrameBound<RangeOffset>, b: FrameBound<RangeOffset>) -> bool {
    match (a, b) {
        (FrameBound::UnboundedPreceding, FrameBound::UnboundedPreceding)
        | (FrameBound::CurrentRow, FrameBound::CurrentRow)
        | (FrameBound::UnboundedFollowing, FrameBound::UnboundedFollowing) => true,
        (FrameBound::Preceding(x), FrameBound::Preceding(y))
        | (FrameBound::Following(x), FrameBound::Following(y)) => physical_range_offset_eq(x, y),
        _ => false,
    }
}

fn physical_range_bound_hash<H: Hasher>(b: FrameBound<RangeOffset>, state: &mut H) {
    std::mem::discriminant(&b).hash(state);
    if let Some(r) = b.offset() {
        physical_range_offset_hash(r, state);
    }
}

fn physical_window_frame_eq(a: &WindowFrame, b: &WindowFrame) -> bool {
    match (a, b) {
        (WindowFrame::Rows { start: sa, end: ea }, WindowFrame::Rows { start: sb, end: eb }) => {
            sa == sb && ea == eb
        }
        (WindowFrame::Range { start: sa, end: ea }, WindowFrame::Range { start: sb, end: eb }) => {
            physical_range_bound_eq(*sa, *sb) && physical_range_bound_eq(*ea, *eb)
        }
        _ => false,
    }
}

fn physical_window_frame_hash<H: Hasher>(f: &WindowFrame, state: &mut H) {
    std::mem::discriminant(f).hash(state);
    match f {
        WindowFrame::Rows { start, end } => {
            start.hash(state);
            end.hash(state);
        }
        WindowFrame::Range { start, end } => {
            physical_range_bound_hash(*start, state);
            physical_range_bound_hash(*end, state);
        }
    }
}

pub(super) fn physical_sort_expr_eq(a: &SortExpr, b: &SortExpr) -> bool {
    a.asc == b.asc && a.nulls_first == b.nulls_first && physical_expr_eq(&a.expr, &b.expr)
}

fn physical_sort_expr_hash<H: Hasher>(s: &SortExpr, state: &mut H) {
    s.asc.hash(state);
    s.nulls_first.hash(state);
    physical_expr_hash(&s.expr, state);
}

pub(super) fn physical_window_expr_eq(a: &WindowExpr, b: &WindowExpr) -> bool {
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
    match (a, b) {
        (
            Expr::Column {
                id: ia,
                qualifier: qa,
                name: na,
                data_type: ta,
            },
            Expr::Column {
                id: ib,
                qualifier: qb,
                name: nb,
                data_type: tb,
            },
        ) => ia == ib && qa == qb && na == nb && ta == tb,
        (
            Expr::OuterColumn {
                id: ia,
                qualifier: qa,
                name: na,
                data_type: ta,
                nullable: nla,
                depth: da,
            },
            Expr::OuterColumn {
                id: ib,
                qualifier: qb,
                name: nb,
                data_type: tb,
                nullable: nlb,
                depth: db,
            },
        ) => ia == ib && qa == qb && na == nb && ta == tb && nla == nlb && da == db,
        (Expr::Literal(x), Expr::Literal(y)) => physical_scalar_eq(x, y),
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
        ) => oa == ob && ta == tb && physical_expr_eq(la, lb) && physical_expr_eq(ra, rb),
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
        ) => oa == ob && ta == tb && physical_expr_eq(ea, eb),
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
        ) => ta == tb && physical_expr_eq(ea, eb),
        (Expr::Try(ea), Expr::Try(eb))
        | (Expr::IsNull(ea), Expr::IsNull(eb))
        | (Expr::IsNotNull(ea), Expr::IsNotNull(eb)) => physical_expr_eq(ea, eb),
        (
            Expr::Aggregate {
                func: fa,
                args: aa,
                order_by: oa,
                distinct: da,
                ignore_nulls: ia,
                limit: la,
                filter: fla,
                data_type: ta,
            },
            Expr::Aggregate {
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
        ) => {
            fa == fb
                && ta == tb
                && aa.len() == ab.len()
                && aa.iter().zip(ab).all(|(x, y)| physical_expr_eq(x, y))
        }
        (
            Expr::Case {
                operand: oa,
                when_then: wta,
                else_expr: ea,
                data_type: ta,
            },
            Expr::Case {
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
            Expr::Between {
                expr: ea,
                negated: na,
                low: la,
                high: ha,
            },
            Expr::Between {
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
        ) => {
            na == nb
                && physical_expr_eq(ea, eb)
                && la.len() == lb.len()
                && la.iter().zip(lb).all(|(x, y)| physical_expr_eq(x, y))
        }
        (Expr::ScalarSubquery(pa), Expr::ScalarSubquery(pb)) => physical_plan_eq_deep(pa, pb),
        (
            Expr::Exists {
                subquery: pa,
                negated: na,
            },
            Expr::Exists {
                subquery: pb,
                negated: nb,
            },
        ) => na == nb && physical_plan_eq_deep(pa, pb),
        (
            Expr::InSubquery {
                comparison: ca,
                expr: ea,
                subquery: pa,
                negated: na,
            },
            Expr::InSubquery {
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
    std::mem::discriminant(e).hash(state);
    match e {
        Expr::Column {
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
        Expr::OuterColumn {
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
        Expr::Literal(v) => physical_scalar_hash(v, state),
        Expr::BinaryExpr {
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
        Expr::UnaryExpr {
            op,
            expr,
            data_type,
        } => {
            op.hash(state);
            data_type.hash(state);
            physical_expr_hash(expr, state);
        }
        Expr::Cast { expr, data_type } | Expr::TryCast { expr, data_type } => {
            data_type.hash(state);
            physical_expr_hash(expr, state);
        }
        Expr::Try(expr) | Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
            physical_expr_hash(expr, state);
        }
        Expr::Aggregate {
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
        Expr::ScalarFunction {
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
        Expr::Case {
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
        Expr::Between {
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
        Expr::InList {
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
        Expr::ScalarSubquery(sub) => physical_plan_hash_deep(sub, state),
        Expr::Exists { subquery, negated } => {
            negated.hash(state);
            physical_plan_hash_deep(subquery, state);
        }
        Expr::InSubquery {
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

pub(super) fn physical_join_kind_eq(a: &JoinKind, b: &JoinKind) -> bool {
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

pub(super) fn physical_rows_eq(a: &[Vec<ScalarValue>], b: &[Vec<ScalarValue>]) -> bool {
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
    match (a, b) {
        (LogicalPlan::TableScan(sa), LogicalPlan::TableScan(sb)) => physical_scan_eq(sa, sb),
        (
            LogicalPlan::Values {
                schema: sa,
                rows: ra,
            },
            LogicalPlan::Values {
                schema: sb,
                rows: rb,
            },
        ) => physical_schema_eq(sa, sb) && physical_rows_eq(ra, rb),
        (
            LogicalPlan::CteRef { id: ia, schema: sa },
            LogicalPlan::CteRef { id: ib, schema: sb },
        ) => ia == ib && physical_schema_eq(sa, sb),
        (
            LogicalPlan::WithCtes {
                ctes: ca,
                body: body_a,
            },
            LogicalPlan::WithCtes {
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
            LogicalPlan::Filter {
                input: ia,
                predicate: pa,
            },
            LogicalPlan::Filter {
                input: ib,
                predicate: pb,
            },
        ) => physical_expr_eq(pa, pb) && physical_plan_eq_deep(ia, ib),
        (
            LogicalPlan::Project {
                input: ia,
                exprs: ea,
                schema: sa,
            },
            LogicalPlan::Project {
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
            LogicalPlan::Aggregate {
                default_groups: da,
                input: ia,
                group_exprs: ga,
                grouping_sets: gsa,
                aggr_exprs: aa,
                schema: sa,
            },
            LogicalPlan::Aggregate {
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
            LogicalPlan::Join {
                left: la,
                right: ra,
                kind: ka,
                condition: ca,
                schema: sa,
            },
            LogicalPlan::Join {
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
            LogicalPlan::Sort {
                input: ia,
                exprs: ea,
            },
            LogicalPlan::Sort {
                input: ib,
                exprs: eb,
            },
        ) => {
            ea.len() == eb.len()
                && ea.iter().zip(eb).all(|(x, y)| physical_sort_expr_eq(x, y))
                && physical_plan_eq_deep(ia, ib)
        }
        (
            LogicalPlan::Limit {
                input: ia,
                skip: sa,
                fetch: fa,
            },
            LogicalPlan::Limit {
                input: ib,
                skip: sb,
                fetch: fb,
            },
        ) => sa == sb && fa == fb && physical_plan_eq_deep(ia, ib),
        (
            LogicalPlan::Union {
                inputs: ia,
                schema: sa,
            },
            LogicalPlan::Union {
                inputs: ib,
                schema: sb,
            },
        ) => {
            physical_schema_eq(sa, sb)
                && ia.len() == ib.len()
                && ia.iter().zip(ib).all(|(x, y)| physical_plan_eq_deep(x, y))
        }
        (
            LogicalPlan::Window {
                input: ia,
                window_exprs: wa,
                partition_limit: pla,
                schema: sa,
            },
            LogicalPlan::Window {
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
            LogicalPlan::Unnest {
                mode: ma,
                outer_on: oa,
                input: ia,
                exprs: ea,
                fields: fa,
            },
            LogicalPlan::Unnest {
                mode: mb,
                outer_on: ob,
                input: ib,
                exprs: eb,
                fields: fb,
            },
        ) => {
            ma == mb
                && fa.len() == fb.len()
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

pub(super) fn hash_shallow_op<H: Hasher>(plan: &LogicalPlan, state: &mut H) {
    std::mem::discriminant(plan).hash(state);
    match plan {
        LogicalPlan::TableScan(spec) => physical_scan_hash(spec, state),
        LogicalPlan::Values { schema, rows } => {
            physical_schema_hash(schema, state);
            physical_rows_hash(rows, state);
        }
        LogicalPlan::CteRef { id, schema } => {
            id.hash(state);
            physical_schema_hash(schema, state);
        }
        LogicalPlan::WithCtes { ctes, .. } => {
            ctes.len().hash(state);
            for cte in ctes {
                cte.id.hash(state);
                cte.materialized.hash(state);
            }
        }
        LogicalPlan::Filter { predicate, .. } => physical_expr_hash(predicate, state),
        LogicalPlan::Project { exprs, schema, .. } => {
            physical_schema_hash(schema, state);
            exprs.len().hash(state);
            for e in exprs {
                physical_expr_hash(e, state);
            }
        }
        LogicalPlan::Aggregate {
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
        LogicalPlan::Join {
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
        LogicalPlan::Sort { exprs, .. } => {
            exprs.len().hash(state);
            for s in exprs {
                physical_sort_expr_hash(s, state);
            }
        }
        LogicalPlan::Limit { skip, fetch, .. } => {
            skip.hash(state);
            fetch.hash(state);
        }
        LogicalPlan::Union { schema, .. } => physical_schema_hash(schema, state),
        LogicalPlan::Window {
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
        LogicalPlan::Unnest {
            mode,
            outer_on,
            exprs,
            fields,
            ..
        } => {
            mode.hash(state);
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
