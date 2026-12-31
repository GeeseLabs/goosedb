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

//! Shallow operator snapshots, compact intern-table storage, and physical identity
//! delegation over `PartialEq`/`Hash` and [`ScalarValue::bitwise_eq`] for
//! [`crate::memo::PlanMemo`].

use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use stacksafe::stacksafe;

use crate::DataType;
use crate::Expr;
use crate::Field;
use crate::FrameBound;
use crate::GroupingSet;
use crate::JoinKind;
use crate::LogicalPlan;
use crate::RangeOffset;
use crate::ScalarValue;
use crate::Schema;
use crate::SortExpr;
use crate::TableScanSpec;
use crate::UnnestMode;
use crate::WindowExpr;
use crate::WindowFrame;
use crate::memo::PlanFeatures;
use crate::memo::PlanId;
use crate::plan::for_each_plan_shallow_variant;

#[inline]
fn field_qualifiers_eq(a: &[Field], b: &[Field]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.qualifier == y.qualifier)
}

#[inline]
fn physical_fields_eq(a: &[Field], b: &[Field]) -> bool {
    a == b && field_qualifiers_eq(a, b)
}

#[inline]
pub(crate) fn physical_schema_eq(a: &Schema, b: &Schema) -> bool {
    physical_fields_eq(&a.fields, &b.fields)
}

#[inline]
pub(crate) fn physical_schema_hash<H: Hasher>(s: &Schema, state: &mut H) {
    s.hash(state);
    for field in &s.fields {
        field.qualifier.hash(state);
    }
}

#[inline]
fn bitwise_rows_eq(a: &[Vec<ScalarValue>], b: &[Vec<ScalarValue>]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(ra, rb)| ra.len() == rb.len() && ra.iter().zip(rb).all(|(x, y)| x.bitwise_eq(y)))
}

#[inline]
fn range_bound_float_bits(bound: FrameBound<RangeOffset>) -> Option<u64> {
    match bound.offset()? {
        RangeOffset::Float(f) => Some(f.0.to_bits()),
        RangeOffset::Exact(..) | RangeOffset::Interval { .. } => None,
    }
}

#[inline]
fn frame_float_bits(frame: Option<WindowFrame>) -> Option<(Option<u64>, Option<u64>)> {
    match frame {
        Some(WindowFrame::Range { start, end }) => {
            Some((range_bound_float_bits(start), range_bound_float_bits(end)))
        }
        _ => None,
    }
}

/// Pair elements produced by two callback visitors in lockstep without heap allocation
/// for up to 4 items.
fn zip_for_each<'a, T: 'a>(
    visit_a: impl FnOnce(&mut dyn FnMut(&'a T) -> Result<(), ()>) -> Result<(), ()>,
    visit_b: impl FnOnce(&mut dyn FnMut(&'a T) -> Result<(), ()>) -> Result<(), ()>,
    mut eq: impl FnMut(&'a T, &'a T) -> bool,
) -> bool {
    let mut buf: [Option<&'a T>; 4] = [None; 4];
    let mut overflow = Vec::new();
    let mut count = 0usize;
    let _ = visit_a(&mut |item| {
        if count < buf.len() {
            buf[count] = Some(item);
        } else {
            if count == buf.len() {
                overflow.extend(buf.into_iter().flatten());
            }
            overflow.push(item);
        }
        count += 1;
        Ok(())
    });
    let mut idx = 0usize;
    let ok = visit_b(&mut |item| {
        let Some(lhs) = (if count <= buf.len() {
            buf.get(idx).and_then(|o| *o)
        } else {
            overflow.get(idx).copied()
        }) else {
            return Err(());
        };
        idx += 1;
        if eq(lhs, item) { Ok(()) } else { Err(()) }
    })
    .is_ok();
    ok && idx == count
}

/// Physical metadata ignored by [`Expr`]'s `PartialEq`/`Hash` (`Column` qualifier/name/type,
/// `OuterColumn` nullability, and cached operator `data_type`).
#[derive(PartialEq, Eq, Hash)]
enum ExprExtra<'a> {
    None,
    Type(&'a DataType),
    Column(&'a Option<String>, &'a str, &'a DataType),
    Outer(&'a Option<String>, &'a str, &'a DataType, bool),
}

#[inline]
fn expr_extra(expr: &Expr) -> ExprExtra<'_> {
    match expr {
        Expr::Column {
            id: _,
            qualifier,
            name,
            data_type,
        } => ExprExtra::Column(qualifier, name, data_type),
        Expr::OuterColumn {
            id: _,
            qualifier,
            name,
            data_type,
            nullable,
            depth: _,
        } => ExprExtra::Outer(qualifier, name, data_type, *nullable),
        Expr::BinaryExpr { data_type, .. }
        | Expr::UnaryExpr { data_type, .. }
        | Expr::Aggregate { data_type, .. }
        | Expr::ScalarFunction { data_type, .. }
        | Expr::Case { data_type, .. } => ExprExtra::Type(data_type),
        Expr::ScalarSubquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::Literal(_)
        | Expr::Cast { .. }
        | Expr::TryCast { .. }
        | Expr::Try(_)
        | Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::Between { .. }
        | Expr::InList { .. } => ExprExtra::None,
    }
}

#[stacksafe]
fn expr_extra_eq(a: &Expr, b: &Expr) -> bool {
    expr_extra(a) == expr_extra(b)
        && match (a.subquery_plan(), b.subquery_plan()) {
            (Some(pa), Some(pb)) => plan_extra_eq(pa, pb),
            (None, None) => true,
            _ => false,
        }
        && zip_for_each(
            |f| a.try_for_each_child(f),
            |f| b.try_for_each_child(f),
            expr_extra_eq,
        )
}

#[stacksafe]
fn expr_extra_hash<H: Hasher>(expr: &Expr, state: &mut H) {
    expr_extra(expr).hash(state);
    if let Some(sub) = expr.subquery_plan() {
        plan_extra_hash(sub, state);
    }
    let Ok(()) = expr.try_for_each_child(|child| {
        expr_extra_hash(child, state);
        Ok::<_, std::convert::Infallible>(())
    });
}

/// Physical shallow metadata ignored by [`LogicalPlan`]'s `PartialEq`/`Hash`
/// (field qualifiers, bitwise scalar rows, and window cached types / range float bits).
struct PlanExtra<'a> {
    fields: &'a [Field],
    rows: &'a [Vec<ScalarValue>],
    windows: &'a [WindowExpr],
}

impl PartialEq for PlanExtra<'_> {
    fn eq(&self, other: &Self) -> bool {
        field_qualifiers_eq(self.fields, other.fields)
            && bitwise_rows_eq(self.rows, other.rows)
            && self.windows.len() == other.windows.len()
            && self.windows.iter().zip(other.windows).all(|(x, y)| {
                x.data_type == y.data_type && frame_float_bits(x.frame) == frame_float_bits(y.frame)
            })
    }
}

impl Hash for PlanExtra<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for field in self.fields {
            field.qualifier.hash(state);
        }
        for row in self.rows {
            for val in row {
                val.bitwise_hash(state);
            }
        }
        for w in self.windows {
            w.data_type.hash(state);
            frame_float_bits(w.frame).hash(state);
        }
    }
}

#[inline]
fn plan_extra(plan: &LogicalPlan) -> PlanExtra<'_> {
    let (fields, rows, windows): (&[Field], &[Vec<ScalarValue>], &[WindowExpr]) = match plan {
        LogicalPlan::TableScan(spec) => (&spec.schema.fields, &[], &[]),
        LogicalPlan::Values { schema, rows } => (&schema.fields, rows, &[]),
        LogicalPlan::CteRef { schema, .. }
        | LogicalPlan::Project { schema, .. }
        | LogicalPlan::Join { schema, .. }
        | LogicalPlan::Union { schema, .. } => (&schema.fields, &[], &[]),
        LogicalPlan::Aggregate {
            schema,
            default_groups,
            ..
        } => (&schema.fields, default_groups, &[]),
        LogicalPlan::Window {
            schema,
            window_exprs,
            ..
        } => (&schema.fields, &[], window_exprs),
        LogicalPlan::Unnest { fields, .. } => (fields, &[], &[]),
        LogicalPlan::WithCtes { .. }
        | LogicalPlan::Filter { .. }
        | LogicalPlan::Sort { .. }
        | LogicalPlan::Limit { .. } => (&[], &[], &[]),
    };
    PlanExtra {
        fields,
        rows,
        windows,
    }
}

#[stacksafe]
fn plan_extra_eq(a: &LogicalPlan, b: &LogicalPlan) -> bool {
    plan_extra(a) == plan_extra(b)
        && zip_for_each(
            |f| a.try_for_each_expression(f),
            |f| b.try_for_each_expression(f),
            expr_extra_eq,
        )
        && zip_for_each(
            |f| a.try_for_each_child(f),
            |f| b.try_for_each_child(f),
            plan_extra_eq,
        )
}

fn plan_shallow_extra_hash<H: Hasher>(plan: &LogicalPlan, state: &mut H) {
    plan_extra(plan).hash(state);
    let Ok(()) = plan.try_for_each_expression(|expr| {
        expr_extra_hash(expr, state);
        Ok::<_, std::convert::Infallible>(())
    });
}

#[stacksafe]
fn plan_extra_hash<H: Hasher>(plan: &LogicalPlan, state: &mut H) {
    plan_shallow_extra_hash(plan, state);
    let Ok(()) = plan.try_for_each_child(|child| {
        plan_extra_hash(child, state);
        Ok::<_, std::convert::Infallible>(())
    });
}

macro_rules! impl_hash_shallow_op {
    ($($variant:ident { shallow: [$($shallow:ident),+], children: [$($child:ident),*] }),*) => {
        pub(crate) fn hash_shallow_op<H: Hasher>(plan: &LogicalPlan, state: &mut H) {
            std::mem::discriminant(plan).hash(state);
            match plan {
                LogicalPlan::TableScan(spec) => spec.hash(state),
                LogicalPlan::WithCtes { ctes, .. } => {
                    ctes.len().hash(state);
                    for cte in ctes {
                        cte.id.hash(state);
                        cte.materialized.hash(state);
                    }
                }
                $(LogicalPlan::$variant { $($shallow,)+ .. } => {
                    $($shallow.hash(state);)+
                },)*
            }
            plan_shallow_extra_hash(plan, state);
        }
    };
}

for_each_plan_shallow_variant!(impl_hash_shallow_op);

/// Bit-exact structural equality over [`Expr`] preserving column qualifiers/names/types,
/// cached operator result types, outer-column nullability, literal representations, and
/// nested subquery schemas/values.
#[inline]
pub fn physical_expr_eq(a: &Expr, b: &Expr) -> bool {
    a == b && expr_extra_eq(a, b)
}

/// Hash matching [`physical_expr_eq`].
#[inline]
pub fn physical_expr_hash<H: Hasher>(e: &Expr, state: &mut H) {
    e.hash(state);
    expr_extra_hash(e, state);
}

#[inline]
fn physical_exprs_eq(a: &[Expr], b: &[Expr]) -> bool {
    a == b && a.iter().zip(b).all(|(x, y)| expr_extra_eq(x, y))
}

#[inline]
fn physical_opt_expr_eq(a: Option<&Expr>, b: Option<&Expr>) -> bool {
    a == b && a.zip(b).is_none_or(|(x, y)| expr_extra_eq(x, y))
}

#[inline]
fn join_kind_extra_eq(a: &JoinKind, b: &JoinKind) -> bool {
    match a {
        JoinKind::Regular(_) => matches!(b, JoinKind::Regular(_)),
        JoinKind::Asof(x) => matches!(
            b,
            JoinKind::Asof(y)
                if expr_extra_eq(&x.left_time, &y.left_time)
                    && expr_extra_eq(&x.right_time, &y.right_time)
        ),
        JoinKind::MarkIn(x) => matches!(
            b,
            JoinKind::MarkIn(y)
                if expr_extra_eq(&x.left_expr, &y.left_expr)
                    && expr_extra_eq(&x.right_expr, &y.right_expr)
        ),
    }
}

#[inline]
fn window_extra_eq(a: &WindowExpr, b: &WindowExpr) -> bool {
    a.data_type == b.data_type
        && frame_float_bits(a.frame) == frame_float_bits(b.frame)
        && a.expressions()
            .zip(b.expressions())
            .all(|(x, y)| expr_extra_eq(x, y))
}

pub(crate) struct TableScanSnapshot {
    table_name: String,
    schema: Arc<Schema>,
    projection: Option<Vec<usize>>,
    scan_fields: Vec<crate::ScanField>,
    filter_scan_fields: Vec<crate::ScanField>,
    filters: Vec<Expr>,
    limit: Option<usize>,
    key_sets: Vec<crate::ScanKeySet>,
}

impl TableScanSnapshot {
    fn matches_spec(&self, b: &TableScanSpec) -> bool {
        self.table_name == b.table_name
            && self.projection == b.projection
            && self.scan_fields == b.scan_fields
            && self.filter_scan_fields == b.filter_scan_fields
            && self.limit == b.limit
            && self.key_sets == b.key_sets
            && physical_schema_eq(&self.schema, &b.schema)
            && physical_exprs_eq(&self.filters, &b.filters)
    }
}

/// Shallow operator snapshot storing ONLY the node's own metadata (never child subtrees).
/// Allocated strictly on intern miss so cache hits perform zero heap allocations.
pub(crate) enum PlanOpSnapshot {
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
        mode: UnnestMode,
        outer_on: Option<Expr>,
        exprs: Vec<Expr>,
        fields: Vec<Field>,
    },
}

impl PlanOpSnapshot {
    pub(crate) fn from_plan(plan: &LogicalPlan, base_schema: Option<Arc<Schema>>) -> Self {
        match plan {
            LogicalPlan::TableScan(spec) => Self::TableScan(TableScanSnapshot {
                table_name: spec.table_name.clone(),
                schema: base_schema.unwrap_or_else(|| Arc::new(spec.schema.clone())),
                projection: spec.projection.clone(),
                scan_fields: spec.scan_fields.clone(),
                filter_scan_fields: spec.filter_scan_fields.clone(),
                filters: spec.filters.clone(),
                limit: spec.limit,
                key_sets: spec.key_sets.clone(),
            }),
            LogicalPlan::Values { rows, .. } => Self::Values { rows: rows.clone() },
            LogicalPlan::CteRef { id, .. } => Self::CteRef { id: *id },
            LogicalPlan::WithCtes { ctes, .. } => Self::WithCtes {
                cte_meta: ctes.iter().map(|c| (c.id, c.materialized)).collect(),
            },
            LogicalPlan::Filter { predicate, .. } => Self::Filter {
                predicate: predicate.clone(),
            },
            LogicalPlan::Project { exprs, .. } => Self::Project {
                exprs: exprs.clone(),
            },
            LogicalPlan::Aggregate {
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
            LogicalPlan::Join {
                kind, condition, ..
            } => Self::Join {
                kind: kind.clone(),
                condition: condition.clone(),
            },
            LogicalPlan::Sort { exprs, .. } => Self::Sort {
                exprs: exprs.clone(),
            },
            LogicalPlan::Limit { skip, fetch, .. } => Self::Limit {
                skip: *skip,
                fetch: *fetch,
            },
            LogicalPlan::Union { .. } => Self::Union,
            LogicalPlan::Window {
                window_exprs,
                partition_limit,
                ..
            } => Self::Window {
                window_exprs: window_exprs.clone(),
                partition_limit: *partition_limit,
            },
            LogicalPlan::Unnest {
                mode,
                outer_on,
                exprs,
                fields,
                ..
            } => Self::Unnest {
                mode: *mode,
                outer_on: outer_on.clone(),
                exprs: exprs.clone(),
                fields: fields.clone(),
            },
        }
    }

    pub(crate) fn matches_physical(&self, entry_schema: &Schema, plan: &LogicalPlan) -> bool {
        match (self, plan) {
            (Self::TableScan(a), LogicalPlan::TableScan(b)) => a.matches_spec(b),
            (
                Self::Values { rows: ra },
                LogicalPlan::Values {
                    schema: sb,
                    rows: rb,
                },
            ) => physical_schema_eq(entry_schema, sb) && bitwise_rows_eq(ra, rb),
            (Self::CteRef { id: ia }, LogicalPlan::CteRef { id: ib, schema: sb }) => {
                ia == ib && physical_schema_eq(entry_schema, sb)
            }
            (Self::WithCtes { cte_meta }, LogicalPlan::WithCtes { ctes, .. }) => {
                cte_meta.len() == ctes.len()
                    && cte_meta
                        .iter()
                        .zip(ctes)
                        .all(|(&(id, mat), c)| id == c.id && mat == c.materialized)
            }
            (Self::Filter { predicate: a }, LogicalPlan::Filter { predicate: b, .. }) => {
                physical_expr_eq(a, b)
            }
            (
                Self::Project { exprs: ea },
                LogicalPlan::Project {
                    exprs: eb,
                    schema: sb,
                    ..
                },
            ) => physical_schema_eq(entry_schema, sb) && physical_exprs_eq(ea, eb),
            (
                Self::Aggregate {
                    default_groups: da,
                    group_exprs: ga,
                    grouping_sets: gsa,
                    aggr_exprs: aa,
                },
                LogicalPlan::Aggregate {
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
                    && bitwise_rows_eq(da, db)
                    && physical_exprs_eq(ga, gb)
                    && physical_exprs_eq(aa, ab)
            }
            (
                Self::Join {
                    kind: ka,
                    condition: ca,
                },
                LogicalPlan::Join {
                    kind: kb,
                    condition: cb,
                    schema: sb,
                    ..
                },
            ) => {
                ka == kb
                    && join_kind_extra_eq(ka, kb)
                    && physical_schema_eq(entry_schema, sb)
                    && physical_opt_expr_eq(ca.as_ref(), cb.as_ref())
            }
            (Self::Sort { exprs: ea }, LogicalPlan::Sort { exprs: eb, .. }) => {
                ea == eb
                    && ea
                        .iter()
                        .zip(eb)
                        .all(|(x, y)| expr_extra_eq(&x.expr, &y.expr))
            }
            (
                Self::Limit {
                    skip: sa,
                    fetch: fa,
                },
                LogicalPlan::Limit {
                    skip: sb,
                    fetch: fb,
                    ..
                },
            ) => sa == sb && fa == fb,
            (Self::Union, LogicalPlan::Union { schema: sb, .. }) => {
                physical_schema_eq(entry_schema, sb)
            }
            (
                Self::Window {
                    window_exprs: wa,
                    partition_limit: pla,
                },
                LogicalPlan::Window {
                    window_exprs: wb,
                    partition_limit: plb,
                    schema: sb,
                    ..
                },
            ) => {
                pla == plb
                    && physical_schema_eq(entry_schema, sb)
                    && wa == wb
                    && wa.iter().zip(wb).all(|(x, y)| window_extra_eq(x, y))
            }
            (
                Self::Unnest {
                    mode: ma,
                    outer_on: oa,
                    exprs: ea,
                    fields: fa,
                },
                LogicalPlan::Unnest {
                    mode: mb,
                    outer_on: ob,
                    exprs: eb,
                    fields: fb,
                    ..
                },
            ) => {
                ma == mb
                    && physical_fields_eq(fa, fb)
                    && physical_opt_expr_eq(oa.as_ref(), ob.as_ref())
                    && physical_exprs_eq(ea, eb)
            }
            _ => false,
        }
    }
}

#[derive(Clone)]
pub(crate) enum SmallChildren {
    Zero,
    One(PlanId),
    Two([PlanId; 2]),
    Many(Vec<PlanId>),
}

impl SmallChildren {
    pub(crate) fn from_slice(ids: &[PlanId]) -> Self {
        match ids {
            [] => Self::Zero,
            [a] => Self::One(*a),
            [a, b] => Self::Two([*a, *b]),
            many => Self::Many(many.to_vec()),
        }
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &[PlanId] {
        match self {
            Self::Zero => &[],
            Self::One(a) => std::slice::from_ref(a),
            Self::Two(pair) => pair.as_slice(),
            Self::Many(v) => v.as_slice(),
        }
    }
}

pub(crate) enum BucketEntry {
    Single(PlanId),
    Many(Vec<PlanId>),
}

impl BucketEntry {
    #[inline]
    pub(crate) fn as_slice(&self) -> &[PlanId] {
        match self {
            Self::Single(id) => std::slice::from_ref(id),
            Self::Many(v) => v.as_slice(),
        }
    }

    pub(crate) fn push(&mut self, id: PlanId) {
        match self {
            Self::Single(first) => {
                let first = *first;
                *self = Self::Many(vec![first, id]);
            }
            Self::Many(v) => v.push(id),
        }
    }
}

pub(crate) struct InternEntry {
    pub(crate) op: PlanOpSnapshot,
    pub(crate) children: SmallChildren,
    pub(crate) schema: Arc<Schema>,
    pub(crate) features: PlanFeatures,
}
