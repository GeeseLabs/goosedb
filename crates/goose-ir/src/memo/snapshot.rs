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

//! Shallow operator snapshots and compact intern-table storage for [`super::PlanMemo`].

use std::sync::Arc;

use super::PlanFeatures;
use super::PlanId;
use super::physical::physical_expr_eq;
use super::physical::physical_field_eq;
use super::physical::physical_join_kind_eq;
use super::physical::physical_rows_eq;
use super::physical::physical_schema_eq;
use super::physical::physical_sort_expr_eq;
use super::physical::physical_window_expr_eq;
use crate::Expr;
use crate::Field;
use crate::GroupingSet;
use crate::JoinKind;
use crate::LogicalPlan;
use crate::ScalarValue;
use crate::Schema;
use crate::SortExpr;
use crate::TableScanSpec;
use crate::UnnestMode;
use crate::WindowExpr;

pub(super) struct TableScanSnapshot {
    table_name: String,
    schema: Arc<Schema>,
    projection: Option<Vec<usize>>,
    length_projections: Vec<crate::LengthProjection>,
    filters: Vec<Expr>,
    limit: Option<usize>,
    key_sets: Vec<crate::ScanKeySet>,
}

impl TableScanSnapshot {
    fn matches_spec(&self, b: &TableScanSpec) -> bool {
        self.table_name == b.table_name
            && self.projection == b.projection
            && self.length_projections == b.length_projections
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
pub(super) enum PlanOpSnapshot {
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
    pub(super) fn from_plan(plan: &LogicalPlan, base_schema: Option<Arc<Schema>>) -> Self {
        match plan {
            LogicalPlan::TableScan(spec) => Self::TableScan(TableScanSnapshot {
                table_name: spec.table_name.clone(),
                schema: base_schema.unwrap_or_else(|| Arc::new(spec.schema.clone())),
                projection: spec.projection.clone(),
                length_projections: spec.length_projections.clone(),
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

    pub(super) fn matches_physical(&self, entry_schema: &Schema, plan: &LogicalPlan) -> bool {
        match (self, plan) {
            (Self::TableScan(a), LogicalPlan::TableScan(b)) => a.matches_spec(b),
            (
                Self::Values { rows: ra },
                LogicalPlan::Values {
                    schema: sb,
                    rows: rb,
                },
            ) => physical_schema_eq(entry_schema, sb) && physical_rows_eq(ra, rb),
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
                LogicalPlan::Join {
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
            (Self::Sort { exprs: ea }, LogicalPlan::Sort { exprs: eb, .. }) => {
                ea.len() == eb.len() && ea.iter().zip(eb).all(|(x, y)| physical_sort_expr_eq(x, y))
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
                    && wa.len() == wb.len()
                    && wa
                        .iter()
                        .zip(wb)
                        .all(|(x, y)| physical_window_expr_eq(x, y))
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
                    && fa.len() == fb.len()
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
pub(super) enum SmallChildren {
    Zero,
    One(PlanId),
    Two([PlanId; 2]),
    Many(Vec<PlanId>),
}

impl SmallChildren {
    pub(super) fn from_slice(ids: &[PlanId]) -> Self {
        match ids {
            [] => Self::Zero,
            [a] => Self::One(*a),
            [a, b] => Self::Two([*a, *b]),
            many => Self::Many(many.to_vec()),
        }
    }

    #[inline]
    pub(super) fn as_slice(&self) -> &[PlanId] {
        match self {
            Self::Zero => &[],
            Self::One(a) => std::slice::from_ref(a),
            Self::Two(pair) => pair.as_slice(),
            Self::Many(v) => v.as_slice(),
        }
    }
}

pub(super) enum BucketEntry {
    Single(PlanId),
    Many(Vec<PlanId>),
}

impl BucketEntry {
    #[inline]
    pub(super) fn as_slice(&self) -> &[PlanId] {
        match self {
            Self::Single(id) => std::slice::from_ref(id),
            Self::Many(v) => v.as_slice(),
        }
    }

    pub(super) fn push(&mut self, id: PlanId) {
        match self {
            Self::Single(first) => {
                let first = *first;
                *self = Self::Many(vec![first, id]);
            }
            Self::Many(v) => v.push(id),
        }
    }
}

pub(super) struct InternEntry {
    pub(super) op: PlanOpSnapshot,
    pub(super) children: SmallChildren,
    pub(super) schema: Arc<Schema>,
    pub(super) features: PlanFeatures,
}
