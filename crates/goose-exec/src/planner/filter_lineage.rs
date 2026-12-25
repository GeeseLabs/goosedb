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

//! Track passthrough columns by [`ColumnId`] (with positional fallback for unbound schemas).
//! A join still checks every key and residual. Stop at operators that change row membership
//! independently of the key.
use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::properties::NumericBound;
pub(crate) use goose_ir::properties::column_slot as column_index;
use goose_ir::properties::sum_bound;
use goose_vector::RuntimeFilter;
use goose_vector::TableSource;

use super::PhysicalPlan;
use super::cardinality::estimated_filter_rows;
use super::cardinality::plan_base_rows;
use super::cardinality::plan_has_filter_or_reduction;
use super::properties::LineageUse;
use super::properties::ProbeScope;
use super::properties::filter_origin;
use super::properties::join_exprs_are_infallible;
use super::properties::join_input_slots;
use crate::operators::hash_agg::HashAggMode;

/// Recognized `Filter(NOT(marker), HashJoin(LeftMarkIn))` shape whose mark can be
/// fused into a probe-side membership selection.
pub(crate) struct FusedNotInPlan<'a> {
    pub(crate) plan: &'a PhysicalPlan,
    pub(crate) left: &'a PhysicalPlan,
    pub(crate) right: &'a PhysicalPlan,
    pub(crate) probe: usize,
    pub(crate) member: usize,
    pub(crate) schema: &'a Schema,
}

impl<'a> FusedNotInPlan<'a> {
    pub(crate) fn match_plan(plan: &'a PhysicalPlan) -> Option<Self> {
        let PhysicalPlan::Filter {
            input,
            predicate:
                Expr::UnaryExpr {
                    op: UnaryOp::Not,
                    expr,
                    ..
                },
        } = plan
        else {
            return None;
        };
        let PhysicalPlan::HashJoin {
            left,
            right,
            on,
            join_type: JoinType::LeftMarkIn,
            filter: None,
            null_equals_null,
            output_projection: None,
            schema,
            ..
        } = input.as_ref()
        else {
            return None;
        };
        let [(probe, member)] = on.as_slice() else {
            return None;
        };
        let ls = left.schema();
        let rs = right.schema();
        let marker = column_index(expr, schema)?;
        if marker != ls.len()
            || schema.len() != marker + 1
            || null_equals_null.iter().any(|&flag| flag)
        {
            return None;
        }
        let probe = column_index(probe, &ls)?;
        let member = column_index(member, &rs)?;
        if ls.field(probe).data_type != rs.field(member).data_type {
            return None;
        }
        Some(Self {
            plan,
            left,
            right,
            probe,
            member,
            schema,
        })
    }
}

// Equality membership survives an injective widening. Reverse/union propagation
// still requires an identical physical type because those paths reuse a built filter.
pub fn equality_column(expr: &Expr, schema: &Schema) -> Option<usize> {
    match expr {
        Expr::Cast { expr, data_type } => {
            let source = expr.data_type(schema).ok()?;
            if source.is_integer()
                && data_type.is_integer()
                && source.is_signed_integer() == data_type.is_signed_integer()
                && source.nominal_byte_width() <= data_type.nominal_byte_width()
            {
                equality_column(expr, schema)
            } else {
                None
            }
        }
        _ => column_index(expr, schema),
    }
}

pub(crate) struct ResidualBoundSpec {
    pub(crate) scan_col: String,
    pub(crate) build_col_idx: usize,
    /// Normalized to `probe_col <op> build_col` (`Lt`, `LtEq`, `Gt`, or `GtEq`).
    pub(crate) op: goose_ir::BinaryOp,
}

#[derive(Default)]
pub struct JoinFilterSpec {
    pub(crate) grouped: bool,
    pub(crate) rev_idx: usize,
    pub(crate) keys: Vec<(usize, String)>,
    /// Restrictions from completed probes that can prune this build only.
    /// Never publish a left join's membership back to its preserved input.
    pub(crate) build_only: Vec<(usize, String)>,
    pub(crate) residual_bounds: Vec<ResidualBoundSpec>,
}

fn unwrap_int_cast<'a>(e: &Expr, schema: &'a Schema) -> Option<(usize, &'a DataType)> {
    let idx = equality_column(e, schema)?;
    let ty = &schema.field(idx).data_type;
    matches!(
        ty,
        DataType::Int32 | DataType::Int64 | DataType::Date32 | DataType::TimestampMicros
    )
    .then_some((idx, ty))
}

fn compatible_bound_types(probe_ty: &DataType, build_ty: &DataType) -> bool {
    matches!(
        (probe_ty, build_ty),
        (
            DataType::Int32 | DataType::Int64,
            DataType::Int32 | DataType::Int64
        ) | (DataType::Date32, DataType::Date32)
            | (DataType::TimestampMicros, DataType::TimestampMicros)
    )
}

/// Stable column identity for runtime-filter lineage tracking.
///
/// Uses [`ColumnId`] whenever the field is bound so renamed or colliding bare column names
/// never alias, falling back to bare column name only for unbound schemas.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum LineageKey {
    Column(ColumnId),
    Name(String),
}

impl LineageKey {
    pub fn from_field(field: &Field) -> Self {
        if field.column_id().is_bound() {
            Self::Column(field.column_id())
        } else {
            Self::Name(field.name.clone())
        }
    }
}

/// Active column-to-scan-target lineage map keyed primarily by [`ColumnId`] with positional
/// fallback for unbound schemas.
struct ColumnLineage {
    by_key: HashMap<LineageKey, String>,
    by_slot: Vec<Option<String>>,
}

impl ColumnLineage {
    fn from_slots(schema: &Schema, slots: Vec<Option<String>>) -> Self {
        let mut by_key = HashMap::new();
        for (field, target) in schema.fields.iter().zip(&slots) {
            if let Some(target) = target {
                if field.column_id().is_bound() {
                    by_key.insert(LineageKey::Column(field.column_id()), target.clone());
                } else {
                    let key = LineageKey::Name(field.name.clone());
                    by_key.entry(key).or_insert_with(|| target.clone());
                }
            }
        }
        Self {
            by_key,
            by_slot: slots,
        }
    }

    fn empty(len: usize) -> Self {
        Self {
            by_key: HashMap::new(),
            by_slot: vec![None; len],
        }
    }

    fn clear(&mut self) {
        self.by_key.clear();
        self.by_slot.fill(None);
    }

    fn get(&self, schema: &Schema, slot: usize) -> Option<&str> {
        let field = schema.fields.get(slot)?;
        if field.column_id().is_bound() {
            self.by_key
                .get(&LineageKey::Column(field.column_id()))
                .map(String::as_str)
                .or_else(|| self.by_slot.get(slot)?.as_deref())
        } else {
            self.by_slot.get(slot)?.as_deref()
        }
    }
}

fn collect_residual_bounds(
    expr: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
    columns: &ColumnLineage,
    out: &mut Vec<ResidualBoundSpec>,
) {
    use goose_ir::BinaryOp;
    match expr {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            collect_residual_bounds(left, left_schema, right_schema, columns, out);
            collect_residual_bounds(right, left_schema, right_schema, columns, out);
        }
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq),
            right,
            ..
        } => {
            // Check both `probe op build` and `build op probe`, rejecting columns present on both
            // sides.
            let try_side =
                |p_expr: &Expr, b_expr: &Expr, norm_op: BinaryOp| -> Option<ResidualBoundSpec> {
                    let (l_idx, l_ty) = unwrap_int_cast(p_expr, left_schema)?;
                    let (r_idx, r_ty) = unwrap_int_cast(b_expr, right_schema)?;
                    // Guard against ambiguous column names resolving in both schemas.
                    if unwrap_int_cast(p_expr, right_schema).is_some()
                        || unwrap_int_cast(b_expr, left_schema).is_some()
                    {
                        return None;
                    }
                    if !compatible_bound_types(l_ty, r_ty) {
                        return None;
                    }
                    let scan_col = columns.get(left_schema, l_idx)?.to_owned();
                    Some(ResidualBoundSpec {
                        scan_col,
                        build_col_idx: r_idx,
                        op: norm_op,
                    })
                };
            if let Some(spec) = try_side(left, right, *op) {
                out.push(spec);
            } else if let Some(spec) =
                try_side(right, left, op.flip_comparison().expect("inequality"))
            {
                out.push(spec);
            }
        }
        _ => {}
    }
}

pub struct GroupedColumns {
    /// Unambiguous output-name -> raw scan column name mapping for name-based runtime filters.
    pub names: HashMap<String, String>,
    /// Stable [`LineageKey`] (`ColumnId`-first) -> raw scan column name mapping.
    pub targets: HashMap<LineageKey, String>,
    // Maximum absolute coefficient and scale, indexed by aggregate output slot.
    pub decimal_bounds: HashMap<usize, NumericBound>,
}

impl GroupedColumns {
    /// Resolve the raw scan column target for an aggregate output `field` using its
    /// [`ColumnId`] when bound, falling back to unambiguous bare name only for unbound schemas.
    pub fn target_for_field(&self, field: &Field) -> Option<&str> {
        if let Some(target) = self.targets.get(&LineageKey::from_field(field)) {
            return Some(target.as_str());
        }
        if self.targets.is_empty() {
            return self.names.get(&field.name).map(String::as_str);
        }
        None
    }
}

/// Route advisory membership on a group key to the same raw column. Filtering
/// whole groups commutes with aggregation; filtering their measures does not.
pub fn grouped_columns(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<GroupedColumns> {
    grouped_layout(plan, HashAggMode::Single, catalog)
}

/// A published equality domain may restrict a complete group only after proving
/// that dropping every other group cannot suppress a projection or aggregate error.
pub fn published_group_key(
    plan: &PhysicalPlan,
    slot: usize,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<usize> {
    let PhysicalPlan::HashAgg {
        group_exprs,
        input,
        schema,
        ..
    } = plan
    else {
        return None;
    };
    let key = group_exprs.get(slot)?;
    let groups = grouped_layout(plan, HashAggMode::Single, catalog)?;
    groups
        .target_for_field(schema.fields.get(slot)?)
        .is_some()
        .then(|| column_index(key, &input.schema_ref()))?
}

// A join can repeat either input. Only a proved bound on *all* row pairs
// can certify a grouped SUM across it, including intermediate accumulations.
#[stacksafe::stacksafe]
fn input_row_bound(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<u64> {
    match plan {
        PhysicalPlan::Scan { spec } => catalog.get(&spec.table_name)?.row_count_upper_bound(),
        PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } => {
            input_row_bound(input, catalog)
        }
        PhysicalPlan::HashJoin {
            join_type: JoinType::Inner,
            left,
            right,
            ..
        } => input_row_bound(left, catalog)?.checked_mul(input_row_bound(right, catalog)?),
        _ => None,
    }
}

fn grouped_layout(
    plan: &PhysicalPlan,
    expected_mode: HashAggMode,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<GroupedColumns> {
    let PhysicalPlan::HashAgg {
        mode,
        input,
        group_exprs,
        aggr_exprs,
        schema,
        default_groups,
        ..
    } = plan
    else {
        return None;
    };
    if *mode != expected_mode
        || group_exprs.is_empty()
        || !default_groups.is_empty()
        || !ProbeScope::Group.safe(input)
    {
        return None;
    }
    let raw = input.schema();
    let rows = input_row_bound(input, catalog);
    let mut decimal_bounds = HashMap::new();
    for (index, expr) in aggr_exprs.iter().enumerate() {
        let Expr::Aggregate {
            func,
            args,
            filter,
            order_by,
            ..
        } = expr
        else {
            return None;
        };
        if !args.iter().all(|e| {
            e.is_infallible_with(
                Some(&raw),
                false,
                &goose_function::scalar_is_total,
                Some((true, None)),
            )
        }) || !filter.as_deref().is_none_or(Expr::is_infallible)
            || !order_by.is_empty()
        {
            return None;
        }
        match func {
            goose_ir::AggFunc::Count
            | goose_ir::AggFunc::Avg
            | goose_ir::AggFunc::Min
            | goose_ir::AggFunc::Max => {}
            goose_ir::AggFunc::Sum => match (
                args.first()?.data_type(&raw).ok()?,
                expr.data_type(&raw).ok()?,
            ) {
                (DataType::Float32 | DataType::Float64, DataType::Float64) => {}
                (src, out) => match sum_bound(&src, &out, rows?)? {
                    b @ NumericBound::Decimal(..) => {
                        decimal_bounds.insert(group_exprs.len() + index, b);
                    }
                    NumericBound::Integer(..) => {}
                },
            },
            _ => return None,
        }
    }
    let mut columns = HashMap::new();
    let mut targets = HashMap::new();
    for (i, e) in group_exprs.iter().enumerate() {
        let slot = column_index(e, &raw)?;
        let out_field = schema.field(i);
        if raw.field(slot).data_type != out_field.data_type {
            return None;
        }
        let Some(name) = build_scan_column(input, slot) else {
            continue;
        };
        if out_field.column_id().is_bound() {
            targets.insert(LineageKey::Column(out_field.column_id()), name.clone());
        } else if LineageUse::Filter.field(schema, i).is_some() {
            targets.insert(LineageKey::Name(out_field.name.clone()), name.clone());
        }
        if LineageUse::Filter.field(schema, i).is_some() {
            columns.insert(out_field.name.clone(), name);
        }
    }
    (!targets.is_empty()).then_some(GroupedColumns {
        names: columns,
        targets,
        decimal_bounds,
    })
}

/// A committed join-key domain may prune whole groups below a partial/final merge.
/// Verify the final keys and aggregates still refer to the same partial state before
/// using the single-stage aggregate safety proof on the raw input.
pub(crate) fn partial_group_targets<'a>(
    mut plan: &'a mut PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<(&'a mut goose_ir::TableScanSpec, Vec<Option<usize>>)> {
    let mut projections = Vec::new();
    while let PhysicalPlan::Project {
        input,
        exprs,
        schema,
    } = plan
    {
        projections.push((input.schema(), &*exprs, &*schema));
        plan = input;
    }
    let PhysicalPlan::HashAgg {
        mode: HashAggMode::Final,
        group_exprs,
        aggr_exprs,
        default_groups,
        schema: final_schema,
        input,
        ..
    } = plan
    else {
        return None;
    };
    if !default_groups.is_empty() {
        return None;
    }
    let PhysicalPlan::Exchange {
        partitioning: goose_ir::Partitioning::Hash(keys, _),
        input: partial,
    } = input.as_mut()
    else {
        return None;
    };
    let schema = partial.schema();
    if !keys.iter().all(Expr::is_infallible)
        || !group_exprs.iter().enumerate().all(|(i, e)| {
            column_index(e, &schema) == Some(i)
                && final_schema
                    .fields
                    .get(i)
                    .is_some_and(|f| f.data_type == schema.field(i).data_type)
        })
    {
        return None;
    }
    let groups = grouped_layout(partial, HashAggMode::Partial, catalog)?;
    if !groups.decimal_bounds.iter().all(|(&slot, &bound)| {
        matches!((bound, final_schema.fields.get(slot).map(|f| &f.data_type)), (NumericBound::Decimal(max, scale), Some(DataType::Decimal(p, s))) if *s == scale && 10_i128.checked_pow((*p).into()).is_some_and(|limit| max < limit))
    }) {
        return None;
    }
    let PhysicalPlan::HashAgg {
        aggr_exprs: partial_aggs,
        group_exprs: partial_keys,
        input,
        ..
    } = partial.as_mut()
    else {
        return None;
    };
    if partial_aggs != aggr_exprs || partial_keys.len() != group_exprs.len() {
        return None;
    }
    let mut raw = input.as_mut();
    while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = raw {
        raw = input;
    }
    let PhysicalPlan::Scan { spec } = raw else {
        return None;
    };
    let mut columns: Vec<_> = schema
        .fields
        .iter()
        .take(group_exprs.len())
        .map(|f| spec.schema.index_of(groups.target_for_field(f)?))
        .collect();
    for (depth, (input, exprs, output)) in projections.into_iter().rev().enumerate() {
        if !safe_group_project(exprs, &input, (depth == 0).then_some(&groups)) {
            return None;
        }
        columns = (0..exprs.len())
            .map(|slot| {
                let i = LineageUse::Estimate.project_slot(&input, exprs, output, slot)?;
                *columns.get(i)?
            })
            .collect();
    }
    Some((spec, columns))
}

fn safe_group_project(exprs: &[Expr], schema: &Schema, bounds: Option<&GroupedColumns>) -> bool {
    exprs.iter().all(|e| safe_group_expr(e, schema, bounds))
}

pub fn safe_group_expr(e: &Expr, schema: &Schema, bounds: Option<&GroupedColumns>) -> bool {
    let lookup = |i: usize| bounds.and_then(|g| g.decimal_bounds.get(&i).copied());
    e.is_infallible_with(
        Some(schema),
        false,
        &goose_function::scalar_is_total,
        bounds.map(|_| (true, Some(&lookup as _))),
    )
}

pub(crate) fn keys(
    source: &PhysicalPlan,
    nodes: &[&PhysicalPlan],
    grouped: Option<&GroupedColumns>,
) -> Vec<JoinFilterSpec> {
    let source_schema = source.schema();
    let initial_slots: Vec<_> = source_schema
        .fields
        .iter()
        .enumerate()
        .map(|(i, f)| match source {
            PhysicalPlan::Scan { .. } | PhysicalPlan::Union { .. } => destination(source, i),
            _ => grouped
                .filter(|g| g.target_for_field(f).is_some() && g.names.contains_key(&f.name))
                .map(|_| f.name.clone()),
        })
        .collect();
    let mut columns = ColumnLineage::from_slots(&source_schema, initial_slots);
    let mut joins = vec![];
    for (index, node) in nodes.iter().enumerate() {
        match node {
            PhysicalPlan::Project {
                input,
                exprs,
                schema: proj_schema,
            } => {
                let schema = input.schema();
                let bounds = grouped.filter(|_| std::ptr::eq(input.as_ref(), source));
                if !safe_group_project(exprs, &schema, bounds) {
                    columns = ColumnLineage::empty(exprs.len());
                    continue;
                }
                let next_slots = exprs
                    .iter()
                    .map(|e| {
                        equality_column(e, &schema)
                            .and_then(|i| columns.get(&schema, i).map(str::to_owned))
                    })
                    .collect();
                columns = ColumnLineage::from_slots(proj_schema, next_slots);
            }
            PhysicalPlan::Filter { input, predicate } => {
                // Fusing the mark does not authorize new scan-side pruning
                // across the subquery boundary or its other probe expressions.
                if FusedNotInPlan::match_plan(node).is_some()
                    || !safe_group_expr(
                        predicate,
                        &input.schema_ref(),
                        grouped.filter(|_| std::ptr::eq(input.as_ref(), source)),
                    )
                {
                    columns = ColumnLineage::empty(node.schema().len());
                }
            }
            PhysicalPlan::HashJoin {
                left,
                right,
                on,
                null_equals_null,
                filter,
                join_type,
                output_projection,
                schema,
                ..
            } => {
                let mut keys = vec![];
                let mut build_only = vec![];
                let mut residual_bounds = vec![];
                let ls = left.schema();
                let rs = right.schema();
                if matches!(
                    join_type,
                    JoinType::Inner | JoinType::LeftSemi | JoinType::Right | JoinType::RightSemi
                ) {
                    for (i, (probe, _)) in on.iter().enumerate() {
                        if null_equals_null.get(i) == Some(&true) {
                            continue;
                        }
                        if let Some(name) =
                            equality_column(probe, &ls).and_then(|slot| columns.get(&ls, slot))
                        {
                            keys.push((i, name.to_owned()));
                        }
                    }
                    if let Some(flt) = filter {
                        collect_residual_bounds(flt, &ls, &rs, &columns, &mut residual_bounds);
                    }
                } else if *join_type == JoinType::Left
                    && grouped.is_none()
                    && matches!(source, PhysicalPlan::Scan { .. })
                    && matches!(right.as_ref(), PhysicalPlan::Scan { .. })
                    && filter.is_none()
                    && !null_equals_null.iter().any(|v| *v)
                    && on
                        .iter()
                        .all(|(l, r)| goose_ir::properties::equal_slots(l, r, &ls, &rs).is_some())
                {
                    for (i, (probe, _)) in on.iter().enumerate() {
                        if let Some(slot) = column_index(probe, &ls)
                            && ls.field(slot).data_type.is_integer()
                            && let Some(name) = columns.get(&ls, slot)
                        {
                            build_only.push((i, name.to_owned()));
                        }
                    }
                }
                joins.push(JoinFilterSpec {
                    grouped: grouped.is_some(),
                    rev_idx: index,
                    build_only,
                    keys,
                    residual_bounds,
                });
                let peers: Vec<_> =
                    goose_ir::properties::equal_key_slots(on, null_equals_null, &ls, &rs)
                        .filter(|&(i, _)| {
                            goose_ir::properties::is_substitutable_eq_type(&ls.field(i).data_type)
                        })
                        .collect();
                let next_slots = (0..schema.len())
                    .map(|out| {
                        let (l, r) = join_input_slots(out, ls.len(), output_projection.as_ref());
                        let probe = l.or_else(|| {
                            let build = r?;
                            (*join_type == JoinType::Inner)
                                .then(|| peers.iter().find(|(_, b)| *b == build).map(|(l, _)| *l))
                                .flatten()
                        })?;
                        columns.get(&ls, probe).map(str::to_owned)
                    })
                    .collect();
                columns = ColumnLineage::from_slots(schema, next_slots);
                if matches!(
                    join_type,
                    JoinType::Full | JoinType::Right | JoinType::RightSemi
                ) || !join_exprs_are_infallible(on, filter.as_ref(), &ls, &rs)
                {
                    columns.clear();
                }
            }
            _ => columns = ColumnLineage::empty(node.schema().len()),
        }
    }
    joins
}

/// A later inner join may constrain a column supplied by the preceding join's
/// build scan. Bind the destination by output slot so aliases and repeated scans
/// cannot route a filter to another occurrence of the same column.
pub(crate) fn preceding_build_key<'a>(
    consumer: &'a PhysicalPlan,
    producer: &'a PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<(goose_ir::Field, &'a PhysicalPlan)> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        on,
        null_equals_null,
        filter: None,
        join_type: JoinType::Inner,
        ..
    } = producer
    else {
        return None;
    };
    let [(probe, build)] = on.as_slice() else {
        return None;
    };
    if !std::ptr::eq(left.as_ref(), consumer)
        || null_equals_null.contains(&true)
        || !plan_has_filter_or_reduction(right)
    {
        return None;
    }
    let PhysicalPlan::HashJoin {
        left: fact,
        right: input,
        output_projection,
        on: input_keys,
        filter: None,
        join_type: JoinType::Inner,
        ..
    } = consumer
    else {
        return None;
    };
    if !join_exprs_are_infallible(input_keys, None, &fact.schema_ref(), &input.schema_ref()) {
        return None;
    }
    let probe_schema = fact.schema_ref();
    let input_schema = input.schema_ref();
    if !input_keys.iter().all(|(l, r)| {
        l.data_type(&probe_schema)
            .ok()
            .zip(r.data_type(&input_schema).ok())
            .is_some_and(|(l, r)| l == r)
    }) {
        return None;
    }
    let slot = column_index(probe, &consumer.schema_ref())?;
    let (fact_slot, input_slot) =
        join_input_slots(slot, fact.schema_ref().len(), output_projection.as_ref());
    let field = if let (Some(slot), PhysicalPlan::Scan { spec }) = (input_slot, input.as_ref()) {
        spec.schema
            .fields
            .get(LineageUse::Filter.scan_slot(spec, slot)?)?
            .clone()
    } else {
        // A subsequent lookup on a preserved fact key can also prune the
        // same key on an inner grouped build. Keep both original joins.
        let [(l, r)] = input_keys.as_slice() else {
            return None;
        };
        let (left_slot, right_slot) =
            goose_ir::properties::equal_slots(l, r, &probe_schema, &input_schema)?;
        if Some(left_slot) != fact_slot {
            return None;
        }
        let mut source = input.as_ref();
        while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = source
        {
            source = input;
        }
        if !matches!(source, PhysicalPlan::HashAgg { .. }) {
            return None;
        }
        let name = sibling_column(input, right_slot, catalog)?;
        let mut field = input_schema.fields.get(right_slot)?.clone();
        field.name = name;
        field
    };
    let build_schema = right.schema_ref();
    let key = build_schema
        .fields
        .get(column_index(build, &build_schema)?)?;
    // Price both reductions before changing build order. Only publish a
    // smaller dimension when it can prune a substantially larger build scan.
    let producer_rows = estimated_filter_rows(right, catalog)?;
    let receiver_rows = if matches!(input.as_ref(), PhysicalPlan::Scan { .. }) {
        estimated_filter_rows(input, catalog)?
    } else {
        plan_base_rows(input, catalog)? as f64
    };
    (field.data_type == key.data_type
        && matches!(field.data_type, DataType::Int32 | DataType::Int64)
        && producer_rows * 2.0 < receiver_rows)
        .then_some((field, right))
}

/// A sibling build consumes advisory filters in the scan's namespace or, for
/// a grouped source, in the aggregate's own group-key namespace. Trace aliases
/// above the group without pushing a restriction past a fallible expression.
pub fn sibling_column(
    mut plan: &PhysicalPlan,
    mut slot: usize,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<String> {
    if let Some(name) = build_scan_column(plan, slot) {
        return Some(name);
    }
    loop {
        match plan {
            PhysicalPlan::Project {
                exprs,
                input,
                schema,
            } => {
                let source = input.schema_ref();
                let groups = grouped_columns(input, catalog);
                if !safe_group_project(exprs, &source, groups.as_ref()) {
                    return None;
                }
                slot = LineageUse::Estimate.project_slot(&source, exprs, schema, slot)?;
                plan = input;
            }
            PhysicalPlan::Filter { predicate, input }
                if safe_group_expr(
                    predicate,
                    &input.schema_ref(),
                    grouped_columns(input, catalog).as_ref(),
                ) =>
            {
                plan = input;
            }
            _ => {
                let groups = grouped_columns(plan, catalog)?;
                let schema = plan.schema_ref();
                let field = schema.fields.get(slot)?;
                return (groups.target_for_field(field).is_some()
                    && groups.names.contains_key(&field.name))
                .then(|| field.name.clone());
            }
        }
    }
}

/// Name the source column that a membership filter on `plan`'s output `slot`
/// restricts. Follow the same probe spine the pipeline decomposes; an inner
/// join's build column crosses to its equal, identically typed probe key.
/// A grouped source accepts the filter in its own group-key namespace.
pub fn membership_target_column(
    mut plan: &PhysicalPlan,
    mut slot: usize,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<String> {
    loop {
        if let Some(name) = build_scan_column(plan, slot) {
            return Some(name);
        }
        match plan {
            PhysicalPlan::Window { input, .. }
                if plan.streams_row_numbers() && slot < input.schema_ref().len() =>
            {
                plan = input;
            }
            PhysicalPlan::Project {
                exprs,
                input,
                schema,
            } => {
                let source = input.schema_ref();
                let groups = grouped_layout(input, HashAggMode::Single, catalog);
                if !safe_group_project(exprs, &source, groups.as_ref()) {
                    return None;
                }
                slot = LineageUse::Estimate.project_slot(&source, exprs, schema, slot)?;
                plan = input;
            }
            PhysicalPlan::Filter { predicate, input } => {
                let groups = grouped_layout(input, HashAggMode::Single, catalog);
                if FusedNotInPlan::match_plan(plan).is_some()
                    || !safe_group_expr(predicate, &input.schema_ref(), groups.as_ref())
                {
                    return None;
                }
                plan = input;
            }
            PhysicalPlan::HashJoin {
                left,
                right,
                on,
                null_equals_null,
                filter,
                join_type,
                output_projection,
                ..
            } if matches!(
                join_type,
                JoinType::Inner | JoinType::LeftSemi | JoinType::Left | JoinType::LeftAnti
            ) =>
            {
                let ls = left.schema_ref();
                let rs = right.schema_ref();
                if !join_exprs_are_infallible(on, filter.as_ref(), &ls, &rs) {
                    return None;
                }
                let (l, r) = join_input_slots(slot, ls.len(), output_projection.as_ref());
                slot = match (l, r) {
                    (Some(l), _) => l,
                    (None, Some(r)) if *join_type == JoinType::Inner => {
                        goose_ir::properties::equal_key_slots(on, null_equals_null, &ls, &rs)
                            .find(|&(l, b)| {
                                b == r
                                    && goose_ir::properties::is_substitutable_eq_type(
                                        &ls.field(l).data_type,
                                    )
                            })?
                            .0
                    }
                    _ => return None,
                };
                plan = left;
            }
            _ => {
                let groups = grouped_layout(plan, HashAggMode::Single, catalog)?;
                let schema = plan.schema_ref();
                let field = schema.fields.get(slot)?;
                return (groups.target_for_field(field).is_some()
                    && groups.names.contains_key(&field.name))
                .then(|| field.name.clone());
            }
        }
    }
}

pub(crate) fn build_scan_column(plan: &PhysicalPlan, slot: usize) -> Option<String> {
    let (source, field) = filter_origin(plan, slot, LineageUse::Filter)?;
    matches!(source, PhysicalPlan::Scan { .. }).then(|| field.name.clone())
}

pub(crate) fn origin(plan: &PhysicalPlan, slot: usize) -> Option<(&PhysicalPlan, String)> {
    filter_origin(plan, slot, LineageUse::Estimate)
        .map(|(source, field)| (source, field.name.clone()))
}

pub fn destination(plan: &PhysicalPlan, slot: usize) -> Option<String> {
    filter_origin(plan, slot, LineageUse::Filter).map(|(_, field)| field.name.clone())
}

pub(crate) fn union_filters(
    input: &PhysicalPlan,
    schema: &Schema,
    filters: &[RuntimeFilter],
) -> Vec<RuntimeFilter> {
    filters
        .iter()
        .filter_map(|rf| {
            let mut matching = schema
                .fields
                .iter()
                .enumerate()
                .filter(|(_, f)| f.name == rf.column_name);
            let (i, _) = matching.next()?;
            if matching.next().is_some() {
                return None;
            }
            let field = input.schema().fields.get(i)?.clone();
            if field.data_type != schema.fields[i].data_type {
                return None;
            }
            let mut rf = rf.clone();
            rf.column_name = destination(input, i)?;
            Some(rf)
        })
        .collect::<Vec<_>>()
}
