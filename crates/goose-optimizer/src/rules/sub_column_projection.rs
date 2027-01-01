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

//! Post-layout closed sub-column projection lowering (`Full`, `ByteLen`, `CharLen`, `IsValid`).
//!
//! Runs once after `PostLayout` pruning and eager-distinct passes converge, before final
//! `Canonicalize`. For each local consumer (`Project` or `Aggregate`, optionally separated from a
//! `TableScan` by schema-transparent `Filter` / `Limit` / `Sort` wrappers), computes a demand
//! lattice per projected scan column across the consumer, intermediate wrappers, and pushed scan
//! filters. Columns whose demand stays strictly below `Full` — and whose required physical
//! sub-streams are supported by the storage engine via
//! [`StatisticsProvider::supports_sub_column_projection`] — are lowered to derived [`ScanField`]
//! slots bound to fresh formal [`ColumnId`]s. Composite outer expressions stay intact above those
//! typed leaf slots for downstream vectorized fusion.

use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::ColumnProjection;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::ScanField;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::map_expr_children_infallible;
use goose_ir::map_plan_children;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::next_column_id;
use goose_ir::split_conjunction_ref;
use stacksafe::stacksafe;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::support::bindings::ExprKey;
use crate::support::bindings::LengthKind;
use crate::support::bindings::classify_empty_literal_cmp;
use crate::support::bindings::classify_length_call;

/// Lowers pure length / empty-test / null-check column demands on `TableScan` into closed
/// [`ScanField`] sub-column projections when supported by storage.
pub struct SubColumnProjection;

impl SubColumnProjection {
    pub const NAME: &'static str = "SubColumnProjection";
}

impl OptimizerRule for SubColumnProjection {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::SubColumnProjection)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        stats: Option<&dyn StatisticsProvider>,
        _memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        let Some(stats) = stats else {
            return Ok((plan, false, Some(root_id)));
        };
        let res = rewrite_plan(plan, stats)?;
        let out_id = (!res.transformed).then_some(root_id);
        Ok((res.data, res.transformed, out_id))
    }
}

#[derive(Default, Clone, Copy)]
struct ColDemand {
    full: bool,
    byte_len: bool,
    char_len: bool,
    empty_test: bool,
    is_valid: bool,
}

impl ColDemand {
    #[inline]
    fn has_sub_demand(self) -> bool {
        self.byte_len || self.char_len || self.empty_test || self.is_valid
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EmptyTestKind {
    IsEmpty,
    IsNonEmpty,
}

#[derive(Clone)]
struct LoweredCol {
    byte_len: Option<Field>,
    char_len: Option<Field>,
    is_valid: Option<Field>,
}

impl LoweredCol {
    fn len_field(&self) -> Option<&Field> {
        self.byte_len.as_ref().or(self.char_len.as_ref())
    }
}

#[stacksafe]
fn rewrite_plan(
    plan: LogicalPlan,
    stats: &dyn StatisticsProvider,
) -> Result<Transformed<LogicalPlan>, IrError> {
    let mut res = map_plan_children(plan, |child| rewrite_plan(child, stats))?;
    if matches!(
        res.data,
        LogicalPlan::Project { .. } | LogicalPlan::Aggregate { .. }
    ) && try_lower_consumer(&mut res.data, stats)?
    {
        res.transformed = true;
    }
    Ok(res)
}

fn find_scan_spec(plan: &LogicalPlan) -> Option<&TableScanSpec> {
    let mut cur = plan;
    loop {
        match cur {
            LogicalPlan::TableScan(spec) => return Some(spec),
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Sort { input, .. } => cur = input,
            _ => return None,
        }
    }
}

fn find_scan_spec_mut(plan: &mut LogicalPlan) -> Option<&mut TableScanSpec> {
    let mut cur = plan;
    loop {
        match cur {
            LogicalPlan::TableScan(spec) => return Some(spec),
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Sort { input, .. } => cur = input,
            _ => return None,
        }
    }
}

fn chain_has_subquery(plan: &LogicalPlan) -> bool {
    let mut cur = plan;
    loop {
        match cur {
            LogicalPlan::TableScan(_) => return false,
            LogicalPlan::Filter { input, predicate } => {
                if predicate.contains_subquery() {
                    return true;
                }
                cur = input;
            }
            LogicalPlan::Sort { input, exprs } => {
                if exprs.iter().any(|s| s.expr.contains_subquery()) {
                    return true;
                }
                cur = input;
            }
            LogicalPlan::Limit { input, .. } => cur = input,
            _ => return true,
        }
    }
}

fn consumer_has_subquery(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Project { exprs, .. } => exprs.iter().any(Expr::contains_subquery),
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            ..
        } => {
            group_exprs.iter().any(Expr::contains_subquery)
                || aggr_exprs.iter().any(Expr::contains_subquery)
        }
        _ => true,
    }
}

fn resolve_scan_col(expr: &Expr, schema: &Schema, slot_to_base: Option<&[usize]>) -> Option<usize> {
    let Expr::Column {
        id,
        qualifier,
        name,
        ..
    } = expr
    else {
        return None;
    };
    let slot = schema.resolve_column(*id, qualifier.as_deref(), name)?;
    match slot_to_base {
        Some(map) => map.get(slot).copied(),
        None => Some(slot),
    }
}

fn resolve_scan_col_typed<'a>(
    expr: &Expr,
    schema: &Schema,
    slot_to_base: Option<&[usize]>,
    base_schema: &'a Schema,
) -> Option<(usize, &'a DataType)> {
    let base_col = resolve_scan_col(expr, schema, slot_to_base)?;
    let field = base_schema.fields.get(base_col)?;
    Some((base_col, &field.data_type))
}

fn match_empty_test(
    left: &Expr,
    op: BinaryOp,
    right: &Expr,
    schema: &Schema,
    slot_to_base: Option<&[usize]>,
    base_schema: &Schema,
) -> Option<(usize, EmptyTestKind)> {
    let (base_col, norm_op) = classify_empty_literal_cmp(left, op, right, |e| {
        resolve_scan_col_typed(e, schema, slot_to_base, base_schema)
    })?;
    match norm_op {
        BinaryOp::Eq | BinaryOp::LtEq => Some((base_col, EmptyTestKind::IsEmpty)),
        BinaryOp::NotEq | BinaryOp::Gt => Some((base_col, EmptyTestKind::IsNonEmpty)),
        _ => None,
    }
}

fn match_length_call(
    expr: &Expr,
    schema: &Schema,
    slot_to_base: Option<&[usize]>,
    base_schema: &Schema,
) -> Option<(usize, ColumnProjection)> {
    let (base_col, kind) = classify_length_call(expr, |e| {
        resolve_scan_col_typed(e, schema, slot_to_base, base_schema)
    })?;
    let proj = match kind {
        LengthKind::Byte => ColumnProjection::ByteLen,
        LengthKind::Char => ColumnProjection::CharLen,
    };
    Some((base_col, proj))
}

#[stacksafe]
fn collect_demand(
    expr: &Expr,
    schema: &Schema,
    slot_to_base: Option<&[usize]>,
    base_schema: &Schema,
    demands: &mut [ColDemand],
    unresolved: &mut bool,
) {
    if let Some((base_col, proj)) = match_length_call(expr, schema, slot_to_base, base_schema) {
        match proj {
            ColumnProjection::ByteLen => demands[base_col].byte_len = true,
            ColumnProjection::CharLen => demands[base_col].char_len = true,
            _ => unreachable!(),
        }
        return;
    }
    match expr {
        Expr::BinaryExpr {
            left, op, right, ..
        } if let Some((base_col, _)) =
            match_empty_test(left, *op, right, schema, slot_to_base, base_schema) =>
        {
            demands[base_col].empty_test = true;
            return;
        }
        Expr::IsNull(inner) | Expr::IsNotNull(inner)
            if let Some(base_col) = resolve_scan_col(inner, schema, slot_to_base) =>
        {
            demands[base_col].is_valid = true;
            return;
        }
        Expr::Column { .. } => {
            if let Some(base_col) = resolve_scan_col(expr, schema, slot_to_base) {
                demands[base_col].full = true;
            } else {
                *unresolved = true;
            }
            return;
        }
        _ => {}
    }
    expr.any_child(|child| {
        collect_demand(
            child,
            schema,
            slot_to_base,
            base_schema,
            demands,
            unresolved,
        );
        false
    });
}

fn try_rewrite_leaf(
    expr: &Expr,
    schema: &Schema,
    slot_to_base: Option<&[usize]>,
    base_schema: &Schema,
    lowered: &[Option<LoweredCol>],
) -> Option<Expr> {
    if let Some((base_col, proj)) = match_length_call(expr, schema, slot_to_base, base_schema) {
        let lc = lowered[base_col].as_ref()?;
        let field = match proj {
            ColumnProjection::ByteLen => lc.byte_len.as_ref(),
            ColumnProjection::CharLen => lc.char_len.as_ref(),
            _ => None,
        }?;
        return Some(col_ref(field));
    }
    match expr {
        Expr::BinaryExpr {
            left, op, right, ..
        } => {
            let (base_col, kind) =
                match_empty_test(left, *op, right, schema, slot_to_base, base_schema)?;
            let lc = lowered[base_col].as_ref()?;
            let len_field = lc.len_field()?;
            let cmp_op = match kind {
                EmptyTestKind::IsEmpty => BinaryOp::Eq,
                EmptyTestKind::IsNonEmpty => BinaryOp::Gt,
            };
            Some(Expr::BinaryExpr {
                left: Box::new(col_ref(len_field)),
                op: cmp_op,
                right: Box::new(lit(0i32)),
                data_type: DataType::Boolean,
            })
        }
        Expr::IsNull(inner) => {
            let base_col = resolve_scan_col(inner, schema, slot_to_base)?;
            let lc = lowered[base_col].as_ref()?;
            if let Some(len_field) = lc.len_field() {
                return Some(Expr::IsNull(Box::new(col_ref(len_field))));
            }
            let valid_field = lc.is_valid.as_ref()?;
            Some(Expr::BinaryExpr {
                left: Box::new(col_ref(valid_field)),
                op: BinaryOp::Eq,
                right: Box::new(lit(false)),
                data_type: DataType::Boolean,
            })
        }
        Expr::IsNotNull(inner) => {
            let base_col = resolve_scan_col(inner, schema, slot_to_base)?;
            let lc = lowered[base_col].as_ref()?;
            if let Some(len_field) = lc.len_field() {
                return Some(Expr::IsNotNull(Box::new(col_ref(len_field))));
            }
            let valid_field = lc.is_valid.as_ref()?;
            Some(Expr::BinaryExpr {
                left: Box::new(col_ref(valid_field)),
                op: BinaryOp::Eq,
                right: Box::new(lit(true)),
                data_type: DataType::Boolean,
            })
        }
        _ => None,
    }
}

#[stacksafe]
fn rewrite_expr_in_place(
    expr: &mut Expr,
    schema: &Schema,
    slot_to_base: Option<&[usize]>,
    base_schema: &Schema,
    lowered: &[Option<LoweredCol>],
) {
    if let Some(replacement) = try_rewrite_leaf(expr, schema, slot_to_base, base_schema, lowered) {
        *expr = replacement;
        return;
    }
    *expr = map_expr_children_infallible(expr.take(), |mut child| {
        rewrite_expr_in_place(&mut child, schema, slot_to_base, base_schema, lowered);
        Transformed::no(child)
    })
    .data;
}

fn fresh_derived_id(used_ids: &mut HashSet<ColumnId>) -> ColumnId {
    loop {
        let id = next_column_id();
        if used_ids.insert(id) {
            return id;
        }
    }
}

fn is_simple_derived_scan_predicate(expr: &Expr, derived_ids: &HashSet<ColumnId>) -> bool {
    let is_derived_col =
        |e: &Expr| matches!(e, Expr::Column { id, .. } if derived_ids.contains(id));
    match expr {
        Expr::BinaryExpr {
            left,
            op:
                BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq,
            right,
            ..
        } => {
            (is_derived_col(left) && matches!(right.as_ref(), Expr::Literal(_)))
                || (is_derived_col(right) && matches!(left.as_ref(), Expr::Literal(_)))
        }
        Expr::IsNull(inner) | Expr::IsNotNull(inner) => is_derived_col(inner),
        Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            is_derived_col(inner)
                && matches!(low.as_ref(), Expr::Literal(_))
                && matches!(high.as_ref(), Expr::Literal(_))
        }
        Expr::InList {
            expr: inner, list, ..
        } => is_derived_col(inner) && list.iter().all(|e| matches!(e, Expr::Literal(_))),
        _ => false,
    }
}

fn try_lower_consumer(
    consumer: &mut LogicalPlan,
    stats: &dyn StatisticsProvider,
) -> Result<bool, IrError> {
    if consumer_has_subquery(consumer) {
        return Ok(false);
    }
    let consumer_ref: &LogicalPlan = consumer;
    let child_ref = match consumer_ref {
        LogicalPlan::Project { input, .. } | LogicalPlan::Aggregate { input, .. } => input.as_ref(),
        _ => return Ok(false),
    };
    let Some(spec) = find_scan_spec(child_ref) else {
        return Ok(false);
    };
    if spec.has_scan_fields() || chain_has_subquery(child_ref) {
        return Ok(false);
    }

    let projected_cols: Vec<usize> = match &spec.projection {
        Some(indices) => indices.clone(),
        None => (0..spec.schema.len()).collect(),
    };
    if projected_cols.is_empty() {
        return Ok(false);
    }
    let scan_out_schema = spec.try_projected_schema()?;
    let base_filter_schema = spec.filter_schema()?;
    let base_schema = spec.schema.clone();
    let table_name = spec.table_name.clone();

    let mut demands = vec![ColDemand::default(); base_schema.len()];
    let mut seen_projected = HashSet::with_capacity(projected_cols.len());
    for &base_col in &projected_cols {
        if base_col >= base_schema.len() {
            return Ok(false);
        }
        if !seen_projected.insert(base_col) {
            demands[base_col].full = true;
        }
    }
    for ks in &spec.key_sets {
        if let Some(d) = demands.get_mut(ks.slot) {
            d.full = true;
        }
    }

    let mut unresolved = false;
    match consumer_ref {
        LogicalPlan::Project { exprs, .. } => {
            for e in exprs {
                collect_demand(
                    e,
                    &scan_out_schema,
                    Some(&projected_cols),
                    &base_schema,
                    &mut demands,
                    &mut unresolved,
                );
            }
        }
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            ..
        } => {
            for e in group_exprs.iter().chain(aggr_exprs.iter()) {
                collect_demand(
                    e,
                    &scan_out_schema,
                    Some(&projected_cols),
                    &base_schema,
                    &mut demands,
                    &mut unresolved,
                );
            }
        }
        _ => return Ok(false),
    }

    let mut cur = child_ref;
    loop {
        match cur {
            LogicalPlan::TableScan(scan_spec) => {
                for f in &scan_spec.filters {
                    collect_demand(
                        f,
                        &base_filter_schema,
                        None,
                        &base_schema,
                        &mut demands,
                        &mut unresolved,
                    );
                }
                break;
            }
            LogicalPlan::Filter { input, predicate } => {
                collect_demand(
                    predicate,
                    &scan_out_schema,
                    Some(&projected_cols),
                    &base_schema,
                    &mut demands,
                    &mut unresolved,
                );
                cur = input;
            }
            LogicalPlan::Sort { input, exprs } => {
                for s in exprs {
                    collect_demand(
                        &s.expr,
                        &scan_out_schema,
                        Some(&projected_cols),
                        &base_schema,
                        &mut demands,
                        &mut unresolved,
                    );
                }
                cur = input;
            }
            LogicalPlan::Limit { input, .. } => cur = input,
            _ => return Ok(false),
        }
    }
    if unresolved {
        return Ok(false);
    }

    let mut used_ids: HashSet<ColumnId> = base_schema
        .fields
        .iter()
        .map(|f| f.id)
        .filter(|id| id.is_bound())
        .collect();
    for f in &consumer.schema_ref().fields {
        if f.id.is_bound() {
            used_ids.insert(f.id);
        }
    }

    let mut lowered: Vec<Option<LoweredCol>> = vec![None; base_schema.len()];
    let mut any_lowered = false;
    let mut derived_ids = HashSet::new();

    for &base_col in &projected_cols {
        let d = demands[base_col];
        if d.full || !d.has_sub_demand() {
            continue;
        }
        let base_field = base_schema.field(base_col);
        let mut need_byte = d.byte_len;
        let mut need_char = d.char_len;
        if d.empty_test && !need_byte && !need_char {
            if stats.supports_sub_column_projection(
                &table_name,
                base_col,
                ColumnProjection::ByteLen,
            ) {
                need_byte = true;
            } else if base_field.data_type == DataType::Utf8
                && stats.supports_sub_column_projection(
                    &table_name,
                    base_col,
                    ColumnProjection::CharLen,
                )
            {
                need_char = true;
            } else {
                continue;
            }
        }
        let need_valid = d.is_valid && !need_byte && !need_char;
        let mut projs = Vec::with_capacity(2);
        if need_byte {
            projs.push(ColumnProjection::ByteLen);
        }
        if need_char {
            projs.push(ColumnProjection::CharLen);
        }
        if need_valid {
            projs.push(ColumnProjection::IsValid);
        }
        if projs.is_empty()
            || !projs.iter().all(|&p| {
                p.output_type(&base_field.data_type).is_some()
                    && stats.supports_sub_column_projection(&table_name, base_col, p)
            })
        {
            continue;
        }

        let mut lc = LoweredCol {
            byte_len: None,
            char_len: None,
            is_valid: None,
        };
        for p in projs {
            let id = fresh_derived_id(&mut used_ids);
            let field = p.field_for(base_field, &table_name, id)?;
            derived_ids.insert(id);
            match p {
                ColumnProjection::ByteLen => lc.byte_len = Some(field),
                ColumnProjection::CharLen => lc.char_len = Some(field),
                ColumnProjection::IsValid => lc.is_valid = Some(field),
                ColumnProjection::Full => unreachable!(),
            }
        }
        lowered[base_col] = Some(lc);
        any_lowered = true;
    }

    if !any_lowered {
        return Ok(false);
    }

    let mut new_scan_fields = Vec::with_capacity(projected_cols.len() + derived_ids.len());
    for &base_col in &projected_cols {
        if let Some(lc) = &lowered[base_col] {
            if let Some(f) = &lc.byte_len {
                new_scan_fields.push(ScanField {
                    col: base_col,
                    projection: ColumnProjection::ByteLen,
                    id: f.id,
                });
            }
            if let Some(f) = &lc.char_len {
                new_scan_fields.push(ScanField {
                    col: base_col,
                    projection: ColumnProjection::CharLen,
                    id: f.id,
                });
            }
            if let Some(f) = &lc.is_valid {
                new_scan_fields.push(ScanField {
                    col: base_col,
                    projection: ColumnProjection::IsValid,
                    id: f.id,
                });
            }
        } else {
            new_scan_fields.push(ScanField {
                col: base_col,
                projection: ColumnProjection::Full,
                id: base_schema.field(base_col).id,
            });
        }
    }

    // Rewrite top-level consumer expressions.
    let child_mut = match consumer {
        LogicalPlan::Project { input, exprs, .. } => {
            for e in exprs {
                rewrite_expr_in_place(
                    e,
                    &scan_out_schema,
                    Some(&projected_cols),
                    &base_schema,
                    &lowered,
                );
            }
            input.as_mut()
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            for e in group_exprs.iter_mut().chain(aggr_exprs.iter_mut()) {
                rewrite_expr_in_place(
                    e,
                    &scan_out_schema,
                    Some(&projected_cols),
                    &base_schema,
                    &lowered,
                );
            }
            input.as_mut()
        }
        _ => unreachable!(),
    };

    // Rewrite intermediate wrappers and collect any simple derived-column predicates from
    // Filters not separated from the scan by a Limit.
    let mut push_candidates: Vec<Expr> = Vec::new();
    let mut cur_mut = child_mut;
    loop {
        match cur_mut {
            LogicalPlan::TableScan(scan_spec) => {
                for f in &mut scan_spec.filters {
                    rewrite_expr_in_place(f, &base_filter_schema, None, &base_schema, &lowered);
                }
                scan_spec.scan_fields = new_scan_fields;
                scan_spec.projection = None;
                if scan_spec.limit.is_none() && !push_candidates.is_empty() {
                    let new_filter_schema = scan_spec.filter_schema()?;
                    let mut seen: HashSet<_> = scan_spec
                        .filters
                        .iter()
                        .filter_map(|e| ExprKey::new(e, &new_filter_schema))
                        .collect();
                    for cand in push_candidates {
                        if let Some(k) = ExprKey::new(&cand, &new_filter_schema)
                            && seen.insert(k)
                        {
                            scan_spec.filters.push(cand);
                        }
                    }
                }
                break;
            }
            LogicalPlan::Filter { input, predicate } => {
                rewrite_expr_in_place(
                    predicate,
                    &scan_out_schema,
                    Some(&projected_cols),
                    &base_schema,
                    &lowered,
                );
                for c in split_conjunction_ref(predicate) {
                    if is_simple_derived_scan_predicate(c, &derived_ids) {
                        push_candidates.push(c.clone());
                    }
                }
                cur_mut = input.as_mut();
            }
            LogicalPlan::Sort { input, exprs } => {
                for s in exprs {
                    rewrite_expr_in_place(
                        &mut s.expr,
                        &scan_out_schema,
                        Some(&projected_cols),
                        &base_schema,
                        &lowered,
                    );
                }
                cur_mut = input.as_mut();
            }
            LogicalPlan::Limit { input, .. } => {
                // Predicates above a Limit cannot be pushed down below the Limit.
                push_candidates.clear();
                cur_mut = input.as_mut();
            }
            _ => unreachable!(),
        }
    }

    debug_assert!(
        find_scan_spec_mut(match consumer {
            LogicalPlan::Project { input, .. } | LogicalPlan::Aggregate { input, .. } =>
                input.as_mut(),
            _ => unreachable!(),
        })
        .is_some_and(|s| s.has_scan_fields())
    );

    Ok(true)
}
