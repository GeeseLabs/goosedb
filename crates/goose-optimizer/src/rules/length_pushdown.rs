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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::LengthKind;
use goose_ir::LengthProjection;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::map_expr_children_infallible;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up_infallible;

use crate::BuiltinRuleId;
use crate::OptimizerRule;

/// Rewrites `LENGTH` / `OCTET_LENGTH` calls and empty-string predicates on variable-width
/// scan columns into virtual length projections. The underlying column stays unprojected
/// when every remaining reference above the scan is covered by the rewrite.
pub struct LengthPushdown;

impl OptimizerRule for LengthPushdown {
    fn name(&self) -> &'static str {
        "LengthPushdown"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::LengthPushdown)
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
        if !has_length_candidate(&plan) {
            return Ok((plan, false, Some(root_id)));
        }
        let mut decisions = HashMap::new();
        let mut path = Vec::new();
        let mut ancestors = Vec::new();
        collect_decisions(&plan, &mut path, &mut ancestors, stats, &mut decisions)?;
        if decisions.is_empty() {
            return Ok((plan, false, Some(root_id)));
        }
        let mut changed = false;
        path.clear();
        let mut plan = plan;
        rewrite_node(&mut plan, &mut path, &decisions, &mut changed)?;
        Ok((plan, changed, (!changed).then_some(root_id)))
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Kinds {
    chars: bool,
    bytes: bool,
}

impl Kinds {
    fn insert(&mut self, kind: LengthKind) {
        match kind {
            LengthKind::Char => self.chars = true,
            LengthKind::Byte => self.bytes = true,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct ColumnDecision {
    kinds: Kinds,
}

#[derive(Debug, Default, Clone)]
struct ScanDecision {
    columns: HashMap<usize, ColumnDecision>,
}

#[derive(Debug, Clone)]
struct LenRefs {
    chars: Option<Expr>,
    bytes: Option<Expr>,
}

type LengthEnv = Vec<Option<LenRefs>>;

fn has_length_candidate(plan: &LogicalPlan) -> bool {
    plan.any_expr(&mut |expr| match expr {
        Expr::ScalarFunction {
            func: ScalarFunc::Length | ScalarFunc::OctetLength,
            ..
        } => true,
        Expr::BinaryExpr {
            op: BinaryOp::Eq | BinaryOp::NotEq,
            left,
            right,
            ..
        } => {
            matches!(left.as_ref(), Expr::Literal(ScalarValue::Utf8(s)) if s.is_empty())
                || matches!(right.as_ref(), Expr::Literal(ScalarValue::Utf8(s)) if s.is_empty())
        }
        _ => false,
    })
}

fn scan_filter_covered(filter: &Expr, ancestors: &[&LogicalPlan]) -> bool {
    ancestors.iter().any(|ancestor| {
        let LogicalPlan::Filter { predicate, .. } = ancestor else {
            return false;
        };
        split_conjunction(predicate.clone())
            .iter()
            .any(|conjunct| conjunct == filter)
    })
}

#[stacksafe::stacksafe]
fn collect_decisions<'a>(
    plan: &'a LogicalPlan,
    path: &mut Vec<usize>,
    ancestors: &mut Vec<&'a LogicalPlan>,
    stats: &dyn StatisticsProvider,
    out: &mut HashMap<Vec<usize>, ScanDecision>,
) -> Result<(), IrError> {
    if let LogicalPlan::TableScan(spec) = plan {
        let decision = analyze_scan(spec, ancestors, stats);
        if !decision.columns.is_empty() {
            out.insert(path.clone(), decision);
        }
    }
    let mut idx = 0usize;
    plan.try_for_each_child(|child| {
        path.push(idx);
        idx += 1;
        ancestors.push(plan);
        let res = collect_decisions(child, path, ancestors, stats, out);
        ancestors.pop();
        path.pop();
        res
    })
}

fn qualified_scan_schema(spec: &TableScanSpec) -> Schema {
    let mut schema = spec.schema.clone();
    for field in &mut schema.fields {
        if field.qualifier.is_none() {
            field.qualifier = Some(spec.table_name.clone());
        }
    }
    schema
}

fn analyze_scan(
    spec: &TableScanSpec,
    ancestors: &[&LogicalPlan],
    stats: &dyn StatisticsProvider,
) -> ScanDecision {
    let mut decision = ScanDecision::default();
    if !stats.supports_length_projections(&spec.table_name) {
        return decision;
    }
    let raw_projection: Vec<usize> = match &spec.projection {
        Some(indices) => indices.clone(),
        None => (0..spec.schema.len()).collect(),
    };
    let Ok(current_schema) = spec.try_projected_schema() else {
        return decision;
    };
    let full_schema = qualified_scan_schema(spec);
    for (col_idx, field) in spec.schema.fields.iter().enumerate() {
        if !matches!(field.data_type, DataType::Utf8 | DataType::Binary) {
            continue;
        }
        let Some(raw_slot) = raw_projection.iter().position(|&i| i == col_idx) else {
            continue;
        };
        let dtype = field.data_type.clone();
        let mut kinds = Kinds::default();
        let mut referenced = false;
        let mut exclusive = true;
        for filter in &spec.filters {
            if !expr_eligible(
                filter,
                &full_schema,
                &[col_idx],
                &dtype,
                &mut kinds,
                &mut referenced,
            ) {
                exclusive = false;
                break;
            }
            if expr_mentions_column(filter, &full_schema, col_idx)
                && !scan_filter_covered(filter, ancestors)
            {
                // Removing a pushed scan filter is only safe when an enclosing Filter still
                // evaluates it; otherwise keep the raw column and skip the rewrite.
                exclusive = false;
                break;
            }
        }
        if !exclusive {
            continue;
        }
        let mut tracked = vec![raw_slot];
        let mut child_schema = current_schema.clone();
        for parent in ancestors.iter().rev() {
            if tracked.is_empty() {
                break;
            }
            let parent_schema = parent.schema();
            match parent {
                LogicalPlan::Filter { predicate, .. } => {
                    if !expr_eligible(
                        predicate,
                        &child_schema,
                        &tracked,
                        &dtype,
                        &mut kinds,
                        &mut referenced,
                    ) {
                        exclusive = false;
                        break;
                    }
                    tracked = map_tracked(&child_schema, &tracked, &parent_schema);
                }
                LogicalPlan::Sort { exprs, .. } => {
                    for sort in exprs {
                        if !expr_eligible(
                            &sort.expr,
                            &child_schema,
                            &tracked,
                            &dtype,
                            &mut kinds,
                            &mut referenced,
                        ) {
                            exclusive = false;
                            break;
                        }
                    }
                    if !exclusive {
                        break;
                    }
                    tracked = map_tracked(&child_schema, &tracked, &parent_schema);
                }
                LogicalPlan::Limit { .. } => {
                    tracked = map_tracked(&child_schema, &tracked, &parent_schema);
                }
                LogicalPlan::Project { exprs, .. } => {
                    let mut next = Vec::new();
                    for (j, expr) in exprs.iter().enumerate() {
                        if !expr_eligible(
                            expr,
                            &child_schema,
                            &tracked,
                            &dtype,
                            &mut kinds,
                            &mut referenced,
                        ) {
                            exclusive = false;
                            break;
                        }
                        if is_tracked_column(expr, &child_schema, &tracked) {
                            next.push(j);
                        }
                    }
                    if !exclusive {
                        break;
                    }
                    tracked = next;
                }
                LogicalPlan::Aggregate {
                    group_exprs,
                    aggr_exprs,
                    ..
                } => {
                    for expr in group_exprs.iter().chain(aggr_exprs) {
                        if !expr_eligible(
                            expr,
                            &child_schema,
                            &tracked,
                            &dtype,
                            &mut kinds,
                            &mut referenced,
                        ) {
                            exclusive = false;
                            break;
                        }
                    }
                    if !exclusive {
                        break;
                    }
                    // A raw group key must keep the original value, not just its length.
                    for group in group_exprs {
                        if is_tracked_column(group, &child_schema, &tracked) {
                            exclusive = false;
                            break;
                        }
                    }
                    if !exclusive {
                        break;
                    }
                    tracked.clear();
                }
                _ => {
                    exclusive = false;
                    break;
                }
            }
            child_schema = parent_schema;
        }
        // Raw values that remain in the root output cannot be replaced by lengths.
        if exclusive && !tracked.is_empty() {
            exclusive = false;
        }
        if exclusive && (kinds.chars || kinds.bytes) {
            decision.columns.insert(col_idx, ColumnDecision { kinds });
        }
    }
    decision
}

fn map_tracked(schema: &Schema, tracked: &[usize], out: &Schema) -> Vec<usize> {
    tracked
        .iter()
        .filter_map(|&index| {
            let field = schema.fields.get(index)?;
            out.resolve_column(field.id, field.qualifier.as_deref(), &field.name)
        })
        .collect()
}

fn is_tracked_column(expr: &Expr, schema: &Schema, tracked: &[usize]) -> bool {
    let Expr::Column {
        id,
        qualifier,
        name,
        ..
    } = expr
    else {
        return false;
    };
    schema
        .resolve_column(*id, qualifier.as_deref(), name)
        .is_some_and(|index| tracked.contains(&index))
}

fn expr_mentions_column(expr: &Expr, schema: &Schema, column: usize) -> bool {
    let mut found = false;
    expr.any_expr(&mut |node| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = node
            && schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .is_some_and(|index| index == column)
        {
            found = true;
            return true;
        }
        false
    });
    found
}

#[stacksafe::stacksafe]
fn expr_eligible(
    expr: &Expr,
    schema: &Schema,
    tracked: &[usize],
    dtype: &DataType,
    kinds: &mut Kinds,
    referenced: &mut bool,
) -> bool {
    if let Some(kind) = length_call_kind(expr, schema, tracked, dtype) {
        kinds.insert(kind);
        *referenced = true;
        return true;
    }
    if empty_predicate_op(expr, schema, tracked, dtype).is_some() {
        kinds.insert(LengthKind::Char);
        *referenced = true;
        return true;
    }
    match expr {
        Expr::ScalarSubquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
            // Outer references may reach the tracked column through a subquery.
            return false;
        }
        Expr::Column { .. } => {
            if is_tracked_column(expr, schema, tracked) {
                *referenced = true;
                return false;
            }
            return true;
        }
        _ => {}
    }
    let mut ok = true;
    let _ = map_expr_children_infallible(expr.clone(), |child| {
        if ok && !expr_eligible(&child, schema, tracked, dtype, kinds, referenced) {
            ok = false;
        }
        Transformed::no(child)
    });
    ok
}

fn length_call_kind(
    expr: &Expr,
    schema: &Schema,
    tracked: &[usize],
    dtype: &DataType,
) -> Option<LengthKind> {
    let Expr::ScalarFunction { func, args, .. } = expr else {
        return None;
    };
    if args.len() != 1 || !is_tracked_column(&args[0], schema, tracked) {
        return None;
    }
    match func {
        ScalarFunc::Length => match dtype {
            DataType::Utf8 => Some(LengthKind::Char),
            DataType::Binary => Some(LengthKind::Byte),
            _ => None,
        },
        ScalarFunc::OctetLength => match dtype {
            DataType::Utf8 | DataType::Binary => Some(LengthKind::Byte),
            _ => None,
        },
        _ => None,
    }
}

fn empty_predicate_op(
    expr: &Expr,
    schema: &Schema,
    tracked: &[usize],
    dtype: &DataType,
) -> Option<BinaryOp> {
    if !matches!(dtype, DataType::Utf8) {
        return None;
    }
    let Expr::BinaryExpr {
        left, op, right, ..
    } = expr
    else {
        return None;
    };
    if !matches!(op, BinaryOp::Eq | BinaryOp::NotEq) {
        return None;
    }
    let empty_literal =
        |expr: &Expr| matches!(expr, Expr::Literal(ScalarValue::Utf8(s)) if s.is_empty());
    let matches = (is_tracked_column(left, schema, tracked) && empty_literal(right))
        || (is_tracked_column(right, schema, tracked) && empty_literal(left));
    matches.then_some(*op)
}

#[stacksafe::stacksafe]
fn rewrite_node(
    plan: &mut LogicalPlan,
    path: &mut Vec<usize>,
    decisions: &HashMap<Vec<usize>, ScanDecision>,
    changed: &mut bool,
) -> Result<LengthEnv, IrError> {
    match plan {
        LogicalPlan::TableScan(spec) => {
            if let Some(decision) = decisions.get(path) {
                rewrite_scan(spec, decision, changed)?;
            }
            build_env(spec)
        }
        LogicalPlan::Filter { input, predicate } => {
            path.push(0);
            let env = rewrite_node(input, path, decisions, changed)?;
            path.pop();
            let schema = input.schema_ref().into_owned();
            let mut local = false;
            let original =
                std::mem::replace(predicate, Expr::Literal(ScalarValue::Null(DataType::Null)));
            *predicate = rewrite_expr(original, &schema, &env, &mut local);
            *changed |= local;
            Ok(env)
        }
        LogicalPlan::Sort { input, exprs } => {
            path.push(0);
            let env = rewrite_node(input, path, decisions, changed)?;
            path.pop();
            let schema = input.schema_ref().into_owned();
            let mut local = false;
            for sort in exprs {
                let original = std::mem::replace(
                    &mut sort.expr,
                    Expr::Literal(ScalarValue::Null(DataType::Null)),
                );
                sort.expr = rewrite_expr(original, &schema, &env, &mut local);
            }
            *changed |= local;
            Ok(env)
        }
        LogicalPlan::Limit { input, .. } => {
            path.push(0);
            let env = rewrite_node(input, path, decisions, changed)?;
            path.pop();
            Ok(env)
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            path.push(0);
            let env = rewrite_node(input, path, decisions, changed)?;
            path.pop();
            let in_schema = input.schema_ref().into_owned();
            let mut local = false;
            let mut out_env = vec![None; schema.len()];
            for (j, expr) in exprs.iter_mut().enumerate() {
                let original =
                    std::mem::replace(expr, Expr::Literal(ScalarValue::Null(DataType::Null)));
                let rewritten = rewrite_expr(original, &in_schema, &env, &mut local);
                if let Expr::Column {
                    id,
                    qualifier,
                    name,
                    ..
                } = &rewritten
                    && let Some(index) = in_schema.resolve_column(*id, qualifier.as_deref(), name)
                    && let Some(Some(refs)) = env.get(index)
                {
                    out_env[j] = Some(refs.clone());
                }
                *expr = rewritten;
            }
            *changed |= local;
            Ok(out_env)
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            schema,
            ..
        } => {
            path.push(0);
            let env = rewrite_node(input, path, decisions, changed)?;
            path.pop();
            let in_schema = input.schema_ref().into_owned();
            let mut local = false;
            for expr in group_exprs.iter_mut().chain(aggr_exprs.iter_mut()) {
                let original =
                    std::mem::replace(expr, Expr::Literal(ScalarValue::Null(DataType::Null)));
                *expr = rewrite_expr(original, &in_schema, &env, &mut local);
            }
            *changed |= local;
            Ok(vec![None; schema.len()])
        }
        other => {
            let mut idx = 0usize;
            other.try_for_each_child_mut(|child| {
                path.push(idx);
                idx += 1;
                let res = rewrite_node(child, path, decisions, changed);
                path.pop();
                res.map(|_| ())
            })?;
            Ok(Vec::new())
        }
    }
}

fn rewrite_scan(
    spec: &mut TableScanSpec,
    decision: &ScanDecision,
    changed: &mut bool,
) -> Result<(), IrError> {
    let mut columns: Vec<_> = decision
        .columns
        .iter()
        .map(|(&column, &d)| (column, d.kinds))
        .collect();
    columns.sort_by_key(|(column, _)| *column);
    for (column, kinds) in &columns {
        let wanted = [
            (LengthKind::Char, kinds.chars),
            (LengthKind::Byte, kinds.bytes),
        ];
        for (kind, needed) in wanted {
            if !needed {
                continue;
            }
            if !spec
                .length_projections
                .iter()
                .any(|lp| lp.column == *column && lp.kind == kind)
            {
                spec.length_projections.push(LengthProjection {
                    column: *column,
                    kind,
                    id: next_column_id(),
                });
                *changed = true;
            }
        }
    }
    for lp in &mut spec.length_projections {
        if !lp.id.is_bound() {
            lp.id = next_column_id();
            *changed = true;
        }
    }
    if !spec.filters.is_empty() {
        let full_schema = qualified_scan_schema(spec);
        let before = spec.filters.len();
        spec.filters.retain(|filter| {
            !columns
                .iter()
                .any(|(column, _)| expr_mentions_column(filter, &full_schema, *column))
        });
        if spec.filters.len() != before {
            *changed = true;
        }
    }
    Ok(())
}

fn build_env(spec: &TableScanSpec) -> Result<LengthEnv, IrError> {
    let schema = spec.try_projected_schema()?;
    let mut env = vec![None; schema.len()];
    if spec.length_projections.is_empty() {
        return Ok(env);
    }
    let raw_projection: Vec<usize> = match &spec.projection {
        Some(indices) => indices.clone(),
        None => (0..spec.schema.len()).collect(),
    };
    let fields = spec.try_length_output_fields()?;
    for (i, (lp, field)) in spec
        .length_projections
        .iter()
        .zip(fields.iter())
        .enumerate()
    {
        let Some(raw_slot) = raw_projection.iter().position(|&c| c == lp.column) else {
            continue;
        };
        let _ = i;
        let expr = col_ref(field);
        let refs = env[raw_slot].get_or_insert(LenRefs {
            chars: None,
            bytes: None,
        });
        match lp.kind {
            LengthKind::Char => refs.chars = Some(expr),
            LengthKind::Byte => refs.bytes = Some(expr),
        }
    }
    Ok(env)
}

fn rewrite_expr(expr: Expr, schema: &Schema, env: &LengthEnv, changed: &mut bool) -> Expr {
    let res = transform_expr_up_infallible(expr, &mut |node| {
        if let Some(replacement) = length_replacement(&node, schema, env) {
            *changed = true;
            return Transformed::yes(replacement);
        }
        if let Some(replacement) = empty_replacement(&node, schema, env) {
            *changed = true;
            return Transformed::yes(replacement);
        }
        Transformed::no(node)
    });
    res.data
}

fn length_replacement(expr: &Expr, schema: &Schema, env: &LengthEnv) -> Option<Expr> {
    let Expr::ScalarFunction { func, args, .. } = expr else {
        return None;
    };
    if args.len() != 1 {
        return None;
    }
    let Expr::Column {
        id,
        qualifier,
        name,
        ..
    } = &args[0]
    else {
        return None;
    };
    let index = schema.resolve_column(*id, qualifier.as_deref(), name)?;
    let refs = env.get(index)?.as_ref()?;
    match func {
        ScalarFunc::Length => match schema.field(index).data_type {
            DataType::Utf8 => refs.chars.clone(),
            DataType::Binary => refs.bytes.clone(),
            _ => None,
        },
        ScalarFunc::OctetLength => refs.bytes.clone(),
        _ => None,
    }
}

fn empty_replacement(expr: &Expr, schema: &Schema, env: &LengthEnv) -> Option<Expr> {
    let Expr::BinaryExpr {
        left, op, right, ..
    } = expr
    else {
        return None;
    };
    if !matches!(op, BinaryOp::Eq | BinaryOp::NotEq) {
        return None;
    }
    let empty_literal =
        |expr: &Expr| matches!(expr, Expr::Literal(ScalarValue::Utf8(s)) if s.is_empty());
    let column = if empty_literal(right) && is_column_expr(left) {
        left.as_ref()
    } else if empty_literal(left) && is_column_expr(right) {
        right.as_ref()
    } else {
        return None;
    };
    let Expr::Column {
        id,
        qualifier,
        name,
        ..
    } = column
    else {
        return None;
    };
    let index = schema.resolve_column(*id, qualifier.as_deref(), name)?;
    if !matches!(schema.field(index).data_type, DataType::Utf8) {
        return None;
    }
    let len = env.get(index)?.as_ref()?.chars.clone()?;
    let cmp = if matches!(op, BinaryOp::Eq) {
        BinaryOp::Eq
    } else {
        BinaryOp::Gt
    };
    Some(binary(len, cmp, Expr::Literal(ScalarValue::Int32(0))))
}

fn is_column_expr(expr: &Expr) -> bool {
    matches!(expr, Expr::Column { .. })
}
