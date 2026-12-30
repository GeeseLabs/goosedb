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

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::NumericBound;
use goose_ir::split_conjunction_ref;
use goose_ir::transform_plan_up;

use crate::BuiltinRuleId;
use crate::OptimizerRule;

pub struct WindowTopNPushdown;
impl OptimizerRule for WindowTopNPushdown {
    fn name(&self) -> &'static str {
        "WindowTopNPushdown"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::WindowTopNPushdown)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        _memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        let result = transform_plan_up(plan, &mut |mut node| {
            let mut changed = false;
            if let LogicalPlan::Filter { input, predicate } = &mut node {
                let mut probe = input.as_ref();
                while let LogicalPlan::Project { input: child, .. } = probe {
                    probe = child;
                }
                if !matches!(
                    probe,
                    LogicalPlan::Window { window_exprs, .. }
                        if WindowExpr::supports_prefix(window_exprs)
                ) {
                    return Ok(Transformed::no(node));
                }
                let mut input = input.as_mut();
                let initial = split_conjunction_ref(predicate);
                let conjuncts = initial.len();
                let filter_safe =
                    goose_function::expr_is_infallible(predicate, Some(&input.schema_ref()));
                let mut mapped_owned: Option<Vec<Expr>> = None;
                while let LogicalPlan::Project {
                    input: child,
                    exprs,
                    schema,
                } = input
                {
                    let source = child.schema_ref();
                    if !exprs
                        .iter()
                        .all(|e| goose_function::expr_is_infallible(e, Some(&source)))
                    {
                        return Ok(Transformed::no(node));
                    }
                    let remap = |p: &Expr| {
                        crate::support::bindings::map_columns(p, |column| {
                            let expr =
                                exprs.get(crate::support::bindings::slot(column, schema)?)?;
                            matches!(expr, Expr::Column { .. }).then(|| expr.clone())
                        })
                    };
                    mapped_owned = Some(match &mapped_owned {
                        Some(prev) => prev.iter().filter_map(remap).collect(),
                        None => initial.iter().copied().filter_map(remap).collect(),
                    });
                    input = child;
                }
                if let LogicalPlan::Window {
                    window_exprs,
                    partition_limit,
                    schema,
                    input: source,
                } = input
                    && WindowExpr::supports_prefix(window_exprs)
                {
                    let input_schema = source.schema_ref();
                    if !window_exprs.iter().all(|w| prefix_safe(w, &input_schema)) {
                        return Ok(Transformed::no(node));
                    }
                    // An empty prefix bypasses even partitioning and sorting.
                    let keys_safe = std::cell::LazyCell::new(|| {
                        window_exprs.iter().all(|w| {
                            w.partition_by
                                .iter()
                                .chain(w.order_by.iter().map(|s| &s.expr))
                                .all(|e| goose_function::expr_is_infallible(e, Some(&input_schema)))
                        })
                    });
                    let base_len = schema.len().saturating_sub(window_exprs.len());
                    let bind_window = |p: &Expr| {
                        crate::support::bindings::map_columns(p, |c| {
                            Some(goose_ir::col_ref(
                                schema
                                    .fields
                                    .get(crate::support::bindings::slot(c, schema)?)?,
                            ))
                        })
                    };
                    let predicates = match &mapped_owned {
                        Some(prev) => prev.iter().filter_map(bind_window).collect::<Vec<_>>(),
                        None => initial
                            .iter()
                            .copied()
                            .filter_map(bind_window)
                            .collect::<Vec<_>>(),
                    };
                    // Dropping rows must not hide an error in another arm of the
                    // filter. A narrow integer cast needs a proof for every rank,
                    // including those beyond the requested prefix.
                    if !filter_safe {
                        let max_rows = std::cell::LazyCell::new(|| {
                            LogicalProperties::derive(source)
                                .max_rows
                                .unwrap_or(usize::MAX) as i128
                        });
                        let bounds = |slot: usize| {
                            let idx = slot.checked_sub(base_len)?;
                            window_exprs.get(idx)?.func.is_rank().then(|| {
                                NumericBound::Integer(1, (*max_rows).min(i64::MAX as i128))
                            })
                        };
                        if predicates.len() != conjuncts
                            || !predicates.iter().all(|p| {
                                p.is_infallible_with(
                                    Some(schema),
                                    false,
                                    &goose_function::scalar_is_total,
                                    Some((false, Some(&bounds))),
                                )
                            })
                        {
                            return Ok(Transformed::no(node));
                        }
                    }
                    for (idx, w) in window_exprs.iter().enumerate() {
                        if !w.func.is_rank() {
                            continue;
                        }
                        let Some(rank_id) = schema
                            .fields
                            .get(base_len + idx)
                            .map(goose_ir::Field::column_id)
                            .filter(|id| id.is_bound())
                        else {
                            continue;
                        };
                        for e in &predicates {
                            if let Some(k) = rank_limit(e, rank_id)
                                && partition_limit.is_none_or(|old| k < old)
                                && (k != 0 || *keys_safe)
                            {
                                *partition_limit = Some(k);
                                changed = true;
                            }
                        }
                    }
                }
            }
            Ok(Transformed {
                data: node,
                transformed: changed,
            })
        })?;
        let out_id = (!result.transformed).then_some(root_id);
        Ok((result.data, result.transformed, out_id))
    }
}

fn prefix_safe(window: &WindowExpr, input: &Schema) -> bool {
    // Integer and decimal SUM check the result on every row. AVG converts
    // the wide accumulator directly to Float64, including for decimal inputs.
    let safe = match window.func {
        WindowFunc::Sum => {
            matches!(window.args.as_slice(), [arg] if arg.data_type(input).is_ok_and(|ty| ty.is_float()))
        }
        WindowFunc::Count
        | WindowFunc::Min
        | WindowFunc::Max
        | WindowFunc::Avg
        | WindowFunc::RowNumber
        | WindowFunc::Rank
        | WindowFunc::DenseRank
        | WindowFunc::Lag
        | WindowFunc::FirstValue => true,
        WindowFunc::StddevSamp
        | WindowFunc::SkewnessSamp
        | WindowFunc::SkewnessPop
        | WindowFunc::KurtosisSamp
        | WindowFunc::KurtosisPop => false,
        WindowFunc::Lead
        | WindowFunc::LastValue
        | WindowFunc::NthValue
        | WindowFunc::Ntile
        | WindowFunc::PercentRank
        | WindowFunc::CumeDist => false,
    };
    safe && window
        .args
        .iter()
        .chain(window.filter.as_deref())
        .all(|e| goose_function::expr_is_infallible(e, Some(input)))
}

#[stacksafe::stacksafe]
pub(crate) fn rank_limit(expr: &Expr, rank: goose_ir::ColumnId) -> Option<usize> {
    fn positive(e: &Expr) -> Option<usize> {
        let Expr::Literal(value) = e else { return None };
        usize::try_from(value.as_integer()?).ok()
    }
    let is_rank = |mut e: &Expr| {
        // The caller has proved these integer conversions cannot overflow.
        while let Expr::Cast { expr, data_type } = e {
            if !data_type.is_integer() {
                return false;
            }
            e = expr;
        }
        crate::support::bindings::column_id(e) == Some(rank)
    };
    let (expr, negated) = match expr {
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr,
            ..
        } => (expr.as_ref(), true),
        _ => (expr, false),
    };
    match expr {
        Expr::Between {
            expr,
            high,
            negated: false,
            ..
        } if !negated && is_rank(expr) => positive(high),
        Expr::InList {
            expr,
            list,
            negated: false,
        } if !negated && is_rank(expr) && !list.is_empty() => {
            list.iter().try_fold(0, |k, v| Some(k.max(positive(v)?)))
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if !negated && op.is_logical() => {
            let left = rank_limit(left, rank);
            let right = rank_limit(right, rank);
            if *op == BinaryOp::Or {
                Some(left?.max(right?))
            } else {
                left.into_iter().chain(right).min()
            }
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } => {
            let (op, k) = if is_rank(left) {
                (*op, positive(right)?)
            } else if is_rank(right) {
                (op.flip_comparison()?, positive(left)?)
            } else {
                return None;
            };
            match (negated, op) {
                (false, BinaryOp::LtEq | BinaryOp::Eq) | (true, BinaryOp::Gt) => Some(k),
                (false, BinaryOp::Lt) | (true, BinaryOp::GtEq) => Some(k.saturating_sub(1)),
                _ => None,
            }
        }
        _ => None,
    }
}
