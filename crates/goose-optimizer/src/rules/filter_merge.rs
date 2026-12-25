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
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::domain::ProvenDomain;
use goose_ir::lit;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::properties::MAX_DOMAIN_RANGES;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::SUBTREE_FILTER_MERGE;
use crate::support::bindings::resolved_col_ref;

/// Only a complete filter can discard UNKNOWN. Leave subexpressions, including the
/// operands of NOT and OR, intact even when their TRUE sets are empty.
pub(crate) fn simplify(predicate: &Expr, schema: &Schema) -> Option<Expr> {
    let Expr::BinaryExpr {
        left, op, right, ..
    } = predicate
    else {
        return None;
    };
    if !op.is_logical() {
        return None;
    }
    let (i, a) = ProvenDomain::from_predicate(left, schema)?;
    let (j, b) = ProvenDomain::from_predicate(right, schema)?;
    if i != j || a.ranges().len() > MAX_DOMAIN_RANGES || b.ranges().len() > MAX_DOMAIN_RANGES {
        return None;
    }
    let d = if *op == BinaryOp::And {
        a.intersect(&b)
    } else {
        a.union(&b)
    };
    if d.is_empty() {
        return Some(lit(false));
    }
    if let Some(v) = d.singleton_literal() {
        return Some(resolved_col_ref(schema, i)?.eq(Expr::Literal(v)));
    }
    if d == a {
        Some((**left).clone())
    } else if d == b {
        Some((**right).clone())
    } else {
        None
    }
}

/// Collapses a `Filter` whose predicate is a boolean/null literal (or matches an extra
/// caller-proven contradiction such as an inverted `BETWEEN` range) into either its child
/// plan or an empty `Values` relation.
pub(crate) fn collapse_literal_filter(
    input: &mut LogicalPlan,
    predicate: &Expr,
    child_id: PlanId,
    memo: &mut PlanMemo,
    extra_empty: bool,
) -> Option<(LogicalPlan, PlanId)> {
    if matches!(predicate, Expr::Literal(ScalarValue::Boolean(true))) {
        return Some((input.take(), child_id));
    }
    if matches!(
        predicate,
        Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_))
    ) || extra_empty
    {
        let in_schema = memo.schema_of(child_id);
        let empty_plan = LogicalPlan::empty((*in_schema).clone());
        let out_id = memo.intern_with_children(&empty_plan, &[]);
        return Some((empty_plan, out_id));
    }
    None
}

/// Combines adjacent `Filter` nodes and removes tautological (`true`) filters.
pub struct FilterMerge;

impl OptimizerRule for FilterMerge {
    fn name(&self) -> &'static str {
        "FilterMerge"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::FilterMerge)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        let (res, out_id) = memo.rewrite_lazy_with_id_opt(
            plan,
            root_id,
            goose_ir::memo::ScopeId::EMPTY,
            Some((SUBTREE_FILTER_MERGE, false)),
            goose_ir::memo::PlanFeatures::HAS_FILTER
                .union(goose_ir::memo::PlanFeatures::HAS_SUBQUERY_OR_OUTER),
            &mut |mut node, node_id, child_ids, memo, _scope, _env| match &mut node {
                LogicalPlan::Filter { input, predicate } => {
                    let mut changed = false;
                    let mut cur_cid = child_ids[0];
                    if !matches!(predicate, Expr::Literal(_))
                        && let LogicalPlan::Filter {
                            input: inner,
                            predicate: prior,
                        } = input.as_mut()
                    {
                        *predicate = prior.take().and(predicate.take());
                        **input = inner.take();
                        cur_cid = memo.child_ids_of(cur_cid)[0];
                        changed = true;
                    }
                    let in_schema = memo.schema_of(cur_cid);
                    if let Some(reduced) = simplify(predicate, &in_schema) {
                        *predicate = reduced;
                        changed = true;
                    }
                    if let Some((collapsed, out_id)) =
                        collapse_literal_filter(input, predicate, cur_cid, memo, false)
                    {
                        return Ok((Transformed::yes(collapsed), Some(out_id)));
                    }
                    let out_id = if changed {
                        Some(memo.intern_with_children(&node, &[cur_cid]))
                    } else {
                        Some(node_id)
                    };
                    Ok((
                        Transformed {
                            data: node,
                            transformed: changed,
                        },
                        out_id,
                    ))
                }
                _ => Ok((Transformed::no(node), Some(node_id))),
            },
        )?;
        Ok((res.data, res.transformed, Some(out_id)))
    }
}
