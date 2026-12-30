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

//! Deterministic IR normalization pass establishing canonical operator and expression form.

pub(crate) mod expr;
pub(crate) mod plan;

#[cfg(feature = "test-utils")]
pub(crate) use expr::canonicalize_expr;
pub(crate) use expr::canonicalize_expr_with_index;
#[cfg(feature = "test-utils")]
pub(crate) use expr::cmp_expr_canonical;
#[cfg(feature = "test-utils")]
pub(crate) use expr::is_reorder_safe;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use plan::canonicalize_plan_node_lazy;
pub(crate) use plan::check_plan_node_canonical;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::SubtreePassTag;

/// Canonicalizes scalar expressions and logical plan shapes into a deterministic
/// normal form while strictly preserving error, overflow, float, and three-valued
/// `NULL` semantics.
pub struct Canonicalize;

impl OptimizerRule for Canonicalize {
    fn name(&self) -> &'static str {
        "Canonicalize"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::Canonicalize)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        let (res, out_id) = memo.rewrite_lazy_with_id_opt(
            plan,
            root_id,
            ScopeId::EMPTY,
            Some((SubtreePassTag::Canonicalize as u8, false)),
            goose_ir::memo::PlanFeatures::EMPTY,
            &mut |node, id, child_ids, memo, scope, env| {
                canonicalize_plan_node_lazy(node, id, child_ids, memo, scope, env)
            },
        )?;
        Ok((res.data, res.transformed, Some(out_id)))
    }
}
