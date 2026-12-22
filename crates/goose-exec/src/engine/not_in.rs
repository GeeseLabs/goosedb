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

//! Engine wiring for fusing a consumed, uncorrelated NOT IN mark into a probe-side selection.

use super::*;
use crate::error::ExecError;
pub(super) use crate::operators::not_in::Membership;
use crate::planner::cardinality::plan_base_rows;
use crate::planner::filter_lineage::FusedNotInPlan;

pub(super) struct Spec<'a> {
    plan: &'a PhysicalPlan,
    pub(super) left: &'a PhysicalPlan,
    right: &'a PhysicalPlan,
    probe: usize,
    member: usize,
    schema: &'a Schema,
}

impl<'a> Spec<'a> {
    pub(super) fn new(plan: &'a PhysicalPlan) -> Option<Self> {
        let matched = FusedNotInPlan::match_plan(plan)?;
        Some(Self {
            plan: matched.plan,
            left: matched.left,
            right: matched.right,
            probe: matched.probe,
            member: matched.member,
            schema: matched.schema,
        })
    }

    /// Rejects in-memory `NOT IN` fusion when a spill runtime is active under a bounded memory
    /// pool that cannot comfortably fit the membership build, allowing execution to fall through
    /// to `execute_subquery_join` Grace spill.
    pub(super) fn admitted(&self, ctx: &ExecutionContext<'_>) -> bool {
        if ctx.spill_runtime.is_none() {
            return true;
        }
        let Some(pool) = ctx.memory_pool.as_ref() else {
            return true;
        };
        if !pool.is_bounded() {
            return true;
        }
        let row_bytes = self.right.schema().nominal_row_bytes().max(64);
        plan_base_rows(self.right, ctx.catalog).is_some_and(|rows| {
            (rows as usize).saturating_mul(row_bytes) <= pool.available_bytes() / 2
        })
    }

    pub(super) fn build(self, ctx: &ExecutionContext<'_>) -> exn::Result<Membership, ExecError> {
        let (stream, right_profile) = execute_node_stream(self.right, ctx, &mut None)?;
        let metrics = OperatorMetrics::new_join();
        ctx.register_flow_plan(self.plan, &metrics);
        let start = Instant::now();
        let (batch, _batch_charge) =
            collect_subquery_build(stream, Arc::new(self.right.schema()), None, &metrics, ctx)?;
        let global_facts = match self.right {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => {
                ctx.exchange_membership_facts.get(exchange_id).copied()
            }
            _ => None,
        };
        let membership = Membership::build_from_batch(
            &batch,
            self.member,
            self.probe,
            Arc::new(self.schema.clone()),
            ctx.config.num_drivers,
            ctx.memory_pool.clone(),
            Arc::clone(&metrics),
            &ctx.config.fast_paths,
            right_profile,
            global_facts,
        )?;
        metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        Ok(membership)
    }
}
