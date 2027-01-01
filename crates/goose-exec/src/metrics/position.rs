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

//! Stable occurrence IDs in the same preorder as PhysicalPlan::visit.
//! The execution cursor follows child edges, irrespective of build order,
//! driver count, fusion, or cloning a CTE definition to extend its lifetime.

use std::sync::Arc;

use goose_ir::PlanId;

use crate::planner::PhysicalPlan;

#[derive(Default)]
struct Edges {
    nodes: Vec<std::ops::Range<usize>>,
    inputs: Vec<PlanId>,
}

impl Edges {
    #[stacksafe::stacksafe]
    fn append(&mut self, plan: &PhysicalPlan) -> PlanId {
        let id = PlanId::new(u32::try_from(self.nodes.len()).expect("plan exceeds u32 nodes"));
        let first = self.inputs.len();
        plan.for_each_child(|_| self.inputs.push(id));
        self.nodes.push(first..self.inputs.len());
        let mut slot = first;
        plan.for_each_child(|child| {
            self.inputs[slot] = self.append(child);
            slot += 1;
        });
        id
    }
}

#[derive(Clone)]
pub(crate) struct Position {
    edges: Arc<Edges>,
    pub(crate) id: PlanId,
}

impl Position {
    pub(crate) fn root(plan: &PhysicalPlan) -> Self {
        let mut edges = Edges::default();
        let id = edges.append(plan);
        Self {
            edges: Arc::new(edges),
            id,
        }
    }

    pub(crate) fn child(&self, index: usize) -> Option<Self> {
        let range = self.edges.nodes.get(self.id.as_usize())?.clone();
        let id = *self.edges.inputs[range].get(index)?;
        Some(Self {
            edges: self.edges.clone(),
            id,
        })
    }
}

/// Number any execution-only work after the physical occurrences. Replaying
/// this preorder when rendering also supports profiles captured without IDs.
#[derive(Clone, Copy)]
pub(super) struct Numbering {
    next: u32,
}

impl Numbering {
    pub(super) fn new(profile: &super::ExecutionProfile) -> Self {
        let mut stack = profile
            .root
            .iter()
            .chain(profile.exchange_profiles.values())
            .collect::<Vec<_>>();
        // Profiles saved before physical IDs used one-based display labels.
        let mut next = 1;
        while let Some(node) = stack.pop() {
            if let Some(id) = node.metrics.plan_id {
                next = next.max(id.as_u32().saturating_add(1));
            }
            stack.extend(&node.children);
        }
        Self { next }
    }

    pub(super) fn identify(&mut self, node: &super::ExecutionProfileNode) -> PlanId {
        node.metrics.plan_id.unwrap_or_else(|| {
            let id = PlanId::new(self.next);
            self.next = self.next.saturating_add(1);
            id
        })
    }
}
