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

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::ControlError;

#[derive(Default)]
pub struct LocalAdmission {
    admitted: Mutex<usize>,
    released: Condvar,
}

pub struct Lease {
    admission: Arc<LocalAdmission>,
    weight: usize,
}

impl Drop for Lease {
    fn drop(&mut self) {
        *self.admission.admitted.lock() -= self.weight;
        self.admission.released.notify_all();
    }
}

pub fn materializes(plan: &LogicalPlan) -> bool {
    let mut pending = vec![plan];
    while let Some(node) = pending.pop() {
        match node {
            LogicalPlan::Join { .. } | LogicalPlan::Window { .. } | LogicalPlan::Sort { .. } => {
                return true;
            }
            LogicalPlan::Aggregate {
                group_exprs,
                grouping_sets,
                aggr_exprs,
                ..
            } if !group_exprs.is_empty()
                || !grouping_sets.is_empty()
                || aggr_exprs.iter().any(aggregate_state_grows) =>
            {
                return true;
            }
            _ => (),
        }
        pending.extend(node.children());
    }
    false
}

fn aggregate_state_grows(expr: &Expr) -> bool {
    expr.any_expr(&mut |child| match child {
        Expr::Aggregate { func, distinct, .. } => {
            *distinct || func.is_holistic() || func.accepts_order_by()
        }
        _ => false,
    })
}

/// Limits simultaneous materialization in a container. Scan estimates describe the
/// decoded input; a spillable operator may also own query state and encode a second
/// copy of its input for replay. Pure scans and other streaming queries keep running.
pub fn acquire(
    host: &goose_ir::GlobalContext,
    plan: &LogicalPlan,
    scan_bytes: u64,
    config: &ExecutionConfig,
    cancel: Option<&AtomicBool>,
) -> exn::Result<Option<Lease>, ControlError> {
    if scan_bytes == 0 || !matches!(config.execution_mode, ExecutionMode::Local) {
        return Ok(None);
    }
    let Some(budget) = goose_vector::ContainerMemory::current_for_host(host) else {
        return Ok(None);
    };
    if !materializes(plan) {
        return Ok(None);
    }
    let capacity = budget.limit().max(1);
    let input = usize::try_from(scan_bytes).unwrap_or(usize::MAX);
    let state = input.min(config.memory_limit_bytes.unwrap_or(capacity));
    let weight = input.saturating_mul(2).saturating_add(state).min(capacity);
    let admission = host.extension_or_init(|_| LocalAdmission::default());
    admission
        .wait(capacity, weight, config.query_deadline, cancel)
        .map(Some)
}

impl LocalAdmission {
    pub fn wait(
        self: Arc<Self>,
        capacity: usize,
        weight: usize,
        deadline: goose_vector::QueryDeadline,
        cancel: Option<&AtomicBool>,
    ) -> exn::Result<Lease, ControlError> {
        let mut admitted = self.admitted.lock();
        loop {
            let remaining = deadline.remaining_ms();
            if remaining == Some(0) {
                exn::bail!(ControlError::timeout(
                    "Query timed out waiting for local memory"
                ));
            }
            if cancel.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                exn::bail!(ControlError::cancelled(
                    "Query cancelled while waiting for local memory"
                ));
            }
            if weight <= capacity - *admitted {
                *admitted += weight;
                break;
            }
            self.released.wait_for(
                &mut admitted,
                Duration::from_millis(remaining.unwrap_or(50).min(50)),
            );
        }
        drop(admitted);
        Ok(Lease {
            admission: self,
            weight,
        })
    }
}
