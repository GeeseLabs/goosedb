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

//! Single-point physical enforcer planning (`Exchange` / `Sort`) and application.

use std::fmt;

use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::column_slot;

use super::DeliveredDist;
use super::DeliveredProps;
use super::DistributionReq;
use super::OrderKeyProp;
use super::OrderReq;
use super::RequiredProps;
use super::order_satisfies;
use crate::error::ExecError;
use crate::planner::PhysicalPlan;

/// Single-point enforcer action computed between a candidate's `DeliveredProps`
/// and its parent's `RequiredProps`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EnforceAction {
    /// Delivered properties already satisfy the requirement; zero-cost pass-through.
    None,
    /// Insert one [`PhysicalPlan::Exchange`].
    Exchange(Partitioning),
    /// Insert one [`PhysicalPlan::Sort`].
    Sort(Vec<SortExpr>),
    /// Insert [`PhysicalPlan::Exchange`] first, then [`PhysicalPlan::Sort`] (since `Exchange`
    /// invalidates incoming order).
    ExchangeThenSort {
        partitioning: Partitioning,
        sort: Vec<SortExpr>,
    },
    /// Enforcement is forbidden or strictly dominated (e.g. `Exchange` over `Broadcast`,
    /// stacked `Exchange`, or unresolved key).
    Rejected(&'static str),
}

impl EnforceAction {
    pub fn is_rejected(&self) -> bool {
        matches!(self, Self::Rejected(_))
    }

    pub fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }
}

impl fmt::Display for EnforceAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("none"),
            Self::Exchange(part) => write!(f, "Exchange({part})"),
            Self::Sort(exprs) => {
                f.write_str("Sort(")?;
                for (i, e) in exprs.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{e}")?;
                }
                f.write_str(")")
            }
            Self::ExchangeThenSort { partitioning, sort } => {
                write!(f, "Exchange({partitioning}) -> Sort(")?;
                for (i, e) in sort.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{e}")?;
                }
                f.write_str(")")
            }
            Self::Rejected(reason) => write!(f, "REJECTED({reason})"),
        }
    }
}

/// Returns `true` when `plan` is directly an `Exchange` or a chain of direct-slot
/// `Project`s over an `Exchange` (so placing another `Exchange` above it would stack).
pub fn has_direct_root_exchange(mut plan: &PhysicalPlan) -> bool {
    loop {
        match plan {
            PhysicalPlan::Exchange { .. } => return true,
            PhysicalPlan::Project { input, exprs, .. } => {
                let schema = input.schema_ref();
                if !exprs.iter().all(|e| column_slot(e, &schema).is_some()) {
                    return false;
                }
                plan = input;
            }
            _ => return false,
        }
    }
}

/// Compute the minimal single-point [`EnforceAction`] to satisfy `req` from `delivered`.
///
/// Enforces two structural invariants:
/// 1. Never place an `Exchange` on top of `DeliveredDist::Broadcast`.
/// 2. When `forbid_stacked_exchange` is `true`, never stack an `Exchange` directly on top of an
///    existing `Exchange` (such paths are strictly dominated by relaxing to `Any`).
pub fn plan_enforcer(
    plan: &PhysicalPlan,
    delivered: &DeliveredProps,
    req: &RequiredProps,
    lprops: Option<&LogicalProperties>,
    forbid_stacked_exchange: bool,
) -> EnforceAction {
    let schema = plan.schema_ref();

    if req.local_only && !delivered.local_only && req.workers > 1 {
        return EnforceAction::Rejected("cannot enforce local_only after distributed execution");
    }

    let dist_ok = delivered
        .dist
        .satisfies(&req.dist, req.workers, &schema, lprops);

    let exchange_part = if dist_ok {
        None
    } else {
        if matches!(delivered.dist, DeliveredDist::Broadcast) {
            return EnforceAction::Rejected("cannot place Exchange above Broadcast");
        }
        if forbid_stacked_exchange && has_direct_root_exchange(plan) {
            return EnforceAction::Rejected("redundant stacked Exchange");
        }
        let Some(part) = partitioning_for_req(&req.dist, &schema) else {
            return EnforceAction::Rejected("unable to materialize Exchange key in schema");
        };
        Some(part)
    };

    // An Exchange destroys any previously delivered ordering.
    let order_after_dist: &[OrderKeyProp] = if exchange_part.is_some() {
        &[]
    } else {
        &delivered.order
    };
    let order_ok = order_satisfies(order_after_dist, &req.order, &schema, lprops);

    let sort_exprs = if order_ok {
        None
    } else {
        let OrderReq::Prefix(keys) = &req.order else {
            unreachable!("OrderReq::Any always satisfies");
        };
        let Some(exprs) = keys
            .iter()
            .map(|k| k.to_sort_expr(&schema))
            .collect::<Option<Vec<_>>>()
        else {
            return EnforceAction::Rejected("unable to materialize Sort key in schema");
        };
        Some(exprs)
    };

    match (exchange_part, sort_exprs) {
        (None, None) => EnforceAction::None,
        (Some(part), None) => EnforceAction::Exchange(part),
        (None, Some(sort)) => EnforceAction::Sort(sort),
        (Some(partitioning), Some(sort)) => EnforceAction::ExchangeThenSort { partitioning, sort },
    }
}

fn partitioning_for_req(req: &DistributionReq, schema: &Schema) -> Option<Partitioning> {
    match req {
        DistributionReq::Any => None,
        DistributionReq::Single => Some(Partitioning::Single),
        DistributionReq::Broadcast => Some(Partitioning::Broadcast),
        DistributionReq::HashExact { keys, workers }
        | DistributionReq::HashSubset { keys, workers } => {
            if keys.is_empty() {
                return Some(Partitioning::Single);
            }
            let exprs = keys
                .iter()
                .map(|k| k.to_expr(schema))
                .collect::<Option<Vec<_>>>()?;
            Some(Partitioning::Hash(exprs, (*workers).max(1)))
        }
    }
}

/// Apply a planned [`EnforceAction`] to `plan`, returning the enforced plan and its updated
/// [`DeliveredProps`].
pub fn apply_enforcer(
    plan: PhysicalPlan,
    delivered: DeliveredProps,
    action: EnforceAction,
    lprops: Option<&LogicalProperties>,
) -> exn::Result<(PhysicalPlan, DeliveredProps), ExecError> {
    let schema = plan.schema();
    match action {
        EnforceAction::None => Ok((plan, delivered)),
        EnforceAction::Exchange(partitioning) => {
            let new_dist = DeliveredDist::from_partitioning(&partitioning, &schema, lprops);
            let enforced = PhysicalPlan::Exchange {
                input: Box::new(plan),
                partitioning,
            };
            let new_props = DeliveredProps {
                workers: delivered.workers,
                dist: new_dist,
                order: Vec::new(),
                local_only: false,
            };
            Ok((enforced, new_props))
        }
        EnforceAction::Sort(exprs) => {
            let order = exprs
                .iter()
                .map(|e| OrderKeyProp::from_sort_expr(e, &schema))
                .collect();
            let enforced = PhysicalPlan::Sort {
                input: Box::new(plan),
                exprs,
            };
            let new_props = DeliveredProps { order, ..delivered };
            Ok((enforced, new_props))
        }
        EnforceAction::ExchangeThenSort { partitioning, sort } => {
            let new_dist = DeliveredDist::from_partitioning(&partitioning, &schema, lprops);
            let exchanged = PhysicalPlan::Exchange {
                input: Box::new(plan),
                partitioning,
            };
            let order = sort
                .iter()
                .map(|e| OrderKeyProp::from_sort_expr(e, &schema))
                .collect();
            let enforced = PhysicalPlan::Sort {
                input: Box::new(exchanged),
                exprs: sort,
            };
            let new_props = DeliveredProps {
                workers: delivered.workers,
                dist: new_dist,
                order,
                local_only: false,
            };
            Ok((enforced, new_props))
        }
        EnforceAction::Rejected(reason) => exn::bail!(ExecError::internal(format!(
            "cannot apply rejected enforcer action: {reason}"
        ))),
    }
}
