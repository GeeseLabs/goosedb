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

use crate::error::ExecError;
use crate::planner::PhysicalPlan;
use crate::planner::PhysicalPlan as P;
use crate::planner::properties::DeliveredDist;
use crate::planner::properties::DeliveredProps;
use crate::planner::properties::DistributionReq;
use crate::planner::properties::OrderKeyProp;
use crate::planner::properties::OrderReq;
use crate::planner::properties::PhysicalLayout;
use crate::planner::properties::RequiredProps;
use crate::planner::properties::delivered_distribution;
use crate::planner::properties::keys::row_partitioning;
use crate::planner::properties::order_satisfies;
use crate::planner::properties::partition_keys_of;
use crate::planner::properties::rows_already_distinct;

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
    pub(crate) fn from_steps(
        partitioning: Option<Partitioning>,
        order: Option<Vec<SortExpr>>,
    ) -> Self {
        match (partitioning, order) {
            (None, None) => Self::None,
            (Some(part), None) => Self::Exchange(part),
            (None, Some(sort)) => Self::Sort(sort),
            (Some(partitioning), Some(sort)) => Self::ExchangeThenSort { partitioning, sort },
        }
    }

    /// Apply the steps in execution order. An exchange always resets ordering.
    fn apply(self, plan: PhysicalPlan) -> PhysicalPlan {
        match self {
            Self::None => plan,
            Self::Exchange(part) => exchange(plan, part),
            Self::Sort(exprs) => sort(plan, exprs),
            Self::ExchangeThenSort {
                partitioning,
                sort: exprs,
            } => sort(exchange(plan, partitioning), exprs),
            Self::Rejected(_) => unreachable!("rejected candidates cannot be applied"),
        }
    }

    /// Pricing and delivered properties must account for the same steps.
    pub(crate) fn partitioning(&self) -> Option<&Partitioning> {
        match self {
            Self::Exchange(part)
            | Self::ExchangeThenSort {
                partitioning: part, ..
            } => Some(part),
            _ => None,
        }
    }

    pub(crate) fn ordering(&self) -> Option<&[SortExpr]> {
        match self {
            Self::Sort(keys) | Self::ExchangeThenSort { sort: keys, .. } => Some(keys),
            _ => None,
        }
    }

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

/// Direct aliases do not interrupt a chain of exchanges.
fn direct_exchange(mut plan: &P) -> Option<&P> {
    loop {
        match plan {
            P::Exchange { .. } => return Some(plan),
            P::Project { input, exprs, .. } => {
                let schema = input.schema_ref();
                if !exprs.iter().all(|e| column_slot(e, &schema).is_some()) {
                    return None;
                }
                plan = input;
            }
            _ => return None,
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
        if forbid_stacked_exchange && direct_exchange(plan).is_some() {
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

    EnforceAction::from_steps(exchange_part, sort_exprs)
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
    if let EnforceAction::Rejected(reason) = action {
        exn::bail!(ExecError::internal(format!(
            "cannot apply rejected enforcer action: {reason}"
        )));
    }
    let mut delivered = delivered;
    let schema = plan.schema_ref();
    if let Some(partitioning) = action.partitioning() {
        delivered.dist = DeliveredDist::from_partitioning(partitioning, &schema, lprops);
        delivered.order.clear();
        delivered.local_only = false;
    }
    if let Some(sort) = action.ordering() {
        delivered.order = sort
            .iter()
            .map(|e| OrderKeyProp::from_sort_expr(e, &schema))
            .collect();
    }
    Ok((action.apply(plan), delivered))
}

pub(crate) fn sort(plan: P, exprs: Vec<SortExpr>) -> P {
    P::Sort {
        input: Box::new(plan),
        exprs,
    }
}

/// Build an exchange. Only a direct alias chain over an identical slot hash
/// permits moving the existing exchange above those aliases.
pub fn exchange(mut input: P, partitioning: Partitioning) -> P {
    if matches!(partitioning, Partitioning::Hash(_, _))
        && let Some(
            source @ P::Exchange {
                partitioning: Partitioning::Hash(keys, _),
                ..
            },
        ) = direct_exchange(&input)
        && keys
            .iter()
            .all(|e| column_slot(e, &source.schema_ref()).is_some())
        && delivered_distribution(&input).satisfies(&input.schema_ref(), &partitioning, false)
    {
        let mut slot = &mut input;
        while let P::Project { input: inner, .. } = slot {
            slot = inner;
        }
        if let P::Exchange { input: raw, .. } = slot.take() {
            *slot = *raw;
        }
    }
    P::Exchange {
        input: Box::new(input),
        partitioning,
    }
}

/// A concrete output boundary inside an operator implementation. Its keys
/// already refer to the executable schema, including partial aggregate states.
/// Only an actual layout can discharge this boundary, even when a logical
/// dependency would suffice to co-locate the final rows.
pub struct OutputLayout {
    workers: usize,
    partition: Partitioning,
    subset: bool,
    pub distinct: bool,
    pub order: Vec<SortExpr>,
}

impl OutputLayout {
    pub fn partition(partition: Partitioning, workers: usize, subset: bool) -> Self {
        Self {
            workers,
            partition,
            subset,
            distinct: false,
            order: Vec::new(),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn distinct(schema: &Schema, workers: usize) -> Self {
        Self {
            distinct: true,
            ..Self::partition(row_partitioning(schema, workers), workers, true)
        }
    }

    pub fn needs_exchange(&self, mut plan: &PhysicalPlan) -> bool {
        if self.workers <= 1 {
            return false;
        }
        // A local sort preserves the input's physical worker assignment.
        while let P::Sort { input, .. } = plan {
            plan = input;
        }
        match &self.partition {
            Partitioning::RoundRobin(_) => {
                !matches!(plan, P::Exchange{partitioning,..} if partitioning == &self.partition)
            }
            part => !delivered_distribution(plan).satisfies(&plan.schema_ref(), part, self.subset),
        }
    }

    /// Some operators insert a local reduction just before a required shuffle.
    /// Decide once on the original input and carry the bound partition keys.
    pub(crate) fn required_exchange(self, plan: &PhysicalPlan) -> Option<Partitioning> {
        self.needs_exchange(plan).then_some(self.partition)
    }

    /// SQL DISTINCT with ORDER BY requires deduplicated, ordered output. Both
    /// the exchange and the spillable hash dedup can reorder rows. Install the
    /// requested ordering once, after the last operator which could destroy it.
    pub fn enforce(&self, mut plan: PhysicalPlan) -> PhysicalPlan {
        // Distinct may change representation for some types. Elide it only for
        // types whose SQL equality can substitute a stored representative.
        if self.distinct
            && !rows_already_distinct(
                &plan,
                self.workers,
                matches!(self.partition, Partitioning::Broadcast),
            )
        {
            let schema = plan.schema();
            let row_keys = row_partitioning(&schema, self.workers);
            let colocates = |d: &PhysicalLayout| d.colocates(&schema, &row_keys, true);
            let requested_layout = Some(&self.partition)
                .filter(|p| colocates(&PhysicalLayout::from_partition(p, &schema)));
            // A later broadcast or expression-based shuffle need not colocate
            // equal SQL rows. Complete the dedup before imposing that layout.
            let layout = Self::partition(
                requested_layout.unwrap_or(&row_keys).clone(),
                self.workers,
                requested_layout.is_none() || self.subset,
            );
            let needs_dedup = |p: &PhysicalPlan| {
                !schema
                    .fields
                    .iter()
                    .all(|f| goose_ir::properties::is_substitutable_eq_type(&f.data_type))
                    || !partition_keys_of(p).unique_on(&(0..schema.len()).collect::<Vec<_>>())
            };
            if self.workers > 1
                && (requested_layout.is_some() || !colocates(&delivered_distribution(&plan)))
                && layout.needs_exchange(&plan)
            {
                if needs_dedup(&plan) {
                    plan = PhysicalPlan::Distinct {
                        input: Box::new(plan),
                        partial: true,
                    };
                }
                plan = exchange(plan, layout.partition);
            }
            if needs_dedup(&plan) {
                plan = PhysicalPlan::Distinct {
                    input: Box::new(plan),
                    partial: false,
                };
            }
        }
        let exchange = self.needs_exchange(&plan).then(|| self.partition.clone());
        let sort = (!self.order.is_empty()
            && (exchange.is_some() || !plan.preserves_order(&self.order)))
        .then(|| self.order.clone());
        EnforceAction::from_steps(exchange, sort).apply(plan)
    }
}
