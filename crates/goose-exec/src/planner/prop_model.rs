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

//! ColumnId-keyed physical property algebra (`RequiredProps` / `DeliveredProps`),
//! `LogicalProperties`-aware satisfaction checks, single-point enforcer planning,
//! and unified accumulative [`PhysicalCost`].

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::col_ref;
use goose_ir::memo::physical_expr_eq;
use goose_ir::memo::physical_expr_hash;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::direct_slot;

use super::PhysicalPlan;
use super::size;
use crate::error::ExecError;

/// Bit-exact expression key for non-column property keys (e.g. `COALESCE`/`CAST`/arithmetic).
///
/// Reuses `goose_ir::memo::{physical_expr_eq, physical_expr_hash}` so float encodings,
/// decimal precision/scale, and bound [`ColumnId`]s never collide.
#[derive(Clone, Debug)]
pub struct CanonicalExpr(pub Expr);

impl CanonicalExpr {
    pub fn new(expr: Expr) -> Self {
        Self(expr)
    }

    pub fn expr(&self) -> &Expr {
        &self.0
    }
}

impl PartialEq for CanonicalExpr {
    fn eq(&self, other: &Self) -> bool {
        physical_expr_eq(&self.0, &other.0)
    }
}

impl Eq for CanonicalExpr {}

impl Hash for CanonicalExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        physical_expr_hash(&self.0, state);
    }
}

impl fmt::Display for CanonicalExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Normalized key in physical distribution and ordering properties.
///
/// Prefers authoritative [`ColumnId`] identity; retains [`CanonicalExpr`] only for
/// non-column expressions or unbound column references.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum PropKey {
    Column(ColumnId),
    Expr(CanonicalExpr),
}

impl PropKey {
    /// Construct a [`PropKey`] from an IR expression resolved against `schema`.
    pub fn from_expr(expr: &Expr, schema: &Schema) -> Self {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = expr
        {
            if id.is_bound() {
                return Self::Column(*id);
            }
            if let Some(slot) = schema.resolve_column(*id, qualifier.as_deref(), name) {
                let bound = schema.field(slot).column_id();
                if bound.is_bound() {
                    return Self::Column(bound);
                }
            }
        }
        Self::Expr(CanonicalExpr::new(expr.clone()))
    }

    /// Resolve this key to an output slot in `schema`, when it represents a direct column.
    pub fn to_slot(&self, schema: &Schema) -> Option<usize> {
        match self {
            Self::Column(id) if id.is_bound() => {
                let first = schema.fields.iter().position(|f| f.id == Some(*id))?;
                let dup = schema.fields[first + 1..].iter().any(|f| f.id == Some(*id));
                (!dup).then_some(first)
            }
            Self::Column(_) => None,
            Self::Expr(ce) => direct_slot(ce.expr(), schema),
        }
    }

    /// Convert back to an executable [`Expr`] over `schema` for enforcer synthesis.
    pub fn to_expr(&self, schema: &Schema) -> Option<Expr> {
        match self {
            Self::Column(id) if id.is_bound() => {
                let slot = self.to_slot(schema)?;
                Some(col_ref(schema.field(slot)))
            }
            Self::Column(_) => None,
            Self::Expr(ce) => Some(ce.expr().clone()),
        }
    }

    /// Resolve the expression's output [`DataType`] over `schema`.
    pub fn data_type(&self, schema: &Schema) -> Option<DataType> {
        match self {
            Self::Column(_) => self
                .to_slot(schema)
                .map(|slot| schema.field(slot).data_type.clone()),
            Self::Expr(ce) => ce.expr().data_type(schema).ok(),
        }
    }

    /// Format with readable column names when `schema` is available (e.g. `l_orderkey#12`).
    pub fn format_with_schema(&self, schema: &Schema) -> String {
        match self {
            Self::Column(id) => self.to_slot(schema).map_or_else(
                || format!("c{id}"),
                |slot| format!("{}{id}", schema.field(slot).name),
            ),
            Self::Expr(ce) => ce.to_string(),
        }
    }
}

impl fmt::Display for PropKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Column(id) => write!(f, "c{id}"),
            Self::Expr(ce) => write!(f, "{ce}"),
        }
    }
}

/// Top-down distribution requirement.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DistributionReq {
    /// Any non-replicated distribution (explicitly rejects [`DeliveredDist::Broadcast`]).
    Any,
    /// Must be gathered to a single partition.
    Single,
    /// Must be hash-partitioned on any non-empty subset (or FD-determined key set) of `keys`.
    HashSubset { keys: Vec<PropKey>, workers: usize },
    /// Must be hash-partitioned on the exact ordered key list `keys`.
    HashExact { keys: Vec<PropKey>, workers: usize },
    /// Must be replicated to every worker (only legal on join build inputs).
    Broadcast,
}

impl DistributionReq {
    pub fn format_with_schema(&self, schema: &Schema) -> String {
        let fmt_keys = |keys: &[PropKey]| {
            keys.iter()
                .map(|k| k.format_with_schema(schema))
                .collect::<Vec<_>>()
                .join(", ")
        };
        match self {
            Self::Any => "Any".to_owned(),
            Self::Single => "Single".to_owned(),
            Self::Broadcast => "Broadcast".to_owned(),
            Self::HashSubset { keys, workers } => {
                format!("HashSubset({}; {workers}w)", fmt_keys(keys))
            }
            Self::HashExact { keys, workers } => {
                format!("HashExact({}; {workers}w)", fmt_keys(keys))
            }
        }
    }
}

impl fmt::Display for DistributionReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let write_keys = |f: &mut fmt::Formatter<'_>, keys: &[PropKey]| -> fmt::Result {
            for (i, k) in keys.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "{k}")?;
            }
            Ok(())
        };
        match self {
            Self::Any => f.write_str("Any"),
            Self::Single => f.write_str("Single"),
            Self::Broadcast => f.write_str("Broadcast"),
            Self::HashSubset { keys, workers } => {
                f.write_str("HashSubset(")?;
                write_keys(f, keys)?;
                write!(f, "; {workers}w)")
            }
            Self::HashExact { keys, workers } => {
                f.write_str("HashExact(")?;
                write_keys(f, keys)?;
                write!(f, "; {workers}w)")
            }
        }
    }
}

/// One column/expression sort key in physical ordering properties.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct OrderKeyProp {
    pub key: PropKey,
    pub asc: bool,
    pub nulls_first: bool,
}

impl OrderKeyProp {
    pub fn new(key: PropKey, asc: bool, nulls_first: bool) -> Self {
        Self {
            key,
            asc,
            nulls_first,
        }
    }

    pub fn from_sort_expr(expr: &SortExpr, schema: &Schema) -> Self {
        Self {
            key: PropKey::from_expr(&expr.expr, schema),
            asc: expr.asc,
            nulls_first: expr.nulls_first,
        }
    }

    pub fn to_sort_expr(&self, schema: &Schema) -> Option<SortExpr> {
        let expr = self.key.to_expr(schema)?;
        Some(SortExpr::new(expr, self.asc, self.nulls_first))
    }

    pub fn format_with_schema(&self, schema: &Schema) -> String {
        format!(
            "{} {} NULLS {}",
            self.key.format_with_schema(schema),
            if self.asc { "ASC" } else { "DESC" },
            if self.nulls_first { "FIRST" } else { "LAST" }
        )
    }
}

impl fmt::Display for OrderKeyProp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {} NULLS {}",
            self.key,
            if self.asc { "ASC" } else { "DESC" },
            if self.nulls_first { "FIRST" } else { "LAST" }
        )
    }
}

/// Top-down ordering requirement.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum OrderReq {
    #[default]
    Any,
    /// Output stream prefix must satisfy the given sort sequence.
    Prefix(Vec<OrderKeyProp>),
}

impl OrderReq {
    pub fn is_any(&self) -> bool {
        match self {
            Self::Any => true,
            Self::Prefix(keys) => keys.is_empty(),
        }
    }

    pub fn format_with_schema(&self, schema: &Schema) -> String {
        match self {
            Self::Any => "Any".to_owned(),
            Self::Prefix(keys) if keys.is_empty() => "Any".to_owned(),
            Self::Prefix(keys) => keys
                .iter()
                .map(|k| k.format_with_schema(schema))
                .collect::<Vec<_>>()
                .join(", "),
        }
    }
}

impl fmt::Display for OrderReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Any => f.write_str("Any"),
            Self::Prefix(keys) if keys.is_empty() => f.write_str("Any"),
            Self::Prefix(keys) => {
                for (i, k) in keys.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{k}")?;
                }
                Ok(())
            }
        }
    }
}

/// Top-down physical property requirement vector.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RequiredProps {
    pub workers: usize,
    pub dist: DistributionReq,
    pub order: OrderReq,
    /// When `true`, the entire subtree must execute locally with no `Exchange`
    /// (e.g. non-unique right input of an ASOF join).
    pub local_only: bool,
}

impl RequiredProps {
    pub fn any(workers: usize) -> Self {
        Self {
            workers: workers.max(1),
            dist: DistributionReq::Any,
            order: OrderReq::Any,
            local_only: false,
        }
    }

    pub fn single(workers: usize) -> Self {
        Self {
            workers: workers.max(1),
            dist: DistributionReq::Single,
            order: OrderReq::Any,
            local_only: false,
        }
    }

    pub fn broadcast(workers: usize) -> Self {
        Self {
            workers: workers.max(1),
            dist: DistributionReq::Broadcast,
            order: OrderReq::Any,
            local_only: false,
        }
    }

    pub fn hash_exact(keys: Vec<PropKey>, workers: usize) -> Self {
        let workers = workers.max(1);
        let dist = if keys.is_empty() {
            DistributionReq::Single
        } else {
            DistributionReq::HashExact { keys, workers }
        };
        Self {
            workers,
            dist,
            order: OrderReq::Any,
            local_only: false,
        }
    }

    pub fn hash_subset(keys: Vec<PropKey>, workers: usize) -> Self {
        let workers = workers.max(1);
        let dist = if keys.is_empty() {
            DistributionReq::Single
        } else {
            DistributionReq::HashSubset { keys, workers }
        };
        Self {
            workers,
            dist,
            order: OrderReq::Any,
            local_only: false,
        }
    }

    pub fn with_order(mut self, keys: Vec<OrderKeyProp>) -> Self {
        self.order = if keys.is_empty() {
            OrderReq::Any
        } else {
            OrderReq::Prefix(keys)
        };
        self
    }

    pub fn is_any(&self) -> bool {
        matches!(self.dist, DistributionReq::Any) && self.order.is_any()
    }

    pub fn with_local_only(mut self, local_only: bool) -> Self {
        self.local_only = local_only;
        if local_only {
            self.dist = DistributionReq::Single;
        }
        self
    }

    /// Returns `true` when no distribution, ordering, or locality constraint is imposed.
    pub fn is_unconstrained(&self) -> bool {
        matches!(self.dist, DistributionReq::Any) && self.order.is_any() && !self.local_only
    }

    /// Relaxed requirement used by the enforcer phase of top-down search.
    pub fn relax_for_enforcer(&self) -> Self {
        Self {
            workers: self.workers,
            dist: if self.local_only {
                DistributionReq::Single
            } else {
                DistributionReq::Any
            },
            order: OrderReq::Any,
            local_only: self.local_only,
        }
    }

    pub fn format_with_schema(&self, schema: &Schema) -> String {
        let mut out = self.dist.format_with_schema(schema);
        if matches!(
            self.dist,
            DistributionReq::Any | DistributionReq::Single | DistributionReq::Broadcast
        ) {
            out.push_str(&format!("({}w)", self.workers));
        }
        if !self.order.is_any() {
            out.push_str(" / Order(");
            out.push_str(&self.order.format_with_schema(schema));
            out.push(')');
        }
        if self.local_only {
            out.push_str(" [local]");
        }
        out
    }
}

impl fmt::Display for RequiredProps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.dist)?;
        if matches!(
            self.dist,
            DistributionReq::Any | DistributionReq::Single | DistributionReq::Broadcast
        ) {
            write!(f, "({}w)", self.workers)?;
        }
        if !self.order.is_any() {
            write!(f, " / Order({})", self.order)?;
        }
        if self.local_only {
            f.write_str(" [local]")?;
        }
        Ok(())
    }
}

/// Bottom-up delivered data distribution.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DeliveredDist {
    Any,
    Single,
    RoundRobin(usize),
    /// Each key position holds a non-empty class of value-equivalent [`PropKey`]s.
    Hash {
        keys: Vec<Vec<PropKey>>,
        workers: usize,
    },
    Broadcast,
}

impl DeliveredDist {
    pub fn from_partitioning(
        partitioning: &Partitioning,
        schema: &Schema,
        lprops: Option<&LogicalProperties>,
    ) -> Self {
        match partitioning {
            Partitioning::Single => Self::Single,
            Partitioning::Broadcast => Self::Broadcast,
            Partitioning::RoundRobin(w) => Self::RoundRobin(*w),
            Partitioning::Hash(exprs, w) => {
                if exprs.is_empty() {
                    Self::Single
                } else {
                    let keys = exprs
                        .iter()
                        .map(|e| expand_equiv_class(PropKey::from_expr(e, schema), schema, lprops))
                        .collect();
                    Self::Hash { keys, workers: *w }
                }
            }
        }
    }

    /// Check whether this delivered distribution satisfies `req` using proven
    /// [`LogicalProperties`] (equivalences, constants, and functional dependencies).
    pub fn satisfies(
        &self,
        req: &DistributionReq,
        workers: usize,
        schema: &Schema,
        lprops: Option<&LogicalProperties>,
    ) -> bool {
        match req {
            DistributionReq::Any => !matches!(self, Self::Broadcast),
            DistributionReq::Single => workers <= 1 || matches!(self, Self::Single),
            DistributionReq::Broadcast => workers <= 1 || matches!(self, Self::Broadcast),
            DistributionReq::HashExact {
                keys: req_keys,
                workers: req_w,
            } => {
                if *req_w <= 1 || workers <= 1 {
                    return true;
                }
                let Self::Hash {
                    keys: del_keys,
                    workers: del_w,
                } = self
                else {
                    return false;
                };
                if *del_w != *req_w || del_keys.len() != req_keys.len() {
                    return false;
                }
                del_keys.iter().zip(req_keys).all(|(d_class, r_key)| {
                    d_class
                        .iter()
                        .any(|d_key| hash_keys_equivalent(d_key, r_key, schema, lprops))
                })
            }
            DistributionReq::HashSubset {
                keys: req_keys,
                workers: req_w,
            } => {
                if *req_w <= 1 || workers <= 1 || matches!(self, Self::Single) {
                    return true;
                }
                let Self::Hash {
                    keys: del_keys,
                    workers: del_w,
                } = self
                else {
                    return false;
                };
                if *del_w != *req_w {
                    return false;
                }
                // Build FD closure of required key slots once: any delivered key determined
                // by the required key set guarantees identical rows land on the same worker.
                let req_slots: Vec<usize> =
                    req_keys.iter().filter_map(|k| k.to_slot(schema)).collect();
                let closure: BTreeSet<usize> = lprops
                    .map(|p| fd_closure_safe(p, &req_slots))
                    .unwrap_or_default();

                del_keys.iter().all(|d_class| {
                    d_class.iter().any(|d_key| {
                        // A proven constant column has one value on every row and adds no skew.
                        if let Some(d_slot) = d_key.to_slot(schema) {
                            if lprops.is_some_and(|p| p.constants.contains_key(&d_slot)) {
                                return true;
                            }
                            if closure.contains(&d_slot) {
                                return true;
                            }
                        }
                        req_keys
                            .iter()
                            .any(|r_key| hash_keys_equivalent(d_key, r_key, schema, lprops))
                    })
                })
            }
        }
    }

    pub fn format_with_schema(&self, schema: &Schema) -> String {
        match self {
            Self::Any => "Any".to_owned(),
            Self::Single => "Single".to_owned(),
            Self::Broadcast => "Broadcast".to_owned(),
            Self::RoundRobin(w) => format!("RoundRobin({w}w)"),
            Self::Hash { keys, workers } => {
                let parts = keys
                    .iter()
                    .map(|class| {
                        if class.len() <= 1 {
                            class
                                .first()
                                .map_or_else(String::new, |k| k.format_with_schema(schema))
                        } else {
                            format!(
                                "{{{}}}",
                                class
                                    .iter()
                                    .map(|k| k.format_with_schema(schema))
                                    .collect::<Vec<_>>()
                                    .join("=")
                            )
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("Hash({parts}; {workers}w)")
            }
        }
    }
}

impl fmt::Display for DeliveredDist {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Any => f.write_str("Any"),
            Self::Single => f.write_str("Single"),
            Self::Broadcast => f.write_str("Broadcast"),
            Self::RoundRobin(w) => write!(f, "RoundRobin({w}w)"),
            Self::Hash { keys, workers } => {
                f.write_str("Hash(")?;
                for (i, class) in keys.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    if class.len() <= 1 {
                        if let Some(k) = class.first() {
                            write!(f, "{k}")?;
                        }
                    } else {
                        f.write_str("{")?;
                        for (j, k) in class.iter().enumerate() {
                            if j > 0 {
                                f.write_str("=")?;
                            }
                            write!(f, "{k}")?;
                        }
                        f.write_str("}")?;
                    }
                }
                write!(f, "; {workers}w)")
            }
        }
    }
}

/// Bottom-up delivered physical properties of a planned operator.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DeliveredProps {
    pub workers: usize,
    pub dist: DeliveredDist,
    pub order: Vec<OrderKeyProp>,
    pub local_only: bool,
}

impl DeliveredProps {
    pub fn any(workers: usize) -> Self {
        let workers = workers.max(1);
        Self {
            workers,
            dist: if workers == 1 {
                DeliveredDist::Single
            } else {
                DeliveredDist::Any
            },
            order: Vec::new(),
            local_only: workers == 1,
        }
    }

    pub fn single(workers: usize) -> Self {
        Self {
            workers: workers.max(1),
            dist: DeliveredDist::Single,
            order: Vec::new(),
            local_only: workers <= 1,
        }
    }

    pub fn broadcast(workers: usize) -> Self {
        Self {
            workers: workers.max(1),
            dist: DeliveredDist::Broadcast,
            order: Vec::new(),
            local_only: false,
        }
    }

    pub fn with_order(mut self, order: Vec<OrderKeyProp>) -> Self {
        self.order = order;
        self
    }

    pub fn with_local_only(mut self, local_only: bool) -> Self {
        self.local_only = local_only;
        self
    }

    /// Returns `true` when this delivered property set strictly satisfies `req`.
    pub fn satisfies(
        &self,
        req: &RequiredProps,
        schema: &Schema,
        lprops: Option<&LogicalProperties>,
    ) -> bool {
        if req.local_only && !self.local_only && req.workers > 1 {
            return false;
        }
        self.dist.satisfies(&req.dist, req.workers, schema, lprops)
            && order_satisfies(&self.order, &req.order, schema, lprops)
    }

    /// Returns a human-readable explanation if `req` is not satisfied, or `None` if satisfied.
    pub fn explain_unsatisfied(
        &self,
        req: &RequiredProps,
        schema: &Schema,
        lprops: Option<&LogicalProperties>,
    ) -> Option<String> {
        if req.local_only && !self.local_only && req.workers > 1 {
            return Some("requires local_only execution without Exchange".to_owned());
        }
        if !self.dist.satisfies(&req.dist, req.workers, schema, lprops) {
            return Some(format!(
                "distribution {} does not satisfy {}",
                self.dist.format_with_schema(schema),
                req.dist.format_with_schema(schema)
            ));
        }
        if !order_satisfies(&self.order, &req.order, schema, lprops) {
            let del_ord = if self.order.is_empty() {
                "unordered".to_owned()
            } else {
                self.order
                    .iter()
                    .map(|k| k.format_with_schema(schema))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            return Some(format!(
                "ordering [{del_ord}] does not satisfy [{}]",
                req.order.format_with_schema(schema)
            ));
        }
        None
    }

    pub fn format_with_schema(&self, schema: &Schema) -> String {
        let mut out = self.dist.format_with_schema(schema);
        if matches!(
            self.dist,
            DeliveredDist::Any | DeliveredDist::Single | DeliveredDist::Broadcast
        ) {
            out.push_str(&format!("({}w)", self.workers));
        }
        if !self.order.is_empty() {
            let ord = self
                .order
                .iter()
                .map(|k| k.format_with_schema(schema))
                .collect::<Vec<_>>()
                .join(", ");
            out.push_str(&format!(" / Order({ord})"));
        }
        if self.local_only && self.workers > 1 {
            out.push_str(" [local]");
        }
        out
    }
}

impl fmt::Display for DeliveredProps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.dist)?;
        if matches!(
            self.dist,
            DeliveredDist::Any | DeliveredDist::Single | DeliveredDist::Broadcast
        ) {
            write!(f, "({}w)", self.workers)?;
        }
        if !self.order.is_empty() {
            f.write_str(" / Order(")?;
            for (i, k) in self.order.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "{k}")?;
            }
            f.write_str(")")?;
        }
        if self.local_only && self.workers > 1 {
            f.write_str(" [local]")?;
        }
        Ok(())
    }
}

/// Checks whether `delivered` ordering satisfies `req` using proven constants,
/// equivalence classes, functional dependencies, and `max_rows <= 1`.
pub fn order_satisfies(
    delivered: &[OrderKeyProp],
    req: &OrderReq,
    schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> bool {
    let OrderReq::Prefix(req_keys) = req else {
        return true;
    };
    if req_keys.is_empty() {
        return true;
    }
    if lprops.is_some_and(|p| p.max_rows.is_some_and(|n| n <= 1)) {
        return true;
    }

    let mut d_idx = 0usize;
    let mut matched_prefix_slots: Vec<usize> = Vec::new();
    for r_key in req_keys {
        if let Some(r_slot) = r_key.key.to_slot(schema) {
            // Proven constant columns never affect ordering.
            if lprops.is_some_and(|p| p.constants.contains_key(&r_slot)) {
                continue;
            }
            // If `r_slot` is functionally determined by the already-matched prefix,
            // it cannot introduce any tie-breaking order difference.
            if !matched_prefix_slots.is_empty()
                && lprops
                    .is_some_and(|p| fd_closure_safe(p, &matched_prefix_slots).contains(&r_slot))
            {
                continue;
            }
        }
        // Skip any proven-constant delivered keys so they don't block matching.
        while d_idx < delivered.len() {
            if let Some(d_slot) = delivered[d_idx].key.to_slot(schema)
                && lprops.is_some_and(|p| p.constants.contains_key(&d_slot))
            {
                d_idx += 1;
                continue;
            }
            break;
        }
        let Some(d_key) = delivered.get(d_idx) else {
            return false;
        };
        if d_key.asc != r_key.asc || d_key.nulls_first != r_key.nulls_first {
            return false;
        }
        if !keys_equivalent(&d_key.key, &r_key.key, schema, lprops) {
            return false;
        }
        if let Some(d_slot) = d_key.key.to_slot(schema) {
            matched_prefix_slots.push(d_slot);
        }
        if let Some(r_slot) = r_key.key.to_slot(schema)
            && !matched_prefix_slots.contains(&r_slot)
        {
            matched_prefix_slots.push(r_slot);
        }
        d_idx += 1;
    }
    true
}

/// Hash type compatibility matching GooseDB's hash partitioning semantics:
/// identical types, integer width families, or Decimal precision/scale families.
pub fn hash_types_compatible(a: &DataType, b: &DataType) -> bool {
    a == b
        || (a.is_integer() && b.is_integer())
        || matches!((a, b), (DataType::Decimal(..), DataType::Decimal(..)))
}

fn keys_equivalent(
    a: &PropKey,
    b: &PropKey,
    schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> bool {
    if a == b {
        return true;
    }
    let (Some(sa), Some(sb)) = (a.to_slot(schema), b.to_slot(schema)) else {
        return false;
    };
    if sa == sb {
        return true;
    }
    lprops
        .and_then(|p| p.equivalence_class(sa))
        .is_some_and(|cls| cls.binary_search(&sb).is_ok())
}

fn hash_keys_equivalent(
    a: &PropKey,
    b: &PropKey,
    schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> bool {
    if !keys_equivalent(a, b, schema, lprops) {
        return false;
    }
    match (a.data_type(schema), b.data_type(schema)) {
        (Some(ta), Some(tb)) => hash_types_compatible(&ta, &tb),
        _ => a == b,
    }
}

fn expand_equiv_class(
    key: PropKey,
    schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> Vec<PropKey> {
    let mut class = vec![key.clone()];
    if let (Some(slot), Some(lp)) = (key.to_slot(schema), lprops)
        && let Some(eq_slots) = lp.equivalence_class(slot)
    {
        for &eq_slot in eq_slots {
            if eq_slot == slot {
                continue;
            }
            if let Some(field) = schema.fields.get(eq_slot) {
                let eq_key = if field.column_id().is_bound() {
                    PropKey::Column(field.column_id())
                } else {
                    PropKey::from_expr(&col_ref(field), schema)
                };
                if !class.contains(&eq_key) {
                    class.push(eq_key);
                }
            }
        }
    }
    class
}

fn fd_closure_safe(lprops: &LogicalProperties, seed: &[usize]) -> BTreeSet<usize> {
    lprops.fd_closure(seed)
}

/// Mapping from `cte_id` to `(cte_def_schema, delivered_props)` for CTE property propagation.
pub type CteDeliveredMap = HashMap<u64, (Schema, DeliveredProps)>;

/// Remap a [`DeliveredProps`] from `src_schema` to `dst_schema` across a `Project` expression list.
pub fn remap_delivered_project(
    input: &DeliveredProps,
    input_schema: &Schema,
    exprs: &[Expr],
    output_schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    // Map each source PropKey -> all matching output PropKeys.
    let mut forward: HashMap<PropKey, Vec<PropKey>> = HashMap::new();
    for (out_slot, expr) in exprs.iter().enumerate() {
        let Some(out_field) = output_schema.fields.get(out_slot) else {
            continue;
        };
        let out_key = if out_field.column_id().is_bound() {
            PropKey::Column(out_field.column_id())
        } else {
            PropKey::from_expr(&col_ref(out_field), output_schema)
        };
        let src_key = PropKey::from_expr(expr, input_schema);
        // Only preserve key mapping when data type is unchanged (or direct slot reference).
        let type_ok = direct_slot(expr, input_schema)
            .is_some_and(|s| input_schema.field(s).data_type == out_field.data_type)
            || expr
                .data_type(input_schema)
                .ok()
                .is_some_and(|t| t == out_field.data_type);
        if type_ok {
            forward.entry(src_key).or_default().push(out_key);
        }
    }

    let dist = match &input.dist {
        DeliveredDist::Hash { keys, workers } => {
            let mut mapped_keys = Vec::with_capacity(keys.len());
            let mut all_mapped = true;
            for class in keys {
                let mut out_class = Vec::new();
                for k in class {
                    if let Some(targets) = forward.get(k) {
                        for t in targets {
                            for expanded in expand_equiv_class(t.clone(), output_schema, lprops) {
                                if !out_class.contains(&expanded) {
                                    out_class.push(expanded);
                                }
                            }
                        }
                    }
                }
                if out_class.is_empty() {
                    all_mapped = false;
                    break;
                }
                mapped_keys.push(out_class);
            }
            if all_mapped {
                DeliveredDist::Hash {
                    keys: mapped_keys,
                    workers: *workers,
                }
            } else {
                DeliveredDist::Any
            }
        }
        other => other.clone(),
    };

    // Keep the longest surviving prefix of the input ordering.
    let mut order = Vec::new();
    for ord_key in &input.order {
        if let Some(targets) = forward.get(&ord_key.key)
            && let Some(first) = targets.first()
        {
            order.push(OrderKeyProp::new(
                first.clone(),
                ord_key.asc,
                ord_key.nulls_first,
            ));
        } else {
            break;
        }
    }

    DeliveredProps {
        workers: input.workers,
        dist,
        order,
        local_only: input.local_only,
    }
}

/// Remap a [`DeliveredProps`] from a `PhysicalCteDef` schema to a `CteRef` consumer schema
/// by positional column correspondence (since consumer schemas may carry fresh `ColumnId`s).
pub fn remap_delivered_by_position(
    delivered: &DeliveredProps,
    def_schema: &Schema,
    consumer_schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    let map_key = |k: &PropKey| -> Option<PropKey> {
        let slot = k.to_slot(def_schema)?;
        let field = consumer_schema.fields.get(slot)?;
        if field.column_id().is_bound() {
            Some(PropKey::Column(field.column_id()))
        } else {
            Some(PropKey::from_expr(&col_ref(field), consumer_schema))
        }
    };

    let dist = match &delivered.dist {
        DeliveredDist::Hash { keys, workers } => {
            let mapped: Option<Vec<Vec<PropKey>>> = keys
                .iter()
                .map(|class| {
                    let mut out_class = Vec::new();
                    for k in class {
                        if let Some(mk) = map_key(k) {
                            for expanded in expand_equiv_class(mk, consumer_schema, lprops) {
                                if !out_class.contains(&expanded) {
                                    out_class.push(expanded);
                                }
                            }
                        }
                    }
                    (!out_class.is_empty()).then_some(out_class)
                })
                .collect();
            mapped.map_or(DeliveredDist::Any, |keys| DeliveredDist::Hash {
                keys,
                workers: *workers,
            })
        }
        other => other.clone(),
    };

    let mut order = Vec::new();
    for ord_key in &delivered.order {
        if let Some(mk) = map_key(&ord_key.key) {
            order.push(OrderKeyProp::new(mk, ord_key.asc, ord_key.nulls_first));
        } else {
            break;
        }
    }

    DeliveredProps {
        workers: delivered.workers,
        dist,
        order,
        local_only: delivered.local_only,
    }
}

fn enrich_join_inner_dist(
    base: &DeliveredDist,
    on: &[(Expr, Expr)],
    left_schema: &Schema,
    right_schema: &Schema,
    base_is_left: bool,
    join_schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> DeliveredDist {
    let DeliveredDist::Hash { keys, workers } = base else {
        return base.clone();
    };
    let mut pairs: Vec<(PropKey, PropKey)> = Vec::new();
    for (le, re) in on {
        if let (Ok(lt), Ok(rt)) = (le.data_type(left_schema), re.data_type(right_schema))
            && hash_types_compatible(&lt, &rt)
        {
            let lk = PropKey::from_expr(le, left_schema);
            let rk = PropKey::from_expr(re, right_schema);
            if base_is_left {
                pairs.push((lk, rk));
            } else {
                pairs.push((rk, lk));
            }
        }
    }
    let enriched = keys
        .iter()
        .map(|class| {
            let mut out = Vec::with_capacity(class.len());
            for k in class {
                for exp in expand_equiv_class(k.clone(), join_schema, lprops) {
                    if !out.contains(&exp) {
                        out.push(exp);
                    }
                }
                for (src, dst) in &pairs {
                    if src == k {
                        for exp in expand_equiv_class(dst.clone(), join_schema, lprops) {
                            if !out.contains(&exp) {
                                out.push(exp);
                            }
                        }
                    }
                }
            }
            out
        })
        .collect();
    DeliveredDist::Hash {
        keys: enriched,
        workers: *workers,
    }
}

fn prop_key_in_schema(key: &PropKey, schema: &Schema) -> bool {
    let all_fields_bound = !schema.is_empty() && schema.fields.iter().all(|f| f.id.is_some());
    match key {
        PropKey::Column(_) => key.to_slot(schema).is_some(),
        PropKey::Expr(ce) => !ce.expr().any_expr(&mut |e| match e {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => {
                let strict_id_missing = id.is_bound()
                    && all_fields_bound
                    && !schema.fields.iter().any(|f| f.id == Some(*id));
                strict_id_missing
                    || schema
                        .resolve_column(*id, qualifier.as_deref(), name)
                        .is_none()
            }
            _ => false,
        }),
    }
}

fn retain_dist_in_schema(dist: DeliveredDist, schema: &Schema) -> DeliveredDist {
    let DeliveredDist::Hash { keys, workers } = dist else {
        return dist;
    };
    let mut kept = Vec::with_capacity(keys.len());
    for class in keys {
        let filtered: Vec<PropKey> = class
            .into_iter()
            .filter(|k| prop_key_in_schema(k, schema))
            .collect();
        if filtered.is_empty() {
            return DeliveredDist::Any;
        }
        kept.push(filtered);
    }
    DeliveredDist::Hash {
        keys: kept,
        workers,
    }
}

/// Derive bottom-up [`DeliveredProps`] for a [`PhysicalPlan`] node given its already-derived
/// child properties and enclosing CTE delivered properties.
pub fn derive_delivered_from_children(
    plan: &PhysicalPlan,
    children: &[DeliveredProps],
    workers: usize,
    cte_env: &CteDeliveredMap,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    let workers = workers.max(1);
    if workers == 1 {
        let mut props = derive_delivered_core(plan, children, 1, cte_env, lprops);
        props.dist = DeliveredDist::Single;
        props.local_only = true;
        return props;
    }
    derive_delivered_core(plan, children, workers, cte_env, lprops)
}

fn derive_delivered_core(
    plan: &PhysicalPlan,
    children: &[DeliveredProps],
    workers: usize,
    cte_env: &CteDeliveredMap,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    use PhysicalPlan as P;
    let schema = plan.schema_ref();
    match plan {
        P::Scan { .. } | P::ExchangeSource { .. } | P::Values { .. } | P::EmptyRelation { .. } => {
            DeliveredProps::any(workers)
        }
        P::RecursiveUnion { .. } => DeliveredProps::single(workers),
        P::OrderedProducer { .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::single(workers));
            DeliveredProps {
                workers,
                dist: DeliveredDist::Single,
                order: child.order,
                local_only: true,
            }
        }
        P::Exchange { partitioning, .. } => DeliveredProps {
            workers,
            dist: DeliveredDist::from_partitioning(partitioning, &schema, lprops),
            order: Vec::new(),
            local_only: false,
        },
        P::Filter { .. } | P::Limit { .. } | P::Sink { .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            // Enrich Hash equivalence classes if current node added equalities (e.g. Filter).
            let dist = match child.dist {
                DeliveredDist::Hash { keys, workers: w } if lprops.is_some() => {
                    let enriched = keys
                        .into_iter()
                        .map(|class| {
                            let mut out = Vec::new();
                            for k in class {
                                for exp in expand_equiv_class(k, &schema, lprops) {
                                    if !out.contains(&exp) {
                                        out.push(exp);
                                    }
                                }
                            }
                            out
                        })
                        .collect();
                    DeliveredDist::Hash {
                        keys: enriched,
                        workers: w,
                    }
                }
                other => other,
            };
            DeliveredProps {
                workers,
                dist,
                order: child.order,
                local_only: child.local_only,
            }
        }
        P::Project { input, exprs, .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            remap_delivered_project(&child, &input.schema_ref(), exprs, &schema, lprops)
        }
        P::Sort { exprs, .. } | P::TopN { exprs, .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::single(workers));
            let order = exprs
                .iter()
                .map(|e| OrderKeyProp::from_sort_expr(e, &schema))
                .collect();
            DeliveredProps {
                workers,
                dist: child.dist,
                order,
                local_only: child.local_only,
            }
        }
        P::Window {
            window_exprs,
            partial,
            ..
        } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            // WindowExec hash-groups non-empty PARTITION BY keys rather than globally sorting
            // across partitions; only unpartitioned, non-partial single-stream windows deliver
            // global order matching `order_by`.
            let order = if !*partial
                && (workers == 1 || matches!(child.dist, DeliveredDist::Single))
                && !window_exprs.is_empty()
                && window_exprs[0].partition_by.is_empty()
                && !window_exprs[0].order_by.is_empty()
            {
                window_exprs[0]
                    .order_by
                    .iter()
                    .map(|e| OrderKeyProp::from_sort_expr(e, &schema))
                    .collect()
            } else {
                Vec::new()
            };
            DeliveredProps {
                workers,
                dist: child.dist,
                order,
                local_only: child.local_only,
            }
        }
        P::HashAgg {
            input,
            group_exprs,
            mode,
            ..
        } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            let dist = if matches!(child.dist, DeliveredDist::Single) {
                DeliveredDist::Single
            } else if matches!(
                mode,
                crate::planner::HashAggMode::RollupPartial(_)
                    | crate::planner::HashAggMode::RollupPrunedPartial(_)
                    | crate::planner::HashAggMode::Rollup
            ) {
                DeliveredDist::Any
            } else {
                // Remap input hash distribution through group key expressions.
                remap_delivered_project(
                    &DeliveredProps {
                        order: Vec::new(),
                        ..child
                    },
                    &input.schema_ref(),
                    group_exprs,
                    &schema,
                    lprops,
                )
                .dist
            };
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only: child.local_only,
            }
        }
        P::Distinct { .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            DeliveredProps {
                workers,
                dist: child.dist,
                order: Vec::new(),
                local_only: child.local_only,
            }
        }
        P::Unnest { .. } | P::Expand { .. } => {
            let child = children
                .first()
                .cloned()
                .unwrap_or_else(|| DeliveredProps::any(workers));
            let dist = if matches!(child.dist, DeliveredDist::Broadcast) {
                DeliveredDist::Any
            } else {
                child.dist
            };
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only: child.local_only,
            }
        }
        P::HashJoin {
            left,
            right,
            join_type,
            on,
            schema: join_schema,
            ..
        } => {
            let (Some(l), Some(r)) = (children.first(), children.get(1)) else {
                return DeliveredProps::any(workers);
            };
            let local_only = l.local_only && r.local_only;
            let raw_dist = if matches!(l.dist, DeliveredDist::Single)
                && matches!(r.dist, DeliveredDist::Single)
            {
                DeliveredDist::Single
            } else if matches!(r.dist, DeliveredDist::Broadcast) {
                if matches!(join_type, JoinType::Inner) {
                    enrich_join_inner_dist(
                        &l.dist,
                        on,
                        &left.schema_ref(),
                        &right.schema_ref(),
                        true,
                        join_schema,
                        lprops,
                    )
                } else {
                    l.dist.clone()
                }
            } else if matches!(l.dist, DeliveredDist::Broadcast) {
                if matches!(join_type, JoinType::Inner) {
                    enrich_join_inner_dist(
                        &r.dist,
                        on,
                        &left.schema_ref(),
                        &right.schema_ref(),
                        false,
                        join_schema,
                        lprops,
                    )
                } else {
                    r.dist.clone()
                }
            } else if matches!(join_type, JoinType::Full) {
                // Unmatched rows from either side null out the opposite key, so
                // neither side's key alone represents the output partition hash.
                DeliveredDist::Any
            } else if matches!(join_type, JoinType::Inner) {
                match (&l.dist, &r.dist) {
                    (
                        DeliveredDist::Hash {
                            keys: l_keys,
                            workers: lw,
                        },
                        DeliveredDist::Hash {
                            keys: r_keys,
                            workers: rw,
                        },
                    ) if lw == rw && l_keys.len() == r_keys.len() => {
                        let merged = l_keys
                            .iter()
                            .zip(r_keys)
                            .map(|(lc, rc)| {
                                let mut out = Vec::with_capacity(lc.len() + rc.len());
                                for k in lc.iter().chain(rc.iter()) {
                                    for exp in expand_equiv_class(k.clone(), join_schema, lprops) {
                                        if !out.contains(&exp) {
                                            out.push(exp);
                                        }
                                    }
                                }
                                out
                            })
                            .collect();
                        DeliveredDist::Hash {
                            keys: merged,
                            workers: *lw,
                        }
                    }
                    _ => enrich_join_inner_dist(
                        &l.dist,
                        on,
                        &left.schema_ref(),
                        &right.schema_ref(),
                        true,
                        join_schema,
                        lprops,
                    ),
                }
            } else if matches!(join_type, JoinType::Right | JoinType::RightSemi) {
                r.dist.clone()
            } else {
                l.dist.clone()
            };
            let dist = retain_dist_in_schema(raw_dist, join_schema);
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only,
            }
        }
        P::AsofJoin { .. } => {
            let (Some(l), Some(r)) = (children.first(), children.get(1)) else {
                return DeliveredProps::any(workers);
            };
            let dist = if matches!(l.dist, DeliveredDist::Single)
                && matches!(r.dist, DeliveredDist::Single)
            {
                DeliveredDist::Single
            } else {
                // AsofJoin always streams from left (right is either broadcast or
                // co-partitioned with left).
                l.dist.clone()
            };
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only: l.local_only && r.local_only,
            }
        }
        P::Union { inputs, schema } | P::SetOperation { inputs, schema, .. } => {
            let local_only = !children.is_empty() && children.iter().all(|c| c.local_only);
            let dist = if !children.is_empty() && children.len() == inputs.len() {
                let remapped: Vec<DeliveredProps> = inputs
                    .iter()
                    .zip(children)
                    .map(|(inp, props)| {
                        remap_delivered_by_position(props, &inp.schema_ref(), schema, lprops)
                    })
                    .collect();
                if remapped
                    .iter()
                    .all(|c| matches!(c.dist, DeliveredDist::Single))
                {
                    DeliveredDist::Single
                } else if let Some(DeliveredDist::Hash {
                    keys: first_keys,
                    workers: first_w,
                }) = remapped.first().map(|c| &c.dist)
                {
                    let all_hash_same_arity = remapped[1..].iter().all(|c| {
                        matches!(
                            &c.dist,
                            DeliveredDist::Hash { keys, workers: w }
                                if *w == *first_w && keys.len() == first_keys.len()
                        )
                    });
                    if all_hash_same_arity {
                        let intersected: Option<Vec<Vec<PropKey>>> = first_keys
                            .iter()
                            .enumerate()
                            .map(|(pos, class)| {
                                let common: Vec<PropKey> = class
                                    .iter()
                                    .filter(|k| {
                                        remapped[1..].iter().all(|c| match &c.dist {
                                            DeliveredDist::Hash { keys, .. } => {
                                                keys[pos].contains(k)
                                            }
                                            _ => false,
                                        })
                                    })
                                    .cloned()
                                    .collect();
                                (!common.is_empty()).then_some(common)
                            })
                            .collect();
                        intersected.map_or(DeliveredDist::Any, |keys| DeliveredDist::Hash {
                            keys,
                            workers: *first_w,
                        })
                    } else {
                        DeliveredDist::Any
                    }
                } else {
                    DeliveredDist::Any
                }
            } else {
                DeliveredDist::Any
            };
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only,
            }
        }
        P::WithCtes { .. } => children
            .last()
            .cloned()
            .unwrap_or_else(|| DeliveredProps::any(workers)),
        P::CteRef {
            id,
            schema: ref_schema,
            partitioning,
        } => {
            if let Some((def_schema, def_props)) = cte_env.get(id) {
                return remap_delivered_by_position(def_props, def_schema, ref_schema, lprops);
            }
            let dist = partitioning.as_ref().map_or(DeliveredDist::Any, |part| {
                DeliveredDist::from_partitioning(part, ref_schema, lprops)
            });
            DeliveredProps {
                workers,
                dist,
                order: Vec::new(),
                local_only: workers == 1,
            }
        }
    }
}

/// Recursively derive [`DeliveredProps`] for an entire [`PhysicalPlan`] subtree.
#[stacksafe::stacksafe]
pub fn derive_delivered(
    plan: &PhysicalPlan,
    workers: usize,
    cte_env: &CteDeliveredMap,
    lprops: Option<&LogicalProperties>,
) -> DeliveredProps {
    match plan {
        PhysicalPlan::WithCtes { ctes, body } => {
            let mut scoped = cte_env.clone();
            let mut child_props = Vec::with_capacity(ctes.len() + 1);
            for def in ctes {
                let def_props = derive_delivered(&def.plan, workers, &scoped, None);
                scoped.insert(def.id, (def.plan.schema(), def_props.clone()));
                child_props.push(def_props);
            }
            let body_props = derive_delivered(body, workers, &scoped, lprops);
            child_props.push(body_props);
            derive_delivered_from_children(plan, &child_props, workers, &scoped, lprops)
        }
        other => {
            let mut child_props = Vec::new();
            other.for_each_child(|c| {
                child_props.push(derive_delivered(c, workers, cte_env, None));
            });
            derive_delivered_from_children(other, &child_props, workers, cte_env, lprops)
        }
    }
}

/// Single-point enforcer action computed between a candidate's [`DeliveredProps`]
/// and its parent's [`RequiredProps`].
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
                if !exprs.iter().all(|e| direct_slot(e, &schema).is_some()) {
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

/// Unified weighted scalar accumulative physical cost.
///
/// Retains the three component dimensions (`exchange_bytes`, `work_bytes`, `state_bytes`)
/// for diagnostics and additive accumulation, while ordering plans by a single bandwidth-
/// weighted scalar total ([`Self::weighted_total`]) so disk-spill penalties and large
/// compute deltas properly trade off against network traffic. Exact scalar ties break
/// deterministically by `(exchange_bytes, work_bytes, state_bytes)` to stay consistent
/// with `Eq`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct PhysicalCost {
    /// Cross-worker network Shuffle / Broadcast bytes.
    pub exchange_bytes: u64,
    /// Operator processing bytes (hash build/probe, sort, agg, scan, spill-penalized work).
    pub work_bytes: u64,
    /// Peak memory state footprint (hash table / sort buffer).
    pub state_bytes: u64,
}

impl PhysicalCost {
    pub const ZERO: Self = Self {
        exchange_bytes: 0,
        work_bytes: 0,
        state_bytes: 0,
    };

    pub const MAX: Self = Self {
        exchange_bytes: u64::MAX,
        work_bytes: u64::MAX,
        state_bytes: u64::MAX,
    };

    pub const fn new(exchange_bytes: u64, work_bytes: u64, state_bytes: u64) -> Self {
        Self {
            exchange_bytes,
            work_bytes,
            state_bytes,
        }
    }

    pub const fn movement(exchange_bytes: u64, work_bytes: u64) -> Self {
        Self {
            exchange_bytes,
            work_bytes,
            state_bytes: 0,
        }
    }

    pub const fn exchange(bytes: u64) -> Self {
        Self::movement(bytes, 0)
    }

    pub const fn broadcast(exchange_cost: u64, build_bytes: u64, workers: usize) -> Self {
        let eff_workers = if workers == 0 { 1 } else { workers };
        let cluster_build = build_bytes.saturating_mul(eff_workers as u64);
        Self {
            exchange_bytes: exchange_cost,
            work_bytes: cluster_build,
            state_bytes: cluster_build,
        }
    }

    pub const fn repartition(exchange_cost: u64, build_bytes: u64) -> Self {
        Self {
            exchange_bytes: exchange_cost,
            work_bytes: build_bytes,
            state_bytes: build_bytes,
        }
    }

    pub const fn state(state_bytes: u64) -> Self {
        Self {
            exchange_bytes: 0,
            work_bytes: 0,
            state_bytes,
        }
    }

    /// Bandwidth-weighted scalar total cost in baseline scan-work byte units.
    #[inline]
    pub const fn weighted_total(self) -> u128 {
        (self.exchange_bytes as u128)
            .saturating_mul(super::cost_profile::PHYSICAL_EXCHANGE_WEIGHT)
            .saturating_add(
                (self.work_bytes as u128).saturating_mul(super::cost_profile::PHYSICAL_WORK_WEIGHT),
            )
            .saturating_add(
                (self.state_bytes as u128)
                    .saturating_mul(super::cost_profile::PHYSICAL_STATE_WEIGHT),
            )
    }

    /// Accumulate child or enforcer cost without overflow.
    pub const fn saturating_add(self, other: Self) -> Self {
        Self {
            exchange_bytes: self.exchange_bytes.saturating_add(other.exchange_bytes),
            work_bytes: self.work_bytes.saturating_add(other.work_bytes),
            state_bytes: self.state_bytes.saturating_add(other.state_bytes),
        }
    }

    /// Returns `true` when `self` meets or exceeds a finite `upper_bound`.
    /// `PhysicalCost::MAX` is the unbounded sentinel and never prunes a candidate,
    /// even when an operator's estimated cost saturates `u64::MAX`.
    pub fn exceeds(self, upper_bound: Self) -> bool {
        upper_bound != Self::MAX && self >= upper_bound
    }

    /// Remaining scalar budget for child subtrees given `self` already spent against `upper_bound`.
    /// Returns `None` when `self` has already reached or exceeded `upper_bound`.
    pub fn remaining_budget(self, upper_bound: Self) -> Option<Self> {
        if upper_bound == Self::MAX {
            return Some(Self::MAX);
        }
        if self >= upper_bound {
            return None;
        }
        let rem_scalar = upper_bound
            .weighted_total()
            .saturating_sub(self.weighted_total());
        // Construct the minimal tie-break cost with `weighted_total == rem_scalar + 1` so
        // every child with `child.weighted_total() <= rem_scalar` stays strictly below the
        // budget (no false prunes) while any child exceeding `rem_scalar` is pruned early.
        let ceiling = rem_scalar.saturating_add(1);
        if ceiling >= Self::MAX.weighted_total() {
            return Some(Self::MAX);
        }
        let state_bytes = ceiling.min(u64::MAX as u128) as u64;
        let rem_after_state = ceiling - state_bytes as u128;
        let work_bytes = rem_after_state.min(u64::MAX as u128) as u64;
        let rem_after_work = rem_after_state - work_bytes as u128;
        let exchange_bytes = rem_after_work
            .div_ceil(super::cost_profile::PHYSICAL_EXCHANGE_WEIGHT)
            .min(u64::MAX as u128) as u64;
        Some(Self {
            exchange_bytes,
            work_bytes,
            state_bytes,
        })
    }
}

impl PartialOrd for PhysicalCost {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PhysicalCost {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.weighted_total()
            .cmp(&other.weighted_total())
            .then_with(|| self.exchange_bytes.cmp(&other.exchange_bytes))
            .then_with(|| self.work_bytes.cmp(&other.work_bytes))
            .then_with(|| self.state_bytes.cmp(&other.state_bytes))
    }
}

impl From<size::Cost> for PhysicalCost {
    fn from(c: size::Cost) -> Self {
        Self {
            exchange_bytes: c.exchange_bytes(),
            work_bytes: c.work_bytes(),
            state_bytes: c.state_bytes(),
        }
    }
}

impl From<PhysicalCost> for size::Cost {
    fn from(c: PhysicalCost) -> Self {
        size::Cost::from_components(c.exchange_bytes, c.work_bytes, c.state_bytes)
    }
}

/// Format byte sizes cleanly for trace & EXPLAIN readability (`B` / `KiB` / `MiB` / `GiB`).
pub fn format_bytes_human(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if bytes < 1024 {
        format!("{bytes} B")
    } else if b < MIB {
        format!("{:.1} KiB", b / KIB)
    } else if b < GIB {
        format!("{:.1} MiB", b / MIB)
    } else {
        format!("{:.2} GiB", b / GIB)
    }
}

impl fmt::Display for PhysicalCost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cost(net={}, work={}, state={})",
            format_bytes_human(self.exchange_bytes),
            format_bytes_human(self.work_bytes),
            format_bytes_human(self.state_bytes)
        )
    }
}
