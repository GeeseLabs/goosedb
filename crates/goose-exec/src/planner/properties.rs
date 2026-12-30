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

//! Search requirements and delivered properties. Search may use logical
//! proofs. Stage layouts can only use keys backed by physical input columns.

pub(crate) mod alignment;
pub(crate) mod derive;
pub(crate) mod distribution;
pub(crate) mod enforcer;
pub(crate) mod keys;
pub(crate) mod layout;
pub(crate) mod ordering;

use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;

pub use alignment::JoinAlignment;
pub use alignment::LookaheadSpec;
pub use derive::CteDeliveredMap;
pub use derive::derive_delivered;
pub use derive::derive_delivered_from_children;
pub(crate) use derive::remap_cte_delivered;
#[cfg(feature = "test-utils")]
pub use derive::remap_delivered_by_position;
pub use distribution::DeliveredDist;
pub use distribution::PhysicalLayout;
pub use enforcer::EnforceAction;
pub use enforcer::OutputLayout;
pub use enforcer::apply_enforcer;
pub use enforcer::exchange;
pub use enforcer::plan_enforcer;
pub(crate) use enforcer::sort;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::col_ref;
use goose_ir::memo::physical_expr_eq;
use goose_ir::memo::physical_expr_hash;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::column_slot;
pub use keys::KeyFacts;
#[cfg(feature = "test-utils")]
pub use keys::complete_rows;
pub(crate) use keys::partition_keys_of;
pub use keys::rows_already_distinct;
pub use layout::delivered_distribution;
pub(crate) use layout::distribution_from_children;
pub use layout::hash_partitioning;
pub(crate) use layout::inline_projection;
pub(crate) use layout::input_layout_requirement;
pub(crate) use layout::remap_columns;
pub(crate) use layout::remap_cte_partitioning;
pub use ordering::order_satisfies;

pub(crate) use crate::planner::filter_lineage::join_input_slots;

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
            Self::Column(id) => schema.unique_index_of_id(*id),
            Self::Expr(ce) => column_slot(ce.expr(), schema),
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
    /// Any non-replicated distribution (explicitly rejects `DeliveredDist::Broadcast`).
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
            dist: DistributionReq::Single,
            ..Self::any(workers)
        }
    }

    pub fn broadcast(workers: usize) -> Self {
        Self {
            dist: DistributionReq::Broadcast,
            ..Self::any(workers)
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn hash_exact(keys: Vec<PropKey>, workers: usize) -> Self {
        if keys.is_empty() {
            return Self::single(workers);
        }
        Self {
            dist: DistributionReq::HashExact {
                keys,
                workers: workers.max(1),
            },
            ..Self::any(workers)
        }
    }

    pub(crate) fn grouped(keys: &[Expr], schema: &Schema, workers: usize) -> Self {
        let keys = keys.iter().map(|e| PropKey::from_expr(e, schema)).collect();
        Self::hash_subset(keys, workers)
    }

    pub fn hash_subset(keys: Vec<PropKey>, workers: usize) -> Self {
        if keys.is_empty() {
            return Self::single(workers);
        }
        Self {
            dist: DistributionReq::HashSubset {
                keys,
                workers: workers.max(1),
            },
            ..Self::any(workers)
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

    #[cfg(feature = "test-utils")]
    pub fn broadcast(workers: usize) -> Self {
        Self {
            workers: workers.max(1),
            dist: DeliveredDist::Broadcast,
            order: Vec::new(),
            local_only: false,
        }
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

/// Hash type compatibility matching GooseDB's hash partitioning semantics:
/// identical types, integer width families, or Decimal precision/scale families.
pub fn hash_types_compatible(a: &DataType, b: &DataType) -> bool {
    a == b
        || (a.is_integer() && b.is_integer())
        || matches!((a, b), (DataType::Decimal(..), DataType::Decimal(..)))
}

pub(crate) fn keys_equivalent(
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

pub(crate) fn expand_equiv_class(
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
