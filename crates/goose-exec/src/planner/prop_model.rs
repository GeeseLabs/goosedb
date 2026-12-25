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

mod derive;
mod enforcer;

use std::collections::BTreeSet;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;

pub use derive::CteDeliveredMap;
pub use derive::derive_delivered;
pub use derive::derive_delivered_from_children;
pub use derive::order_satisfies;
pub use derive::remap_delivered_by_position;
pub use enforcer::EnforceAction;
pub use enforcer::apply_enforcer;
pub use enforcer::plan_enforcer;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::col_ref;
use goose_ir::memo::physical_expr_eq;
use goose_ir::memo::physical_expr_hash;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::column_slot;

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
                let first = schema.fields.iter().position(|f| f.id == *id)?;
                let dup = schema.fields[first + 1..].iter().any(|f| f.id == *id);
                (!dup).then_some(first)
            }
            Self::Column(_) => None,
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

    #[cfg(feature = "test-utils")]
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

pub(super) fn keys_equivalent(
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

pub(super) fn expand_equiv_class(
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

pub(super) fn fd_closure_safe(lprops: &LogicalProperties, seed: &[usize]) -> BTreeSet<usize> {
    lprops.fd_closure(seed)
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

    /// Lexicographic comparison key (`exchange_bytes`, `work_bytes`, `state_bytes`)
    /// used by local single-operator strategy selectors.
    #[inline]
    pub const fn lex_key(self) -> (u64, u64, u64) {
        (self.exchange_bytes, self.work_bytes, self.state_bytes)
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
