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

//! Lightweight structural subtree interner (`PlanId`) and scoped analysis memo (`PlanMemo`).
//!
//! Design invariants:
//! - **Physical bit-exact identity**: float literals (`-0.0` vs `+0.0`, `NaN` payloads),
//!   `Decimal128(v, p, s)`, `Variant` bytes, column `(id, qualifier, name, data_type)`, and field
//!   qualifiers are hashed and compared physically so semantically distinct encodings never collide
//!   into the same [`PlanId`].
//! - **Strict provenance separation**: proven [`LogicalProperties`] (which may authorize
//!   row-changing rewrites) and heuristic [`RowEstimate`] statistics (which read an optional
//!   [`StatisticsProvider`]) are stored in separate memo tables indexed by `(PlanId, ScopeId)`.
//! - **Single-optimization lifetime**: a [`PlanMemo`] is instantiated per optimization call and
//!   dropped on return, preventing cross-query state leaks.

mod rewrite;
mod snapshot;

use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::BuildHasherDefault;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use goose_common::hash::Xxh3_64;
use snapshot::BucketEntry;
use snapshot::InternEntry;
use snapshot::PlanOpSnapshot;
use snapshot::SmallChildren;
use snapshot::hash_shallow_op;
pub use snapshot::physical_expr_eq;
pub use snapshot::physical_expr_hash;
use snapshot::physical_schema_eq;
use snapshot::physical_schema_hash;
use stacksafe::stacksafe;

use crate::Expr;
use crate::JoinKind;
use crate::LogicalPlan;
use crate::Schema;
use crate::StatisticsProvider;
use crate::domain::NumericBound;
use crate::properties::LogicalProperties;
use crate::properties::cte_replay_slots;
use crate::stats::RowEstimate;
use crate::stats::cardinality::CteEstimates;
use crate::stats::cardinality::estimate_node_with;

/// Numeric identity of a node within a plan. A [`PlanMemo`] interns
/// structurally identical logical subtrees, while execution assigns a
/// distinct identity to each physical operator in a query.
#[repr(transparent)]
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct PlanId(u32);

impl PlanId {
    pub const fn new(raw: u32) -> Self {
        Self(raw)
    }

    pub const fn as_u32(self) -> u32 {
        self.0
    }

    pub const fn as_usize(self) -> usize {
        self.0 as usize
    }
}

impl std::fmt::Display for PlanId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

/// Persistent interned identifier for a lexical `WithCtes` binding scope.
///
/// [`ScopeId::EMPTY`] represents the empty CTE scope. Extending a scope allocates at most
/// one compact trie node without cloning a `HashMap`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ScopeId(u32);

impl ScopeId {
    pub const EMPTY: Self = Self(0);

    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

/// Deterministic hit/miss counters exposed for verification and benchmarking.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoStats {
    pub intern_hits: usize,
    pub intern_misses: usize,
    pub prop_hits: usize,
    pub prop_misses: usize,
    pub stat_hits: usize,
    pub stat_misses: usize,
    pub rule_fixpoint_skips: usize,
    pub subtree_skips: usize,
}

/// Fast deterministic hash map for local per-query interning and slot indexing.
pub type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<Xxh3_64>>;

/// Fast deterministic hash set for local per-query interning and slot indexing.
pub type FastSet<T> = HashSet<T, BuildHasherDefault<Xxh3_64>>;

/// Compact bottom-up operator feature bitmask cached per interned [`PlanId`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PlanFeatures(u32);

impl PlanFeatures {
    pub const EMPTY: Self = Self(0);
    pub const HAS_CTE: Self = Self(1 << 0);
    pub const HAS_SUBQUERY_OR_OUTER: Self = Self(1 << 1);
    pub const HAS_WINDOW: Self = Self(1 << 2);
    pub const HAS_JOIN: Self = Self(1 << 3);
    pub const HAS_NON_INNER_JOIN: Self = Self(1 << 4);
    pub const HAS_CROSS_JOIN: Self = Self(1 << 5);
    pub const HAS_AGGREGATE: Self = Self(1 << 6);
    pub const HAS_FILTER: Self = Self(1 << 7);
    pub const HAS_LIMIT: Self = Self(1 << 8);
    pub const HAS_SORT: Self = Self(1 << 9);
    pub const HAS_UNION: Self = Self(1 << 10);
    pub const HAS_PROJECT: Self = Self(1 << 11);
    pub const HAS_EMPTY_VALUES: Self = Self(1 << 12);
    pub const HAS_JOIN_CONDITION: Self = Self(1 << 13);
    pub const HAS_TABLE_SCAN_FILTER: Self = Self(1 << 14);
    pub const HAS_UNNEST: Self = Self(1 << 15);
    pub const HAS_INNER_OR_CROSS_JOIN: Self = Self(1 << 16);

    #[inline]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    #[inline]
    pub const fn intersects(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }

    fn compute_shallow(plan: &LogicalPlan) -> Self {
        let mut bits = 0u32;
        let check_subquery = |e: &Expr| {
            e.any_expr(&mut |node| {
                matches!(
                    node,
                    Expr::ScalarSubquery(_)
                        | Expr::Exists { .. }
                        | Expr::InSubquery { .. }
                        | Expr::OuterColumn { .. }
                )
            })
        };
        match plan {
            LogicalPlan::TableScan(spec) => {
                if !spec.filters.is_empty() {
                    bits |= Self::HAS_TABLE_SCAN_FILTER.0;
                    if spec.filters.iter().any(check_subquery) {
                        bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                    }
                }
            }
            LogicalPlan::Filter { predicate, .. } => {
                bits |= Self::HAS_FILTER.0;
                if check_subquery(predicate) {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
            LogicalPlan::Project { exprs, .. } => {
                bits |= Self::HAS_PROJECT.0;
                if exprs.iter().any(check_subquery) {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
            LogicalPlan::Aggregate {
                group_exprs,
                aggr_exprs,
                ..
            } => {
                bits |= Self::HAS_AGGREGATE.0;
                if group_exprs.iter().any(check_subquery) || aggr_exprs.iter().any(check_subquery) {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
            LogicalPlan::Join {
                kind, condition, ..
            } => {
                bits |= Self::HAS_JOIN.0;
                match kind {
                    JoinKind::Regular(crate::JoinType::Inner) => {
                        bits |= Self::HAS_INNER_OR_CROSS_JOIN.0;
                    }
                    JoinKind::Regular(crate::JoinType::Cross) => {
                        bits |= Self::HAS_CROSS_JOIN.0 | Self::HAS_INNER_OR_CROSS_JOIN.0;
                    }
                    JoinKind::Regular(_) => {
                        bits |= Self::HAS_NON_INNER_JOIN.0;
                    }
                    JoinKind::Asof(spec) => {
                        bits |= Self::HAS_NON_INNER_JOIN.0;
                        if check_subquery(&spec.left_time) || check_subquery(&spec.right_time) {
                            bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                        }
                    }
                    JoinKind::MarkIn(spec) => {
                        bits |= Self::HAS_NON_INNER_JOIN.0;
                        if check_subquery(&spec.left_expr) || check_subquery(&spec.right_expr) {
                            bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                        }
                    }
                }
                if let Some(cond) = condition {
                    bits |= Self::HAS_JOIN_CONDITION.0;
                    if check_subquery(cond) {
                        bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                    }
                }
            }
            LogicalPlan::Sort { exprs, .. } => {
                bits |= Self::HAS_SORT.0;
                if exprs.iter().any(|s| check_subquery(&s.expr)) {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
            LogicalPlan::Limit { .. } => {
                bits |= Self::HAS_LIMIT.0;
            }
            LogicalPlan::Window { window_exprs, .. } => {
                bits |= Self::HAS_WINDOW.0;
                if window_exprs
                    .iter()
                    .any(|w| w.expressions().any(check_subquery))
                {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
            LogicalPlan::Union { .. } => {
                bits |= Self::HAS_UNION.0;
            }
            LogicalPlan::Values { rows, .. } => {
                if rows.is_empty() {
                    bits |= Self::HAS_EMPTY_VALUES.0;
                }
            }
            LogicalPlan::WithCtes { .. } | LogicalPlan::CteRef { .. } => {
                bits |= Self::HAS_CTE.0;
            }
            LogicalPlan::Unnest {
                exprs, outer_on, ..
            } => {
                bits |= Self::HAS_UNNEST.0;
                if exprs.iter().any(check_subquery) || outer_on.as_ref().is_some_and(check_subquery)
                {
                    bits |= Self::HAS_SUBQUERY_OR_OUTER.0;
                }
            }
        }
        Self(bits)
    }
}

type ScopeBinding = Option<(PlanId, ScopeId)>;
type ScopeEdgeKey = (ScopeId, u64, ScopeBinding);

struct ScopeNode {
    parent: ScopeId,
    cte_id: u64,
    /// `None` masks an outer binding for `cte_id` (shadowing / recursive self-reference).
    binding: ScopeBinding,
}

/// Borrowed lexical stack of enclosing CTE definitions enabling true lazy property derivation
/// across `CteRef` boundaries without eagerly deriving properties for unused CTE definitions.
#[derive(Default)]
pub struct CteEnv<'a> {
    parent: Option<&'a CteEnv<'a>>,
    defs: Vec<(u64, PlanId, ScopeId, &'a LogicalPlan)>,
}

impl<'a> CteEnv<'a> {
    pub const fn empty() -> Self {
        Self {
            parent: None,
            defs: Vec::new(),
        }
    }

    pub fn push_defs(
        parent: &'a CteEnv<'a>,
        defs: Vec<(u64, PlanId, ScopeId, &'a LogicalPlan)>,
    ) -> Self {
        Self {
            parent: Some(parent),
            defs,
        }
    }

    pub fn resolve(
        &self,
        plan_id: PlanId,
        scope: ScopeId,
    ) -> Option<(&'a LogicalPlan, &CteEnv<'a>)> {
        for &(_, pid, sid, plan) in self.defs.iter().rev() {
            if pid == plan_id && sid == scope {
                return Some((plan, self));
            }
        }
        self.parent?.resolve(plan_id, scope)
    }
}

pub(crate) struct FilterPredBounds {
    pub(crate) domains: FastMap<usize, NumericBound>,
    pub(crate) equivalences: Vec<Vec<usize>>,
}

/// Per-optimization subtree interner and scoped property / statistics memo.
pub struct PlanMemo {
    entries: Vec<InternEntry>,
    buckets: FastMap<u64, BucketEntry>,
    base_schemas: FastMap<u64, Vec<Arc<Schema>>>,
    scopes: Vec<ScopeNode>,
    scope_edges: FastMap<ScopeEdgeKey, ScopeId>,
    /// Proven logical properties keyed by `(PlanId, ScopeId)` — never reads `StatisticsProvider`.
    props: FastMap<(PlanId, ScopeId), Arc<LogicalProperties>>,
    /// Heuristic cardinality estimates keyed by `(PlanId, ScopeId)` — strictly separated from
    /// `props`.
    stats_cache: FastMap<(PlanId, ScopeId), RowEstimate>,
    /// Certified numeric column bounds combining logical proofs with optional
    /// [`StatisticsProvider`] source/row upper bounds, keyed by `(PlanId, ScopeId)`.
    certified_bounds: FastMap<(PlanId, ScopeId), FastMap<usize, Option<NumericBound>>>,
    /// Scope-free predicate numeric bounds and column equivalences per `Filter` [`PlanId`],
    /// derived once via [`LogicalProperties::apply_filter_predicate`].
    filter_pred_bounds: FastMap<PlanId, FilterPredBounds>,
    /// Cached CTE replay slot mapping from `(cte_ref_id, def_plan_id)`.
    cte_replay_slots: FastMap<(PlanId, PlanId), Vec<Option<usize>>>,
    /// Rules proven to be a no-op (`changed == false`) on a root `PlanId` in this optimization
    /// pass.
    fixed_rules: FastSet<(PlanId, u16)>,
    /// Context-local bottom-up subtrees proven fixed for a given pure pass tag (`u8`).
    fixed_subtrees: FastSet<(PlanId, ScopeId, u8)>,
    /// Subtrees proven fixed for a statistics-dependent pass tag (`u8`), cleared when statistics
    /// or topology change.
    stats_fixed_subtrees: FastSet<(PlanId, ScopeId, u8)>,
    /// Cached per-subtree boolean facts (e.g. semantic/structural infallibility) keyed by
    /// `(PlanId, ScopeId, fact_tag)`.
    bool_facts: FastMap<(PlanId, ScopeId, u8), bool>,
    counters: MemoStats,
}

impl Default for PlanMemo {
    fn default() -> Self {
        Self::new()
    }
}

impl PlanMemo {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            buckets: FastMap::default(),
            base_schemas: FastMap::default(),
            scopes: vec![ScopeNode {
                parent: ScopeId::EMPTY,
                cte_id: 0,
                binding: None,
            }],
            scope_edges: FastMap::default(),
            props: FastMap::default(),
            stats_cache: FastMap::default(),
            certified_bounds: FastMap::default(),
            filter_pred_bounds: FastMap::default(),
            cte_replay_slots: FastMap::default(),
            fixed_rules: FastSet::default(),
            fixed_subtrees: FastSet::default(),
            stats_fixed_subtrees: FastSet::default(),
            bool_facts: FastMap::default(),
            counters: MemoStats::default(),
        }
    }

    pub fn stats(&self) -> MemoStats {
        self.counters
    }

    #[cfg(feature = "test-utils")]
    pub fn interned_node_count(&self) -> usize {
        self.entries.len()
    }

    #[cfg(feature = "test-utils")]
    pub fn certified_bound_slot_count(&self) -> usize {
        self.certified_bounds.values().map(HashMap::len).sum()
    }

    #[inline]
    pub(crate) fn cached_bound(
        &self,
        id: PlanId,
        scope: ScopeId,
        slot: usize,
    ) -> Option<Option<NumericBound>> {
        self.certified_bounds.get(&(id, scope))?.get(&slot).copied()
    }

    #[inline]
    pub(crate) fn set_bound(
        &mut self,
        id: PlanId,
        scope: ScopeId,
        slot: usize,
        bound: Option<NumericBound>,
    ) {
        self.certified_bounds
            .entry((id, scope))
            .or_default()
            .insert(slot, bound);
    }

    pub(crate) fn filter_pred_bounds(
        &mut self,
        filter_id: PlanId,
        predicate: &Expr,
        input_id: PlanId,
    ) -> &FilterPredBounds {
        if !self.filter_pred_bounds.contains_key(&filter_id) {
            let input_schema = self.schema_of(input_id);
            let mut local = LogicalProperties::default();
            local.apply_filter_predicate(predicate, &input_schema);
            let mut domains = FastMap::default();
            for (&slot, dom) in &local.domains {
                if let Some(bound) = dom.to_numeric_bound() {
                    domains.insert(slot, bound);
                }
            }
            let equivalences = local.equivalences;
            self.filter_pred_bounds.insert(
                filter_id,
                FilterPredBounds {
                    domains,
                    equivalences,
                },
            );
        }
        self.filter_pred_bounds
            .get(&filter_id)
            .expect("filter_pred_bounds inserts entry")
    }

    pub(crate) fn cte_replay_slot(
        &mut self,
        ref_id: PlanId,
        def_id: PlanId,
        consumer_schema: &Schema,
        index: usize,
    ) -> Option<usize> {
        let slots = self
            .cte_replay_slots
            .entry((ref_id, def_id))
            .or_insert_with(|| {
                let producer_schema = &self.entries[def_id.as_usize()].schema;
                cte_replay_slots(producer_schema, consumer_schema)
            });
        *slots.get(index)?
    }

    pub(crate) fn cached_row_estimate(&self, id: PlanId, scope: ScopeId) -> Option<RowEstimate> {
        self.stats_cache.get(&(id, scope)).copied()
    }

    /// Collect enclosing CTE plan references visible from `scope` via `env`.
    pub fn cte_plan_map<'a>(
        &self,
        mut scope: ScopeId,
        env: &CteEnv<'a>,
    ) -> HashMap<u64, &'a LogicalPlan> {
        let mut out = HashMap::new();
        let mut seen = FastSet::default();
        while scope != ScopeId::EMPTY {
            let node = &self.scopes[scope.0 as usize];
            if seen.insert(node.cte_id)
                && let Some((def_id, def_scope)) = node.binding
                && let Some((def_plan, _)) = env.resolve(def_id, def_scope)
            {
                out.insert(node.cte_id, def_plan);
            }
            scope = node.parent;
        }
        out
    }

    /// Mask any outer binding for `cte_id` while evaluating its own definition (prevents
    /// shadowed outer CTEs from leaking into an inner redefinition or recursive reference).
    pub fn mask_scope(&mut self, parent: ScopeId, cte_id: u64) -> ScopeId {
        if self.resolve_cte(parent, cte_id).is_none() {
            return parent;
        }
        let key = (parent, cte_id, None);
        if let Some(&existing) = self.scope_edges.get(&key) {
            return existing;
        }
        let id = ScopeId(self.scopes.len() as u32);
        self.scopes.push(ScopeNode {
            parent,
            cte_id,
            binding: None,
        });
        self.scope_edges.insert(key, id);
        id
    }

    /// Extend a persistent lexical CTE scope with one definition in O(1).
    pub fn extend_scope(
        &mut self,
        parent: ScopeId,
        cte_id: u64,
        def_plan: PlanId,
        def_scope: ScopeId,
    ) -> ScopeId {
        let binding = Some((def_plan, def_scope));
        let key = (parent, cte_id, binding);
        if let Some(&existing) = self.scope_edges.get(&key) {
            return existing;
        }
        let id = ScopeId(self.scopes.len() as u32);
        self.scopes.push(ScopeNode {
            parent,
            cte_id,
            binding,
        });
        self.scope_edges.insert(key, id);
        id
    }

    /// Resolve a `CteRef` id inside a persistent scope chain.
    pub fn resolve_cte(&self, mut scope: ScopeId, cte_id: u64) -> Option<(PlanId, ScopeId)> {
        while scope != ScopeId::EMPTY {
            let node = &self.scopes[scope.0 as usize];
            if node.cte_id == cte_id {
                return node.binding;
            }
            scope = node.parent;
        }
        None
    }

    /// Intern `plan` bottom-up, returning its canonical physical [`PlanId`].
    #[stacksafe]
    pub fn intern(&mut self, plan: &LogicalPlan) -> PlanId {
        let mut child_buf = [PlanId::new(0); 2];
        let mut child_vec: Vec<PlanId> = Vec::new();
        let mut count = 0usize;
        let Ok(()) = plan.try_for_each_child(|child| {
            let cid = self.intern(child);
            if count < 2 {
                child_buf[count] = cid;
            } else {
                if count == 2 {
                    child_vec.extend_from_slice(&child_buf);
                }
                child_vec.push(cid);
            }
            count += 1;
            Ok::<_, std::convert::Infallible>(())
        });
        let children: &[PlanId] = if count <= 2 {
            &child_buf[..count]
        } else {
            &child_vec
        };
        self.intern_with_children(plan, children)
    }

    /// Intern every node of `plan` bottom-up once and populate a borrow-scoped pointer map
    /// (`*const LogicalPlan -> PlanId`). Callers must drop `ptrs` before moving or freeing nodes.
    #[stacksafe]
    fn intern_tree_ptrs(
        &mut self,
        plan: &LogicalPlan,
        ptrs: &mut FastMap<usize, PlanId>,
    ) -> PlanId {
        let ptr = std::ptr::from_ref(plan) as usize;
        if let Some(&id) = ptrs.get(&ptr) {
            return id;
        }
        let mut child_buf = [PlanId::new(0); 2];
        let mut child_vec: Vec<PlanId> = Vec::new();
        let mut count = 0usize;
        let Ok(()) = plan.try_for_each_child(|child| {
            let cid = self.intern_tree_ptrs(child, ptrs);
            if count < 2 {
                child_buf[count] = cid;
            } else {
                if count == 2 {
                    child_vec.extend_from_slice(&child_buf);
                }
                child_vec.push(cid);
            }
            count += 1;
            Ok::<_, std::convert::Infallible>(())
        });
        let children: &[PlanId] = if count <= 2 {
            &child_buf[..count]
        } else {
            &child_vec
        };
        let id = self.intern_with_children(plan, children);
        ptrs.insert(ptr, id);
        id
    }

    /// Intern a single node given its already-interned child [`PlanId`]s.
    /// Zero heap allocations on cache hit.
    pub fn intern_with_children(&mut self, plan: &LogicalPlan, child_ids: &[PlanId]) -> PlanId {
        let mut hasher = Xxh3_64::new();
        hash_shallow_op(plan, &mut hasher);
        child_ids.len().hash(&mut hasher);
        for &cid in child_ids {
            cid.0.hash(&mut hasher);
        }
        let hash = hasher.finish();
        if let Some(bucket) = self.buckets.get(&hash) {
            for &id in bucket.as_slice() {
                let entry = &self.entries[id.as_usize()];
                if entry.children.as_slice() == child_ids
                    && entry.op.matches_physical(&entry.schema, plan)
                {
                    self.counters.intern_hits += 1;
                    return id;
                }
            }
        }
        self.counters.intern_misses += 1;
        let base_schema = match plan {
            LogicalPlan::TableScan(spec) => Some(self.intern_base_schema(&spec.schema)),
            _ => None,
        };
        let schema = self.derive_schema_from_children(plan, child_ids, base_schema.as_ref());
        let mut features = PlanFeatures::compute_shallow(plan);
        for &cid in child_ids {
            features = features.union(self.entries[cid.as_usize()].features);
        }
        let id = PlanId::new(u32::try_from(self.entries.len()).expect("plan id space exhausted"));
        self.entries.push(InternEntry {
            op: PlanOpSnapshot::from_plan(plan, base_schema),
            children: SmallChildren::from_slice(child_ids),
            schema,
            features,
        });
        self.buckets
            .entry(hash)
            .and_modify(|b| b.push(id))
            .or_insert(BucketEntry::Single(id));
        id
    }

    /// Return the precomputed operator feature bitmask for an interned [`PlanId`] in O(1).
    #[inline]
    pub fn features_of(&self, id: PlanId) -> PlanFeatures {
        self.entries[id.as_usize()].features
    }

    /// Return the interned child [`PlanId`] slice for an interned [`PlanId`] in O(1).
    #[inline]
    pub fn child_ids_of(&self, id: PlanId) -> &[PlanId] {
        self.entries[id.as_usize()].children.as_slice()
    }

    fn intern_base_schema(&mut self, schema: &Schema) -> Arc<Schema> {
        let mut hasher = Xxh3_64::new();
        physical_schema_hash(schema, &mut hasher);
        let hash = hasher.finish();
        if let Some(list) = self.base_schemas.get(&hash) {
            for existing in list {
                if physical_schema_eq(existing, schema) {
                    return Arc::clone(existing);
                }
            }
        }
        let arc = Arc::new(schema.clone());
        self.base_schemas
            .entry(hash)
            .or_default()
            .push(Arc::clone(&arc));
        arc
    }

    fn derive_schema_from_children(
        &self,
        plan: &LogicalPlan,
        child_ids: &[PlanId],
        base_schema: Option<&Arc<Schema>>,
    ) -> Arc<Schema> {
        match plan {
            LogicalPlan::Filter { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Limit { .. }
            | LogicalPlan::WithCtes { .. } => child_ids
                .last()
                .map(|&id| Arc::clone(&self.entries[id.as_usize()].schema))
                .unwrap_or_else(|| Arc::new(plan.schema())),
            LogicalPlan::Unnest { fields, .. } => {
                if let Some(&cid) = child_ids.first() {
                    let mut schema = (*self.entries[cid.as_usize()].schema).clone();
                    schema.fields.extend(fields.iter().cloned());
                    Arc::new(schema)
                } else {
                    Arc::new(plan.schema())
                }
            }
            LogicalPlan::TableScan(spec) => {
                if spec.scan_fields.is_empty()
                    && spec.projection.is_none()
                    && let Some(base) = base_schema
                {
                    Arc::clone(base)
                } else {
                    Arc::new(spec.projected_schema())
                }
            }
            LogicalPlan::Project { schema, .. } | LogicalPlan::Union { schema, .. } => {
                if let Some(&cid) = child_ids.first()
                    && physical_schema_eq(schema, &self.entries[cid.as_usize()].schema)
                {
                    Arc::clone(&self.entries[cid.as_usize()].schema)
                } else {
                    Arc::new(schema.clone())
                }
            }
            LogicalPlan::Join { kind, schema, .. } => {
                if matches!(
                    kind,
                    JoinKind::Regular(crate::JoinType::LeftSemi | crate::JoinType::LeftAnti)
                ) && let Some(&cid) = child_ids.first()
                    && physical_schema_eq(schema, &self.entries[cid.as_usize()].schema)
                {
                    Arc::clone(&self.entries[cid.as_usize()].schema)
                } else {
                    Arc::new(schema.clone())
                }
            }
            LogicalPlan::CteRef { schema, .. }
            | LogicalPlan::Window { schema, .. }
            | LogicalPlan::Aggregate { schema, .. }
            | LogicalPlan::Values { schema, .. } => Arc::new(schema.clone()),
        }
    }

    /// Return the cached derived output [`Schema`] for an interned [`PlanId`] in O(1).
    pub fn schema_of(&self, id: PlanId) -> Arc<Schema> {
        Arc::clone(&self.entries[id.as_usize()].schema)
    }

    /// Intern `plan` and return its cached derived output [`Schema`].
    pub fn schema(&mut self, plan: &LogicalPlan) -> Arc<Schema> {
        let id = self.intern(plan);
        self.schema_of(id)
    }

    /// Return proven [`LogicalProperties`] for `plan` under `scope` (never reads statistics).
    pub fn properties(&mut self, plan: &LogicalPlan, scope: ScopeId) -> Arc<LogicalProperties> {
        let id = self.intern(plan);
        self.properties_for_id(plan, id, scope)
    }

    /// Borrow proven [`LogicalProperties`] for `plan` under `scope` without cloning or [`Arc`]
    /// refcount updates at the caller.
    pub fn properties_ref(&mut self, plan: &LogicalPlan, scope: ScopeId) -> &LogicalProperties {
        let id = self.intern(plan);
        self.properties_for_id_ref(plan, id, scope)
    }

    /// Return proven [`LogicalProperties`] for an already-interned `(plan, id)` under `scope`.
    #[stacksafe]
    pub fn properties_for_id(
        &mut self,
        plan: &LogicalPlan,
        id: PlanId,
        scope: ScopeId,
    ) -> Arc<LogicalProperties> {
        self.properties_with_env(plan, id, scope, &CteEnv::empty())
    }

    /// Borrow proven [`LogicalProperties`] for an already-interned `(plan, id)` under `scope`.
    #[stacksafe]
    pub fn properties_for_id_ref(
        &mut self,
        plan: &LogicalPlan,
        id: PlanId,
        scope: ScopeId,
    ) -> &LogicalProperties {
        self.properties_with_env_ref(plan, id, scope, &CteEnv::empty())
    }

    /// Populate cached shared [`Arc<LogicalProperties>`] for `(id, scope)` if not already cached.
    pub fn cache_properties_if_absent(
        &mut self,
        id: PlanId,
        scope: ScopeId,
        props: &Arc<LogicalProperties>,
    ) {
        self.props
            .entry((id, scope))
            .or_insert_with(|| Arc::clone(props));
    }

    /// Return cached [`LogicalProperties`] for `(id, scope)` if already derived, without
    /// triggering recursive derivation on a miss.
    pub fn cached_properties(
        &mut self,
        id: PlanId,
        scope: ScopeId,
    ) -> Option<Arc<LogicalProperties>> {
        if let Some(cached) = self.props.get(&(id, scope)) {
            self.counters.prop_hits += 1;
            return Some(Arc::clone(cached));
        }
        None
    }

    /// Borrow cached [`LogicalProperties`] for `(id, scope)` if already derived.
    pub fn cached_properties_ref(
        &mut self,
        id: PlanId,
        scope: ScopeId,
    ) -> Option<&LogicalProperties> {
        let cached = self.props.get(&(id, scope))?;
        self.counters.prop_hits += 1;
        Some(cached.as_ref())
    }

    /// Borrow proven [`LogicalProperties`] for an already-interned `(plan, id)` under `scope`.
    #[stacksafe]
    pub fn properties_with_env_ref(
        &mut self,
        plan: &LogicalPlan,
        id: PlanId,
        scope: ScopeId,
        env: &CteEnv<'_>,
    ) -> &LogicalProperties {
        if !self.props.contains_key(&(id, scope)) {
            let _ = self.properties_with_env(plan, id, scope, env);
        } else {
            self.counters.prop_hits += 1;
        }
        self.props
            .get(&(id, scope))
            .expect("properties_with_env inserts entry")
            .as_ref()
    }

    /// Return proven [`LogicalProperties`] for an already-interned `(plan, id)` under `scope`,
    /// lazily deriving any uncached enclosing CTE definition via `env` on demand.
    #[stacksafe]
    pub fn properties_with_env(
        &mut self,
        plan: &LogicalPlan,
        id: PlanId,
        scope: ScopeId,
        env: &CteEnv<'_>,
    ) -> Arc<LogicalProperties> {
        if let Some(cached) = self.props.get(&(id, scope)) {
            self.counters.prop_hits += 1;
            return Arc::clone(cached);
        }
        self.counters.prop_misses += 1;
        let derived = match plan {
            LogicalPlan::CteRef { id: cte_id, schema } => {
                if let Some((def_plan_id, def_scope)) = self.resolve_cte(scope, *cte_id) {
                    if let Some(producer) = self.props.get(&(def_plan_id, def_scope)) {
                        Arc::new(producer.for_cte_consumer(schema))
                    } else if let Some((def_plan, def_env)) = env.resolve(def_plan_id, def_scope) {
                        let producer =
                            self.properties_with_env(def_plan, def_plan_id, def_scope, def_env);
                        Arc::new(producer.for_cte_consumer(schema))
                    } else {
                        Arc::new(LogicalProperties::default().for_cte_consumer(schema))
                    }
                } else {
                    Arc::new(LogicalProperties::default().for_cte_consumer(schema))
                }
            }
            LogicalPlan::WithCtes { ctes, body } => {
                let child_ids = self.entries[id.as_usize()].children.clone();
                let child_slice = child_ids.as_slice();
                let mut cur_scope = scope;
                let mut safe = true;
                for (cte, &def_id) in ctes.iter().zip(child_slice) {
                    let def_scope = self.mask_scope(cur_scope, cte.id);
                    let def_props = self.properties_with_env(&cte.plan, def_id, def_scope, env);
                    safe &= def_props.infallible;
                    cur_scope = self.extend_scope(cur_scope, cte.id, def_id, def_scope);
                }
                let body_id = *child_slice.last().expect("WithCtes body child");
                let mut body_props = self.properties_with_env(body, body_id, cur_scope, env);
                if body_props.infallible && !safe {
                    Arc::make_mut(&mut body_props).infallible = false;
                }
                body_props
            }
            _ => {
                let child_ids = self.entries[id.as_usize()].children.clone();
                let child_slice = child_ids.as_slice();
                let mut child_props = Vec::with_capacity(child_slice.len());
                let Ok(()) = plan.try_for_each_child(|child| {
                    let cid = child_slice[child_props.len()];
                    child_props.push(self.properties_with_env(child, cid, scope, env));
                    Ok::<_, std::convert::Infallible>(())
                });
                let schemas: Vec<_> = child_slice
                    .iter()
                    .map(|cid| self.entries[cid.as_usize()].schema.as_ref())
                    .collect();
                Arc::new(LogicalProperties::from_shared_children(
                    plan,
                    &child_props,
                    &schemas,
                    self.schema_of(id),
                ))
            }
        };
        self.props.insert((id, scope), Arc::clone(&derived));
        derived
    }

    /// Return heuristic [`RowEstimate`] for `plan` under `scope`, cached in a dedicated table
    /// strictly separate from proven [`LogicalProperties`].
    #[cfg(feature = "test-utils")]
    pub fn row_estimate(
        &mut self,
        plan: &LogicalPlan,
        scope: ScopeId,
        stats: Option<&dyn StatisticsProvider>,
    ) -> RowEstimate {
        self.row_estimate_with_ctes(plan, scope, stats, &HashMap::new())
    }

    /// Return heuristic [`RowEstimate`] with caller-provided enclosing CTE plan references.
    #[stacksafe]
    pub fn row_estimate_with_ctes<'a>(
        &mut self,
        plan: &'a LogicalPlan,
        scope: ScopeId,
        stats: Option<&dyn StatisticsProvider>,
        cte_plans: &HashMap<u64, &'a LogicalPlan>,
    ) -> RowEstimate {
        let mut ptrs = FastMap::default();
        let root_id = self.intern_tree_ptrs(plan, &mut ptrs);
        let mut ctes: CteEstimates<'a> = HashMap::new();
        if scope != ScopeId::EMPTY {
            let mut chain: Vec<(u64, PlanId, ScopeId)> = Vec::new();
            let mut seen = FastSet::default();
            let mut cur = scope;
            while cur != ScopeId::EMPTY {
                let node = &self.scopes[cur.0 as usize];
                if seen.insert(node.cte_id)
                    && let Some((def_plan_id, def_scope)) = node.binding
                {
                    chain.push((node.cte_id, def_plan_id, def_scope));
                }
                cur = node.parent;
            }
            for (cte_id, def_plan_id, def_scope) in chain.into_iter().rev() {
                let def_plan = cte_plans.get(&cte_id).copied();
                let est = if let Some(&cached) = self.stats_cache.get(&(def_plan_id, def_scope)) {
                    Some(cached)
                } else if let Some(def) = def_plan {
                    let est = self.row_estimate_with_ctes(def, def_scope, stats, cte_plans);
                    self.stats_cache.insert((def_plan_id, def_scope), est);
                    Some(est)
                } else {
                    None
                };
                if let Some(est) = est {
                    ctes.insert(cte_id, (est, def_plan));
                }
            }
        }
        self.row_estimate_inner(plan, root_id, scope, stats, &ctes, &ptrs)
    }

    #[stacksafe]
    fn row_estimate_inner<'a>(
        &mut self,
        plan: &'a LogicalPlan,
        id: PlanId,
        scope: ScopeId,
        stats: Option<&dyn StatisticsProvider>,
        ctes: &CteEstimates<'a>,
        ptrs: &FastMap<usize, PlanId>,
    ) -> RowEstimate {
        if let Some(&cached) = self.stats_cache.get(&(id, scope)) {
            self.counters.stat_hits += 1;
            return cached;
        }
        self.counters.stat_misses += 1;
        let est = if let LogicalPlan::WithCtes { ctes: defs, body } = plan {
            let child_ids = self.entries[id.as_usize()].children.clone();
            let child_slice = child_ids.as_slice();
            let mut scoped = ctes.clone();
            let mut cur_scope = scope;
            for (def, &def_id) in defs.iter().zip(child_slice) {
                let def_scope = self.mask_scope(cur_scope, def.id);
                scoped.remove(&def.id);
                let def_est =
                    self.row_estimate_inner(&def.plan, def_id, def_scope, stats, &scoped, ptrs);
                scoped.insert(def.id, (def_est, Some(&def.plan)));
                cur_scope = self.extend_scope(cur_scope, def.id, def_id, def_scope);
            }
            let body_id = *child_slice.last().expect("WithCtes body child");
            self.row_estimate_inner(body, body_id, cur_scope, stats, &scoped, ptrs)
        } else {
            estimate_node_with(plan, stats, ctes, &mut |child, child_ctes| {
                let cid = ptrs
                    .get(&(std::ptr::from_ref(child) as usize))
                    .copied()
                    .unwrap_or_else(|| self.intern(child));
                self.row_estimate_inner(child, cid, scope, stats, child_ctes, ptrs)
            })
        };
        self.stats_cache.insert((id, scope), est);
        est
    }

    #[inline]
    pub fn is_rule_fixed(&self, id: PlanId, rule_key: u16) -> bool {
        self.fixed_rules.contains(&(id, rule_key))
    }

    #[inline]
    pub fn mark_rule_fixed(&mut self, id: PlanId, rule_key: u16) {
        self.fixed_rules.insert((id, rule_key));
    }

    #[inline]
    pub fn record_rule_fixpoint_skip(&mut self) {
        self.counters.rule_fixpoint_skips += 1;
    }

    #[inline]
    pub fn is_subtree_fixed(&self, id: PlanId, scope: ScopeId, pass_tag: u8) -> bool {
        self.fixed_subtrees.contains(&(id, scope, pass_tag))
    }

    #[inline]
    pub fn mark_subtree_fixed(&mut self, id: PlanId, scope: ScopeId, pass_tag: u8) {
        self.fixed_subtrees.insert((id, scope, pass_tag));
    }

    #[inline]
    pub fn is_stats_subtree_fixed(&self, id: PlanId, scope: ScopeId, pass_tag: u8) -> bool {
        self.stats_fixed_subtrees.contains(&(id, scope, pass_tag))
    }

    #[inline]
    pub fn mark_stats_subtree_fixed(&mut self, id: PlanId, scope: ScopeId, pass_tag: u8) {
        self.stats_fixed_subtrees.insert((id, scope, pass_tag));
    }

    #[inline]
    fn is_subtree_fixed_kind(
        &self,
        id: PlanId,
        scope: ScopeId,
        pass_tag: u8,
        stats_dep: bool,
    ) -> bool {
        if stats_dep {
            self.is_stats_subtree_fixed(id, scope, pass_tag)
        } else {
            self.is_subtree_fixed(id, scope, pass_tag)
        }
    }

    #[inline]
    fn mark_subtree_fixed_kind(
        &mut self,
        id: PlanId,
        scope: ScopeId,
        pass_tag: u8,
        stats_dep: bool,
    ) {
        if stats_dep {
            self.mark_stats_subtree_fixed(id, scope, pass_tag);
        } else {
            self.mark_subtree_fixed(id, scope, pass_tag);
        }
    }

    #[inline]
    pub fn get_bool_fact(&self, id: PlanId, scope: ScopeId, tag: u8) -> Option<bool> {
        self.bool_facts.get(&(id, scope, tag)).copied()
    }

    #[inline]
    pub fn set_bool_fact(&mut self, id: PlanId, scope: ScopeId, tag: u8, val: bool) {
        self.bool_facts.insert((id, scope, tag), val);
    }

    #[inline]
    pub fn record_subtree_skip(&mut self) {
        self.counters.subtree_skips += 1;
    }

    /// Drop statistics-dependent caches while preserving structural interning, schemas,
    /// and proven [`LogicalProperties`] (e.g. across pre-routing -> finalize boundaries).
    pub fn clear_stats_and_rule_fixpoints(&mut self) {
        self.stats_cache.clear();
        self.certified_bounds.clear();
        self.fixed_rules.clear();
        self.stats_fixed_subtrees.clear();
    }
}
