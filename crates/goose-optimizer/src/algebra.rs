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

//! Shared algebraic foundations for optimizer rules: equivalence classes,
//! structural infallibility & CTE block analysis, and exact integer bounds.

pub(crate) mod bounds;
pub(crate) mod infallibility;

use std::collections::BTreeMap;
use std::collections::BTreeSet;

pub use bounds::BoundLookup;
pub use bounds::BoundsCache;
#[cfg(feature = "test-utils")]
pub use bounds::IntBound;
#[cfg(feature = "test-utils")]
pub use bounds::bounds_test_counters;
pub use bounds::column_bounds;
pub(crate) use bounds::expr_bounds;
#[cfg(feature = "test-utils")]
pub use bounds::filter_bounds_test_counters;
#[cfg(feature = "test-utils")]
pub use bounds::reset_bounds_test_counters;
pub use infallibility::CteBlockAnalysis;
pub(crate) use infallibility::SafeCtes;
pub use infallibility::Scope;
#[cfg(feature = "test-utils")]
pub use infallibility::TEST_CROSS_INVALIDATE_STEPS;
#[cfg(feature = "test-utils")]
pub use infallibility::TEST_SAFETY_FALLBACK_NODES;
pub(crate) use infallibility::derive_node_props;
pub(crate) use infallibility::derive_node_props_with_output_schema;
pub(crate) use infallibility::expr_is_infallible_folded;
pub(crate) use infallibility::expr_is_structurally_infallible;
pub(crate) use infallibility::expr_with_subqueries_infallible;
pub(crate) use infallibility::is_guaranteed_single_row;
pub(crate) use infallibility::join_exprs_safe;
pub(crate) use infallibility::join_exprs_safe_with_output;
pub(crate) use infallibility::node_is_infallible;
pub(crate) use infallibility::node_is_infallible_with_schemas;
pub(crate) use infallibility::node_is_structurally_infallible;
pub(crate) use infallibility::node_is_structurally_infallible_with_schemas;
pub(crate) use infallibility::plan_is_infallible_memo;
pub(crate) use infallibility::plan_is_infallible_subquery_mut;
pub(crate) use infallibility::plan_is_structurally_infallible;
pub(crate) use infallibility::plan_is_structurally_infallible_memo;
pub(crate) use infallibility::restore_scope;

// ---------------------------------------------------------------------------
// 1. Disjoint-set equivalence classes
// ---------------------------------------------------------------------------

/// Deterministic union-find over ordered keys with optional edge provenance.
/// Representatives are always the minimum key in each equivalence class.
#[derive(Debug, Clone)]
pub(crate) struct EquivClasses<K: Ord + Copy> {
    parent: BTreeMap<K, K>,
    edges: BTreeMap<K, BTreeSet<usize>>,
}

impl<K: Ord + Copy> Default for EquivClasses<K> {
    fn default() -> Self {
        Self {
            parent: BTreeMap::new(),
            edges: BTreeMap::new(),
        }
    }
}

impl<K: Ord + Copy> EquivClasses<K> {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn add(&mut self, key: K) {
        self.parent.entry(key).or_insert(key);
    }

    pub(crate) fn find(&mut self, key: K) -> K {
        let Some(&p) = self.parent.get(&key) else {
            self.parent.insert(key, key);
            return key;
        };
        if p == key {
            return key;
        }
        let mut root = p;
        while let Some(&next) = self.parent.get(&root) {
            if next == root {
                break;
            }
            root = next;
        }
        let mut cur = key;
        while let Some(slot) = self.parent.get_mut(&cur) {
            let next = *slot;
            if next == root {
                break;
            }
            *slot = root;
            cur = next;
        }
        root
    }

    pub(crate) fn union(&mut self, a: K, b: K) -> K {
        let ra = self.find(a);
        let rb = self.find(b);
        if ra == rb {
            return ra;
        }
        let (keep, merge) = if ra < rb { (ra, rb) } else { (rb, ra) };
        self.parent.insert(merge, keep);
        if let Some(moved) = self.edges.remove(&merge) {
            self.edges.entry(keep).or_default().extend(moved);
        }
        keep
    }

    pub(crate) fn union_edge(&mut self, a: K, b: K, edge_id: usize) -> K {
        let root = self.union(a, b);
        self.edges.entry(root).or_default().insert(edge_id);
        root
    }

    /// Return all equivalence classes sorted by representative, with members sorted
    /// ascending alongside the edge ids that joined each class.
    pub(crate) fn into_classes(mut self) -> Vec<(Vec<K>, BTreeSet<usize>)> {
        let keys: Vec<K> = self.parent.keys().copied().collect();
        let mut groups: BTreeMap<K, Vec<K>> = BTreeMap::new();
        for key in keys {
            let root = self.find(key);
            groups.entry(root).or_default().push(key);
        }
        groups
            .into_iter()
            .map(|(root, members)| {
                let edges = self.edges.remove(&root).unwrap_or_default();
                (members, edges)
            })
            .collect()
    }
}
