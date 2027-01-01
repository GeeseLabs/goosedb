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

//! Proven output properties. Cardinality estimates and statistics are deliberately
//! excluded: these facts may authorize changes to the rows a plan produces.

mod bounds;
mod derive;
mod enforced;
mod fd;
mod multiplicity;
mod plan_bounds;
mod slot;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

pub use bounds::ColBound;
pub use bounds::MAX_DOMAIN_RANGES;
pub use bounds::checked_integer_bound;
pub use bounds::expr_numeric_bound;
pub use bounds::expr_proven_numeric_bound;
pub use bounds::expr_supports_numeric_bound;
pub use bounds::sum_bound;
pub use bounds::widen_domain;
#[cfg(feature = "test-utils")]
pub use derive::evaluation_is_infallible;
pub use enforced::EnforcedFacts;
pub use fd::FunctionalDep;
pub use fd::FunctionalDepSet;
pub use fd::MAX_FUNCTIONAL_DEPS;
pub use plan_bounds::BoundLookup;
pub use plan_bounds::BoundsCache;
pub use plan_bounds::IntBound;
#[cfg(feature = "test-utils")]
pub use plan_bounds::bounds_test_counters;
pub use plan_bounds::column_bounds;
pub use plan_bounds::expr_bounds;
#[cfg(feature = "test-utils")]
pub use plan_bounds::filter_bounds_test_counters;
pub use plan_bounds::is_bounded_int_equality;
#[cfg(feature = "test-utils")]
pub use plan_bounds::reset_bounds_test_counters;
pub use slot::OrderKey;
pub use slot::SchemaSlotIndex;
#[cfg(feature = "test-utils")]
pub use slot::TEST_SLOT_FIELDS;
pub use slot::column_slot;
pub use slot::cte_replay_slots;
pub use slot::equal_key_slots;
pub use slot::equal_slots;
pub use slot::expression_constant;
pub use slot::is_substitutable_eq_type;
pub use slot::physical_column_slot;
pub use slot::physical_cte_replay_slots;
pub use slot::projected_slots;
pub use slot::resolved_col_ref;
pub use slot::singleton_aggregate_expr;
#[cfg(feature = "test-utils")]
use test_utils::TEST_EQUIVALENCE_PROBES;

use crate::BinaryOp;
use crate::DataType;
use crate::Expr;
use crate::ScalarValue;
use crate::Schema;
use crate::SortExpr;
pub use crate::domain::NumericBound;
use crate::domain::ProvenDomain;

/// Nonredundant positional keys proven unique within their caller's scope.
/// An empty key proves at most one row. An empty set carries no proof.
#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub struct UniqueKeySet(Vec<Vec<usize>>);

impl UniqueKeySet {
    pub fn one(key: Vec<usize>) -> Self {
        Self(vec![key])
    }

    pub fn iter(&self) -> impl Iterator<Item = &[usize]> {
        self.0.iter().map(Vec::as_slice)
    }

    pub fn unique_on(&self, slots: &[usize]) -> bool {
        self.iter().any(|key| key.iter().all(|i| slots.contains(i)))
    }

    /// Extra grouping expressions cannot merge rows already distinguished by
    /// the direct, typed output slots of a candidate key.
    pub fn unique_on_exprs(&self, exprs: &[Expr], schema: &Schema) -> bool {
        self.iter().any(|key| {
            key.iter()
                .all(|&i| exprs.iter().any(|e| column_slot(e, schema) == Some(i)))
        })
    }

    pub fn remap(&self, mut position: impl FnMut(usize) -> Option<usize>) -> Self {
        Self(
            self.iter()
                .filter_map(|key| key.iter().copied().map(&mut position).collect())
                .collect(),
        )
    }

    fn canonical(mut keys: Vec<Vec<usize>>, constants: &HashMap<usize, ScalarValue>) -> Self {
        for key in &mut keys {
            key.retain(|i| !constants.contains_key(i));
            key.sort_unstable();
            key.dedup();
        }
        keys.sort_unstable_by(|a, b| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
        let mut set = Self::default();
        for key in keys {
            if !set.unique_on(&key) {
                set.0.push(key);
                // Bound the search on wide joins.
                if set.0.len() == 16 {
                    break;
                }
            }
        }
        set
    }
}

#[derive(Default, Debug, Clone)]
pub struct LogicalProperties {
    /// The output layout in which the positional facts below were proved.
    pub schema: Option<Arc<Schema>>,
    pub min_rows: usize,
    pub max_rows: Option<usize>,
    /// All SQL expressions in this subtree are safe on an enlarged evaluation domain.
    pub infallible: bool,
    pub unique_keys: UniqueKeySet,
    /// Non-null, representation-preserving constants keyed by output slot.
    pub constants: HashMap<usize, ScalarValue>,
    /// Slots guaranteed to be non-null on every output row.
    pub non_null: BTreeSet<usize>,
    /// Proven value restrictions, keyed by output slot.
    pub domains: BTreeMap<usize, ProvenDomain>,
    /// Sorted disjoint classes of non-null, representation-preserving equalities.
    pub equivalences: Vec<Vec<usize>>,
    /// Bounded canonical functional dependencies over output slots (`X -> Y`).
    pub functional_deps: FunctionalDepSet,
    /// Longest proven leading order of direct output slots.
    pub ordering: Vec<OrderKey>,
    /// Restrictions that only prove a filter redundant. Query them through [`Self::implies`].
    pub enforced: EnforcedFacts,
}

impl LogicalProperties {
    pub fn is_non_null(&self, slot: usize) -> bool {
        self.non_null.contains(&slot)
            || self.domain(slot).is_some_and(ProvenDomain::is_non_null)
            || self.constants.contains_key(&slot)
    }

    pub fn domain(&self, slot: usize) -> Option<&ProvenDomain> {
        self.domains.get(&slot)
    }

    /// Whether every value `slot` can hold belongs to `domain`.
    pub fn slot_within(&self, slot: usize, domain: &ProvenDomain) -> bool {
        let exact = |i: &usize| {
            self.enforced
                .domains
                .get(i)
                .is_some_and(|d| d.is_subset_of(domain))
        };
        self.domain(slot).is_some_and(|d| d.is_subset_of(domain))
            || exact(&slot)
            || (self.is_non_null(slot)
                && self
                    .domain_or_all(slot, domain.data_type())
                    .is_subset_of(domain))
            || (!self.enforced.domains.is_empty()
                && self
                    .equivalence_class(slot)
                    .is_some_and(|class| class.iter().any(exact)))
    }

    pub fn equivalence_class(&self, slot: usize) -> Option<&[usize]> {
        self.equivalences
            .iter()
            .find(|c| {
                #[cfg(feature = "test-utils")]
                TEST_EQUIVALENCE_PROBES.set(TEST_EQUIVALENCE_PROBES.get() + 1);
                c.binary_search(&slot).is_ok()
            })
            .map(Vec::as_slice)
    }

    pub fn is_contradictory(&self) -> bool {
        self.max_rows == Some(0)
    }

    /// Compute the attribute closure of `seed` using an explicit output column count when
    /// `self.schema` has not yet been attached during node construction.
    pub(crate) fn fd_closure_with_width(
        &self,
        seed: &[usize],
        schema_len: usize,
    ) -> BTreeSet<usize> {
        self.functional_deps.closure(
            seed,
            &self.constants,
            &self.equivalences,
            Some(&self.unique_keys),
            self.max_rows.is_some_and(|n| n <= 1),
            schema_len,
        )
    }

    /// Compute the attribute closure of `seed` under all proven constants, equivalences,
    /// functional dependencies, and candidate unique keys.
    pub fn fd_closure(&self, seed: &[usize]) -> BTreeSet<usize> {
        let schema_len = self.schema.as_deref().map_or(0, Schema::len);
        self.fd_closure_with_width(seed, schema_len)
    }

    /// Returns true when every pair of rows agreeing on `determinant` under SQL
    /// `IS NOT DISTINCT FROM` is proven to agree on `dependent`.
    pub fn functionally_determines(&self, determinant: &[usize], dependent: usize) -> bool {
        self.fd_closure(determinant).contains(&dependent)
    }

    pub(crate) fn domain_or_all(&self, slot: usize, dt: &DataType) -> ProvenDomain {
        self.domain(slot).cloned().unwrap_or_else(|| {
            if let Some(v) = self.constants.get(&slot)
                && let Some(d) = bounds::scalar_domain(dt, std::iter::once(v))
            {
                return d;
            }
            if self.is_non_null(slot) {
                bounds::non_null_domain(dt)
            } else {
                ProvenDomain::all(dt.clone())
            }
        })
    }

    // Recording expression results never changes the number of rows.
    pub(crate) fn record_domain(&mut self, slot: usize, d: ProvenDomain) {
        let d = widen_domain(d, MAX_DOMAIN_RANGES);
        if d.is_non_null() {
            self.non_null.insert(slot);
        } else if d == ProvenDomain::all(d.data_type().clone()) {
            return;
        }
        if let Some(v) = d.singleton_literal() {
            self.constants.insert(slot, v);
        }
        self.domains.insert(slot, d);
    }

    pub(crate) fn tighten_domain(&mut self, slot: usize, d: ProvenDomain) {
        let mut d = widen_domain(d, MAX_DOMAIN_RANGES);
        if let Some(old) = self.domain(slot) {
            d = old.intersect(&d);
        } else if self.is_non_null(slot) {
            d = d.intersect(&self.domain_or_all(slot, d.data_type()));
        }
        self.record_restriction(slot, d);
    }

    fn record_restriction(&mut self, slot: usize, d: ProvenDomain) {
        if d.is_empty() {
            self.min_rows = 0;
            self.max_rows = Some(0);
            self.constants.remove(&slot);
        }
        self.record_domain(slot, d);
    }

    pub(crate) fn add_equivalence(&mut self, a: usize, b: usize, dt: &DataType) {
        let mut shared = bounds::non_null_domain(dt);
        // Float domains canonicalize signed zero and include NaN when both inputs allow it.
        if *dt != DataType::Variant {
            for i in [a, b] {
                if let Some(d) = self.domain(i) {
                    shared = widen_domain(shared.intersect(d), MAX_DOMAIN_RANGES);
                }
            }
        }
        self.tighten_domain(a, shared.clone());
        self.tighten_domain(b, shared);
        if a == b || !is_substitutable_eq_type(dt) {
            return;
        }
        let mut merged = vec![a, b];
        self.equivalences.retain(|class| {
            if class.contains(&a) || class.contains(&b) {
                merged.extend_from_slice(class);
                false
            } else {
                true
            }
        });
        merged.sort_unstable();
        merged.dedup();
        self.equivalences.push(merged);
        self.equivalences.sort_unstable_by_key(|c| c[0]);
    }

    // Intersect each class once after all conjuncts or join keys have been added.
    pub(crate) fn propagate_equivalences(&mut self) {
        let classes = std::mem::take(&mut self.equivalences);
        for class in &classes {
            let domain = class
                .iter()
                .filter_map(|i| self.domains.get(i).cloned())
                .reduce(|a, b| widen_domain(a.intersect(&b), MAX_DOMAIN_RANGES));
            if let Some(d) = domain {
                for &slot in class {
                    self.record_restriction(slot, d.clone());
                }
            }
        }
        self.equivalences = classes;
        let keys = std::mem::take(&mut self.unique_keys);
        self.set_candidate_keys(keys.0);
    }

    pub fn apply_filter_predicate(&mut self, predicate: &Expr, schema: &Schema) {
        self.apply_filter_predicate_with_index(predicate, &SchemaSlotIndex::new(schema));
    }

    fn apply_filter_predicate_with_index(&mut self, predicate: &Expr, index: &SchemaSlotIndex<'_>) {
        let schema = index.schema();
        let direct = |e: &Expr| index.unique_slot(e);
        let mut terms = Vec::new();
        for term in crate::split_conjunction_ref(predicate) {
            // Singleton comparisons also populate constants through record_domain.
            let restriction = ProvenDomain::from_predicate_with_index(term, index);
            if let Some((i, d)) = &restriction {
                self.tighten_domain(*i, d.clone());
            } else if let Expr::BinaryExpr {
                left,
                op: BinaryOp::Eq,
                right,
                ..
            } = term
                && let (Some(a), Some(b)) = (direct(left), direct(right))
                && schema.field(a).data_type == schema.field(b).data_type
            {
                let dt = &schema.field(a).data_type;
                self.add_equivalence(a, b, dt);
                if is_substitutable_eq_type(dt) {
                    continue;
                }
            }
            terms.push((term, restriction));
        }
        self.propagate_equivalences();
        self.record_enforced(terms, index);
    }

    pub(crate) fn project(&self, exprs: &[Expr], input: &Schema, output: &Schema) -> Self {
        let mut p = Self {
            min_rows: self.min_rows,
            max_rows: self.max_rows,
            ..Self::default()
        };
        let resolve = slot::projection_resolver(input, exprs.len());
        let representatives: HashMap<_, _> = self
            .equivalences
            .iter()
            .flat_map(|class| class.iter().map(|&i| (i, class[0])))
            .collect();
        #[cfg(feature = "test-utils")]
        TEST_EQUIVALENCE_PROBES.set(TEST_EQUIVALENCE_PROBES.get() + representatives.len());
        let mut classes = BTreeMap::<usize, Vec<usize>>::new();
        let mut first_output_slot = vec![None; input.len()];
        let mut computed_exprs: Vec<(usize, &Expr)> = Vec::new();
        for (i, (expr, f)) in exprs.iter().zip(&output.fields).enumerate() {
            if let Some(v) = slot::resolved_constant(expr, input, &self.constants, &resolve)
                && f.data_type == v.data_type()
            {
                p.constants.insert(i, v.clone());
            }
            let (nn, domain) = bounds::derive_expr_domain(expr, input, self, &resolve);
            if let Some(d) = domain.filter(|d| d.data_type() == &f.data_type) {
                p.record_domain(i, d);
            }
            let inner = expr;
            let direct_src = if matches!(inner, Expr::Column { .. }) {
                resolve(inner)
            } else {
                if !matches!(inner, Expr::Literal(_)) && computed_exprs.len() < MAX_FUNCTIONAL_DEPS
                {
                    computed_exprs.push((i, inner));
                }
                None
            };
            if let Some(src) = direct_src
                && input.field(src).data_type == f.data_type
            {
                if let Some(first) = first_output_slot[src] {
                    if p.functional_deps.len() < MAX_FUNCTIONAL_DEPS {
                        p.functional_deps.insert(vec![first], vec![i]);
                        p.functional_deps.insert(vec![i], vec![first]);
                    }
                } else {
                    first_output_slot[src] = Some(i);
                }
            }
            if nn {
                p.non_null.insert(i);
                if is_substitutable_eq_type(&f.data_type)
                    && let Some(src) = direct_src
                    && input.field(src).data_type == f.data_type
                {
                    #[cfg(feature = "test-utils")]
                    TEST_EQUIVALENCE_PROBES.set(TEST_EQUIVALENCE_PROBES.get() + 1);
                    let key = representatives.get(&src).copied().unwrap_or(src);
                    classes.entry(key).or_default().push(i);
                }
            }
        }
        p.equivalences = classes.into_values().filter(|c| c.len() > 1).collect();
        p.equivalences.sort_unstable_by_key(|c| c[0]);
        if !self.functional_deps.is_empty() {
            let remapped = self
                .functional_deps
                .remap(|src| first_output_slot.get(src).copied().flatten());
            for fd in remapped.iter() {
                p.functional_deps
                    .insert(fd.determinant.clone(), fd.dependent.clone());
            }
        }
        for (out_idx, expr) in computed_exprs {
            if p.functional_deps.len() >= MAX_FUNCTIONAL_DEPS {
                break;
            }
            if let Some(in_slots) = fd::deterministic_expr_input_slots(expr, input, &resolve)
                && let Some(out_det) = in_slots
                    .into_iter()
                    .map(|src| first_output_slot.get(src).copied().flatten())
                    .collect::<Option<Vec<_>>>()
            {
                p.functional_deps.insert(out_det, vec![out_idx]);
            }
        }
        self.project_enforced(&mut p, exprs, input, output, &resolve);
        p
    }

    /// Materialized streams can interleave, and a differing consumer layout
    /// is projected from the producer before any consumer predicate runs.
    pub fn for_cte_consumer(&self, consumer: &Schema) -> Self {
        if let Some(producer) = self.schema.as_deref()
            && producer == consumer
        {
            let mut p = self.clone();
            // Field equality ignores qualifiers. Downstream expressions still
            // bind against the consumer's qualifiers after positional replay.
            if producer
                .fields
                .iter()
                .zip(&consumer.fields)
                .any(|(a, b)| a.qualifier != b.qualifier)
            {
                p.schema = Some(Arc::new(consumer.clone()));
            }
            p.ordering.clear();
            return p;
        }
        let mut p = Self {
            schema: Some(Arc::new(consumer.clone())),
            min_rows: self.min_rows,
            max_rows: self.max_rows,
            ..Self::default()
        };
        let Some(producer) = self.schema.as_deref() else {
            return p;
        };
        let mut outputs = vec![None; producer.len()];
        p.infallible = self.infallible;
        for (out, source) in cte_replay_slots(producer, consumer).into_iter().enumerate() {
            let Some(i) = source else {
                p.infallible = false;
                continue;
            };
            outputs[i] = Some(out);
            if let Some(v) = self.constants.get(&i) {
                p.constants.insert(out, v.clone());
            }
            if self.non_null.contains(&i) {
                p.non_null.insert(out);
            }
            if let Some(d) = self.domain(i) {
                p.domains.insert(out, d.clone());
            }
        }
        let output = |i| outputs[i];
        p.unique_keys = self.unique_keys.remap(output);
        p.functional_deps = self.functional_deps.remap(output);
        p.enforced = self.enforced.remap(output, |n| n);
        for class in &self.equivalences {
            let mut mapped: Vec<_> = class.iter().copied().filter_map(output).collect();
            if mapped.len() > 1 {
                mapped.sort_unstable();
                p.equivalences.push(mapped);
            }
        }
        p.equivalences.sort_unstable_by_key(|c| c[0]);
        p
    }

    pub(crate) fn limit(&mut self, skip: usize, fetch: Option<usize>) {
        self.min_rows = self
            .min_rows
            .saturating_sub(skip)
            .min(fetch.unwrap_or(usize::MAX));
        let available = self.max_rows.map(|n| n.saturating_sub(skip));
        self.max_rows = match (available, fetch) {
            (Some(a), Some(b)) => Some(a.min(b)),
            _ => available.or(fetch),
        };
    }

    pub fn candidate_keys(&self) -> impl Iterator<Item = &[usize]> {
        self.unique_keys.iter()
    }

    pub(crate) fn set_candidate_keys(&mut self, mut keys: Vec<Vec<usize>>) {
        if !self.functional_deps.is_empty() || !self.equivalences.is_empty() {
            for key in &mut keys {
                key.retain(|i| !self.constants.contains_key(i));
                key.sort_unstable();
                key.dedup();
                if key.len() <= 1 {
                    continue;
                }
                let mut idx = key.len();
                while idx > 0 && key.len() > 1 {
                    idx -= 1;
                    let candidate = key[idx];
                    let without: Vec<usize> = key
                        .iter()
                        .copied()
                        .filter(|&slot| slot != candidate)
                        .collect();
                    if self
                        .functional_deps
                        .closure(
                            &without,
                            &self.constants,
                            &self.equivalences,
                            None,
                            false,
                            0,
                        )
                        .contains(&candidate)
                    {
                        key.remove(idx);
                    }
                }
            }
        }
        self.unique_keys = UniqueKeySet::canonical(keys, &self.constants);
    }

    pub fn unique_on(&self, slots: &[usize]) -> bool {
        if self.max_rows.is_some_and(|n| n <= 1) || self.unique_keys.unique_on(slots) {
            return true;
        }
        if self.unique_keys.0.is_empty()
            || (self.constants.is_empty()
                && self.equivalences.is_empty()
                && self.functional_deps.is_empty())
        {
            return false;
        }
        let closed = self.functional_deps.closure(
            slots,
            &self.constants,
            &self.equivalences,
            None,
            false,
            0,
        );
        self.unique_keys
            .iter()
            .any(|key| key.iter().all(|slot| closed.contains(slot)))
    }

    pub fn ordered_on(&self, keys: &[SortExpr], schema: &Schema) -> bool {
        let mut ordered = self
            .ordering
            .iter()
            .filter(|k| !self.constants.contains_key(&k.slot));
        !keys.is_empty()
            && keys.iter().all(|e| {
                OrderKey::resolve(e, schema).is_some_and(|k| {
                    self.constants.contains_key(&k.slot) || ordered.next() == Some(&k)
                })
            })
    }
}

#[cfg(feature = "test-utils")]
pub mod test_utils {
    use crate::properties::BinaryOp;
    use crate::properties::DataType;
    use crate::properties::Expr;
    use crate::properties::LogicalProperties;
    use crate::properties::NumericBound;
    use crate::properties::Schema;
    use crate::properties::bounds;

    std::thread_local! {
        pub static TEST_EQUIVALENCE_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_DERIVE_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    pub fn project(
        props: &LogicalProperties,
        exprs: &[Expr],
        input: &Schema,
        output: &Schema,
    ) -> LogicalProperties {
        props.project(exprs, input, output)
    }

    pub fn integer_arithmetic_bound(
        a: (i128, i128),
        op: BinaryOp,
        b: (i128, i128),
        ty: &DataType,
    ) -> Option<NumericBound> {
        bounds::integer_arithmetic_bound(a, op, b, ty)
    }
}
