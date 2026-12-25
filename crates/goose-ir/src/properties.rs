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
mod fd;
mod multiplicity;
mod slot;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

pub use bounds::ColBound;
pub use bounds::MAX_DOMAIN_RANGES;
pub use bounds::checked_integer_bound;
pub use bounds::expr_numeric_bound;
pub use bounds::expr_proven_numeric_bound;
pub use bounds::expr_supports_numeric_bound;
pub use bounds::sum_bound;
pub use bounds::widen_domain;
pub use fd::FunctionalDep;
pub use fd::FunctionalDepSet;
pub use fd::MAX_FUNCTIONAL_DEPS;
pub use slot::OrderKey;
pub use slot::SchemaSlotIndex;
#[cfg(any(feature = "test-utils", debug_assertions))]
pub use slot::TEST_SLOT_FIELDS;
pub use slot::column_slot;
pub use slot::cte_replay_slots;
pub use slot::equal_key_slots;
pub use slot::equal_slots;
pub use slot::expression_constant;
pub use slot::is_substitutable_eq_type;
pub use slot::projected_slots;
pub use slot::resolved_col_ref;
pub use slot::singleton_aggregate_expr;
#[cfg(feature = "test-utils")]
use test_utils::TEST_DERIVE_NODES;
#[cfg(feature = "test-utils")]
use test_utils::TEST_EQUIVALENCE_PROBES;

use crate::AggFunc;
use crate::AsofJoinType;
use crate::BinaryOp;
use crate::DataType;
use crate::Expr;
use crate::IrError;
use crate::JoinKind;
use crate::JoinType;
use crate::LogicalPlan;
use crate::ScalarValue;
use crate::Schema;
use crate::SortExpr;
use crate::Transformed;
use crate::WindowExpr;
use crate::WindowFunc;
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
    pub(super) fn fd_closure_with_width(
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

    fn domain_or_all(&self, slot: usize, dt: &DataType) -> ProvenDomain {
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
    fn record_domain(&mut self, slot: usize, d: ProvenDomain) {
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

    fn tighten_domain(&mut self, slot: usize, d: ProvenDomain) {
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

    fn add_equivalence(&mut self, a: usize, b: usize, dt: &DataType) {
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
    fn propagate_equivalences(&mut self) {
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
        for term in crate::split_conjunction(predicate.clone()) {
            let term = &term;
            // Singleton comparisons also populate constants through record_domain.
            if let Some((i, d)) = ProvenDomain::from_predicate_with_index(term, index) {
                self.tighten_domain(i, d);
            } else if let Expr::BinaryExpr {
                left,
                op: BinaryOp::Eq,
                right,
                ..
            } = term
            {
                if let (Some(a), Some(b)) = (direct(left), direct(right))
                    && schema.field(a).data_type == schema.field(b).data_type
                {
                    self.add_equivalence(a, b, &schema.field(a).data_type);
                }
            } else if let Expr::IsNotNull(inner) = term
                && let Some(i) = direct(inner)
            {
                self.tighten_domain(i, bounds::non_null_domain(&schema.field(i).data_type));
            }
        }
        self.propagate_equivalences();
    }

    fn project(&self, exprs: &[Expr], input: &Schema, output: &Schema) -> Self {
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

    pub fn derive(plan: &LogicalPlan) -> Self {
        Self::derive_in(
            plan,
            &HashMap::new(),
            &mut HashMap::new(),
            &mut HashMap::new(),
            &mut HashSet::new(),
            0,
        )
    }

    #[cfg(feature = "test-utils")]
    pub fn with_ctes(plan: &LogicalPlan, ctes: &HashMap<u64, LogicalPlan>) -> Self {
        Self::derive_in(
            plan,
            ctes,
            &mut HashMap::new(),
            &mut HashMap::new(),
            &mut HashSet::new(),
            0,
        )
    }

    pub fn in_scope(plan: &LogicalPlan, scope: &HashMap<u64, Self>) -> Self {
        Self::derive_in(
            plan,
            &HashMap::new(),
            &mut scope.clone(),
            &mut HashMap::new(),
            &mut HashSet::new(),
            0,
        )
    }

    pub fn in_scope_mut(plan: &LogicalPlan, scope: &mut HashMap<u64, Self>) -> Self {
        Self::derive_in(
            plan,
            &HashMap::new(),
            scope,
            &mut HashMap::new(),
            &mut HashSet::new(),
            0,
        )
    }

    #[stacksafe::stacksafe]
    fn derive_in(
        plan: &LogicalPlan,
        ctes: &HashMap<u64, LogicalPlan>,
        scoped: &mut HashMap<u64, Self>,
        cte_cache: &mut HashMap<u64, Self>,
        visiting: &mut HashSet<u64>,
        shadow_depth: usize,
    ) -> Self {
        #[cfg(feature = "test-utils")]
        TEST_DERIVE_NODES.set(TEST_DERIVE_NODES.get() + 1);
        match plan {
            LogicalPlan::CteRef { id, schema } => {
                if let Some(p) = scoped.get(id) {
                    return p.for_cte_consumer(schema);
                }
                if shadow_depth == 0
                    && let Some(p) = cte_cache.get(id)
                {
                    return p.for_cte_consumer(schema);
                }
                if visiting.contains(id) {
                    // Unknown for recursive references, including malformed cyclic IR.
                    return Self::default().for_cte_consumer(schema);
                }
                let p = if let Some(def) = ctes.get(id) {
                    visiting.insert(*id);
                    let p = Self::derive_in(def, ctes, scoped, cte_cache, visiting, shadow_depth);
                    visiting.remove(id);
                    if shadow_depth == 0 {
                        cte_cache.insert(*id, p.clone());
                    }
                    p
                } else {
                    Self::default()
                };
                p.for_cte_consumer(schema)
            }
            LogicalPlan::WithCtes { ctes: defs, body } => {
                let mut restore = Vec::with_capacity(defs.len());
                let mut safe = true;
                let inner_shadow = shadow_depth + 1;
                for def in defs {
                    restore.push((def.id, scoped.insert(def.id, Self::default())));
                    let p =
                        Self::derive_in(&def.plan, ctes, scoped, cte_cache, visiting, inner_shadow);
                    safe &= p.infallible;
                    scoped.insert(def.id, p);
                }
                let mut p = Self::derive_in(body, ctes, scoped, cte_cache, visiting, inner_shadow);
                p.infallible &= safe;
                for (id, previous) in restore.into_iter().rev() {
                    if let Some(previous) = previous {
                        scoped.insert(id, previous);
                    } else {
                        scoped.remove(&id);
                    }
                }
                p
            }
            _ => Self::from_children(
                plan,
                plan.children()
                    .into_iter()
                    .map(|child| {
                        Self::derive_in(child, ctes, scoped, cte_cache, visiting, shadow_depth)
                    })
                    .collect(),
            ),
        }
    }

    /// Derive one node using facts in child order. CTE references are resolved by the caller.
    pub fn from_children(plan: &LogicalPlan, children: Vec<Self>) -> Self {
        let schemas: Vec<_> = children.iter().map_while(|p| p.schema.clone()).collect();
        let refs: Vec<_> = schemas.iter().map(Arc::as_ref).collect();
        Self::from_children_with_schemas(plan, children, &refs)
    }

    /// Derive one node using precomputed child schemas and a precomputed output `Arc<Schema>`,
    /// avoiding any redundant `plan.schema()` / `TableScanSpec::projected_schema()` allocation.
    pub fn from_children_with_output_schema(
        plan: &LogicalPlan,
        children: Vec<Self>,
        input_schemas: &[&Schema],
        out_schema: Arc<Schema>,
    ) -> Self {
        let safe = children.iter().all(|p| p.infallible) && node_is_infallible(plan, input_schemas);
        let mut facts = Self::from_inputs(plan, children.into_iter(), input_schemas);
        facts.schema = Some(out_schema);
        facts.infallible = safe;
        facts
    }

    /// Derive one node using precomputed child schemas so pass-through nodes (`Sort`, `Filter`,
    /// `Distinct`) never recursively walk down to a leaf to recompute `input.schema()`.
    pub fn from_children_with_schemas(
        plan: &LogicalPlan,
        children: Vec<Self>,
        input_schemas: &[&Schema],
    ) -> Self {
        let schema = output_schema(
            plan,
            children.last().and_then(|p| p.schema.as_ref()),
            input_schemas.first().copied(),
        );
        Self::from_children_with_output_schema(plan, children, input_schemas, schema)
    }

    fn from_inputs<'a>(
        plan: &'a LogicalPlan,
        mut children: impl Iterator<Item = Self>,
        input_schemas: &[&'a Schema],
    ) -> Self {
        let mut next = || children.next().expect("logical input facts");
        let child_schema = |idx: usize, fallback: &'a LogicalPlan| -> Cow<'a, Schema> {
            match input_schemas.get(idx).copied() {
                Some(s) => Cow::Borrowed(s),
                None => fallback.schema_ref(),
            }
        };
        let exact = |rows| Self {
            min_rows: rows,
            max_rows: Some(rows),
            ..Self::default()
        };
        match plan {
            LogicalPlan::Values { rows, schema } => {
                let mut p = exact(rows.len());
                if rows.is_empty() {
                    for (i, f) in schema.fields.iter().enumerate() {
                        p.record_domain(i, ProvenDomain::empty(f.data_type.clone()));
                    }
                } else if rows.iter().all(|r| r.len() == schema.fields.len()) {
                    for (i, f) in schema.fields.iter().enumerate() {
                        if let Some(d) =
                            bounds::scalar_domain(&f.data_type, rows.iter().map(|r| &r[i]))
                        {
                            p.record_domain(i, d);
                        }
                    }
                }
                p
            }
            // Scan limits, advisory filters, and inferred schema nullability are not
            // guaranteed enforced constraints; enforcing Filter nodes prove predicates.
            LogicalPlan::TableScan(_) | LogicalPlan::CteRef { .. } => Self::default(),
            LogicalPlan::WithCtes { .. } => children.last().unwrap_or_default(),
            LogicalPlan::Project {
                input,
                exprs,
                schema: output,
            } => {
                let child = next();
                let schema = child_schema(0, input);
                let mut p = child.project(exprs, &schema, output);
                let mut output_slot = projected_slots(exprs, &schema, output);
                p.set_candidate_keys(child.unique_keys.remap(&mut output_slot).0);
                p.ordering = OrderKey::remap(&child.ordering, output_slot);
                p
            }
            LogicalPlan::Filter { input, predicate } => {
                let mut p = next();
                p.min_rows = 0;
                p.apply_filter_predicate(predicate, &child_schema(0, input));
                p
            }
            LogicalPlan::Sort { input, exprs } => {
                let mut p = next();
                let schema = child_schema(0, input);
                p.ordering = OrderKey::prefix(exprs, &schema);
                p
            }
            LogicalPlan::Limit { skip, fetch, .. } => {
                let mut p = next();
                p.limit(*skip, *fetch);
                p
            }
            LogicalPlan::Aggregate {
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                input,
                schema,
            } if default_groups.is_empty() && grouping_sets.is_empty() => {
                let child = next();
                let input = child_schema(0, input);
                let mut p = if group_exprs.is_empty() {
                    exact(1)
                } else {
                    let mut p = child.project(group_exprs, &input, schema);
                    p.min_rows = p.min_rows.min(1);
                    p.set_candidate_keys(vec![(0..group_exprs.len()).collect()]);
                    if !aggr_exprs.is_empty() {
                        let key_det = p
                            .unique_keys
                            .iter()
                            .next()
                            .map(<[usize]>::to_vec)
                            .unwrap_or_else(|| (0..group_exprs.len()).collect());
                        p.functional_deps
                            .insert(key_det, (group_exprs.len()..schema.len()).collect());
                    }
                    p
                };
                for (i, e) in aggr_exprs.iter().enumerate() {
                    let slot = group_exprs.len() + i;
                    let Some(field) = schema.fields.get(slot) else {
                        continue;
                    };
                    let dt = &field.data_type;
                    let Expr::Aggregate {
                        func, args, filter, ..
                    } = e
                    else {
                        continue;
                    };
                    match (func, args.as_slice()) {
                        (AggFunc::Count, _) if *dt == DataType::Int64 => {
                            p.record_domain(slot, bounds::count_domain(0, child.max_rows));
                        }
                        (AggFunc::Min | AggFunc::Max | AggFunc::AnyValue, [arg]) => {
                            let (nn, d) = bounds::derive_expr_domain(arg, &input, &child, &|e| {
                                column_slot(e, &input)
                            });
                            let nullable = (group_exprs.is_empty() && child.min_rows == 0)
                                || !nn
                                || filter.is_some();
                            if !nullable {
                                p.non_null.insert(slot);
                            }
                            if (!group_exprs.is_empty() || child.min_rows > 0)
                                && filter.is_none()
                                && let Some(v) = expression_constant(arg, &input, &child.constants)
                                && *dt == v.data_type()
                            {
                                p.constants.insert(slot, v.clone());
                                p.non_null.insert(slot);
                            }
                            if let Some(d) = d.filter(|d| d.data_type() == dt) {
                                p.record_domain(
                                    slot,
                                    if nullable {
                                        bounds::nullable_domain(&d)
                                    } else {
                                        d
                                    },
                                );
                            }
                        }
                        _ => {}
                    }
                }
                p
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                schema,
            } => match kind {
                JoinKind::Regular(join_type) => {
                    let ls = child_schema(0, left);
                    let rs = child_schema(1, right);
                    let (on, residual) =
                        crate::plan::split_join_condition(condition.as_ref(), &ls, &rs);
                    multiplicity::join(
                        *join_type,
                        &on,
                        residual.as_ref(),
                        (&ls, &rs),
                        schema,
                        next(),
                        next(),
                    )
                }
                JoinKind::MarkIn(_) => {
                    let ls = child_schema(0, left);
                    let rs = child_schema(1, right);
                    let (on, residual) =
                        crate::plan::split_join_condition(condition.as_ref(), &ls, &rs);
                    multiplicity::join(
                        JoinType::LeftMarkIn,
                        &on,
                        residual.as_ref(),
                        (&ls, &rs),
                        schema,
                        next(),
                        next(),
                    )
                }
                JoinKind::Asof(asof) => {
                    let mut p = next();
                    p.ordering.clear();
                    if asof.join_type == AsofJoinType::Inner {
                        p.min_rows = 0;
                    }
                    p
                }
            },
            LogicalPlan::Union { schema, .. } => multiplicity::union(children, schema),
            LogicalPlan::Window {
                input,
                window_exprs,
                partition_limit,
                ..
            } => {
                let mut p = next();
                p.ordering.clear();
                let start = child_schema(0, input).len();
                let prefix = WindowExpr::prefix_function(window_exprs);
                for (i, w) in window_exprs.iter().enumerate() {
                    if w.func.is_rank() {
                        // A prefix that retains peers may include more rows than the limit.
                        let mut upper = p.max_rows;
                        if prefix == Some(w.func)
                            && let Some(n) = *partition_limit
                        {
                            upper = Some(upper.unwrap_or(n).min(n));
                        }
                        p.record_domain(start + i, bounds::count_domain(1, upper));
                    } else if w.func == WindowFunc::Count {
                        p.record_domain(start + i, bounds::count_domain(0, p.max_rows));
                    }
                }
                if partition_limit == &Some(0) {
                    p.limit(0, Some(0));
                } else if partition_limit.is_some() {
                    p.min_rows = p.min_rows.min(1);
                }
                p
            }
            LogicalPlan::Unnest { .. } => {
                let child = next();
                let empty = child.is_contradictory();
                let mut p = Self {
                    functional_deps: child.functional_deps,
                    ..Self::default()
                };
                if empty {
                    p.max_rows = Some(0);
                }
                p
            }
            _ => Self::default(),
        }
    }

    fn limit(&mut self, skip: usize, fetch: Option<usize>) {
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

    fn set_candidate_keys(&mut self, mut keys: Vec<Vec<usize>>) {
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
        self.max_rows.is_some_and(|n| n <= 1) || self.unique_keys.unique_on(slots)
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

/// Transform nodes bottom up using proven properties of their inputs. The rewrite must
/// preserve the original result schema, multiplicities and values.
pub fn rewrite_with_properties(
    plan: LogicalPlan,
    rewrite: &mut impl FnMut(
        LogicalPlan,
        &[LogicalProperties],
    ) -> Result<Transformed<LogicalPlan>, IrError>,
) -> Result<Transformed<LogicalPlan>, IrError> {
    #[stacksafe::stacksafe]
    fn visit(
        plan: LogicalPlan,
        scope: &HashMap<u64, LogicalProperties>,
        rewrite: &mut impl FnMut(
            LogicalPlan,
            &[LogicalProperties],
        ) -> Result<Transformed<LogicalPlan>, IrError>,
    ) -> Result<(Transformed<LogicalPlan>, LogicalProperties), IrError> {
        let mut inputs = Vec::new();
        let mut local = if let LogicalPlan::WithCtes { ctes, .. } = &plan {
            Some((
                ctes.iter().map(|c| c.id).collect::<Vec<_>>().into_iter(),
                scope.clone(),
            ))
        } else {
            None
        };
        let children = crate::map_plan_children(plan, |child| {
            let id = local.as_mut().and_then(|(ids, local)| {
                let id = ids.next()?;
                local.remove(&id);
                Some(id)
            });
            let (changed, facts) = visit(
                child,
                local.as_ref().map_or(scope, |(_, scoped)| scoped),
                rewrite,
            )?;
            if let Some((id, (_, local))) = id.zip(local.as_mut()) {
                local.insert(id, facts.clone());
            }
            inputs.push(facts);
            Ok(changed)
        })?;
        let facts = if let LogicalPlan::CteRef { id, schema } = &children.data {
            scope
                .get(id)
                .unwrap_or(&LogicalProperties::default())
                .for_cte_consumer(schema)
        } else {
            LogicalProperties::from_children(&children.data, inputs.clone())
        };
        let mut result = rewrite(children.data, &inputs)?;
        result.transformed |= children.transformed;
        Ok((result, facts))
    }
    visit(plan, &HashMap::new(), rewrite).map(|(plan, _)| plan)
}

/// SQL expression errors are observable when a rewrite changes an evaluation domain.
#[cfg(feature = "test-utils")]
pub fn evaluation_is_infallible(plan: &LogicalPlan, ctes: &HashMap<u64, LogicalPlan>) -> bool {
    LogicalProperties::with_ctes(plan, ctes).infallible
}

fn output_schema<S: Clone + From<Schema>>(
    plan: &LogicalPlan,
    last: Option<&S>,
    input: Option<&Schema>,
) -> S {
    match plan {
        LogicalPlan::Filter { .. }
        | LogicalPlan::Sort { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::WithCtes { .. } => last.cloned().unwrap_or_else(|| plan.schema().into()),
        LogicalPlan::Unnest { fields, .. } if let Some(input) = input => {
            let mut schema = input.clone();
            schema.fields.extend(fields.iter().cloned());
            schema.into()
        }
        _ => plan.schema().into(),
    }
}

fn node_is_infallible(plan: &LogicalPlan, input_schemas: &[&Schema]) -> bool {
    match plan {
        LogicalPlan::TableScan(s) => s.filters.iter().all(Expr::is_infallible),
        LogicalPlan::Values { .. } | LogicalPlan::Limit { .. } | LogicalPlan::WithCtes { .. } => {
            true
        }
        LogicalPlan::Filter { predicate, .. } => predicate.is_infallible(),
        LogicalPlan::Project { exprs, .. } => exprs.iter().all(Expr::is_infallible),
        LogicalPlan::Sort { exprs, .. } => exprs.iter().all(|s| s.expr.is_infallible()),
        LogicalPlan::Join {
            left,
            right,
            condition,
            kind: JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            ..
        } => {
            if condition.is_none() {
                return true;
            }
            let ls = match input_schemas.first().copied() {
                Some(s) => Cow::Borrowed(s),
                None => left.schema_ref(),
            };
            let rs = match input_schemas.get(1).copied() {
                Some(s) => Cow::Borrowed(s),
                None => right.schema_ref(),
            };
            let (on, filter) = crate::plan::split_join_condition(condition.as_ref(), &ls, &rs);
            on.iter().all(|(a, b)| {
                a.is_infallible()
                    && b.is_infallible()
                    && a.data_type(&ls)
                        .is_ok_and(|ty| b.data_type(&rs).ok().as_ref() == Some(&ty))
            }) && filter.as_ref().is_none_or(Expr::is_infallible)
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
        } => {
            let agg_infallible = |e: &Expr| match e {
                Expr::Aggregate {
                    func:
                        AggFunc::Count
                        | AggFunc::Min
                        | AggFunc::Max
                        | AggFunc::AnyValue
                        | AggFunc::BoolAnd
                        | AggFunc::BoolOr,
                    args,
                    filter,
                    order_by,
                    ..
                } => {
                    order_by.is_empty()
                        && args.iter().all(Expr::is_infallible)
                        && filter.as_deref().is_none_or(Expr::is_infallible)
                }
                _ => false,
            };
            if !default_groups.is_empty()
                || !aggr_exprs.iter().all(agg_infallible)
                || !group_exprs.iter().all(Expr::is_infallible)
            {
                return false;
            }
            let source = match input_schemas.first().copied() {
                Some(s) => Cow::Borrowed(s),
                None => input.schema_ref(),
            };
            crate::plan::validate_default_groups_with_sets(
                default_groups,
                group_exprs,
                grouping_sets,
                &source,
                schema,
            )
            .is_ok()
        }
        _ => false,
    }
}

#[doc(hidden)]
#[cfg(feature = "test-utils")]
pub mod test_utils {
    use super::BinaryOp;
    use super::DataType;
    use super::Expr;
    use super::LogicalProperties;
    use super::NumericBound;
    use super::Schema;
    use super::SchemaSlotIndex;
    use super::bounds;

    std::thread_local! {
        pub static TEST_EQUIVALENCE_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_DERIVE_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    pub fn index_sizes(index: &SchemaSlotIndex<'_>) -> (usize, usize) {
        let names = index.name_index();
        (names.by_name.len(), names.by_qualified.len())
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
