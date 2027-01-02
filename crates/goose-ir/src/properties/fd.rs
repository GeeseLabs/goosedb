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

//! Bounded canonical functional dependencies over output column slots.
//!
//! A dependency `determinant -> dependent` holds when any two output rows that agree on
//! every slot in `determinant` under SQL `IS NOT DISTINCT FROM` (treating `NULL = NULL`)
//! also agree on every slot in `dependent` under SQL `IS NOT DISTINCT FROM`.

use std::collections::BTreeSet;
use std::collections::HashMap;

use crate::Expr;
use crate::ScalarValue;
use crate::Schema;
use crate::properties::UniqueKeySet;
use crate::properties::is_substitutable_eq_type;

/// Cap explicit functional dependencies carried per plan node to prevent quadratic blowup
/// on wide projections and joins.
pub(crate) const MAX_FUNCTIONAL_DEPS: usize = 32;

/// One canonical functional dependency `determinant -> dependent` over output slots.
///
/// Invariants:
/// - `determinant` and `dependent` are strictly sorted and deduplicated.
/// - `dependent` is non-empty and disjoint from `determinant`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionalDep {
    pub determinant: Vec<usize>,
    pub dependent: Vec<usize>,
}

/// Bounded canonical set of proven functional dependencies over output slots.
#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub struct FunctionalDepSet(Vec<FunctionalDep>);

impl FunctionalDepSet {
    pub fn iter(&self) -> impl Iterator<Item = &FunctionalDep> {
        self.0.iter()
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Record `determinant -> dependent`, normalizing order, merging identical determinants,
    /// stripping dependents already implied by an existing subset determinant, and respecting
    /// `MAX_FUNCTIONAL_DEPS`.
    pub fn insert(&mut self, mut determinant: Vec<usize>, mut dependent: Vec<usize>) {
        determinant.sort_unstable();
        determinant.dedup();
        dependent.sort_unstable();
        dependent.dedup();
        dependent.retain(|slot| determinant.binary_search(slot).is_err());
        if dependent.is_empty() {
            return;
        }
        // Remove any target already covered by an existing dependency with a subset determinant.
        for existing in &self.0 {
            if is_sorted_subset(&existing.determinant, &determinant) {
                if existing.determinant == determinant {
                    // Exact match: merge directly into existing entry.
                    let mut merged = existing.dependent.clone();
                    merged.extend(dependent);
                    merged.sort_unstable();
                    merged.dedup();
                    // Find mutable entry and update in place.
                    if let Some(entry) = self.0.iter_mut().find(|e| e.determinant == determinant) {
                        entry.dependent = merged;
                    }
                    self.prune_covered(&determinant);
                    return;
                }
                dependent.retain(|slot| existing.dependent.binary_search(slot).is_err());
                if dependent.is_empty() {
                    return;
                }
            }
        }
        if self.0.len() >= MAX_FUNCTIONAL_DEPS {
            return;
        }
        self.0.push(FunctionalDep {
            determinant: determinant.clone(),
            dependent,
        });
        self.prune_covered(&determinant);
        self.0.sort_unstable_by(|a, b| {
            a.determinant
                .len()
                .cmp(&b.determinant.len())
                .then_with(|| a.determinant.cmp(&b.determinant))
        });
    }

    fn prune_covered(&mut self, stronger_det: &[usize]) {
        let Some(covered) = self
            .0
            .iter()
            .find(|e| e.determinant == stronger_det)
            .map(|e| e.dependent.clone())
        else {
            return;
        };
        self.0.retain_mut(|entry| {
            if entry.determinant != stronger_det
                && is_sorted_subset(stronger_det, &entry.determinant)
            {
                entry
                    .dependent
                    .retain(|slot| covered.binary_search(slot).is_err());
            }
            !entry.dependent.is_empty()
        });
    }

    /// Remap slots through a partial mapping (e.g. `Project` or `CteRef` replay).
    /// A dependency survives only when every determinant slot maps to an output slot;
    /// mapped dependent slots are retained.
    pub(crate) fn remap(&self, mut position: impl FnMut(usize) -> Option<usize>) -> Self {
        let mut out = Self::default();
        for fd in &self.0 {
            let Some(det) = fd
                .determinant
                .iter()
                .copied()
                .map(&mut position)
                .collect::<Option<Vec<_>>>()
            else {
                continue;
            };
            let dep: Vec<_> = fd
                .dependent
                .iter()
                .copied()
                .filter_map(&mut position)
                .collect();
            if !dep.is_empty() {
                out.insert(det, dep);
            }
        }
        out
    }

    /// Shift every slot by `offset`, optionally filtering for a NULL-padded outer-join side.
    ///
    /// On a NULL-padded outer-join side, an FD `X -> Y` remains valid under SQL
    /// `IS NOT DISTINCT FROM` if and only if `X` is non-empty and contains at least one
    /// column guaranteed `NON-NULL` on the input side (so no matched row can share `X` with
    /// an all-NULL padded row).
    pub(crate) fn append_shifted(
        &mut self,
        other: &Self,
        offset: usize,
        nullable_side: bool,
        side_non_null: impl Fn(usize) -> bool,
    ) {
        for fd in &other.0 {
            if self.0.len() >= MAX_FUNCTIONAL_DEPS {
                break;
            }
            if nullable_side
                && (fd.determinant.is_empty()
                    || !fd.determinant.iter().copied().any(&side_non_null))
            {
                continue;
            }
            let det = fd.determinant.iter().map(|&s| s + offset).collect();
            let dep = fd.dependent.iter().map(|&s| s + offset).collect();
            self.insert(det, dep);
        }
    }

    /// Compute the attribute closure of `seed` using `constants`, `equivalences`,
    /// `self` (`functional_deps`), and optionally `unique_keys` / `max_rows <= 1`.
    pub(crate) fn closure(
        &self,
        seed: &[usize],
        constants: &HashMap<usize, ScalarValue>,
        equivalences: &[Vec<usize>],
        unique_keys: Option<&UniqueKeySet>,
        singleton_relation: bool,
        schema_len: usize,
    ) -> BTreeSet<usize> {
        let mut known: BTreeSet<usize> = seed.iter().copied().collect();
        if singleton_relation {
            known.extend(0..schema_len);
            return known;
        }
        known.extend(constants.keys().copied());
        loop {
            let before = known.len();
            for class in equivalences {
                if class.iter().any(|s| known.contains(s)) {
                    known.extend(class.iter().copied());
                }
            }
            for fd in &self.0 {
                if fd.determinant.iter().all(|s| known.contains(s)) {
                    known.extend(fd.dependent.iter().copied());
                }
            }
            if let Some(keys) = unique_keys
                && schema_len > 0
                && keys.iter().any(|k| k.iter().all(|s| known.contains(s)))
            {
                known.extend(0..schema_len);
                break;
            }
            if known.len() == before {
                break;
            }
        }
        known
    }
}

fn is_sorted_subset(sub: &[usize], sup: &[usize]) -> bool {
    sub.len() <= sup.len() && sub.iter().all(|slot| sup.binary_search(slot).is_ok())
}

/// Collect input column slots referenced by a deterministic scalar expression whose input
/// column types preserve exact representation under SQL equality (`is_substitutable_eq_type`).
/// Returns `None` if the expression is non-deterministic, references an unresolvable/ambiguous
/// column, or depends on a float/variant input column where SQL-equal values (`-0.0` vs `+0.0`)
/// can produce distinct outputs.
pub(crate) fn deterministic_expr_input_slots(
    expr: &Expr,
    input: &Schema,
    resolve: &impl Fn(&Expr) -> Option<usize>,
) -> Option<Vec<usize>> {
    if !expr.is_deterministic_scalar() {
        return None;
    }
    let mut slots = Vec::new();
    let mut valid = true;
    expr.any_expr(&mut |node| {
        if let Expr::Column { .. } = node {
            match resolve(node) {
                Some(slot) if is_substitutable_eq_type(&input.field(slot).data_type) => {
                    slots.push(slot);
                }
                _ => {
                    valid = false;
                    return true;
                }
            }
        }
        false
    });
    if !valid {
        return None;
    }
    slots.sort_unstable();
    slots.dedup();
    Some(slots)
}
