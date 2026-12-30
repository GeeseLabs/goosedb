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
mod plan_bounds;
mod slot;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::BuildHasher;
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
pub use plan_bounds::BoundLookup;
pub use plan_bounds::BoundsCache;
pub use plan_bounds::IntBound;
#[cfg(feature = "test-utils")]
pub use plan_bounds::bounds_test_counters;
pub use plan_bounds::column_bounds;
pub use plan_bounds::expr_bounds;
#[cfg(feature = "test-utils")]
pub use plan_bounds::filter_bounds_test_counters;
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
pub use slot::physical_cte_replay_slots;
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
use crate::ColumnId;
use crate::DataType;
use crate::Expr;
use crate::JoinKind;
use crate::JoinType;
use crate::LogicalPlan;
use crate::ScalarFunc;
use crate::ScalarValue;
use crate::Schema;
use crate::SortExpr;
use crate::Transformed;
use crate::WindowExpr;
use crate::WindowFunc;
use crate::domain::DomainCut;
pub use crate::domain::NumericBound;
use crate::domain::ProvenDomain;
use crate::domain::ValueDomain;
use crate::domain::ValueRange;
use crate::memo::FastMap;
use crate::memo::FastSet;
use crate::memo::physical_expr_eq;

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

/// Limits on the facts below. Dropping one only loses a proof.
const MAX_ENFORCED_PREDICATES: usize = 256;
const MAX_ENFORCED_RANGES: usize = 4096;
const MAX_ENFORCED_WORK: usize = 16 * MAX_ENFORCED_RANGES;
const MAX_ENFORCED_ALIASES: usize = 8;
const MAX_ENFORCED_DEFINITIONS: usize = 64;
const MAX_EXPANDED_NODES: usize = 256;

/// Slots from here on name input values that a definition still reads but that no output
/// column carries. Each operator renumbers them so that both join inputs stay distinct.
const HIDDEN_SLOTS: usize = 1 << 31;

fn hidden_slot(n: usize) -> Option<usize> {
    (n < HIDDEN_SLOTS - 1).then_some(HIDDEN_SLOTS + n)
}

fn slot_of(e: &Expr) -> Option<usize> {
    match e {
        Expr::Column { id, .. } => (id.0 as usize).checked_sub(1),
        _ => None,
    }
}

/// A deterministic predicate whose columns name slots (`slot + 1`), not SQL identifiers.
#[derive(Debug, Clone, Eq)]
struct SlotPredicate(Arc<Expr>);

impl PartialEq for SlotPredicate {
    fn eq(&self, other: &Self) -> bool {
        physical_expr_eq(&self.0, &other.0)
    }
}

impl std::hash::Hash for SlotPredicate {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

fn slot_column(slot: usize, dt: &DataType) -> Option<Expr> {
    let id = ColumnId(u32::try_from(slot + 1).ok()?);
    Some(crate::col_with_id(id, None, String::new(), dt.clone()))
}

impl SlotPredicate {
    fn new(e: &Expr, index: &SchemaSlotIndex<'_>) -> Option<Self> {
        Self::bind(e, index, &|i| Some(i))
    }

    fn bind(
        e: &Expr,
        index: &SchemaSlotIndex<'_>,
        slot: &dyn Fn(usize) -> Option<usize>,
    ) -> Option<Self> {
        if !e.intrinsic_properties().can_cse() {
            return None;
        }
        crate::transform_expr_up_opt(e.clone(), &mut |e| match &e {
            Expr::Column { .. } => {
                let i = index.unique_slot(&e)?;
                slot_column(slot(i)?, &index.schema().field(i).data_type).map(Transformed::yes)
            }
            Expr::OuterColumn { .. } => None,
            _ => Some(Transformed::no(e)),
        })
        .map(|e| Self::ordered(e.data))
    }

    /// Order the terms of a disjunction so that each spelling has one key.
    fn ordered(e: Expr) -> Self {
        let Expr::BinaryExpr {
            op: BinaryOp::Or,
            data_type,
            ..
        } = &e
        else {
            return Self(Arc::new(e));
        };
        let dt = data_type.clone();
        let mut terms = Vec::new();
        let mut pending = vec![e];
        while let Some(mut e) = pending.pop() {
            if let Expr::BinaryExpr {
                left,
                op: BinaryOp::Or,
                right,
                ..
            } = &mut e
            {
                pending.extend([right.take(), left.take()]);
            } else {
                terms.push((FastSet::<Expr>::default().hasher().hash_one(&e), e));
            }
        }
        terms.sort_by_key(|(hash, _)| *hash);
        terms.dedup_by(|a, b| physical_expr_eq(&a.1, &b.1));
        let or = |a: Expr, b: Expr| Expr::BinaryExpr {
            left: Box::new(a),
            op: BinaryOp::Or,
            right: Box::new(b),
            data_type: dt.clone(),
        };
        let e = terms.into_iter().map(|(_, e)| e).reduce(or);
        Self(Arc::new(e.expect("a disjunction has terms")))
    }

    /// Expand slots that carry the value of a known expression.
    fn expand(&self, definitions: &BTreeMap<usize, Self>) -> Option<Self> {
        let mut nodes = 0usize;
        let e = crate::transform_expr_up_opt((*self.0).clone(), &mut |e| {
            nodes += 1;
            if let Some(d) = slot_of(&e).and_then(|i| definitions.get(&i)) {
                d.0.any_expr(&mut |_| {
                    nodes += 1;
                    false
                });
                return (nodes <= MAX_EXPANDED_NODES).then(|| Transformed::yes((*d.0).clone()));
            }
            Some(Transformed::no(e))
        })?;
        e.transformed.then(|| Self::ordered(e.data))
    }

    fn slots_all(&self, mut keep: impl FnMut(usize) -> bool) -> bool {
        !self
            .0
            .any_expr(&mut |e| slot_of(e).is_some_and(|i| !keep(i)))
    }

    fn map_slots(&self, mut output: impl FnMut(usize) -> Option<usize>) -> Option<Self> {
        crate::transform_expr_up_opt((*self.0).clone(), &mut |e| match &e {
            Expr::Column { data_type, .. } => {
                slot_column(output(slot_of(&e)?)?, data_type).map(Transformed::yes)
            }
            _ => Some(Transformed::no(e)),
        })
        .map(|e| Self::ordered(e.data))
    }

    /// Replace the largest projected subexpressions with their output slots. The flag
    /// reports whether a later `alias` would name another copy of the same value.
    fn project(&self, outputs: &FastMap<Self, Vec<usize>>, alias: usize) -> (Option<Self>, bool) {
        let (mut complete, mut more) = (true, false);
        let e = crate::tree::transform_expr_down_infallible((*self.0).clone(), &mut |e| {
            if matches!(e, Expr::Literal(_)) {
                return Transformed::no(e);
            }
            let is_column = matches!(e, Expr::Column { .. });
            let dt = e.get_type();
            let key = Self::ordered(e);
            if let Some(slots) = outputs.get(&key)
                && let Some(column) = slot_column(slots[alias.min(slots.len() - 1)], &dt)
            {
                more |= slots.len() > alias + 1;
                return Transformed::yes(column);
            }
            complete &= !is_column;
            Transformed::no(Arc::unwrap_or_clone(key.0))
        });
        (complete.then(|| Self::ordered(e.data)), more)
    }
}

/// Restrictions that hold on every output row but that `domains` cannot carry: exact
/// fragmented domains, domains behind an expression or a grouping set, and predicates
/// over several columns. They only answer whether a filter is redundant. Deriving new
/// filters from them would repeat work `domains` already does with bounded facts.
#[derive(Default, Debug, Clone)]
pub struct EnforcedFacts {
    domains: BTreeMap<usize, Arc<ProvenDomain>>,
    predicates: FastSet<SlotPredicate>,
    /// Boolean slots computed from other slots. A filter on such a flag also enforces the
    /// expression, and restrictions on its inputs decide filters on the flag.
    definitions: BTreeMap<usize, SlotPredicate>,
}

impl EnforcedFacts {
    fn domain(&self, slot: usize) -> Option<&ProvenDomain> {
        self.domains.get(&slot).map(Arc::as_ref)
    }

    fn insert(&mut self, predicate: SlotPredicate) {
        if self.predicates.len() < MAX_ENFORCED_PREDICATES {
            self.predicates.insert(predicate);
        }
    }

    fn remap(
        &self,
        visible: impl Fn(usize) -> Option<usize>,
        hidden: impl Fn(usize) -> usize,
    ) -> Self {
        let output = |i: usize| match i.checked_sub(HIDDEN_SLOTS) {
            Some(n) => hidden_slot(hidden(n)),
            None => visible(i),
        };
        Self {
            domains: self
                .domains
                .iter()
                .filter_map(|(&i, d)| Some((output(i)?, Arc::clone(d))))
                .collect(),
            predicates: self
                .predicates
                .iter()
                .filter_map(|p| p.map_slots(&output))
                .collect(),
            definitions: self
                .definitions
                .iter()
                .filter_map(|(&i, d)| Some((output(i)?, d.map_slots(&output)?)))
                .collect(),
        }
    }
}

/// A schema whose columns resolve [`SlotPredicate`] references.
fn slot_schema(schema: &Schema) -> Schema {
    let mut schema = schema.clone();
    for (i, f) in schema.fields.iter_mut().enumerate() {
        f.id = ColumnId(u32::try_from(i + 1).unwrap_or(0));
        f.name.clear();
        f.qualifier = None;
    }
    schema
}

/// `DATE_ADD('day', n, d)` fails on overflow, so surviving values stay within the shifted range.
fn shifted_date_domain(
    expr: &Expr,
    props: &LogicalProperties,
    resolve: &impl Fn(&Expr) -> Option<usize>,
) -> Option<ProvenDomain> {
    let Expr::ScalarFunction {
        func: ScalarFunc::DateAdd,
        args,
        data_type: DataType::Date32,
    } = expr
    else {
        return None;
    };
    let [
        Expr::Literal(ScalarValue::Utf8(unit)),
        Expr::Literal(ScalarValue::Int64(days)),
        source,
    ] = args.as_slice()
    else {
        return None;
    };
    if unit != "day" {
        return None;
    }
    let slot = resolve(source)?;
    let d = props
        .enforced
        .domain(slot)
        .or_else(|| props.domain(slot))
        .filter(|d| *d.data_type() == DataType::Date32)?;
    let shift = |v: &ScalarValue| match v {
        ScalarValue::Date32(v) => {
            let day = i64::from(*v).saturating_add(*days);
            Some(day.clamp(i32::MIN.into(), i32::MAX.into()) as i32)
        }
        _ => None,
    };
    let ranges = d
        .ranges()
        .iter()
        .map(|r| match (r.start(), r.end()) {
            (DomainCut::Before(lo), DomainCut::After(hi)) => ValueRange::closed(
                ScalarValue::Date32(shift(lo)?),
                ScalarValue::Date32(shift(hi)?),
            ),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    ValueDomain::try_from_parts(DataType::Date32, ranges, d.may_be_null(), false)
        .ok()
        .map(ProvenDomain::new)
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

    /// Whether `predicate`, bound to this output's `index`, is TRUE on every output row.
    pub fn implies(&self, predicate: &Expr, index: &SchemaSlotIndex<'_>) -> bool {
        self.implies_at(predicate, index, &|i| Some(i))
    }

    /// Restate `predicate` over the inputs of the flags it reads. The caller may rewrite the
    /// result against the returned schema before asking [`Self::implies_expanded`].
    pub fn expand(&self, predicate: &Expr, index: &SchemaSlotIndex<'_>) -> Option<(Expr, Schema)> {
        if self.enforced.definitions.is_empty() {
            return None;
        }
        let p = SlotPredicate::new(predicate, index)?.expand(&self.enforced.definitions)?;
        let mut fields = BTreeMap::new();
        p.0.any_expr(&mut |e| {
            if let Expr::Column { id, data_type, .. } = e {
                fields
                    .entry(*id)
                    .or_insert_with(|| crate::Field::new("", data_type.clone(), true).with_id(*id));
            }
            false
        });
        let schema = Schema::new(fields.into_values().collect());
        Some((Arc::unwrap_or_clone(p.0), schema))
    }

    /// Like [`Self::implies`] for a predicate bound to the schema from [`Self::expand`].
    pub fn implies_expanded(&self, predicate: &Expr, schema: &Schema) -> bool {
        let slot = |i: usize| slot_of(&crate::col_ref(schema.fields.get(i)?));
        self.implies_at(predicate, &SchemaSlotIndex::new(schema), &slot)
    }

    #[stacksafe::stacksafe]
    fn implies_at(
        &self,
        predicate: &Expr,
        index: &SchemaSlotIndex<'_>,
        slot: &dyn Fn(usize) -> Option<usize>,
    ) -> bool {
        match predicate {
            Expr::Literal(ScalarValue::Boolean(true)) => return true,
            Expr::BinaryExpr {
                left,
                op: BinaryOp::And,
                right,
                ..
            } => return self.implies_at(left, index, slot) && self.implies_at(right, index, slot),
            _ => {}
        }
        if ProvenDomain::from_predicate_with_index(predicate, index)
            .is_some_and(|(i, d)| slot(i).is_some_and(|i| self.slot_within(i, &d)))
        {
            return true;
        }
        let holds = |p: &SlotPredicate| self.enforced.predicates.contains(p);
        if let Expr::BinaryExpr {
            left, op, right, ..
        } = predicate
        {
            if *op == BinaryOp::Or {
                let mut pending = vec![left.as_ref(), right.as_ref()];
                while let Some(e) = pending.pop() {
                    match e {
                        Expr::BinaryExpr {
                            left,
                            op: BinaryOp::Or,
                            right,
                            ..
                        } => pending.extend([left.as_ref(), right.as_ref()]),
                        _ if self.implies_at(e, index, slot) => return true,
                        _ => {}
                    }
                }
            }
            if *op == BinaryOp::Eq
                && let Some(a) = index.unique_slot(left).and_then(slot)
                && let Some(b) = index.unique_slot(right).and_then(slot)
                && self.equivalence_class(a).is_some_and(|c| c.contains(&b))
            {
                return true;
            }
            if !self.enforced.predicates.is_empty()
                && let Some(flipped) = op.flip_comparison()
                && SlotPredicate::bind(
                    &crate::binary((**right).clone(), flipped, (**left).clone()),
                    index,
                    slot,
                )
                .is_some_and(|p| holds(&p))
            {
                return true;
            }
        }
        !self.enforced.predicates.is_empty()
            && SlotPredicate::bind(predicate, index, slot).is_some_and(|p| holds(&p))
    }

    fn tighten_enforced(&mut self, slot: usize, d: &ProvenDomain) -> bool {
        let old = match self.enforced.domains.get(&slot) {
            Some(old) => Cow::Borrowed(old.as_ref()),
            None => Cow::Owned(self.domain_or_all(slot, d.data_type())),
        };
        let d = old.intersect(d);
        let fits = d.ranges().len() <= MAX_ENFORCED_RANGES;
        if fits {
            self.enforced.domains.insert(slot, Arc::new(d));
        }
        fits
    }

    /// Keep the conjuncts whose restriction the bounded facts above did not retain.
    fn record_enforced<'a>(
        &mut self,
        terms: impl IntoIterator<Item = (&'a Expr, Option<(usize, ProvenDomain)>)>,
        index: &SchemaSlotIndex<'_>,
    ) {
        let mut work = 0usize;
        for (term, restriction) in terms {
            if let Some((slot, d)) = restriction {
                if self.slot_within(slot, &d) {
                    continue;
                }
                let old = self.enforced.domains.get(&slot);
                work += d.ranges().len() + old.map_or(0, |d| d.ranges().len());
                if work <= MAX_ENFORCED_WORK && self.tighten_enforced(slot, &d) {
                    continue;
                }
            }
            if let Some(p) = SlotPredicate::new(term, index) {
                if !self.enforced.definitions.is_empty()
                    && let Some(expanded) = p.expand(&self.enforced.definitions)
                {
                    self.enforced.insert(expanded);
                }
                self.enforced.insert(p);
            }
        }
    }

    /// Record predicates already bound to this output's slots.
    fn absorb_enforced(&mut self, predicates: Vec<SlotPredicate>, schema: &Schema) {
        if predicates.is_empty() {
            return;
        }
        let schema = slot_schema(schema);
        let index = SchemaSlotIndex::new(&schema);
        let terms = predicates.iter().map(|p| {
            let term = p.0.as_ref();
            (term, ProvenDomain::from_predicate_with_index(term, &index))
        });
        self.record_enforced(terms, &index);
    }

    fn project_enforced(
        &self,
        out: &mut Self,
        exprs: &[Expr],
        input: &Schema,
        output: &Schema,
        resolve: &impl Fn(&Expr) -> Option<usize>,
    ) {
        let exact = std::cell::LazyCell::new(|| Self {
            domains: self
                .enforced
                .domains
                .iter()
                .map(|(&i, d)| (i, (**d).clone()))
                .collect(),
            ..Self::default()
        });
        for (i, (expr, f)) in exprs.iter().zip(&output.fields).enumerate() {
            let domain = match expr {
                Expr::Literal(_) => None,
                Expr::Column { .. } => {
                    if !self.enforced.domains.is_empty()
                        && let Some(src) = resolve(expr)
                        && input.field(src).data_type == f.data_type
                        && let Some(d) = self.enforced.domains.get(&src)
                    {
                        out.enforced.domains.insert(i, Arc::clone(d));
                    }
                    None
                }
                _ => shifted_date_domain(expr, self, resolve).or_else(|| {
                    if self.enforced.domains.is_empty() {
                        return None;
                    }
                    bounds::derive_expr_domain(expr, input, &exact, resolve).1
                }),
            };
            if let Some(d) = domain.filter(|d| *d.data_type() == f.data_type) {
                out.tighten_enforced(i, &d);
            }
        }
        let computed_flag = |expr: &Expr, f: &crate::Field| {
            f.data_type == DataType::Boolean
                && !matches!(expr, Expr::Column { .. } | Expr::Literal(_))
        };
        if self.enforced.predicates.is_empty()
            && self.enforced.definitions.is_empty()
            && !exprs
                .iter()
                .zip(&output.fields)
                .any(|(e, f)| computed_flag(e, f))
        {
            return;
        }
        let index = SchemaSlotIndex::new(input);
        let mut outputs = FastMap::<SlotPredicate, Vec<usize>>::default();
        let mut mapped = Vec::new();
        for (i, (expr, f)) in exprs.iter().zip(&output.fields).enumerate() {
            let Some(key) = SlotPredicate::new(expr, &index) else {
                continue;
            };
            if matches!(expr, Expr::Literal(_)) || key.0.get_type() != f.data_type {
                continue;
            }
            if matches!(
                expr,
                Expr::BinaryExpr {
                    op: BinaryOp::And,
                    ..
                }
            ) && self.implies(expr, &index)
            {
                mapped.extend(slot_column(i, &f.data_type).map(|e| SlotPredicate(Arc::new(e))));
            }
            outputs.entry(key).or_default().push(i);
        }
        let forwarded: FastMap<usize, usize> = outputs
            .iter()
            .filter_map(|(key, slots)| Some((slot_of(&key.0)?, slots[0])))
            .collect();
        let place = |i: usize| {
            forwarded.get(&i).copied().or_else(|| {
                hidden_slot(match i.checked_sub(HIDDEN_SLOTS) {
                    Some(n) => 2 * n + 1,
                    None => 2 * i,
                })
            })
        };
        let known = &self.enforced.definitions;
        for (i, (expr, f)) in exprs.iter().zip(&output.fields).enumerate() {
            if out.enforced.definitions.len() == MAX_ENFORCED_DEFINITIONS {
                break;
            }
            let definition = match expr {
                Expr::Column { .. } => resolve(expr).and_then(|src| known.get(&src).cloned()),
                _ if computed_flag(expr, f) => {
                    SlotPredicate::new(expr, &index).map(|d| d.expand(known).unwrap_or(d))
                }
                _ => None,
            };
            if let Some(d) = definition.and_then(|d| d.map_slots(place)) {
                out.enforced.definitions.insert(i, d);
            }
        }
        // Keep facts about dropped columns only while a definition can refer to them.
        let mut read = BTreeSet::new();
        for d in out.enforced.definitions.values() {
            d.slots_all(|i| {
                read.extend((i >= HIDDEN_SLOTS).then_some(i));
                true
            });
        }
        if !read.is_empty() {
            for &i in self.domains.keys().chain(self.enforced.domains.keys()) {
                if let Some(slot) = place(i).filter(|slot| read.contains(slot))
                    && let Some(d) = self.enforced.domain(i).or_else(|| self.domain(i))
                {
                    out.enforced.domains.insert(slot, Arc::new(d.clone()));
                }
            }
            for p in &self.enforced.predicates {
                if let Some(p) = p.map_slots(place)
                    && !p.slots_all(|i| i < HIDDEN_SLOTS)
                    && p.slots_all(|i| i < HIDDEN_SLOTS || read.contains(&i))
                {
                    out.enforced.insert(p);
                }
            }
        }
        for predicate in &self.enforced.predicates {
            for alias in 0..MAX_ENFORCED_ALIASES {
                let (p, more) = predicate.project(&outputs, alias);
                mapped.extend(p);
                if !more {
                    break;
                }
            }
        }
        out.absorb_enforced(mapped, output);
    }

    fn join_enforced(&mut self, mut left: EnforcedFacts, right: EnforcedFacts, width: usize) {
        if !left.definitions.is_empty() {
            left = left.remap(Some, |n| 2 * n);
        }
        let right = right.remap(|i| Some(i + width), |n| 2 * n + 1);
        for side in [left, right] {
            for (i, d) in side.domains {
                self.tighten_enforced(i, &d);
            }
            for p in side.predicates {
                self.enforced.insert(p);
            }
            self.enforced.definitions.extend(side.definitions);
        }
    }

    /// A key present in every grouping set always carries its input value.
    fn grouping_set_facts(keys: &Self, invariant: impl Fn(usize) -> bool) -> Self {
        let mut p = Self::default();
        for (&i, d) in keys.domains.iter().filter(|(i, _)| invariant(**i)) {
            p.enforced.domains.insert(i, Arc::new(d.clone()));
        }
        for (&i, d) in keys.enforced.domains.iter().filter(|(i, _)| invariant(**i)) {
            p.enforced.domains.insert(i, Arc::clone(d));
        }
        p.enforced.predicates = keys
            .enforced
            .predicates
            .iter()
            .filter(|p| p.slots_all(&invariant))
            .cloned()
            .collect();
        p
    }

    /// Facts common to every branch that can produce rows.
    fn union_enforced(
        inputs: &[Cow<'_, Self>],
        schema: &Schema,
    ) -> (Vec<(usize, ProvenDomain)>, Vec<SlotPredicate>) {
        let live: Vec<_> = inputs.iter().filter(|p| !p.is_contradictory()).collect();
        let mut domains = Vec::new();
        for (i, f) in schema.fields.iter().enumerate() {
            let ranges: usize = live
                .iter()
                .filter_map(|p| p.enforced.domain(i).or_else(|| p.domain(i)))
                .map(|d| d.ranges().len())
                .sum();
            if ranges > MAX_ENFORCED_RANGES
                || (ranges <= MAX_DOMAIN_RANGES
                    && !live.iter().any(|p| p.enforced.domain(i).is_some()))
            {
                continue;
            }
            let (mut parts, mut null, mut nan) = (Vec::with_capacity(ranges), false, false);
            for p in &live {
                let d = match p.enforced.domain(i) {
                    Some(d) => Cow::Borrowed(d),
                    None => Cow::Owned(p.domain_or_all(i, &f.data_type)),
                };
                parts.extend_from_slice(d.ranges());
                null |= d.may_be_null();
                nan |= d.may_be_nan();
            }
            if let Ok(d) = ValueDomain::try_from_parts(f.data_type.clone(), parts, null, nan) {
                domains.push((i, ProvenDomain::new(d)));
            }
        }
        let mut candidates = FastSet::default();
        let visible = |p: &&SlotPredicate| p.slots_all(|i| i < HIDDEN_SLOTS);
        for p in live
            .iter()
            .flat_map(|p| &p.enforced.predicates)
            .filter(visible)
        {
            if candidates.len() == MAX_ENFORCED_PREDICATES {
                break;
            }
            candidates.insert(p.clone());
        }
        if candidates.is_empty() {
            return (domains, Vec::new());
        }
        let schema = slot_schema(schema);
        let index = SchemaSlotIndex::new(&schema);
        let common = candidates
            .into_iter()
            .filter(|p| live.iter().all(|branch| branch.implies(&p.0, &index)))
            .collect();
        (domains, common)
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
        let safe = children.iter().all(|p| p.infallible);
        Self::derive_node(
            plan,
            children.into_iter().map(Cow::Owned),
            safe,
            input_schemas,
            out_schema,
        )
    }

    pub(crate) fn from_shared_children(
        plan: &LogicalPlan,
        children: &[Arc<Self>],
        input_schemas: &[&Schema],
        out_schema: Arc<Schema>,
    ) -> Self {
        let safe = children.iter().all(|p| p.infallible);
        let inputs = children.iter().map(|p| Cow::Borrowed(p.as_ref()));
        Self::derive_node(plan, inputs, safe, input_schemas, out_schema)
    }

    // Pass-through operators need independent output facts. Operators that build a
    // new result can read cached inputs directly without copying their collections.
    fn derive_node<'p>(
        plan: &LogicalPlan,
        children: impl Iterator<Item = Cow<'p, Self>>,
        children_infallible: bool,
        input_schemas: &[&Schema],
        out_schema: Arc<Schema>,
    ) -> Self {
        let safe = children_infallible && node_is_infallible(plan, input_schemas);
        let mut facts = Self::from_inputs(plan, children, input_schemas);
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

    fn from_inputs<'a, 'p>(
        plan: &'a LogicalPlan,
        mut children: impl Iterator<Item = Cow<'p, Self>>,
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
            LogicalPlan::WithCtes { .. } => {
                children.last().map(Cow::into_owned).unwrap_or_default()
            }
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
                let mut p = next().into_owned();
                p.min_rows = 0;
                p.apply_filter_predicate(predicate, &child_schema(0, input));
                p
            }
            LogicalPlan::Sort { input, exprs } => {
                let mut p = next().into_owned();
                let schema = child_schema(0, input);
                p.ordering = OrderKey::prefix(exprs, &schema);
                p
            }
            LogicalPlan::Limit { skip, fetch, .. } => {
                let mut p = next().into_owned();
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
            LogicalPlan::Aggregate {
                group_exprs,
                grouping_sets,
                default_groups,
                input,
                schema,
                ..
            } if default_groups.is_empty() => {
                let keys = next().project(group_exprs, &child_schema(0, input), schema);
                Self::grouping_set_facts(&keys, |i| {
                    i < group_exprs.len() && grouping_sets.iter().all(|s| s.keys.contains(&i))
                })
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
                    let inner = matches!(join_type, JoinType::Inner | JoinType::Cross);
                    let mut p = multiplicity::join(
                        *join_type,
                        &on,
                        residual.as_ref(),
                        (&ls, &rs),
                        schema,
                        next(),
                        next(),
                    );
                    if inner {
                        // Direct typed keys already form equivalences.
                        let keys = on.iter().filter(|(a, b)| {
                            equal_slots(a, b, &ls, &rs).is_none_or(|(a, _)| {
                                !is_substitutable_eq_type(&ls.field(a).data_type)
                            })
                        });
                        let terms: Vec<_> = keys.map(|(a, b)| a.clone().eq(b.clone())).collect();
                        if !terms.is_empty() {
                            p.record_enforced(
                                terms.iter().map(|term| (term, None)),
                                &SchemaSlotIndex::new(&ls.merge(&rs)),
                            );
                        }
                    }
                    p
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
                    let mut p = next().into_owned();
                    p.ordering.clear();
                    if asof.join_type == AsofJoinType::Inner {
                        p.min_rows = 0;
                    }
                    p
                }
            },
            LogicalPlan::Union { schema, .. } => {
                let inputs: Vec<_> = children.collect();
                let (domains, predicates) = Self::union_enforced(&inputs, schema);
                let mut p = multiplicity::union(&inputs, schema);
                for (i, d) in domains {
                    if !p.slot_within(i, &d) {
                        p.tighten_enforced(i, &d);
                    }
                }
                p.absorb_enforced(predicates, schema);
                p
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                partition_limit,
                ..
            } => {
                let mut p = next().into_owned();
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
                    functional_deps: match child {
                        Cow::Owned(p) => p.functional_deps,
                        Cow::Borrowed(p) => p.functional_deps.clone(),
                    },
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
        LogicalPlan::Values { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::WithCtes { .. }
        | LogicalPlan::Union { .. } => true,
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

#[cfg(feature = "test-utils")]
pub mod test_utils {
    use crate::properties::BinaryOp;
    use crate::properties::DataType;
    use crate::properties::Expr;
    use crate::properties::LogicalProperties;
    use crate::properties::NumericBound;
    use crate::properties::Schema;
    use crate::properties::SchemaSlotIndex;
    use crate::properties::bounds;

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
