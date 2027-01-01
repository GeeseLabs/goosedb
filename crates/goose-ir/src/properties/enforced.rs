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

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::hash::BuildHasher;
use std::sync::Arc;

use crate::BinaryOp;
use crate::ColumnId;
use crate::DataType;
use crate::Expr;
use crate::ScalarFunc;
use crate::ScalarValue;
use crate::Schema;
use crate::Transformed;
use crate::domain::DomainCut;
use crate::domain::ProvenDomain;
use crate::domain::ValueDomain;
use crate::domain::ValueRange;
use crate::memo::FastMap;
use crate::memo::FastSet;
use crate::memo::physical_expr_eq;
use crate::properties::LogicalProperties;
use crate::properties::MAX_DOMAIN_RANGES;
use crate::properties::SchemaSlotIndex;
use crate::properties::bounds;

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
pub(crate) struct SlotPredicate(pub(crate) Arc<Expr>);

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
    pub(crate) domains: BTreeMap<usize, Arc<ProvenDomain>>,
    pub(crate) predicates: FastSet<SlotPredicate>,
    /// Boolean slots computed from other slots. A filter on such a flag also enforces the
    /// expression, and restrictions on its inputs decide filters on the flag.
    pub(crate) definitions: BTreeMap<usize, SlotPredicate>,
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

    pub(crate) fn remap(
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

impl LogicalProperties {
    /// Returns the exact enforced domain on `slot` when one was tracked beyond `self.domains`.
    pub fn enforced_domain(&self, slot: usize) -> Option<&ProvenDomain> {
        self.enforced.domain(slot)
    }

    /// Returns single-column enforced predicates referencing exclusively `slot`, rebound to
    /// `schema`'s resolved column reference in deterministic order.
    pub fn enforced_slot_predicates(&self, slot: usize, schema: &Schema) -> Vec<Expr> {
        if self.enforced.predicates.is_empty() {
            return Vec::new();
        }
        let Some(col) = crate::properties::resolved_col_ref(schema, slot) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for pred in &self.enforced.predicates {
            let mut saw_slot = false;
            let mut other_slot = false;
            pred.0.any_expr(&mut |e| {
                if matches!(e, Expr::Column { .. }) {
                    if slot_of(e) == Some(slot) {
                        saw_slot = true;
                    } else {
                        other_slot = true;
                        return true;
                    }
                }
                false
            });
            if !saw_slot || other_slot {
                continue;
            }
            let rebound = crate::transform_expr_up_infallible((*pred.0).clone(), &mut |e| {
                if matches!(e, Expr::Column { .. }) {
                    Transformed::yes(col.clone())
                } else {
                    Transformed::no(e)
                }
            })
            .data;
            out.push(rebound);
        }
        if out.len() > 1 {
            out.sort_by_cached_key(ToString::to_string);
        }
        out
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

    pub(crate) fn tighten_enforced(&mut self, slot: usize, d: &ProvenDomain) -> bool {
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
    pub(crate) fn record_enforced<'a>(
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
    pub(crate) fn absorb_enforced(&mut self, predicates: Vec<SlotPredicate>, schema: &Schema) {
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

    pub(crate) fn project_enforced(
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

    pub(crate) fn join_enforced(
        &mut self,
        mut left: EnforcedFacts,
        right: EnforcedFacts,
        width: usize,
    ) {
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
    pub(crate) fn grouping_set_facts(keys: &Self, invariant: impl Fn(usize) -> bool) -> Self {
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
    pub(crate) fn union_enforced(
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
}
