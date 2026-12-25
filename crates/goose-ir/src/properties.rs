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

#[path = "properties_fd.rs"]
mod fd;
#[path = "properties_multiplicity.rs"]
mod multiplicity;

use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

pub use fd::FunctionalDep;
pub use fd::FunctionalDepSet;
pub use fd::MAX_FUNCTIONAL_DEPS;

use crate::BinaryOp;
use crate::DataType;
use crate::Expr;
use crate::LogicalPlan;
use crate::ScalarValue;
use crate::Schema;
use crate::SortExpr;
use crate::UnaryOp;
use crate::WindowFunc;
use crate::domain::DomainCut;
pub use crate::domain::NumericBound;
use crate::domain::ProvenDomain;
use crate::domain::ValueDomain;
use crate::domain::ValueRange;

/// Maximum fragmentation carried between successive property updates.
pub const MAX_DOMAIN_RANGES: usize = 64;
const MAX_BATCH_UNION_RANGES: usize = MAX_DOMAIN_RANGES * 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OrderKey {
    pub slot: usize,
    pub ascending: bool,
    pub nulls_first: bool,
}

#[cfg(any(feature = "test-utils", debug_assertions))]
std::thread_local! {
    #[doc(hidden)]
    pub static TEST_SLOT_FIELDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "test-utils")]
use test_utils::TEST_DERIVE_NODES;
#[cfg(feature = "test-utils")]
use test_utils::TEST_EQUIVALENCE_PROBES;

/// Bind a column exactly as evaluation does, using authoritative [`crate::ColumnId`] when bound and
/// rejecting ambiguous bare name matches when unbound.
pub fn column_slot(e: &Expr, schema: &Schema) -> Option<usize> {
    let Expr::Column {
        id,
        qualifier,
        name,
        ..
    } = e
    else {
        return None;
    };
    #[cfg(any(feature = "test-utils", debug_assertions))]
    TEST_SLOT_FIELDS.set(TEST_SLOT_FIELDS.get() + schema.len());
    let i = schema.resolve_column(*id, qualifier.as_deref(), name)?;
    if id.is_bound() && schema.fields[i].id == *id {
        let dup = schema.fields[i + 1..].iter().any(|f| f.id == *id);
        return (!dup).then_some(i);
    }
    let ambiguous = if let Some(q) = qualifier.as_deref() {
        schema.fields[i + 1..].iter().any(|f| {
            (f.qualifier.as_deref() == Some(q) && f.name == *name)
                || f.name
                    .strip_prefix(q)
                    .and_then(|rest| rest.strip_prefix('.'))
                    == Some(name.as_str())
        })
    } else {
        let field = &schema.fields[i].name;
        schema.fields[i + 1..].iter().any(|f| &f.name == field)
    };
    (!ambiguous).then_some(i)
}

struct NameIndex<'a> {
    by_name: crate::memo::FastMap<&'a str, IndexedSlot>,
    by_qualified: crate::memo::FastMap<(&'a str, &'a str), IndexedSlot>,
}

/// Index the first match used by evaluation and whether it is unique enough
/// for a rewrite. A duplicate bound ID must never fall back to a name lookup.
pub struct SchemaSlotIndex<'a> {
    schema: &'a Schema,
    by_id: crate::memo::FastMap<crate::ColumnId, IndexedSlot>,
    all_bound: bool,
    names: OnceCell<NameIndex<'a>>,
}

#[derive(Clone, Copy)]
struct IndexedSlot {
    first: usize,
    unique: bool,
}

impl<'a> SchemaSlotIndex<'a> {
    pub fn new(schema: &'a Schema) -> Self {
        #[cfg(any(feature = "test-utils", debug_assertions))]
        TEST_SLOT_FIELDS.set(TEST_SLOT_FIELDS.get() + schema.len());
        let mut by_id =
            crate::memo::FastMap::with_capacity_and_hasher(schema.len(), Default::default());
        let mut all_bound = true;
        for (first, field) in schema.fields.iter().enumerate() {
            let id = field.column_id();
            if id.is_bound() {
                let slot = IndexedSlot {
                    first,
                    unique: true,
                };
                by_id
                    .entry(id)
                    .and_modify(|s: &mut IndexedSlot| s.unique = false)
                    .or_insert(slot);
            } else {
                all_bound = false;
            }
        }
        Self {
            schema,
            by_id,
            all_bound,
            names: OnceCell::new(),
        }
    }

    fn name_index(&self) -> &NameIndex<'a> {
        self.names.get_or_init(|| {
            let mut by_name = crate::memo::FastMap::with_capacity_and_hasher(
                self.schema.len(),
                Default::default(),
            );
            let mut by_qualified = crate::memo::FastMap::default();
            for (first, field) in self.schema.fields.iter().enumerate() {
                let slot = IndexedSlot {
                    first,
                    unique: true,
                };
                let duplicate = |s: &mut IndexedSlot| s.unique = false;
                let name = field.name.as_str();
                by_name.entry(name).and_modify(duplicate).or_insert(slot);
                if let Some(q) = field.qualifier.as_deref() {
                    by_qualified
                        .entry((q, name))
                        .and_modify(duplicate)
                        .or_insert(slot);
                }
            }
            NameIndex {
                by_name,
                by_qualified,
            }
        })
    }

    pub fn schema(&self) -> &'a Schema {
        self.schema
    }

    pub fn first_by_id(&self, id: goose_types::ColumnId) -> Option<usize> {
        self.by_id.get(&id).map(|s| s.first)
    }

    fn lookup(
        &self,
        id: crate::ColumnId,
        qualifier: Option<&str>,
        name: &str,
    ) -> Option<IndexedSlot> {
        #[cfg(any(feature = "test-utils", debug_assertions))]
        TEST_SLOT_FIELDS.set(TEST_SLOT_FIELDS.get() + 1);
        if id.is_bound() {
            if let Some(slot) = self.by_id.get(&id) {
                return Some(*slot);
            }
            if self.all_bound {
                return None;
            }
        }
        let names = self.name_index();
        let slot = if let Some(q) = qualifier {
            // Evaluation also accepts a literal dotted field name. Probe it
            // here so index construction never hashes every possible split.
            let dotted = [q, name].join(".");
            let qualified = names.by_qualified.get(&(q, name));
            let literal = names.by_name.get(dotted.as_str());
            match (qualified, literal) {
                (Some(a), Some(b)) => IndexedSlot {
                    first: a.first.min(b.first),
                    unique: a.unique && b.unique && a.first == b.first,
                },
                _ => *qualified.or(literal)?,
            }
        } else {
            *names.by_name.get(name)?
        };
        (!id.is_bound() || !self.schema.field(slot.first).id.is_bound()).then_some(slot)
    }

    /// Same first match as [`Schema::resolve_column`], including ID-less fallback.
    pub fn resolve_column(
        &self,
        id: crate::ColumnId,
        qualifier: Option<&str>,
        name: &str,
    ) -> Option<usize> {
        self.lookup(id, qualifier, name).map(|slot| slot.first)
    }

    /// Indexed equivalent of [`column_slot`].
    pub fn unique_slot(&self, expr: &Expr) -> Option<usize> {
        let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = expr
        else {
            return None;
        };
        let slot = self.lookup(*id, qualifier.as_deref(), name)?;
        slot.unique.then_some(slot.first)
    }

    pub fn resolved_col_ref(&self, i: usize) -> Option<Expr> {
        checked_col_ref(self.schema, i, |e| self.unique_slot(e))
    }
}

/// Source positions for materialized reads, matching physical layout restoration.
/// A repeated source cannot be inverted to a unique output position.
pub fn cte_replay_slots(producer: &Schema, consumer: &Schema) -> Vec<Option<usize>> {
    if producer == consumer {
        return (0..consumer.len()).map(Some).collect();
    }
    if producer.len() == consumer.len()
        && producer.fields.iter().zip(&consumer.fields).all(|(p, c)| {
            c.column_id().is_bound()
                && p.name == c.name
                && p.data_type == c.data_type
                && p.nullable == c.nullable
        })
    {
        let fresh = if producer.len() <= 16 {
            consumer
                .fields
                .iter()
                .all(|c| producer.index_of_id(c.column_id()).is_none())
        } else {
            let producer_ids: std::collections::HashSet<_> = producer
                .fields
                .iter()
                .filter_map(|f| f.id.bound())
                .collect();
            consumer
                .fields
                .iter()
                .all(|c| !producer_ids.contains(&c.column_id()))
        };
        if fresh {
            return (0..consumer.len()).map(Some).collect();
        }
    }
    let index = SchemaSlotIndex::new(producer);
    let mut slots = Vec::with_capacity(consumer.len());
    let mut first = vec![None; producer.len()];
    for field in &consumer.fields {
        let source = index
            .lookup(field.column_id(), None, &field.name)
            .filter(|s| s.unique && producer.field(s.first).data_type == field.data_type)
            .map(|s| s.first)
            .filter(|&i| {
                if let Some(previous) = first[i] {
                    slots[previous] = None;
                    return false;
                }
                first[i] = Some(slots.len());
                true
            });
        slots.push(source);
    }
    slots
}

/// Build a reference only when it resolves uniquely back to the requested slot.
/// Keep the usual bare spelling when possible and qualify ID-less name collisions.
pub fn resolved_col_ref(schema: &Schema, i: usize) -> Option<Expr> {
    checked_col_ref(schema, i, |e| column_slot(e, schema))
}

fn checked_col_ref(
    schema: &Schema,
    i: usize,
    resolve: impl Fn(&Expr) -> Option<usize>,
) -> Option<Expr> {
    let field = schema.fields.get(i)?;
    let bare = crate::col_ref(field);
    if resolve(&bare) == Some(i) {
        return Some(bare);
    }
    if field.column_id().is_bound() {
        return None;
    }
    let qualified = crate::col_typed(
        Some(field.qualifier.clone()?),
        &field.name,
        field.data_type.clone(),
    );
    (resolve(&qualified) == Some(i)).then_some(qualified)
}

/// Bind a direct column reference. Computed or ambiguous columns have no direct slot.
pub fn direct_slot(expr: &Expr, schema: &Schema) -> Option<usize> {
    column_slot(expr, schema)
}

// Amortize the index over repeated references in a wide projection. Small
// projections can use a bounded number of direct schema scans.
fn projection_resolver<'a>(
    input: &'a Schema,
    width: usize,
) -> impl Fn(&Expr) -> Option<usize> + 'a {
    let index = (width > 8 && input.len() > 16).then(|| SchemaSlotIndex::new(input));
    move |e| match &index {
        Some(index) => index.unique_slot(e),
        None => column_slot(e, input),
    }
}

/// Map input slots to their first representation-preserving projected outputs.
/// Binding proceeds only as far as the requested keys, shared across all proofs.
pub fn projected_slots<'a>(
    exprs: &'a [Expr],
    input: &'a Schema,
    output: &'a Schema,
) -> impl FnMut(usize) -> Option<usize> + 'a {
    let mut positions = None;
    let resolve = std::cell::LazyCell::new(move || projection_resolver(input, exprs.len()));
    let mut remaining = exprs.iter().zip(&output.fields).enumerate();
    move |wanted| {
        let positions = positions.get_or_insert_with(|| vec![None; input.len()]);
        if positions.get(wanted)?.is_none() {
            for (out, (expr, field)) in remaining.by_ref() {
                if let Some(i) =
                    resolve(expr).filter(|&i| input.field(i).data_type == field.data_type)
                {
                    positions[i].get_or_insert(out);
                    if i == wanted {
                        break;
                    }
                }
            }
        }
        positions[wanted]
    }
}

/// Only equal physical types can share a partition or a built key filter.
pub fn equal_slots(left: &Expr, right: &Expr, ls: &Schema, rs: &Schema) -> Option<(usize, usize)> {
    let (l, r) = (direct_slot(left, ls)?, direct_slot(right, rs)?);
    (ls.field(l).data_type == rs.field(r).data_type).then_some((l, r))
}

/// Runtime membership accepts only ordinary equalities. Cardinality and
/// partitioning callers may pass an empty mask to include null-safe pairs.
pub fn equal_key_slots<'a>(
    on: &'a [(Expr, Expr)],
    null_safe: &'a [bool],
    ls: &'a Schema,
    rs: &'a Schema,
) -> impl Iterator<Item = (usize, usize)> + 'a {
    on.iter()
        .enumerate()
        .filter(|(i, _)| null_safe.get(*i) != Some(&true))
        .filter_map(|(_, (l, r))| equal_slots(l, r, ls, rs))
}

/// SQL equality preserves exact representation for these types.
pub fn is_substitutable_eq_type(ty: &DataType) -> bool {
    !ty.is_float() && *ty != DataType::Variant
}

/// Scalar result of an aggregate over exactly one row, when its typed expression
/// preserves the aggregate's NULL and numeric semantics.
pub fn singleton_aggregate_expr(agg: &Expr, schema: &Schema) -> Option<Expr> {
    use crate::AggFunc;
    let Expr::Aggregate {
        func,
        args,
        filter: None,
        order_by,
        data_type,
        ..
    } = agg
    else {
        return None;
    };
    if !order_by.is_empty() {
        return None;
    }
    let scalar_input = |e: &Expr| match e {
        Expr::ScalarFunction {
            func: crate::ScalarFunc::Coalesce,
            args,
            ..
        } => {
            args.iter()
                .all(|arg| column_slot(arg, schema).is_some() || matches!(arg, Expr::Literal(_)))
                && e.is_infallible_with(
                    Some(schema),
                    false,
                    &|f| f == crate::ScalarFunc::Coalesce,
                    None,
                )
        }
        _ => column_slot(e, schema).is_some(),
    };
    let value = match (*func, args.as_slice()) {
        (AggFunc::Count, []) => crate::lit(1_i64),
        (AggFunc::Count, [col]) if column_slot(col, schema).is_some() => Expr::Case {
            operand: None,
            when_then: vec![(Expr::IsNull(Box::new(col.clone())), crate::lit(0_i64))],
            else_expr: Some(Box::new(crate::lit(1_i64))),
            data_type: DataType::Int64,
        },
        (AggFunc::Min | AggFunc::Max | AggFunc::AnyValue, [col])
            if column_slot(col, schema).is_some() && is_substitutable_eq_type(data_type) =>
        {
            col.clone()
        }
        (AggFunc::Sum, [col])
            if scalar_input(col)
                && (data_type.is_integer() || matches!(data_type, DataType::Decimal(..))) =>
        {
            crate::cast(col.clone(), data_type.clone())
        }
        _ => return None,
    };
    Some(value)
}

pub fn expression_constant<'a>(
    expr: &'a Expr,
    schema: &Schema,
    constants: &'a HashMap<usize, ScalarValue>,
) -> Option<&'a ScalarValue> {
    resolved_constant(expr, schema, constants, |e| column_slot(e, schema))
}

fn resolved_constant<'a>(
    expr: &'a Expr,
    schema: &Schema,
    constants: &'a HashMap<usize, ScalarValue>,
    resolve: impl FnOnce(&Expr) -> Option<usize>,
) -> Option<&'a ScalarValue> {
    let value = match expr {
        Expr::Literal(v) => v,
        _ if constants.is_empty() => return None,
        other => {
            let slot = resolve(other)?;
            let value = constants.get(&slot)?;
            if value.data_type() != schema.field(slot).data_type {
                return None;
            }
            value
        }
    };
    (!value.is_null() && is_substitutable_eq_type(&value.data_type())).then_some(value)
}

fn non_null_domain(dt: &DataType) -> ProvenDomain {
    ProvenDomain::null_only(dt.clone()).complement()
}

fn nullable_domain(d: &ProvenDomain) -> ProvenDomain {
    d.union(&ProvenDomain::null_only(d.data_type().clone()))
}

fn extend_hull(hull: &mut Option<(DomainCut, DomainCut)>, start: &DomainCut, end: &DomainCut) {
    match hull {
        Some((lo, hi)) => {
            if start.cmp_cut(lo).is_lt() {
                *lo = start.clone();
            }
            if end.cmp_cut(hi).is_gt() {
                *hi = end.clone();
            }
        }
        None => *hull = Some((start.clone(), end.clone())),
    }
}

/// Retain the outer bounds and NULL and NaN membership when there are too many
/// ranges to carry through subsequent intersections.
pub fn widen_domain(d: ProvenDomain, max_ranges: usize) -> ProvenDomain {
    let ranges = d.ranges();
    if ranges.len() <= max_ranges {
        return d;
    }
    let Some(hull) = ValueRange::new(
        ranges.first().expect("non-empty").start().clone(),
        ranges.last().expect("non-empty").end().clone(),
    ) else {
        return ProvenDomain::all(d.data_type().clone());
    };
    ValueDomain::try_from_parts(
        d.data_type().clone(),
        vec![hull],
        d.may_be_null(),
        d.may_be_nan(),
    )
    .map(ProvenDomain::new)
    .unwrap_or_else(|_| ProvenDomain::all(d.data_type().clone()))
}

pub(super) fn union_domains(
    dt: &DataType,
    domains: impl IntoIterator<Item = ProvenDomain>,
) -> ProvenDomain {
    let (mut may_be_null, mut may_be_nan) = (false, false);
    let mut ranges = Vec::new();
    let mut hull: Option<(DomainCut, DomainCut)> = None;
    let mut hull_only = false;
    for d in domains {
        if d.data_type() != dt {
            return ProvenDomain::all(dt.clone());
        }
        may_be_null |= d.may_be_null();
        may_be_nan |= d.may_be_nan();
        let src = d.ranges();
        if let (Some(first), Some(last)) = (src.first(), src.last()) {
            extend_hull(&mut hull, first.start(), last.end());
        }
        if !hull_only {
            if ranges.len().saturating_add(src.len()) > MAX_BATCH_UNION_RANGES {
                ranges.clear();
                hull_only = true;
            } else {
                ranges.extend(src.iter().cloned());
            }
        }
    }
    if hull_only {
        let Some((lo, hi)) = hull else {
            return ValueDomain::try_from_parts(dt.clone(), Vec::new(), may_be_null, may_be_nan)
                .map(ProvenDomain::new)
                .unwrap_or_else(|_| ProvenDomain::all(dt.clone()));
        };
        let Some(enclosing) = ValueRange::new(lo, hi) else {
            return ProvenDomain::all(dt.clone());
        };
        return ValueDomain::try_from_parts(dt.clone(), vec![enclosing], may_be_null, may_be_nan)
            .map(ProvenDomain::new)
            .unwrap_or_else(|_| ProvenDomain::all(dt.clone()));
    }
    ValueDomain::try_from_parts(dt.clone(), ranges, may_be_null, may_be_nan)
        .map(ProvenDomain::new)
        .map(|d| widen_domain(d, MAX_DOMAIN_RANGES))
        .unwrap_or_else(|_| ProvenDomain::all(dt.clone()))
}

fn scalar_domain<'a>(
    dt: &DataType,
    values: impl Iterator<Item = &'a ScalarValue>,
) -> Option<ProvenDomain> {
    let (mut null, mut nan) = (false, false);
    let mut ranges = Vec::new();
    let mut hull: Option<(DomainCut, DomainCut)> = None;
    let mut hull_only = false;
    for v in values {
        match v {
            ScalarValue::Null(_) => null = true,
            ScalarValue::Float32(x) if x.is_nan() => nan = true,
            ScalarValue::Float64(x) if x.is_nan() => nan = true,
            _ => {
                let point = ValueRange::point(v.clone())?;
                extend_hull(&mut hull, point.start(), point.end());
                if !hull_only {
                    if ranges.len() >= MAX_BATCH_UNION_RANGES {
                        ranges.clear();
                        hull_only = true;
                    } else {
                        ranges.push(point);
                    }
                }
            }
        }
    }
    if hull_only {
        let (lo, hi) = hull?;
        let enclosing = ValueRange::new(lo, hi)?;
        return ValueDomain::try_from_parts(dt.clone(), vec![enclosing], null, nan)
            .ok()
            .map(ProvenDomain::new);
    }
    ValueDomain::try_from_parts(dt.clone(), ranges, null, nan)
        .ok()
        .map(ProvenDomain::new)
        .map(|d| widen_domain(d, MAX_DOMAIN_RANGES))
}

// Integer ranges normalize to closed endpoints. Reject the entire mapping on any overflow.
fn map_integer(d: &ProvenDomain, dt: &DataType, delta: i128) -> Option<ProvenDomain> {
    if !dt.is_integer() || !d.data_type().is_integer() {
        return None;
    }
    let shift =
        |v: &ScalarValue| ScalarValue::from_integer(v.as_integer()?.checked_add(delta)?, dt).ok();
    let ranges = d
        .ranges()
        .iter()
        .map(|r| ValueRange::closed(shift(r.start().value()?)?, shift(r.end().value()?)?))
        .collect::<Option<_>>()?;
    ValueDomain::try_from_parts(dt.clone(), ranges, d.may_be_null(), false)
        .ok()
        .map(ProvenDomain::new)
}

#[stacksafe::stacksafe]
fn derive_expr_domain(
    expr: &Expr,
    schema: &Schema,
    props: &LogicalProperties,
    resolve: &impl Fn(&Expr) -> Option<usize>,
) -> (bool, Option<ProvenDomain>) {
    let derive = |e: &Expr| derive_expr_domain(e, schema, props, resolve);
    let unknown = (false, None);
    match expr {
        e @ Expr::Column { .. } => resolve(e).map_or(unknown, |i| {
            (props.is_non_null(i), props.domain(i).cloned())
        }),
        Expr::Literal(v) => (
            !v.is_null(),
            scalar_domain(&v.data_type(), std::iter::once(v)),
        ),
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
            data_type,
        } => {
            let (ln, ld) = derive(left);
            let (rn, rd) = derive(right);
            let dt = if *data_type == DataType::Null {
                expr.data_type(schema).unwrap_or(DataType::Null)
            } else {
                data_type.clone()
            };
            let domain = match (left.as_ref(), op, right.as_ref()) {
                (_, BinaryOp::Add, Expr::Literal(v)) => ld.zip(v.as_integer()),
                (Expr::Literal(v), BinaryOp::Add, _) => rd.zip(v.as_integer()),
                (_, BinaryOp::Sub, Expr::Literal(v)) => {
                    ld.zip(v.as_integer().and_then(i128::checked_neg))
                }
                _ => None,
            }
            .and_then(|(d, delta)| map_integer(&d, &dt, delta));
            (ln && rn, domain)
        }
        Expr::Cast { expr, data_type } => {
            let Ok(src) = expr.data_type(schema) else {
                return unknown;
            };
            if src == *data_type {
                return derive(expr);
            }
            if src.is_integer() && data_type.is_integer() && src.widens_to(data_type) {
                let (nn, d) = derive(expr);
                return (nn, d.and_then(|d| map_integer(&d, data_type, 0)));
            }
            unknown
        }
        Expr::Case {
            operand: None,
            when_then,
            else_expr,
            data_type,
        } => {
            let (mut nn, first) = else_expr.as_deref().map_or_else(
                || (false, Some(ProvenDomain::null_only(data_type.clone()))),
                derive,
            );
            let mut branches = Vec::with_capacity(when_then.len() + 1);
            let mut all_known = true;
            if let Some(d) = first.filter(|d| d.data_type() == data_type) {
                branches.push(d);
            } else {
                all_known = false;
            }
            for (_, e) in when_then {
                let (present, d) = derive(e);
                nn &= present;
                if all_known {
                    if let Some(d) = d.filter(|d| d.data_type() == data_type) {
                        branches.push(d);
                    } else {
                        all_known = false;
                    }
                }
            }
            (nn, all_known.then(|| union_domains(data_type, branches)))
        }
        Expr::ScalarFunction {
            func: crate::ScalarFunc::Coalesce,
            args,
            data_type,
        } if !args.is_empty() => {
            let mut branches = Vec::with_capacity(args.len());
            let mut all_known = true;
            for e in args {
                let (nn, d) = derive(e);
                if all_known {
                    if let Some(d) = d.filter(|d| d.data_type() == data_type) {
                        branches.push(d);
                    } else {
                        all_known = false;
                    }
                }
                if nn {
                    return (
                        true,
                        all_known.then(|| {
                            union_domains(data_type, branches)
                                .intersect(&non_null_domain(data_type))
                        }),
                    );
                }
            }
            (false, all_known.then(|| union_domains(data_type, branches)))
        }
        _ => unknown,
    }
}

fn count_domain(lo: i64, max_rows: Option<usize>) -> ProvenDomain {
    let Some(hi) = max_rows.and_then(|n| i64::try_from(n).ok()) else {
        // Without a proven <= i64::MAX row bound, COUNT/rank accumulation via
        // `u64 as i64` is still strictly non-null but its sign is unproven.
        return non_null_domain(&DataType::Int64);
    };
    let ranges = ValueRange::closed(lo.into(), hi.into())
        .into_iter()
        .collect();
    ProvenDomain::new(
        ValueDomain::try_from_parts(DataType::Int64, ranges, false, false)
            .expect("valid count bounds"),
    )
}

impl OrderKey {
    pub fn resolve(key: &SortExpr, schema: &Schema) -> Option<Self> {
        Some(Self {
            slot: direct_slot(&key.expr, schema)?,
            ascending: key.asc,
            nulls_first: key.nulls_first,
        })
    }
    /// The longest leading sequence representable as output columns.
    pub fn prefix(keys: &[SortExpr], schema: &Schema) -> Vec<Self> {
        keys.iter()
            .map_while(|key| Self::resolve(key, schema))
            .collect()
    }

    pub fn satisfies(delivered: &[Self], required: &[SortExpr], schema: &Schema) -> bool {
        !required.is_empty()
            && required.len() <= delivered.len()
            && required
                .iter()
                .zip(delivered)
                .all(|(key, delivered)| Self::resolve(key, schema) == Some(*delivered))
    }

    pub fn remap(
        delivered: &[Self],
        mut output_slot: impl FnMut(usize) -> Option<usize>,
    ) -> Vec<Self> {
        delivered
            .iter()
            .map_while(|key| {
                Some(Self {
                    slot: output_slot(key.slot)?,
                    ..*key
                })
            })
            .collect()
    }
}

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
                .all(|&i| exprs.iter().any(|e| direct_slot(e, schema) == Some(i)))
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
                && let Some(d) = scalar_domain(dt, std::iter::once(v))
            {
                return d;
            }
            if self.is_non_null(slot) {
                non_null_domain(dt)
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
        let mut shared = non_null_domain(dt);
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

    pub fn apply_filter_predicate_with_index(
        &mut self,
        predicate: &Expr,
        index: &SchemaSlotIndex<'_>,
    ) {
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
                self.tighten_domain(i, non_null_domain(&schema.field(i).data_type));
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
        let resolve = projection_resolver(input, exprs.len());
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
            if let Some(v) = resolved_constant(expr, input, &self.constants, &resolve)
                && f.data_type == v.data_type()
            {
                p.constants.insert(i, v.clone());
            }
            let (nn, domain) = derive_expr_domain(expr, input, self, &resolve);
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
        Self::with_ctes(plan, &HashMap::new())
    }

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
        let child_schema =
            |idx: usize, fallback: &'a LogicalPlan| -> std::borrow::Cow<'a, Schema> {
                match input_schemas.get(idx).copied() {
                    Some(s) => std::borrow::Cow::Borrowed(s),
                    None => fallback.schema_ref(),
                }
            };
        use LogicalPlan::*;
        let exact = |rows| Self {
            min_rows: rows,
            max_rows: Some(rows),
            ..Self::default()
        };
        match plan {
            Values { rows, schema } => {
                let mut p = exact(rows.len());
                if rows.is_empty() {
                    for (i, f) in schema.fields.iter().enumerate() {
                        p.record_domain(i, ProvenDomain::empty(f.data_type.clone()));
                    }
                } else if rows.iter().all(|r| r.len() == schema.fields.len()) {
                    for (i, f) in schema.fields.iter().enumerate() {
                        if let Some(d) = scalar_domain(&f.data_type, rows.iter().map(|r| &r[i])) {
                            p.record_domain(i, d);
                        }
                    }
                }
                p
            }
            // Scan limits, advisory filters, and inferred schema nullability are not
            // guaranteed enforced constraints; enforcing Filter nodes prove predicates.
            TableScan(_) => Self::default(),
            CteRef { .. } => Self::default(),
            WithCtes { .. } => children.last().unwrap_or_default(),
            Project {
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
            Filter { input, predicate } => {
                let mut p = next();
                p.min_rows = 0;
                p.apply_filter_predicate(predicate, &child_schema(0, input));
                p
            }
            Sort { input, exprs } => {
                let mut p = next();
                let schema = child_schema(0, input);
                p.ordering = OrderKey::prefix(exprs, &schema);
                p
            }
            Limit { skip, fetch, .. } => {
                let mut p = next();
                p.limit(*skip, *fetch);
                p
            }
            Aggregate {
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
                        (crate::AggFunc::Count, _) if *dt == DataType::Int64 => {
                            p.record_domain(slot, count_domain(0, child.max_rows));
                        }
                        (
                            crate::AggFunc::Min | crate::AggFunc::Max | crate::AggFunc::AnyValue,
                            [arg],
                        ) => {
                            let (nn, d) = derive_expr_domain(arg, &input, &child, &|e| {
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
                                    if nullable { nullable_domain(&d) } else { d },
                                );
                            }
                        }
                        _ => {}
                    }
                }
                p
            }
            Join {
                left,
                right,
                kind,
                condition,
                schema,
            } => match kind {
                crate::JoinKind::Regular(join_type) => {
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
                crate::JoinKind::MarkIn(_) => {
                    let ls = child_schema(0, left);
                    let rs = child_schema(1, right);
                    let (on, residual) =
                        crate::plan::split_join_condition(condition.as_ref(), &ls, &rs);
                    multiplicity::join(
                        crate::JoinType::LeftMarkIn,
                        &on,
                        residual.as_ref(),
                        (&ls, &rs),
                        schema,
                        next(),
                        next(),
                    )
                }
                crate::JoinKind::Asof(asof) => {
                    let mut p = next();
                    p.ordering.clear();
                    if asof.join_type == crate::AsofJoinType::Inner {
                        p.min_rows = 0;
                    }
                    p
                }
            },
            Union { schema, .. } => multiplicity::union(children, schema),
            Window {
                input,
                window_exprs,
                partition_limit,
                ..
            } => {
                let mut p = next();
                p.ordering.clear();
                let start = child_schema(0, input).len();
                let prefix = crate::WindowExpr::prefix_function(window_exprs);
                for (i, w) in window_exprs.iter().enumerate() {
                    if w.func.is_rank() {
                        // A prefix that retains peers may include more rows than the limit.
                        let mut upper = p.max_rows;
                        if prefix == Some(w.func)
                            && let Some(n) = *partition_limit
                        {
                            upper = Some(upper.unwrap_or(n).min(n));
                        }
                        p.record_domain(start + i, count_domain(1, upper));
                    } else if w.func == WindowFunc::Count {
                        p.record_domain(start + i, count_domain(0, p.max_rows));
                    }
                }
                if partition_limit == &Some(0) {
                    p.limit(0, Some(0));
                } else if partition_limit.is_some() {
                    p.min_rows = p.min_rows.min(1);
                }
                p
            }
            Unnest { .. } => {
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
    ) -> Result<crate::Transformed<LogicalPlan>, crate::IrError>,
) -> Result<crate::Transformed<LogicalPlan>, crate::IrError> {
    #[stacksafe::stacksafe]
    fn visit(
        plan: LogicalPlan,
        scope: &HashMap<u64, LogicalProperties>,
        rewrite: &mut impl FnMut(
            LogicalPlan,
            &[LogicalProperties],
        ) -> Result<crate::Transformed<LogicalPlan>, crate::IrError>,
    ) -> Result<(crate::Transformed<LogicalPlan>, LogicalProperties), crate::IrError> {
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
pub fn evaluation_is_infallible(plan: &LogicalPlan, ctes: &HashMap<u64, LogicalPlan>) -> bool {
    LogicalProperties::with_ctes(plan, ctes).infallible
}

/// Derive one node's output schema in O(1) from precomputed child schemas.
pub fn plan_schema_from_children(
    plan: &LogicalPlan,
    child_schemas: &[std::rc::Rc<Schema>],
) -> std::rc::Rc<Schema> {
    output_schema(
        plan,
        child_schemas.last(),
        child_schemas.first().map(AsRef::as_ref),
    )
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
            kind: crate::JoinKind::Regular(crate::JoinType::Inner | crate::JoinType::Cross),
            ..
        } => {
            if condition.is_none() {
                return true;
            }
            let ls = match input_schemas.first().copied() {
                Some(s) => std::borrow::Cow::Borrowed(s),
                None => left.schema_ref(),
            };
            let rs = match input_schemas.get(1).copied() {
                Some(s) => std::borrow::Cow::Borrowed(s),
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
                        crate::AggFunc::Count
                        | crate::AggFunc::Min
                        | crate::AggFunc::Max
                        | crate::AggFunc::AnyValue
                        | crate::AggFunc::BoolAnd
                        | crate::AggFunc::BoolOr,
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
                Some(s) => std::borrow::Cow::Borrowed(s),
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

pub type ColBound<'a> = &'a dyn Fn(usize) -> Option<NumericBound>;

/// Accept an inclusive interval only if both endpoints fit the declared integer type.
pub fn checked_integer_bound(lo: i128, hi: i128, ty: &DataType) -> Option<NumericBound> {
    (lo <= hi
        && ScalarValue::from_integer(lo, ty).is_ok()
        && ScalarValue::from_integer(hi, ty).is_ok())
    .then_some(NumericBound::Integer(lo, hi))
}

fn integer_arithmetic_bound(
    (a_lo, a_hi): (i128, i128),
    op: BinaryOp,
    (b_lo, b_hi): (i128, i128),
    ty: &DataType,
) -> Option<NumericBound> {
    if matches!(op, BinaryOp::Div | BinaryOp::IntDiv | BinaryOp::Mod)
        && ((b_lo..=b_hi).contains(&0)
            || (ty.is_signed_integer()
                && (b_lo..=b_hi).contains(&-1)
                && (a_lo..=a_hi).contains(&-(1_i128 << (ty.integer_bits()? - 1)))))
    {
        return None;
    }
    let (lo, hi) = match op {
        BinaryOp::Add => (a_lo.checked_add(b_lo)?, a_hi.checked_add(b_hi)?),
        BinaryOp::Sub => (a_lo.checked_sub(b_hi)?, a_hi.checked_sub(b_lo)?),
        BinaryOp::Mod => {
            // Truncating remainder has the dividend's sign.
            let limit = b_lo.checked_abs()?.max(b_hi.checked_abs()?) - 1;
            (a_lo.clamp(-limit, 0), a_hi.clamp(0, limit))
        }
        BinaryOp::Mul | BinaryOp::IntDiv | BinaryOp::Div => {
            // With a fixed divisor sign, truncation preserves the corner extrema.
            let apply = if op == BinaryOp::Mul {
                i128::checked_mul
            } else {
                i128::checked_div
            };
            let corners = [
                apply(a_lo, b_lo)?,
                apply(a_lo, b_hi)?,
                apply(a_hi, b_lo)?,
                apply(a_hi, b_hi)?,
            ];
            (*corners.iter().min()?, *corners.iter().max()?)
        }
        _ => return None,
    };
    checked_integer_bound(lo, hi, ty)
}

/// Evaluate a numeric bound using only proven column domains.
pub fn expr_proven_numeric_bound(
    expr: &Expr,
    schema: &Schema,
    props: &LogicalProperties,
    allow_decimal: bool,
) -> Option<NumericBound> {
    expr_numeric_bound(expr, schema, allow_decimal, &|i| {
        props.domain(i)?.to_numeric_bound()
    })
}

/// Check the entire expression without requesting any column domains.
pub fn expr_supports_numeric_bound(expr: &Expr, schema: &Schema, decimal_types: bool) -> bool {
    numeric_bound_type(expr, schema, decimal_types).is_some()
}

fn bound_result_type(
    declared: &DataType,
    lhs: &DataType,
    op: BinaryOp,
    rhs: &DataType,
) -> Option<DataType> {
    match declared {
        DataType::Null => crate::decimal::arithmetic_type(lhs, op, rhs),
        ty => Some(ty.clone()),
    }
}

// Infer bottom-up so untyped expressions never have to re-type their subtrees.
#[stacksafe::stacksafe]
fn numeric_bound_type(expr: &Expr, schema: &Schema, decimal_types: bool) -> Option<DataType> {
    let child = |e| numeric_bound_type(e, schema, decimal_types);
    match expr {
        Expr::Literal(v) => {
            literal_bound(v)?;
            Some(v.data_type())
        }
        Expr::Column { .. } => {
            let ty = &schema.field(column_slot(expr, schema)?).data_type;
            (ty.is_integer() || matches!(ty, DataType::Decimal(..))).then(|| ty.clone())
        }
        Expr::Cast { expr, data_type } if data_type.is_integer() => {
            child(expr)?.is_integer().then(|| data_type.clone())
        }
        Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr,
            data_type,
        } => {
            let ty = child(expr)?;
            (ty.is_signed_integer() && (*data_type == DataType::Null || *data_type == ty))
                .then_some(ty)
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } if op.is_arithmetic() => {
            let lhs = child(left)?;
            let rhs = child(right)?;
            let out = bound_result_type(data_type, &lhs, *op, &rhs)?;
            let decimal_op = matches!(out, DataType::Decimal(..))
                && matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul);
            if !out.is_integer() && !decimal_op {
                return None;
            }
            if decimal_types && decimal_op {
                // Fixed-point projections can set a narrower result precision
                // or combine scales. fixed_arithmetic checks that exact target.
                let fixed = |e: &Expr, ty: &DataType| {
                    matches!(ty, DataType::Decimal(..))
                        || (ty.is_integer() && matches!(e, Expr::Literal(_)))
                };
                if !fixed(left, &lhs) || !fixed(right, &rhs) {
                    return None;
                }
            } else if lhs != out || rhs != out {
                return None;
            }
            Some(out)
        }
        _ => None,
    }
}

fn literal_bound(value: &ScalarValue) -> Option<NumericBound> {
    if let ScalarValue::Decimal128(c, p, s) = value {
        let mag = c.checked_abs()?;
        return (mag < 10_i128.checked_pow((*p).into())?).then_some(NumericBound::Decimal(mag, *s));
    }
    let n = value.as_integer()?;
    checked_integer_bound(n, n, &value.data_type())
}

/// Evaluate a sound numeric bound for `expr` and every intermediate value.
pub fn expr_numeric_bound(
    expr: &Expr,
    schema: &Schema,
    decimal_types: bool,
    col_bound: &impl Fn(usize) -> Option<NumericBound>,
) -> Option<NumericBound> {
    // A lookup can scan an entire in-memory column. Reject unsupported siblings
    // before reading the first column, then evaluate in one more traversal.
    if !expr_supports_numeric_bound(expr, schema, decimal_types) {
        return None;
    }
    Some(expr_numeric_bound_inner(expr, schema, decimal_types, col_bound)?.1)
}

#[stacksafe::stacksafe]
fn expr_numeric_bound_inner(
    expr: &Expr,
    schema: &Schema,
    decimal_types: bool,
    col_bound: &impl Fn(usize) -> Option<NumericBound>,
) -> Option<(DataType, NumericBound)> {
    use crate::decimal;
    let child = |e| expr_numeric_bound_inner(e, schema, decimal_types, col_bound);
    let to_dec = |b| match b {
        NumericBound::Decimal(m, s) => Some((m, s)),
        NumericBound::Integer(lo, hi) => Some((lo.checked_abs()?.max(hi.checked_abs()?), 0)),
    };
    match expr {
        Expr::Literal(v) => Some((v.data_type(), literal_bound(v)?)),
        Expr::Column { .. } => {
            let slot = column_slot(expr, schema)?;
            let ty = &schema.field(slot).data_type;
            let bound = match col_bound(slot) {
                Some(NumericBound::Integer(lo, hi)) if ty.is_integer() => {
                    checked_integer_bound(lo, hi, ty)?
                }
                Some(b @ NumericBound::Decimal(m, s))
                    if m >= 0 && matches!(decimal::parts(ty), Some((_, ts)) if ts == s) =>
                {
                    b
                }
                _ => {
                    let (p, s) = decimal_types.then(|| decimal::parts(ty)).flatten()?;
                    NumericBound::Decimal(10_i128.checked_pow(p.into())? - 1, s)
                }
            };
            Some((ty.clone(), bound))
        }
        Expr::Cast { expr, data_type } => {
            let (_, NumericBound::Integer(lo, hi)) = child(expr)? else {
                return None;
            };
            Some((data_type.clone(), checked_integer_bound(lo, hi, data_type)?))
        }
        Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr,
            ..
        } => {
            let (ty, NumericBound::Integer(lo, hi)) = child(expr)? else {
                return None;
            };
            let bound = checked_integer_bound(hi.checked_neg()?, lo.checked_neg()?, &ty)?;
            Some((ty, bound))
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            let (lhs, lb) = child(left)?;
            let (rhs, rb) = child(right)?;
            let ty = bound_result_type(data_type, &lhs, *op, &rhs)?;
            let bound = match (lb, rb, &ty) {
                (NumericBound::Integer(a, b), NumericBound::Integer(c, d), t) if t.is_integer() => {
                    integer_arithmetic_bound((a, b), *op, (c, d), t)?
                }
                (a, b, DataType::Decimal(p, s)) => {
                    let op = if *op == BinaryOp::Sub {
                        BinaryOp::Add
                    } else {
                        *op
                    };
                    NumericBound::Decimal(
                        decimal::fixed_arithmetic(to_dec(a)?, op, to_dec(b)?, *p, *s).ok()?,
                        *s,
                    )
                }
                _ => return None,
            };
            Some((ty, bound))
        }
        _ => None,
    }
}

/// Prove that `SUM(input)` into `output` cannot overflow over at most `max_rows` inputs.
pub fn sum_bound(input: &DataType, output: &DataType, max_rows: u64) -> Option<NumericBound> {
    let rows = i128::from(max_rows);
    match (input, output) {
        (_, DataType::Int64) if input.is_signed_integer() => {
            let half = 1_i128 << (input.integer_bits()? - 1);
            checked_integer_bound(
                rows.checked_mul(-half)?,
                rows.checked_mul(half - 1)?,
                output,
            )
        }
        (_, DataType::UInt64) if input.is_unsigned_integer() => {
            let max = (1_i128 << input.integer_bits()?) - 1;
            checked_integer_bound(0, rows.checked_mul(max)?, output)
        }
        (_, DataType::Decimal(out_p, out_s)) => {
            let (in_mag, scale) = match input {
                DataType::Decimal(p, s) => (10_u128.checked_pow(u32::from(*p))? - 1, *s),
                _ if input.is_signed_integer() => (1_u128 << (input.integer_bits()? - 1), 0),
                _ if input.is_unsigned_integer() => ((1_u128 << input.integer_bits()?) - 1, 0),
                _ => return None,
            };
            let out_mag = (*out_s == scale)
                .then(|| 10_u128.checked_pow(u32::from(*out_p)).map(|v| v - 1))
                .flatten()?;
            let total = u128::from(max_rows).checked_mul(in_mag)?;
            (total <= out_mag).then_some(NumericBound::Decimal(total as i128, *out_s))
        }
        _ => None,
    }
}

#[doc(hidden)]
#[cfg(feature = "test-utils")]
pub mod test_utils {
    use super::*;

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
        super::integer_arithmetic_bound(a, op, b, ty)
    }
}
