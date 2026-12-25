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

//! Column-slot resolution, projection remapping, ordering keys, and constant extraction.

use std::cell::OnceCell;
use std::collections::HashMap;
use std::collections::HashSet;

use crate::AggFunc;
use crate::ColumnId;
use crate::DataType;
use crate::Expr;
use crate::ScalarFunc;
use crate::ScalarValue;
use crate::Schema;
use crate::SortExpr;
use crate::memo::FastMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OrderKey {
    pub slot: usize,
    pub ascending: bool,
    pub nulls_first: bool,
}

impl OrderKey {
    pub fn resolve(key: &SortExpr, schema: &Schema) -> Option<Self> {
        Some(Self {
            slot: column_slot(&key.expr, schema)?,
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

#[cfg(any(feature = "test-utils", debug_assertions))]
std::thread_local! {
    #[doc(hidden)]
    pub static TEST_SLOT_FIELDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Bind a column exactly as evaluation does, using authoritative [`ColumnId`] when bound and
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

pub(super) struct NameIndex<'a> {
    pub(super) by_name: FastMap<&'a str, IndexedSlot>,
    pub(super) by_qualified: FastMap<(&'a str, &'a str), IndexedSlot>,
}

/// Index the first match used by evaluation and whether it is unique enough
/// for a rewrite. A duplicate bound ID must never fall back to a name lookup.
pub struct SchemaSlotIndex<'a> {
    schema: &'a Schema,
    by_id: FastMap<ColumnId, IndexedSlot>,
    all_bound: bool,
    names: OnceCell<NameIndex<'a>>,
}

#[derive(Clone, Copy)]
pub(super) struct IndexedSlot {
    first: usize,
    unique: bool,
}

impl<'a> SchemaSlotIndex<'a> {
    pub fn new(schema: &'a Schema) -> Self {
        #[cfg(any(feature = "test-utils", debug_assertions))]
        TEST_SLOT_FIELDS.set(TEST_SLOT_FIELDS.get() + schema.len());
        let mut by_id = FastMap::with_capacity_and_hasher(schema.len(), Default::default());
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

    pub(super) fn name_index(&self) -> &NameIndex<'a> {
        self.names.get_or_init(|| {
            let mut by_name =
                FastMap::with_capacity_and_hasher(self.schema.len(), Default::default());
            let mut by_qualified = FastMap::default();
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

    pub fn first_by_id(&self, id: ColumnId) -> Option<usize> {
        self.by_id.get(&id).map(|s| s.first)
    }

    fn lookup(&self, id: ColumnId, qualifier: Option<&str>, name: &str) -> Option<IndexedSlot> {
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
        id: ColumnId,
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
            let producer_ids: HashSet<_> = producer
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

// Amortize the index over repeated references in a wide projection. Small
// projections can use a bounded number of direct schema scans.
pub(super) fn projection_resolver<'a>(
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
    let (l, r) = (column_slot(left, ls)?, column_slot(right, rs)?);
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
            func: ScalarFunc::Coalesce,
            args,
            ..
        } => {
            args.iter()
                .all(|arg| column_slot(arg, schema).is_some() || matches!(arg, Expr::Literal(_)))
                && e.is_infallible_with(Some(schema), false, &|f| f == ScalarFunc::Coalesce, None)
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

pub(super) fn resolved_constant<'a>(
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
