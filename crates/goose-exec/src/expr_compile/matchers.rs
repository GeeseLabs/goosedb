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

use std::borrow::Borrow;
use std::hash::BuildHasher;
use std::hash::Hash;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::VariantRef;
use goose_ir::VariantValue;
use goose_ir::hash::TableHashState;
use goose_ir::hash::TableSet;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::expr_compile::eval;
use crate::primitives::open_addr::EMPTY_SLOT;
use crate::primitives::open_addr::next_capacity;
use crate::primitives::open_addr::probe_slot;

#[derive(Debug, Clone)]
pub enum Lookup<T> {
    Tiny(Vec<T>),
    Hash(TableSet<T>),
}

impl<T: Ord + Hash> Lookup<T> {
    pub fn approx_memory_bytes(&self, payload: impl Fn(&T) -> usize) -> usize {
        match self {
            Self::Tiny(v) => v.capacity() * size_of::<T>() + v.iter().map(payload).sum::<usize>(),
            Self::Hash(h) => {
                h.capacity() * (size_of::<T>() + 1) + h.iter().map(payload).sum::<usize>()
            }
        }
    }

    pub fn new(mut keys: Vec<T>) -> Self {
        keys.sort_unstable();
        keys.dedup();
        Self::sorted(keys)
    }

    fn sorted(keys: Vec<T>) -> Self {
        if keys.len() <= 4 {
            Self::Tiny(keys)
        } else {
            Self::Hash(keys.into_iter().collect())
        }
    }

    pub fn contains<Q: Eq + Hash + ?Sized>(&self, value: &Q) -> bool
    where
        T: Borrow<Q>,
    {
        match self {
            Self::Tiny(keys) => keys
                .iter()
                .any(|key| <T as Borrow<Q>>::borrow(key) == value),
            Self::Hash(keys) => keys.contains(value),
        }
    }
}

#[derive(Debug, Clone)]
pub enum VariantLookup {
    Tiny(Vec<VariantValue>),
    Hash {
        slots: Vec<u32>,
        hashes: Vec<u64>,
        keys: Vec<VariantValue>,
        hasher: TableHashState,
    },
}

impl VariantLookup {
    pub fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::Tiny(keys) => {
                keys.capacity() * size_of::<VariantValue>()
                    + keys.iter().map(|v| v.as_bytes().len()).sum::<usize>()
            }
            Self::Hash {
                slots,
                hashes,
                keys,
                ..
            } => {
                slots.capacity() * size_of::<u32>()
                    + hashes.capacity() * size_of::<u64>()
                    + keys.capacity() * size_of::<VariantValue>()
                    + keys.iter().map(|v| v.as_bytes().len()).sum::<usize>()
            }
        }
    }

    pub fn new(mut keys: Vec<VariantValue>) -> Self {
        keys.sort_unstable();
        keys.dedup();
        if keys.len() <= 4 {
            return Self::Tiny(keys);
        }
        let hasher = TableHashState::default();
        let cap = next_capacity::<u32>(0, keys.len().saturating_mul(2).max(8))
            .expect("Variant IN lookup table capacity overflow");
        let mut slots = vec![EMPTY_SLOT; cap];
        let mut hashes = Vec::with_capacity(keys.len());
        for (idx, key) in keys.iter().enumerate() {
            let h = hasher.hash_one(key.as_ref());
            hashes.push(h);
            let pos = probe_slot(&slots, h, |slot| slot == EMPTY_SLOT);
            slots[pos] = u32::try_from(idx).expect("Variant IN key index fits in u32");
        }
        Self::Hash {
            slots,
            hashes,
            keys,
            hasher,
        }
    }

    #[inline]
    pub fn contains_ref(&self, value: VariantRef<'_>) -> bool {
        match self {
            Self::Tiny(keys) => keys.iter().any(|k| k.as_ref() == value),
            Self::Hash {
                slots,
                hashes,
                keys,
                hasher,
            } => {
                let h = hasher.hash_one(value);
                let pos = probe_slot(slots, h, |slot| {
                    slot == EMPTY_SLOT
                        || (hashes[slot as usize] == h && keys[slot as usize].as_ref() == value)
                });
                slots[pos] != EMPTY_SLOT
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum Storage {
    Number(Lookup<i128>),
    DenseBitset { base: i64, words: Vec<u64> },
    Bytes(Lookup<Vec<u8>>),
    Variant(VariantLookup),
}

impl Storage {
    fn numbers(mut keys: Vec<i128>, dense: bool) -> Self {
        keys.sort_unstable();
        keys.dedup();
        if dense
            && keys.len() > 4
            && let Ok(base) = i64::try_from(keys[0])
            && let Ok(last) = i64::try_from(keys[keys.len() - 1])
            && last.abs_diff(base) <= 65_536
        {
            let mut words = vec![0; (last - base) as usize / 64 + 1];
            for key in keys {
                let offset = (key - i128::from(base)) as usize;
                words[offset / 64] |= 1 << (offset % 64);
            }
            return Self::DenseBitset { base, words };
        }
        Self::Number(Lookup::sorted(keys))
    }

    fn number(&self, key: i128) -> bool {
        match self {
            Self::Number(keys) => keys.contains(&key),
            Self::DenseBitset { base, words } => usize::try_from(key - i128::from(*base))
                .ok()
                .is_some_and(|i| words.get(i / 64).is_some_and(|w| w & (1 << (i % 64)) != 0)),
            _ => false,
        }
    }

    pub fn bytes(&self, s: &[u8]) -> bool {
        matches!(self, Self::Bytes(keys) if keys.contains(s))
    }

    fn scalar(&self, value: &ScalarValue) -> bool {
        match value {
            ScalarValue::Utf8(s) => self.bytes(s.as_bytes()),
            ScalarValue::Binary(s) => self.bytes(s),
            ScalarValue::Variant(v) => {
                matches!(self, Self::Variant(keys) if keys.contains_ref(v.as_ref()))
            }
            _ => number_key(value).is_some_and(|v| self.number(v)),
        }
    }

    pub fn flat(&self, flat: &FlatVector, r: usize) -> bool {
        match flat {
            FlatVector::Utf8 { views, buffers, .. } => self.bytes(views[r].as_bytes(buffers)),
            FlatVector::Binary { views, buffers, .. } => self.bytes(views[r].0.as_bytes(buffers)),
            FlatVector::Variant { slices, arena, .. } => {
                let value = slices[r].as_variant(arena.as_slice());
                matches!(self, Self::Variant(keys) if keys.contains_ref(value))
            }
            FlatVector::Boolean { values, .. } => self.number(i128::from(values.is_set(r))),
            FlatVector::Decimal128 { values, .. } => self.number(values[r]),
            FlatVector::Float32 { values, .. } => {
                self.number(i128::from(canonical_f32_bits(values[r])))
            }
            FlatVector::Float64 { values, .. } => {
                self.number(i128::from(canonical_f64_bits(values[r])))
            }
            other => goose_vector::for_each_ord_int_flat!(
                other,
                |values, _| self.number(i128::from(values[r])),
                unreachable!("non-integer FlatVector variant handled above"),
            ),
        }
    }
}

fn number_key(value: &ScalarValue) -> Option<i128> {
    Some(match value {
        ScalarValue::Boolean(v) => i128::from(*v),
        ScalarValue::Float32(v) => i128::from(canonical_f32_bits(*v)),
        ScalarValue::Float64(v) => i128::from(canonical_f64_bits(*v)),
        ScalarValue::Date32(v) => i128::from(*v),
        ScalarValue::TimestampMicros(v) => i128::from(*v),
        _ => goose_ir::decimal::coefficient(value)?.0,
    })
}

/// Literal `IN` membership shared by compiled programs and the expression interpreter.
#[derive(Debug, Clone)]
pub struct CompiledInSet {
    keys: Storage,
    empty: bool,
    has_null: bool,
    negated: bool,
}

pub fn boolean(len: usize, mut at: impl FnMut(usize) -> Option<bool>) -> Vector {
    let mut values = MutableBitmap::with_capacity(len);
    let mut valid = MutableBitmap::with_capacity(len);
    let mut any_null = false;
    for r in 0..len {
        let value = at(r);
        values.push(value.unwrap_or(false));
        valid.push(value.is_some());
        any_null |= value.is_none();
    }
    Vector::Flat(FlatVector::Boolean {
        values: values.freeze(),
        nulls: any_null.then(|| valid.freeze()),
    })
}

pub fn selected(
    len: usize,
    active: Option<&SelectivityVector>,
    mut at: impl FnMut(usize) -> bool,
) -> SelectivityVector {
    let mut bits = MutableBitmap::new_all_unset(len);
    for row in active
        .unwrap_or(&SelectivityVector::all(len))
        .iter_selected()
    {
        if at(row) {
            bits.set(row);
        }
    }
    SelectivityVector::from_bitmap(bits.freeze())
}

impl CompiledInSet {
    pub fn approx_memory_bytes(&self) -> usize {
        match &self.keys {
            Storage::Number(v) => v.approx_memory_bytes(|_| 0),
            Storage::DenseBitset { words, .. } => words.capacity() * size_of::<u64>(),
            Storage::Bytes(v) => v.approx_memory_bytes(Vec::capacity),
            Storage::Variant(v) => v.approx_memory_bytes(),
        }
    }

    pub fn try_new(input_type: &DataType, list: &[Expr], negated: bool) -> Option<Self> {
        let mut has_null = false;
        let mut numbers = Vec::new();
        let mut bytes = Vec::new();
        let mut variants = Vec::new();
        for item in list {
            let Expr::Literal(v) = item else { return None };
            if v.is_null() {
                has_null = true;
                continue;
            }
            if input_type.is_integer() || matches!(input_type, DataType::Decimal(..)) {
                goose_ir::decimal::coefficient(v)?;
                let cast = v.cast_to(input_type).ok()?;
                if !v.sql_partial_cmp(&cast)?.is_eq() {
                    return None;
                }
                numbers.push(number_key(&cast)?);
            } else {
                if v.data_type() != *input_type {
                    return None;
                }
                match v {
                    ScalarValue::Utf8(s) => bytes.push(s.as_bytes().to_vec()),
                    ScalarValue::Binary(s) => bytes.push(s.clone()),
                    ScalarValue::Variant(v) => variants.push(v.clone()),
                    _ => numbers.push(number_key(v)?),
                }
            }
        }
        let keys = match input_type {
            DataType::Utf8 | DataType::Binary => Storage::Bytes(Lookup::new(bytes)),
            DataType::Variant => Storage::Variant(VariantLookup::new(variants)),
            _ => Storage::numbers(
                numbers,
                input_type.is_integer()
                    || matches!(input_type, DataType::Date32 | DataType::TimestampMicros),
            ),
        };
        Some(Self {
            keys,
            empty: list.is_empty(),
            has_null,
            negated,
        })
    }

    pub fn cost(&self) -> usize {
        match self.keys {
            Storage::Number(Lookup::Hash(_))
            | Storage::Bytes(Lookup::Hash(_))
            | Storage::Variant(VariantLookup::Hash { .. }) => 6,
            _ => 3,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn dense(&self) -> bool {
        matches!(self.keys, Storage::DenseBitset { .. })
    }

    pub fn probe(&self, input: &Vector, row: usize) -> Option<bool> {
        if self.empty {
            return Some(self.negated);
        }
        let found = match input.decoded_row(row)? {
            goose_vector::DecodedRow::Flat(flat, r) => self.keys.flat(flat, r),
            goose_vector::DecodedRow::Constant(sv) => self.keys.scalar(sv),
        };
        (found || !self.has_null).then_some(found != self.negated)
    }

    pub(crate) fn projection_workspace(
        &self,
        input: &Vector,
        active: Option<&SelectivityVector>,
    ) -> usize {
        if input.is_empty() || active.is_some_and(SelectivityVector::is_empty_selection) {
            return 0;
        }
        let masked = active.is_some_and(|m| !m.is_all_selected());
        if self.empty {
            return eval::bitmap_bytes(input.len()) * usize::from(masked);
        }
        match input {
            Vector::Dictionary(d) if d.values.len() < input.len() => {
                let mut bytes = 0usize;
                if masked && d.nulls.is_some() {
                    bytes = bytes.saturating_add(eval::bitmap_bytes(input.len()));
                }
                let dict_bits = eval::bitmap_bytes(d.values.len());
                // Used-code mask plus Boolean values and validity for the flat dictionary entries.
                bytes.saturating_add(dict_bits.saturating_mul(3))
            }
            Vector::Constant(_) => {
                let bits = eval::bitmap_bytes(input.len());
                bits * usize::from(masked && !input.is_empty() && self.probe(input, 0).is_some())
            }
            _ => 2 * eval::bitmap_bytes(input.len()),
        }
    }

    pub fn eval_vector(&self, input: &Vector, active: Option<&SelectivityVector>) -> Vector {
        let len = input.len();
        if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
            return Vector::new_null(DataType::Boolean, len);
        }
        if self.empty {
            return Vector::new_constant(ScalarValue::Boolean(self.negated), len)
                .with_active_rows(active.and_then(SelectivityVector::bitmap))
                .expect("validated mask");
        }
        if let Vector::Constant(_) = input {
            let v = self
                .probe(input, 0)
                .map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean);
            return Vector::new_constant(v, len)
                .with_active_rows(active.and_then(SelectivityVector::bitmap))
                .expect("validated mask");
        }
        if let Vector::Dictionary(d) = input
            && d.values.len() < len
        {
            let (nulls, used) = d.active_codes(active.and_then(SelectivityVector::bitmap));
            let values_vec = d.values.to_vector();
            let values = self.eval_vector(&values_vec, Some(&SelectivityVector::from_bitmap(used)));
            return Vector::from_dictionary(d.indices.clone(), values, nulls)
                .expect("validated dictionary output");
        }
        boolean(len, |r| {
            if active.is_none_or(|m| m.is_selected(r)) {
                self.probe(input, r)
            } else {
                None
            }
        })
    }

    pub(crate) fn filter_workspace(&self, input: &Vector) -> usize {
        let mut bytes = eval::bitmap_bytes(input.len());
        if self.empty || (self.negated && self.has_null) {
            return bytes;
        }
        if let Vector::Dictionary(d) = input
            && d.values.len() < input.len()
        {
            // The used-code mask and the result for those entries overlap the expanded selection.
            bytes = bytes.saturating_add(2 * eval::bitmap_bytes(d.values.len()));
        }
        bytes
    }

    pub fn eval_filter(
        &self,
        input: &Vector,
        active: Option<&SelectivityVector>,
    ) -> SelectivityVector {
        let len = input.len();
        if self.negated && self.has_null
            || len == 0
            || active.is_some_and(SelectivityVector::is_empty_selection)
        {
            return SelectivityVector::empty(len);
        }
        if self.empty {
            return if self.negated {
                active
                    .cloned()
                    .unwrap_or_else(|| SelectivityVector::all(len))
            } else {
                SelectivityVector::empty(len)
            };
        }
        if let Vector::Constant(_) = input {
            return if self.probe(input, 0) == Some(true) {
                active
                    .cloned()
                    .unwrap_or_else(|| SelectivityVector::all(len))
            } else {
                SelectivityVector::empty(len)
            };
        }
        if let Vector::Dictionary(d) = input
            && d.values.len() < len
        {
            let (_, used) = d.active_codes(active.and_then(SelectivityVector::bitmap));
            let values_vec = d.values.to_vector();
            let hits = self.eval_filter(&values_vec, Some(&SelectivityVector::from_bitmap(used)));
            return selected(len, active, |r| {
                d.nulls.as_ref().is_none_or(|m| m.is_set(r))
                    && hits.is_selected(d.indices[r] as usize)
            });
        }
        selected(len, active, |r| self.probe(input, r) == Some(true))
    }
}

#[derive(Debug, Clone)]
pub enum Keys {
    U32 {
        keys: Vec<u32>,
        word_mask: u32,
    },
    U128 {
        keys: Vec<u128>,
        prefix4: Vec<u32>,
        word_mask: u128,
    },
}

#[derive(Debug, Clone)]
pub struct CompiledShortPrefix {
    pub(crate) slot: usize,
    bytes: usize,
    has_null: bool,
    negated: bool,
    keys: Keys,
}

impl CompiledShortPrefix {
    pub fn approx_memory_bytes(&self) -> usize {
        match &self.keys {
            Keys::U32 { keys, .. } => keys.capacity() * size_of::<u32>(),
            Keys::U128 { keys, prefix4, .. } => {
                keys.capacity() * size_of::<u128>() + prefix4.capacity() * size_of::<u32>()
            }
        }
    }

    pub fn try_new(input: &Expr, list: &[Expr], negated: bool, schema: &Schema) -> Option<Self> {
        let Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Substring,
            args,
            ..
        } = input
        else {
            return None;
        };
        let [
            Expr::Column {
                id,
                name,
                qualifier,
                data_type: DataType::Utf8,
            },
            start,
            length,
        ] = args.as_slice()
        else {
            return None;
        };
        let integer = |arg: &Expr| match arg {
            Expr::Literal(ScalarValue::Int64(n)) => Some(*n),
            Expr::Literal(ScalarValue::Int32(n)) => Some(i64::from(*n)),
            _ => None,
        };
        let length = integer(length)?;
        if integer(start)? != 1 || !(1..=12).contains(&length) {
            return None;
        }
        let mut bytes = 0;
        let mut keys128 = Vec::new();
        let mut has_null = false;
        for item in list {
            match item {
                Expr::Literal(ScalarValue::Utf8(s))
                    if s.len() <= 12
                        && s.chars().count() == length as usize
                        && (bytes == 0 || bytes == s.len()) =>
                {
                    bytes = s.len();
                    let mut word = [0u8; 16];
                    word[..bytes].copy_from_slice(s.as_bytes());
                    keys128.push(u128::from_le_bytes(word));
                }
                Expr::Literal(v) if v.is_null() => has_null = true,
                _ => return None,
            }
        }
        if keys128.is_empty() {
            return None;
        }
        let slot = schema.resolve_column(*id, qualifier.as_deref(), name)?;
        keys128.sort_unstable();
        keys128.dedup();
        let mut prefix4: Vec<_> = keys128.iter().map(|&k| k as u32).collect();
        prefix4.sort_unstable();
        prefix4.dedup();
        let keys = if bytes <= 4 {
            Keys::U32 {
                keys: prefix4,
                word_mask: u32::MAX >> (8 * (4 - bytes)),
            }
        } else {
            Keys::U128 {
                keys: keys128,
                prefix4,
                word_mask: u128::MAX >> (8 * (16 - bytes)),
            }
        };
        Some(Self {
            slot,
            bytes,
            has_null,
            negated,
            keys,
        })
    }

    pub fn probe<'a>(&'a self, input: &'a Vector) -> Option<impl Fn(usize) -> Option<bool> + 'a> {
        let (values, dict) = match input {
            Vector::Dictionary(d) => (d.values.as_ref(), Some(d)),
            Vector::Flat(f) => (f, None),
            Vector::Constant(_) => return None,
        };
        let FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            ..
        } = values
        else {
            return None;
        };
        Some(move |row: usize| {
            let i = if let Some(d) = dict {
                if d.nulls.as_ref().is_some_and(|m| !m.is_set(row)) {
                    return None;
                }
                d.indices[row] as usize
            } else {
                row
            };
            if nulls.as_ref().is_some_and(|m| !m.is_set(i)) {
                return None;
            }
            let view = &views[i];
            let prefix = view.prefix_u32_le();
            let found = view.len >= self.bytes as u32
                && match &self.keys {
                    Keys::U32 { keys, word_mask } => {
                        keys.binary_search(&(prefix & word_mask)).is_ok()
                    }
                    Keys::U128 {
                        keys,
                        prefix4,
                        word_mask,
                    } => {
                        if view.is_inline() {
                            let word = (u128::from(prefix)
                                | (u128::from(view.payload_u64_le()) << 32))
                                & word_mask;
                            keys.binary_search(&word).is_ok()
                        } else if prefix4.binary_search(&prefix).is_ok() {
                            let mut word = [0u8; 16];
                            word[..self.bytes]
                                .copy_from_slice(&view.as_bytes(buffers)[..self.bytes]);
                            keys.binary_search(&u128::from_le_bytes(word)).is_ok()
                        } else {
                            false
                        }
                    }
                };
            (found || !self.has_null).then_some(found != self.negated)
        })
    }

    pub fn eval_vector(&self, batch: &RowVector) -> Option<Vector> {
        self.eval_input(batch.column(self.slot))
    }

    pub(crate) fn eval_input(&self, input: &Vector) -> Option<Vector> {
        Some(boolean(input.len(), self.probe(input)?))
    }

    pub(crate) fn eval_filter_input(
        &self,
        input: &Vector,
        active: Option<&SelectivityVector>,
    ) -> Option<SelectivityVector> {
        if self.negated && self.has_null {
            return Some(SelectivityVector::empty(input.len()));
        }
        let probe = self.probe(input)?;
        Some(selected(input.len(), active, |r| probe(r) == Some(true)))
    }
}
