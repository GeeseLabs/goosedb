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

//! Join filters and on-disk Bloom filters shared by storage scans.
mod bloom;
mod exact_bitset;

use std::sync::Arc;

pub use bloom::BloomFilter;
pub use bloom::RangeBlock;
pub use bloom::SBBF_BLOCK_BYTES;
pub use bloom::Sbbf256;
pub use bloom::probe_mask_for_hash;
pub use exact_bitset::CompressedBitsetPlan;
pub use exact_bitset::EXACT_BITSET_MAX_SPAN;
pub use exact_bitset::ExactBitset;
pub use exact_bitset::exact_bitset_allowed_with_budget;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::hash::hash_bytes;
use goose_ir::lit;
use goose_ir::types::OrderedF32;
use goose_ir::types::OrderedF64;

use crate::Bitmap;
use crate::FlatVector;
use crate::MutableBuffer;
use crate::SelectivityVector;
use crate::Vector;
use crate::bitmap::combine_nulls;
use crate::concrete::ConcreteFlatView;
use crate::min_max::extremes;
use crate::min_max::integer_extremes;
use crate::min_max::valid_rows;

// Exact keys improve pruning, but their total budget is bounded relative to a Bloom-only filter.
const EXACT_FILTER_BUDGET_MULTIPLIER: usize = 4;

/// Integer width tag for [`RuntimeFilterKind::Int`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntFilterWidth {
    Int32,
    Int64,
}

/// Mutually exclusive membership representation for an integer runtime filter.
#[derive(Debug, Clone, PartialEq)]
pub enum IntMembership {
    RangeOnly,
    Exact(Arc<ExactBitset>),
    Bloom(Arc<BloomFilter>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum RuntimeFilterKind {
    Empty,
    Int {
        width: IntFilterWidth,
        min: i64,
        max: i64,
        membership: IntMembership,
    },
    Range {
        min: ScalarValue,
        max: ScalarValue,
    },
    Utf8 {
        min: String,
        max: String,
        bloom: Arc<BloomFilter>,
    },
}

#[derive(Debug, Clone)]
pub struct RuntimeFilter {
    pub producer_join_id: Option<u64>,
    pub column_name: String,
    pub column_id: Option<ColumnId>,
    pub target_slot: Option<usize>,
    pub kind: RuntimeFilterKind,
    pub estimated_selectivity: f64,
    pub(crate) logical_type: Option<DataType>,
    pub(crate) advisory: bool,
}

impl RuntimeFilter {
    pub fn with_producer_join_id(mut self, id: u64) -> Self {
        self.producer_join_id = Some(id);
        self
    }

    /// Attaches a bound [`ColumnId`] so schema lookups bypass column-name string matching.
    pub fn with_column_id(mut self, id: ColumnId) -> Self {
        self.column_id = (id != ColumnId::UNBOUND).then_some(id);
        self
    }

    /// Attaches a direct schema slot index so scan planning resolves in `O(1)`.
    pub fn with_target_slot(mut self, slot: usize) -> Self {
        self.target_slot = Some(slot);
        self
    }

    /// Attaches the bound [`ColumnId`] from `field`, if present.
    pub fn for_field(self, field: &Field) -> Self {
        self.with_column_id(field.column_id())
    }

    /// Resolves this runtime filter against `schema`, preferring typed `target_slot`, then bound
    /// [`ColumnId`], and falling back to `column_name` only when neither typed identifier is set.
    pub fn resolve_index(&self, schema: &Schema) -> Option<usize> {
        if let Some(slot) = self.target_slot {
            let field = schema.fields.get(slot)?;
            if let Some(id) = self.column_id.filter(|&id| id != ColumnId::UNBOUND)
                && field.column_id() != ColumnId::UNBOUND
                && field.column_id() != id
            {
                return schema.index_of_id(id);
            }
            return Some(slot);
        }
        if let Some(id) = self.column_id.filter(|&id| id != ColumnId::UNBOUND) {
            if let Some(idx) = schema.index_of_id(id) {
                return Some(idx);
            }
            if schema
                .fields
                .iter()
                .any(|f| f.column_id() != ColumnId::UNBOUND)
            {
                return None;
            }
        }
        schema.index_of(&self.column_name)
    }

    /// Resolves the target [`Field`] in `schema` via [`Self::resolve_index`].
    pub fn resolve_field<'a>(&self, schema: &'a Schema) -> Option<&'a Field> {
        self.resolve_index(schema).map(|idx| schema.field(idx))
    }

    /// Returns `true` when `self` and `other` target the same column (comparing typed slot /
    /// [`ColumnId`] when available, otherwise `column_name`).
    pub fn same_target(&self, other: &Self) -> bool {
        match (self.target_slot, other.target_slot) {
            (Some(a), Some(b)) => a == b,
            _ => match (
                self.column_id.filter(|&id| id != ColumnId::UNBOUND),
                other.column_id.filter(|&id| id != ColumnId::UNBOUND),
            ) {
                (Some(a), Some(b)) => a == b,
                _ => self.column_name == other.column_name,
            },
        }
    }

    pub fn allocated_bytes(&self) -> usize {
        match &self.kind {
            RuntimeFilterKind::Int { membership, .. } => match membership {
                IntMembership::RangeOnly => 0,
                IntMembership::Exact(b) => b.allocated_bytes(),
                IntMembership::Bloom(b) => b.allocated_bytes(),
            },
            RuntimeFilterKind::Utf8 {
                min, max, bloom, ..
            } => min.capacity() + max.capacity() + bloom.allocated_bytes(),
            RuntimeFilterKind::Range { min, max } => {
                let bytes = |v: &ScalarValue| match v {
                    ScalarValue::Binary(b) => b.capacity(),
                    _ => 0,
                };
                bytes(min).saturating_add(bytes(max))
            }
            RuntimeFilterKind::Empty => 0,
        }
    }

    /// Fill a previously bounded dense integer domain. Reject an incomplete
    /// range or an insufficient reservation before publishing an exact filter.
    fn with_integer_bitset(
        mut self,
        keys: impl Iterator<Item = i64>,
        reserved_bytes: usize,
    ) -> Option<Self> {
        let RuntimeFilterKind::Int {
            min,
            max,
            membership: membership @ IntMembership::RangeOnly,
            ..
        } = &mut self.kind
        else {
            return None;
        };
        let (lo, hi) = (*min, *max);
        let words = usize::try_from(hi.abs_diff(lo) / 64 + 1).ok()?;
        if hi < lo || words > reserved_bytes / 8 {
            return None;
        }
        let mut bits = vec![0u64; words];
        for key in keys {
            let offset = (key as u64).wrapping_sub(lo as u64);
            if offset > hi.abs_diff(lo) {
                return None;
            }
            bits[(offset / 64) as usize] |= 1 << (offset % 64);
        }
        *membership = IntMembership::Exact(Arc::new(bits.into()));
        Some(self)
    }

    #[cfg(feature = "test-utils")]
    pub fn with_integer_bloom(
        self,
        keys: impl Iterator<Item = i64>,
        distinct: usize,
    ) -> Option<Self> {
        self.with_integer_bloom_budget(keys, distinct, 0)
    }

    pub fn with_bloom(mut self, filter: BloomFilter) -> Option<Self> {
        let RuntimeFilterKind::Int { membership, .. } = &mut self.kind else {
            return None;
        };
        *membership = IntMembership::Bloom(Arc::new(filter));
        Some(self)
    }

    pub fn with_integer_bloom_budget(
        mut self,
        keys: impl Iterator<Item = i64>,
        distinct: usize,
        sparse_bytes: usize,
    ) -> Option<Self> {
        let RuntimeFilterKind::Int { membership, .. } = &mut self.kind else {
            return None;
        };
        *membership = IntMembership::Bloom(Arc::new(BloomFilter::from_integer_keys(
            keys,
            distinct,
            sparse_bytes,
        )));
        Some(self)
    }

    /// A complete, sorted set in the same unit as the signed integer scan column.
    pub fn sorted_integer_keys(&self, data_type: &DataType) -> Option<&[i64]> {
        if !matches!(data_type, DataType::Int32 | DataType::Int64)
            || self.logical_type.as_ref().is_some_and(|ty| ty != data_type)
        {
            return None;
        }
        match &self.kind {
            RuntimeFilterKind::Int {
                membership: IntMembership::Bloom(b),
                ..
            } if !b.sorted_keys().is_empty() => Some(b.sorted_keys()),
            _ => None,
        }
    }

    pub fn logical_type(&self) -> Option<&DataType> {
        self.logical_type.as_ref()
    }

    pub fn is_advisory(&self) -> bool {
        self.advisory
    }
    pub fn empty(column_name: impl Into<String>) -> Self {
        Self {
            producer_join_id: None,
            column_name: column_name.into(),
            column_id: None,
            target_slot: None,
            kind: RuntimeFilterKind::Empty,
            estimated_selectivity: 0.0,
            logical_type: None,
            advisory: false,
        }
    }

    fn target_logical_type(target: &DataType) -> Option<DataType> {
        match target {
            DataType::Date32 | DataType::TimestampMicros | DataType::Decimal(..) => {
                Some(target.clone())
            }
            _ => None,
        }
    }

    pub fn empty_for_type(column_name: impl Into<String>, target: &DataType) -> Self {
        let mut rf = Self::empty(column_name);
        rf.logical_type = Self::target_logical_type(target);
        rf
    }

    /// Membership will be checked again by a downstream join.
    pub fn advisory(mut self) -> Self {
        self.advisory = true;
        self
    }

    pub fn with_selectivity(mut self, sel: f64) -> Self {
        self.estimated_selectivity = sel.clamp(0.0, 1.0);
        self
    }

    /// Attaches a logical type (e.g. `Date32`, `TimestampMicros`) for typed zone-map bounds.
    pub fn with_logical_type(mut self, dt: DataType) -> Self {
        self.logical_type = Some(dt);
        self
    }

    #[cfg(feature = "test-utils")]
    pub fn is_date32(&self) -> bool {
        self.logical_type == Some(DataType::Date32)
    }

    /// Constructs a range or exact-bitset integer runtime filter for `target`,
    /// attaching `logical_type` for `Date32`, `TimestampMicros`, and `Decimal`.
    pub fn from_int_domain(
        column_name: impl Into<String>,
        target: &DataType,
        min: i64,
        max: i64,
        exact_bitset: Option<ExactBitset>,
        estimated_selectivity: f64,
    ) -> Option<Self> {
        let membership = exact_bitset
            .map(Arc::new)
            .map_or(IntMembership::RangeOnly, IntMembership::Exact);
        let width = match target {
            DataType::Int32 | DataType::Date32 => {
                i32::try_from(min).ok()?;
                i32::try_from(max).ok()?;
                IntFilterWidth::Int32
            }
            DataType::Int64 | DataType::TimestampMicros | DataType::Decimal(..) => {
                IntFilterWidth::Int64
            }
            _ => return None,
        };
        Some(Self {
            producer_join_id: None,
            column_name: column_name.into(),
            column_id: None,
            target_slot: None,
            kind: RuntimeFilterKind::Int {
                width,
                min,
                max,
                membership,
            },
            estimated_selectivity: estimated_selectivity.clamp(0.0, 1.0),
            logical_type: Self::target_logical_type(target),
            advisory: false,
        })
    }

    /// Constructs a min/max range-only Int32/Date32 runtime filter (no Bloom/bitset allocation).
    #[cfg(feature = "test-utils")]
    pub fn from_i32_range(col: impl Into<String>, min: i32, max: i32, sel: f64) -> Self {
        Self::from_int_domain(col, &DataType::Int32, min.into(), max.into(), None, sel)
            .expect("i32 bounds fit Int32 domain")
    }

    /// Constructs a min/max range-only Int64/TimestampMicros runtime filter.
    #[cfg(feature = "test-utils")]
    pub fn from_i64_range(col: impl Into<String>, min: i64, max: i64, sel: f64) -> Self {
        Self::from_int_domain(col, &DataType::Int64, min, max, None, sel)
            .expect("i64 bounds fit Int64 domain")
    }

    #[cfg(feature = "test-utils")]
    pub fn from_date32_keys(column_name: impl Into<String>, keys: &[i32]) -> Self {
        Self::from_i32_keys(column_name, keys).with_logical_type(DataType::Date32)
    }

    /// Returns true if this filter has zero false positives and zero false negatives
    /// (i.e. `Empty` or a complete bitset over `[min..=max]` with NULL rejection).
    #[inline]
    pub fn is_exact(&self) -> bool {
        match &self.kind {
            RuntimeFilterKind::Empty => true,
            RuntimeFilterKind::Int {
                min,
                max,
                membership: IntMembership::Exact(words),
                ..
            } => bitset_covers_range(*min, *max, words),
            _ => false,
        }
    }

    /// Narrow exchange summaries encode exact offsets. Bloom summaries, explicit or
    /// wider than their ring, store a fixed-size blocked Bloom in the same words,
    /// shared across scan readers.
    pub fn from_exchange_keys(field: &goose_ir::Field, set: &goose_ir::ScanKeySet) -> Self {
        Self::try_from_exchange_keys(field, set).unwrap_or_else(|| {
            // An unusable exchange domain cannot exclude any non-null key.
            Self::from_int_domain(&field.name, &DataType::Int64, i64::MIN, i64::MAX, None, 1.0)
                .expect("full signed range fits Int64")
        })
    }

    /// Skip unsupported scan fields and bounds outside the target domain.
    pub fn try_from_exchange_keys(
        field: &goose_ir::Field,
        set: &goose_ir::ScanKeySet,
    ) -> Option<Self> {
        if set.base > set.max {
            return None;
        }
        let span = set.max.abs_diff(set.base);
        let capacity = set.words.len() as u64 * 64;
        let is_bloom = set.is_bloom || span >= capacity;
        let bitset = (!is_bloom).then(|| set.words.clone().into());
        let filter = Self::from_int_domain(
            &field.name,
            &field.data_type,
            set.base,
            set.max,
            bitset,
            1.0,
        )?;
        // Exact bitsets can have any length. Only a valid ring can be probed as a Bloom.
        if is_bloom && !set.words.len().is_power_of_two() {
            return Some(filter);
        }
        let occupied: u64 = set.words.iter().map(|w| u64::from(w.count_ones())).sum();
        let domain = if is_bloom { capacity } else { span + 1 };
        let density = occupied as f64 / domain as f64;
        if is_bloom {
            filter
                .with_selectivity(density.powi(3))
                .with_bloom(BloomFilter::from_blocks(set.words.clone()))
        } else {
            Some(filter.with_selectivity(density))
        }
    }

    /// Constructs an exact Int32/Date32 bitset runtime filter from precomputed bounds & bitset.
    #[cfg(feature = "test-utils")]
    pub fn from_exact_i32_bitset(
        col: impl Into<String>,
        min: i32,
        max: i32,
        bitset: impl Into<ExactBitset>,
        sel: f64,
    ) -> Self {
        Self::from_int_domain(
            col,
            &DataType::Int32,
            min.into(),
            max.into(),
            Some(bitset.into()),
            sel,
        )
        .expect("i32 bounds fit Int32 domain")
    }

    /// Constructs an exact Int64 bitset runtime filter from precomputed bounds & bitset.
    #[cfg(feature = "test-utils")]
    pub fn from_exact_i64_bitset(
        col: impl Into<String>,
        min: i64,
        max: i64,
        bitset: impl Into<ExactBitset>,
        sel: f64,
    ) -> Self {
        Self::from_int_domain(col, &DataType::Int64, min, max, Some(bitset.into()), sel)
            .expect("i64 bounds fit Int64 domain")
    }

    #[cfg(feature = "test-utils")]
    pub fn from_i32_keys(column_name: impl Into<String>, keys: &[i32]) -> Self {
        Self::from_integer_keys(
            column_name.into(),
            keys,
            true,
            ((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8),
        )
    }

    #[cfg(feature = "test-utils")]
    pub fn from_i64_keys(column_name: impl Into<String>, keys: &[i64]) -> Self {
        Self::from_integer_keys(
            column_name.into(),
            keys,
            false,
            ((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8),
        )
    }

    fn from_integer_keys<T: Copy + Into<i64>>(
        column_name: String,
        keys: &[T],
        narrow: bool,
        max_exact_bytes: usize,
    ) -> Self {
        let Some(first) = keys.first().copied().map(Into::into) else {
            return Self::empty(column_name);
        };
        let values = || keys.iter().copied().map(Into::into);
        let (min, max) = values().fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v)));
        let span = i128::from(max) - i128::from(min);
        let sel = (keys.len() as f64 / (span + 1) as f64).clamp(1e-5, 1.0);
        let ty = if narrow {
            &DataType::Int32
        } else {
            &DataType::Int64
        };
        let range = Self::from_int_domain(column_name, ty, min, max, None, sel)
            .expect("integer keys fit target width");
        let exact_cap = max_exact_bytes.min(((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8));
        if exact_bitset_allowed_with_budget(span, keys.len(), exact_cap)
            && let Some(exact) = range.clone().with_integer_bitset(values(), exact_cap)
        {
            return exact;
        }
        range
            .with_integer_bloom_budget(
                values(),
                keys.len(),
                BloomFilter::sparse_key_bytes(keys.len()),
            )
            .expect("integer range accepts integer Bloom")
    }

    #[cfg(feature = "test-utils")]
    pub fn from_str_keys<'a>(
        column_name: impl Into<String>,
        keys: impl ExactSizeIterator<Item = &'a str> + Clone,
    ) -> Self {
        let count = keys.len();
        Self::from_str_keys_with_distinct(column_name, keys, count)
    }

    pub fn from_str_keys_with_distinct<'a>(
        column_name: impl Into<String>,
        keys: impl Iterator<Item = &'a str>,
        distinct: usize,
    ) -> Self {
        let column_name = column_name.into();
        if distinct == 0 {
            return Self::empty(column_name);
        }
        let mut bloom = BloomFilter::with_expected_keys(distinct);
        let mut min: Option<&str> = None;
        let mut max: Option<&str> = None;
        for s in keys {
            bloom.insert_hash(hash_bytes(s.as_bytes()));
            min = Some(min.map_or(s, |v| v.min(s)));
            max = Some(max.map_or(s, |v| v.max(s)));
        }
        Self {
            producer_join_id: None,
            column_name,
            column_id: None,
            target_slot: None,
            kind: RuntimeFilterKind::Utf8 {
                min: min.unwrap_or_default().to_owned(),
                max: max.unwrap_or_default().to_owned(),
                bloom: Arc::new(bloom),
            },
            estimated_selectivity: 0.25,
            logical_type: None,
            advisory: false,
        }
    }

    /// Zone-map filter expression pushed into Parquet/Iceberg metadata pruning.
    #[cfg(feature = "test-utils")]
    pub fn to_zone_map_expr(&self) -> Expr {
        self.build_zone_map_expr(None, self.logical_type.as_ref())
    }

    pub fn to_zone_map_expr_for_schema(&self, schema: &Schema) -> Expr {
        let field = self.resolve_field(schema);
        let dt = field.map(|f| &f.data_type);
        self.build_zone_map_expr(field, dt.or(self.logical_type.as_ref()))
    }

    /// Signed integers compare across widths. Temporal keys require their native width,
    /// and decimal coefficients are comparable only at the same scale.
    fn accepts_type(&self, target: &DataType) -> bool {
        let tag = self.logical_type.as_ref();
        let RuntimeFilterKind::Int { width, .. } = self.kind else {
            return tag.is_none_or(|ty| ty == target);
        };
        match target {
            DataType::Int32 | DataType::Int64 => tag.is_none(),
            DataType::Date32 => width == IntFilterWidth::Int32 && tag.is_none_or(|ty| ty == target),
            DataType::TimestampMicros => {
                width == IntFilterWidth::Int64 && tag.is_none_or(|ty| ty == target)
            }
            DataType::Decimal(_, scale) => {
                width == IntFilterWidth::Int64
                    && matches!(tag, Some(DataType::Decimal(_, s)) if s == scale)
            }
            _ => false,
        }
    }

    fn build_zone_map_expr(&self, field: Option<&Field>, ty: Option<&DataType>) -> Expr {
        if ty.is_some_and(|target| !self.accepts_type(target)) {
            return lit(true);
        }
        let target_col = || match field {
            Some(f) => col_ref(f),
            None => col(&self.column_name),
        };
        let bound = |v: i64, width: IntFilterWidth| match self.logical_type.as_ref().or(ty) {
            Some(DataType::Decimal(p, s)) => ScalarValue::Decimal128(v.into(), *p, *s),
            Some(DataType::Date32) => ScalarValue::Date32(v as i32),
            Some(DataType::TimestampMicros) => ScalarValue::TimestampMicros(v),
            _ if width == IntFilterWidth::Int32 => ScalarValue::Int32(v as i32),
            _ => ScalarValue::Int64(v),
        };
        let sparse = match &self.kind {
            RuntimeFilterKind::Int {
                width,
                membership: IntMembership::Bloom(b),
                ..
            } => Some((b.sorted_keys(), *width)),
            _ => None,
        };
        if let Some((keys, width)) =
            sparse.filter(|(keys, _)| BloomFilter::sparse_key_bytes(keys.len()) != 0)
        {
            return Expr::InList {
                expr: Box::new(target_col()),
                list: keys.iter().map(|&v| lit(bound(v, width))).collect(),
                negated: false,
            };
        }
        let (lo, hi) = match &self.kind {
            RuntimeFilterKind::Empty => return lit(false),
            RuntimeFilterKind::Int {
                width, min, max, ..
            } => (bound(*min, *width), bound(*max, *width)),
            RuntimeFilterKind::Range { min, max } => (min.clone(), max.clone()),
            RuntimeFilterKind::Utf8 { min, max, .. } => (
                ScalarValue::Utf8(min.clone()),
                ScalarValue::Utf8(max.clone()),
            ),
        };
        if lo == hi {
            target_col().eq(lit(lo))
        } else {
            Expr::Between {
                expr: Box::new(target_col()),
                negated: false,
                low: Box::new(lit(lo)),
                high: Box::new(lit(hi)),
            }
        }
    }

    /// Build one necessary membership predicate from compact, typed batches.
    /// Decimal coefficients use the probe's scale and must fit the integer filter.
    pub fn from_key_vectors(name: &str, target: &DataType, inputs: &[FlatVector]) -> Option<Self> {
        Self::from_key_vectors_with_budget(
            name,
            target,
            inputs,
            ((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8),
        )
    }

    /// Build one necessary membership predicate while bounding any exact bitset to
    /// `max_exact_bytes`.
    pub fn from_key_vectors_with_budget(
        name: &str,
        target: &DataType,
        inputs: &[FlatVector],
        max_exact_bytes: usize,
    ) -> Option<Self> {
        if matches!(
            target,
            DataType::Binary
                | DataType::Int8
                | DataType::Int16
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        ) && inputs.iter().all(|input| {
            let source = input.data_type();
            source == *target
                || (source.is_integer()
                    && target.is_integer()
                    && source.is_signed_integer() == target.is_signed_integer()
                    && source.nominal_byte_width() >= target.nominal_byte_width())
        }) {
            let bounds = if *target == DataType::Binary {
                let lanes = inputs.iter().filter_map(|input| match input {
                    FlatVector::Binary { views, buffers, .. } => {
                        Some(valid_rows(input, None).map(|row| views[row].0.as_bytes(buffers)))
                    }
                    _ => None,
                });
                extremes(lanes.flatten(), |a, b| a.cmp(b)).map(|(min, max)| {
                    (
                        ScalarValue::Binary(min.to_vec()),
                        ScalarValue::Binary(max.to_vec()),
                    )
                })
            } else {
                // A wider key outside the target type equals no probe value.
                let representable = integer_limits(target)?;
                let limits = |value: &i128| representable.contains(value);
                let (min, max) = inputs
                    .iter()
                    .filter_map(|input| integer_extremes(input, limits))
                    .reduce(|(lo, hi), (min, max)| (lo.min(min), hi.max(max)))
                    .unzip();
                min.zip(max)
                    .map(|(min, max)| -> Result<_, goose_ir::IrError> {
                        Ok((
                            ScalarValue::from_integer(min, target)?,
                            ScalarValue::from_integer(max, target)?,
                        ))
                    })
                    .transpose()
                    .ok()?
            };
            return Some(match bounds {
                Some((min, max)) => Self {
                    producer_join_id: None,
                    column_name: name.to_owned(),
                    column_id: None,
                    target_slot: None,
                    kind: RuntimeFilterKind::Range { min, max },
                    estimated_selectivity: 0.5,
                    logical_type: Some(target.clone()),
                    advisory: false,
                },
                None => Self::empty(name),
            });
        }
        let mut i32s = Vec::new();
        let mut i64s = Vec::new();
        let mut strings = Vec::new();
        for input in inputs {
            let valid = input.nulls();
            let rows = (0..input.len()).filter(|&r| valid.is_none_or(|v| v.is_set(r)));
            match (target, input) {
                (DataType::Int32, FlatVector::Int32 { values, .. })
                | (DataType::Date32, FlatVector::Date32 { values, .. }) => {
                    i32s.extend(rows.map(|r| values[r]))
                }
                (DataType::Int64, FlatVector::Int64 { values, .. })
                | (DataType::TimestampMicros, FlatVector::TimestampMicros { values, .. }) => {
                    i64s.extend(rows.map(|r| values[r]))
                }
                (DataType::Int32, FlatVector::Int64 { values, .. }) => {
                    i32s.extend(rows.filter_map(|r| i32::try_from(values[r]).ok()))
                }
                (DataType::Int64, FlatVector::Int32 { values, .. }) => {
                    i64s.extend(rows.map(|r| i64::from(values[r])))
                }
                (
                    DataType::Decimal(p, s),
                    FlatVector::Decimal128 {
                        values,
                        precision,
                        scale,
                        ..
                    },
                ) if s == scale => {
                    let limit = (p < precision).then(|| 10u128.pow((*p).into()));
                    for r in rows {
                        if limit.is_none_or(|bound| values[r].unsigned_abs() < bound) {
                            i64s.push(i64::try_from(values[r]).ok()?);
                        }
                    }
                }
                (DataType::Utf8, FlatVector::Utf8 { views, buffers, .. }) => {
                    strings.extend(rows.map(|r| views[r].as_str(buffers)))
                }
                _ => return None,
            }
        }
        let mut filter = match target {
            DataType::Int32 | DataType::Date32 => {
                Self::from_integer_keys(name.to_owned(), &i32s, true, max_exact_bytes)
            }
            DataType::TimestampMicros | DataType::Int64 | DataType::Decimal(..) => {
                Self::from_integer_keys(name.to_owned(), &i64s, false, max_exact_bytes)
            }
            DataType::Utf8 => {
                let count = strings.len();
                Self::from_str_keys_with_distinct(name, strings.into_iter(), count)
            }
            _ => return None,
        };
        filter.logical_type = Self::target_logical_type(target);
        Some(filter)
    }

    /// Vectorized runtime filter evaluation yielding matching active row mask.
    pub fn eval_on_vector(
        &self,
        vec: &Vector,
        active: Option<&SelectivityVector>,
    ) -> SelectivityVector {
        let len = vec.len();
        if len == 0 {
            return SelectivityVector::all(0);
        }
        if let Some(a) = active
            && a.active_count() == 0
        {
            return SelectivityVector::empty(len);
        }
        if matches!(self.kind, RuntimeFilterKind::Empty) {
            return SelectivityVector::empty(len);
        }

        let active_bm = active.and_then(SelectivityVector::bitmap);
        let flat = match vec {
            Vector::Flat(f) => f,
            Vector::Constant(c) => {
                let pass = self.scalar_might_match(c.value());
                return if !pass {
                    SelectivityVector::empty(len)
                } else if let Some(a) = active {
                    a.clone()
                } else {
                    SelectivityVector::all(len)
                };
            }
            Vector::Dictionary(dict) => {
                if dict.values.is_empty() {
                    return SelectivityVector::empty(len);
                }
                let indices = dict.indices.as_slice();
                let valid = dict.nulls.as_ref();
                let active_rows = active.map_or(len, SelectivityVector::active_count);
                if dict.values.len() > active_rows {
                    if let RuntimeFilterKind::Utf8 { min, max, bloom } = &self.kind
                        && let Some(utf8) = dict.values.view::<crate::Utf8Type>()
                    {
                        return SelectivityVector::from_bitmap(eval_words_with_masks(
                            len,
                            active_bm,
                            valid,
                            |i| {
                                utf8.get(indices[i] as usize).is_some_and(|s| {
                                    s >= min.as_str()
                                        && s <= max.as_str()
                                        && bloom.might_contain_hash(hash_bytes(s.as_bytes()))
                                })
                            },
                        ));
                    }
                    if let RuntimeFilterKind::Range { min, max } = &self.kind
                        && let Some(hits) = eval_range(
                            (min, max),
                            &dict.values,
                            Some((indices, valid)),
                            len,
                            active_bm,
                        )
                    {
                        return SelectivityVector::from_bitmap(hits);
                    }
                    return SelectivityVector::from_bitmap(eval_words_with_masks(
                        len,
                        active_bm,
                        valid,
                        |i| self.scalar_might_match(&dict.values.get_scalar(indices[i] as usize)),
                    ));
                }
                let selected = self.eval_on_vector(&dict.values.to_vector(), None);
                if selected.is_empty_selection() {
                    return SelectivityVector::empty(len);
                }
                let Some(matches) = selected.bitmap() else {
                    return combine_nulls(active_bm, valid).map_or_else(
                        || SelectivityVector::all(len),
                        SelectivityVector::from_bitmap,
                    );
                };
                return SelectivityVector::from_bitmap(eval_words_with_masks(
                    len,
                    active_bm,
                    valid,
                    |i| matches.is_set(indices[i] as usize),
                ));
            }
        };

        if let RuntimeFilterKind::Range { min, max } = &self.kind
            && let Some(hits) = eval_range((min, max), flat, None, len, active_bm)
        {
            return SelectivityVector::from_bitmap(hits);
        }
        match (&self.kind, flat) {
            (RuntimeFilterKind::Int { .. }, _) if !self.accepts_type(&flat.data_type()) => {
                combine_nulls(active_bm, flat.nulls()).map_or_else(
                    || SelectivityVector::all(len),
                    SelectivityVector::from_bitmap,
                )
            }
            (
                RuntimeFilterKind::Int {
                    min,
                    max,
                    membership,
                    ..
                },
                FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls },
            ) => eval_int(
                *min,
                *max,
                membership,
                len,
                active_bm,
                nulls.as_ref(),
                |r| Some(i64::from(values[r])),
            ),
            (
                RuntimeFilterKind::Int {
                    min,
                    max,
                    membership,
                    ..
                },
                FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls },
            ) => eval_int(
                *min,
                *max,
                membership,
                len,
                active_bm,
                nulls.as_ref(),
                |r| Some(values[r]),
            ),
            (
                RuntimeFilterKind::Int {
                    min,
                    max,
                    membership,
                    ..
                },
                FlatVector::Decimal128 { values, nulls, .. },
            ) => eval_int(
                *min,
                *max,
                membership,
                len,
                active_bm,
                nulls.as_ref(),
                |r| i64::try_from(values[r]).ok(),
            ),
            (
                RuntimeFilterKind::Utf8 { min, max, bloom },
                FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                    ..
                },
            ) => {
                let v_slice = views.as_slice();
                let bm = eval_words_with_masks(len, active_bm, nulls.as_ref(), |i| {
                    let s = v_slice[i].as_str(buffers);
                    if s < min.as_str() || s > max.as_str() {
                        return false;
                    }
                    bloom.might_contain_hash(hash_bytes(s.as_bytes()))
                });
                SelectivityVector::from_bitmap(bm)
            }
            _ => {
                // Safe scalar fallback if types differ (e.g. Int32 vs Int64 join key)
                let bm = eval_words_with_masks(len, active_bm, None, |i| {
                    self.scalar_might_match(&vec.get_scalar(i))
                });
                SelectivityVector::from_bitmap(bm)
            }
        }
    }

    #[inline]
    fn scalar_might_match(&self, sv: &ScalarValue) -> bool {
        if sv.is_null() {
            return false;
        }
        match (&self.kind, sv) {
            (RuntimeFilterKind::Range { min, max }, value) => {
                value.sql_partial_cmp(min).is_none_or(|ord| ord.is_ge())
                    && value.sql_partial_cmp(max).is_none_or(|ord| ord.is_le())
            }
            (RuntimeFilterKind::Empty, _) => false,
            (
                RuntimeFilterKind::Int {
                    min,
                    max,
                    membership,
                    ..
                },
                value,
            ) => {
                if !self.accepts_type(&value.data_type()) {
                    return true;
                }
                let key = match value {
                    ScalarValue::Int32(v) | ScalarValue::Date32(v) => i64::from(*v),
                    ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => *v,
                    ScalarValue::Decimal128(v, ..) => {
                        let Ok(key) = i64::try_from(*v) else {
                            return false;
                        };
                        key
                    }
                    _ => return true,
                };
                int_might_match(*min, *max, membership, key)
            }
            (RuntimeFilterKind::Utf8 { min, max, bloom }, ScalarValue::Utf8(s)) => {
                if s.as_str() < min.as_str() || s.as_str() > max.as_str() {
                    return false;
                }
                bloom.might_contain_hash(hash_bytes(s.as_bytes()))
            }
            _ => true,
        }
    }
}

#[inline]
fn int_might_match(min: i64, max: i64, membership: &IntMembership, v: i64) -> bool {
    if v < min || v > max {
        return false;
    }
    match membership {
        IntMembership::RangeOnly => true,
        IntMembership::Exact(bs) => bs.might_contain_offset((v as u64).wrapping_sub(min as u64)),
        IntMembership::Bloom(bf) => bf.might_contain_i64(v),
    }
}

fn eval_int(
    min: i64,
    max: i64,
    membership: &IntMembership,
    len: usize,
    active: Option<&Bitmap>,
    valid: Option<&Bitmap>,
    at: impl Fn(usize) -> Option<i64>,
) -> SelectivityVector {
    let checked = |r| at(r).filter(|&v| v >= min && v <= max);
    let mask = match membership {
        IntMembership::Exact(bits) => eval_words_with_masks(len, active, valid, |r| {
            checked(r)
                .is_some_and(|v| bits.might_contain_offset((v as u64).wrapping_sub(min as u64)))
        }),
        IntMembership::Bloom(bloom) => eval_words_with_masks(len, active, valid, |r| {
            checked(r).is_some_and(|v| bloom.might_contain_i64(v))
        }),
        IntMembership::RangeOnly => {
            eval_words_with_masks(len, active, valid, |r| checked(r).is_some())
        }
    };
    SelectivityVector::from_bitmap(mask)
}

/// Values of an integer type.
fn integer_limits(target: &DataType) -> Option<std::ops::RangeInclusive<i128>> {
    let bits = target.integer_bits()?;
    Some(if target.is_signed_integer() {
        -(1 << (bits - 1))..=(1 << (bits - 1)) - 1
    } else {
        0..=(1 << bits) - 1
    })
}

/// Tests lanes of `flat` against an inclusive range without building scalars. With `codes`, row
/// `i` reads the dictionary entry `codes[i]`. Returns `None` for type pairs whose comparison
/// needs a conversion.
fn eval_range(
    (min, max): (&ScalarValue, &ScalarValue),
    flat: &FlatVector,
    codes: Option<(&[u32], Option<&Bitmap>)>,
    len: usize,
    active: Option<&Bitmap>,
) -> Option<Bitmap> {
    let entry_valid = flat.nulls();
    macro_rules! select {
        (|$row:ident| $test:expr) => {
            match codes {
                None => eval_words_with_masks(len, active, entry_valid, |$row| $test),
                Some((codes, valid)) => eval_words_with_masks(len, active, valid, |i| {
                    let $row = codes[i] as usize;
                    entry_valid.is_none_or(|v| v.is_set($row)) && $test
                }),
            }
        };
    }
    macro_rules! integers {
        ($values:expr, $ty:ty) => {{
            // Clamping keeps the comparison in the lane type. A range that misses the type
            // altogether is empty.
            let limits = i128::from(<$ty>::MIN)..=i128::from(<$ty>::MAX);
            let lo = min.as_integer()?.max(*limits.start());
            let hi = max.as_integer()?.min(*limits.end());
            if lo > hi {
                return Some(Bitmap::new_all_unset(len));
            }
            let (lo, hi) = (<$ty>::try_from(lo).ok()?, <$ty>::try_from(hi).ok()?);
            let values = $values.as_slice();
            select!(|row| values[row] >= lo && values[row] <= hi)
        }};
    }
    Some(match (flat, min, max) {
        (FlatVector::Int8 { values, .. }, ..) => integers!(values, i8),
        (FlatVector::Int16 { values, .. }, ..) => integers!(values, i16),
        (FlatVector::Int32 { values, .. }, ..) => integers!(values, i32),
        (FlatVector::Int64 { values, .. }, ..) => integers!(values, i64),
        (FlatVector::UInt8 { values, .. }, ..) => integers!(values, u8),
        (FlatVector::UInt16 { values, .. }, ..) => integers!(values, u16),
        (FlatVector::UInt32 { values, .. }, ..) => integers!(values, u32),
        (FlatVector::UInt64 { values, .. }, ..) => integers!(values, u64),
        (FlatVector::Date32 { values, .. }, ScalarValue::Date32(lo), ScalarValue::Date32(hi)) => {
            select!(|row| values[row] >= *lo && values[row] <= *hi)
        }
        (
            FlatVector::TimestampMicros { values, .. },
            ScalarValue::TimestampMicros(lo),
            ScalarValue::TimestampMicros(hi),
        ) => select!(|row| values[row] >= *lo && values[row] <= *hi),
        (
            FlatVector::Float32 { values, .. },
            ScalarValue::Float32(lo),
            ScalarValue::Float32(hi),
        ) => {
            let (lo, hi) = (OrderedF32(*lo), OrderedF32(*hi));
            select!(|row| (lo..=hi).contains(&OrderedF32(values[row])))
        }
        (
            FlatVector::Float64 { values, .. },
            ScalarValue::Float64(lo),
            ScalarValue::Float64(hi),
        ) => {
            let (lo, hi) = (OrderedF64(*lo), OrderedF64(*hi));
            select!(|row| (lo..=hi).contains(&OrderedF64(values[row])))
        }
        (
            FlatVector::Decimal128 { values, scale, .. },
            ScalarValue::Decimal128(lo, _, lo_scale),
            ScalarValue::Decimal128(hi, _, hi_scale),
        ) if scale == lo_scale && scale == hi_scale => {
            select!(|row| values[row] >= *lo && values[row] <= *hi)
        }
        (FlatVector::Utf8 { views, buffers, .. }, ScalarValue::Utf8(lo), ScalarValue::Utf8(hi)) => {
            select!(|row| {
                let value = views[row].as_bytes(buffers);
                value >= lo.as_bytes() && value <= hi.as_bytes()
            })
        }
        (
            FlatVector::Binary { views, buffers, .. },
            ScalarValue::Binary(lo),
            ScalarValue::Binary(hi),
        ) => select!(|row| {
            let value = views[row].0.as_bytes(buffers);
            value >= lo.as_slice() && value <= hi.as_slice()
        }),
        _ => return None,
    })
}

fn bitset_covers_range(min: i64, max: i64, words: &ExactBitset) -> bool {
    min <= max && words.covers_offset((max as u64).wrapping_sub(min as u64))
}

#[inline]
fn eval_words_with_masks(
    len: usize,
    active_bm: Option<&Bitmap>,
    nulls_bm: Option<&Bitmap>,
    mut pred: impl FnMut(usize) -> bool,
) -> Bitmap {
    let nw = len.div_ceil(64);
    let mut words = MutableBuffer::<u64>::with_capacity(nw);
    let full_chunks = len / 64;

    for w_idx in 0..full_chunks {
        let base_mask = match (active_bm, nulls_bm) {
            (Some(a), Some(n)) => a.get_word(w_idx) & n.get_word(w_idx),
            (Some(a), None) => a.get_word(w_idx),
            (None, Some(n)) => n.get_word(w_idx),
            (None, None) => u64::MAX,
        };
        if base_mask == 0 {
            words.push(0);
            continue;
        }
        let base = w_idx * 64;
        let mut word = 0u64;
        if active_bm.is_none() && nulls_bm.is_none() {
            for bit in 0..64 {
                word |= u64::from(pred(base + bit)) << bit;
            }
        } else {
            let mut rem = base_mask;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                word |= u64::from(pred(base + bit)) << bit;
            }
        }
        words.push(word);
    }

    let tail = len % 64;
    if tail != 0 {
        let w_idx = full_chunks;
        let base_mask = match (active_bm, nulls_bm) {
            (Some(a), Some(n)) => a.get_word(w_idx) & n.get_word(w_idx),
            (Some(a), None) => a.get_word(w_idx),
            (None, Some(n)) => n.get_word(w_idx),
            (None, None) => (1u64 << tail) - 1,
        };
        if base_mask == 0 {
            words.push(0);
        } else {
            let base = full_chunks * 64;
            let mut word = 0u64;
            let mut rem = base_mask;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                word |= u64::from(pred(base + bit)) << bit;
            }
            words.push(word);
        }
    }

    Bitmap::from_raw_words(words.freeze(), len)
}
