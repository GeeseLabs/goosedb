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

//! Fast paths for ordered prefix-scan window aggregates and packed partition sorting.
//!
//! 1. **Batch-ordered prefix scan**: when input batches are already locally ordered and
//!    non-overlapping on the single `ORDER BY` key, skips full row sorting, batch concatenation,
//!    peer vector materialization, and input payload gathers, computing exact prefix aggregates in
//!    two parallel passes directly over the ordered batches.
//! 2. **Parallel radix sort and packed prefix scan**: when input is unsorted, builds packed `(u64,
//!    u32)` sort keys in parallel, checks for pre-sorted runs, sorts with a parallel MSD pass and a
//!    per-bucket LSD radix sort, and evaluates prefix aggregates directly over the sorted packed
//!    slice without materializing a `Vec<Range<usize>>` peer list.

use std::mem::MaybeUninit;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering as AtomicOrdering;

use goose_ir::DataType;
use goose_ir::FrameBound;
use goose_ir::WindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFunc;
use goose_ir::properties::column_slot;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::DecimalAverage;
use crate::operators::hash_agg::WideDecimal;
use crate::operators::window::PackedCol;
use crate::operators::window::PreparedWindow;
/// Uninitialized `(sort key, row)` slot of a packed sort buffer.
pub(crate) use crate::operators::window::ordered_prefix_packed::build_packed_one;
pub(crate) use crate::operators::window::ordered_prefix_packed::compute_packed_prefix;
pub(crate) use crate::operators::window::ordered_prefix_packed::is_identity_order;
pub(crate) use crate::operators::window::ordered_prefix_packed::radix_sort_packed;
pub(crate) use crate::operators::window::ordered_prefix_packed::scatter_packed_rows;
use crate::pool::MorselThreadPool;
use crate::primitives::key_pack::order_tag;

pub(crate) const PARALLEL_PREFIX_MIN_ROWS: usize = 32_768;
pub(crate) const PARALLEL_RADIX_MIN_ROWS: usize = 16_384;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PrefixKind {
    SumInt,
    SumUInt,
    SumDecimal { precision: u8, scale: i8 },
    SumFloat,

    CountAll,
    CountCol,

    AvgInt,
    AvgDecimal { scale: i8 },
    AvgFloat,
}

impl PrefixKind {
    #[inline]
    pub(crate) fn is_float(self) -> bool {
        matches!(self, Self::SumFloat | Self::AvgFloat)
    }

    #[inline]
    fn output_elem_bytes(self) -> usize {
        match self {
            Self::SumDecimal { .. } => size_of::<i128>(),
            _ => size_of::<i64>(),
        }
    }

    #[inline]
    fn can_emit_null(self) -> bool {
        !matches!(self, Self::CountAll | Self::CountCol)
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct PrefixSpec {
    pub(crate) kind: PrefixKind,
    pub(crate) is_range: bool,
    pub(crate) value_slot: Option<usize>,
}

impl PrefixSpec {
    pub(crate) fn from_expr(
        expr: &WindowExpr,
        input_type: Option<&DataType>,
        output_type: &DataType,
        value_slot: Option<usize>,
    ) -> Option<Self> {
        if expr.filter.is_some() || expr.order_by.is_empty() {
            return None;
        }
        let is_range = match expr.frame {
            None
            | Some(WindowFrame::Range {
                start: FrameBound::UnboundedPreceding,
                end: FrameBound::CurrentRow,
            }) => true,
            Some(WindowFrame::Rows {
                start: FrameBound::UnboundedPreceding,
                end: FrameBound::CurrentRow,
            }) => false,
            Some(_) => return None,
        };
        let kind = match (expr.func, input_type, output_type) {
            (WindowFunc::Count, None, DataType::Int64) if expr.args.is_empty() => {
                PrefixKind::CountAll
            }
            (WindowFunc::Count, Some(dt), DataType::Int64)
                if expr.args.len() == 1 && !matches!(dt, DataType::Null) =>
            {
                PrefixKind::CountCol
            }
            (WindowFunc::Sum, Some(dt), DataType::Int64) if dt.is_signed_integer() => {
                PrefixKind::SumInt
            }
            (WindowFunc::Sum, Some(dt), DataType::UInt64) if dt.is_unsigned_integer() => {
                PrefixKind::SumUInt
            }
            (
                WindowFunc::Sum,
                Some(DataType::Decimal(_, s_in)),
                DataType::Decimal(p_out, s_out),
            ) if s_in == s_out && *p_out <= 38 => PrefixKind::SumDecimal {
                precision: *p_out,
                scale: *s_out,
            },
            (WindowFunc::Sum, Some(dt), DataType::Float64) if dt.is_float() => PrefixKind::SumFloat,
            (WindowFunc::Avg, Some(dt), DataType::Float64) if dt.is_integer() => PrefixKind::AvgInt,
            (WindowFunc::Avg, Some(DataType::Decimal(_, scale)), DataType::Float64) => {
                PrefixKind::AvgDecimal { scale: *scale }
            }
            (WindowFunc::Avg, Some(dt), DataType::Float64) if dt.is_float() => PrefixKind::AvgFloat,
            _ => return None,
        };
        Some(Self {
            kind,
            is_range,
            value_slot,
        })
    }

    pub(crate) fn from_prepared(w: &PreparedWindow<'_>, output_type: &DataType) -> Option<Self> {
        let input_type = w.values.as_ref().map(FlatVector::data_type);
        Self::from_expr(w.expr, input_type.as_ref(), output_type, None)
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ExactAcc {
    pub(crate) count: i64,
    pub(crate) integer: i128,
    pub(crate) decimal: WideDecimal,
}

impl ExactAcc {
    #[inline]
    pub(crate) fn merge(&mut self, other: Self) {
        self.count += other.count;
        self.integer += other.integer;
        self.decimal.merge(other.decimal);
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ValReader<'a> {
    None,
    CountOnly(Option<&'a Bitmap>),

    I8(&'a [i8], Option<&'a Bitmap>),
    I16(&'a [i16], Option<&'a Bitmap>),
    I32(&'a [i32], Option<&'a Bitmap>),
    I64(&'a [i64], Option<&'a Bitmap>),

    U8(&'a [u8], Option<&'a Bitmap>),
    U16(&'a [u16], Option<&'a Bitmap>),
    U32(&'a [u32], Option<&'a Bitmap>),
    U64(&'a [u64], Option<&'a Bitmap>),

    Decimal(&'a [i128], Option<&'a Bitmap>),
    F32(&'a [f32], Option<&'a Bitmap>),
    F64(&'a [f64], Option<&'a Bitmap>),
}

impl<'a> ValReader<'a> {
    pub(crate) fn from_flat(kind: PrefixKind, flat: Option<&'a FlatVector>) -> Option<Self> {
        match (kind, flat) {
            (PrefixKind::CountAll, None) => Some(Self::None),
            (PrefixKind::CountCol, Some(v)) => Some(Self::CountOnly(v.nulls())),
            (
                PrefixKind::SumInt | PrefixKind::SumUInt | PrefixKind::AvgInt,
                Some(FlatVector::Int8 { values, nulls }),
            ) => Some(Self::I8(values.as_slice(), nulls.as_ref())),
            (
                PrefixKind::SumInt | PrefixKind::SumUInt | PrefixKind::AvgInt,
                Some(FlatVector::Int16 { values, nulls }),
            ) => Some(Self::I16(values.as_slice(), nulls.as_ref())),
            (
                PrefixKind::SumInt | PrefixKind::SumUInt | PrefixKind::AvgInt,
                Some(FlatVector::Int32 { values, nulls }),
            ) => Some(Self::I32(values.as_slice(), nulls.as_ref())),
            (
                PrefixKind::SumInt | PrefixKind::SumUInt | PrefixKind::AvgInt,
                Some(FlatVector::Int64 { values, nulls }),
            ) => Some(Self::I64(values.as_slice(), nulls.as_ref())),
            (
                PrefixKind::SumInt | PrefixKind::SumUInt | PrefixKind::AvgInt,
                Some(FlatVector::UInt8 { values, nulls }),
            ) => Some(Self::U8(values.as_slice(), nulls.as_ref())),
            (
                PrefixKind::SumInt | PrefixKind::SumUInt | PrefixKind::AvgInt,
                Some(FlatVector::UInt16 { values, nulls }),
            ) => Some(Self::U16(values.as_slice(), nulls.as_ref())),
            (
                PrefixKind::SumInt | PrefixKind::SumUInt | PrefixKind::AvgInt,
                Some(FlatVector::UInt32 { values, nulls }),
            ) => Some(Self::U32(values.as_slice(), nulls.as_ref())),
            (
                PrefixKind::SumInt | PrefixKind::SumUInt | PrefixKind::AvgInt,
                Some(FlatVector::UInt64 { values, nulls }),
            ) => Some(Self::U64(values.as_slice(), nulls.as_ref())),
            (
                PrefixKind::SumDecimal { .. } | PrefixKind::AvgDecimal { .. },
                Some(FlatVector::Decimal128 { values, nulls, .. }),
            ) => Some(Self::Decimal(values.as_slice(), nulls.as_ref())),
            (
                PrefixKind::SumFloat | PrefixKind::AvgFloat,
                Some(FlatVector::Float32 { values, nulls }),
            ) => Some(Self::F32(values.as_slice(), nulls.as_ref())),
            (
                PrefixKind::SumFloat | PrefixKind::AvgFloat,
                Some(FlatVector::Float64 { values, nulls }),
            ) => Some(Self::F64(values.as_slice(), nulls.as_ref())),
            _ => None,
        }
    }

    #[inline(always)]
    pub(crate) fn add_exact(&self, acc: &mut ExactAcc, row: usize) {
        match *self {
            Self::None => acc.count += 1,
            Self::CountOnly(nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    acc.count += 1;
                }
            }
            Self::I8(vals, nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    acc.count += 1;
                    acc.integer += i128::from(vals[row]);
                }
            }
            Self::I16(vals, nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    acc.count += 1;
                    acc.integer += i128::from(vals[row]);
                }
            }
            Self::I32(vals, nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    acc.count += 1;
                    acc.integer += i128::from(vals[row]);
                }
            }
            Self::I64(vals, nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    acc.count += 1;
                    acc.integer += i128::from(vals[row]);
                }
            }
            Self::U8(vals, nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    acc.count += 1;
                    acc.integer += i128::from(vals[row]);
                }
            }
            Self::U16(vals, nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    acc.count += 1;
                    acc.integer += i128::from(vals[row]);
                }
            }
            Self::U32(vals, nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    acc.count += 1;
                    acc.integer += i128::from(vals[row]);
                }
            }
            Self::U64(vals, nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    acc.count += 1;
                    acc.integer += i128::from(vals[row]);
                }
            }
            Self::Decimal(vals, nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    acc.count += 1;
                    acc.decimal.add(vals[row]);
                }
            }
            Self::F32(..) | Self::F64(..) => unreachable!("float uses float accumulator"),
        }
    }

    #[inline(always)]
    pub(crate) fn add_float(&self, sum: &mut f64, count: &mut i64, row: usize) {
        match *self {
            Self::F32(vals, nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    *sum += f64::from(vals[row]);
                    *count += 1;
                }
            }
            Self::F64(vals, nulls) => {
                if nulls.is_none_or(|b| b.is_set(row)) {
                    *sum += vals[row];
                    *count += 1;
                }
            }
            _ => unreachable!("non-float in float accumulator"),
        }
    }

    fn sum_contiguous_exact(&self, start: usize, end: usize) -> ExactAcc {
        let mut acc = ExactAcc::default();
        match *self {
            Self::None => {
                acc.count = (end - start) as i64;
            }
            Self::I64(vals, None) => {
                let mut sum = 0i128;
                for &v in &vals[start..end] {
                    sum += i128::from(v);
                }
                acc.count = (end - start) as i64;
                acc.integer = sum;
            }
            Self::I32(vals, None) => {
                let mut sum = 0i128;
                for &v in &vals[start..end] {
                    sum += i128::from(v);
                }
                acc.count = (end - start) as i64;
                acc.integer = sum;
            }
            Self::U64(vals, None) => {
                let mut sum = 0i128;
                for &v in &vals[start..end] {
                    sum += i128::from(v);
                }
                acc.count = (end - start) as i64;
                acc.integer = sum;
            }
            Self::Decimal(vals, None) => {
                for &v in &vals[start..end] {
                    acc.decimal.add(v);
                }
                acc.count = (end - start) as i64;
            }
            _ => {
                for row in start..end {
                    self.add_exact(&mut acc, row);
                }
            }
        }
        acc
    }
}

#[derive(Clone, Copy)]
struct NullableOrderKey<'a> {
    packed: PackedCol<'a>,
    nulls: Option<&'a Bitmap>,
    nulls_first: bool,
}

impl<'a> NullableOrderKey<'a> {
    pub(crate) fn from_flat(flat: &'a FlatVector, asc: bool, nulls_first: bool) -> Option<Self> {
        let packed = PackedCol::from_flat_values(flat, asc)?;
        Some(Self {
            packed,
            nulls: flat.nulls(),
            nulls_first,
        })
    }

    #[inline(always)]
    fn key(&self, row: usize) -> (u8, u64) {
        let is_null = self.nulls.is_some_and(|bm| !bm.is_set(row));
        let value = if is_null { 0 } else { self.packed.key(row) };
        (order_tag(is_null, self.nulls_first), value)
    }
}

fn check_batch_sorted(ok: &NullableOrderKey<'_>, len: usize) -> Option<((u8, u64), (u8, u64))> {
    if len == 0 {
        return None;
    }
    if ok.nulls.is_none() {
        let first = ok.packed.key(0);
        let mut prev = first;
        for row in 1..len {
            let cur = ok.packed.key(row);
            if prev > cur {
                return None;
            }
            prev = cur;
        }
        let tag = order_tag(false, ok.nulls_first);
        return Some(((tag, first), (tag, prev)));
    }
    let first = ok.key(0);
    let mut prev = first;
    for row in 1..len {
        let cur = ok.key(row);
        if prev > cur {
            return None;
        }
        prev = cur;
    }
    Some((first, prev))
}

#[inline]
pub(crate) fn finalize_i64(acc: ExactAcc, kind: PrefixKind) -> exn::Result<Option<i64>, ExecError> {
    match kind {
        PrefixKind::CountAll | PrefixKind::CountCol => Ok(Some(acc.count)),
        PrefixKind::SumInt => {
            if acc.count == 0 {
                Ok(None)
            } else {
                i64::try_from(acc.integer)
                    .map(Some)
                    .map_err(|_| ExecError::overflow("Window integer SUM overflow").into())
            }
        }
        _ => unreachable!("finalize_i64 called for {kind:?}"),
    }
}

#[inline]
pub(crate) fn finalize_u64(acc: ExactAcc) -> exn::Result<Option<u64>, ExecError> {
    if acc.count == 0 {
        Ok(None)
    } else {
        u64::try_from(acc.integer)
            .map(Some)
            .map_err(|_| ExecError::overflow("Window unsigned SUM overflow").into())
    }
}

#[inline]
pub(crate) fn finalize_f64_exact(acc: ExactAcc, kind: PrefixKind) -> Option<f64> {
    if acc.count == 0 {
        return None;
    }
    match kind {
        PrefixKind::AvgInt => Some(DecimalAverage::int_value(acc.integer, acc.count as u64)),
        PrefixKind::AvgDecimal { scale } => DecimalAverage {
            total: acc.decimal,
            count: acc.count as u64,
            scale,
        }
        .value(),
        _ => unreachable!("finalize_f64_exact called for {kind:?}"),
    }
}

#[inline]
pub(crate) fn finalize_decimal(
    acc: ExactAcc,
    precision: u8,
) -> exn::Result<Option<i128>, ExecError> {
    if acc.count == 0 {
        return Ok(None);
    }
    let sum = acc
        .decimal
        .sum()
        .map_err(|_| ExecError::overflow("Window decimal SUM overflow"))?;
    if sum.unsigned_abs() >= 10u128.pow(u32::from(precision)) {
        exn::bail!(ExecError::overflow("Window decimal SUM overflow"));
    }
    Ok(Some(sum))
}

#[derive(Clone, Copy)]
pub(crate) struct ExactSliceSpec<'a> {
    pub(crate) len: usize,
    pub(crate) is_range: bool,
    pub(crate) initial: ExactAcc,
    pub(crate) trailing_extra: ExactAcc,
    pub(crate) reader: ValReader<'a>,
}

/// Evaluates an exact prefix scan on a contiguous slice `0..spec.len` whose keys and values are
/// accessed by `key_at(i)` and `row_at(i)` and writes the results into `dst[0..spec.len]`.
pub(crate) fn fill_exact_slice<K: Copy + Eq, T: Copy + Default>(
    spec: ExactSliceSpec<'_>,
    key_at: impl Fn(usize) -> K,
    row_at: impl Fn(usize) -> usize,
    finalize: impl Fn(ExactAcc) -> exn::Result<Option<T>, ExecError>,
    dst: &mut [MaybeUninit<T>],
) -> exn::Result<Option<Bitmap>, ExecError> {
    let ExactSliceSpec {
        len,
        is_range,
        initial,
        trailing_extra,
        reader,
    } = spec;
    let mut acc = initial;
    let mut valid: Option<MutableBitmap> = None;
    let mut mark_run = |start: usize, end: usize, val: Option<T>| match val {
        Some(v) => {
            for slot in &mut dst[start..end] {
                slot.write(v);
            }
            if let Some(bm) = &mut valid {
                bm.append_range(None, end - start);
            }
        }
        None => {
            for slot in &mut dst[start..end] {
                slot.write(T::default());
            }
            let bm = valid.get_or_insert_with(|| {
                let mut bm = MutableBitmap::with_capacity(len);
                if start > 0 {
                    bm.append_range(None, start);
                }
                bm
            });
            for _ in start..end {
                bm.push(false);
            }
        }
    };

    if !is_range {
        for i in 0..len {
            reader.add_exact(&mut acc, row_at(i));
            let val = finalize(acc)?;
            mark_run(i, i + 1, val);
        }
    } else {
        let mut pos = 0;
        while pos < len {
            let start = pos;
            let k = key_at(start);
            reader.add_exact(&mut acc, row_at(start));
            pos += 1;
            while pos < len && key_at(pos) == k {
                reader.add_exact(&mut acc, row_at(pos));
                pos += 1;
            }
            let emitted = if pos == len {
                let mut total = acc;
                total.merge(trailing_extra);
                total
            } else {
                acc
            };
            let val = finalize(emitted)?;
            mark_run(start, pos, val);
        }
    }
    Ok(valid.map(MutableBitmap::freeze))
}

/// Fast specialized `SumInt` loop for non-null `i64` values with non-null `PackedCol` keys
/// (contiguous batch rows `0..len`).
pub(crate) fn fill_sum_i64_contiguous_non_null(
    vals: &[i64],
    ord: &PackedCol<'_>,
    is_range: bool,
    initial: ExactAcc,
    trailing_extra: ExactAcc,
    dst: &mut [MaybeUninit<i64>],
) -> exn::Result<(), ExecError> {
    let len = vals.len();
    let mut sum = initial.integer;
    if !is_range {
        for i in 0..len {
            sum += i128::from(vals[i]);
            let v = i64::try_from(sum)
                .map_err(|_| ExecError::overflow("Window integer SUM overflow"))?;
            dst[i].write(v);
        }
        return Ok(());
    }
    let mut pos = 0;
    while pos < len {
        let start = pos;
        let k = ord.key(start);
        sum += i128::from(vals[start]);
        pos += 1;
        while pos < len && ord.key(pos) == k {
            sum += i128::from(vals[pos]);
            pos += 1;
        }
        let emitted = if pos == len {
            sum + trailing_extra.integer
        } else {
            sum
        };
        let v = i64::try_from(emitted)
            .map_err(|_| ExecError::overflow("Window integer SUM overflow"))?;
        for slot in &mut dst[start..pos] {
            slot.write(v);
        }
    }
    Ok(())
}

/// Fast specialized `SumInt` loop for non-null `i64` values over an indexed `&[(K, u32)]` slice.
pub(crate) fn fill_sum_i64_indexed_non_null<K: Copy + Eq>(
    packed: &[(K, u32)],
    vals: &[i64],
    is_range: bool,
    initial: ExactAcc,
    trailing_extra: ExactAcc,
    dst: &mut [MaybeUninit<i64>],
) -> exn::Result<(), ExecError> {
    let len = packed.len();
    let mut sum = initial.integer;
    if !is_range {
        for i in 0..len {
            sum += i128::from(vals[packed[i].1 as usize]);
            let v = i64::try_from(sum)
                .map_err(|_| ExecError::overflow("Window integer SUM overflow"))?;
            dst[i].write(v);
        }
        return Ok(());
    }
    let mut pos = 0;
    while pos < len {
        let start = pos;
        let k = packed[start].0;
        sum += i128::from(vals[packed[start].1 as usize]);
        pos += 1;
        while pos < len && packed[pos].0 == k {
            sum += i128::from(vals[packed[pos].1 as usize]);
            pos += 1;
        }
        let emitted = if pos == len {
            sum + trailing_extra.integer
        } else {
            sum
        };
        let v = i64::try_from(emitted)
            .map_err(|_| ExecError::overflow("Window integer SUM overflow"))?;
        for slot in &mut dst[start..pos] {
            slot.write(v);
        }
    }
    Ok(())
}

fn build_exact_batch_vector(
    batch: &RowVector,
    ord: &NullableOrderKey<'_>,
    spec: PrefixSpec,
    initial: ExactAcc,
    trailing_extra: ExactAcc,
) -> exn::Result<Vector, ExecError> {
    let len = batch.num_rows;
    let val_flat = spec.value_slot.map(|s| match batch.column(s) {
        Vector::Flat(f) => f,
        _ => unreachable!("batch-ordered fast path requires flat value column"),
    });
    let reader = ValReader::from_flat(spec.kind, val_flat)
        .ok_or_else(|| ExecError::internal("Unsupported batch-ordered prefix reader"))?;

    if matches!(spec.kind, PrefixKind::SumInt)
        && let ValReader::I64(vals, None) = reader
        && ord.nulls.is_none()
        && (initial.count > 0 || len > 0)
    {
        let mut buf = MutableBuffer::<i64>::with_capacity(len);
        fill_sum_i64_contiguous_non_null(
            vals,
            &ord.packed,
            spec.is_range,
            initial,
            trailing_extra,
            &mut buf.spare_capacity_mut()[..len],
        )?;
        // SAFETY: `fill_sum_i64_contiguous_non_null` writes every slot in `0..len`.
        unsafe { buf.set_len(len) };
        return Ok(Vector::Flat(FlatVector::Int64 {
            values: buf.freeze(),
            nulls: None,
        }));
    }

    let slice_spec = ExactSliceSpec {
        len,
        is_range: spec.is_range,
        initial,
        trailing_extra,
        reader,
    };
    let key_at = |r: usize| ord.key(r);
    let row_at = |r: usize| r;
    match spec.kind {
        PrefixKind::SumInt | PrefixKind::CountAll | PrefixKind::CountCol => {
            let mut buf = MutableBuffer::<i64>::with_capacity(len);
            let nulls = fill_exact_slice(
                slice_spec,
                key_at,
                row_at,
                |acc| finalize_i64(acc, spec.kind),
                &mut buf.spare_capacity_mut()[..len],
            )?;
            // SAFETY: `fill_exact_slice` writes every slot in `0..len`.
            unsafe { buf.set_len(len) };
            Ok(Vector::Flat(FlatVector::Int64 {
                values: buf.freeze(),
                nulls,
            }))
        }
        PrefixKind::SumUInt => {
            let mut buf = MutableBuffer::<u64>::with_capacity(len);
            let nulls = fill_exact_slice(
                slice_spec,
                key_at,
                row_at,
                finalize_u64,
                &mut buf.spare_capacity_mut()[..len],
            )?;
            // SAFETY: `fill_exact_slice` writes every slot in `0..len`.
            unsafe { buf.set_len(len) };
            Ok(Vector::Flat(FlatVector::UInt64 {
                values: buf.freeze(),
                nulls,
            }))
        }
        PrefixKind::AvgInt | PrefixKind::AvgDecimal { .. } => {
            let mut buf = MutableBuffer::<f64>::with_capacity(len);
            let nulls = fill_exact_slice(
                slice_spec,
                key_at,
                row_at,
                |acc| Ok(finalize_f64_exact(acc, spec.kind)),
                &mut buf.spare_capacity_mut()[..len],
            )?;
            // SAFETY: `fill_exact_slice` writes every slot in `0..len`.
            unsafe { buf.set_len(len) };
            Ok(Vector::Flat(FlatVector::Float64 {
                values: buf.freeze(),
                nulls,
            }))
        }
        PrefixKind::SumDecimal { precision, scale } => {
            let mut buf = MutableBuffer::<i128>::with_capacity(len);
            let nulls = fill_exact_slice(
                slice_spec,
                key_at,
                row_at,
                |acc| finalize_decimal(acc, precision),
                &mut buf.spare_capacity_mut()[..len],
            )?;
            // SAFETY: `fill_exact_slice` writes every slot in `0..len`.
            unsafe { buf.set_len(len) };
            Ok(Vector::Flat(FlatVector::Decimal128 {
                values: buf.freeze(),
                precision,
                scale,
                nulls,
            }))
        }
        PrefixKind::SumFloat | PrefixKind::AvgFloat => {
            unreachable!("float handled on sequential path")
        }
    }
}

struct BatchMeta {
    orig_idx: usize,
    first_key: (u8, u64),
    last_key: (u8, u64),
    all_same: bool,
    totals: Vec<ExactAcc>,
    leading_peers: Vec<ExactAcc>,
    any_val_null: Vec<bool>,
}

/// Attempts to evaluate an unpartitioned ordered prefix-aggregate window stage directly over
/// locally sorted, non-overlapping input batches without sorting rows or copying input columns.
pub(crate) fn try_execute_ordered_batches(
    batches: &[RowVector],
    spec: &crate::operators::window::WindowBatchSpec<'_>,
    reservation: &mut MemoryReservation,
    spill_headroom: usize,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    let crate::operators::window::WindowBatchSpec {
        input,
        exprs,
        schema,
        config,
        ..
    } = *spec;
    let workers = config.num_drivers.max(1);
    let Some(first) = exprs.first() else {
        return Ok(None);
    };
    if !first.partition_by.is_empty()
        || first.order_by.len() != 1
        || schema.len() != input.len() + exprs.len()
        || exprs
            .iter()
            .any(|w| !w.partition_by.is_empty() || w.order_by != first.order_by)
    {
        return Ok(None);
    }
    let order_spec = &first.order_by[0];
    let Some(order_slot) = column_slot(&order_spec.expr, input) else {
        return Ok(None);
    };
    let order_ty = &input.field(order_slot).data_type;
    if !matches!(
        order_ty,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Date32
            | DataType::Int64
            | DataType::TimestampMicros
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    ) {
        return Ok(None);
    }

    let mut specs = Vec::with_capacity(exprs.len());
    for (expr, out_field) in exprs.iter().zip(&schema.fields[input.len()..]) {
        let (value_slot, in_ty) = match expr.args.as_slice() {
            [] => (None, None),
            [arg] => {
                let Some(slot) = column_slot(arg, input) else {
                    return Ok(None);
                };
                (Some(slot), Some(&input.field(slot).data_type))
            }
            _ => return Ok(None),
        };
        let Some(spec) = PrefixSpec::from_expr(expr, in_ty, &out_field.data_type, value_slot)
        else {
            return Ok(None);
        };
        specs.push(spec);
    }

    let mut non_empty: Vec<usize> = Vec::with_capacity(batches.len());
    let mut total_rows = 0usize;
    for (idx, batch) in batches.iter().enumerate() {
        if batch.selection.is_some() {
            return Ok(None);
        }
        if batch.num_rows > 0 {
            non_empty.push(idx);
            total_rows = total_rows.saturating_add(batch.num_rows);
        }
    }
    if non_empty.is_empty() {
        return Ok(None);
    }

    let any_float = specs.iter().any(|s| s.kind.is_float());
    let needs_tie_order = any_float || specs.iter().any(|s| !s.is_range);
    let any_range_exact = specs.iter().any(|s| s.is_range && !s.kind.is_float());
    let eff = MorselThreadPool::effective_workers(total_rows, 16, workers).min(non_empty.len());
    let num_chunks = if eff > 1 {
        eff.saturating_mul(4).min(non_empty.len()).max(1)
    } else {
        1
    };
    let chunk_size = non_empty.len().div_ceil(num_chunks);
    let active_chunks = non_empty.len().div_ceil(chunk_size);
    let aborted = AtomicBool::new(false);

    let inspect_chunk = |ci: usize| -> exn::Result<Option<Vec<BatchMeta>>, ExecError> {
        let start = ci * chunk_size;
        let end = (start + chunk_size).min(non_empty.len());
        let mut out = Vec::with_capacity(end - start);
        for &orig_idx in &non_empty[start..end] {
            if aborted.load(AtomicOrdering::Relaxed) {
                return Ok(None);
            }
            check()?;
            let batch = &batches[orig_idx];
            let Vector::Flat(ord_flat) = batch.column(order_slot) else {
                aborted.store(true, AtomicOrdering::Relaxed);
                return Ok(None);
            };
            let Some(ok) =
                NullableOrderKey::from_flat(ord_flat, order_spec.asc, order_spec.nulls_first)
            else {
                aborted.store(true, AtomicOrdering::Relaxed);
                return Ok(None);
            };
            let Some((first_key, last_key)) = check_batch_sorted(&ok, batch.num_rows) else {
                aborted.store(true, AtomicOrdering::Relaxed);
                return Ok(None);
            };
            let all_same = first_key == last_key;
            let leading_end = if any_range_exact {
                if all_same {
                    batch.num_rows
                } else {
                    let mut end_idx = 1;
                    while end_idx < batch.num_rows && ok.key(end_idx) == first_key {
                        end_idx += 1;
                    }
                    end_idx
                }
            } else {
                0
            };

            let mut totals = Vec::with_capacity(specs.len());
            let mut leading_peers = Vec::with_capacity(specs.len());
            let mut any_val_null = Vec::with_capacity(specs.len());
            for spec in &specs {
                let val_flat = match spec.value_slot {
                    None => None,
                    Some(slot) => match batch.column(slot) {
                        Vector::Flat(f) => Some(f),
                        _ => {
                            aborted.store(true, AtomicOrdering::Relaxed);
                            return Ok(None);
                        }
                    },
                };
                let Some(reader) = ValReader::from_flat(spec.kind, val_flat) else {
                    aborted.store(true, AtomicOrdering::Relaxed);
                    return Ok(None);
                };
                any_val_null.push(val_flat.is_some_and(|f| f.nulls().is_some()));
                if spec.kind.is_float() {
                    totals.push(ExactAcc::default());
                    leading_peers.push(ExactAcc::default());
                } else {
                    let total = reader.sum_contiguous_exact(0, batch.num_rows);
                    let leading = if spec.is_range {
                        if all_same {
                            total
                        } else {
                            reader.sum_contiguous_exact(0, leading_end)
                        }
                    } else {
                        ExactAcc::default()
                    };
                    totals.push(total);
                    leading_peers.push(leading);
                }
            }
            out.push(BatchMeta {
                orig_idx,
                first_key,
                last_key,
                all_same,
                totals,
                leading_peers,
                any_val_null,
            });
        }
        Ok(Some(out))
    };

    let mut metas = Vec::with_capacity(non_empty.len());
    if active_chunks == 1 {
        let Some(chunk) = inspect_chunk(0)? else {
            return Ok(None);
        };
        metas = chunk;
    } else {
        let parts = MorselThreadPool::current().map(active_chunks, eff, inspect_chunk);
        for part in parts {
            let Some(chunk) = part? else {
                return Ok(None);
            };
            metas.extend(chunk);
        }
    }

    metas.sort_unstable_by_key(|m| (m.first_key, m.last_key, m.orig_idx));
    for pair in metas.windows(2) {
        let (a, b) = (&pair[0], &pair[1]);
        if a.last_key > b.first_key {
            return Ok(None);
        }
        if needs_tie_order && a.last_key == b.first_key && a.orig_idx > b.orig_idx {
            return Ok(None);
        }
    }
    // Keep float RANGE semantics identical to the general path when a peer group crosses
    // batch boundaries by letting the general path handle cross-batch float peers.
    if any_float
        && specs.iter().any(|s| s.kind.is_float() && s.is_range)
        && metas.windows(2).any(|w| w[0].last_key == w[1].first_key)
    {
        return Ok(None);
    }

    let m = metas.len();
    let num_specs = specs.len();
    let mut output_bytes = 0usize;
    for (wi, spec) in specs.iter().enumerate() {
        output_bytes =
            output_bytes.saturating_add(total_rows.saturating_mul(spec.kind.output_elem_bytes()));
        if spec.kind.can_emit_null() && metas.iter().any(|meta| meta.any_val_null[wi]) {
            output_bytes = output_bytes.saturating_add(total_rows.div_ceil(8));
        }
    }
    let descriptors = m.saturating_mul(256 + schema.len() * 16);
    // Without room for the outputs (plus any spillable pool headroom), leave the stage
    // to the generic path and its spill handling.
    if reservation
        .try_grow_with_headroom(output_bytes.saturating_add(descriptors), spill_headroom)
        .is_err()
    {
        return Ok(None);
    }

    let mut prefix_before = vec![vec![ExactAcc::default(); num_specs]; m];
    let mut running = vec![ExactAcc::default(); num_specs];
    for bi in 0..m {
        prefix_before[bi].copy_from_slice(&running);
        for (run, &total) in running.iter_mut().zip(&metas[bi].totals) {
            run.merge(total);
        }
    }

    let mut trailing_extra = vec![vec![ExactAcc::default(); num_specs]; m];
    if any_range_exact && m >= 2 {
        for bi in (0..m - 1).rev() {
            if metas[bi].last_key == metas[bi + 1].first_key {
                for wi in 0..num_specs {
                    if specs[wi].is_range && !specs[wi].kind.is_float() {
                        if metas[bi + 1].all_same {
                            let mut acc = metas[bi + 1].totals[wi];
                            acc.merge(trailing_extra[bi + 1][wi]);
                            trailing_extra[bi][wi] = acc;
                        } else {
                            trailing_extra[bi][wi] = metas[bi + 1].leading_peers[wi];
                        }
                    }
                }
            }
        }
    }

    let out_schema = Arc::new(schema.clone());
    if !any_float {
        let build_chunk = |ci: usize| -> exn::Result<Vec<RowVector>, ExecError> {
            let start = ci * chunk_size;
            let end = (start + chunk_size).min(m);
            let mut out = Vec::with_capacity(end - start);
            for bi in start..end {
                check()?;
                let batch = &batches[metas[bi].orig_idx];
                let Vector::Flat(ord_flat) = batch.column(order_slot) else {
                    unreachable!("validated flat order column")
                };
                let ok =
                    NullableOrderKey::from_flat(ord_flat, order_spec.asc, order_spec.nulls_first)
                        .expect("validated order key");
                let mut columns = Vec::with_capacity(schema.len());
                columns.extend(batch.columns.iter().cloned());
                for (wi, &spec) in specs.iter().enumerate() {
                    columns.push(build_exact_batch_vector(
                        batch,
                        &ok,
                        spec,
                        prefix_before[bi][wi],
                        trailing_extra[bi][wi],
                    )?);
                }
                out.push(RowVector {
                    schema: out_schema.clone(),
                    columns,
                    num_rows: batch.num_rows,
                    selection: None,
                });
            }
            Ok(out)
        };

        let result = if active_chunks == 1 {
            build_chunk(0)?
        } else {
            let parts = MorselThreadPool::current().map(active_chunks, eff, build_chunk);
            let mut out = Vec::with_capacity(m);
            for part in parts {
                out.extend(part?);
            }
            out
        };
        return Ok(Some(result));
    }

    // Sequential left-to-right pass when any expression accumulates floating-point values,
    // preserving IEEE 754 addition order bit-for-bit.
    let mut float_states = vec![(0.0f64, 0i64); num_specs];
    let mut result = Vec::with_capacity(m);
    for bi in 0..m {
        check()?;
        let batch = &batches[metas[bi].orig_idx];
        let Vector::Flat(ord_flat) = batch.column(order_slot) else {
            unreachable!("validated flat order column")
        };
        let ok = NullableOrderKey::from_flat(ord_flat, order_spec.asc, order_spec.nulls_first)
            .expect("validated order key");
        let mut columns = Vec::with_capacity(schema.len());
        columns.extend(batch.columns.iter().cloned());
        for (wi, &spec) in specs.iter().enumerate() {
            if !spec.kind.is_float() {
                columns.push(build_exact_batch_vector(
                    batch,
                    &ok,
                    spec,
                    prefix_before[bi][wi],
                    trailing_extra[bi][wi],
                )?);
                continue;
            }
            let val_flat = match batch.column(spec.value_slot.expect("float arg")) {
                Vector::Flat(f) => f,
                _ => unreachable!("validated flat float column"),
            };
            let reader = ValReader::from_flat(spec.kind, Some(val_flat)).expect("float reader");
            let (ref mut sum, ref mut count) = float_states[wi];
            let len = batch.num_rows;
            let mut buf = MutableBuffer::<f64>::with_capacity(len);
            let mut valid: Option<MutableBitmap> = None;
            let dst = &mut buf.spare_capacity_mut()[..len];
            let mut emit = |start: usize, end: usize, s: f64, c: i64| {
                if c == 0 {
                    for slot in &mut dst[start..end] {
                        slot.write(0.0);
                    }
                    let bm = valid.get_or_insert_with(|| {
                        let mut bm = MutableBitmap::with_capacity(len);
                        if start > 0 {
                            bm.append_range(None, start);
                        }
                        bm
                    });
                    for _ in start..end {
                        bm.push(false);
                    }
                } else {
                    let v = if matches!(spec.kind, PrefixKind::AvgFloat) {
                        s / c as f64
                    } else {
                        s
                    };
                    for slot in &mut dst[start..end] {
                        slot.write(v);
                    }
                    if let Some(bm) = &mut valid {
                        bm.append_range(None, end - start);
                    }
                }
            };
            if !spec.is_range {
                for r in 0..len {
                    reader.add_float(sum, count, r);
                    emit(r, r + 1, *sum, *count);
                }
            } else {
                let mut pos = 0;
                while pos < len {
                    let start = pos;
                    let k = ok.key(start);
                    reader.add_float(sum, count, start);
                    pos += 1;
                    while pos < len && ok.key(pos) == k {
                        reader.add_float(sum, count, pos);
                        pos += 1;
                    }
                    emit(start, pos, *sum, *count);
                }
            }
            // SAFETY: every slot in `0..len` was written above.
            unsafe { buf.set_len(len) };
            columns.push(Vector::Flat(FlatVector::Float64 {
                values: buf.freeze(),
                nulls: valid.map(MutableBitmap::freeze),
            }));
        }
        result.push(RowVector {
            schema: out_schema.clone(),
            columns,
            num_rows: batch.num_rows,
            selection: None,
        });
    }
    Ok(Some(result))
}
