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
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFrameBound as Bound;
use goose_ir::WindowFrameUnits;
use goose_ir::WindowFunc;
use goose_ir::properties::direct_slot;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;
use parking_lot::Mutex;

use super::PackedCol;
use super::PreparedWindow;
use super::frames;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::DecimalAverage;
use crate::operators::hash_agg::WideDecimal;
use crate::pool::MorselThreadPool;

/// Uninitialized `(sort key, row)` slot of a packed sort buffer.
type PackedSlot = MaybeUninit<(u64, u32)>;

const PARALLEL_PREFIX_MIN_ROWS: usize = 32_768;
const PARALLEL_RADIX_MIN_ROWS: usize = 16_384;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PrefixKind {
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
    fn is_float(self) -> bool {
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
pub(super) struct PrefixSpec {
    pub(super) kind: PrefixKind,
    pub(super) is_range: bool,
    pub(super) value_slot: Option<usize>,
}

impl PrefixSpec {
    pub(super) fn from_expr(
        expr: &WindowExpr,
        input_type: Option<&DataType>,
        output_type: &DataType,
        value_slot: Option<usize>,
    ) -> Option<Self> {
        if expr.filter.is_some() || expr.order_by.is_empty() {
            return None;
        }
        let is_range = match expr.frame {
            None => true,
            Some(f)
                if f.start == Bound::UnboundedPreceding
                    && f.end == Bound::CurrentRow
                    && matches!(f.units, WindowFrameUnits::Range | WindowFrameUnits::Rows) =>
            {
                f.units == WindowFrameUnits::Range
            }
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

    pub(super) fn from_prepared(w: &PreparedWindow<'_>, output_type: &DataType) -> Option<Self> {
        let input_type = w.values.as_ref().map(FlatVector::data_type);
        Self::from_expr(w.expr, input_type.as_ref(), output_type, None)
    }
}

#[derive(Clone, Copy, Default)]
struct ExactAcc {
    count: i64,
    integer: i128,
    decimal: WideDecimal,
}

impl ExactAcc {
    #[inline]
    fn merge(&mut self, other: Self) {
        self.count += other.count;
        self.integer += other.integer;
        self.decimal.merge(other.decimal);
    }
}

#[derive(Clone, Copy)]
enum ValReader<'a> {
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
    fn from_flat(kind: PrefixKind, flat: Option<&'a FlatVector>) -> Option<Self> {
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
    fn add_exact(&self, acc: &mut ExactAcc, row: usize) {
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
    fn add_float(&self, sum: &mut f64, count: &mut i64, row: usize) {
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
    fn from_flat(flat: &'a FlatVector, asc: bool, nulls_first: bool) -> Option<Self> {
        let packed = PackedCol::from_flat_values(flat, asc)?;
        Some(Self {
            packed,
            nulls: flat.nulls(),
            nulls_first,
        })
    }

    #[inline(always)]
    fn key(&self, row: usize) -> (u8, u64) {
        if self.nulls.is_some_and(|bm| !bm.is_set(row)) {
            if self.nulls_first { (0, 0) } else { (2, 0) }
        } else {
            (1, self.packed.key(row))
        }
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
        return Some(((1, first), (1, prev)));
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
fn finalize_i64(acc: ExactAcc, kind: PrefixKind) -> exn::Result<Option<i64>, ExecError> {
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
fn finalize_u64(acc: ExactAcc) -> exn::Result<Option<u64>, ExecError> {
    if acc.count == 0 {
        Ok(None)
    } else {
        u64::try_from(acc.integer)
            .map(Some)
            .map_err(|_| ExecError::overflow("Window unsigned SUM overflow").into())
    }
}

#[inline]
fn finalize_f64_exact(acc: ExactAcc, kind: PrefixKind) -> Option<f64> {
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
fn finalize_decimal(acc: ExactAcc, precision: u8) -> exn::Result<Option<i128>, ExecError> {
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

/// Evaluates an exact prefix scan on a contiguous slice `0..len` whose keys and values are
/// accessed by `key_at(i)` and `row_at(i)` and writes the results into `dst[0..len]`.
#[expect(
    clippy::too_many_arguments,
    reason = "generic exact prefix emitter shares key, row, reader, accumulator and output slice"
)]
fn fill_exact_slice<K: Copy + Eq, T: Copy + Default>(
    len: usize,
    is_range: bool,
    initial: ExactAcc,
    trailing_extra: ExactAcc,
    reader: ValReader<'_>,
    key_at: impl Fn(usize) -> K,
    row_at: impl Fn(usize) -> usize,
    finalize: impl Fn(ExactAcc) -> exn::Result<Option<T>, ExecError>,
    dst: &mut [MaybeUninit<T>],
) -> exn::Result<Option<Bitmap>, ExecError> {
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
fn fill_sum_i64_contiguous_non_null(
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
fn fill_sum_i64_indexed_non_null<K: Copy + Eq>(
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

    let key_at = |r: usize| ord.key(r);
    let row_at = |r: usize| r;
    match spec.kind {
        PrefixKind::SumInt | PrefixKind::CountAll | PrefixKind::CountCol => {
            let mut buf = MutableBuffer::<i64>::with_capacity(len);
            let nulls = fill_exact_slice(
                len,
                spec.is_range,
                initial,
                trailing_extra,
                reader,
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
                len,
                spec.is_range,
                initial,
                trailing_extra,
                reader,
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
                len,
                spec.is_range,
                initial,
                trailing_extra,
                reader,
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
                len,
                spec.is_range,
                initial,
                trailing_extra,
                reader,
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
pub(super) fn try_execute_ordered_batches(
    batches: &[RowVector],
    input: &Schema,
    exprs: &[WindowExpr],
    schema: &Schema,
    workers: usize,
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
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
    let Some(order_slot) = direct_slot(&order_spec.expr, input) else {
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
                let Some(slot) = direct_slot(arg, input) else {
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
        let parts = MorselThreadPool::global().map(active_chunks, eff, inspect_chunk);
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
    // Without room for the outputs, leave the stage to the generic path and its spill handling.
    if reservation
        .try_grow(output_bytes.saturating_add(descriptors))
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
            let parts = MorselThreadPool::global().map(active_chunks, eff, build_chunk);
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

/// Builds `(packed_key, row)` pairs in parallel while tracking key bounds, sortedness, and
/// whether input row indices are already strictly ascending.
pub(super) fn build_packed_one(
    rows: &[u32],
    col: &PackedCol<'_>,
    workers: usize,
) -> (Vec<(u64, u32)>, u64, u64, bool, bool) {
    let n = rows.len();
    let mut buf: Vec<(u64, u32)> = Vec::with_capacity(n);
    if n == 0 {
        return (buf, 0, 0, true, true);
    }
    let eff = MorselThreadPool::effective_workers(n, 16, workers);
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS {
        let dst = &mut buf.spare_capacity_mut()[..n];
        let first_row = rows[0];
        let first_key = col.key(first_row as usize);
        dst[0].write((first_key, first_row));
        let mut min_key = first_key;
        let mut max_key = first_key;
        let mut prev_key = first_key;
        let mut prev_row = first_row;
        let mut sorted = true;
        let mut rows_asc = true;
        for i in 1..n {
            let r = rows[i];
            let k = col.key(r as usize);
            dst[i].write((k, r));
            min_key = min_key.min(k);
            max_key = max_key.max(k);
            sorted &= prev_key < k || (prev_key == k && prev_row <= r);
            rows_asc &= prev_row < r;
            prev_key = k;
            prev_row = r;
        }
        // SAFETY: every slot in `0..n` was written above.
        unsafe { buf.set_len(n) };
        return (buf, min_key, max_key, sorted, rows_asc);
    }

    let chunk_size = n.div_ceil(eff);
    let num_chunks = n.div_ceil(chunk_size);
    let mut rem = &mut buf.spare_capacity_mut()[..n];
    let mut dst_chunks: Vec<Mutex<&mut [PackedSlot]>> = Vec::with_capacity(num_chunks);
    for ci in 0..num_chunks {
        let len = chunk_size.min(n - ci * chunk_size);
        let (head, tail) = rem.split_at_mut(len);
        dst_chunks.push(Mutex::new(head));
        rem = tail;
    }
    let stats = MorselThreadPool::global().map(num_chunks, eff, |ci| {
        let start = ci * chunk_size;
        let end = (start + chunk_size).min(n);
        let src = &rows[start..end];
        let mut dst = dst_chunks[ci].lock();
        let first_row = src[0];
        let first_key = col.key(first_row as usize);
        dst[0].write((first_key, first_row));
        let mut min_key = first_key;
        let mut max_key = first_key;
        let mut prev_key = first_key;
        let mut prev_row = first_row;
        let mut sorted = true;
        let mut rows_asc = true;
        for i in 1..src.len() {
            let r = src[i];
            let k = col.key(r as usize);
            dst[i].write((k, r));
            min_key = min_key.min(k);
            max_key = max_key.max(k);
            sorted &= prev_key < k || (prev_key == k && prev_row <= r);
            rows_asc &= prev_row < r;
            prev_key = k;
            prev_row = r;
        }
        (
            min_key, max_key, first_key, prev_key, first_row, prev_row, sorted, rows_asc,
        )
    });
    drop(dst_chunks);
    // SAFETY: disjoint chunk slices covered `0..n` and every worker wrote every slot.
    unsafe { buf.set_len(n) };

    let mut min_key = stats[0].0;
    let mut max_key = stats[0].1;
    let mut sorted = stats[0].6;
    let mut rows_asc = stats[0].7;
    for w in stats.windows(2) {
        let (_, _, _, prev_last_key, _, prev_last_row, _, _) = w[0];
        let (cmin, cmax, cur_first_key, _, cur_first_row, _, csorted, crows_asc) = w[1];
        min_key = min_key.min(cmin);
        max_key = max_key.max(cmax);
        sorted &= csorted
            && (prev_last_key < cur_first_key
                || (prev_last_key == cur_first_key && prev_last_row <= cur_first_row));
        rows_asc &= crows_asc && prev_last_row < cur_first_row;
    }
    (buf, min_key, max_key, sorted, rows_asc)
}

fn lsd_sort_bucket(bucket: &mut [(u64, u32)], top_shift: u32) {
    let n = bucket.len();
    if n <= 1 {
        return;
    }
    // A byte needs a pass only when some keys differ in it; the bucket's minimum and
    // maximum can agree in a byte that keys between them do not share.
    let mut all_and = bucket[0].0;
    let mut all_or = all_and;
    let mut prev = all_and;
    let mut sorted = true;
    for &(k, _) in &bucket[1..] {
        all_and &= k;
        all_or |= k;
        sorted &= prev <= k;
        prev = k;
    }
    let diff = all_and ^ all_or;
    if sorted || diff == 0 {
        return;
    }
    if n <= 256 {
        bucket.sort_unstable();
        return;
    }
    let mut passes = [0u32; 8];
    let mut num_passes = 0usize;
    let mut shift = 0u32;
    while shift < top_shift {
        if ((diff >> shift) & 0xFF) != 0 {
            passes[num_passes] = shift;
            num_passes += 1;
        }
        shift += 8;
    }
    if num_passes == 0 {
        return;
    }
    let mut tmp = vec![(0u64, 0u32); n];
    let mut src_is_bucket = true;
    for &pass_shift in &passes[..num_passes] {
        let (src, dst) = if src_is_bucket {
            (&*bucket, tmp.as_mut_slice())
        } else {
            (tmp.as_slice(), &mut *bucket)
        };
        let mut counts = [0usize; 256];
        for &(k, _) in src {
            counts[((k >> pass_shift) & 0xFF) as usize] += 1;
        }
        let mut offsets = [0usize; 256];
        let mut sum = 0usize;
        for b in 0..256 {
            offsets[b] = sum;
            sum += counts[b];
        }
        for &item in src {
            let b = ((item.0 >> pass_shift) & 0xFF) as usize;
            dst[offsets[b]] = item;
            offsets[b] += 1;
        }
        src_is_bucket = !src_is_bucket;
    }
    if !src_is_bucket {
        bucket.copy_from_slice(&tmp);
    }
}

/// Sorts packed `(u64, u32)` pairs in ascending `(key, row)` order using an adaptive-shift
/// parallel 8-bit MSD scatter followed by cache-local per-bucket LSD radix sort.
pub(super) fn radix_sort_packed(
    mut packed: Vec<(u64, u32)>,
    min_key: u64,
    max_key: u64,
    is_sorted: bool,
    rows_ascending: bool,
    workers: usize,
) -> Vec<(u64, u32)> {
    let n = packed.len();
    if n <= 1 || is_sorted {
        return packed;
    }
    if min_key == max_key && rows_ascending {
        return packed;
    }
    let eff = MorselThreadPool::effective_workers(n, 32, workers);
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS || !rows_ascending || min_key == max_key {
        crate::operators::ordering::sort_row_indices(&mut packed, workers, |a, b| a.cmp(b));
        return packed;
    }

    let diff = min_key ^ max_key;
    let top_bit = 63 - diff.leading_zeros();
    let shift = top_bit.saturating_sub(7);

    let pool = MorselThreadPool::global();
    let num_chunks = eff.min(n / 4096).max(1);
    let chunk_size = n.div_ceil(num_chunks);
    let active_chunks = n.div_ceil(chunk_size);

    let hists: Vec<[usize; 256]> = pool.map(active_chunks, eff, |ci| {
        let start = ci * chunk_size;
        let end = (start + chunk_size).min(n);
        let mut h = [0usize; 256];
        for &(k, _) in &packed[start..end] {
            h[((k >> shift) & 0xFF) as usize] += 1;
        }
        h
    });

    let mut bucket_lens = [0usize; 256];
    for h in &hists {
        for b in 0..256 {
            bucket_lens[b] += h[b];
        }
    }

    let mut spare: Vec<(u64, u32)> = Vec::with_capacity(n);
    {
        let mut rem = &mut spare.spare_capacity_mut()[..n];
        let mut chunk_targets: Vec<Vec<&mut [PackedSlot]>> = (0..active_chunks)
            .map(|_| Vec::with_capacity(256))
            .collect();
        for b in 0..256 {
            let (mut b_rem, rest) = rem.split_at_mut(bucket_lens[b]);
            rem = rest;
            for ci in 0..active_chunks {
                let len = hists[ci][b];
                let (part, tail) = b_rem.split_at_mut(len);
                chunk_targets[ci].push(part);
                b_rem = tail;
            }
        }
        let target_locks: Vec<Mutex<Vec<&mut [PackedSlot]>>> =
            chunk_targets.into_iter().map(Mutex::new).collect();
        pool.scope(active_chunks, &|ci| {
            let start = ci * chunk_size;
            let end = (start + chunk_size).min(n);
            let mut targets = target_locks[ci].lock();
            let mut pos = [0usize; 256];
            for &item in &packed[start..end] {
                let b = ((item.0 >> shift) & 0xFF) as usize;
                let idx = pos[b];
                targets[b][idx].write(item);
                pos[b] = idx + 1;
            }
        });
    }
    // SAFETY: histograms partitioned `0..n` exactly and every chunk wrote all of its bucket slots.
    unsafe { spare.set_len(n) };
    drop(packed);

    if shift == 0 {
        return spare;
    }

    let mut normal: Vec<Mutex<&mut [(u64, u32)]>> = Vec::with_capacity(256);
    let mut heavy: Vec<&mut [(u64, u32)]> = Vec::new();
    let heavy_threshold = (n / 2).max(131_072);
    let mut rem = spare.as_mut_slice();
    for &blen in &bucket_lens {
        let (head, tail) = rem.split_at_mut(blen);
        rem = tail;
        if blen <= 1 {
            continue;
        }
        if blen >= heavy_threshold {
            heavy.push(head);
        } else {
            normal.push(Mutex::new(head));
        }
    }
    if !normal.is_empty() {
        pool.scope(normal.len(), &|i| {
            lsd_sort_bucket(&mut normal[i].lock(), shift);
        });
    }
    drop(normal);
    for bucket in heavy {
        crate::operators::ordering::sort_row_indices(bucket, workers, |a, b| a.cmp(b));
    }
    spare
}

/// Evaluates prefix-scannable window expressions directly over a sorted `&[(K, u32)]` partition
/// into `cols`, skipping `Vec<Range<usize>>` peer materialization and parallelizing exact
/// associative aggregates across `workers`.
pub(super) fn compute_packed_prefix<K: Copy + Eq + Send + Sync>(
    packed: &[(K, u32)],
    prepared: &[PreparedWindow<'_>],
    specs: &[PrefixSpec],
    cols: &mut [frames::Column],
    workers: usize,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<(), ExecError> {
    let m = packed.len();
    if m == 0 {
        return Ok(());
    }
    for ((w, &spec), col) in prepared.iter().zip(specs).zip(cols.iter_mut()) {
        check()?;
        let reader = ValReader::from_flat(spec.kind, w.values.as_ref())
            .ok_or_else(|| ExecError::internal("Unsupported packed prefix reader"))?;
        if spec.kind.is_float() {
            let frames::Output::Double(buf) = &mut col.values else {
                unreachable!("float prefix output must be Double")
            };
            buf.reserve(m);
            let old_len = buf.len();
            let dst = &mut buf.spare_capacity_mut()[..m];
            let mut sum = 0.0f64;
            let mut count = 0i64;
            let mut valid: Option<MutableBitmap> = None;
            let mut emit = |start: usize, end: usize, s: f64, c: i64| {
                if c == 0 {
                    for slot in &mut dst[start..end] {
                        slot.write(0.0);
                    }
                    let bm = valid.get_or_insert_with(|| {
                        let mut bm = MutableBitmap::with_capacity(m);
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
                for (i, &(_, row)) in packed[..m].iter().enumerate() {
                    reader.add_float(&mut sum, &mut count, row as usize);
                    emit(i, i + 1, sum, count);
                }
            } else {
                let mut pos = 0;
                while pos < m {
                    let start = pos;
                    let k = packed[start].0;
                    reader.add_float(&mut sum, &mut count, packed[start].1 as usize);
                    pos += 1;
                    while pos < m && packed[pos].0 == k {
                        reader.add_float(&mut sum, &mut count, packed[pos].1 as usize);
                        pos += 1;
                    }
                    emit(start, pos, sum, count);
                }
            }
            // SAFETY: every slot in `old_len..old_len + m` was initialized above.
            unsafe { buf.set_len(old_len + m) };
            let chunk_bm = valid.map(MutableBitmap::freeze);
            col.append_validity_chunks(&[chunk_bm], &[m]);
            continue;
        }

        let eff = MorselThreadPool::effective_workers(m, 16, workers);
        let num_chunks = if eff > 1 && m >= PARALLEL_PREFIX_MIN_ROWS {
            eff.saturating_mul(4).min(m / 4096).max(1)
        } else {
            1
        };
        let chunk_size = m.div_ceil(num_chunks);
        let active_chunks = m.div_ceil(chunk_size);
        let chunk_lens: Vec<usize> = (0..active_chunks)
            .map(|ci| chunk_size.min(m - ci * chunk_size))
            .collect();

        let (prefix_before, trailing_extra) = if active_chunks == 1 {
            (vec![ExactAcc::default()], vec![ExactAcc::default()])
        } else {
            let summaries: Vec<(ExactAcc, ExactAcc, bool)> =
                MorselThreadPool::global().map(active_chunks, eff, |ci| {
                    let start = ci * chunk_size;
                    let end = start + chunk_lens[ci];
                    let slice = &packed[start..end];
                    let first_k = slice[0].0;
                    let all_same = first_k == slice[slice.len() - 1].0;
                    let mut total = ExactAcc::default();
                    let mut leading = ExactAcc::default();
                    let mut in_leading = spec.is_range && !all_same;
                    for &(k, row) in slice {
                        if in_leading && k != first_k {
                            leading = total;
                            in_leading = false;
                        }
                        reader.add_exact(&mut total, row as usize);
                    }
                    if spec.is_range && all_same {
                        leading = total;
                    }
                    (total, leading, all_same)
                });
            let mut prefix_before = vec![ExactAcc::default(); active_chunks];
            let mut running = ExactAcc::default();
            for ci in 0..active_chunks {
                prefix_before[ci] = running;
                running.merge(summaries[ci].0);
            }
            let mut trailing_extra = vec![ExactAcc::default(); active_chunks];
            if spec.is_range {
                for ci in (0..active_chunks - 1).rev() {
                    let cur_last = packed[ci * chunk_size + chunk_lens[ci] - 1].0;
                    let next_first = packed[(ci + 1) * chunk_size].0;
                    if cur_last == next_first {
                        if summaries[ci + 1].2 {
                            let mut acc = summaries[ci + 1].0;
                            acc.merge(trailing_extra[ci + 1]);
                            trailing_extra[ci] = acc;
                        } else {
                            trailing_extra[ci] = summaries[ci + 1].1;
                        }
                    }
                }
            }
            (prefix_before, trailing_extra)
        };

        macro_rules! run_parallel_fill {
            ($buf:expr, $T:ty, $fill_chunk:expr) => {{
                $buf.reserve(m);
                let old_len = $buf.len();
                let chunk_bms = if active_chunks == 1 {
                    let dst = &mut $buf.spare_capacity_mut()[..m];
                    vec![($fill_chunk)(0, 0, m, dst)?]
                } else {
                    let mut rem = &mut $buf.spare_capacity_mut()[..m];
                    let mut dst_chunks: Vec<Mutex<&mut [MaybeUninit<$T>]>> =
                        Vec::with_capacity(active_chunks);
                    for &len in &chunk_lens {
                        let (head, tail) = rem.split_at_mut(len);
                        dst_chunks.push(Mutex::new(head));
                        rem = tail;
                    }
                    let results: Vec<exn::Result<Option<Bitmap>, ExecError>> =
                        MorselThreadPool::global().map(active_chunks, eff, |ci| {
                            check()?;
                            let start = ci * chunk_size;
                            let len = chunk_lens[ci];
                            let mut dst = dst_chunks[ci].lock();
                            ($fill_chunk)(ci, start, len, &mut dst)
                        });
                    drop(dst_chunks);
                    let mut bms = Vec::with_capacity(active_chunks);
                    for res in results {
                        bms.push(res?);
                    }
                    bms
                };
                // SAFETY: every chunk wrote all `len` slots in its disjoint slice of `0..m`.
                unsafe { $buf.set_len(old_len + m) };
                col.append_validity_chunks(&chunk_bms, &chunk_lens);
            }};
        }

        match spec.kind {
            PrefixKind::SumInt | PrefixKind::CountAll | PrefixKind::CountCol => {
                let frames::Output::Int(buf) = &mut col.values else {
                    unreachable!("int prefix output must be Int")
                };
                if matches!(spec.kind, PrefixKind::SumInt)
                    && let ValReader::I64(vals, None) = reader
                {
                    run_parallel_fill!(
                        buf,
                        i64,
                        |ci: usize, start: usize, len: usize, dst: &mut [MaybeUninit<i64>]| {
                            fill_sum_i64_indexed_non_null(
                                &packed[start..start + len],
                                vals,
                                spec.is_range,
                                prefix_before[ci],
                                trailing_extra[ci],
                                dst,
                            )?;
                            Ok::<_, exn::Exn<ExecError>>(None)
                        }
                    );
                } else {
                    run_parallel_fill!(
                        buf,
                        i64,
                        |ci: usize, start: usize, len: usize, dst: &mut [MaybeUninit<i64>]| {
                            let slice = &packed[start..start + len];
                            fill_exact_slice(
                                len,
                                spec.is_range,
                                prefix_before[ci],
                                trailing_extra[ci],
                                reader,
                                |i| slice[i].0,
                                |i| slice[i].1 as usize,
                                |acc| finalize_i64(acc, spec.kind),
                                dst,
                            )
                        }
                    );
                }
            }
            PrefixKind::SumUInt => {
                let frames::Output::UInt(buf) = &mut col.values else {
                    unreachable!("uint prefix output must be UInt")
                };
                run_parallel_fill!(
                    buf,
                    u64,
                    |ci: usize, start: usize, len: usize, dst: &mut [MaybeUninit<u64>]| {
                        let slice = &packed[start..start + len];
                        fill_exact_slice(
                            len,
                            spec.is_range,
                            prefix_before[ci],
                            trailing_extra[ci],
                            reader,
                            |i| slice[i].0,
                            |i| slice[i].1 as usize,
                            finalize_u64,
                            dst,
                        )
                    }
                );
            }
            PrefixKind::AvgInt | PrefixKind::AvgDecimal { .. } => {
                let frames::Output::Double(buf) = &mut col.values else {
                    unreachable!("avg prefix output must be Double")
                };
                run_parallel_fill!(
                    buf,
                    f64,
                    |ci: usize, start: usize, len: usize, dst: &mut [MaybeUninit<f64>]| {
                        let slice = &packed[start..start + len];
                        fill_exact_slice(
                            len,
                            spec.is_range,
                            prefix_before[ci],
                            trailing_extra[ci],
                            reader,
                            |i| slice[i].0,
                            |i| slice[i].1 as usize,
                            |acc| Ok(finalize_f64_exact(acc, spec.kind)),
                            dst,
                        )
                    }
                );
            }
            PrefixKind::SumDecimal { precision, .. } => {
                let frames::Output::Decimal(buf, ..) = &mut col.values else {
                    unreachable!("decimal prefix output must be Decimal")
                };
                run_parallel_fill!(
                    buf,
                    i128,
                    |ci: usize, start: usize, len: usize, dst: &mut [MaybeUninit<i128>]| {
                        let slice = &packed[start..start + len];
                        fill_exact_slice(
                            len,
                            spec.is_range,
                            prefix_before[ci],
                            trailing_extra[ci],
                            reader,
                            |i| slice[i].0,
                            |i| slice[i].1 as usize,
                            |acc| finalize_decimal(acc, precision),
                            dst,
                        )
                    }
                );
            }
            PrefixKind::SumFloat | PrefixKind::AvgFloat => unreachable!(),
        }
    }
    Ok(())
}

/// Returns `true` when `rows` is the identity permutation `[0, 1, ..., rows.len() - 1]`.
pub(super) fn is_identity_order(rows: &[u32]) -> bool {
    rows.iter().enumerate().all(|(i, &r)| r as usize == i)
}

/// Copies row indices out of a sorted packed slice in parallel for large partitions.
pub(super) fn scatter_packed_rows<K: Copy + Send + Sync>(
    packed: &[(K, u32)],
    dst: &mut [u32],
    workers: usize,
) {
    let n = packed.len();
    let eff = MorselThreadPool::effective_workers(n, 16, workers);
    if eff <= 1 || n < PARALLEL_PREFIX_MIN_ROWS {
        for (d, &(_, r)) in dst[..n].iter_mut().zip(packed) {
            *d = r;
        }
        return;
    }
    let chunk_size = n.div_ceil(eff);
    let chunks: Vec<Mutex<&mut [u32]>> = dst[..n].chunks_mut(chunk_size).map(Mutex::new).collect();
    MorselThreadPool::global().scope(chunks.len(), &|ci| {
        let start = ci * chunk_size;
        let mut out = chunks[ci].lock();
        let src = &packed[start..start + out.len()];
        for (d, &(_, r)) in out.iter_mut().zip(src) {
            *d = r;
        }
    });
}
